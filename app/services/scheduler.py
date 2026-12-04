import asyncio
import logging
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from weakref import WeakKeyDictionary
from zoneinfo import ZoneInfo

from apscheduler.events import (
    EVENT_JOB_SUBMITTED,
    EVENT_SCHEDULER_SHUTDOWN,
    JobSubmissionEvent,
)
from apscheduler.schedulers.asyncio import AsyncIOScheduler
from apscheduler.triggers.cron import CronTrigger
from apscheduler.triggers.date import DateTrigger

from app.agents.content_worker import CONTENT_TOPICS
from app.agents.publishing_worker import PublishingWorker
from app.config import get_settings
from app.database.publishing_repository import (
    MAX_SCHEDULED_RETRIES,
    ScheduledRetry,
    ScheduledSlot,
)

logger = logging.getLogger(__name__)

SCHEDULE_JOB_ID = "weekly-posts"
MAX_RETRIES = MAX_SCHEDULED_RETRIES
RETRY_DELAY = timedelta(minutes=10)
MISFIRE_GRACE_SECONDS = 6 * 60 * 60


@dataclass
class _SchedulerRuntime:
    active_tasks: set[asyncio.Task] = field(default_factory=set)
    shutdown_complete: asyncio.Event = field(default_factory=asyncio.Event)


_SCHEDULER_RUNTIMES = WeakKeyDictionary()


async def shutdown_scheduler(scheduler: AsyncIOScheduler) -> None:
    runtime = _SCHEDULER_RUNTIMES.get(scheduler)
    scheduler.shutdown(wait=False)
    if runtime is None:
        return

    await runtime.shutdown_complete.wait()
    active_tasks = tuple(runtime.active_tasks)
    if active_tasks:
        await asyncio.gather(*active_tasks, return_exceptions=True)
    _SCHEDULER_RUNTIMES.pop(scheduler, None)


def topic_for_slot(now: datetime | None = None) -> str:
    """Deterministic rotation: 3 posts/week walk through CONTENT_TOPICS.

    Mon=0, Wed=1, Fri=2 within the ISO week. With 9 topics this cycles
    every 3 weeks and needs no DB lookup.
    """
    tz = ZoneInfo(get_settings().publish_timezone)
    local = (now or datetime.now(tz)).astimezone(tz)
    _, iso_week, iso_weekday = local.isocalendar()
    slot_in_week = min((iso_weekday - 1) // 2, 2)
    return CONTENT_TOPICS[(iso_week * 3 + slot_in_week) % len(CONTENT_TOPICS)]


def scheduled_slot_key(scheduled_at: datetime, timezone_name: str) -> str:
    """Keep the legacy once-per-local-day key, anchored to the scheduled fire."""
    if scheduled_at.tzinfo is None or scheduled_at.utcoffset() is None:
        raise ValueError("Scheduled fire time must include a timezone.")
    tz = ZoneInfo(timezone_name)
    local_time = scheduled_at.astimezone(tz)
    return f"post:{local_time.date().isoformat()}"


def build_scheduler(worker: PublishingWorker) -> AsyncIOScheduler:
    settings = get_settings()
    tz = ZoneInfo(settings.publish_timezone)

    scheduler = AsyncIOScheduler(
        timezone=tz,
        job_defaults={
            "coalesce": True,
            "max_instances": 1,
            "misfire_grace_time": MISFIRE_GRACE_SECONDS,
        },
    )
    runtime = _SchedulerRuntime()
    _SCHEDULER_RUNTIMES[scheduler] = runtime

    def on_scheduler_shutdown(_event) -> None:
        runtime.shutdown_complete.set()

    scheduler.add_listener(on_scheduler_shutdown, EVENT_SCHEDULER_SHUTDOWN)

    def track_job(function):
        async def tracked(*args, **kwargs):
            task = asyncio.current_task()
            if task is not None:
                runtime.active_tasks.add(task)
            try:
                await function(*args, **kwargs)
            finally:
                if task is not None:
                    runtime.active_tasks.discard(task)

        return tracked

    cron_trigger = CronTrigger(
        day_of_week=settings.publish_days,
        hour=settings.publish_hour,
        minute=settings.publish_minute,
        timezone=tz,
    )
    slot_execution_lock = asyncio.Lock()

    def retry_job_id(key: str) -> str:
        return f"retry-{key}"

    def slot_job_id(key: str) -> str:
        return f"slot-{key}"

    def ensure_slot(scheduled_at: datetime) -> ScheduledSlot:
        local_time = scheduled_at.astimezone(tz)
        key = scheduled_slot_key(local_time, tz.key)
        return worker.repository.create_scheduled_slot(
            key,
            topic_for_slot(local_time),
            local_time,
            tz.key,
        )

    def register_retry(retry: ScheduledRetry) -> None:
        if retry.state != "scheduled" or retry.next_retry_at is None:
            return
        now = datetime.now(timezone.utc)
        run_at = max(retry.next_retry_at, now)
        scheduler.add_job(
            tracked_retry_runner,
            DateTrigger(run_date=run_at),
            args=[retry.idempotency_key],
            id=retry_job_id(retry.idempotency_key),
            replace_existing=True,
            misfire_grace_time=600,
        )

    async def run_scheduled_slot(key: str) -> None:
        async with slot_execution_lock:
            slot = worker.repository.claim_scheduled_slot(
                key,
                now=datetime.now(timezone.utc),
            )
            if slot is None:
                logger.info("Scheduled slot %s is already claimed or finished", key)
                return

            next_fire_time = cron_trigger.get_next_fire_time(
                slot.scheduled_at.astimezone(tz),
                datetime.now(tz),
            )
            if next_fire_time is not None:
                register_slot(ensure_slot(next_fire_time))

            existing_retry = worker.repository.get_scheduled_retry(key)
            if existing_retry is not None:
                if existing_retry.state in {"scheduled", "running"}:
                    worker.repository.mark_scheduled_slot_retry_scheduled(key)
                    register_retry(existing_retry)
                else:
                    worker.repository.mark_scheduled_slot_stopped(key)
                logger.info(
                    "Slot %s already has retry state %s; skipping initial execution",
                    key,
                    existing_retry.state,
                )
                return

            try:
                job = await worker.run_once(
                    idempotency_key=slot.idempotency_key,
                    topic=slot.topic,
                )
            except Exception:
                logger.exception("Scheduled slot %s failed", key)
                retry = worker.repository.create_or_update_scheduled_retry(
                    key,
                    slot.topic,
                    1,
                    datetime.now(timezone.utc) + RETRY_DELAY,
                )
                worker.repository.mark_scheduled_slot_retry_scheduled(key)
                register_retry(retry)
            else:
                if job.status in {"failed", "outcome_unknown", "in_progress"}:
                    worker.repository.mark_scheduled_slot_stopped(key)
                else:
                    worker.repository.mark_scheduled_slot_completed(key)
                logger.info(
                    "Slot %s finished: job=%s status=%s error=%s",
                    key,
                    job.job_id,
                    job.status,
                    job.error_code,
                )

    def register_slot(slot: ScheduledSlot) -> None:
        if slot.state != "scheduled":
            return
        now = datetime.now(timezone.utc)
        scheduler.add_job(
            tracked_slot_runner,
            DateTrigger(run_date=max(slot.scheduled_at, now)),
            args=[slot.idempotency_key],
            id=slot_job_id(slot.idempotency_key),
            replace_existing=True,
            misfire_grace_time=None,
        )

    # The submission listener captures the scheduled fire time before this no-op runs.
    async def slot_wakeup() -> None:
        return

    async def run_retry(key: str) -> None:
        retry = worker.repository.claim_due_scheduled_retry(
            key,
            now=datetime.now(timezone.utc),
        )
        if retry is None:
            return

        try:
            job = await worker.run_once(
                idempotency_key=retry.idempotency_key,
                topic=retry.topic,
            )
        except Exception:
            logger.exception(
                "Scheduled retry %d failed for slot %s",
                retry.retry_number,
                retry.idempotency_key,
            )
            if retry.retry_number >= MAX_RETRIES:
                worker.repository.mark_scheduled_retry_exhausted(
                    retry.idempotency_key
                )
                return
            next_retry = worker.repository.schedule_next_retry(
                retry.idempotency_key,
                retry.retry_number + 1,
                datetime.now(timezone.utc) + RETRY_DELAY,
            )
            register_retry(next_retry)
            return

        if job.status in {"failed", "outcome_unknown", "in_progress"}:
            worker.repository.mark_scheduled_retry_stopped(
                retry.idempotency_key
            )
        else:
            worker.repository.mark_scheduled_retry_completed(
                retry.idempotency_key
            )

    tracked_slot_runner = track_job(run_scheduled_slot)
    tracked_retry_runner = track_job(run_retry)

    def on_slot_submitted(event: JobSubmissionEvent) -> None:
        if event.job_id != SCHEDULE_JOB_ID:
            return
        for scheduled_at in event.scheduled_run_times:
            slot = ensure_slot(scheduled_at)
            register_slot(slot)

    scheduler.add_listener(on_slot_submitted, EVENT_JOB_SUBMITTED)
    scheduler.add_job(
        slot_wakeup,
        cron_trigger,
        id=SCHEDULE_JOB_ID,
        replace_existing=True,
    )
    now = datetime.now(tz)
    first_fire_time = cron_trigger.get_next_fire_time(None, now)
    if first_fire_time is not None:
        register_slot(ensure_slot(first_fire_time))

    for slot in worker.repository.list_recoverable_scheduled_slots():
        register_slot(slot)
    for retry in worker.repository.list_recoverable_scheduled_retries():
        register_retry(retry)
    return scheduler