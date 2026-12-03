import logging
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

from apscheduler.schedulers.asyncio import AsyncIOScheduler
from apscheduler.triggers.cron import CronTrigger
from apscheduler.triggers.date import DateTrigger

from app.agents.content_worker import CONTENT_TOPICS
from app.agents.publishing_worker import PublishingWorker, slot_key
from app.config import get_settings

logger = logging.getLogger(__name__)

SCHEDULE_JOB_ID = "weekly-posts"
MAX_RETRIES = 2
RETRY_DELAY = timedelta(minutes=10)
MISFIRE_GRACE_SECONDS = 6 * 60 * 60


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

    async def run_slot(attempt: int = 0) -> None:
        key = slot_key()
        try:
            job = await worker.run_once(
                idempotency_key=key,
                topic=topic_for_slot(),
            )
            logger.info(
                "Slot %s finished: job=%s status=%s error=%s",
                key, job.job_id, job.status, job.error_code,
            )
        except Exception:
            # No job was saved (generation failed) or config is broken.
            # The slot key makes a retry safe.
            logger.exception("Slot %s failed (attempt %d)", key, attempt + 1)
            if attempt < MAX_RETRIES:
                scheduler.add_job(
                    run_slot,
                    DateTrigger(run_date=datetime.now(tz) + RETRY_DELAY),
                    args=[attempt + 1],
                    id=f"retry-{key}-{attempt + 1}",
                    replace_existing=True,
                    misfire_grace_time=600,
                )

    scheduler.add_job(
        run_slot,
        CronTrigger(
            day_of_week=settings.publish_days,
            hour=settings.publish_hour,
            minute=settings.publish_minute,
            timezone=tz,
        ),
        id=SCHEDULE_JOB_ID,
        replace_existing=True,
    )
    return scheduler