import asyncio
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from zoneinfo import ZoneInfo

import pytest
from apscheduler.events import EVENT_JOB_SUBMITTED, JobSubmissionEvent
from fastapi import FastAPI

import app.main as main
import app.services.scheduler as sched
from app.agents.content_worker import CONTENT_TOPICS
from app.agents.publishing_worker import PublishingWorker
from app.database.publishing_repository import PublishingRepository
from app.schemas.post import LinkedInPost
from app.services.linkedin_service import LinkedInConfigurationError


@pytest.fixture(autouse=True)
def fake_settings(monkeypatch: pytest.MonkeyPatch) -> SimpleNamespace:
    settings = SimpleNamespace(
        publish_timezone="Asia/Karachi",
        publish_hour=10,
        publish_minute=0,
        publish_days="mon,wed,fri",
        publishing_enabled=False,
    )
    monkeypatch.setattr(sched, "get_settings", lambda: settings)
    return settings


class FakeContentWorker:
    def __init__(self, *, fail: bool = False) -> None:
        self.fail = fail
        self.calls = 0
        self.topics: list[str | None] = []

    async def generate_post(self, topic: str | None = None) -> LinkedInPost:
        self.calls += 1
        self.topics.append(topic)
        if self.fail:
            raise RuntimeError("generation failed")
        return LinkedInPost(
            title="A scheduler test post",
            topic=topic or "Testing",
            content="A generated post for scheduler tests. " * 4,
            hashtags=["Python"],
            content_type="educational",
            call_to_action="What would you test?",
        )


class FakeLinkedInService:
    def __init__(self) -> None:
        self.calls = 0

    async def publish_post(self, content: str) -> str:
        self.calls += 1
        return "urn:li:share:mock-post"


def repository_for(tmp_path: Path) -> PublishingRepository:
    return PublishingRepository(
        f"sqlite:///{(tmp_path / 'publishing.sqlite3').as_posix()}"
    )


def make_worker(
    repository: PublishingRepository,
    content_worker: FakeContentWorker,
    linkedin_service: FakeLinkedInService,
    *,
    publishing_enabled: bool,
) -> PublishingWorker:
    return PublishingWorker(
        repository=repository,
        content_worker=content_worker,
        linkedin_service=linkedin_service,
        publishing_enabled=publishing_enabled,
    )


def install_clock(
    monkeypatch: pytest.MonkeyPatch,
    initial_time: datetime,
) -> list[datetime]:
    clock = [initial_time.astimezone(timezone.utc)]

    class ControlledDateTime(datetime):
        @classmethod
        def now(cls, tz=None):
            if tz is None:
                return clock[0].replace(tzinfo=None)
            return clock[0].astimezone(tz)

    monkeypatch.setattr(sched, "datetime", ControlledDateTime)
    return clock


async def execute_scheduled_job(job) -> None:
    await job.func(*job.args, **job.kwargs)


async def execute_scheduled_slot(
    scheduler,
    scheduled_at: datetime,
    *,
    timezone_name: str = "Asia/Karachi",
) -> None:
    event = JobSubmissionEvent(
        EVENT_JOB_SUBMITTED,
        sched.SCHEDULE_JOB_ID,
        "default",
        [scheduled_at],
    )
    scheduler._dispatch_event(event)
    key = sched.scheduled_slot_key(scheduled_at, timezone_name)
    job = scheduler.get_job(f"slot-{key}")
    if job is not None:
        await execute_scheduled_job(job)


def retry_job_id(idempotency_key: str) -> str:
    return f"retry-{idempotency_key}"


def test_topic_rotation_covers_every_topic_without_repeats() -> None:
    tz = ZoneInfo("Asia/Karachi")
    days = [5, 7, 9, 12, 14, 16, 19, 21, 23]
    topics = [
        sched.topic_for_slot(datetime(2026, 1, day, 10, tzinfo=tz))
        for day in days
    ]
    assert len(set(topics)) == min(len(days), len(CONTENT_TOPICS))


def test_consecutive_slots_get_different_topics() -> None:
    tz = ZoneInfo("Asia/Karachi")
    mon, wed, fri = (
        sched.topic_for_slot(datetime(2026, 1, day, 10, tzinfo=tz))
        for day in (5, 7, 9)
    )
    assert len({mon, wed, fri}) == 3


def test_scheduler_registers_mon_wed_fri_in_configured_timezone(
    tmp_path: Path,
    fake_settings: SimpleNamespace,
) -> None:
    fake_settings.publish_timezone = "America/Los_Angeles"
    repository = repository_for(tmp_path)
    scheduler = sched.build_scheduler(SimpleNamespace(repository=repository))
    job = scheduler.get_job(sched.SCHEDULE_JOB_ID)

    assert job is not None
    assert scheduler.timezone == ZoneInfo("America/Los_Angeles")
    assert job.trigger.timezone == ZoneInfo("America/Los_Angeles")

    start = datetime(2026, 1, 4, 0, tzinfo=ZoneInfo("America/Los_Angeles"))
    fire_times = []
    previous_fire_time = None
    now = start
    for _ in range(6):
        fire_time = job.trigger.get_next_fire_time(previous_fire_time, now)
        assert fire_time is not None
        fire_times.append(fire_time)
        previous_fire_time = fire_time
        now = fire_time

    assert [fire_time.weekday() for fire_time in fire_times] == [
        0, 2, 4, 0, 2, 4
    ]
    assert all(
        (fire_time.hour, fire_time.minute) == (10, 0)
        for fire_time in fire_times
    )
    assert all(
        fire_time.tzinfo == ZoneInfo("America/Los_Angeles")
        for fire_time in fire_times
    )


@pytest.mark.asyncio
async def test_scheduled_slot_executes_once_and_draft_mode_skips_linkedin(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    content_worker = FakeContentWorker()
    linkedin_service = FakeLinkedInService()
    repository = repository_for(tmp_path)
    worker = make_worker(
        repository,
        content_worker,
        linkedin_service,
        publishing_enabled=False,
    )
    monkeypatch.setattr(sched, "topic_for_slot", lambda _: "Testing")
    scheduler = sched.build_scheduler(worker)
    fire_time = datetime(
        2026,
        1,
        5,
        10,
        tzinfo=ZoneInfo("Asia/Karachi"),
    )
    key = sched.scheduled_slot_key(fire_time, "Asia/Karachi")
    await execute_scheduled_slot(scheduler, fire_time)
    await execute_scheduled_slot(scheduler, fire_time)

    jobs = repository.list_jobs_by_status("pending")
    assert len(jobs) == 1
    assert jobs[0].idempotency_key == key
    assert content_worker.calls == 1
    assert linkedin_service.calls == 0
    slot = repository.get_scheduled_slot(key)
    assert slot is not None and slot.state == "completed"


def test_scheduled_slot_key_tracks_local_time_and_timezone() -> None:
    first_fall_back_fire = datetime(2026, 11, 1, 8, 30, tzinfo=timezone.utc)
    second_fall_back_fire = datetime(2026, 11, 1, 9, 30, tzinfo=timezone.utc)

    first_key = sched.scheduled_slot_key(
        first_fall_back_fire,
        "America/Los_Angeles",
    )
    second_key = sched.scheduled_slot_key(
        second_fall_back_fire,
        "America/Los_Angeles",
    )
    other_timezone_key = sched.scheduled_slot_key(
        first_fall_back_fire,
        "America/New_York",
    )
    across_local_midnight = datetime(2026, 1, 6, 2, 30, tzinfo=timezone.utc)

    assert first_key == second_key == "post:2026-11-01"
    assert first_key == other_timezone_key
    assert sched.scheduled_slot_key(
        across_local_midnight,
        "America/Los_Angeles",
    ) == "post:2026-01-05"
    assert sched.scheduled_slot_key(
        across_local_midnight,
        "Asia/Tokyo",
    ) == "post:2026-01-06"


@pytest.mark.asyncio
async def test_concurrent_slot_dispatches_persist_intent_before_generation(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    repository = repository_for(tmp_path)
    fire_time = datetime(
        2026,
        1,
        5,
        10,
        tzinfo=ZoneInfo("Asia/Karachi"),
    )
    key = sched.scheduled_slot_key(fire_time, "Asia/Karachi")

    class IntentCheckingContentWorker(FakeContentWorker):
        async def generate_post(
            self,
            topic: str | None = None,
        ) -> LinkedInPost:
            slot = repository.get_scheduled_slot(key)
            assert slot is not None
            assert slot.state == "running"
            assert slot.scheduled_at == fire_time.astimezone(timezone.utc)
            return await super().generate_post(topic)

    content_worker = IntentCheckingContentWorker()
    linkedin_service = FakeLinkedInService()
    worker = make_worker(
        repository,
        content_worker,
        linkedin_service,
        publishing_enabled=True,
    )
    monkeypatch.setattr(sched, "topic_for_slot", lambda _: "Testing")
    scheduler = sched.build_scheduler(worker)
    scheduler._dispatch_event(
        JobSubmissionEvent(
            EVENT_JOB_SUBMITTED,
            sched.SCHEDULE_JOB_ID,
            "default",
            [fire_time],
        )
    )
    job = scheduler.get_job(f"slot-{key}")

    assert job is not None
    await asyncio.gather(
        execute_scheduled_job(job),
        execute_scheduled_job(job),
    )
    assert content_worker.calls == 1
    assert linkedin_service.calls == 1
    published = repository.get_job_by_idempotency_key(key)
    assert published is not None and published.status == "published"


@pytest.mark.asyncio
async def test_startup_recovers_persisted_slot_before_generation(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    fire_time = datetime(2026, 1, 5, 10, tzinfo=ZoneInfo("Asia/Karachi"))
    key = sched.scheduled_slot_key(fire_time, "Asia/Karachi")
    repository = repository_for(tmp_path)
    repository.create_scheduled_slot(key, "Original topic", fire_time, "Asia/Karachi")
    content_worker = FakeContentWorker()
    linkedin_service = FakeLinkedInService()
    worker = make_worker(
        repository,
        content_worker,
        linkedin_service,
        publishing_enabled=False,
    )
    monkeypatch.setattr(sched, "topic_for_slot", lambda _: "Original topic")

    restarted_scheduler = sched.build_scheduler(worker)
    recovered_job = restarted_scheduler.get_job(f"slot-{key}")
    assert recovered_job is not None

    await execute_scheduled_job(recovered_job)

    assert content_worker.calls == 1
    assert repository.get_job_by_idempotency_key(key) is not None
    recovered_slot = repository.get_scheduled_slot(key)
    assert recovered_slot is not None and recovered_slot.state == "completed"
    assert linkedin_service.calls == 0


@pytest.mark.asyncio
async def test_cancelled_generation_is_retried_after_restart(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    fire_time = datetime(2026, 1, 5, 10, tzinfo=ZoneInfo("Asia/Karachi"))
    key = sched.scheduled_slot_key(fire_time, "Asia/Karachi")
    database_url = f"sqlite:///{(tmp_path / 'publishing.sqlite3').as_posix()}"
    repository = PublishingRepository(database_url)
    content_worker = FakeContentWorker()
    original_generate = content_worker.generate_post
    generation_attempts = 0

    async def cancel_first_generation(topic: str | None = None) -> LinkedInPost:
        nonlocal generation_attempts
        generation_attempts += 1
        if generation_attempts == 1:
            raise asyncio.CancelledError
        return await original_generate(topic)

    monkeypatch.setattr(content_worker, "generate_post", cancel_first_generation)
    linkedin_service = FakeLinkedInService()
    worker = make_worker(
        repository,
        content_worker,
        linkedin_service,
        publishing_enabled=False,
    )
    monkeypatch.setattr(sched, "topic_for_slot", lambda _: "Original topic")
    scheduler = sched.build_scheduler(worker)
    event = JobSubmissionEvent(
        EVENT_JOB_SUBMITTED,
        sched.SCHEDULE_JOB_ID,
        "default",
        [fire_time],
    )
    scheduler._dispatch_event(event)
    slot_job = scheduler.get_job(f"slot-{key}")
    assert slot_job is not None

    with pytest.raises(asyncio.CancelledError):
        await execute_scheduled_job(slot_job)

    interrupted = repository.get_scheduled_slot(key)
    assert interrupted is not None and interrupted.state == "running"
    assert repository.get_job_by_idempotency_key(key) is None

    reopened = PublishingRepository(database_url)
    assert reopened.recover_stale_scheduled_slots() == 1
    restarted_worker = make_worker(
        reopened,
        content_worker,
        linkedin_service,
        publishing_enabled=False,
    )
    restarted_scheduler = sched.build_scheduler(restarted_worker)
    recovery_job = restarted_scheduler.get_job(f"slot-{key}")
    assert recovery_job is not None
    await execute_scheduled_job(recovery_job)

    assert generation_attempts == 2
    assert len(reopened.list_jobs_by_status("pending")) == 1
    assert linkedin_service.calls == 0
    completed = reopened.get_scheduled_slot(key)
    assert completed is not None and completed.state == "completed"


@pytest.mark.asyncio
async def test_cancellation_after_generation_before_job_persistence_recovers(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    fire_time = datetime(2026, 1, 5, 10, tzinfo=ZoneInfo("Asia/Karachi"))
    key = sched.scheduled_slot_key(fire_time, "Asia/Karachi")
    database_url = f"sqlite:///{(tmp_path / 'publishing.sqlite3').as_posix()}"
    repository = PublishingRepository(database_url)
    content_worker = FakeContentWorker()
    linkedin_service = FakeLinkedInService()
    worker = make_worker(
        repository,
        content_worker,
        linkedin_service,
        publishing_enabled=False,
    )
    original_create_job = repository.create_job
    cancel_persistence = True

    def cancel_first_persistence(*args, **kwargs):
        nonlocal cancel_persistence
        if cancel_persistence:
            cancel_persistence = False
            raise asyncio.CancelledError
        return original_create_job(*args, **kwargs)

    monkeypatch.setattr(repository, "create_job", cancel_first_persistence)
    monkeypatch.setattr(sched, "topic_for_slot", lambda _: "Original topic")
    scheduler = sched.build_scheduler(worker)
    event = JobSubmissionEvent(
        EVENT_JOB_SUBMITTED,
        sched.SCHEDULE_JOB_ID,
        "default",
        [fire_time],
    )
    scheduler._dispatch_event(event)
    slot_job = scheduler.get_job(f"slot-{key}")
    assert slot_job is not None

    with pytest.raises(asyncio.CancelledError):
        await execute_scheduled_job(slot_job)

    assert content_worker.calls == 1
    assert repository.get_job_by_idempotency_key(key) is None
    assert repository.get_scheduled_slot(key).state == "running"

    reopened = PublishingRepository(database_url)
    assert reopened.recover_stale_scheduled_slots() == 1
    restarted_worker = make_worker(
        reopened,
        content_worker,
        linkedin_service,
        publishing_enabled=False,
    )
    restarted_scheduler = sched.build_scheduler(restarted_worker)
    recovery_job = restarted_scheduler.get_job(f"slot-{key}")
    assert recovery_job is not None
    await execute_scheduled_job(recovery_job)

    assert content_worker.calls == 2
    assert len(reopened.list_jobs_by_status("pending")) == 1
    assert linkedin_service.calls == 0


@pytest.mark.asyncio
async def test_recovery_after_job_persistence_does_not_regenerate(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    fire_time = datetime(2026, 1, 5, 10, tzinfo=ZoneInfo("Asia/Karachi"))
    key = sched.scheduled_slot_key(fire_time, "Asia/Karachi")
    database_url = f"sqlite:///{(tmp_path / 'publishing.sqlite3').as_posix()}"
    repository = PublishingRepository(database_url)
    content_worker = FakeContentWorker()
    linkedin_service = FakeLinkedInService()
    worker = make_worker(
        repository,
        content_worker,
        linkedin_service,
        publishing_enabled=False,
    )
    original_mark_completed = repository.mark_scheduled_slot_completed
    cancel_completion = True

    def cancel_first_completion(idempotency_key: str):
        nonlocal cancel_completion
        if cancel_completion:
            cancel_completion = False
            raise asyncio.CancelledError
        return original_mark_completed(idempotency_key)

    monkeypatch.setattr(
        repository,
        "mark_scheduled_slot_completed",
        cancel_first_completion,
    )
    monkeypatch.setattr(sched, "topic_for_slot", lambda _: "Original topic")
    scheduler = sched.build_scheduler(worker)
    event = JobSubmissionEvent(
        EVENT_JOB_SUBMITTED,
        sched.SCHEDULE_JOB_ID,
        "default",
        [fire_time],
    )
    scheduler._dispatch_event(event)
    slot_job = scheduler.get_job(f"slot-{key}")
    assert slot_job is not None

    with pytest.raises(asyncio.CancelledError):
        await execute_scheduled_job(slot_job)
    assert content_worker.calls == 1
    assert len(repository.list_jobs_by_status("pending")) == 1

    reopened = PublishingRepository(database_url)
    assert reopened.recover_stale_scheduled_slots() == 1
    restarted_worker = make_worker(
        reopened,
        content_worker,
        linkedin_service,
        publishing_enabled=False,
    )
    restarted_scheduler = sched.build_scheduler(restarted_worker)
    recovery_job = restarted_scheduler.get_job(f"slot-{key}")
    assert recovery_job is not None
    await execute_scheduled_job(recovery_job)

    assert content_worker.calls == 1
    assert len(reopened.list_jobs_by_status("pending")) == 1
    assert linkedin_service.calls == 0
    recovered = reopened.get_scheduled_slot(key)
    assert recovered is not None and recovered.state == "completed"


@pytest.mark.asyncio
async def test_scheduler_shutdown_waits_for_active_slot_to_cancel(
    tmp_path: Path,
) -> None:
    repository = repository_for(tmp_path)
    scheduled_at = datetime.now(timezone.utc) - timedelta(seconds=1)
    timezone_name = "Asia/Karachi"
    key = sched.scheduled_slot_key(scheduled_at, timezone_name)
    repository.create_scheduled_slot(
        key,
        "Blocking topic",
        scheduled_at,
        timezone_name,
    )
    generation_started = asyncio.Event()
    generation_cancelled = asyncio.Event()

    class BlockingContentWorker(FakeContentWorker):
        async def generate_post(
            self,
            _topic: str | None = None,
        ) -> LinkedInPost:
            generation_started.set()
            try:
                await asyncio.Event().wait()
            finally:
                generation_cancelled.set()

    worker = make_worker(
        repository,
        BlockingContentWorker(),
        FakeLinkedInService(),
        publishing_enabled=False,
    )
    scheduler = sched.build_scheduler(worker)
    scheduler.start()
    try:
        await asyncio.wait_for(generation_started.wait(), timeout=5)
    finally:
        await sched.shutdown_scheduler(scheduler)

    assert generation_cancelled.is_set()
    interrupted_slot = repository.get_scheduled_slot(key)
    assert interrupted_slot is not None and interrupted_slot.state == "running"


def track_worker_calls(
    monkeypatch: pytest.MonkeyPatch,
    worker: PublishingWorker,
    calls: list[tuple[str, str]],
) -> None:
    original_run_once = worker.run_once

    async def tracked_run_once(
        idempotency_key: str | None = None,
        topic: str | None = None,
    ):
        assert idempotency_key is not None
        assert topic is not None
        calls.append((idempotency_key, topic))
        return await original_run_once(
            idempotency_key=idempotency_key,
            topic=topic,
        )

    monkeypatch.setattr(worker, "run_once", tracked_run_once)


@pytest.mark.parametrize("failure", ["generation", "configuration"])
@pytest.mark.asyncio
async def test_retry_budget_and_original_slot_data_survive_restart(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    failure: str,
) -> None:
    initial_time = datetime(2026, 1, 5, 18, 55, tzinfo=timezone.utc)
    clock = install_clock(monkeypatch, initial_time)
    fire_time = datetime(
        2026,
        1,
        5,
        10,
        tzinfo=ZoneInfo("Asia/Karachi"),
    )
    idempotency_key = sched.scheduled_slot_key(
        fire_time,
        "Asia/Karachi",
    )
    original_topic = "Original slot topic"
    monkeypatch.setattr(sched, "topic_for_slot", lambda _: original_topic)

    content_worker = FakeContentWorker(fail=failure == "generation")
    linkedin_service = FakeLinkedInService()
    database_url = f"sqlite:///{(tmp_path / 'publishing.sqlite3').as_posix()}"
    repository = PublishingRepository(database_url)
    calls: list[tuple[str, str]] = []

    def new_worker(
        current_repository: PublishingRepository,
    ) -> PublishingWorker:
        worker = make_worker(
            current_repository,
            content_worker,
            linkedin_service,
            publishing_enabled=True,
        )
        if failure == "configuration":
            def fail_service():
                raise LinkedInConfigurationError("mock configuration failure")

            monkeypatch.setattr(worker, "_service", fail_service)
        track_worker_calls(monkeypatch, worker, calls)
        return worker

    worker = new_worker(repository)
    scheduler = sched.build_scheduler(worker)
    await execute_scheduled_slot(scheduler, fire_time)
    first_retry = repository.get_scheduled_retry(idempotency_key)
    assert first_retry is not None
    assert first_retry.state == "scheduled"
    assert first_retry.retry_number == 1
    assert first_retry.topic == original_topic
    assert first_retry.next_retry_at == clock[0] + sched.RETRY_DELAY
    retry_job = scheduler.get_job(retry_job_id(idempotency_key))
    assert retry_job is not None
    assert retry_job.trigger.run_date == first_retry.next_retry_at

    clock[0] = first_retry.next_retry_at
    await execute_scheduled_job(retry_job)
    second_retry = repository.get_scheduled_retry(idempotency_key)
    assert second_retry is not None
    assert second_retry.state == "scheduled"
    assert second_retry.retry_number == 2
    assert second_retry.topic == original_topic

    restarted_repository = PublishingRepository(database_url)
    restarted_worker = new_worker(restarted_repository)
    restarted_scheduler = sched.build_scheduler(restarted_worker)
    recovered_retry_job = restarted_scheduler.get_job(
        retry_job_id(idempotency_key)
    )
    assert recovered_retry_job is not None
    assert recovered_retry_job.trigger.run_date == second_retry.next_retry_at

    clock[0] = second_retry.next_retry_at
    await execute_scheduled_job(recovered_retry_job)
    exhausted = restarted_repository.get_scheduled_retry(idempotency_key)

    assert exhausted is not None
    assert exhausted.state == "exhausted"
    assert exhausted.retry_number == sched.MAX_RETRIES
    assert exhausted.next_retry_at is None
    assert len(calls) == sched.MAX_RETRIES + 1
    assert set(calls) == {(idempotency_key, original_topic)}
    assert linkedin_service.calls == 0
    if failure == "generation":
        assert content_worker.calls == sched.MAX_RETRIES + 1
        assert restarted_repository.list_jobs_by_status("pending") == []
    else:
        assert content_worker.calls == 1
        assert len(restarted_repository.list_jobs_by_status("pending")) == 1

    final_scheduler = sched.build_scheduler(restarted_worker)
    assert final_scheduler.get_job(retry_job_id(idempotency_key)) is None
    await execute_scheduled_slot(final_scheduler, fire_time)
    assert len(calls) == sched.MAX_RETRIES + 1


@pytest.mark.asyncio
async def test_scheduler_recovers_future_and_overdue_retries(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    now = datetime(2026, 12, 4, 8, 0, tzinfo=timezone.utc)
    clock = install_clock(monkeypatch, now)
    repository = repository_for(tmp_path)
    overdue_key = "post:overdue"
    future_key = "post:future"
    overdue_time = now - timedelta(minutes=5)
    future_time = now + timedelta(minutes=15)
    repository.create_or_update_scheduled_retry(
        overdue_key,
        "Overdue topic",
        1,
        overdue_time,
    )
    repository.create_or_update_scheduled_retry(
        future_key,
        "Future topic",
        1,
        future_time,
    )
    content_worker = FakeContentWorker()
    linkedin_service = FakeLinkedInService()
    worker = make_worker(
        repository,
        content_worker,
        linkedin_service,
        publishing_enabled=False,
    )

    scheduler = sched.build_scheduler(worker)
    overdue_job = scheduler.get_job(retry_job_id(overdue_key))
    future_job = scheduler.get_job(retry_job_id(future_key))
    assert overdue_job is not None
    assert future_job is not None
    assert overdue_job.trigger.run_date == now
    assert future_job.trigger.run_date == future_time

    await execute_scheduled_job(overdue_job)

    completed = repository.get_scheduled_retry(overdue_key)
    pending = repository.get_scheduled_retry(future_key)
    assert completed is not None and completed.state == "completed"
    assert pending is not None and pending.state == "scheduled"
    assert content_worker.calls == 1
    assert linkedin_service.calls == 0
    assert clock[0] == now


@pytest.mark.parametrize(
    ("terminal_status", "retry_state"),
    [
        ("published", "completed"),
        ("failed", "stopped"),
        ("outcome_unknown", "stopped"),
    ],
)
@pytest.mark.asyncio
async def test_terminal_jobs_never_schedule_another_retry(
    tmp_path: Path,
    terminal_status: str,
    retry_state: str,
) -> None:
    repository = repository_for(tmp_path)
    idempotency_key = f"post:{terminal_status}"
    job = repository.create_job(
        "Existing terminal job content.",
        "Testing",
        idempotency_key,
    )
    if terminal_status in {"published", "outcome_unknown"}:
        assert repository.claim_pending_job(job.job_id) is not None
    if terminal_status == "published":
        repository.mark_published(job.job_id, "urn:li:share:existing")
    elif terminal_status == "failed":
        repository.mark_failed(job.job_id)
    else:
        repository.mark_outcome_unknown(job.job_id)

    retry_at = datetime.now(timezone.utc) - timedelta(minutes=1)
    repository.create_or_update_scheduled_retry(
        idempotency_key,
        "Original topic",
        1,
        retry_at,
    )
    content_worker = FakeContentWorker()
    linkedin_service = FakeLinkedInService()
    worker = make_worker(
        repository,
        content_worker,
        linkedin_service,
        publishing_enabled=True,
    )
    scheduler = sched.build_scheduler(worker)
    retry_job = scheduler.get_job(retry_job_id(idempotency_key))
    assert retry_job is not None

    await execute_scheduled_job(retry_job)

    record = repository.get_scheduled_retry(idempotency_key)
    assert record is not None and record.state == retry_state
    assert all(
        retry.idempotency_key != idempotency_key
        for retry in repository.list_recoverable_scheduled_retries()
    )
    assert content_worker.calls == 0
    assert linkedin_service.calls == 0


@pytest.mark.asyncio
async def test_lifespan_recovers_interrupted_publish_before_retry_dispatch(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    now = datetime.now(timezone.utc)
    clock = install_clock(monkeypatch, now)
    database_url = f"sqlite:///{(tmp_path / 'publishing.sqlite3').as_posix()}"
    repository = PublishingRepository(database_url)
    due_at = now - timedelta(minutes=1)
    slot_key = sched.scheduled_slot_key(due_at, "Asia/Karachi")
    job = repository.create_job(
        "Interrupted publication content.",
        "Testing",
        slot_key,
    )
    assert repository.claim_pending_job(job.job_id) is not None
    repository.create_scheduled_slot(
        slot_key,
        job.topic,
        due_at,
        "Asia/Karachi",
    )
    assert repository.claim_scheduled_slot(slot_key, now=now) is not None
    repository.create_or_update_scheduled_retry(
        job.idempotency_key,
        job.topic,
        1,
        due_at,
    )
    assert repository.claim_due_scheduled_retry(
        job.idempotency_key,
        now=now,
    ) is not None

    content_worker = FakeContentWorker()
    linkedin_service = FakeLinkedInService()
    worker = make_worker(
        repository,
        content_worker,
        linkedin_service,
        publishing_enabled=True,
    )
    sched_settings = SimpleNamespace(
        publish_timezone="Asia/Karachi",
        publish_hour=10,
        publish_minute=0,
        publish_days="mon,wed,fri",
    )
    monkeypatch.setattr(sched, "get_settings", lambda: sched_settings)
    monkeypatch.setattr(
        main,
        "get_settings",
        lambda: SimpleNamespace(
            app_name="Test app",
            scheduler_enabled=True,
            database_url=database_url,
            database_path=None,
            resolved_database_path=tmp_path / "publishing.sqlite3",
        ),
    )
    monkeypatch.setattr(main, "PublishingWorker", lambda: worker)
    original_build_scheduler = main.build_scheduler
    schedulers = []

    async def shutdown_without_start(received_scheduler):
        received_scheduler.shutdown(wait=False)

    def build_after_recovery(received_worker):
        recovered_job = repository.get_job_by_id(job.job_id)
        recovered_retry = repository.get_scheduled_retry(job.idempotency_key)
        recovered_slot = repository.get_scheduled_slot(slot_key)
        assert recovered_job is not None
        assert recovered_job.status == "outcome_unknown"
        assert recovered_retry is not None
        assert recovered_retry.state == "scheduled"
        assert recovered_slot is not None
        assert recovered_slot.state == "scheduled"
        scheduler = original_build_scheduler(received_worker)
        monkeypatch.setattr(scheduler, "start", lambda: None)
        monkeypatch.setattr(scheduler, "shutdown", lambda wait=False: None)
        schedulers.append(scheduler)
        return scheduler

    monkeypatch.setattr(main, "build_scheduler", build_after_recovery)
    monkeypatch.setattr(main, "shutdown_scheduler", shutdown_without_start)
    test_app = FastAPI()

    async with main.lifespan(test_app):
        assert test_app.state.worker is worker
        assert test_app.state.scheduler is schedulers[0]
        retry_job = schedulers[0].get_job(retry_job_id(job.idempotency_key))
        recovered_slot_job = schedulers[0].get_job(f"slot-{slot_key}")
        assert retry_job is not None
        assert recovered_slot_job is not None

    clock[0] = datetime.now(timezone.utc)
    await execute_scheduled_job(retry_job)
    await execute_scheduled_job(recovered_slot_job)

    recovered_retry = repository.get_scheduled_retry(job.idempotency_key)
    recovered_slot = repository.get_scheduled_slot(slot_key)
    assert recovered_retry is not None
    assert recovered_retry.state == "stopped"
    assert recovered_slot is not None and recovered_slot.state == "stopped"
    assert content_worker.calls == 0
    assert linkedin_service.calls == 0
    assert repository.get_job_by_id(job.job_id).status == "outcome_unknown"
