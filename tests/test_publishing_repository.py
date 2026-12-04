import sqlite3
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from pathlib import Path
from threading import Barrier
from typing import cast

import pytest

from app.database.publishing_repository import (
    InvalidPublicationStateError,
    InvalidScheduledRetryStateError,
    PublicationErrorCode,
    PublicationJob,
    PublicationJobConflictError,
    PublicationJobNotFoundError,
    PublicationStatus,
    ScheduledRetryNotFoundError,
    PublishingRepository,
)


@pytest.fixture
def repository(tmp_path: Path) -> PublishingRepository:
    database_path = tmp_path / "publishing.sqlite3"
    database_url = f"sqlite:///{database_path.as_posix()}"
    return PublishingRepository(database_url=database_url)


def create_job(
    repository: PublishingRepository,
    idempotency_key: str = "key-1",
    *,
    job_id: str | None = None,
) -> PublicationJob:
    return repository.create_job(
        content="A generated LinkedIn post for testing.",
        topic="Python",
        idempotency_key=idempotency_key,
        job_id=job_id,
    )


def test_database_is_created_and_job_starts_pending(
    tmp_path: Path,
) -> None:
    database_path = tmp_path / "new" / "publishing.sqlite3"
    repository = PublishingRepository(
        database_url=f"sqlite:///{database_path.as_posix()}"
    )

    assert database_path.is_file()
    connection = sqlite3.connect(database_path)
    try:
        table = connection.execute(
            """
            SELECT sql FROM sqlite_master
            WHERE type = 'table' AND name = 'publication_jobs'
            """
        ).fetchone()
    finally:
        connection.close()

    assert table is not None
    assert "idempotency_key TEXT NOT NULL UNIQUE" in table[0]

    job = repository.create_job(
        content="A generated LinkedIn post for testing.",
        topic="Python",
        idempotency_key="first-job",
    )

    assert job.job_id
    assert job.status == "pending"
    assert job.content == "A generated LinkedIn post for testing."
    assert job.topic == "Python"
    assert job.linkedin_post_id is None
    assert job.error_code is None
    assert job.created_at.tzinfo == timezone.utc
    assert job.updated_at == job.created_at


@pytest.mark.parametrize(
    ("content", "topic", "idempotency_key", "message"),
    [
        ("", "Python", "key", "Post content"),
        ("   ", "Python", "key", "Post content"),
        ("Post content", "", "key", "Topic"),
        ("Post content", "  ", "key", "Topic"),
        ("Post content", "Python", "", "Idempotency key"),
        ("Post content", "Python", " \t ", "Idempotency key"),
    ],
)
def test_create_job_rejects_empty_required_values(
    repository: PublishingRepository,
    content: str,
    topic: str,
    idempotency_key: str,
    message: str,
) -> None:
    with pytest.raises(ValueError, match=message):
        repository.create_job(content, topic, idempotency_key)


def test_create_job_rejects_duplicate_job_id(
    repository: PublishingRepository,
) -> None:
    create_job(repository, "first-key", job_id="fixed-job-id")

    with pytest.raises(PublicationJobConflictError):
        create_job(repository, "second-key", job_id="fixed-job-id")


def test_create_job_rejects_duplicate_idempotency_key(
    repository: PublishingRepository,
) -> None:
    create_job(repository, "same-key", job_id="first-job")

    with pytest.raises(PublicationJobConflictError):
        create_job(repository, " same-key ", job_id="second-job")


def test_jobs_can_be_retrieved_by_id_or_idempotency_key(
    repository: PublishingRepository,
) -> None:
    job = create_job(repository, "lookup-key")

    assert repository.get_job_by_id(job.job_id) == job
    assert repository.get_job_by_idempotency_key("lookup-key") == job
    assert repository.get_job_by_id("missing-job") is None
    assert repository.get_job_by_idempotency_key("missing-key") is None


def test_pending_job_can_only_be_claimed_once(
    repository: PublishingRepository,
) -> None:
    job = create_job(repository)

    claimed = repository.claim_pending_job(job.job_id)

    assert claimed is not None
    assert claimed.status == "in_progress"
    assert repository.claim_pending_job(job.job_id) is None
    assert repository.claim_pending_job("missing-job") is None


def test_concurrent_workers_only_claim_a_job_once(
    repository: PublishingRepository,
) -> None:
    job = create_job(repository)
    barrier = Barrier(2)

    def claim_job() -> PublicationJob | None:
        barrier.wait(timeout=5)
        return repository.claim_pending_job(job.job_id)

    with ThreadPoolExecutor(max_workers=2) as executor:
        claims = list(executor.map(lambda _: claim_job(), range(2)))

    assert sum(claim is not None for claim in claims) == 1


def test_in_progress_job_can_be_marked_published_and_cannot_be_reclaimed(
    repository: PublishingRepository,
) -> None:
    job = create_job(repository)
    assert repository.claim_pending_job(job.job_id) is not None

    published = repository.mark_published(
        job.job_id,
        "urn:li:share:test-post",
    )

    assert published.status == "published"
    assert published.linkedin_post_id == "urn:li:share:test-post"
    assert repository.get_job_by_id(job.job_id) == published
    assert repository.claim_pending_job(job.job_id) is None


@pytest.mark.parametrize(
    "linkedin_post_id",
    [
        "",
        "not-a-linkedin-post-id",
        "urn:li:person:test-member",
        "urn:li:share:",
    ],
)
def test_mark_published_rejects_invalid_post_ids(
    repository: PublishingRepository,
    linkedin_post_id: str,
) -> None:
    job = create_job(repository)
    assert repository.claim_pending_job(job.job_id) is not None

    with pytest.raises(ValueError):
        repository.mark_published(job.job_id, linkedin_post_id)

    assert repository.get_job_by_id(job.job_id).status == "in_progress"


@pytest.mark.parametrize(
    "transition",
    ["published", "outcome_unknown", "failed"],
)
def test_state_transitions_raise_for_missing_jobs(
    repository: PublishingRepository,
    transition: str,
) -> None:
    with pytest.raises(PublicationJobNotFoundError):
        if transition == "published":
            repository.mark_published(
                "missing-job",
                "urn:li:share:test-post",
            )
        elif transition == "outcome_unknown":
            repository.mark_outcome_unknown("missing-job")
        else:
            repository.mark_failed("missing-job")


def test_invalid_state_transition_is_rejected(
    repository: PublishingRepository,
) -> None:
    job = create_job(repository)

    with pytest.raises(InvalidPublicationStateError):
        repository.mark_published(job.job_id, "urn:li:share:test-post")
    with pytest.raises(InvalidPublicationStateError):
        repository.mark_outcome_unknown(job.job_id)

    assert repository.get_job_by_id(job.job_id).status == "pending"


def test_outcome_unknown_is_persisted_and_never_claimed_again(
    repository: PublishingRepository,
) -> None:
    job = create_job(repository)
    assert repository.claim_pending_job(job.job_id) is not None

    unknown = repository.mark_outcome_unknown(job.job_id, "timeout")

    assert unknown.status == "outcome_unknown"
    assert unknown.error_code == "timeout"
    assert repository.get_job_by_id(job.job_id) == unknown
    assert repository.claim_pending_job(job.job_id) is None


def test_outcome_unknown_rejects_unapproved_error_codes(
    repository: PublishingRepository,
) -> None:
    job = create_job(repository)
    assert repository.claim_pending_job(job.job_id) is not None

    with pytest.raises(ValueError, match="Unsupported publication error code"):
        repository.mark_outcome_unknown(
            job.job_id,
            cast(PublicationErrorCode, "Bearer secret-token"),
        )

    assert repository.get_job_by_id(job.job_id).error_code is None


@pytest.mark.parametrize("claim_first", [False, True])
def test_pending_and_in_progress_jobs_can_be_marked_failed(
    repository: PublishingRepository,
    claim_first: bool,
) -> None:
    job = create_job(repository, f"failed-{claim_first}")
    if claim_first:
        assert repository.claim_pending_job(job.job_id) is not None

    failed = repository.mark_failed(job.job_id, "network_error")

    assert failed.status == "failed"
    assert failed.error_code == "network_error"
    assert repository.claim_pending_job(job.job_id) is None


def test_jobs_are_listed_by_status(
    repository: PublishingRepository,
) -> None:
    pending = create_job(repository, "pending-key")

    in_progress = create_job(repository, "in-progress-key")
    assert repository.claim_pending_job(in_progress.job_id) is not None

    published = create_job(repository, "published-key")
    assert repository.claim_pending_job(published.job_id) is not None
    repository.mark_published(published.job_id, "urn:li:share:published")

    unknown = create_job(repository, "unknown-key")
    assert repository.claim_pending_job(unknown.job_id) is not None
    repository.mark_outcome_unknown(unknown.job_id, "timeout")

    failed = create_job(repository, "failed-key")
    repository.mark_failed(failed.job_id, "invalid_content")

    expected_jobs = {
        "pending": pending,
        "in_progress": repository.get_job_by_id(in_progress.job_id),
        "published": repository.get_job_by_id(published.job_id),
        "outcome_unknown": repository.get_job_by_id(unknown.job_id),
        "failed": repository.get_job_by_id(failed.job_id),
    }

    for status, expected_job in expected_jobs.items():
        assert repository.list_jobs_by_status(
            cast(PublicationStatus, status)
        ) == [expected_job]


def test_jobs_with_same_status_are_listed_oldest_first(
    repository: PublishingRepository,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    first_time = datetime(2026, 1, 1, tzinfo=timezone.utc)
    second_time = datetime(2026, 1, 2, tzinfo=timezone.utc)

    monkeypatch.setattr(repository, "_utc_now", lambda: first_time)
    first = create_job(repository, "older-key")
    monkeypatch.setattr(repository, "_utc_now", lambda: second_time)
    second = create_job(repository, "newer-key")

    assert repository.list_jobs_by_status("pending") == [first, second]


def test_unsupported_status_is_rejected(
    repository: PublishingRepository,
) -> None:
    with pytest.raises(ValueError, match="Unsupported publication status"):
        repository.list_jobs_by_status(
            cast(PublicationStatus, "not-a-status")
        )


def test_scheduled_retry_persists_across_repository_recreation(
    tmp_path: Path,
) -> None:
    database_url = f"sqlite:///{(tmp_path / 'retry.sqlite3').as_posix()}"
    first_repository = PublishingRepository(database_url)
    retry_at = datetime(2026, 12, 4, 8, 10, tzinfo=timezone.utc)

    created = first_repository.create_or_update_scheduled_retry(
        "post:2026-12-04",
        "Original topic",
        1,
        retry_at,
    )
    duplicate = first_repository.create_or_update_scheduled_retry(
        "post:2026-12-04",
        "Replacement topic",
        1,
        retry_at + timedelta(minutes=10),
    )
    reopened = PublishingRepository(database_url)

    assert duplicate == created
    assert reopened.get_scheduled_retry(created.idempotency_key) == created
    assert created.topic == "Original topic"
    assert created.next_retry_at == retry_at
    assert created.state == "scheduled"


def test_scheduled_retry_cannot_be_claimed_before_due(
    repository: PublishingRepository,
) -> None:
    retry_at = datetime(2026, 12, 4, 8, 10, tzinfo=timezone.utc)
    repository.create_or_update_scheduled_retry(
        "post:future",
        "Original topic",
        1,
        retry_at,
    )

    assert repository.claim_due_scheduled_retry(
        "post:future",
        now=retry_at - timedelta(seconds=1),
    ) is None
    claimed = repository.claim_due_scheduled_retry(
        "post:future",
        now=retry_at,
    )

    assert claimed is not None
    assert claimed.state == "running"


def test_concurrent_retry_claims_only_return_one_claim(
    repository: PublishingRepository,
) -> None:
    due_at = datetime(2026, 12, 4, 8, 10, tzinfo=timezone.utc)
    repository.create_or_update_scheduled_retry(
        "post:concurrent",
        "Original topic",
        1,
        due_at,
    )
    barrier = Barrier(2)

    def claim_retry():
        barrier.wait(timeout=5)
        return repository.claim_due_scheduled_retry(
            "post:concurrent",
            now=due_at,
        )

    with ThreadPoolExecutor(max_workers=2) as executor:
        claims = list(executor.map(lambda _: claim_retry(), range(2)))

    assert sum(claim is not None for claim in claims) == 1


def test_scheduled_retry_budget_is_preserved_and_exhausted_record_is_terminal(
    repository: PublishingRepository,
) -> None:
    first_retry_at = datetime(2026, 12, 4, 8, 10, tzinfo=timezone.utc)
    second_retry_at = datetime(2026, 12, 4, 8, 20, tzinfo=timezone.utc)
    repository.create_or_update_scheduled_retry(
        "post:budget",
        "Original topic",
        1,
        first_retry_at,
    )

    first_claim = repository.claim_due_scheduled_retry(
        "post:budget",
        now=first_retry_at,
    )
    assert first_claim is not None
    second = repository.schedule_next_retry(
        "post:budget",
        2,
        second_retry_at,
    )
    assert second.retry_number == 2

    second_claim = repository.claim_due_scheduled_retry(
        "post:budget",
        now=second_retry_at,
    )
    assert second_claim is not None
    exhausted = repository.mark_scheduled_retry_exhausted("post:budget")

    replay = repository.create_or_update_scheduled_retry(
        "post:budget",
        "A different topic must not replace the original",
        1,
        first_retry_at,
    )

    assert exhausted.state == "exhausted"
    assert exhausted.next_retry_at is None
    assert replay == exhausted
    assert replay.retry_number == 2
    assert replay.topic == "Original topic"
    assert repository.list_recoverable_scheduled_retries() == []
    with pytest.raises(InvalidScheduledRetryStateError):
        repository.schedule_next_retry(
            "post:budget",
            2,
            second_retry_at,
        )


def test_startup_recovery_requeues_running_retry_without_resetting_attempt(
    repository: PublishingRepository,
) -> None:
    due_at = datetime(2026, 12, 4, 8, 10, tzinfo=timezone.utc)
    repository.create_or_update_scheduled_retry(
        "post:interrupted",
        "Original topic",
        1,
        due_at,
    )
    assert repository.claim_due_scheduled_retry(
        "post:interrupted",
        now=due_at,
    ) is not None

    assert repository.recover_stale_scheduled_retries() == 1
    recovered = repository.get_scheduled_retry("post:interrupted")

    assert recovered is not None
    assert recovered.state == "scheduled"
    assert recovered.retry_number == 1
    assert recovered.topic == "Original topic"
    assert recovered.next_retry_at == due_at


@pytest.mark.parametrize(
    ("terminal_method", "terminal_state"),
    [
        ("mark_scheduled_retry_completed", "completed"),
        ("mark_scheduled_retry_stopped", "stopped"),
    ],
)
def test_scheduled_retry_terminal_states_are_persisted(
    repository: PublishingRepository,
    terminal_method: str,
    terminal_state: str,
) -> None:
    retry_at = datetime(2026, 12, 4, 8, 10, tzinfo=timezone.utc)
    repository.create_or_update_scheduled_retry(
        f"post:{terminal_state}",
        "Original topic",
        1,
        retry_at,
    )

    terminal = getattr(repository, terminal_method)(f"post:{terminal_state}")

    assert terminal.state == terminal_state
    assert terminal.next_retry_at is None
    assert repository.claim_due_scheduled_retry(
        terminal.idempotency_key,
        now=retry_at + timedelta(days=1),
    ) is None


def test_scheduled_slot_intent_persists_across_repository_recreation(
    tmp_path: Path,
) -> None:
    database_url = f"sqlite:///{(tmp_path / 'slots.sqlite3').as_posix()}"
    scheduled_at = datetime(
        2026,
        11,
        1,
        1,
        30,
        tzinfo=timezone(timedelta(hours=-7)),
    )
    second_fall_back_time = datetime(
        2026,
        11,
        1,
        1,
        30,
        tzinfo=timezone(timedelta(hours=-8)),
    )
    first_repository = PublishingRepository(database_url)

    created = first_repository.create_scheduled_slot(
        "post:2026-11-01",
        "Original topic",
        scheduled_at,
        "America/Los_Angeles",
    )
    duplicate = first_repository.create_scheduled_slot(
        "post:2026-11-01",
        "Original topic",
        second_fall_back_time,
        "America/Los_Angeles",
    )
    reopened = PublishingRepository(database_url)

    assert duplicate == created
    assert reopened.get_scheduled_slot(created.idempotency_key) == created
    assert created.topic == "Original topic"
    assert created.scheduled_at == scheduled_at.astimezone(timezone.utc)
    assert created.timezone == "America/Los_Angeles"
    assert created.state == "scheduled"


def test_scheduled_slot_claim_is_atomic_and_requires_due_time(
    repository: PublishingRepository,
) -> None:
    scheduled_at = datetime(2026, 12, 4, 8, 10, tzinfo=timezone.utc)
    key = "post:UTC:2026-12-04T08:10:00+00:00"
    repository.create_scheduled_slot(key, "Original topic", scheduled_at, "UTC")
    assert repository.claim_scheduled_slot(
        key,
        now=scheduled_at - timedelta(seconds=1),
    ) is None
    barrier = Barrier(2)

    def claim_slot():
        barrier.wait(timeout=5)
        return repository.claim_scheduled_slot(key, now=scheduled_at)

    with ThreadPoolExecutor(max_workers=2) as executor:
        claims = list(executor.map(lambda _: claim_slot(), range(2)))

    assert sum(claim is not None for claim in claims) == 1
    assert next(claim for claim in claims if claim is not None).state == "running"


def test_startup_requeues_running_slot_without_changing_identity(
    repository: PublishingRepository,
) -> None:
    scheduled_at = datetime(2026, 12, 4, 8, 10, tzinfo=timezone.utc)
    key = "post:UTC:2026-12-04T08:10:00+00:00"
    repository.create_scheduled_slot(key, "Original topic", scheduled_at, "UTC")
    assert repository.claim_scheduled_slot(key, now=scheduled_at) is not None

    assert repository.recover_stale_scheduled_slots() == 1
    recovered = repository.get_scheduled_slot(key)

    assert recovered is not None
    assert recovered.state == "scheduled"
    assert recovered.topic == "Original topic"
    assert recovered.scheduled_at == scheduled_at


def test_retry_rejects_missing_records_and_naive_datetimes(
    repository: PublishingRepository,
) -> None:
    with pytest.raises(ScheduledRetryNotFoundError):
        repository.mark_scheduled_retry_stopped("missing-retry")
    with pytest.raises(ValueError, match="timezone"):
        repository.create_or_update_scheduled_retry(
            "post:naive",
            "Original topic",
            1,
            datetime(2026, 12, 4, 8, 10),
        )
