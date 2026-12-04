from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from threading import Barrier
from types import SimpleNamespace

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from app import main
from app.database.process_lock import SQLiteProcessOwnershipLock
from app.database.publishing_repository import (
    PublicationJob,
    PublishingRepository,
)


ADMIN_API_KEY = "test-admin-api-key"
JOB_ENDPOINTS = ("/jobs", "/jobs/{job_id}")
RESOLUTION_ENDPOINT = "/jobs/{job_id}/resolve"
JOB_RESPONSE_FIELDS = {
    "job_id",
    "idempotency_key",
    "topic",
    "status",
    "linkedin_post_id",
    "error_code",
    "created_at",
    "updated_at",
    "content",
}


@pytest.fixture
def api_client(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> Iterator[tuple[TestClient, PublicationJob]]:
    monkeypatch.setattr(
        main,
        "get_settings",
        lambda: SimpleNamespace(admin_api_key=ADMIN_API_KEY),
    )

    repository = PublishingRepository(
        database_url=f"sqlite:///{(tmp_path / 'publishing.sqlite3').as_posix()}"
    )
    job = repository.create_job(
        content="A private draft for API tests.",
        topic="Testing",
        idempotency_key="api-test-job",
    )

    test_app = FastAPI()
    test_app.router.routes.extend(
        route
        for route in main.app.router.routes
        if getattr(route, "path", None) in (*JOB_ENDPOINTS, RESOLUTION_ENDPOINT)
    )
    test_app.state.worker = SimpleNamespace(repository=repository)

    with TestClient(test_app) as client:
        yield client, job


def make_outcome_unknown(
    job: PublicationJob,
    repository: PublishingRepository,
) -> None:
    assert repository.claim_pending_job(job.job_id) is not None
    repository.mark_outcome_unknown(job.job_id, "timeout")


@pytest.mark.parametrize("api_key", [None, "invalid-admin-api-key"])
def test_resolution_endpoint_rejects_missing_or_invalid_api_keys(
    api_client: tuple[TestClient, PublicationJob],
    api_key: str | None,
) -> None:
    client, job = api_client
    headers = {} if api_key is None else {"X-API-Key": api_key}

    response = client.post(
        RESOLUTION_ENDPOINT.format(job_id=job.job_id),
        headers=headers,
        json={"decision": "failed"},
    )

    assert response.status_code == 401


def test_resolution_endpoint_marks_unknown_job_published(
    api_client: tuple[TestClient, PublicationJob],
) -> None:
    client, job = api_client
    repository = client.app.state.worker.repository
    make_outcome_unknown(job, repository)

    response = client.post(
        RESOLUTION_ENDPOINT.format(job_id=job.job_id),
        headers={"X-API-Key": ADMIN_API_KEY},
        json={
            "decision": "published",
            "linkedin_post_id": "urn:li:share:verified-post",
        },
    )

    assert response.status_code == 200
    payload = response.json()
    assert set(payload) == JOB_RESPONSE_FIELDS
    assert payload["status"] == "published"
    assert payload["linkedin_post_id"] == "urn:li:share:verified-post"
    assert payload["error_code"] is None


def test_resolution_endpoint_marks_unknown_job_failed(
    api_client: tuple[TestClient, PublicationJob],
) -> None:
    client, job = api_client
    repository = client.app.state.worker.repository
    make_outcome_unknown(job, repository)

    response = client.post(
        RESOLUTION_ENDPOINT.format(job_id=job.job_id),
        headers={"X-API-Key": ADMIN_API_KEY},
        json={"decision": "failed"},
    )

    assert response.status_code == 200
    payload = response.json()
    assert payload["status"] == "failed"
    assert payload["linkedin_post_id"] is None
    assert payload["error_code"] == "timeout"


def test_resolution_as_published_requires_linkedin_post_id(
    api_client: tuple[TestClient, PublicationJob],
) -> None:
    client, job = api_client
    repository = client.app.state.worker.repository
    make_outcome_unknown(job, repository)

    response = client.post(
        RESOLUTION_ENDPOINT.format(job_id=job.job_id),
        headers={"X-API-Key": ADMIN_API_KEY},
        json={"decision": "published"},
    )

    assert response.status_code == 422
    assert repository.get_job_by_id(job.job_id).status == "outcome_unknown"


def test_resolution_as_published_rejects_unverified_post_id(
    api_client: tuple[TestClient, PublicationJob],
) -> None:
    client, job = api_client
    repository = client.app.state.worker.repository
    make_outcome_unknown(job, repository)

    response = client.post(
        RESOLUTION_ENDPOINT.format(job_id=job.job_id),
        headers={"X-API-Key": ADMIN_API_KEY},
        json={"decision": "published", "linkedin_post_id": "not-a-post-id"},
    )

    assert response.status_code == 422
    assert repository.get_job_by_id(job.job_id).status == "outcome_unknown"


@pytest.mark.parametrize(
    ("starting_status", "decision"),
    [
        ("pending", "failed"),
        ("in_progress", "failed"),
        ("published", "failed"),
        ("failed", "published"),
    ],
)
def test_resolution_endpoint_rejects_other_job_statuses(
    api_client: tuple[TestClient, PublicationJob],
    starting_status: str,
    decision: str,
) -> None:
    client, job = api_client
    repository = client.app.state.worker.repository
    if starting_status == "in_progress":
        repository.claim_pending_job(job.job_id)
    elif starting_status == "published":
        repository.claim_pending_job(job.job_id)
        repository.mark_published(job.job_id, "urn:li:share:existing-post")
    elif starting_status == "failed":
        repository.mark_failed(job.job_id)

    response = client.post(
        RESOLUTION_ENDPOINT.format(job_id=job.job_id),
        headers={"X-API-Key": ADMIN_API_KEY},
        json=(
            {"decision": decision, "linkedin_post_id": "urn:li:share:new-post"}
            if decision == "published"
            else {"decision": decision}
        ),
    )

    assert response.status_code == 409
    assert repository.get_job_by_id(job.job_id).status == starting_status


def test_concurrent_resolution_attempts_only_apply_once(
    api_client: tuple[TestClient, PublicationJob],
) -> None:
    client, job = api_client
    repository = client.app.state.worker.repository
    make_outcome_unknown(job, repository)
    barrier = Barrier(2)

    def resolve(decision: str) -> int:
        body = (
            {"decision": "published", "linkedin_post_id": "urn:li:share:race"}
            if decision == "published"
            else {"decision": "failed"}
        )
        barrier.wait(timeout=5)
        response = client.post(
            RESOLUTION_ENDPOINT.format(job_id=job.job_id),
            headers={"X-API-Key": ADMIN_API_KEY},
            json=body,
        )
        return response.status_code

    with ThreadPoolExecutor(max_workers=2) as executor:
        statuses = list(executor.map(resolve, ("published", "failed")))

    assert sorted(statuses) == [200, 409]
    assert repository.get_job_by_id(job.job_id).status in {"published", "failed"}


@pytest.mark.parametrize("endpoint", JOB_ENDPOINTS)
@pytest.mark.parametrize("api_key", [None, "invalid-admin-api-key"])
def test_job_read_endpoints_reject_missing_or_invalid_api_keys(
    api_client: tuple[TestClient, PublicationJob],
    endpoint: str,
    api_key: str | None,
) -> None:
    client, job = api_client
    path = endpoint.format(job_id=job.job_id)
    headers = {} if api_key is None else {"X-API-Key": api_key}

    response = client.get(path, headers=headers)

    assert response.status_code == 401


@pytest.mark.parametrize("endpoint", JOB_ENDPOINTS)
def test_job_read_endpoints_allow_valid_api_key_and_keep_response_schema(
    api_client: tuple[TestClient, PublicationJob],
    endpoint: str,
) -> None:
    client, job = api_client
    path = endpoint.format(job_id=job.job_id)

    response = client.get(path, headers={"X-API-Key": ADMIN_API_KEY})

    assert response.status_code == 200
    payload = response.json()
    if endpoint == "/jobs":
        assert isinstance(payload, list)
        assert len(payload) == 1
        payload = payload[0]
    assert set(payload) == JOB_RESPONSE_FIELDS
    assert payload["job_id"] == job.job_id
    assert payload["content"] == job.content


@pytest.mark.parametrize("scheduler_enabled", [True, False])
@pytest.mark.asyncio
async def test_lifespan_starts_and_shuts_down_configured_scheduler(
    monkeypatch: pytest.MonkeyPatch,
    scheduler_enabled: bool,
    tmp_path: Path,
) -> None:
    database_url = f"sqlite:///{(tmp_path / 'publishing.sqlite3').as_posix()}"
    events: list[object] = []

    class FakeWorker:
        publishing_enabled = False

        def __init__(self) -> None:
            self.repository = SimpleNamespace(
                recover_stale_scheduled_retries=lambda: events.append(
                    "recover-retries"
                )
                or 0,
                recover_stale_scheduled_slots=lambda: events.append(
                    "recover-slots"
                )
                or 0,
            )

        def recover_interrupted_jobs(self) -> list[PublicationJob]:
            events.append("recover-jobs")
            return []

    class FakeScheduler:
        def start(self) -> None:
            events.append("start")

        def shutdown(self, wait: bool) -> None:
            events.append(("shutdown", wait))

    worker = FakeWorker()
    scheduler = FakeScheduler()
    monkeypatch.setattr(
        main,
        "get_settings",
        lambda: SimpleNamespace(
            scheduler_enabled=scheduler_enabled,
            app_name="Test app",
            database_url=database_url,
            database_path=None,
            resolved_database_path=tmp_path / "publishing.sqlite3",
        ),
    )
    monkeypatch.setattr(main, "PublishingWorker", lambda: worker)

    def build_test_scheduler(received_worker):
        assert received_worker is worker
        events.append("build")
        return scheduler

    monkeypatch.setattr(main, "build_scheduler", build_test_scheduler)
    test_app = FastAPI()

    async with main.lifespan(test_app):
        assert test_app.state.worker is worker
        assert test_app.state.process_lock.is_owned
        assert test_app.state.scheduler is (
            scheduler if scheduler_enabled else None
        )
        if scheduler_enabled:
            assert events == [
                "recover-jobs",
                "recover-retries",
                "recover-slots",
                "build",
                "start",
            ]
        else:
            assert events == [
                "recover-jobs",
                "recover-retries",
                "recover-slots",
            ]

    assert not test_app.state.process_lock.is_owned
    lock_after_shutdown = SQLiteProcessOwnershipLock(database_url)
    lock_after_shutdown.acquire()
    lock_after_shutdown.release()

    if scheduler_enabled:
        assert events == [
            "recover-jobs",
            "recover-retries",
            "recover-slots",
            "build",
            "start",
            ("shutdown", False),
        ]
    else:
        assert events == [
            "recover-jobs",
            "recover-retries",
            "recover-slots",
        ]
