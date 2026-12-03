from collections.abc import Iterator
from pathlib import Path
from types import SimpleNamespace

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from app import main
from app.database.publishing_repository import PublicationJob, PublishingRepository


ADMIN_API_KEY = "test-admin-api-key"
JOB_ENDPOINTS = ("/jobs", "/jobs/{job_id}")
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
        if getattr(route, "path", None) in JOB_ENDPOINTS
    )
    test_app.state.worker = SimpleNamespace(repository=repository)

    with TestClient(test_app) as client:
        yield client, job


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
