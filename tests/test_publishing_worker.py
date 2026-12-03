from pathlib import Path

import pytest

from app.agents.publishing_worker import (
    PublishingWorker,
    escape_commentary,
    format_post,
)
from app.database.publishing_repository import PublishingRepository
from app.agents.content_worker import LinkedInContentWorker
from app.agents.publishing_worker import clean_text
from app.schemas.post import LinkedInPost
from app.services import linkedin_service as ls

def test_clean_text_normalizes_dashes_and_hyphens():
    assert clean_text("agent\u2014think of it e\u2011commerce") == "agent - think of it e-commerce"


@pytest.mark.parametrize(
    "text",
    [
        "In practice, I built a Python worker.",
        "We've deployed this at our company.",
        "In my experience this works.",
    ],
)
def test_fabricated_experience_is_flagged(text):
    post = make_post().model_copy(update={"content": text + " filler" * 20})
    assert LinkedInContentWorker._rule_violations(post)


def test_learning_voice_is_allowed():
    post = make_post().model_copy(
        update={"content": "I'm learning how LangGraph models state. " * 4}
    )
    assert not LinkedInContentWorker._rule_violations(post)

    
def make_post() -> LinkedInPost:
    return LinkedInPost(
        title="AI Workers explained",
        topic="AI Workers",
        content="An AI Worker (agent) runs a loop: observe, decide, act. " * 3,
        hashtags=["AI", "#Python"],
        content_type="educational",
        call_to_action="What would you automate first?",
    )


class FakeContent:
    def __init__(self):
        self.calls = 0

    async def generate_post(self, topic=None):
        self.calls += 1
        return make_post()


class FakeService:
    def __init__(self, result=None, error=None):
        self.result, self.error, self.calls = result, error, 0

    async def publish_post(self, content):
        self.calls += 1
        if self.error:
            raise self.error
        return self.result


@pytest.fixture
def repo(tmp_path: Path) -> PublishingRepository:
    return PublishingRepository(f"sqlite:///{(tmp_path / 'w.sqlite3').as_posix()}")


def worker(repo, service, enabled=True, content=None):
    return PublishingWorker(
        repository=repo,
        content_worker=content or FakeContent(),
        linkedin_service=service,
        publishing_enabled=enabled,
    )


def test_escape_and_format():
    assert escape_commentary("a (b) [c] _d_") == r"a \(b\) \[c\] \_d\_"
    text = format_post(make_post())
    assert text.endswith("#AI #Python") and r"\(agent\)" in text


@pytest.mark.asyncio
async def test_success_publishes_once_per_key(repo):
    svc = FakeService(result="urn:li:share:1")
    w = worker(repo, svc)
    job = await w.run_once("k1")
    again = await w.run_once("k1")
    assert job.status == "published" and again.job_id == job.job_id
    assert svc.calls == 1 and w.content_worker.calls == 1


@pytest.mark.asyncio
async def test_draft_mode_saves_pending_without_service(repo):
    w = worker(repo, service=None, enabled=False)
    job = await w.run_once("k1")
    assert job.status == "pending"


@pytest.mark.parametrize(
    ("error", "status", "code"),
    [
        (ls.LinkedInAuthenticationError("x"), "failed", "authentication_failed"),
        (ls.LinkedInRateLimitError("x"), "failed", "rate_limited"),
        (ls.LinkedInTimeoutError("x"), "outcome_unknown", "timeout"),
        (ls.LinkedInNetworkError("x"), "outcome_unknown", "network_error"),
        (ls.LinkedInAPIError("x", status_code=422), "failed", "remote_api_error"),
        (ls.LinkedInAPIError("x", status_code=500), "outcome_unknown", "remote_api_error"),
        (ls.LinkedInAPIError("x", status_code=201), "outcome_unknown", "remote_api_error"),
    ],
)
@pytest.mark.asyncio
async def test_error_mapping(repo, error, status, code):
    job = await worker(repo, FakeService(error=error)).run_once("k1")
    assert (job.status, job.error_code) == (status, code)


@pytest.mark.asyncio
async def test_unknown_outcome_is_never_retried(repo):
    svc = FakeService(error=ls.LinkedInTimeoutError("x"))
    w = worker(repo, svc)
    await w.run_once("k1")
    await w.run_once("k1")
    assert svc.calls == 1


@pytest.mark.asyncio
async def test_unexpected_post_id_format_is_unknown(repo):
    job = await worker(repo, FakeService(result="weird-id")).run_once("k1")
    assert job.status == "outcome_unknown"


def test_recover_interrupted_jobs(repo):
    j = repo.create_job("content", "topic", "k1")
    repo.claim_pending_job(j.job_id)
    recovered = worker(repo, FakeService()).recover_interrupted_jobs()
    assert [r.status for r in recovered] == ["outcome_unknown"]