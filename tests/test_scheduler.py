from datetime import datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from zoneinfo import ZoneInfo

import pytest

import app.services.scheduler as scheduler
from app.agents.content_worker import CONTENT_TOPICS
from app.database.publishing_repository import PublishingRepository
from app.schemas.post import LinkedInPost

TZ = ZoneInfo("Asia/Karachi")
MONDAY = datetime(2026, 12, 7, 10, 0, tzinfo=TZ)


@pytest.fixture
def repository(tmp_path: Path) -> PublishingRepository:
    return PublishingRepository(f"sqlite:///{(tmp_path / 'w.sqlite3').as_posix()}")


@pytest.fixture
def configure(monkeypatch: pytest.MonkeyPatch):
    def apply(publishing_enabled: bool) -> None:
        monkeypatch.setattr(
            scheduler,
            "get_settings",
            lambda: SimpleNamespace(
                publish_timezone="Asia/Karachi",
                publishing_enabled=publishing_enabled,
                publish_hour=10,
                publish_minute=0,
            ),
        )

        class FakeWorker:
            async def generate_post(self, topic=None, **kwargs) -> LinkedInPost:
                return LinkedInPost(
                    title="Agents in practice",
                    topic=topic or "AI",
                    content=(
                        "Agents need tools to be useful.\n\n"
                        + "MCP (Model Context Protocol) lets agents discover tools at runtime. " * 7
                    ),
                    hashtags=["AI", "#MCP", "bad tag!"],
                    content_type="educational",
                    call_to_action="What are you building?",
                )

        monkeypatch.setattr(scheduler, "LinkedInContentWorker", FakeWorker)

    return apply


def install_service(monkeypatch: pytest.MonkeyPatch, outcome) -> list[str]:
    calls: list[str] = []

    class FakeService:
        async def publish_post(self, content: str) -> str:
            calls.append(content)
            if isinstance(outcome, Exception):
                raise outcome
            return outcome

    monkeypatch.setattr(scheduler.li, "LinkedInService", FakeService)
    return calls


@pytest.mark.asyncio
async def test_draft_mode_saves_pending_job_without_publishing(repository, configure, monkeypatch):
    configure(False)
    calls = install_service(monkeypatch, "urn:li:share:1")

    job = await scheduler.run_publish_cycle(MONDAY, repository)

    assert job.status == "pending"
    assert calls == []
    assert "#AI #MCP #badtag" in job.content


@pytest.mark.asyncio
async def test_publishes_once_per_slot(repository, configure, monkeypatch):
    configure(True)
    calls = install_service(monkeypatch, "urn:li:share:1")

    first = await scheduler.run_publish_cycle(MONDAY, repository)
    second = await scheduler.run_publish_cycle(MONDAY, repository)

    assert first.status == "published"
    assert second.job_id == first.job_id
    assert len(calls) == 1


@pytest.mark.asyncio
async def test_timeout_marks_outcome_unknown_and_is_never_retried(repository, configure, monkeypatch):
    configure(True)
    calls = install_service(monkeypatch, scheduler.li.LinkedInTimeoutError("t"))

    job = await scheduler.run_publish_cycle(MONDAY, repository)
    again = await scheduler.run_publish_cycle(MONDAY, repository)

    assert job.status == "outcome_unknown" and job.error_code == "timeout"
    assert again.status == "outcome_unknown"
    assert len(calls) == 1

@pytest.mark.asyncio
async def test_rejected_draft_is_regenerated_with_feedback(repository, configure, monkeypatch):
    configure(False)
    calls: list[dict] = []
    good_worker = scheduler.LinkedInContentWorker  # fake installed by configure

    class FlakyWorker:
        async def generate_post(self, topic=None, **kwargs):
            calls.append(kwargs)
            post = await good_worker().generate_post(topic=topic)
            if len(calls) == 1:  # first draft contains a banned cliché
                return post.model_copy(update={"content": post.content + " A real game-changer."})
            return post

    monkeypatch.setattr(scheduler, "LinkedInContentWorker", FlakyWorker)

    job = await scheduler.run_publish_cycle(MONDAY, repository)

    assert job.status == "pending"
    assert len(calls) == 2
    assert calls[0]["feedback"] is None
    assert any("cliché" in issue for issue in calls[1]["feedback"])
    assert calls[1]["temperature"] > calls[0]["temperature"]

@pytest.mark.asyncio
async def test_exhausted_attempts_raise_and_save_nothing(repository, configure, monkeypatch):
    configure(False)

    class BadWorker:
        async def generate_post(self, topic=None, **kwargs):
            return LinkedInPost(
                title="Too short", topic="AI", content="x" * 120,
                hashtags=["AI"], content_type="opinion", call_to_action="Thoughts?",
            )

    monkeypatch.setattr(scheduler, "LinkedInContentWorker", BadWorker)

    with pytest.raises(scheduler.ContentGenerationError):
        await scheduler.run_publish_cycle(MONDAY, repository)
    assert repository.list_jobs_by_status("pending") == []
    

@pytest.mark.asyncio
async def test_auth_failure_is_a_definitive_failure(repository, configure, monkeypatch):
    configure(True)
    install_service(monkeypatch, scheduler.li.LinkedInAuthenticationError("x"))

    job = await scheduler.run_publish_cycle(MONDAY, repository)

    assert job.status == "failed" and job.error_code == "authentication_failed"


def test_topics_rotate_through_all_topics_over_three_weeks():
    days = [MONDAY + timedelta(days=7 * w + d) for w in range(3) for d in (0, 2, 4)]
    topics = [scheduler.topic_for_date(d.date()) for d in days]
    assert sorted(topics) == sorted(CONTENT_TOPICS)


def test_recover_interrupted_jobs(repository):
    job = repository.create_job("Some post content", "AI", "k")
    repository.claim_pending_job(job.job_id)

    assert scheduler.recover_interrupted_jobs(repository) == 1
    assert repository.get_job_by_id(job.job_id).status == "outcome_unknown"