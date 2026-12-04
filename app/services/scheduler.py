import asyncio
import logging
from datetime import date, datetime
from zoneinfo import ZoneInfo

from apscheduler.schedulers.asyncio import AsyncIOScheduler
from apscheduler.triggers.cron import CronTrigger

from app.agents.content_worker import CONTENT_TOPICS, LinkedInContentWorker
from app.config import get_settings
from app.database.publishing_repository import (
    PublicationJob,
    PublicationJobConflictError,
    PublishingRepository,
)
from app.schemas.post import LinkedInPost
from app.services import linkedin_service as li
from app.agents.quality_checker import check_post
from app.services.duplicate_checker import find_duplicate, opening_line, recent_post_texts

logger = logging.getLogger(__name__)

SCHEDULER_JOB_ID = "linkedin_publish_cycle"
PUBLISH_DAYS = "mon,wed,fri"
LINKEDIN_MAX_CHARS = 3000
GENERATION_ATTEMPTS = 3
MISFIRE_GRACE_SECONDS = 6 * 3600  # still publish if the machine wakes up late


class ContentGenerationError(Exception):
    """Raised when no valid post could be generated for a slot."""


def slot_key(local_date: date) -> str:
    """One idempotency key per calendar day => at most one post per slot."""
    return f"slot-{local_date.isoformat()}"


def topic_for_date(local_date: date) -> str:
    """Rotate topics deterministically: 3 slots/week through all topics."""
    week_index = (local_date.toordinal() - 1) // 7  # weeks start on Monday
    slot_in_week = min(local_date.weekday() // 2, 2)  # Mon/Wed/Fri -> 0/1/2
    return CONTENT_TOPICS[(week_index * 3 + slot_in_week) % len(CONTENT_TOPICS)]


def topic_for_slot(now: datetime | None = None) -> str:
    """Return the deterministic topic for the current local publishing slot."""
    settings = get_settings()
    tz = ZoneInfo(settings.publish_timezone)
    local_now = now or datetime.now(tz)
    if local_now.tzinfo is None:
        local_now = local_now.replace(tzinfo=tz)
    return topic_for_date(local_now.astimezone(tz).date())


def compose_post_text(post: LinkedInPost) -> str:
    hashtags = []
    for tag in post.hashtags:
        cleaned = "".join(ch for ch in tag if ch.isalnum())
        if cleaned:
            hashtags.append(f"#{cleaned}")

    parts = [post.content.strip(), post.call_to_action.strip(), " ".join(hashtags)]
    text = "\n\n".join(part for part in parts if part)
    if len(text) > LINKEDIN_MAX_CHARS:
        raise ValueError(
            f"Composed post is {len(text)} characters; limit is {LINKEDIN_MAX_CHARS}."
        )
    return text


async def _generate_text(topic: str, repository: PublishingRepository) -> str:
    recent = await asyncio.to_thread(recent_post_texts, repository)
    recent_hooks = [opening_line(text) for text in recent[:10]]
    worker = LinkedInContentWorker()
    feedback: list[str] = []
    last_issues: list[str] = []

    for attempt in range(1, GENERATION_ATTEMPTS + 1):
        try:
            post = await worker.generate_post(
                topic=topic,
                feedback=feedback or None,
                recent_hooks=recent_hooks,
                temperature=0.2 if attempt == 1 else 0.7,
            )
            text = compose_post_text(post)
        except Exception as exc:  # provider, JSON or length failures
            logger.warning("Generation attempt %d/%d failed for %r: %s",
                           attempt, GENERATION_ATTEMPTS, topic, exc)
            last_issues = [str(exc)]
            if isinstance(exc, ValueError):
                feedback = [f"The previous draft was invalid: {exc}"]
            if attempt < GENERATION_ATTEMPTS:
                await asyncio.sleep(2)
            continue

        issues = list(check_post(post).issues)
        duplicate = find_duplicate(text, recent)
        if duplicate:
            issues.append(duplicate.reason)

        if not issues:
            return text

        logger.warning("Draft %d/%d for %r rejected: %s",
                       attempt, GENERATION_ATTEMPTS, topic, "; ".join(issues))
        feedback = issues
        last_issues = issues

    raise ContentGenerationError(
        f"No acceptable post for {topic!r} after {GENERATION_ATTEMPTS} attempts: "
        + "; ".join(last_issues)
    )


async def _publish_job(
    repository: PublishingRepository,
    job: PublicationJob,
) -> PublicationJob | None:
    # Build the service BEFORE claiming: a config problem must not consume the job.
    try:
        service = li.LinkedInService()
    except li.LinkedInConfigurationError as exc:
        logger.error("LinkedIn not configured; job %s stays pending: %s", job.job_id, exc)
        return job

    claimed = await asyncio.to_thread(repository.claim_pending_job, job.job_id)
    if claimed is None:
        logger.info("Job %s was claimed by another worker; skipping.", job.job_id)
        return None

    job_id = claimed.job_id
    fail = lambda code: asyncio.to_thread(repository.mark_failed, job_id, code)
    unknown = lambda code: asyncio.to_thread(repository.mark_outcome_unknown, job_id, code)

    try:
        post_id = await service.publish_post(claimed.content)
    except ValueError:
        return await fail("invalid_content")
    except li.LinkedInAuthenticationError:
        logger.error("LinkedIn rejected the token/permissions. Re-authorize and retry manually.")
        return await fail("authentication_failed")
    except li.LinkedInRateLimitError:
        return await fail("rate_limited")
    except li.LinkedInTimeoutError:
        logger.error("Publish timed out; the post may be live. Check LinkedIn manually.")
        return await unknown("timeout")
    except li.LinkedInNetworkError:
        logger.error("Network error mid-request; the post may be live. Check LinkedIn manually.")
        return await unknown("network_error")
    except li.LinkedInAPIError as exc:
        definitive_rejection = exc.status_code is not None and 400 <= exc.status_code < 500
        return await (fail if definitive_rejection else unknown)("remote_api_error")
    except Exception:
        logger.exception("Unexpected error while publishing job %s", job_id)
        return await unknown("unknown_error")

    try:
        published = await asyncio.to_thread(repository.mark_published, job_id, post_id)
    except Exception:
        # The post IS live; never leave the job claimable.
        logger.exception("Published %s but could not record it for job %s", post_id, job_id)
        return await unknown("outcome_uncertain")

    logger.info("Published job %s as %s", job_id, post_id)
    return published


async def run_publish_cycle(
    now: datetime | None = None,
    repository: PublishingRepository | None = None,
) -> PublicationJob | None:
    """Generate (once per slot) and publish today's post. Safe to call repeatedly."""
    settings = get_settings()
    repository = repository or PublishingRepository()
    local_date = (now or datetime.now(ZoneInfo(settings.publish_timezone))).date()
    key = slot_key(local_date)

    job = await asyncio.to_thread(repository.get_job_by_idempotency_key, key)
    if job is None:
        topic = topic_for_date(local_date)
        text = await _generate_text(topic, repository)
        try:
            job = await asyncio.to_thread(repository.create_job, text, topic, key)
        except PublicationJobConflictError:  # scheduler and /run raced; use the winner
            job = await asyncio.to_thread(repository.get_job_by_idempotency_key, key)
        logger.info("Prepared job %s for slot %s (topic: %s)", job.job_id, key, topic)

    if job.status != "pending":
        logger.info("Slot %s already %s; nothing to do.", key, job.status)
        return job

    if not settings.publishing_enabled:
        logger.info("Draft mode: job %s saved as pending, not published.", job.job_id)
        return job

    return await _publish_job(repository, job)


def recover_interrupted_jobs(repository: PublishingRepository) -> int:
    """Single-process app: any in_progress job at startup is from a crash."""
    jobs = repository.list_jobs_by_status("in_progress")
    for job in jobs:
        repository.mark_outcome_unknown(job.job_id, "outcome_uncertain")
        logger.warning("Job %s was interrupted; marked outcome_unknown (check LinkedIn).", job.job_id)
    return len(jobs)


async def _scheduled_run() -> None:
    try:
        await run_publish_cycle()
    except Exception:
        logger.exception("Scheduled publish cycle failed")


def build_scheduler(_worker=None) -> AsyncIOScheduler:
    settings = get_settings()
    scheduler = AsyncIOScheduler(timezone=settings.publish_timezone)
    scheduler.add_job(
        _scheduled_run,
        CronTrigger(
            day_of_week=PUBLISH_DAYS,
            hour=settings.publish_hour,
            minute=settings.publish_minute,
            timezone=settings.publish_timezone,
        ),
        id=SCHEDULER_JOB_ID,
        max_instances=1,
        coalesce=True,
        misfire_grace_time=MISFIRE_GRACE_SECONDS,
        replace_existing=True,
    )
    return scheduler