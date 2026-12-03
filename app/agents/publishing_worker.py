import logging
import re
from datetime import datetime
from zoneinfo import ZoneInfo

from app.agents.content_worker import LinkedInContentWorker
from app.config import get_settings
from app.database.publishing_repository import (
    PublicationJob,
    PublicationJobConflictError,
    PublishingRepository,
)
from app.schemas.post import LinkedInPost
from app.services.linkedin_service import (
    LinkedInAPIError,
    LinkedInAuthenticationError,
    LinkedInNetworkError,
    LinkedInRateLimitError,
    LinkedInService,
    LinkedInTimeoutError,
)

logger = logging.getLogger(__name__)

# LinkedIn "little text" reserved characters. '#' is intentionally excluded
# so hashtags keep working.
_RESERVED = re.compile(r"([\\|{}@\[\]()<>*_~])")


def escape_commentary(text: str) -> str:
    return _RESERVED.sub(r"\\\1", text)

def clean_text(text: str) -> str:
    """Normalize typographic AI tells: em/en dashes, non-breaking hyphens."""
    text = re.sub(r"\s*[\u2014\u2013]\s*", " - ", text)
    return text.replace("\u2011", "-")


def format_post(post: LinkedInPost) -> str:
    parts = [post.content.strip()]
    if post.call_to_action.strip().lower() not in post.content.lower():
        parts.append(post.call_to_action.strip())
    if post.hashtags:
        tags = " ".join(
            t if t.startswith("#") else f"#{t}" for t in post.hashtags[:5]
        )
        parts.append(tags)
    return escape_commentary(clean_text("\n\n".join(parts)))


def slot_key(now: datetime | None = None) -> str:
    """One publishing slot per calendar day in the configured timezone."""
    tz = ZoneInfo(get_settings().publish_timezone)
    return f"post:{(now or datetime.now(tz)).astimezone(tz).date().isoformat()}"


class PublishingWorker:
    def __init__(
        self,
        repository: PublishingRepository | None = None,
        content_worker: LinkedInContentWorker | None = None,
        linkedin_service: LinkedInService | None = None,
        publishing_enabled: bool | None = None,
    ) -> None:
        self.repository = repository or PublishingRepository()
        self.content_worker = content_worker or LinkedInContentWorker()
        self._linkedin_service = linkedin_service
        self.publishing_enabled = (
            get_settings().publishing_enabled
            if publishing_enabled is None
            else publishing_enabled
        )

    def _service(self) -> LinkedInService:
        if self._linkedin_service is None:
            self._linkedin_service = LinkedInService()
        return self._linkedin_service

    def recover_interrupted_jobs(self) -> list[PublicationJob]:
        """Call once at startup (single-process only): a job left in_progress
        means we crashed mid-publish, so the outcome is unknown."""
        recovered = []
        for job in self.repository.list_jobs_by_status("in_progress"):
            logger.warning("Job %s was interrupted; marking outcome_unknown", job.job_id)
            recovered.append(self.repository.mark_outcome_unknown(job.job_id))
        return recovered

    async def run_once(
        self,
        idempotency_key: str | None = None,
        topic: str | None = None,
    ) -> PublicationJob:
        key = idempotency_key or slot_key()

        job = self.repository.get_job_by_idempotency_key(key)
        if job is None:
            job = await self._create_job(key, topic)

        # Only a pending job is ever publishable; everything else is final
        # or needs a human (outcome_unknown).
        if job.status != "pending" or not self.publishing_enabled:
            logger.info("Job %s left as %s (publishing_enabled=%s)",
                        job.job_id, job.status, self.publishing_enabled)
            return job

        service = self._service()  # raises on bad config *before* claiming
        claimed = self.repository.claim_pending_job(job.job_id)
        if claimed is None:  # another worker won the race
            return self.repository.get_job_by_id(job.job_id) or job
        return await self._publish(claimed, service)

    async def _create_job(self, key: str, topic: str | None) -> PublicationJob:
        try:
            post = await self.content_worker.generate_post(topic)
        except Exception:
            logger.exception("Content generation failed for slot %s", key)
            raise
        try:
            return self.repository.create_job(
                content=format_post(post),
                topic=post.topic,
                idempotency_key=key,
            )
        except PublicationJobConflictError:
            existing = self.repository.get_job_by_idempotency_key(key)
            if existing is None:
                raise
            return existing

    async def _publish(
        self, job: PublicationJob, service: LinkedInService
    ) -> PublicationJob:
        repo = self.repository
        try:
            post_id = await service.publish_post(job.content)
        except LinkedInAuthenticationError:
            return repo.mark_failed(job.job_id, "authentication_failed")
        except LinkedInRateLimitError:
            return repo.mark_failed(job.job_id, "rate_limited")
        except LinkedInTimeoutError:
            return repo.mark_outcome_unknown(job.job_id, "timeout")
        except LinkedInNetworkError:
            return repo.mark_outcome_unknown(job.job_id, "network_error")
        except LinkedInAPIError as exc:
            # 4xx = definitively rejected. 5xx / 201-without-ID = ambiguous.
            if exc.status_code is not None and 400 <= exc.status_code < 500:
                return repo.mark_failed(job.job_id, "remote_api_error")
            return repo.mark_outcome_unknown(job.job_id, "remote_api_error")
        except ValueError:
            return repo.mark_failed(job.job_id, "invalid_content")
        except Exception:
            logger.exception("Unexpected publish error for job %s", job.job_id)
            return repo.mark_outcome_unknown(job.job_id, "outcome_uncertain")

        try:
            published = repo.mark_published(job.job_id, post_id)
        except ValueError:
            # Published on LinkedIn but the ID format is unexpected.
            logger.error("Job %s published with unsupported ID %r", job.job_id, post_id)
            return repo.mark_outcome_unknown(job.job_id, "outcome_uncertain")
        logger.info("Job %s published as %s", job.job_id, post_id)
        return published