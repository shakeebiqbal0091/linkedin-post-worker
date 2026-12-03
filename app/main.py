import logging
import secrets
from contextlib import asynccontextmanager
from typing import get_args
from uuid import uuid4

from fastapi import Depends, FastAPI, Header, HTTPException, Query, Request

from app.agents.publishing_worker import PublishingWorker
from app.config import get_settings
from app.database.publishing_repository import PublicationStatus
from app.schemas.job import JobOut, PublishNowRequest
from app.services.linkedin_service import LinkedInConfigurationError
from app.services.scheduler import (
    SCHEDULE_JOB_ID,
    build_scheduler,
    topic_for_slot,
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s: %(message)s",
)
logger = logging.getLogger(__name__)

STATUSES = get_args(PublicationStatus)


@asynccontextmanager
async def lifespan(app: FastAPI):
    settings = get_settings()
    worker = PublishingWorker()

    # Single-process only: anything still in_progress is a crashed publish.
    for job in worker.recover_interrupted_jobs():
        logger.warning("Recovered job %s -> outcome_unknown. Check LinkedIn.", job.job_id)

    scheduler = build_scheduler(worker) if settings.scheduler_enabled else None
    if scheduler:
        scheduler.start()
        logger.info("Scheduler started (publishing_enabled=%s)", worker.publishing_enabled)

    app.state.worker = worker
    app.state.scheduler = scheduler
    try:
        yield
    finally:
        if scheduler:
            scheduler.shutdown(wait=False)


app = FastAPI(title=get_settings().app_name, lifespan=lifespan)


def require_admin(x_api_key: str | None = Header(default=None)) -> None:
    expected = get_settings().admin_api_key
    if not expected:
        raise HTTPException(503, "ADMIN_API_KEY is not configured.")
    if not x_api_key or not secrets.compare_digest(
        x_api_key.encode(), expected.encode()
    ):
        raise HTTPException(401, "Invalid API key.")


def _worker(request: Request) -> PublishingWorker:
    return request.app.state.worker


@app.get("/health")
def health(request: Request) -> dict:
    worker = _worker(request)
    scheduler = request.app.state.scheduler
    next_run = None
    if scheduler:
        schedule = scheduler.get_job(SCHEDULE_JOB_ID)
        if schedule and schedule.next_run_time:
            next_run = schedule.next_run_time.isoformat()
    return {
        "app": get_settings().app_name,
        "publishing_enabled": worker.publishing_enabled,
        "scheduler_running": bool(scheduler and scheduler.running),
        "next_run": next_run,
        "jobs": {s: len(worker.repository.list_jobs_by_status(s)) for s in STATUSES},
    }


@app.get(
    "/jobs",
    response_model=list[JobOut],
    dependencies=[Depends(require_admin)],
)
def list_jobs(
    request: Request,
    status: PublicationStatus | None = None,
    limit: int = Query(20, ge=1, le=100),
):
    repo = _worker(request).repository
    statuses = [status] if status else STATUSES
    jobs = [job for s in statuses for job in repo.list_jobs_by_status(s)]
    jobs.sort(key=lambda j: j.created_at, reverse=True)
    return jobs[:limit]


@app.get(
    "/jobs/{job_id}",
    response_model=JobOut,
    dependencies=[Depends(require_admin)],
)
def get_job(job_id: str, request: Request):
    job = _worker(request).repository.get_job_by_id(job_id)
    if job is None:
        raise HTTPException(404, "Job not found.")
    return job


@app.post(
    "/jobs/publish-now",
    response_model=JobOut,
    dependencies=[Depends(require_admin)],
)
async def publish_now(request: Request, body: PublishNowRequest | None = None):
    """Generate and (if publishing is enabled) publish immediately.

    Uses a unique key, so it is independent of the scheduled slot.
    """
    topic = (body.topic if body else None) or topic_for_slot()
    try:
        return await _worker(request).run_once(
            idempotency_key=f"manual:{uuid4()}", topic=topic
        )
    except LinkedInConfigurationError as exc:
        raise HTTPException(503, str(exc)) from None
    except ValueError as exc:
        raise HTTPException(422, str(exc)) from None
    except Exception:
        logger.exception("publish-now failed")
        raise HTTPException(502, "Generation or publishing failed; see server logs.") from None


@app.post(
    "/jobs/{job_id}/publish",
    response_model=JobOut,
    dependencies=[Depends(require_admin)],
)
async def publish_pending_job(job_id: str, request: Request):
    """Approve and publish a saved pending draft."""
    worker = _worker(request)
    job = worker.repository.get_job_by_id(job_id)
    if job is None:
        raise HTTPException(404, "Job not found.")
    if job.status != "pending":
        raise HTTPException(409, f"Job is {job.status}; only pending jobs can be published.")
    if not worker.publishing_enabled:
        raise HTTPException(409, "Publishing is disabled (PUBLISHING_ENABLED=false).")
    try:
        return await worker.run_once(idempotency_key=job.idempotency_key)
    except LinkedInConfigurationError as exc:
        raise HTTPException(503, str(exc)) from None