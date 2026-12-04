from datetime import datetime
from typing import Annotated, Literal

from pydantic import BaseModel, ConfigDict, Field

from app.database.publishing_repository import PublicationStatus


class JobOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    job_id: str
    idempotency_key: str
    topic: str
    status: PublicationStatus
    linkedin_post_id: str | None
    error_code: str | None
    created_at: datetime
    updated_at: datetime
    content: str


class PublishNowRequest(BaseModel):
    topic: str | None = Field(default=None, min_length=2, max_length=100)


class ResolveAsPublishedRequest(BaseModel):
    decision: Literal["published"]
    linkedin_post_id: str = Field(min_length=1)


class ResolveAsFailedRequest(BaseModel):
    decision: Literal["failed"]


OutcomeUnknownResolutionRequest = Annotated[
    ResolveAsPublishedRequest | ResolveAsFailedRequest,
    Field(discriminator="decision"),
]