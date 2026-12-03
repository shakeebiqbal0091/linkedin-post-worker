from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
import sqlite3
from typing import Generator, Literal, cast
from urllib.parse import unquote
from uuid import uuid4

from app.config import get_settings


PublicationStatus = Literal[
    "pending",
    "in_progress",
    "published",
    "outcome_unknown",
    "failed",
]

PublicationErrorCode = Literal[
    "content_generation_failed",
    "invalid_content",
    "authentication_failed",
    "rate_limited",
    "timeout",
    "network_error",
    "remote_api_error",
    "outcome_uncertain",
    "unknown_error",
]

_PUBLICATION_STATUSES = frozenset(
    {"pending", "in_progress", "published", "outcome_unknown", "failed"}
)
_ERROR_CODES = frozenset(
    {
        "content_generation_failed",
        "invalid_content",
        "authentication_failed",
        "rate_limited",
        "timeout",
        "network_error",
        "remote_api_error",
        "outcome_uncertain",
        "unknown_error",
    }
)
_POST_ID_PREFIXES = ("urn:li:share:", "urn:li:ugcPost:")


@dataclass(frozen=True)
class PublicationJob:
    """A stored post and its current publishing state."""

    job_id: str
    idempotency_key: str
    content: str
    topic: str
    status: PublicationStatus
    linkedin_post_id: str | None
    created_at: datetime
    updated_at: datetime
    error_code: PublicationErrorCode | None


class PublishingRepositoryError(Exception):
    """Base exception for safe, user-facing repository errors."""


class PublicationJobConflictError(PublishingRepositoryError):
    """Raised when a job ID or idempotency key already exists."""


class PublicationJobNotFoundError(PublishingRepositoryError):
    """Raised when a requested publication job does not exist."""


class InvalidPublicationStateError(PublishingRepositoryError):
    """Raised when a job cannot make the requested state transition."""


class PublishingRepository:
    """Persist publication jobs in a file-backed SQLite database."""

    def __init__(
        self,
        database_url: str | None = None,
        *,
        busy_timeout_seconds: float = 10.0,
    ) -> None:
        if busy_timeout_seconds <= 0:
            raise ValueError("Database busy timeout must be greater than zero.")

        if database_url is None:
            database_url = get_settings().database_url

        self._database_path = str(
            Path(self._path_from_database_url(database_url)).expanduser()
        )
        self._busy_timeout_seconds = busy_timeout_seconds

        try:
            Path(self._database_path).expanduser().parent.mkdir(
                parents=True,
                exist_ok=True,
            )
            self._initialize_database()
        except (OSError, sqlite3.Error):
            raise PublishingRepositoryError(
                "Could not initialize the publishing database."
            ) from None

    @staticmethod
    def _path_from_database_url(database_url: str) -> str:
        prefix = "sqlite:///"
        if not database_url.startswith(prefix):
            raise ValueError(
                "PublishingRepository requires a file-backed SQLite URL."
            )

        database_path = unquote(database_url[len(prefix) :].split("?", 1)[0])
        if not database_path or database_path == ":memory:":
            raise ValueError(
                "PublishingRepository requires a file-backed SQLite database."
            )
        return database_path

    def _connect(self) -> sqlite3.Connection:
        connection = sqlite3.connect(
            self._database_path,
            timeout=self._busy_timeout_seconds,
            isolation_level=None,
        )
        connection.row_factory = sqlite3.Row
        return connection

    @contextmanager
    def _transaction(self) -> Generator[sqlite3.Connection, None, None]:
        connection = self._connect()
        try:
            connection.execute("BEGIN IMMEDIATE")
            yield connection
            connection.commit()
        except BaseException:
            if connection.in_transaction:
                connection.rollback()
            raise
        finally:
            connection.close()

    def _initialize_database(self) -> None:
        with self._transaction() as connection:
            connection.execute(
                """
                CREATE TABLE IF NOT EXISTS publication_jobs (
                    job_id TEXT PRIMARY KEY NOT NULL,
                    idempotency_key TEXT NOT NULL UNIQUE,
                    content TEXT NOT NULL CHECK (length(trim(content)) > 0),
                    topic TEXT NOT NULL CHECK (length(trim(topic)) > 0),
                    status TEXT NOT NULL CHECK (
                        status IN (
                            'pending',
                            'in_progress',
                            'published',
                            'outcome_unknown',
                            'failed'
                        )
                    ),
                    linkedin_post_id TEXT,
                    created_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL,
                    error_code TEXT CHECK (
                        error_code IS NULL OR error_code IN (
                            'content_generation_failed',
                            'invalid_content',
                            'authentication_failed',
                            'rate_limited',
                            'timeout',
                            'network_error',
                            'remote_api_error',
                            'outcome_uncertain',
                            'unknown_error'
                        )
                    ),
                    CHECK (
                        (status = 'published' AND linkedin_post_id IS NOT NULL)
                        OR
                        (status != 'published' AND linkedin_post_id IS NULL)
                    )
                )
                """
            )
            connection.execute(
                """
                CREATE INDEX IF NOT EXISTS idx_publication_jobs_status_created
                ON publication_jobs (status, created_at)
                """
            )

    @staticmethod
    def _utc_now() -> datetime:
        return datetime.now(timezone.utc)

    @staticmethod
    def _to_job(row: sqlite3.Row) -> PublicationJob:
        return PublicationJob(
            job_id=row["job_id"],
            idempotency_key=row["idempotency_key"],
            content=row["content"],
            topic=row["topic"],
            status=cast(PublicationStatus, row["status"]),
            linkedin_post_id=row["linkedin_post_id"],
            created_at=datetime.fromisoformat(row["created_at"]),
            updated_at=datetime.fromisoformat(row["updated_at"]),
            error_code=cast(PublicationErrorCode | None, row["error_code"]),
        )

    @staticmethod
    def _validate_non_empty(value: str, field_name: str) -> None:
        if not value or not value.strip():
            raise ValueError(f"{field_name} cannot be empty.")

    @staticmethod
    def _validate_error_code(error_code: str) -> PublicationErrorCode:
        if error_code not in _ERROR_CODES:
            raise ValueError("Unsupported publication error code.")
        return cast(PublicationErrorCode, error_code)

    def create_job(
        self,
        content: str,
        topic: str,
        idempotency_key: str,
        *,
        job_id: str | None = None,
    ) -> PublicationJob:
        """Create a pending job; duplicate IDs or keys are rejected."""
        self._validate_non_empty(content, "Post content")
        self._validate_non_empty(topic, "Topic")
        self._validate_non_empty(idempotency_key, "Idempotency key")
        idempotency_key = idempotency_key.strip()

        if job_id is None:
            job_id = str(uuid4())
        else:
            self._validate_non_empty(job_id, "Job ID")
            job_id = job_id.strip()

        now = self._utc_now().isoformat()
        try:
            with self._transaction() as connection:
                connection.execute(
                    """
                    INSERT INTO publication_jobs (
                        job_id,
                        idempotency_key,
                        content,
                        topic,
                        status,
                        linkedin_post_id,
                        created_at,
                        updated_at,
                        error_code
                    )
                    VALUES (?, ?, ?, ?, 'pending', NULL, ?, ?, NULL)
                    """,
                    (
                        job_id,
                        idempotency_key,
                        content,
                        topic,
                        now,
                        now,
                    ),
                )
        except sqlite3.IntegrityError:
            raise PublicationJobConflictError(
                "A publication job with this ID or idempotency key already exists."
            ) from None
        except sqlite3.Error:
            raise PublishingRepositoryError(
                "Could not create the publication job."
            ) from None

        return PublicationJob(
            job_id=job_id,
            idempotency_key=idempotency_key,
            content=content,
            topic=topic,
            status="pending",
            linkedin_post_id=None,
            created_at=datetime.fromisoformat(now),
            updated_at=datetime.fromisoformat(now),
            error_code=None,
        )

    def _get_job(
        self,
        column: Literal["job_id", "idempotency_key"],
        value: str,
    ) -> PublicationJob | None:
        self._validate_non_empty(value, column)
        value = value.strip()
        try:
            connection = self._connect()
            try:
                row = connection.execute(
                    f"SELECT * FROM publication_jobs WHERE {column} = ?",
                    (value,),
                ).fetchone()
            finally:
                connection.close()
        except sqlite3.Error:
            raise PublishingRepositoryError(
                "Could not retrieve the publication job."
            ) from None

        return self._to_job(row) if row is not None else None

    def get_job_by_id(self, job_id: str) -> PublicationJob | None:
        """Return a job by its ID, or None when no job matches."""
        return self._get_job("job_id", job_id)

    def get_job_by_idempotency_key(
        self,
        idempotency_key: str,
    ) -> PublicationJob | None:
        """Return a job by its idempotency key, or None when not found."""
        return self._get_job("idempotency_key", idempotency_key)

    def claim_pending_job(self, job_id: str) -> PublicationJob | None:
        """Atomically change a pending job to in_progress, if still pending."""
        self._validate_non_empty(job_id, "Job ID")
        job_id = job_id.strip()
        updated_at = self._utc_now().isoformat()

        try:
            with self._transaction() as connection:
                cursor = connection.execute(
                    """
                    UPDATE publication_jobs
                    SET status = 'in_progress',
                        updated_at = ?,
                        error_code = NULL
                    WHERE job_id = ? AND status = 'pending'
                    """,
                    (updated_at, job_id),
                )
                if cursor.rowcount != 1:
                    return None

                row = connection.execute(
                    "SELECT * FROM publication_jobs WHERE job_id = ?",
                    (job_id,),
                ).fetchone()
                if row is None:
                    raise PublishingRepositoryError(
                        "The claimed publication job could not be retrieved."
                    )
        except sqlite3.Error:
            raise PublishingRepositoryError(
                "Could not claim the publication job."
            ) from None

        return self._to_job(row)

    def _transition_job(
        self,
        job_id: str,
        *,
        allowed_statuses: tuple[PublicationStatus, ...],
        new_status: PublicationStatus,
        linkedin_post_id: str | None,
        error_code: PublicationErrorCode | None,
    ) -> PublicationJob:
        self._validate_non_empty(job_id, "Job ID")
        job_id = job_id.strip()
        updated_at = self._utc_now().isoformat()

        try:
            with self._transaction() as connection:
                row = connection.execute(
                    "SELECT status FROM publication_jobs WHERE job_id = ?",
                    (job_id,),
                ).fetchone()
                if row is None:
                    raise PublicationJobNotFoundError(
                        "The publication job does not exist."
                    )

                current_status = cast(PublicationStatus, row["status"])
                if current_status not in allowed_statuses:
                    raise InvalidPublicationStateError(
                        "The publication job cannot make that state transition."
                    )

                connection.execute(
                    """
                    UPDATE publication_jobs
                    SET status = ?,
                        linkedin_post_id = ?,
                        updated_at = ?,
                        error_code = ?
                    WHERE job_id = ? AND status = ?
                    """,
                    (
                        new_status,
                        linkedin_post_id,
                        updated_at,
                        error_code,
                        job_id,
                        current_status,
                    ),
                )
                updated_row = connection.execute(
                    "SELECT * FROM publication_jobs WHERE job_id = ?",
                    (job_id,),
                ).fetchone()
                if updated_row is None:
                    raise PublishingRepositoryError(
                        "The updated publication job could not be retrieved."
                    )
        except sqlite3.Error:
            raise PublishingRepositoryError(
                "Could not update the publication job."
            ) from None

        return self._to_job(updated_row)

    def mark_published(
        self,
        job_id: str,
        linkedin_post_id: str,
    ) -> PublicationJob:
        """Mark an in-progress job published and save its LinkedIn post ID."""
        self._validate_non_empty(linkedin_post_id, "LinkedIn post ID")
        linkedin_post_id = linkedin_post_id.strip()
        if not any(
            linkedin_post_id.startswith(prefix)
            and linkedin_post_id[len(prefix) :]
            for prefix in _POST_ID_PREFIXES
        ):
            raise ValueError("LinkedIn post ID has an unsupported format.")

        return self._transition_job(
            job_id,
            allowed_statuses=("in_progress",),
            new_status="published",
            linkedin_post_id=linkedin_post_id,
            error_code=None,
        )

    def mark_outcome_unknown(
        self,
        job_id: str,
        error_code: PublicationErrorCode = "outcome_uncertain",
    ) -> PublicationJob:
        """Mark an in-progress job ambiguous so it cannot be retried."""
        safe_error_code = self._validate_error_code(error_code)
        return self._transition_job(
            job_id,
            allowed_statuses=("in_progress",),
            new_status="outcome_unknown",
            linkedin_post_id=None,
            error_code=safe_error_code,
        )

    def mark_failed(
        self,
        job_id: str,
        error_code: PublicationErrorCode = "unknown_error",
    ) -> PublicationJob:
        """Mark a pending or in-progress job failed using a safe error code."""
        safe_error_code = self._validate_error_code(error_code)
        return self._transition_job(
            job_id,
            allowed_statuses=("pending", "in_progress"),
            new_status="failed",
            linkedin_post_id=None,
            error_code=safe_error_code,
        )

    def list_jobs_by_status(
        self,
        status: PublicationStatus,
    ) -> list[PublicationJob]:
        """Return jobs with the requested status, oldest first."""
        if status not in _PUBLICATION_STATUSES:
            raise ValueError("Unsupported publication status.")

        try:
            connection = self._connect()
            try:
                rows = connection.execute(
                    """
                    SELECT * FROM publication_jobs
                    WHERE status = ?
                    ORDER BY created_at ASC, job_id ASC
                    """,
                    (status,),
                ).fetchall()
            finally:
                connection.close()
        except sqlite3.Error:
            raise PublishingRepositoryError(
                "Could not list publication jobs."
            ) from None

        return [self._to_job(row) for row in rows]
