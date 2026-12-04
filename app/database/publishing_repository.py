from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
import sqlite3
from typing import Generator, Literal, cast
from uuid import uuid4

from app.config import get_settings
from app.database.paths import resolve_database_path


CURRENT_SCHEMA_VERSION = 1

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

ScheduledRetryState = Literal[
    "scheduled",
    "running",
    "completed",
    "exhausted",
    "stopped",
]

ScheduledSlotState = Literal[
    "scheduled",
    "running",
    "completed",
    "retry_scheduled",
    "stopped",
]

MAX_SCHEDULED_RETRIES = 2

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


@dataclass(frozen=True)
class ScheduledRetry:
    """A durable retry for one scheduled publication slot."""

    idempotency_key: str
    topic: str
    retry_number: int
    next_retry_at: datetime | None
    state: ScheduledRetryState
    created_at: datetime
    updated_at: datetime


@dataclass(frozen=True)
class ScheduledSlot:
    """A durable intent for one original scheduled fire time."""

    idempotency_key: str
    topic: str
    scheduled_at: datetime
    timezone: str
    state: ScheduledSlotState
    created_at: datetime
    updated_at: datetime


class PublishingRepositoryError(Exception):
    """Base exception for safe, user-facing repository errors."""


class PublicationJobConflictError(PublishingRepositoryError):
    """Raised when a job ID or idempotency key already exists."""


class PublicationJobNotFoundError(PublishingRepositoryError):
    """Raised when a requested publication job does not exist."""


class InvalidPublicationStateError(PublishingRepositoryError):
    """Raised when a job cannot make the requested state transition."""


class ScheduledRetryNotFoundError(PublishingRepositoryError):
    """Raised when a scheduled retry does not exist."""


class ScheduledSlotNotFoundError(PublishingRepositoryError):
    """Raised when a scheduled slot does not exist."""


class InvalidScheduledRetryStateError(PublishingRepositoryError):
    """Raised when a scheduled retry cannot make the requested transition."""


class InvalidScheduledSlotStateError(PublishingRepositoryError):
    """Raised when a scheduled slot cannot make the requested transition."""


class PublishingRepository:
    """Persist publication jobs in a file-backed SQLite database."""

    def __init__(
        self,
        database_url: str | None = None,
        *,
        database_path: str | Path | None = None,
        busy_timeout_seconds: float = 10.0,
    ) -> None:
        if busy_timeout_seconds <= 0:
            raise ValueError("Database busy timeout must be greater than zero.")

        if database_url is not None and database_path is not None:
            raise ValueError("Specify database_url or database_path, not both.")

        if database_url is None and database_path is None:
            settings = get_settings()
            database_url = settings.database_url
            database_path = settings.database_path

        self._database_path = str(
            resolve_database_path(database_url, database_path)
        )
        self._busy_timeout_seconds = busy_timeout_seconds

        try:
            Path(self._database_path).parent.mkdir(parents=True, exist_ok=True)
            self._initialize_database()
        except (OSError, sqlite3.Error) as exc:
            raise PublishingRepositoryError(
                "Could not initialize SQLite database at "
                f"'{self._database_path}'. Check that the path is a file "
                "location and its parent directory is writable."
            ) from exc

    @property
    def database_path(self) -> Path:
        return Path(self._database_path)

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
            version = int(
                connection.execute("PRAGMA user_version").fetchone()[0]
            )
            if version > CURRENT_SCHEMA_VERSION:
                raise PublishingRepositoryError(
                    "The SQLite database schema is newer than this application "
                    f"(database version {version}, supported version "
                    f"{CURRENT_SCHEMA_VERSION})."
                )

            while version < CURRENT_SCHEMA_VERSION:
                migration = {
                    0: self._migrate_0_to_1,
                }.get(version)
                if migration is None:
                    raise PublishingRepositoryError(
                        f"No SQLite migration exists from schema version "
                        f"{version}."
                    )
                migration(connection)
                version += 1
                connection.execute(f"PRAGMA user_version = {version}")

    @staticmethod
    def _migrate_0_to_1(connection: sqlite3.Connection) -> None:
        """Adopt existing databases and create the current tables if needed."""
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
        connection.execute(
            """
            CREATE TABLE IF NOT EXISTS scheduled_retries (
                idempotency_key TEXT PRIMARY KEY NOT NULL,
                topic TEXT NOT NULL CHECK (length(trim(topic)) > 0),
                retry_number INTEGER NOT NULL CHECK (
                    retry_number BETWEEN 1 AND 2
                ),
                next_retry_at TEXT,
                state TEXT NOT NULL CHECK (
                    state IN (
                        'scheduled',
                        'running',
                        'completed',
                        'exhausted',
                        'stopped'
                    )
                ),
                created_at TEXT NOT NULL,
                updated_at TEXT NOT NULL,
                CHECK (
                    (state IN ('scheduled', 'running')
                        AND next_retry_at IS NOT NULL)
                    OR
                    (state IN ('completed', 'exhausted', 'stopped')
                        AND next_retry_at IS NULL)
                )
            )
            """
        )
        connection.execute(
            """
            CREATE INDEX IF NOT EXISTS idx_scheduled_retries_state_time
            ON scheduled_retries (state, next_retry_at)
            """
        )
        connection.execute(
            """
            CREATE TABLE IF NOT EXISTS scheduled_slots (
                idempotency_key TEXT PRIMARY KEY NOT NULL,
                topic TEXT NOT NULL CHECK (length(trim(topic)) > 0),
                scheduled_at TEXT NOT NULL,
                timezone TEXT NOT NULL CHECK (length(trim(timezone)) > 0),
                state TEXT NOT NULL CHECK (
                    state IN (
                        'scheduled',
                        'running',
                        'completed',
                        'retry_scheduled',
                        'stopped'
                    )
                ),
                created_at TEXT NOT NULL,
                updated_at TEXT NOT NULL
            )
            """
        )
        connection.execute(
            """
            CREATE INDEX IF NOT EXISTS idx_scheduled_slots_state_time
            ON scheduled_slots (state, scheduled_at)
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
    def _to_scheduled_retry(row: sqlite3.Row) -> ScheduledRetry:
        next_retry_at = row["next_retry_at"]
        return ScheduledRetry(
            idempotency_key=row["idempotency_key"],
            topic=row["topic"],
            retry_number=row["retry_number"],
            next_retry_at=(
                datetime.fromisoformat(next_retry_at).astimezone(timezone.utc)
                if next_retry_at is not None
                else None
            ),
            state=cast(ScheduledRetryState, row["state"]),
            created_at=datetime.fromisoformat(row["created_at"]),
            updated_at=datetime.fromisoformat(row["updated_at"]),
        )

    @staticmethod
    def _to_scheduled_slot(row: sqlite3.Row) -> ScheduledSlot:
        return ScheduledSlot(
            idempotency_key=row["idempotency_key"],
            topic=row["topic"],
            scheduled_at=datetime.fromisoformat(row["scheduled_at"]).astimezone(
                timezone.utc
            ),
            timezone=row["timezone"],
            state=cast(ScheduledSlotState, row["state"]),
            created_at=datetime.fromisoformat(row["created_at"]),
            updated_at=datetime.fromisoformat(row["updated_at"]),
        )

    @staticmethod
    def _as_utc_timestamp(value: datetime, field_name: str) -> str:
        if value.tzinfo is None or value.utcoffset() is None:
            raise ValueError(f"{field_name} must include a timezone.")
        return value.astimezone(timezone.utc).isoformat(timespec="microseconds")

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

    def get_scheduled_retry(
        self,
        idempotency_key: str,
    ) -> ScheduledRetry | None:
        """Return the durable retry record for a slot, if one exists."""
        self._validate_non_empty(idempotency_key, "Idempotency key")
        try:
            connection = self._connect()
            try:
                row = connection.execute(
                    """
                    SELECT * FROM scheduled_retries
                    WHERE idempotency_key = ?
                    """,
                    (idempotency_key.strip(),),
                ).fetchone()
            finally:
                connection.close()
        except sqlite3.Error:
            raise PublishingRepositoryError(
                "Could not retrieve the scheduled retry."
            ) from None
        return self._to_scheduled_retry(row) if row is not None else None

    def create_or_update_scheduled_retry(
        self,
        idempotency_key: str,
        topic: str,
        retry_number: int,
        next_retry_at: datetime,
    ) -> ScheduledRetry:
        """Create the first retry without resetting an existing slot's budget."""
        self._validate_non_empty(idempotency_key, "Idempotency key")
        self._validate_non_empty(topic, "Topic")
        if retry_number != 1:
            raise ValueError("A slot's first scheduled retry must be number 1.")

        idempotency_key = idempotency_key.strip()
        topic = topic.strip()
        retry_at = self._as_utc_timestamp(next_retry_at, "Next retry time")
        now = self._utc_now().isoformat()
        try:
            with self._transaction() as connection:
                connection.execute(
                    """
                    INSERT INTO scheduled_retries (
                        idempotency_key,
                        topic,
                        retry_number,
                        next_retry_at,
                        state,
                        created_at,
                        updated_at
                    )
                    VALUES (?, ?, 1, ?, 'scheduled', ?, ?)
                    ON CONFLICT(idempotency_key) DO NOTHING
                    """,
                    (idempotency_key, topic, retry_at, now, now),
                )
                row = connection.execute(
                    """
                    SELECT * FROM scheduled_retries
                    WHERE idempotency_key = ?
                    """,
                    (idempotency_key,),
                ).fetchone()
                if row is None:
                    raise PublishingRepositoryError(
                        "The scheduled retry could not be retrieved."
                    )
        except sqlite3.Error:
            raise PublishingRepositoryError(
                "Could not create the scheduled retry."
            ) from None
        return self._to_scheduled_retry(row)

    def create_scheduled_slot(
        self,
        idempotency_key: str,
        topic: str,
        scheduled_at: datetime,
        timezone_name: str,
    ) -> ScheduledSlot:
        """Persist a slot intent without replacing an existing slot's identity."""
        self._validate_non_empty(idempotency_key, "Idempotency key")
        self._validate_non_empty(topic, "Topic")
        self._validate_non_empty(timezone_name, "Timezone")
        key = idempotency_key.strip()
        topic = topic.strip()
        timezone_name = timezone_name.strip()
        scheduled_timestamp = self._as_utc_timestamp(
            scheduled_at,
            "Scheduled fire time",
        )
        now = self._utc_now().isoformat()

        try:
            with self._transaction() as connection:
                connection.execute(
                    """
                    INSERT INTO scheduled_slots (
                        idempotency_key,
                        topic,
                        scheduled_at,
                        timezone,
                        state,
                        created_at,
                        updated_at
                    )
                    VALUES (?, ?, ?, ?, 'scheduled', ?, ?)
                    ON CONFLICT(idempotency_key) DO NOTHING
                    """,
                    (
                        key,
                        topic,
                        scheduled_timestamp,
                        timezone_name,
                        now,
                        now,
                    ),
                )
                row = connection.execute(
                    """
                    SELECT * FROM scheduled_slots
                    WHERE idempotency_key = ?
                    """,
                    (key,),
                ).fetchone()
                if row is None:
                    raise PublishingRepositoryError(
                        "The scheduled slot could not be retrieved."
                    )
                if (
                    row["topic"] != topic
                    or row["timezone"] != timezone_name
                ):
                    raise PublicationJobConflictError(
                        "The scheduled slot key conflicts with an existing slot."
                    )
        except sqlite3.Error:
            raise PublishingRepositoryError(
                "Could not create the scheduled slot."
            ) from None
        return self._to_scheduled_slot(row)

    def get_scheduled_slot(self, idempotency_key: str) -> ScheduledSlot | None:
        self._validate_non_empty(idempotency_key, "Idempotency key")
        try:
            connection = self._connect()
            try:
                row = connection.execute(
                    """
                    SELECT * FROM scheduled_slots
                    WHERE idempotency_key = ?
                    """,
                    (idempotency_key.strip(),),
                ).fetchone()
            finally:
                connection.close()
        except sqlite3.Error:
            raise PublishingRepositoryError(
                "Could not retrieve the scheduled slot."
            ) from None
        return self._to_scheduled_slot(row) if row is not None else None

    def list_recoverable_scheduled_slots(self) -> list[ScheduledSlot]:
        """List scheduled and running intents for startup recovery."""
        try:
            connection = self._connect()
            try:
                rows = connection.execute(
                    """
                    SELECT * FROM scheduled_slots
                    WHERE state IN ('scheduled', 'running')
                    ORDER BY scheduled_at, idempotency_key
                    """
                ).fetchall()
            finally:
                connection.close()
        except sqlite3.Error:
            raise PublishingRepositoryError(
                "Could not list recoverable scheduled slots."
            ) from None
        return [self._to_scheduled_slot(row) for row in rows]

    def recover_stale_scheduled_slots(self) -> int:
        """Requeue claims left by the previous single-process instance."""
        now = self._utc_now().isoformat()
        try:
            with self._transaction() as connection:
                cursor = connection.execute(
                    """
                    UPDATE scheduled_slots
                    SET state = 'scheduled', updated_at = ?
                    WHERE state = 'running'
                    """,
                    (now,),
                )
        except sqlite3.Error:
            raise PublishingRepositoryError(
                "Could not recover interrupted scheduled slots."
            ) from None
        return cursor.rowcount

    def claim_scheduled_slot(
        self,
        idempotency_key: str,
        *,
        now: datetime | None = None,
    ) -> ScheduledSlot | None:
        """Atomically claim a due slot intent before starting generation."""
        self._validate_non_empty(idempotency_key, "Idempotency key")
        claim_time = self._as_utc_timestamp(
            now or self._utc_now(),
            "Claim time",
        )
        updated_at = self._utc_now().isoformat()
        key = idempotency_key.strip()
        try:
            with self._transaction() as connection:
                cursor = connection.execute(
                    """
                    UPDATE scheduled_slots
                    SET state = 'running', updated_at = ?
                    WHERE idempotency_key = ?
                        AND state = 'scheduled'
                        AND scheduled_at <= ?
                    """,
                    (updated_at, key, claim_time),
                )
                if cursor.rowcount != 1:
                    return None
                row = connection.execute(
                    """
                    SELECT * FROM scheduled_slots
                    WHERE idempotency_key = ?
                    """,
                    (key,),
                ).fetchone()
                if row is None:
                    raise PublishingRepositoryError(
                        "The claimed scheduled slot could not be retrieved."
                    )
        except sqlite3.Error:
            raise PublishingRepositoryError(
                "Could not claim the scheduled slot."
            ) from None
        return self._to_scheduled_slot(row)

    def _mark_scheduled_slot_terminal(
        self,
        idempotency_key: str,
        state: Literal["completed", "retry_scheduled", "stopped"],
    ) -> ScheduledSlot:
        self._validate_non_empty(idempotency_key, "Idempotency key")
        key = idempotency_key.strip()
        now = self._utc_now().isoformat()
        try:
            with self._transaction() as connection:
                cursor = connection.execute(
                    """
                    UPDATE scheduled_slots
                    SET state = ?, updated_at = ?
                    WHERE idempotency_key = ?
                        AND state IN ('scheduled', 'running')
                    """,
                    (state, now, key),
                )
                row = connection.execute(
                    """
                    SELECT * FROM scheduled_slots
                    WHERE idempotency_key = ?
                    """,
                    (key,),
                ).fetchone()
                if row is None:
                    raise ScheduledSlotNotFoundError(
                        "The scheduled slot does not exist."
                    )
                if cursor.rowcount != 1 and row["state"] != state:
                    raise InvalidScheduledSlotStateError(
                        "The scheduled slot could not be marked terminal."
                    )
        except sqlite3.Error:
            raise PublishingRepositoryError(
                "Could not update the scheduled slot."
            ) from None
        return self._to_scheduled_slot(row)

    def mark_scheduled_slot_completed(
        self,
        idempotency_key: str,
    ) -> ScheduledSlot:
        return self._mark_scheduled_slot_terminal(idempotency_key, "completed")

    def mark_scheduled_slot_retry_scheduled(
        self,
        idempotency_key: str,
    ) -> ScheduledSlot:
        return self._mark_scheduled_slot_terminal(
            idempotency_key,
            "retry_scheduled",
        )

    def mark_scheduled_slot_stopped(
        self,
        idempotency_key: str,
    ) -> ScheduledSlot:
        return self._mark_scheduled_slot_terminal(idempotency_key, "stopped")

    def list_recoverable_scheduled_retries(self) -> list[ScheduledRetry]:
        """List scheduled and running records; startup reclaims running ones."""
        try:
            connection = self._connect()
            try:
                rows = connection.execute(
                    """
                    SELECT * FROM scheduled_retries
                    WHERE state IN ('scheduled', 'running')
                    ORDER BY next_retry_at, idempotency_key
                    """
                ).fetchall()
            finally:
                connection.close()
        except sqlite3.Error:
            raise PublishingRepositoryError(
                "Could not list scheduled retries."
            ) from None
        return [self._to_scheduled_retry(row) for row in rows]

    def recover_stale_scheduled_retries(self) -> int:
        """Requeue claims left by the previous single-process instance."""
        now = self._utc_now().isoformat()
        try:
            with self._transaction() as connection:
                cursor = connection.execute(
                    """
                    UPDATE scheduled_retries
                    SET state = 'scheduled', updated_at = ?
                    WHERE state = 'running'
                    """,
                    (now,),
                )
        except sqlite3.Error:
            raise PublishingRepositoryError(
                "Could not recover interrupted scheduled retries."
            ) from None
        return cursor.rowcount

    def claim_due_scheduled_retry(
        self,
        idempotency_key: str,
        *,
        now: datetime | None = None,
    ) -> ScheduledRetry | None:
        """Atomically claim a due retry, if no other callback claimed it."""
        self._validate_non_empty(idempotency_key, "Idempotency key")
        claim_time = self._as_utc_timestamp(
            now or self._utc_now(),
            "Claim time",
        )
        updated_at = self._utc_now().isoformat()
        try:
            with self._transaction() as connection:
                cursor = connection.execute(
                    """
                    UPDATE scheduled_retries
                    SET state = 'running', updated_at = ?
                    WHERE idempotency_key = ?
                        AND state = 'scheduled'
                        AND next_retry_at <= ?
                    """,
                    (updated_at, idempotency_key.strip(), claim_time),
                )
                if cursor.rowcount != 1:
                    return None
                row = connection.execute(
                    """
                    SELECT * FROM scheduled_retries
                    WHERE idempotency_key = ?
                    """,
                    (idempotency_key.strip(),),
                ).fetchone()
                if row is None:
                    raise PublishingRepositoryError(
                        "The claimed retry could not be retrieved."
                    )
        except sqlite3.Error:
            raise PublishingRepositoryError(
                "Could not claim the scheduled retry."
            ) from None
        return self._to_scheduled_retry(row)

    def schedule_next_retry(
        self,
        idempotency_key: str,
        retry_number: int,
        next_retry_at: datetime,
    ) -> ScheduledRetry:
        """Advance a running retry to its next allowed delayed attempt."""
        self._validate_non_empty(idempotency_key, "Idempotency key")
        if not 1 <= retry_number <= MAX_SCHEDULED_RETRIES:
            raise ValueError("Retry number exceeds the configured retry limit.")
        retry_at = self._as_utc_timestamp(next_retry_at, "Next retry time")
        updated_at = self._utc_now().isoformat()
        key = idempotency_key.strip()

        try:
            with self._transaction() as connection:
                row = connection.execute(
                    """
                    SELECT retry_number, state FROM scheduled_retries
                    WHERE idempotency_key = ?
                    """,
                    (key,),
                ).fetchone()
                if row is None:
                    raise ScheduledRetryNotFoundError(
                        "The scheduled retry does not exist."
                    )
                if (
                    row["state"] != "running"
                    or retry_number != row["retry_number"] + 1
                ):
                    raise InvalidScheduledRetryStateError(
                        "The scheduled retry cannot advance from its current state."
                    )

                cursor = connection.execute(
                    """
                    UPDATE scheduled_retries
                    SET retry_number = ?,
                        next_retry_at = ?,
                        state = 'scheduled',
                        updated_at = ?
                    WHERE idempotency_key = ?
                        AND state = 'running'
                        AND retry_number = ?
                    """,
                    (
                        retry_number,
                        retry_at,
                        updated_at,
                        key,
                        retry_number - 1,
                    ),
                )
                if cursor.rowcount != 1:
                    raise InvalidScheduledRetryStateError(
                        "The scheduled retry was already advanced."
                    )
                updated_row = connection.execute(
                    "SELECT * FROM scheduled_retries WHERE idempotency_key = ?",
                    (key,),
                ).fetchone()
                if updated_row is None:
                    raise PublishingRepositoryError(
                        "The next scheduled retry could not be retrieved."
                    )
        except sqlite3.Error:
            raise PublishingRepositoryError(
                "Could not schedule the next retry."
            ) from None
        return self._to_scheduled_retry(updated_row)

    def _mark_scheduled_retry_terminal(
        self,
        idempotency_key: str,
        state: Literal["completed", "exhausted", "stopped"],
    ) -> ScheduledRetry:
        self._validate_non_empty(idempotency_key, "Idempotency key")
        key = idempotency_key.strip()
        now = self._utc_now().isoformat()
        try:
            with self._transaction() as connection:
                cursor = connection.execute(
                    """
                    UPDATE scheduled_retries
                    SET state = ?, next_retry_at = NULL, updated_at = ?
                    WHERE idempotency_key = ?
                        AND state IN ('scheduled', 'running')
                    """,
                    (state, now, key),
                )
                row = connection.execute(
                    "SELECT * FROM scheduled_retries WHERE idempotency_key = ?",
                    (key,),
                ).fetchone()
                if row is None:
                    raise ScheduledRetryNotFoundError(
                        "The scheduled retry does not exist."
                    )
                if cursor.rowcount != 1 and row["state"] not in (
                    "completed",
                    "exhausted",
                    "stopped",
                ):
                    raise InvalidScheduledRetryStateError(
                        "The scheduled retry could not be marked terminal."
                    )
        except sqlite3.Error:
            raise PublishingRepositoryError(
                "Could not update the scheduled retry."
            ) from None
        return self._to_scheduled_retry(row)

    def mark_scheduled_retry_completed(
        self,
        idempotency_key: str,
    ) -> ScheduledRetry:
        return self._mark_scheduled_retry_terminal(
            idempotency_key,
            "completed",
        )

    def mark_scheduled_retry_exhausted(
        self,
        idempotency_key: str,
    ) -> ScheduledRetry:
        return self._mark_scheduled_retry_terminal(
            idempotency_key,
            "exhausted",
        )

    def mark_scheduled_retry_stopped(
        self,
        idempotency_key: str,
    ) -> ScheduledRetry:
        return self._mark_scheduled_retry_terminal(
            idempotency_key,
            "stopped",
        )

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
        linkedin_post_id = self._validate_linkedin_post_id(linkedin_post_id)

        return self._transition_job(
            job_id,
            allowed_statuses=("in_progress",),
            new_status="published",
            linkedin_post_id=linkedin_post_id,
            error_code=None,
        )

    @classmethod
    def _validate_linkedin_post_id(cls, linkedin_post_id: str) -> str:
        cls._validate_non_empty(linkedin_post_id, "LinkedIn post ID")
        linkedin_post_id = linkedin_post_id.strip()
        if not any(
            linkedin_post_id.startswith(prefix)
            and linkedin_post_id[len(prefix) :]
            for prefix in _POST_ID_PREFIXES
        ):
            raise ValueError("LinkedIn post ID has an unsupported format.")
        return linkedin_post_id

    def _resolve_outcome_unknown(
        self,
        job_id: str,
        *,
        new_status: Literal["published", "failed"],
        linkedin_post_id: str | None,
    ) -> PublicationJob:
        self._validate_non_empty(job_id, "Job ID")
        job_id = job_id.strip()
        updated_at = self._utc_now().isoformat()

        try:
            with self._transaction() as connection:
                cursor = connection.execute(
                    """
                    UPDATE publication_jobs
                    SET status = ?,
                        linkedin_post_id = ?,
                        updated_at = ?,
                        error_code = CASE
                            WHEN ? = 'published' THEN NULL
                            ELSE error_code
                        END
                    WHERE job_id = ? AND status = 'outcome_unknown'
                    """,
                    (
                        new_status,
                        linkedin_post_id,
                        updated_at,
                        new_status,
                        job_id,
                    ),
                )
                if cursor.rowcount != 1:
                    row = connection.execute(
                        "SELECT status FROM publication_jobs WHERE job_id = ?",
                        (job_id,),
                    ).fetchone()
                    if row is None:
                        raise PublicationJobNotFoundError(
                            "The publication job does not exist."
                        )
                    raise InvalidPublicationStateError(
                        "Only outcome_unknown jobs can be resolved."
                    )

                row = connection.execute(
                    "SELECT * FROM publication_jobs WHERE job_id = ?",
                    (job_id,),
                ).fetchone()
                if row is None:
                    raise PublishingRepositoryError(
                        "The resolved publication job could not be retrieved."
                    )
        except sqlite3.Error:
            raise PublishingRepositoryError(
                "Could not resolve the publication job."
            ) from None

        return self._to_job(row)

    def resolve_outcome_unknown_as_published(
        self,
        job_id: str,
        linkedin_post_id: str,
    ) -> PublicationJob:
        """Resolve an ambiguous job as published using its verified LinkedIn ID."""
        linkedin_post_id = self._validate_linkedin_post_id(linkedin_post_id)
        return self._resolve_outcome_unknown(
            job_id,
            new_status="published",
            linkedin_post_id=linkedin_post_id,
        )

    def resolve_outcome_unknown_as_failed(
        self,
        job_id: str,
    ) -> PublicationJob:
        """Resolve an ambiguous job as failed by explicit operator decision."""
        return self._resolve_outcome_unknown(
            job_id,
            new_status="failed",
            linkedin_post_id=None,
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
