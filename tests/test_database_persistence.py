import sqlite3
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest
from pydantic import ValidationError

from app.config import Settings
from app.database import publishing_repository
from app.database.backup import (
    DatabaseMaintenanceError,
    backup_database,
    restore_database,
)
from app.database.process_lock import SQLiteProcessOwnershipLock
from app.database.publishing_repository import (
    CURRENT_SCHEMA_VERSION,
    PublicationJob,
    PublishingRepository,
    PublishingRepositoryError,
)


def create_database_content(
    repository: PublishingRepository,
    key: str = "post:2026-12-04",
) -> PublicationJob:
    job = repository.create_job(
        content="A persisted post for backup and migration tests.",
        topic="Database reliability",
        idempotency_key=key,
    )
    assert repository.claim_pending_job(job.job_id) is not None
    job = repository.mark_outcome_unknown(job.job_id)
    retry_key = f"{key}:retry"
    repository.create_or_update_scheduled_retry(
        retry_key,
        "Database reliability",
        1,
        datetime.now(timezone.utc) + timedelta(minutes=5),
    )
    repository.create_scheduled_slot(
        retry_key,
        "Database reliability",
        datetime.now(timezone.utc),
        "UTC",
    )
    return job


def test_production_settings_require_an_absolute_database_location() -> None:
    with pytest.raises(ValidationError, match="DATABASE_PATH must be absolute"):
        Settings(
            _env_file=None,
            groq_api_key="test-only",
            app_env="production",
            database_url="sqlite:///./relative.db",
        )

    with pytest.raises(ValidationError, match="DATABASE_PATH must be absolute"):
        Settings(
            _env_file=None,
            groq_api_key="test-only",
            app_env="production",
            database_path=Path("relative.db"),
        )


def test_absolute_database_path_can_be_configured_through_environment(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    database_path = tmp_path / "persistent" / "worker.sqlite3"
    monkeypatch.setenv("APP_ENV", "production")
    monkeypatch.setenv("DATABASE_PATH", str(database_path))
    monkeypatch.setenv("GROQ_API_KEY", "test-only")

    settings = Settings(_env_file=None)

    assert settings.resolved_database_path == database_path.resolve()


def test_explicit_database_path_is_shared_by_repository_and_process_lock(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    configured_path = tmp_path / "persistent" / "worker.sqlite3"
    settings = Settings(
        _env_file=None,
        groq_api_key="test-only",
        app_env="production",
        database_path=configured_path,
    )
    monkeypatch.setattr(publishing_repository, "get_settings", lambda: settings)

    repository = PublishingRepository()
    process_lock = SQLiteProcessOwnershipLock(
        database_path=settings.resolved_database_path
    )

    assert repository.database_path == configured_path.resolve()
    assert process_lock.database_path == repository.database_path
    assert process_lock.lock_path == configured_path.with_name(
        "worker.sqlite3.process-lock.sqlite3"
    ).resolve()


def test_repository_reports_an_unwritable_database_location(
    tmp_path: Path,
) -> None:
    database_path = tmp_path / "database-is-a-directory"
    database_path.mkdir()

    with pytest.raises(
        PublishingRepositoryError,
        match="parent directory is writable",
    ):
        PublishingRepository(database_path=database_path)


def test_sqlite_backup_preserves_jobs_retries_slots_and_schema(
    tmp_path: Path,
) -> None:
    database_path = tmp_path / "worker.sqlite3"
    backup_path = tmp_path / "backups" / "worker-2026-12-04.sqlite3"
    repository = PublishingRepository(database_path=database_path)
    original_job = create_database_content(repository)

    created_backup = backup_database(database_path, backup_path)
    backup_repository = PublishingRepository(database_path=created_backup)

    assert backup_repository.get_job_by_id(original_job.job_id) == original_job
    assert (
        backup_repository.get_scheduled_retry(
            f"{original_job.idempotency_key}:retry"
        )
        == repository.get_scheduled_retry(
            f"{original_job.idempotency_key}:retry"
        )
    )
    assert (
        backup_repository.get_scheduled_slot(
            f"{original_job.idempotency_key}:retry"
        )
        == repository.get_scheduled_slot(
            f"{original_job.idempotency_key}:retry"
        )
    )
    with sqlite3.connect(created_backup) as connection:
        assert connection.execute("PRAGMA user_version").fetchone()[0] == (
            CURRENT_SCHEMA_VERSION
        )

    with pytest.raises(DatabaseMaintenanceError, match="already exists"):
        backup_database(database_path, backup_path)


def test_restore_atomically_replaces_an_inactive_database(
    tmp_path: Path,
) -> None:
    source_path = tmp_path / "source.sqlite3"
    backup_path = tmp_path / "backup.sqlite3"
    destination_path = tmp_path / "destination.sqlite3"
    source_repository = PublishingRepository(database_path=source_path)
    restored_job = create_database_content(source_repository, "source-slot")
    backup_database(source_path, backup_path)

    old_repository = PublishingRepository(database_path=destination_path)
    old_job = old_repository.create_job(
        "An old inactive database record.",
        "Old data",
        "old-slot",
    )

    assert restore_database(backup_path, destination_path) == (
        destination_path.resolve()
    )
    restored_repository = PublishingRepository(database_path=destination_path)

    assert restored_repository.get_job_by_id(restored_job.job_id) == restored_job
    assert restored_repository.get_job_by_id(old_job.job_id) is None
    assert restored_repository.get_scheduled_retry("source-slot:retry") is not None
    assert restored_repository.get_scheduled_slot("source-slot:retry") is not None


def test_restore_refuses_to_replace_a_database_owned_by_an_application(
    tmp_path: Path,
) -> None:
    source_path = tmp_path / "source.sqlite3"
    backup_path = tmp_path / "backup.sqlite3"
    destination_path = tmp_path / "destination.sqlite3"
    PublishingRepository(database_path=source_path)
    backup_database(source_path, backup_path)

    target_repository = PublishingRepository(database_path=destination_path)
    existing_job = target_repository.create_job(
        "Keep the active database unchanged.",
        "Active data",
        "active-slot",
    )
    lock = SQLiteProcessOwnershipLock(database_path=destination_path)
    lock.acquire()
    try:
        with pytest.raises(
            DatabaseMaintenanceError,
            match="application process owns",
        ):
            restore_database(backup_path, destination_path)
        assert target_repository.get_job_by_id(existing_job.job_id) == existing_job
    finally:
        lock.release()


def test_restore_refuses_database_with_sqlite_journal_sidecars(
    tmp_path: Path,
) -> None:
    source_path = tmp_path / "source.sqlite3"
    backup_path = tmp_path / "backup.sqlite3"
    destination_path = tmp_path / "destination.sqlite3"
    PublishingRepository(database_path=source_path)
    backup_database(source_path, backup_path)

    target_repository = PublishingRepository(database_path=destination_path)
    existing_job = target_repository.create_job(
        "Preserve the database with pending journal state.",
        "Recovery safety",
        "journal-slot",
    )
    journal_path = Path(f"{destination_path}-journal")
    journal_path.write_bytes(b"pending journal")

    with pytest.raises(DatabaseMaintenanceError, match="journal sidecar"):
        restore_database(backup_path, destination_path)

    journal_path.unlink()
    assert target_repository.get_job_by_id(existing_job.job_id) == existing_job


def test_restore_reports_invalid_destination_permissions(
    tmp_path: Path,
) -> None:
    source_path = tmp_path / "source.sqlite3"
    backup_path = tmp_path / "backup.sqlite3"
    PublishingRepository(database_path=source_path)
    backup_database(source_path, backup_path)
    invalid_parent = tmp_path / "not-a-directory"
    invalid_parent.write_text("not a directory")

    with pytest.raises(
        DatabaseMaintenanceError,
        match="destination path and write permissions",
    ):
        restore_database(
            backup_path,
            invalid_parent / "destination.sqlite3",
        )


def test_existing_schema_is_adopted_transactionally_without_data_loss(
    tmp_path: Path,
) -> None:
    database_path = tmp_path / "legacy.sqlite3"
    original_repository = PublishingRepository(database_path=database_path)
    original_job = create_database_content(original_repository, "legacy-slot")
    with sqlite3.connect(database_path) as connection:
        connection.execute("PRAGMA user_version = 0")

    migrated_repository = PublishingRepository(database_path=database_path)

    assert migrated_repository.get_job_by_id(original_job.job_id) == original_job
    assert migrated_repository.get_scheduled_retry("legacy-slot:retry") is not None
    assert migrated_repository.get_scheduled_slot("legacy-slot:retry") is not None
    with sqlite3.connect(database_path) as connection:
        assert connection.execute("PRAGMA user_version").fetchone()[0] == (
            CURRENT_SCHEMA_VERSION
        )


def test_newer_unknown_schema_is_rejected_without_downgrade(
    tmp_path: Path,
) -> None:
    database_path = tmp_path / "future.sqlite3"
    repository = PublishingRepository(database_path=database_path)
    original_job = create_database_content(repository, "future-slot")
    with sqlite3.connect(database_path) as connection:
        connection.execute("PRAGMA user_version = 99")

    with pytest.raises(PublishingRepositoryError, match="newer than this"):
        PublishingRepository(database_path=database_path)

    with sqlite3.connect(database_path) as connection:
        assert connection.execute("PRAGMA user_version").fetchone()[0] == 99
        assert connection.execute(
            "SELECT job_id FROM publication_jobs WHERE job_id = ?",
            (original_job.job_id,),
        ).fetchone() is not None
