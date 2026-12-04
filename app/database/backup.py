import argparse
from contextlib import closing
import os
from pathlib import Path
import sqlite3
import tempfile

from app.database.paths import resolve_database_path
from app.database.process_lock import (
    ProcessOwnershipError,
    SQLiteProcessOwnershipLock,
)


class DatabaseMaintenanceError(RuntimeError):
    """Raised when a SQLite backup or restore cannot be completed safely."""


def _validate_database(path: Path) -> None:
    if not path.is_file():
        raise DatabaseMaintenanceError(
            "The SQLite source database does not exist or is not a file."
        )
    try:
        with closing(sqlite3.connect(path, timeout=10)) as connection:
            result = connection.execute("PRAGMA integrity_check").fetchone()
    except sqlite3.Error:
        raise DatabaseMaintenanceError(
            "The SQLite source database could not be validated."
        ) from None
    if result is None or result[0] != "ok":
        raise DatabaseMaintenanceError(
            "The SQLite source database failed its integrity check."
        )


def _backup_to_file(source: Path, destination: Path) -> None:
    try:
        with closing(sqlite3.connect(source, timeout=10)) as source_connection:
            with closing(
                sqlite3.connect(destination, timeout=10)
            ) as destination_connection:
                source_connection.backup(destination_connection)
                result = destination_connection.execute(
                    "PRAGMA integrity_check"
                ).fetchone()
                if result is None or result[0] != "ok":
                    raise DatabaseMaintenanceError(
                        "The SQLite backup failed its integrity check."
                    )
    except sqlite3.Error:
        raise DatabaseMaintenanceError(
            "Could not create a consistent SQLite snapshot."
        ) from None


def _temporary_database(destination: Path) -> Path:
    try:
        descriptor, name = tempfile.mkstemp(
            prefix=f".{destination.name}.",
            suffix=".tmp",
            dir=destination.parent,
        )
        os.close(descriptor)
    except OSError:
        raise DatabaseMaintenanceError(
            "Could not create a temporary database in the destination directory."
        ) from None
    return Path(name)


def backup_database(
    database_path: str | Path,
    backup_path: str | Path,
) -> Path:
    source = resolve_database_path(database_path=database_path)
    destination = resolve_database_path(database_path=backup_path)
    if source == destination:
        raise DatabaseMaintenanceError(
            "The backup destination must differ from the live database."
        )
    _validate_database(source)
    if destination.exists():
        raise DatabaseMaintenanceError(
            "The backup destination already exists; choose a new backup path."
        )

    try:
        destination.parent.mkdir(parents=True, exist_ok=True)
    except OSError:
        raise DatabaseMaintenanceError(
            "Could not create the backup destination directory."
        ) from None

    temporary_path = _temporary_database(destination)
    try:
        _backup_to_file(source, temporary_path)
        try:
            os.link(temporary_path, destination)
        except FileExistsError:
            raise DatabaseMaintenanceError(
                "The backup destination already exists; choose a new backup path."
            ) from None
        except OSError:
            raise DatabaseMaintenanceError(
                "Could not safely publish the completed backup file."
            ) from None
    finally:
        temporary_path.unlink(missing_ok=True)

    return destination


def restore_database(
    backup_path: str | Path,
    database_path: str | Path,
) -> Path:
    source = resolve_database_path(database_path=backup_path)
    destination = resolve_database_path(database_path=database_path)
    if source == destination:
        raise DatabaseMaintenanceError(
            "The backup source must differ from the restore destination."
        )
    _validate_database(source)

    lock = SQLiteProcessOwnershipLock(database_path=destination)
    try:
        lock.acquire()
    except ProcessOwnershipError as exc:
        if "already owns" in str(exc):
            raise DatabaseMaintenanceError(
                "Cannot restore while an application process owns the database."
            ) from None
        raise DatabaseMaintenanceError(
            "Could not acquire the database ownership lock for restore; "
            "check the destination path and write permissions."
        ) from None

    temporary_path: Path | None = None
    try:
        sidecars = (
            Path(f"{destination}-wal"),
            Path(f"{destination}-shm"),
            Path(f"{destination}-journal"),
        )
        if any(sidecar.exists() for sidecar in sidecars):
            raise DatabaseMaintenanceError(
                "Cannot restore while SQLite journal sidecar files are present. "
                "Stop the application and resolve the sidecars first."
            )
        try:
            destination.parent.mkdir(parents=True, exist_ok=True)
        except OSError:
            raise DatabaseMaintenanceError(
                "Could not create the restore destination directory."
            ) from None

        temporary_path = _temporary_database(destination)
        _backup_to_file(source, temporary_path)
        try:
            os.replace(temporary_path, destination)
        except OSError:
            raise DatabaseMaintenanceError(
                "Could not atomically install the restored database."
            ) from None
        return destination
    finally:
        if temporary_path is not None:
            temporary_path.unlink(missing_ok=True)
        lock.release()


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Create or restore a consistent SQLite database snapshot."
    )
    commands = parser.add_subparsers(dest="command", required=True)
    backup_parser = commands.add_parser("backup")
    backup_parser.add_argument("--database-path", required=True)
    backup_parser.add_argument("--backup-path", required=True)
    restore_parser = commands.add_parser("restore")
    restore_parser.add_argument("--backup-path", required=True)
    restore_parser.add_argument("--database-path", required=True)
    arguments = parser.parse_args()

    try:
        if arguments.command == "backup":
            backup_database(arguments.database_path, arguments.backup_path)
        else:
            restore_database(arguments.backup_path, arguments.database_path)
    except DatabaseMaintenanceError as exc:
        parser.error(str(exc))


if __name__ == "__main__":
    main()
