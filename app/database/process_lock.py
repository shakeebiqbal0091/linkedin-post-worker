import sqlite3
from pathlib import Path

from app.database.paths import resolve_database_path


class ProcessOwnershipError(RuntimeError):
    """Raised when another process owns the application's SQLite database."""


class SQLiteProcessOwnershipLock:
    """Hold an exclusive SQLite lock in a companion database for the app lifetime."""

    def __init__(
        self,
        database_url: str | None = None,
        *,
        database_path: str | Path | None = None,
    ) -> None:
        if database_url is not None and database_path is not None:
            raise ValueError("Specify database_url or database_path, not both.")
        self.database_path = resolve_database_path(
            database_url,
            database_path,
        )
        self.lock_path = self.database_path.with_name(
            f"{self.database_path.name}.process-lock.sqlite3"
        )
        self._connection: sqlite3.Connection | None = None

    @property
    def is_owned(self) -> bool:
        return self._connection is not None

    def acquire(self) -> None:
        if self._connection is not None:
            return

        try:
            self.lock_path.parent.mkdir(parents=True, exist_ok=True)
            connection = sqlite3.connect(
                self.lock_path,
                timeout=0,
                isolation_level=None,
            )
        except (OSError, sqlite3.Error):
            raise ProcessOwnershipError(
                "Could not initialize SQLite process ownership; verify the "
                "configured database path's parent is writable."
            ) from None

        try:
            connection.execute("BEGIN EXCLUSIVE")
        except sqlite3.OperationalError as exc:
            connection.close()
            message = str(exc).lower()
            if "locked" in message or "busy" in message:
                raise ProcessOwnershipError(
                    "Another application process already owns this SQLite database."
                ) from None
            raise ProcessOwnershipError(
                "Could not acquire SQLite process ownership; verify database "
                "path permissions and SQLite locking support."
            ) from None
        except sqlite3.Error:
            connection.close()
            raise ProcessOwnershipError(
                "Could not acquire SQLite process ownership; verify database "
                "path permissions and SQLite locking support."
            ) from None

        self._connection = connection

    def release(self) -> None:
        connection = self._connection
        if connection is None:
            return
        try:
            if connection.in_transaction:
                connection.rollback()
        finally:
            connection.close()
            self._connection = None
