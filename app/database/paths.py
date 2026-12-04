from pathlib import Path
from urllib.parse import unquote


def configured_database_path(
    database_url: str | None = None,
    database_path: str | Path | None = None,
) -> Path:
    if database_path is not None:
        path = Path(database_path).expanduser()
    elif database_url is not None:
        prefix = "sqlite:///"
        if not database_url.startswith(prefix):
            raise ValueError(
                "The publishing database must use a file-backed SQLite URL."
            )
        raw_path = unquote(database_url[len(prefix) :].split("?", 1)[0])
        if not raw_path or raw_path == ":memory:":
            raise ValueError(
                "The publishing database must be a file-backed SQLite database."
            )
        path = Path(raw_path).expanduser()
    else:
        raise ValueError("A database URL or filesystem path is required.")

    return path


def resolve_database_path(
    database_url: str | None = None,
    database_path: str | Path | None = None,
) -> Path:
    return configured_database_path(database_url, database_path).resolve()
