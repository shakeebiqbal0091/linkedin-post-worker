import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import pytest
from fastapi import FastAPI

from app import main
from app.database.process_lock import (
    ProcessOwnershipError,
    SQLiteProcessOwnershipLock,
)


def start_lock_holder(
    database_url: str,
    *,
    crash_after_acquire: bool = False,
) -> subprocess.Popen[str]:
    release_code = (
        "import sys; sys.stdin.readline(); lock.release()"
        if not crash_after_acquire
        else "import os; os._exit(0)"
    )
    script = (
        "import sys; "
        "from app.database.process_lock import SQLiteProcessOwnershipLock; "
        "lock = SQLiteProcessOwnershipLock(sys.argv[1]); "
        "lock.acquire(); print('ready', flush=True); "
        f"{release_code}"
    )
    return subprocess.Popen(
        [sys.executable, "-c", script, database_url],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
    )


def wait_for_lock_holder(process: subprocess.Popen[str]) -> None:
    assert process.stdout is not None
    with ThreadPoolExecutor(max_workers=1) as executor:
        line = executor.submit(process.stdout.readline).result(timeout=10)
    assert line.strip() == "ready"


def release_lock_holder(process: subprocess.Popen[str]) -> None:
    if process.poll() is None and process.stdin is not None:
        process.stdin.write("release\n")
        process.stdin.flush()
    process.wait(timeout=10)


def test_second_process_cannot_acquire_owned_database_lock(
    tmp_path: Path,
) -> None:
    database_url = f"sqlite:///{(tmp_path / 'publishing.sqlite3').as_posix()}"
    owner = start_lock_holder(database_url)
    try:
        wait_for_lock_holder(owner)
        with pytest.raises(ProcessOwnershipError, match="already owns"):
            SQLiteProcessOwnershipLock(database_url).acquire()
    finally:
        release_lock_holder(owner)

    restarted_lock = SQLiteProcessOwnershipLock(database_url)
    restarted_lock.acquire()
    assert restarted_lock.is_owned
    restarted_lock.release()
    assert not restarted_lock.is_owned


def test_process_crash_releases_stale_sqlite_lock(tmp_path: Path) -> None:
    database_url = f"sqlite:///{(tmp_path / 'publishing.sqlite3').as_posix()}"
    crashed_owner = start_lock_holder(
        database_url,
        crash_after_acquire=True,
    )
    wait_for_lock_holder(crashed_owner)
    assert crashed_owner.wait(timeout=10) == 0

    restarted_lock = SQLiteProcessOwnershipLock(database_url)
    restarted_lock.acquire()
    assert restarted_lock.is_owned
    restarted_lock.release()


@pytest.mark.asyncio
async def test_second_application_startup_fails_before_recovery_or_scheduler(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    database_url = f"sqlite:///{(tmp_path / 'publishing.sqlite3').as_posix()}"
    owner = start_lock_holder(database_url)
    try:
        wait_for_lock_holder(owner)
        worker_construction_attempted = False

        def unexpected_worker_construction():
            nonlocal worker_construction_attempted
            worker_construction_attempted = True
            raise AssertionError("A rejected instance must not initialize a worker.")

        monkeypatch.setattr(
            main,
            "get_settings",
            lambda: type(
                "TestSettings",
                (),
                {
                    "database_url": database_url,
                    "database_path": None,
                    "resolved_database_path": (
                        tmp_path / "publishing.sqlite3"
                    ),
                    "scheduler_enabled": True,
                },
            )(),
        )
        monkeypatch.setattr(
            main,
            "PublishingWorker",
            unexpected_worker_construction,
        )

        with pytest.raises(ProcessOwnershipError, match="already owns"):
            async with main.lifespan(FastAPI()):
                pytest.fail("A second process must not enter application lifespan.")

        assert not worker_construction_attempted
    finally:
        release_lock_holder(owner)
