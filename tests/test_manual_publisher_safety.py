import asyncio
import runpy
from pathlib import Path

import pytest

import app.agents.publishing_worker as publishing_worker


def test_importing_manual_publisher_does_not_execute_publishing(monkeypatch):
    def fail_if_called(*args, **kwargs):
        pytest.fail("Importing the manual publisher must not execute it.")

    monkeypatch.setattr(asyncio, "run", fail_if_called)
    monkeypatch.setattr(publishing_worker, "PublishingWorker", fail_if_called)

    manual_script = Path(__file__).resolve().parents[1] / "publish_worker_manual.py"
    namespace = runpy.run_path(str(manual_script), run_name="manual_publisher_import")

    assert callable(namespace["main"])


def test_pytest_blocks_outbound_network_connections():
    import socket

    with socket.socket() as test_socket:
        with pytest.raises(
            RuntimeError, match="External network access is disabled during pytest"
        ):
            test_socket.connect(("203.0.113.1", 443))

    with pytest.raises(
        RuntimeError, match="External network access is disabled during pytest"
    ):
        socket.getaddrinfo("example.invalid", 443)
