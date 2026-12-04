from pathlib import Path

from app.database.publishing_repository import PublishingRepository
from app.services.duplicate_checker import find_duplicate, recent_post_texts

POST_A = (
    "MCP gives agents a standard way to call tools.\n\n"
    "Instead of writing glue code for every API, you expose capabilities once "
    "and any compatible client can discover and use them at runtime."
)
POST_B = (
    "Why do my LangGraph runs loop forever?\n\n"
    "State reducers decide how updates merge, and a missing stop condition "
    "keeps the graph cycling between two nodes without ever finishing."
)


def test_identical_and_near_identical_posts_are_duplicates() -> None:
    assert find_duplicate(POST_A, [POST_A]) is not None
    assert find_duplicate(POST_A.replace("runtime", "run time"), [POST_A]) is not None


def test_different_posts_are_not_duplicates() -> None:
    assert find_duplicate(POST_B, [POST_A]) is None


def test_repeated_hook_is_flagged() -> None:
    other = POST_B.replace(POST_B.splitlines()[0], POST_A.splitlines()[0])
    match = find_duplicate(other, [POST_A])
    assert match is not None and "hook" in match.reason


def test_recent_post_texts_skips_failed_jobs_and_is_newest_first(tmp_path: Path) -> None:
    repo = PublishingRepository(f"sqlite:///{(tmp_path / 'd.sqlite3').as_posix()}")
    repo.create_job("older pending post", "AI", "k1")
    repo.create_job("newer pending post", "AI", "k2")
    failed = repo.create_job("failed post", "AI", "k3")
    repo.mark_failed(failed.job_id, "invalid_content")

    assert recent_post_texts(repo) == ["newer pending post", "older pending post"]