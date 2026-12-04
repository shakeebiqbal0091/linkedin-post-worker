import re
from dataclasses import dataclass

from app.database.publishing_repository import PublishingRepository

BODY_SIMILARITY_THRESHOLD = 0.30
HOOK_SIMILARITY_THRESHOLD = 0.60
SHINGLE_SIZE = 3
RECENT_POSTS_LOOKBACK = 30

# Failed jobs never went live, so they cannot be "repeated" to the audience.
_COMPARABLE_STATUSES = ("published", "pending", "in_progress", "outcome_unknown")


@dataclass(frozen=True)
class DuplicateMatch:
    reason: str
    similarity: float


def _words(text: str) -> list[str]:
    return re.findall(r"[a-z0-9']+", text.lower().replace("\u2019", "'"))


def _shingles(words: list[str]) -> set[tuple[str, ...]]:
    if len(words) < SHINGLE_SIZE:
        return {tuple(words)} if words else set()
    return {tuple(words[i : i + SHINGLE_SIZE]) for i in range(len(words) - SHINGLE_SIZE + 1)}


def _jaccard(a: set, b: set) -> float:
    return len(a & b) / len(a | b) if a and b else 0.0


def opening_line(text: str) -> str:
    return next((ln.strip() for ln in text.splitlines() if ln.strip()), "")


def find_duplicate(candidate: str, recent_texts: list[str]) -> DuplicateMatch | None:
    """Return the strongest match against recent posts, or None if original enough."""
    cand_words = _words(candidate)
    cand_shingles = _shingles(cand_words)
    cand_hook = set(_words(opening_line(candidate)))

    best: DuplicateMatch | None = None
    for existing in recent_texts:
        body = _jaccard(cand_shingles, _shingles(_words(existing)))
        if body >= BODY_SIMILARITY_THRESHOLD and (best is None or body > best.similarity):
            best = DuplicateMatch(
                f"The draft is too similar to a recent post (similarity {body:.2f}); use a different angle and example.",
                body,
            )
        hook = _jaccard(cand_hook, set(_words(opening_line(existing))))
        if hook >= HOOK_SIMILARITY_THRESHOLD and (best is None or hook > best.similarity):
            best = DuplicateMatch(
                f"The opening line repeats a recent post's hook (similarity {hook:.2f}); write a different hook.",
                hook,
            )
    return best


def recent_post_texts(
    repository: PublishingRepository,
    limit: int = RECENT_POSTS_LOOKBACK,
) -> list[str]:
    """Newest-first content of the latest comparable jobs (synchronous)."""
    jobs = []
    for status in _COMPARABLE_STATUSES:
        jobs.extend(repository.list_jobs_by_status(status))
    jobs.sort(key=lambda job: job.created_at, reverse=True)
    return [job.content for job in jobs[:limit]]