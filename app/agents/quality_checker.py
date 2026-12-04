import re
from dataclasses import dataclass, field

from app.schemas.post import LinkedInPost

MIN_CHARS = 400
MAX_CHARS = 2800
MAX_HOOK_CHARS = 200  # LinkedIn truncates the feed preview around here
MIN_HASHTAGS = 3
MAX_HASHTAGS = 8
MAX_HASHTAG_CHARS = 30

BANNED_PHRASES = (
    "in today's fast-paced",
    "in the ever-evolving",
    "game-changer",
    "game changer",
    "revolutioniz",
    "unlock the power",
    "supercharge",
    "delve",
    "i'm thrilled",
    "i am thrilled",
    "excited to announce",
    "buckle up",
    "let that sink in",
    "as an ai",
)

# The author is learning these technologies; the post must not claim otherwise.
FABRICATED_EXPERIENCE_PATTERNS = (
    re.compile(r"\b\d+\+?\s+years?\s+of\s+(?:professional\s+|hands-on\s+)?experience\b", re.I),
    re.compile(r"\b(?:my|our)\s+(?:clients?|customers?|production\s+(?:systems?|environments?))\b", re.I),
    re.compile(r"\bat\s+(?:my|our)\s+(?:company|startup|firm)\b", re.I),
    re.compile(r"\bas\s+an?\s+(?:senior|lead|principal|staff)\s+\w+", re.I),
    re.compile(r"\bI(?:'ve|\s+have)?\s+(?:shipped|deployed|scaled|led|managed)\b", re.I),
)


@dataclass(frozen=True)
class QualityReport:
    issues: tuple[str, ...] = field(default_factory=tuple)

    @property
    def passed(self) -> bool:
        return not self.issues


def _normalize(text: str) -> str:
    return text.replace("\u2019", "'").lower()


def check_post(post: LinkedInPost) -> QualityReport:
    issues: list[str] = []
    content = post.content.strip()

    if len(content) < MIN_CHARS:
        issues.append(f"Post body is too short ({len(content)} chars); write at least {MIN_CHARS}.")
    if len(content) > MAX_CHARS:
        issues.append(f"Post body is too long ({len(content)} chars); keep it under {MAX_CHARS}.")

    first_line = next((ln.strip() for ln in content.splitlines() if ln.strip()), "")
    if not first_line:
        issues.append("Post has no opening line.")
    elif len(first_line) > MAX_HOOK_CHARS:
        issues.append(
            f"The opening line is {len(first_line)} chars; make the hook a short line under {MAX_HOOK_CHARS}."
        )

    tags = ["".join(ch for ch in t if ch.isalnum()) for t in post.hashtags]
    tags = [t for t in tags if t]
    if not MIN_HASHTAGS <= len(tags) <= MAX_HASHTAGS:
        issues.append(f"Use between {MIN_HASHTAGS} and {MAX_HASHTAGS} hashtags (got {len(tags)}).")
    if any(len(t) > MAX_HASHTAG_CHARS for t in tags):
        issues.append(f"Hashtags must be under {MAX_HASHTAG_CHARS} characters each.")

    lowered = _normalize(content)
    found = [p for p in BANNED_PHRASES if p in lowered]
    if found:
        issues.append("Remove cliché phrases: " + ", ".join(repr(p) for p in found) + ".")

    for pattern in FABRICATED_EXPERIENCE_PATTERNS:
        match = pattern.search(content)
        if match:
            issues.append(
                f"Do not claim professional experience the author does not have: {match.group(0)!r}. "
                "Frame it as learning."
            )

    return QualityReport(issues=tuple(issues))