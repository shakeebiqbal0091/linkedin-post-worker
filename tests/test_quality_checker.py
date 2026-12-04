import pytest

from app.agents.quality_checker import check_post
from app.schemas.post import LinkedInPost

GOOD_BODY = "Agents are just loops with tools.\n\n" + (
    "I am learning how an agent decides which tool to call and why that matters. " * 7
)


def make_post(content: str = GOOD_BODY, hashtags=None) -> LinkedInPost:
    return LinkedInPost(
        title="Agents are loops",
        topic="Agentic AI",
        content=content,
        hashtags=["AI", "Agents", "Python"] if hashtags is None else hashtags,
        content_type="educational",
        call_to_action="How do you debug agent loops?",
    )


def test_good_post_passes() -> None:
    assert check_post(make_post()).passed


@pytest.mark.parametrize(
    ("content", "fragment"),
    [
        ("Short.\n\n" + "x " * 20 + "y" * 100, "too short"),
        ("a" * 250 + "\n\n" + GOOD_BODY, "opening line"),
        (GOOD_BODY + " This is a game-changer.", "cliché"),
        (GOOD_BODY + " After 5 years of experience with LLMs.", "experience"),
        (GOOD_BODY + " I deployed this for my clients.", "experience"),
    ],
)
def test_bad_posts_are_rejected(content: str, fragment: str) -> None:
    report = check_post(make_post(content))
    assert not report.passed
    assert any(fragment in issue for issue in report.issues)


def test_hashtag_count_is_enforced() -> None:
    assert not check_post(make_post(hashtags=["AI"])).passed