"""Pre-launch dry run. Run: python preflight.py  (exit code 1 on any FAIL)."""
import asyncio
import sys
from datetime import datetime
from zoneinfo import ZoneInfo

PASS, WARN, FAIL = "PASS", "WARN", "FAIL"
results: list[tuple[str, str, str]] = []


def record(status: str, name: str, detail: str = "") -> None:
    results.append((status, name, detail))
    print(f"[{status}] {name}" + (f": {detail}" if detail else ""))


async def main() -> int:
    try:
        from app.config import get_settings

        settings = get_settings()
        tz = ZoneInfo(settings.publish_timezone)
        record(PASS, "Settings", f"env={settings.app_env}, timezone={settings.publish_timezone}")
    except Exception as exc:
        record(FAIL, "Settings", str(exc))
        return 1

    from app.agents.content_worker import LinkedInContentWorker
    from app.agents.quality_checker import check_post
    from app.database.publishing_repository import PublishingRepository
    from app.services import linkedin_service as li
    from app.services.duplicate_checker import find_duplicate, recent_post_texts
    from app.services.scheduler import compose_post_text, topic_for_date

    try:
        repo = PublishingRepository()
        counts = {
            s: len(repo.list_jobs_by_status(s))
            for s in ("pending", "in_progress", "published", "outcome_unknown", "failed")
        }
        record(PASS, "Database", str(counts))
        if counts["in_progress"]:
            record(WARN, "Stale jobs", "in_progress jobs exist; they are marked outcome_unknown on startup")
        if counts["outcome_unknown"]:
            record(WARN, "Unresolved jobs", "outcome_unknown jobs: check your LinkedIn feed for them")
    except Exception as exc:
        record(FAIL, "Database", str(exc))
        return 1

    try:
        li.LinkedInService()
        record(PASS, "LinkedIn credentials", "token present, person URN valid (not verified remotely)")
    except li.LinkedInConfigurationError as exc:
        level = FAIL if settings.publishing_enabled else WARN
        record(level, "LinkedIn credentials", str(exc))

    record(
        WARN if settings.publishing_enabled else PASS,
        "Publishing mode",
        "LIVE: posts will be published" if settings.publishing_enabled else "draft (PUBLISHING_ENABLED=false)",
    )

    topic = topic_for_date(datetime.now(tz).date())
    try:
        post = await LinkedInContentWorker().generate_post(topic=topic)
        text = compose_post_text(post)
        record(PASS, "Generation", f"topic={topic!r}, {len(text)} chars")
    except Exception as exc:
        record(FAIL, "Generation", str(exc))
        return 1

    report = check_post(post)
    record(PASS if report.passed else WARN, "Quality check", "; ".join(report.issues) or "clean")

    duplicate = find_duplicate(text, recent_post_texts(repo))
    record(PASS if duplicate is None else WARN, "Duplicate check", duplicate.reason if duplicate else "original")

    print("\n---------- PREVIEW (not saved) ----------\n" + text + "\n-----------------------------------------")

    failed = [r for r in results if r[0] == FAIL]
    print(f"\n{len(results) - len(failed)}/{len(results)} checks OK" + (" (with warnings)" if any(r[0] == WARN for r in results) else ""))
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))