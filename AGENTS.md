# AGENTS.md

Guidance for AI coding agents working on LinkedIn Post Worker.

## What this is
FastAPI + APScheduler service that generates one LinkedIn post per slot (Mon/Wed/Fri,
`PUBLISH_HOUR:PUBLISH_MINUTE` in `PUBLISH_TIMEZONE`) and publishes it to a personal profile.
LLM calls go through Groq (OpenAI-compatible client). State lives in SQLite.

## Pipeline
scheduler.run_publish_cycle -> topic_for_date -> LinkedInContentWorker (PromptGuard + JSON-schema generation)
-> compose_post_text -> quality_checker.check_post + duplicate_checker.find_duplicate (regenerate with
feedback, max 3 attempts) -> PublishingRepository.create_job -> claim_pending_job -> LinkedInService.publish_post
-> mark_published / mark_failed / mark_outcome_unknown.

## Layout
- `app/main.py`: FastAPI app, lifespan (crash recovery + scheduler), `/health`, `/jobs`, `/run`
- `app/config.py`: pydantic-settings, `.env`-driven
- `app/agents/`: `content_worker.py`, `prompt_guard.py`, `quality_checker.py`
- `app/services/`: `ai_service.py`, `linkedin_service.py`, `scheduler.py`, `duplicate_checker.py`
- `app/database/publishing_repository.py`: SQLite persistence and state machine
- `app/schemas/post.py`: `LinkedInPost` model + strict JSON schema for the LLM
- `tests/`, `preflight.py`, `get_linkedin_token.py`

## Invariants (do not break)
1. **Never retry an `outcome_unknown` job automatically.** A timeout/network error after the request
   may mean the post is live. A retry could double-post. Humans resolve these.
2. **Claim before publish.** Only `claim_pending_job` (atomic pending -> in_progress) may precede a
   publish call. Build `LinkedInService` before claiming so config errors don't consume jobs.
3. **One post per slot.** The idempotency key is `slot-YYYY-MM-DD` (local date). Don't change its shape
   without a migration plan for existing rows.
4. **Escape LinkedIn commentary.** `to_little_text()` must wrap all text sent as `commentary`;
   unescaped `( ) [ ] _ * # ...` truncate posts.
5. **No secrets or post bodies in logs/errors.** Error codes come from the fixed `PublicationErrorCode`
   set. Add a code to the Literal, the frozenset and the SQL CHECK together.
6. **Blocking SQLite calls go through `asyncio.to_thread`** inside async code.
7. **Draft mode is the default** (`PUBLISHING_ENABLED=true`). Never flip it in code or tests.
8. **The author is learning**: generated posts must not invent professional experience
   (enforced in the system prompt and `quality_checker`).

## Commands
```bash
pip install -r requirements.txt
pytest -q                         # must pass before any change is considered done
python preflight.py               # dry run; one real Groq call, no LinkedIn call
uvicorn app.main:app --reload --host 127.0.0.1
```

## Conventions
- Python 3.11+, type hints everywhere, frozen dataclasses for records, small focused modules.
- Tests mock the network (`httpx.MockTransport`, fake workers); no test may hit Groq or LinkedIn.
- Changing the SQLite schema needs a migration: `CREATE TABLE IF NOT EXISTS` does not alter old DBs.
- Keep quality/duplicate thresholds as module constants and tune from draft-mode logs, not guesses.

## Known limits / roadmap
- In-process scheduler: no posts while the process is down (6h misfire grace).
- `/run` is unauthenticated; bind to 127.0.0.1 or add an API key before exposing it.
- LinkedIn tokens expire (~60 days); there is no refresh flow. Re-run `get_linkedin_token.py`.
- Possible next steps: approval status (needs a migration), engagement analytics, MCP server exposing
  `list_jobs` / `run_now` as tools, a small dashboard over `/jobs`.