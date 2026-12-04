# LinkedIn Post Worker

An AI worker that writes and publishes three LinkedIn posts a week (Mon/Wed/Fri, 10:00 Asia/Karachi
by default) to a personal profile.

```
APScheduler (cron) -> topic rotation -> LLM post generation (Groq)
   -> quality check + duplicate check (regenerate with feedback)
   -> SQLite job -> claim -> LinkedIn Posts API -> published / failed / outcome_unknown
```

## Setup
```bash
python -m venv .venv && .venv\Scripts\activate      # source .venv/bin/activate on macOS/Linux
pip install -r requirements.txt
cp .env.example .env                                # then fill GROQ_API_KEY
```

## LinkedIn credentials (needed only for live publishing)
1. Create an app at https://developer.linkedin.com (it must be linked to a LinkedIn Page).
2. Enable the products **Share on LinkedIn** (`w_member_social`) and
   **Sign In with LinkedIn using OpenID Connect**.
3. Under Auth, add the redirect URL from `LINKEDIN_REDIRECT_URI`; put the Client ID/Secret in `.env`.
4. Run `python get_linkedin_token.py` and paste the two printed lines into `.env`.
5. Tokens expire after roughly 60 days; re-run step 4 when `authentication_failed` jobs appear.

## Run
```bash
python preflight.py                                  # dry run, nothing is saved or published
uvicorn app.main:app --host 127.0.0.1
```

| Endpoint | Purpose |
|---|---|
| `GET /health` | mode, next scheduled run |
| `GET /jobs?status=pending` | list jobs (all statuses if omitted) |
| `GET /jobs/{id}` | one job |
| `POST /run` | run today's cycle now (idempotent per day) |

## Job states
`pending -> in_progress -> published | outcome_unknown | failed`

- **pending**: generated and stored, not yet published (always the end state in draft mode)
- **published**: LinkedIn returned a post ID
- **failed**: LinkedIn definitively rejected it (auth, rate limit, 4xx) or the content was invalid
- **outcome_unknown**: timeout/network/5xx during publish, or a crash mid-publish. **Check your
  LinkedIn feed.** These are never retried automatically.

## Going live
1. Run in draft mode for 3-4 slots (`POST /run`, read `GET /jobs`) and tune the thresholds in
   `quality_checker.py` / `duplicate_checker.py` from the logs.
2. `python preflight.py` shows no FAIL.
3. Set `PUBLISHING_ENABLED=true`, restart, call `POST /run` once and verify the post on LinkedIn.
4. Keep the process running; check `GET /jobs?status=outcome_unknown` and `failed` weekly.

## Tests
```bash
pytest -q
```