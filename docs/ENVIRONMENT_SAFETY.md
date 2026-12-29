# Environment and Database-Target Safeguards

Fail-closed guards live in `backend/db/environment.py`. Every application DB
connection helper (`get_db`, `get_db_context`), `init_database`/migration/
startup seeding path, and every database-touching script under `backend/scripts/`
validates **before opening a connection**. PostgreSQL integration test fixtures
also validate before connecting.

## Required environment identification

`APP_ENV` (or legacy alias `ENVIRONMENT`) must be explicitly set to exactly one
of: `development`, `test`, `production`. Missing, invalid, or conflicting values
raise `DatabaseEnvironmentError` before any connection attempt.

## Non-production (`development` / `test`)

- `DATABASE_URL` must point to a loopback host (`localhost`, `127.0.0.1`,
  `::1`, `host.docker.internal`) or an explicit `DEV_DATABASE_ALLOWED_HOSTS`
  comma-separated allowlist.
- The database name must contain `test`, `dev`, `local`, or `qa` (for example
  the local Docker test DB `testdb` / `dba_dev`).
- Managed production-looking hosts (`supabase.co`, `supabase.com`,
  `render.com`, `neon.tech`, `railway.app`, `fly.dev`) are always refused in
  non-production, even if allowlisted.
- Ambiguous names such as localhost + database `postgres` are refused.

Local setup:
- `backend/.env.test` must include `APP_ENV=test` (the local dev launcher also
  sets `APP_ENV=test` explicitly).
- `scripts/dev.ps1` starts the backend with `DOTENV_FILE=.env.test`,
  `APP_ENV=test`, and local DB settings only.
- QA/seed scripts (`seed_phase1_qa.py`, `seed_phase2_qa.py`,
  `seed_phase2d_qa.py`, `seed_academy_sample.py`) validate with
  `operation="seed"`/`"write"` and never accept a production target without
  explicit production configuration.

## Production deployment changes

Production services/scripts that write schema or data (backend startup runs
migrations + idempotent seeds) must explicitly set:

```
APP_ENV=production
ALLOW_PRODUCTION_DATABASE_WRITES=true
DATABASE_URL=<production database URL>   # existing secret
```

- **Render backend service:** add `APP_ENV=production` and
  `ALLOW_PRODUCTION_DATABASE_WRITES=true` to the service environment. Startup
  fails fast without both.
- **GitHub Actions email-report workflow**
  (`.github/workflows/reports.yml`): now sets both variables explicitly in the
  job env alongside the existing secrets.
- Any other production operations script (`callback_numbers.py`,
  `process_callback_overdue.py`, `reconcile_callbacks.py --apply`,
  `backfill_contract_archives.py`, `run_report.py`) requires the same explicit
  production configuration and flag.
- Production validation also refuses loopback hosts and database names
  containing `test`/`dev`/`local`/`qa`.

Read paths in production require `APP_ENV=production` but not the write flag.
Production refuses to run without explicit identification, so a missing or
misconfigured environment variable can no longer silently apply migrations,
initialize, or seed any database.
