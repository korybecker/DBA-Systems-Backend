# Local Development Environment

Portable setup for the DBA Systems backend and frontend on a developer workstation. This environment is **test-only**: use loopback PostgreSQL, synthetic data, blank provider credentials, and `MARKETING_TEST_MODE=true`. Never commit `.env.test` or real secrets.

## Prerequisites

- Git and (for pushing/PR work) an authenticated GitHub CLI.
- Python 3.11.
- Node.js 20 with npm.
- Docker Desktop or another Docker engine with the `postgres:18` image.
- Backend and frontend repositories checked out as sibling directories on the desired branch.

## 1. Backend Python environment

From `backend/`:

```powershell
# Windows
py -3.11 -m venv venv
.\venv\Scripts\python.exe -m pip install --upgrade pip
.\venv\Scripts\python.exe -m pip install -r requirements.txt
```

```bash
# macOS / Linux
python3.11 -m venv venv
./venv/bin/python -m pip install --upgrade pip
./venv/bin/python -m pip install -r requirements.txt
```

`requirements.txt` includes pinned `tzdata`, which supplies the IANA timezone database that Python's `zoneinfo` needs on Windows. Keep runtime dependencies pinned there rather than installing ad-hoc packages into the venv.

## 2. Frontend dependencies

From `frontend/`:

```bash
npm ci
```

Use the lockfile (`package-lock.json`); do not substitute `npm install` for reproducible setups.

## 3. Local PostgreSQL 18 container

Create a loopback-only test container with synthetic local credentials. Replace the password with any local-only value and use the same value in `.env.test`.

```bash
docker run -d --name dba_postgres_test \
  -e POSTGRES_USER=dba_test \
  -e POSTGRES_PASSWORD=CHANGE_ME_LOCAL_DB_PASSWORD \
  -e POSTGRES_DB=testdb \
  -p 127.0.0.1:5432:5432 \
  --restart unless-stopped \
  postgres:18
```

Verify it is bound only to loopback:

```bash
docker port dba_postgres_test
docker exec dba_postgres_test pg_isready -U dba_test -d testdb
```

The QA seed scripts intentionally refuse to run unless the database URL points at a local `testdb` and production-write override is absent.

## 4. Local configuration

From `backend/`:

1. Copy `.env.test.example` to `.env.test`.
2. Replace all `CHANGE_ME_*` values with local-only values.
3. Keep provider credentials blank so Twilio, Resend, Documenso, R2, Facebook/Meta, and ingestion run in mock/log-only/in-memory modes.
4. Keep `MARKETING_TEST_MODE=true`.

`.env.test` is ignored by `.gitignore`; `.env.test.example` is the tracked placeholder-only template.

Enabled feature flags through Phase 5D:

- `CALLBACK_WORKFLOW_ENABLED=true`
- `CALLBACK_OVERDUE_WORKER_ENABLED=true`
- `SMS_RESPONSE_WORKFLOW_ENABLED=true`
- `SMS_RESPONSE_OVERDUE_WORKER_ENABLED=true`
- `PHASE3_ALLOCATION_ENABLED=true`
- `PHASE3_WORK_QUEUES_ENABLED=true`
- `PHASE3_CONTINUOUS_ALLOCATION_ENABLED=true`
- `PHASE4_ENABLED=true`
- `PHASE5D_ENABLED=true`

## 5. WeasyPrint native PDF dependencies

`weasyprint` requires the Pango/GTK native runtime. Without it, importing WeasyPrint fails and PDF/contract rendering is unavailable.

### Windows (official WeasyPrint docs: MSYS2 + UCRT64 Pango)

1. Install MSYS2 using the official installer (default UCRT64 installation).
2. In the MSYS2 UCRT64 shell:

```bash
pacman -S --noconfirm --needed mingw-w64-ucrt-x86_64-pango
```

3. Point WeasyPrint at the UCRT64 DLL directory before starting Python/backend (adjust if MSYS2 was installed elsewhere):

```powershell
$env:WEASYPRINT_DLL_DIRECTORIES = "C:\msys64\ucrt64\bin"
```

`scripts/dev.ps1` sets this automatically when the default MSYS2 location exists and the variable is unset.

### macOS

Install Pango with Homebrew (for example `brew install pango`) and ensure its libraries are on the dynamic loader path. See the WeasyPrint installation docs for current package guidance.

### Debian/Ubuntu

Install the documented Pango libraries, for example:

```bash
sudo apt-get install -y libpango-1.0-0 libpangoft2-1.0-0
```

### Verify real rendering

```bash
python -c "from weasyprint import HTML; pdf = HTML(string='<h1>DBA</h1>').write_pdf(); assert pdf.startswith(b'%PDF-'); print(len(pdf), 'bytes')"
```

Native PDF verification (including mocked Phase 5D assignment agreement generation) is covered by `test_phase5d_assignment_pdf_native_db.py`. The test uses real WeasyPrint when native libraries are available and skips only when they are unavailable on the host.

## 6. Migrations and QA seeds

From `backend/`, with `.env.test` configured:

```powershell
$env:APP_ENV = "test"
$env:DOTENV_FILE = ".env.test"
```

Apply all migrations through current head (the backend startup also runs migrations idempotently):

```powershell
.\venv\Scripts\python.exe -c "import asyncio; from db.connection import init_database; asyncio.run(init_database())"
```

Restore synthetic QA datasets in dependency order:

```powershell
.\venv\Scripts\python.exe scripts\seed_phase1_qa.py
.\venv\Scripts\python.exe scripts\seed_phase2_qa.py
.\venv\Scripts\python.exe scripts\seed_phase2d_qa.py
.\venv\Scripts\python.exe scripts\seed_phase2e_qa.py
.\venv\Scripts\python.exe scripts\seed_phase3_qa.py
.\venv\Scripts\python.exe scripts\seed_phase4_qa.py
.\venv\Scripts\python.exe scripts\seed_phase5_qa.py
.\venv\Scripts\python.exe -m scripts.seed_academy_sample
```

`seed_phase4_qa.py` restores the legacy pre-Phase-5D deal lifecycle and runs that seed process with `PHASE5D_ENABLED=false` internally. This is the documented Phase 5D-off compatibility path; it does not change runtime authorization or fabricate Phase 5D evidence. Phase 5D QA data is restored by `seed_phase5_qa.py`.

Each seed is scoped to its own QA prefixes/users and can be rerun safely. Phase 2
and Phase 4 QA operators use deterministic IDs and are upserted in place instead
of deleted/recreated, so rerunning an earlier seed preserves IDs referenced by
later QA phases. For repeatable initialization verification, use a separate
disposable database as described below rather than pointing experiments at a
database whose data you want to preserve.

## 7. Start the development stack

Windows one-shot launcher (starts Docker container, backend, frontend, and waits for HTTP 200):

```powershell
.\scripts\dev.ps1
```

Manual start:

```powershell
# Backend (from backend/)
$env:APP_ENV = "test"
$env:DOTENV_FILE = ".env.test"
$env:PYTHONUNBUFFERED = "1"
# Windows only if needed:
# $env:WEASYPRINT_DLL_DIRECTORIES = "C:\msys64\ucrt64\bin"
.\venv\Scripts\python.exe -u -m uvicorn main:app --port 8000 --host 127.0.0.1
```

```bash
# Frontend (from frontend/)
npm run dev -- --host 127.0.0.1 --port 5173
```

Endpoints: backend `http://127.0.0.1:8000`, frontend `http://127.0.0.1:5173`.

Stop the Windows launcher processes with `.\scripts\dev.ps1 -Stop`.

## 8. Disposable PostgreSQL verification

To verify fresh startup and QA initialization without touching an existing `testdb`, run a separate disposable container/database on another loopback port (for example `55432`):

```bash
docker run -d --name dba_postgres_repro \
  -e POSTGRES_USER=dba_test \
  -e POSTGRES_PASSWORD=CHANGE_ME_REPRO_PASSWORD \
  -e POSTGRES_DB=testdb \
  -p 127.0.0.1:55432:5432 \
  postgres:18
```

Then set `DATABASE_URL=postgresql://dba_test:CHANGE_ME_REPRO_PASSWORD@127.0.0.1:55432/testdb` in the shell before running migrations and seeds (the seed scripts read shell environment values first, so the existing `.env.test` is not modified). Run migrations, start the backend once to bootstrap operators, run the full seed sequence twice to verify repeatability, then remove the disposable container and its anonymous volume:

```bash
docker rm -f dba_postgres_repro
```

## 9. Tests and static checks

```bash
# Backend (from backend/)
python -m pytest -q
```

```bash
# Frontend (from frontend/)
npm test -- --run
```

Optional local security scan (do not modify global tool configuration):

```bash
semgrep scan --config auto backend frontend
```

Do not point local tools at production databases or real provider credentials.
