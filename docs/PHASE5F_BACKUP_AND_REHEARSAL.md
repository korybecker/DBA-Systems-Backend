# Phase 5F.1B.7 — Production Backup and Isolated Migration Rehearsal

Operational procedure for manually backing up the production application
database, restoring it into an isolated local rehearsal environment, migrating
only (not starting the application), and running the existing read-only
reconciliation audit. This phase does not connect to production; every command
here is for the approved human operator to run during a later approved
checkpoint.

Approved baseline facts and decisions:

- Production database: **Supabase Free tier** (no provider-managed backup or
  PITR assumption; manual verified backups are mandatory).
- Backend hosting: **Render**. Frontend hosting: **Vercel**.
- A production database copy may be restored on an isolated home Windows PC.
- Off-hours maintenance windows are acceptable.
- Management reconciliation initially uses an exported worklist, not a new UI.
- Schema hardening remains a separate post-reconciliation change.
- Backend baseline: draft PR #121 at
  `a200205366a4130aeadb7e351b85e2857547beb2`. Target migration head: **123**.

## 1. What the application database backup includes and excludes

**Application database backup (this procedure):** the `public` schema of the
Supabase `postgres` database dump, including application tables, data,
`_migrations` history, indexes, constraints, sequences, triggers, functions,
and application-owned objects, using PostgreSQL custom format so restore
preserves them in one integrity-checked archive.

**Local restore adjustments:** the dump is created with `--no-owner
--no-privileges` so Supabase-managed roles (`postgres`, `supabase_admin`, etc.)
are not required locally; restored objects are owned by the local rehearsal
role. The application schema is `public`; app migrations do not create
extensions (`gen_random_uuid()` is built into PostgreSQL 13+; the repository
contains no `CREATE EXTENSION`). Supabase default extensions normally live in
its managed `extensions` schema and are not needed by the application code.
Identify extensions in production with the read-only query in section 2 and
record them in the backup manifest; if a required extension object is actually
referenced by `public`, install that extension in the rehearsal environment
before restoring.

**Not included — requires separate disaster-recovery treatment:**

- Supabase-managed schemas (`auth`, `storage`, `realtime`, `vault`, `graphql`,
  `graphql_public`, `extensions`, `pgsodium`, etc.).
- Supabase Storage buckets/objects, Supabase Auth users/settings/policies,
  Edge Functions, Realtime configuration, Vault secrets, project API keys.
- Database roles/grants/ownership/passwords, network restrictions.
- External object storage used by the application: Cloudflare R2 buckets
  (signed contracts/archives, ad-creative assets) and their credentials.
- Provider state and secrets: Twilio messaging/call configuration, Resend,
  Documenso envelopes, Meta/Facebook lead/ad configuration, Render environment
  variables, Vercel environment variables, GitHub Actions secrets
  (`DATABASE_URL`, `RESEND_API_KEY`), DNS/webhook registrations.
- Application code/configuration (Git repositories).

An application database backup is therefore **not** a complete
disaster-recovery backup. A successful production recovery also needs the
secret inventory above and external-storage/provider recovery, or an explicit
decision to accept loss of those external artifacts.

## 2. Supabase dashboard navigation and pre-export checks

Perform these steps in the Supabase dashboard (no credentials or connection
strings should be printed, pasted into logs, or saved in Git):

1. Sign in at the Supabase dashboard and select the DBA Systems project.
2. Confirm the PostgreSQL major version: **Project Settings (gear) →
   Database** (or **General**) shows the PostgreSQL version, or run
   `SHOW server_version;` in the SQL Editor. Record it in the backup manifest.
   Use a `pg_dump` client whose major version is **greater than or equal to**
   the production server major version (`postgres:18` is used below; Supabase
   Free projects are typically PostgreSQL 15 or 17 today, so the 18 client is
   compatible; if production ever exceeds 18, use a matching newer client).
3. Check **Database → Backups** to see whether any provider backups or PITR
   exist. Even if visible, the approved decision is not to rely on them; the
   manual verified backup below is mandatory. Note what is shown (Free tier
   commonly provides none/PITR is unavailable).
4. In **SQL Editor**, run these read-only metadata queries and save the output
   to the backup manifest (they return no customer rows):

   ```sql
   SHOW server_version;
   SELECT e.extname, e.extversion, n.nspname AS schema_name
   FROM pg_extension e
   JOIN pg_namespace n ON n.oid = e.extnamespace
   ORDER BY 1;
   SELECT COALESCE(MAX(version), 0) AS migration_head,
          COUNT(*) AS applied_migrations
   FROM public._migrations;
   SELECT version, name, applied_at FROM public._migrations ORDER BY version;
   ```

   If `public._migrations` is missing, stop and confirm the project/database is
   the application database before exporting.
5. Obtain the connection fields from the top bar **Connect → Connection
   string**:
   - Use **Session pooler** (port 5432, IPv4-compatible) or **Direct** if the
     dashboard/network supports IPv4; do not use the **Transaction pooler**
     (port 6543) for `pg_dump`.
   - Record host, port (5432), database name (`postgres`), and the exact
     username shown (Session pooler usernames are typically
     `postgres.<project-ref>`; Direct is usually `postgres`). Copy only the
     individual fields; do not save the full URI containing the password.
6. Database password: use the existing password from the team password
   manager. If it is unknown, **Project Settings → Database → Database
   password → Reset** generates a new one. Resetting the password breaks
   consumers using the old password (Render `DATABASE_URL`, GitHub Actions
   `DATABASE_URL`); coordinate and update those secrets immediately if a reset
   is necessary.
7. If **Project Settings → Database → Network restrictions** is enabled,
   temporarily allow the operator's current public IP, and remove that rule
   after the export.

## 3. Secure local backup storage (Windows)

Store backups only on a locally attached, **encrypted** volume (BitLocker or
Windows Device Encryption) that is **not** inside a Git repository and **not**
inside OneDrive, Dropbox, Google Drive, iCloud Drive, or another sync folder.

```powershell
# Confirm drive encryption is on for the target volume (for example D:).
manage-bde -status D:

# Create the backup root and restrict NTFS access to the current user and SYSTEM.
$BackupRoot = 'D:\DBA-Backups\phase5f'
New-Item -ItemType Directory -Path $BackupRoot -Force | Out-Null
icacls $BackupRoot /inheritance:r /grant:r "$($env:USERNAME):(OI)(CI)F" "SYSTEM:(OI)(CI)F"
```

Requirement: `manage-bde -status` must show `Protection Status: Protection On`
(or Windows Settings → Privacy & security → Device encryption must show
encryption on). If the volume cannot be encrypted, encrypt the archive with
7-Zip AES-256 or GPG and keep the passphrase in the separate password manager;
never store the passphrase with the backup. Keep the backup out of Git; verify
that `git status` does not see it if the path is near the workspace.

Never write credentials to files; never echo `PGPASSWORD` or a connection
string. Clear `PGPASSWORD` after use.

## 4. Exact production export steps (Windows PowerShell 5.1)

The Docker image `postgres:18` provides the `pg_dump`/`pg_restore` clients and
matches the repository CI/rehearsal major version. Check it first:

```powershell
docker run --rm postgres:18 pg_dump --version
docker run --rm postgres:18 pg_restore --version
```

Set the non-secret connection fields (values taken from the Supabase dashboard
in section 2; never include the password):

```powershell
$BackupRoot = 'D:\DBA-Backups\phase5f'
$DbHost = '<session-pooler-host-from-dashboard>'
$DbPort = 5432
$DbName = 'postgres'
$DbUser = '<exact-username-from-dashboard>'
$Stamp = (Get-Date).ToUniversalTime().ToString('yyyyMMddTHHmmssZ')
$DumpDir = Join-Path $BackupRoot $Stamp
New-Item -ItemType Directory -Path $DumpDir | Out-Null
```

Prompt for the password without echoing it, and place it only in the current
process environment for the duration of the dump:

```powershell
$secure = Read-Host 'Supabase database password' -AsSecureString
$bstr = [Runtime.InteropServices.Marshal]::SecureStringToBSTR($secure)
try {
    $env:PGPASSWORD = [Runtime.InteropServices.Marshal]::PtrToStringAuto($bstr)
} finally {
    [Runtime.InteropServices.Marshal]::ZeroFreeBSTR($bstr)
}
```

Export the `public` schema application database to the bind-mounted backup
directory (binary dump is written by the container, never by PowerShell text
redirection):

```powershell
docker run --rm `
  --env PGPASSWORD `
  --env PGSSLMODE=require `
  --mount "type=bind,source=$DumpDir,target=/backup" `
  postgres:18 pg_dump `
    --host=$DbHost --port=$DbPort --username=$DbUser --dbname=$DbName `
    --schema=public --format=custom --no-owner --no-privileges `
    --file=/backup/prod_app_$Stamp.dump
if ($LASTEXITCODE -ne 0) { throw 'Production dump failed; do not delete any existing backup.' }
```

Generate the restore table-of-contents list (metadata only) and verify
integrity checksum:

```powershell
$dumpFile = Join-Path $DumpDir "prod_app_$Stamp.dump"
docker run --rm `
  --mount "type=bind,source=$DumpDir,target=/backup,readonly" `
  postgres:18 pg_restore --list "/backup/prod_app_$Stamp.dump" |
  Out-File -Encoding utf8 (Join-Path $DumpDir "prod_app_$Stamp.toc.txt")
if ($LASTEXITCODE -ne 0) { throw 'TOC generation failed.' }

$hash = (Get-FileHash -Algorithm SHA256 -LiteralPath $dumpFile).Hash.ToLowerInvariant()
$hash | Set-Content -LiteralPath (Join-Path $DumpDir "prod_app_$Stamp.sha256") -Encoding ASCII
```

Write a manifest (no credentials, no customer rows). Enter the PostgreSQL
version, migration head, extension list, and backup/PITR observation captured
from section 2:

```powershell
$dumpInfo = Get-Item -LiteralPath $dumpFile
$manifest = [ordered]@{
    captured_at_utc          = $Stamp
    source_host              = $DbHost
    source_database          = $DbName
    source_schema            = 'public'
    source_server_version    = '<from SHOW server_version>'
    source_migration_head    = 0
    source_extensions        = @('<from pg_extension query>')
    provider_backup_observed = '<what Database -> Backups showed>'
    dump_file                = $dumpInfo.Name
    dump_bytes               = $dumpInfo.Length
    dump_sha256              = $hash
    dump_format              = 'custom'
    dump_client              = 'postgres:18'
    dump_flags               = '--schema=public --no-owner --no-privileges'
    toc_file                 = "prod_app_$Stamp.toc.txt"
}
$manifest | ConvertTo-Json -Depth 6 |
    Set-Content -LiteralPath (Join-Path $DumpDir 'backup_manifest.json') -Encoding UTF8
```

Clear the password environment variable and remove the temporary network rule:

```powershell
Remove-Item Env:PGPASSWORD -ErrorAction SilentlyContinue
```

Keep at least two verified backups (the latest and a previous known-good one)
and record the SHA-256 values somewhere separate from the backup (for example
the team password manager) so tampering/corruption can be detected.

## 5. Isolated rehearsal environment (separate from QA and production)

The repository helper `backend/scripts/phase5f_rehearsal.ps1` provisions a
separate PostgreSQL container and database named `prod_rehearsal_test`:

- **Database container:** `dba_prod_rehearsal_test`, image `postgres:18`
  (or a compatible 18.x local image), volume
  `dba_prod_rehearsal_test_pgdata`, attached only to the internal-only Docker
  network `dba_prod_rehearsal_test_net` (no outbound route, no external DNS).
- **Loopback access:** `dba_prod_rehearsal_test_proxy` is a stateless Perl
  TCP forwarder (`phase5f_rehearsal_proxy.pl`) with no credentials and no data.
  It publishes the database only on `127.0.0.1:55432`. The database container
  itself remains without an outbound route; Docker Desktop's internal networks
  cannot publish host ports directly, so this narrow forwarder is the only
  network edge.
- **Local credentials:** a random local-only password is generated by `setup`
  and written to `backend/.env.rehearsal` (gitignored by `.env*`,
  ACL-restricted to the current user and SYSTEM). It is never a production
  credential and never contains provider keys or QA settings.
- **No provider communication/workers:** the rehearsal runtime contains only
  PostgreSQL; the migration runner never starts the FastAPI app or workers.
- **Existing environment untouched:** the script refuses port 5432 and
  database names not ending `_rehearsal_test`; `dba_postgres_test` and its
  volume are never referenced or modified. Ordinary QA data and `.env.test`
  are not used.

Commands:

```powershell
# First-time setup (empty prod_rehearsal_test database)
& backend\scripts\phase5f_rehearsal.ps1 -Action setup

# Inspect without touching anything
& backend\scripts\phase5f_rehearsal.ps1 -Action status
& backend\scripts\phase5f_rehearsal.ps1 -Action verify

# Stop/start during later sessions
& backend\scripts\phase5f_rehearsal.ps1 -Action stop
& backend\scripts\phase5f_rehearsal.ps1 -Action start

# Remove containers only (keeps volume/data)
& backend\scripts\phase5f_rehearsal.ps1 -Action teardown

# Clean teardown for a fresh restore (removes container, volume, networks, env file)
& backend\scripts\phase5f_rehearsal.ps1 -Action teardown -PurgeVolume
```

If `postgres:18` is not locally available and the machine is offline, confirm
an available local image is PostgreSQL 18.x and pass `-Image postgres:latest`
to `setup`, `restore` (the image used for `pg_restore`), and document the exact
image in the rehearsal report. Do not silently use an older major client than
production.

## 6. Restore the production dump locally

Prerequisites: `-Action setup` has been run and `prod_rehearsal_test` is empty;
the dump file is on the encrypted local volume and its SHA-256 matches
`backup_manifest.json`.

```powershell
& backend\scripts\phase5f_rehearsal.ps1 -Action restore `
  -DumpPath 'D:\DBA-Backups\phase5f\<stamp>\prod_app_<stamp>.dump' `
  -ExpectedSha256 '<sha256-from-backup_manifest>' `
  -ExpectedMigrationHead <number-from-Supabase-_migrations-query> `
  -OutputDir 'D:\DBA-Rehearsal\outputs'
```

The script:

1. Refuses a missing file, a SHA-256 mismatch, a non-empty target, or a
   non-rehearsal database name; never prints the password.
2. Drops only the empty `public` schema in the isolated database and restores
   the custom dump with a helper container on the internal network using
   `pg_restore --no-owner --no-privileges --single-transaction
   --exit-on-error` (the dump's `CREATE SCHEMA public` then recreates it
   cleanly).
3. Runs read-only verification inside the isolated container: server version,
   migration head/count, table/index/constraint/sequence/trigger/function
   counts, extensions, and records the dump hash as verified in
   `<OutputDir>\restore_report.json`.
4. Fails if `-ExpectedMigrationHead` was supplied and does not match the
   restored `_migrations` head.

If restore fails: do not reuse a partially restored database. Run
`-Action teardown -PurgeVolume`, run `-Action setup` again, confirm the dump
SHA-256, and retry. A corrupted dump cannot be repaired; use the previous
verified backup.

## 7. Migration-only rehearsal and reconciliation audit

Run the canonical migration path without the application:

```powershell
& backend\venv\Scripts\python.exe backend\scripts\phase5f_rehearsal_migrate.py `
  --env-file backend\.env.rehearsal `
  --output-dir 'D:\DBA-Rehearsal\outputs' `
  --run-audit
```

Behaviour and safeguards:

- Guard: requires `APP_ENV=test`, loopback host, explicit non-5432 loopback
  port, a `*_rehearsal_test` database name (for example `prod_rehearsal_test`),
  `DB_SSL=disable`, and refuses `ALLOW_PRODUCTION_DATABASE_WRITES` and
  production/QA env files (`.env`, `.env.test`). It reads only
  `APP_ENV`/`DATABASE_URL`/`DB_SSL` from the rehearsal env file and forces an
  empty `DOTENV_FILE` before importing database modules, so plain `.env` is
  never loaded. Provider credential variables are scrubbed from the process
  environment.
- Migration execution: reuses `db.connection.init_database()` (baseline
  idempotent DDL, all unapplied migrations from `backend/db/migrations`,
  canonical system-list insert). It does **not** import/start `main.py`, run
  operator/expense/demo/QA seeds, run SMS backfills, or start overdue
  callback/response workers.
- Report: writes `<OutputDir>\migration_rehearsal_report.json` with target
  metadata (host/port/database, never credentials), initial/final/expected
  head, applied migrations, durations, before/after schema object and extension
  counts, schema compatibility preflight (reuses the audit's
  `verify_schema_compatibility`, required head 123), system-list presence,
  status, and any sanitized error.
- Audit: with `--run-audit`, after status passes it runs
  `scripts/phase5f_reconciliation_audit.py --mode audit` in a minimal safe
  subprocess environment, writes audit artifacts under
  `<OutputDir>\reconciliation_audit\` (`reconciliation_manifest.json`,
  `summary.txt`, `management_review_worklist.md`), and records exit code,
  manifest checksum/head/counts in the rehearsal report. The initial management
  worklist for review must come from this isolated production-copy audit, not
  from production directly. Store these outputs outside Git and cloud-synced
  folders; they may contain redacted record IDs/display names even though
  sensitive payloads and customer rows are not included raw.

Synthetic validation performed in this checkpoint (disposable databases only;
never production data):

- `synthetic_rehearsal_test` seeded with canonical migrations through head
  121, then rehearsed: initial head 121 -> final head 123, applied migrations
  122/123, schema compatibility compatible (51 tables / 1049 columns checked),
  system lists 23/23, duration recorded, audit exit 0 with manifest checksum.
- Fresh `fresh_rehearsal_test` from empty schema: initial head null -> 123,
  123 migrations applied, compatibility true, audit exit 0.
- Idempotent rerun at head 123: applied 0, status passed.
- Guard CLI refused a production-looking target with exit code 2 before any
  connection.
- Synthetic dump/restore: SHA-256 verified, restore report recorded restored
  migration head 123 and object counts matching the source; checksum mismatch
  was refused; checksum-verified restore succeeded.
- Isolation: database container `dba_prod_rehearsal_test` has an internal-only
  network (`Internal=true`); outbound TCP/DNS failed inside the container, while
  host tooling connected through the loopback-only proxy on 127.0.0.1:55432.
- All synthetic databases and temporary dumps were removed after validation;
  `prod_rehearsal_test` was left empty for the approved production-copy
  restore.

## 8. Integrity checks and recovery procedures

**Backup integrity checks**

- SHA-256 computed at export, stored in `backup_manifest.json` and `.sha256`,
  and independently recorded; recompute with `Get-FileHash` before every
  restore and compare (the restore helper enforces `-ExpectedSha256`).
- `pg_restore --list` TOC generated at export; a complete TOC plus plausible
  object count/size indicates a complete archive. Confirm the dump is a custom
  format file and not text-corrupted by shell redirection.
- Complete a test restore into the isolated rehearsal environment before
  relying on a backup; compare `restore_report.json` migration head and object
  counts with the source metadata captured from Supabase.
- Keep at least two generations; verify the newest backup after each production
  release or schema change.

**Local rehearsal recovery**

- Restore failure: `teardown -PurgeVolume` -> `setup` -> confirm hash ->
  retry; never restore over a non-empty rehearsal database.
- Runner/migration failure: report records initial/final head and sanitized
  error; restore a fresh copy from verified dump and retry; do not manually
  edit migration history.
- Corrupted/missing backup: use the previous verified backup; do not modify the
  archive to skip checks.

**Production recovery from a manual backup (outline)**

1. Provision a replacement Supabase PostgreSQL project/database (same or
   supported major version) or a clean database if replacing in place; restore
   required extensions identified in the manifest (application migrations need
   none beyond built-ins in the current repository).
2. Restore the custom dump using a client version at least the source server
   major version (`pg_restore` with a suitable role/privileges appropriate for
   Supabase; production restore may require the project owner role rather than
   the local `--no-owner` rehearsal user).
3. Update Render `DATABASE_URL` and the GitHub Actions `DATABASE_URL` secret
   (and any other consumer) to the replacement database, restart/deploy the
   backend, and verify startup migrations/health.
4. Run read-only verification and the reconciliation audit against the restored
   database; compare findings/fingerprint as appropriate.
5. Separately restore external/provider state per the DR inventory in section 1
   (R2 objects, Twilio/Resend/Documenso/Meta configuration and secrets, Render/
   Vercel env). The application database backup alone does not recover those
   dependencies.

Recovery point objective is the age of the last verified manual dump because
Supabase Free tier provider backups/PITR are not assumed. Recovery time depends
on dump size and manual restore; rehearse locally to measure it.

## 9. Rollout safeguards required before any production change

- **Feature flags do not neutralize unflagged Phase 5F changes.** The
  `PHASE4_ENABLED`, `PHASE5D_ENABLED`, and `PHASE5E_ENABLED` flags default off,
  but the stacked Phase 5F changes also include unflagged authorization,
  organization cleanup, ingest scope, governance, audit readiness, and startup
  migration behavior. Merging backend code to `main` deploys and runs
  `init_database()` on production automatically, so the merge itself is a
  production behavior change even with all feature flags off. Do not merge the
  stacked PRs to `main` until the isolated rehearsal, restore rehearsal, and
  approved production window are complete.
- **Intermediate stacked PR merges must not trigger production deployments.**
  Render and Vercel deploy from `main`. Keep stacked PRs on feature branches
  whose bases are prior feature branches; do not retarget/merge intermediate
  PRs into `main`. Verify `main` protection and Render/Vercel deployment
  settings before integration. Either merge the verified stack in one approved
  window or explicitly disable/temporarily coordinate automatic production
  deployment while integrating; never push directly to `main`.
- **Initial management worklist comes from the isolated production-copy
  audit.** Reviewers use the worklist/manifest produced from the restored copy
  at head 123. When production later reaches head 123 and its read-only audit
  runs, compare production findings against the isolated-copy worklist
  (manifest checksum, target fingerprint, migration head, record IDs, issue
  codes, counts). If the production fingerprint/checksum differs, or records
  changed/appeared/disappeared, decisions bound to the copy's manifest are
  stale: invalidate them and re-review the changed items. A decision manifest
  bound to one audit cannot be applied to a different database state.
- **Maintenance windows must preserve incoming activity.** Before any write
  freeze or reconciliation window, the procedure must account for all writers
  and inbound channels: Twilio inbound SMS/status webhooks, bookmarklet
  `/api/webhook/ingest`, Documenso document callbacks/webhooks, Meta/Facebook
  lead webhooks, scheduled email reports (GitHub Actions at 12:00 UTC),
  overdue callback and SMS response workers, and ordinary UI writes. Do not
  simply stop the backend and assume providers retry safely: determine and
  document each provider's retry/redelivery behavior, notify staff to avoid
  bookmarklet submissions during the window, deliberately pause reports and
  workers, capture or reconcile missed callbacks after the window, and verify
  no inbound activity was lost. Take a fresh production audit/fingerprint
  immediately before applying approved reconciliation and abort on drift. A
  concrete drain/capture/replay mechanism for each inbound channel must be
  designed and tested before the production reconciliation window.

## 10. Current limitations

- This checkpoint performs no production access, production backup, production
  migration, deployment, PR merge, or production reconciliation.
- `prod_rehearsal_test` is provisioned locally and left empty; the production
  dump must be obtained by the operator using section 4 and restored using
  section 6 before running the migration/audit rehearsal in section 7.
- Apply/revert reconciliation tooling, decision-manifest tooling, and schema
  hardening remain future gated work.
- The rehearsal target uses PostgreSQL 18 (matching CI); record the production
  server major version and confirm client compatibility before export. If the
  production server major exceeds the available client, use a matching/newer
  image.
