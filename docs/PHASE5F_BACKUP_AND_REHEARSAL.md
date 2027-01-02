# Phase 5F.1B.7 â€” Production Backup and Isolated Migration Rehearsal

Operational procedure for manually backing up the production application
database, restoring it into an isolated local rehearsal environment, migrating
only (not starting the application), and running the existing read-only
reconciliation audit. This document is for the approved human operator during a
later approved checkpoint; agents must not connect to production.

Approved baseline facts and decisions:

- Production database: **Supabase Free tier** (no provider-managed backup or
  PITR assumption; manual verified backups are mandatory).
- Backend hosting: **Render**. Frontend hosting: **Vercel**.
- A production database copy may be restored on an isolated home Windows PC.
- **Approved temporary unencrypted local-storage exception (home PC):** the
  operator may use unencrypted local storage for this backup/rehearsal only by
  explicitly acknowledging one mutually exclusive storage option: encrypted
  storage confirmation OR the temporary unencrypted-storage exception. The
  acknowledgement is recorded in restore and migration rehearsal reports.
  Restricted permissions, external output directories, loopback-only access,
  Docker isolation, credential protection, checksum verification, and
  preservation checks remain mandatory and unchanged.
- Standard local paths for this exception: `C:\DBA-Backups\phase5f` for backup
  material and `C:\DBA-Rehearsal\outputs` for rehearsal/audit output.
- Off-hours maintenance windows are acceptable.
- Management reconciliation initially uses an exported worklist, not a new UI.
- Schema hardening remains a separate post-reconciliation change.
- Target migration head: **123**.

## 1. What the application database backup includes and excludes

**Application database backup (this procedure):** the `public` schema of the
Supabase `postgres` database in PostgreSQL custom format, including application
tables, data, `_migrations` history, indexes, constraints, sequences, triggers,
functions, and application-owned objects.

**Local restore adjustments:** the dump is created with `--no-owner
--no-privileges` so Supabase-managed roles (`postgres`, `supabase_admin`, etc.)
are not required locally; restored objects are owned by the local rehearsal
role. The application schema is `public`; app migrations do not create
extensions (`gen_random_uuid()` is built into PostgreSQL 13+; the repository
contains no `CREATE EXTENSION`). Supabase default extensions normally live in
its managed `extensions` schema and are not needed by the application code.

**Source schema / extension / large-object validation (required before export):**

- Run the read-only source metadata queries in section 2. Record the server
  version, applied migration head, extension list, non-managed schemas, public
  base-table/sequence counts, and `large_object_count` in the backup manifest.
- **Large objects are not included by a `--schema=public` dump** (verified by a
  synthetic probe: `pg_dump --schema=public` emitted only the public table and
  no `LARGE OBJECT`/`BLOB` entries). If `pg_largeobject_metadata` reports any
  large objects, stop: confirm whether the application depends on them and
  obtain separate approval for a large-object/full-database backup instead of
  assuming the public-schema archive is complete.
- **Extensions:** compare the source extension list with the extension list in
  `restore_report.json`. If any public object depends on an extension that is
  not installed by default in the rehearsal database, install that extension in
  the rehearsal environment before restoring (`CREATE EXTENSION IF NOT EXISTS
  ...`) and record it. Supabase-managed schemas/extensions are not part of the
  application backup.
- **Other schemas:** confirm the non-managed schema query returns no
  application-owned schema outside `public`. If one exists, stop and obtain a
  revised backup plan; do not assume it is included.

**Not included â€” requires separate disaster-recovery treatment:**

- Supabase-managed schemas (`auth`, `storage`, `realtime`, `vault`, `graphql`,
  `graphql_public`, `extensions`, `pgsodium`, etc.).
- Supabase Storage buckets/objects, Supabase Auth users/settings/policies,
  Edge Functions, Realtime configuration, Vault secrets, project API keys.
- Database roles/grants/ownership/passwords, network restrictions.
- External object storage used by the application: Cloudflare R2 buckets
  (signed contracts/archives, ad-creative assets) and credentials.
- Provider state and secrets: Twilio messaging/call configuration, Resend,
  Documenso envelopes, Meta/Facebook lead/ad configuration, Render environment
  variables, Vercel environment variables, GitHub Actions secrets
  (`DATABASE_URL`, `RESEND_API_KEY`), DNS/webhook registrations.
- Application code/configuration (Git repositories).

An application database backup is therefore **not** a complete
disaster-recovery backup. Production recovery also needs the secret inventory
above and external-storage/provider recovery, or an explicit decision to accept
loss of those external artifacts.

## 2. Supabase dashboard navigation and pre-export checks

Perform these steps in the Supabase dashboard (no credentials or connection
strings may be printed, pasted into logs, or saved in Git):

1. Sign in at the Supabase dashboard and select the DBA Systems project.
2. Confirm the PostgreSQL major version: **Project Settings (gear) â†’ Database**
   (or **General**) shows the PostgreSQL version, or run
   `SHOW server_version;` in the **SQL Editor**. Record it. Use a `pg_dump`
   client whose major version is greater than or equal to the production server
   major version (`postgres:18` below; if production ever exceeds 18, use a
   matching newer client).
3. Check **Database â†’ Backups** and record what is shown. Do not rely on
   provider backups/PITR; the manual verified backup below is mandatory.
4. Download the server root certificate: **Project Settings â†’ Database â†’ SSL
   Configuration** (or the **Connect** dialog's SSL instructions) â†’ **Download
   certificate**. Save the downloaded file (for example `prod-ca-2021.crt`; use
   the exact filename the dashboard provides) into a local certificate folder
   such as `C:\DBA-Backups\phase5f\certs\`. This certificate is public, not a
   credential, but its path is mounted read-only into the export containers.
5. In **SQL Editor**, run these read-only metadata queries (no customer rows
   are returned) and save the output in the backup manifest:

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
   SELECT COUNT(*) AS large_object_count FROM pg_largeobject_metadata;
   SELECT COUNT(*) AS public_base_tables
   FROM information_schema.tables
   WHERE table_schema = 'public' AND table_type = 'BASE TABLE';
   SELECT COUNT(*) AS public_sequences
   FROM information_schema.sequences
   WHERE sequence_schema = 'public';
   SELECT DISTINCT table_schema
   FROM information_schema.tables
   WHERE table_schema NOT IN (
     'pg_catalog', 'information_schema', 'public', 'extensions',
     'auth', 'storage', 'realtime', 'vault', 'graphql', 'graphql_public',
     'pgsodium', 'pgsodium_masks', 'net', 'supabase_functions',
     'supabase_migrations'
   )
   ORDER BY table_schema;
   ```

   If `public._migrations` is missing, stop and confirm the project/database is
   the application database. If the last query returns any schema, confirm it
   is not application-owned before proceeding. If `large_object_count` is
   greater than zero, stop and obtain separate approval for large-object/full
   database backup treatment (the public-schema dump does not include large
   objects).

6. Obtain connection fields from the top bar **Connect â†’ Connection string**:
   - Use **Session pooler** (port 5432, IPv4-compatible) or **Direct** if the
     dashboard/network supports IPv4; do not use the **Transaction pooler**
     (port 6543) for `pg_dump`.
   - Record host, port (5432), database name (`postgres`), and the exact
     username shown (Session pooler usernames are typically
     `postgres.<project-ref>`; Direct is usually `postgres`). Copy only the
     individual fields; do not save the full URI containing the password. The
     hostname must match the server certificate for `verify-full`.
7. Database password: use the existing password from the team password
   manager. **Do not reset the production password** as part of this procedure
   unless a separate approval and consumer-update plan (Render `DATABASE_URL`,
   GitHub Actions `DATABASE_URL`) exists. If the password is unknown, stop and
   request that separate approval/coordination.
8. **Do not change production network restrictions** as part of this procedure
   without separate approval. If the connection is blocked, stop and request a
   temporary approved access window; remove any approved rule immediately after
   the export.

## 3. Storage security and secure local paths

**Docker Desktop/WSL backing storage is the real database-copy location.**
The isolated rehearsal database lives inside Docker Desktop's WSL2 VHDX, not
only in the dump file. Restoring production data there requires the Windows
drive holding that VHDX to be encrypted (BitLocker or Windows Device
Encryption). Verifying only the exported dump location is insufficient.

Exact Windows verification steps:

1. Locate the Docker Desktop disk image location: Docker Desktop **Settings â†’
   Resources â†’ Advanced â†’ Disk image location**, or run:

   ```powershell
   & backend\scripts\phase5f_rehearsal.ps1 -Action storage-check

   # Equivalent manual discovery:
   Get-ChildItem "$env:LOCALAPPDATA\Docker\wsl" -Recurse -Filter *.vhdx |
       Select-Object FullName, Length
   docker info --format '{{.DockerRootDir}}'
   ```

   On this PC the Docker Desktop data VHDX was found at
   `C:\Users\<user>\AppData\Local\Docker\wsl\disk\docker_data.vhdx` and the
   Docker internal distro VHDX at
   `C:\Users\<user>\AppData\Local\Docker\wsl\main\ext4.vhdx`. `docker
   info` reporting `/var/lib/docker` is the path inside the Linux VM, not the
   Windows backing file.

2. In an **elevated (Run as administrator)** PowerShell window, verify the
   drive holding every Docker/WSL VHDX has encryption enabled:

   ```powershell
   $vhdx = Get-ChildItem "$env:LOCALAPPDATA\Docker\wsl" -Recurse -Filter *.vhdx |
       Select-Object -First 1
   $drive = [System.IO.Path]::GetPathRoot($vhdx.FullName).TrimEnd('\')

   manage-bde -status $drive
   # Protection Status must be: Protection On

   Get-BitLockerVolume -MountPoint $drive |
       Format-List MountPoint, VolumeStatus, ProtectionStatus, EncryptionPercentage
   ```

   Non-elevated PowerShell can report access denied; that is not verification
   success. Also check Windows **Settings â†’ Privacy & security â†’ Device
   encryption** for the same drive.

3. If the drive is not encrypted: either enable BitLocker/device encryption for
   the drive, or move Docker Desktop **Settings -> Resources -> Advanced -> Disk
   image location** to an encrypted local volume, apply and restart Docker
   Desktop, then repeat step 1-2 and confirm the new VHDX path is on the
   encrypted drive. Alternatively, the approved temporary unencrypted
   local-storage exception may be used only by passing the explicit exception
   acknowledgement; record and limit its duration, and clean up per section 8.

4. The manual dump, certificate, source aggregate captures, audit artifacts,
   and rehearsal reports must be stored on an encrypted local volume when
   possible, outside Git repositories and cloud-synchronized folders (OneDrive,
   Dropbox, Google Drive, iCloud Drive). Under the approved temporary
   unencrypted exception, they may be stored on the local drive with the same
   external/restricted requirements, but must be cleaned up or securely retained
   after reconciliation (section 8). Restrict directory access:

   ```powershell
   $BackupRoot = 'C:\DBA-Backups\phase5f'
   New-Item -ItemType Directory -Path $BackupRoot -Force | Out-Null
   icacls $BackupRoot /inheritance:r /grant:r "$($env:USERNAME):(OI)(CI)F" "SYSTEM:(OI)(CI)F"
   ```

   Scripts validate the output directory is explicit, outside Git/workspace and
   cloud-synced folders, create it, and restrict NTFS permissions. For
   production-copy runs the operator must pass exactly one mutually exclusive
   storage acknowledgement:
   - `-ConfirmEncryptedStorage` (PowerShell restore) or
     `--confirm-encrypted-storage` (Python migration runner) after verifying
     the VHDX backing drive is encrypted; OR
   - `-ConfirmUnencryptedStorageException` (PowerShell restore) or
     `--confirm-unencrypted-storage-exception` (Python migration runner) to
     acknowledge the approved temporary unencrypted local-storage exception.

   Passing both options is refused. The acknowledgement, including
   `unencrypted_storage_exception_acknowledged_by_operator` and
   `storage_encryption_status`, is recorded in the restore report and migration
   rehearsal report. It is not a substitute for verifying storage or keeping
   restricted permissions.

**Temporary files and audit artifacts:** setup passes the random local DB
password to Docker via an inherited environment variable cleared in `finally`
(no password temp file is written). The Python runner creates an empty
temporary `DOTENV_FILE` (no content/secrets) and deletes it in `finally`.
Restore/verify reports are written atomically inside the restricted output
directory. Audit artifacts (redacted worklists/manifests) contain record IDs and
display names even though sensitive payloads are omitted; store them in the
restricted output directory, never in Git or cloud-synced folders. Failed
restore/verify reports overwrite any previous report in that output directory
with `status: failed`.

## 4. Exact production export steps (Windows PowerShell 5.1)

The `postgres:18` image provides PostgreSQL clients matching the repository
CI/rehearsal major version. Check it:

```powershell
docker run --rm postgres:18 pg_dump --version
docker run --rm postgres:18 pg_restore --version
```

Set non-secret fields (values from section 2; never include the password):

```powershell
$BackupRoot = 'C:\DBA-Backups\phase5f'
$CertDir = Join-Path $BackupRoot 'certs'
$CertFile = 'prod-ca-2021.crt'   # replace with the exact downloaded certificate filename
$SqlDir = Join-Path (Get-Location) 'backend\scripts'

$DbHost = '<session-pooler-or-direct-host-from-dashboard>'
$DbPort = 5432
$DbName = 'postgres'
$DbUser = '<exact-username-from-dashboard>'
$Stamp = (Get-Date).ToUniversalTime().ToString('yyyyMMddTHHmmssZ')
$DumpDir = Join-Path $BackupRoot $Stamp
New-Item -ItemType Directory -Path $DumpDir -Force | Out-Null

if (-not (Test-Path -LiteralPath (Join-Path $CertDir $CertFile) -PathType Leaf)) {
    throw 'Supabase root certificate not found; download it from Project Settings -> Database -> SSL Configuration.'
}
```

Prompt for the password without echoing it and perform the **before-dump
aggregate capture, dump, and after-dump aggregate capture inside one
`try/finally`** so `PGPASSWORD` is always cleared, including failed exports:

```powershell
$secure = Read-Host 'Supabase database password' -AsSecureString
$bstr = [Runtime.InteropServices.Marshal]::SecureStringToBSTR($secure)
try {
    $plain = [Runtime.InteropServices.Marshal]::PtrToStringAuto($bstr)
    try {
        $env:PGPASSWORD = $plain

        # 1) Aggregate-only source material-table counts immediately BEFORE the dump.
        docker run --rm `
          --env PGPASSWORD `
          --env PGSSLMODE=verify-full `
          --env PGSSLROOTCERT="/certs/$CertFile" `
          --mount "type=bind,source=$CertDir,target=/certs,readonly" `
          --mount "type=bind,source=$SqlDir,target=/sql,readonly" `
          --mount "type=bind,source=$DumpDir,target=/backup" `
          postgres:18 psql --host=$DbHost --port=$DbPort --username=$DbUser --dbname=$DbName `
            -v ON_ERROR_STOP=1 -q -t -A -F '|' `
            --file=/sql/phase5f_source_aggregates.sql `
            --output="/backup/source_aggregates_before_$Stamp.txt"
        if ($LASTEXITCODE -ne 0) { throw 'Pre-dump aggregate capture failed; no backup was produced.' }

        # 2) Application database dump (public schema only, custom format).
        docker run --rm `
          --env PGPASSWORD `
          --env PGSSLMODE=verify-full `
          --env PGSSLROOTCERT="/certs/$CertFile" `
          --mount "type=bind,source=$CertDir,target=/certs,readonly" `
          --mount "type=bind,source=$DumpDir,target=/backup" `
          postgres:18 pg_dump `
            --host=$DbHost --port=$DbPort --username=$DbUser --dbname=$DbName `
            --schema=public --format=custom --no-owner --no-privileges `
            --file="/backup/prod_app_$Stamp.dump"
        if ($LASTEXITCODE -ne 0) { throw 'Production dump failed; existing backups were not removed.' }

        # 3) Aggregate-only source material-table counts immediately AFTER the dump.
        docker run --rm `
          --env PGPASSWORD `
          --env PGSSLMODE=verify-full `
          --env PGSSLROOTCERT="/certs/$CertFile" `
          --mount "type=bind,source=$CertDir,target=/certs,readonly" `
          --mount "type=bind,source=$SqlDir,target=/sql,readonly" `
          --mount "type=bind,source=$DumpDir,target=/backup" `
          postgres:18 psql --host=$DbHost --port=$DbPort --username=$DbUser --dbname=$DbName `
            -v ON_ERROR_STOP=1 -q -t -A -F '|' `
            --file=/sql/phase5f_source_aggregates.sql `
            --output="/backup/source_aggregates_after_$Stamp.txt"
        if ($LASTEXITCODE -ne 0) { throw 'Post-dump aggregate capture failed; review the dump before relying on it.' }
    } finally {
        Remove-Item Env:PGPASSWORD -ErrorAction SilentlyContinue
        $plain = $null
    }
} finally {
    [Runtime.InteropServices.Marshal]::ZeroFreeBSTR($bstr)
}
```

The capture SQL file prints only material table names and counts (`table|count`),
never row contents. If source counts differ between the two files, concurrent
production writes were observed; the restored counts must fall within the
observed before/after range for those tables (see section 6 and section 8).

Generate TOC and integrity checksum after password cleanup:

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

Write a manifest (no credentials, no customer rows). Fill the source metadata
values from section 2; if `source_large_object_count` is greater than zero, stop
and obtain separate approval instead of treating this public-schema dump as
complete:

```powershell
$dumpInfo = Get-Item -LiteralPath $dumpFile
$manifest = [ordered]@{
    captured_at_utc              = $Stamp
    source_host                  = $DbHost
    source_database              = $DbName
    source_schema                = 'public'
    source_server_version        = '<from SHOW server_version>'
    source_migration_head        = 0   # replace with migration_head from SQL query
    source_extensions            = @('<from pg_extension query>')
    source_other_schemas         = @('<from schema query; expected empty>')
    source_large_object_count    = 0   # must be 0 for public-schema backup completeness
    provider_backup_observed     = '<what Database -> Backups showed>'
    ssl_mode                     = 'verify-full'
    ssl_root_certificate         = $CertFile
    dump_file                    = $dumpInfo.Name
    dump_bytes                   = $dumpInfo.Length
    dump_sha256                  = $hash
    dump_format                  = 'custom'
    dump_client                  = 'postgres:18'
    dump_flags                   = '--schema=public --no-owner --no-privileges'
    toc_file                     = "prod_app_$Stamp.toc.txt"
    source_aggregates_before     = "source_aggregates_before_$Stamp.txt"
    source_aggregates_after      = "source_aggregates_after_$Stamp.txt"
}
$manifest | ConvertTo-Json -Depth 6 |
    Set-Content -LiteralPath (Join-Path $DumpDir 'backup_manifest.json') -Encoding UTF8
```

Keep at least two verified backups and record SHA-256 values separately (for
example in the team password manager). Store the certificate directory with the
same restricted access rules.

## 5. Isolated rehearsal environment (separate from QA and production)

`backend/scripts/phase5f_rehearsal.ps1` provisions and verifies a separate
PostgreSQL environment:

- **Database container:** `dba_prod_rehearsal_test`, image `postgres:18`,
  volume `dba_prod_rehearsal_test_pgdata`, attached only to the internal-only
  network `dba_prod_rehearsal_test_net` (no outbound route/DNS). Identity labels
  `phase5f.rehearsal=true`, `phase5f.rehearsal.role=database`.
- **Loopback access:** stateless proxy `dba_prod_rehearsal_test_proxy` with
  labels `phase5f.rehearsal=true`, `role=proxy`, matching `port` publishes only
  `127.0.0.1:55432`; attached to the edge network and the internal network. No
  credentials or data in the proxy. Docker Desktop internal networks cannot
  publish host ports directly; this narrow forwarder is the only edge.
- **Local credentials:** random local-only password written to
  `backend/.env.rehearsal` (gitignored by `.env*`, ACL-restricted). The script
  only accepts env file paths directly in `backend\` named `.env.rehearsal` or
  `.env.rehearsal.<suffix>`; `.env`, `.env.test`, and arbitrary configuration
  paths are rejected for every action (including teardown).
- **Existing environment untouched:** port 5432 and non-`*_rehearsal_test`
  database names are refused; `dba_postgres_test`, QA data, `.env.test`, and
  development services are never referenced.
- **Runtime identity verification:** before restore/verify/migrate the scripts
  verify the local Docker context endpoint (`npipe://` or
  `unix:///var/run/docker.sock`, rejecting remote TCP/SSH contexts), database
  container identity/state/labels, exact internal network attachment,
  `Internal=true`, dedicated volume mount, proxy labels/loopback-only publishing,
  and target database existence.

Commands:

```powershell
# First-time setup (empty prod_rehearsal_test database)
& backend\scripts\phase5f_rehearsal.ps1 -Action setup

# Inspect storage backing files and status
& backend\scripts\phase5f_rehearsal.ps1 -Action storage-check
& backend\scripts\phase5f_rehearsal.ps1 -Action status

# Stop/start during later sessions
& backend\scripts\phase5f_rehearsal.ps1 -Action stop
& backend\scripts\phase5f_rehearsal.ps1 -Action start

# Clean teardown for a fresh restore (removes container, volume, networks, validated env file)
& backend\scripts\phase5f_rehearsal.ps1 -Action teardown -PurgeVolume
```

If `postgres:18` is not locally available and the machine is offline, confirm
an available local image is PostgreSQL 18.x before passing `-Image`; do not
silently use an older major client than production.

## 6. Restore the production dump locally

Prerequisites: setup completed; `prod_rehearsal_test` is empty; storage
verification (section 3) completed and the applicable acknowledgement chosen
(encrypted confirmation or the approved temporary unencrypted-storage
exception); audit/backup paths are external/restricted outside Git/cloud sync;
dump SHA-256 matches the manifest; source aggregate captures exist.

`-ExpectedSha256` and `-ExpectedMigrationHead` are **mandatory**. For
`prod_rehearsal_test`, exactly one of `-ConfirmEncryptedStorage` or
`-ConfirmUnencryptedStorageException` is mandatory (mutually exclusive), and
both source aggregate capture files are also mandatory. `-OutputDir` is always
explicit and must be outside the workspace/Git/cloud-synced folders.

```powershell
& backend\scripts\phase5f_rehearsal.ps1 -Action restore `
  -DumpPath 'C:\DBA-Backups\phase5f\<stamp>\prod_app_<stamp>.dump' `
  -ExpectedSha256 '<sha256-from-backup_manifest>' `
  -ExpectedMigrationHead <source-migration-head-from-SQL-query> `
  -SourceAggregatesBeforePath 'C:\DBA-Backups\phase5f\<stamp>\source_aggregates_before_<stamp>.txt' `
  -SourceAggregatesAfterPath 'C:\DBA-Backups\phase5f\<stamp>\source_aggregates_after_<stamp>.txt' `
  -ConfirmUnencryptedStorageException `
  -OutputDir 'C:\DBA-Rehearsal\outputs'
```

Substitute `-ConfirmEncryptedStorage` for `-ConfirmUnencryptedStorageException`
when the Docker/WSL backing drive is verified encrypted. Passing both is
refused. The choice is recorded in `restore_report.json` as
`storage_encryption_confirmed_by_operator`,
`unencrypted_storage_exception_acknowledged_by_operator`, and
`storage_encryption_status`.

Restore behaviour:

1. Validates the explicit output directory, writes a `status: started` report so
   any stale success report is replaced immediately, then performs mandatory
   checksum verification, environment verification (local Docker context,
   container labels, internal network, volume, proxy port, target database),
   and target-empty check.
2. Restores with `pg_restore --no-owner --no-privileges --single-transaction
   --exit-on-error` from a helper container on the internal network.
3. Verifies server version, restored migration head/count, schema object counts
   and extensions, and requires the restored migration head to equal the
   provided expected source head.
4. Runs `phase5f_rehearsal_preservation.py compare-restore` against the source
   aggregate captures and writes `preservation_report.json` in the output
   directory; a mismatch fails the restore.
5. Writes `restore_report.json` with `status: passed` only after all checks pass.
   Any failure (including preflight/checksum/empty-target/restore/head/
   preservation) overwrites it with `status: failed`, `error.stage`, safe reason,
   and `checksum.verified` reflecting only actual hash matching; raw database/
   Docker output is never printed or stored. The console outputs only a safe
   stage summary and report path.

Restore errors never expose raw PostgreSQL messages, row values, SQL parameters,
or Docker stderr. If restore fails, run `teardown -PurgeVolume`, `setup`,
confirm the dump hash and source metadata, and retry. Do not restore over a
non-empty rehearsal database.

## 7. Migration-only rehearsal and reconciliation audit

Run the canonical migration path without the application, with an explicit
external restricted output directory and exactly one mutually exclusive
storage acknowledgement for production-copy runs:

```powershell
& backend\venv\Scripts\python.exe backend\scripts\phase5f_rehearsal_migrate.py `
  --env-file backend\.env.rehearsal `
  --output-dir 'C:\DBA-Rehearsal\outputs' `
  --confirm-unencrypted-storage-exception `
  --run-audit
```

Use `--confirm-encrypted-storage` instead of
`--confirm-unencrypted-storage-exception` when the Docker/WSL backing drive is
verified encrypted. Passing both is refused by argparse and the runner guard.

Important safety changes:

- `--output-dir` is required, must be outside Git/workspace and cloud-synced
  folders, and is created with restricted permissions (NTFS ACL on Windows).
  For `prod_rehearsal_test`, exactly one of `--confirm-encrypted-storage` or
  `--confirm-unencrypted-storage-exception` is required; the choice is recorded
  in the report (`storage_encryption_confirmed_by_operator`,
  `unencrypted_storage_exception_acknowledged_by_operator`,
  `storage_encryption_status`).
- Before connecting, the runner verifies the local Docker context endpoint,
  database container identity/running/labels, internal-only network, dedicated
  volume, proxy labels/loopback-only port, and target database identity.
- Guard: `APP_ENV=test`, loopback host, explicit non-5432 port,
  `*_rehearsal_test` database, `DB_SSL=disable`, no production write flag; env
  file must be a `.env.rehearsal[.suffix]` file separate from `.env`/`.env.test`;
  only `APP_ENV`/`DATABASE_URL`/`DB_SSL` are read; plain `.env` is never loaded
  (empty temp `DOTENV_FILE`, no secrets).
- Migration execution reuses `db.connection.init_database()` (baseline DDL,
  unapplied migrations, canonical system-list insert) without starting the
  application, QA/demo seeds, SMS backfills, or workers.
- **Safe diagnostics:** failures are reduced to structured fields such as
  exception type/category/reason, PostgreSQL SQLSTATE, and safe schema
  identifiers only. Raw database messages, detail/context row values, SQL
  parameters, credentials, and audit subprocess stderr are suppressed from
  console output and reports. Audit subprocess failures record exit code and
  failure reason only; the audit CLI itself also prints safe summaries without
  raw database errors.
- **Material preservation check:** before and after migration the runner
  captures exact row counts for existing material business tables (aggregate
  counts only). Unchanged tables are verified; row-count changes are classified
  as expected only when an applied migration SQL statement targets the table
  with `INSERT`/`DELETE`/`TRUNCATE` or when canonical system-list seeding added
  missing lists; unexplained changes fail the rehearsal. This accounts for
  legitimate legacy migrations while flagging unexpected data loss.
- Report schema version 3 adds runtime verification metadata, mutually
  exclusive storage-encryption or temporary-exception acknowledgement, material
  preservation results, and safe diagnostics. `--run-audit`
  runs the existing read-only reconciliation audit in a minimal safe
  subprocess environment and records exit code, manifest path/checksum/counts;
  audit artifacts are written under `<OutputDir>\reconciliation_audit\`.
- The initial management worklist must come from this isolated production-copy
  audit, not from production directly. Store outputs only in the restricted
  external directory; they may contain redacted record IDs/display names even
  though sensitive payloads are not included.

Synthetic validation performed in the safety-correction checkpoint (disposable
databases only; never production data):

- Targeted unit tests: 38 passed (guard/env/path/Docker identity/error
  sanitization/preservation/audit redaction, plus mutually exclusive storage
  acknowledgement validation).
- Synthetic upgrade at head 121 -> 123: status passed, preservation verified on
  41 material tables with 0 unexpected changes, audit exit 0 with manifest
  checksum.
- Synthetic dump/restore: mandatory SHA-256 and migration head verified,
  aggregate preservation comparison verified 41 tables (0 mismatches, 0
  concurrent), restore report `status: passed`.
- Failure-mode tests: checksum mismatch, non-empty target, missing production
  storage acknowledgement, passing both storage acknowledgement options, and
  env-file path `.env` each failed closed; failed restore reports overwrote the
  previous success report with `status: failed` and a safe `error.stage`, with
  no raw output.
- Exception-path tests: synthetic migration and synthetic restore with explicit
  unencrypted-storage exception acknowledgement passed and recorded
  `unencrypted_storage_exception_acknowledged_by_operator: true` and
  `storage_encryption_status: temporary_unencrypted_exception_approved` in
  reports; both-options requests were refused before any database work.
- Isolation/storage checks: DB network `Internal=true`, outbound TCP/DNS blocked
  in DB container, host access only via loopback proxy; storage-check reports
  VHDX backing files and the drive requiring elevated BitLocker verification.
- Disposable synthetic databases/dumps were removed after testing;
  `prod_rehearsal_test` was left empty.

## 8. Integrity checks, source/restore validation, and recovery

**Backup integrity checks**

- SHA-256 computed at export, stored in manifest/`.sha256`, and separately
  recorded; restore requires it as an exact parameter and refuses mismatches.
- TOC generated at export; confirm complete custom-format archive and plausible
  size/object count. Never edit a dump or redirect binary output through
  PowerShell text redirection.
- Source metadata validation: server version, migration head, extension list,
  other schemas, public object counts, and `large_object_count` captured in the
  manifest. Confirm `large_object_count` is zero or obtain separate approved
  backup treatment; confirm required extensions exist in the preserve/restore
  environment and compare with `restore_report.json`.

**Source/restore aggregate validation and concurrent activity**

- Capture aggregate counts immediately before and after the dump using
  `phase5f_source_aggregates.sql` (table|count only; no records). For each
  material table: if before and after source counts are equal, restored count
  must match exactly; if before and after differ, concurrent source activity was
  observed and restored count must fall within the inclusive min/max range;
  otherwise verification fails. Unchanged tables are reported as preserved,
  changed-but-within-range tables as concurrent-consistent, and mismatches/missing
  tables fail restore. Run backups in quiet periods when possible and re-capture
  if concurrency prevents verification.
- Aggregate row counts are practical evidence only; they do not prove row
  contents. Matching schema object counts are not data preservation proof; the
  read-only reconciliation audit provides content preservation counts/fingerprints
  after migration.

**Before/after migration preservation**

- The runner compares material-table counts before/after migrations and fails
  on unexplained changes; expected changes are explained by matching applied
  migration SQL statements or canonical system-list seeding. New material
  tables created by migrations are listed separately. Counts only; no customer
  rows are printed or stored.

**Recovery procedures**

- Local restore failure: follow the failed report `error.stage`, run
  `teardown -PurgeVolume` and `setup`, re-verify SHA-256 and metadata, and retry;
  never reuse a partially restored database. Keep the failed report as audit
  evidence.
- Local migration failure: report contains safe SQLSTATE/schema identifiers and
  initial/final heads; restore a fresh verified copy and retry; do not manually
  edit `_migrations`.
- Corrupted/missing backup: use the previous verified backup; never modify the
  archive to skip checks.

**Cleanup after reconciliation and secure retention of recovery backups**

- After reconciliation validation is complete and evidence is archived, destroy
  the temporary production copy on the home PC:

  ```powershell
  & backend\scripts\phase5f_rehearsal.ps1 -Action teardown -PurgeVolume
  docker ps -a --format '{{.Names}}'
  docker volume ls --format '{{.Name}}'
  ```

  This removes the rehearsal database/proxy containers, dedicated
  `dba_prod_rehearsal_test_pgdata` volume, rehearsal networks, and the validated
  `backend\.env.rehearsal` file. Confirm no rehearsal container or volume
  remains and that `dba_postgres_test` was not touched.
- Delete temporary local copies of production data under
  `C:\DBA-Backups\phase5f` and `C:\DBA-Rehearsal\outputs` that are not required
  for recovery or approved audit retention: working dumps, source aggregate
  captures, restore/verify/preservation reports, reconciliation audit artifacts/
  worklists, and helper/extraction files. Do not leave production data in
  recycle bins, temp folders, cloud-synced folders, or other working copies.
- If retention policy requires keeping a recovery backup, retain only the
  minimum required verified backup plus its manifest, SHA-256, and TOC in an
  approved secure location: preferably encrypted external/removable media or an
  approved encrypted archive (for example 7-Zip AES-256 or GPG) with the
  passphrase stored separately from the backup, and NTFS permissions restricted
  to the current user and SYSTEM. Record the retained backup's location, hash,
  date, and retention deadline, and review/delete it on schedule.
- The approved temporary unencrypted-storage exception does not authorize
  indefinite retention on the home PC. After reconciliation, keep only the
  securely retained recovery backup required by policy and purge all other
  production-copy data; record cleanup completion (date, operator, removed
  containers/volumes/paths, retained backup hash/location) in change evidence.

**Production recovery from a manual backup (outline)**

1. Provision a replacement Supabase PostgreSQL project/database (same or
   supported major version) or a clean database if replacing in place; install
   required extensions identified in the manifest. Confirm large-object
   dependencies were separately backed up or recover them from their own backup.
2. Restore the custom dump with a client version at least the source server
   major version using a suitable Supabase owner role. Use the verified SHA-256.
3. Update Render `DATABASE_URL` and the GitHub Actions `DATABASE_URL` secret
   (and any other consumer) with separate approval; restart/deploy backend and
   verify startup migrations/health.
4. Run read-only verification and reconciliation audit against the restored
   database.
5. Separately restore external/provider state per section 1 (R2 objects,
   Twilio/Resend/Documenso/Meta configuration/secrets, Render/Vercel env).
   The application database backup alone does not recover these dependencies.

Recovery point objective is the age of the last verified manual dump because
Supabase Free tier provider backups/PITR are not assumed. Recovery time depends
on dump size and manual restore; rehearse locally to measure it.

## 9. Rollout safeguards required before any production change

- **Feature flags do not neutralize unflagged Phase 5F changes.** Flags
  `PHASE4_ENABLED`, `PHASE5D_ENABLED`, `PHASE5E_ENABLED` default off, but the
  stacked Phase 5F code also includes unflagged authorization, organization
  cleanup, ingest scope, governance, audit readiness, and startup migration
  behavior. Merging backend code to `main` deploys and runs `init_database()`
  on production automatically, so the merge itself is a production behavior
  change even with flags off. Do not merge the stack to `main` until isolated
  rehearsal, restore rehearsal, and the approved production window complete.
- **Intermediate stacked PR merges must not trigger production deployments.**
  Render and Vercel deploy from `main`. Keep stacked PRs based on prior feature
  branches and do not retarget/merge intermediate PRs into `main`. Verify `main`
  protection and deployment settings before integration; either merge the
  verified stack in one approved window or explicitly coordinate/disable
  automatic production deployment during integration. Never push directly to
  `main`.
- **Initial worklist and stale-decision handling.** The initial management
  worklist comes from the isolated production-copy audit. Compare later
  production findings against it by manifest checksum, target fingerprint,
  migration head, record IDs, issue codes, and counts. Decisions bound to a
  differing manifest/fingerprint or to changed/removed/new records are stale
  and must be invalidated and re-reviewed; never apply a decision manifest
  bound to one database state against another.
- **Maintenance windows must not lose inbound activity.** Account for Twilio
  inbound SMS/status webhooks, bookmarklet `/api/webhook/ingest`, Documenso
  callbacks/webhooks, Meta/Facebook lead webhooks, scheduled email reports,
  overdue callback/SMS response workers, and UI writes. Document provider
  retry/redelivery behavior, notify staff to avoid bookmarklet submissions,
  deliberately pause reports and workers, capture/reconcile missed callbacks,
  and design/test a concrete drain/capture/replay mechanism for every inbound
  channel before production reconciliation. Take a fresh production
  audit/fingerprint immediately before applying approved reconciliation and
  abort on drift.

## 10. Current limitations

- This checkpoint performs no production access, production backup, production
  migration, deployment, PR merge, or production reconciliation.
- `prod_rehearsal_test` is provisioned locally and left empty; the production
  dump must be obtained by the operator using section 4 and restored using
  section 6 before running section 7.
- Apply/revert reconciliation tooling, decision-manifest tooling, and schema
  hardening remain future gated work.
- Rehearsal uses PostgreSQL 18 (matching CI); record production major version
  and confirm client compatibility before export.
- BitLocker verification requires an elevated PowerShell/GUI check by the
  operator; the scripts record attestation but cannot verify encryption without
  administrator access. The approved temporary unencrypted-storage exception is
  recorded explicitly in restore and migration reports and requires post-
  reconciliation cleanup and secure retention of any required recovery backups
  per section 8.
