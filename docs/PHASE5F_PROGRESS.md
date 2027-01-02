# Phase 5F - Progress

## Phase 5F.1B.7 - Approved Temporary Unencrypted Local-Storage Exception

Status: bounded change on backend draft PR #121 (`feat/phase5f-reconciliation-audit-readiness`, baseline `2611da208b4e585154a97bce62ad25806ad82528`); migration head remains **123** (no migrations added); no production access/data/credentials, QA changes, merges, or deployments. Draft PR remains open for review.

### Changes

- Added explicit mutually exclusive operator acknowledgements for the approved temporary unencrypted local-storage exception for production backup/rehearsal on the home PC:
  - PowerShell restore: `-ConfirmEncryptedStorage` OR `-ConfirmUnencryptedStorageException` (both refused; production-copy restore requires exactly one).
  - Python migration runner: `--confirm-encrypted-storage` OR `--confirm-unencrypted-storage-exception` (argparse mutually exclusive group plus runner guard; production-copy migration requires exactly one).
- Restore reports (`restore_report.json`) and migration rehearsal reports (`migration_rehearsal_report.json`, schema version 3) now record `storage_encryption_confirmed_by_operator`, `unencrypted_storage_exception_acknowledged_by_operator`, and `storage_encryption_status` (`encrypted_confirmed`, `temporary_unencrypted_exception_approved`, or `not_attested_non_production_copy` for synthetic-only runs).
- All existing safeguards remain unchanged: restricted file permissions/ACL, explicit external restricted output directories outside Git/workspace/cloud sync, loopback-only proxy and internal Docker network isolation, Docker context/container/volume/network identity verification, credential protection/scrub, mandatory SHA-256 and expected migration head, source/restore and before/after migration aggregate preservation checks, safe error diagnostics, and failed-report overwrite semantics.
- Updated backup/rehearsal documentation to use `C:\DBA-Backups\phase5f` and `C:\DBA-Rehearsal\outputs`, explain the mutually exclusive acknowledgements, and document post-reconciliation cleanup of the temporary production copy (`teardown -PurgeVolume`, removal of working dumps/artifacts) plus secure retention of any required recovery backup (encrypted external/removable media or approved encrypted archive, restricted ACL, recorded hash/location/retention, no indefinite unencrypted retention).

### Verification (targeted synthetic only)

- `pytest test_phase5f_rehearsal_migrate.py -q`: **38 passed** (adds mutually exclusive storage acknowledgement guard and CLI tests).
- Synthetic migration runner with `--confirm-unencrypted-storage-exception`: status passed; report schema v3 records exception true, encrypted false, status `temporary_unencrypted_exception_approved`.
- Synthetic restore with `-ConfirmUnencryptedStorageException`: status passed, migration head verified, preservation verified on 41 material tables; restore report records exception true and status `temporary_unencrypted_exception_approved`.
- Passing both acknowledgement options is refused before any database work by both scripts (tested).
- Disposable synthetic databases/dumps removed; `prod_rehearsal_test` left empty; `dba_postgres_test` untouched. No full local suite, Playwright, or broad scans run.

### Changed files

- `backend/scripts/phase5f_rehearsal_migrate.py`
- `backend/scripts/phase5f_rehearsal.ps1`
- `backend/test_phase5f_rehearsal_migrate.py`
- `backend/docs/PHASE5F_BACKUP_AND_REHEARSAL.md`
- `backend/docs/PHASE5F_PROGRESS.md`

## Phase 5F.1B.7 - Production-Data Safety Correction Pass

Status: bounded safety correction on backend draft PR #121 (`feat/phase5f-reconciliation-audit-readiness`, baseline `d87b7fc0defe0a63fc2fbc853669997c0a984871`); migration head remains **123** (no migrations added); no production access/data/credentials, QA database changes, frontend changes, merges, or deployments. Draft PR remains open for review.

### Corrections

1. **Sensitive error disclosure eliminated.**
   - `phase5f_rehearsal_migrate.py` now produces structured safe diagnostics only: guard messages (credential-redacted), PostgreSQL exception type/SQLSTATE/reason plus validated schema identifiers (`schema_name`/`table_name`/`column_name`/`constraint_name`) or generic operation/connection/io categories. Raw exception messages, detail/context values (emails/phones/row values), SQL parameters, SQL statements, and subprocess stderr are never written to console or reports. Audit subprocess failures record exit code/failure reason only.
   - `phase5f_reconciliation_audit.py` CLI failures print safe type/SQLSTATE summaries instead of raw database text.
   - `phase5f_rehearsal.ps1` suppresses raw Docker/psql/pg_restore output in errors and reports; restore/verify failures write safe stage-based `status: failed` reports that overwrite any previous success report.
2. **Storage security and artifact handling.**
   - Documented exact Windows verification that the Docker Desktop/WSL VHDX backing storage is encrypted (disk image location discovery, elevated `manage-bde -status`/`Get-BitLockerVolume`, enable/move requirement), plus new `-Action storage-check` reporting VHDX paths and required verification commands.
   - Docker setup no longer writes a password temp file (uses inherited `POSTGRES_PASSWORD` env cleared in `finally`). Python temporary empty `DOTENV_FILE` contains no secrets and is removed in `finally`.
   - Output directories must be explicit and outside Git/workspace/cloud-synced folders, are created with restricted permissions, and production-copy restore/migration require operator encrypted-storage attestation (`-ConfirmEncryptedStorage` / `--confirm-encrypted-storage`). Audit artifacts/reports live only in that restricted output directory.
3. **Fail-closed restore and environment safety.**
   - Restore requires valid SHA-256 and expected source migration head; production-copy restore additionally requires encrypted-storage attestation and both source aggregate captures.
   - Env-file path guard rejects everything except `backend\.env.rehearsal[.suffix]` (rejects `.env`, `.env.test`, arbitrary paths, including teardown deletion paths).
   - Both PowerShell and Python verify local Docker context (`npipe://`/`unix:///var/run/docker.sock`, rejecting remote TCP/SSH), container identity labels, running state, exact internal-only network attachment, dedicated volume mount, proxy labels/loopback-only port, and target database before restore/migration; runner also verifies connected database identity.
   - Failed/short-circuit restores cannot leave a prior success report: restore writes `status: started` first and overwrites with `status: failed` + safe `error.stage` on any failure; passed report only after checksum, environment, restore, migration-head, and preservation checks.
4. **Production backup instructions corrected.**
   - Uses Supabase-documented `sslmode=verify-full` with downloaded server root certificate mounted read-only (`PGSSLMODE=verify-full`, `PGSSLROOTCERT=/certs/<cert>`), Session pooler/direct connection, and hostname matching.
   - Password handling wrapped in nested `try/finally` guarantees `PGPASSWORD` cleanup and `ZeroFreeBSTR` even on failed exports.
   - Removed instructions to reset production passwords or change network restrictions; these require separate approval/coordination.
   - Added source schema/extension/large-object validation queries; documented that `--schema=public` dumps exclude large objects (synthetic probe confirmed) and that public-schema application backup is distinct from complete disaster recovery.
5. **Preservation verification added.**
   - New `phase5f_rehearsal_preservation.py` (aggregate-only material table counts; 41 material business tables) plus `phase5f_source_aggregates.sql` for exact `table|count` source captures before/after dump. Restore compare requires stable source tables to match restored counts exactly and concurrent-source tables to fall within observed min/max; mismatch/missing fails; no rows/columns printed.
   - Migration runner captures material counts before/after migration and fails on unexplained changes; expected changes are explained by matching applied migration SQL (`INSERT`/`DELETE`/`TRUNCATE` targeting the table) or canonical system-list seeding; new tables listed separately. Report documents counts are aggregate evidence only, not content proof; schema object counts are not data preservation proof.

### Verification (targeted synthetic only)

- `pytest test_phase5f_rehearsal_migrate.py -q`: **36 passed** (guards, env/output path restrictions, Docker identity validators, safe error redaction, audit stderr suppression, aggregate preservation comparisons).
- Synthetic upgrade (121 -> 123): passed; preservation verified on 41 material tables, 0 expected/unexpected changes; audit exit 0 with manifest checksum; report schema v2 safe.
- Synthetic dump/restore with mandatory SHA-256/head and source aggregates: status passed; preservation verified 41 tables (0 concurrent/mismatches); report includes verified checksum, migration head 123, object counts, extensions.
- Failure tests: checksum mismatch, non-empty target, missing production encrypted-storage attestation, missing/wrong source metadata, and `.env` env-path attempt all failed closed; failed restore report overwrote previous success report with `status: failed` and safe stage, no raw output.
- Isolation/storage: DB network internal (`Internal=true`), outbound TCP/DNS blocked in DB container, host access solely via loopback proxy; storage-check reports VHDX files and elevated verification command.
- Disposable synthetic databases/dumps removed; `prod_rehearsal_test` left empty; `dba_postgres_test` untouched. No full local suite, Playwright, or broad scans run.

### Changed files

- `backend/scripts/phase5f_rehearsal_migrate.py`
- `backend/scripts/phase5f_rehearsal_preservation.py` (new)
- `backend/scripts/phase5f_source_aggregates.sql` (new)
- `backend/scripts/phase5f_rehearsal.ps1`
- `backend/scripts/phase5f_reconciliation_audit.py`
- `backend/test_phase5f_rehearsal_migrate.py`
- `backend/docs/PHASE5F_BACKUP_AND_REHEARSAL.md`
- `backend/docs/PHASE5F_PROGRESS.md`

### Remaining limitations

- Production backup/restore/migration still not performed; encryption of the Docker/WSL VHDX drive requires elevated operator verification (scripts record attestation only).
- Apply/revert reconciliation tooling, decision-manifest tooling, schema hardening, and maintenance-window drain/replay remain future gated work.

## Phase 5F.1B.7 - Production Backup and Isolated Migration Rehearsal Preparation

Status: bounded preparation checkpoint on backend draft PR #121 (`feat/phase5f-reconciliation-audit-readiness`, baseline `a200205366a4130aeadb7e351b85e2857547beb2`); migration head remains **123** (no migrations added); no production access, production backup, production migration, deployment, merge, or production reconciliation was performed. Frontend, `dba_postgres_test`, QA data, `.env.test`, and development services were left unchanged.

### Implemented

1. **Backup/restore runbook (`docs/PHASE5F_BACKUP_AND_REHEARSAL.md`).**
   - Exact Windows PowerShell steps and Supabase dashboard navigation (PostgreSQL version, Backups observation, SQL Editor metadata queries, Session pooler/direct connection fields, password handling, network restrictions) for a manual `public`-schema custom-format `pg_dump` with `--no-owner --no-privileges`, TOC generation, SHA-256, manifest, encrypted local storage, and ACL restrictions.
   - Explicit application-database vs disaster-recovery boundary: Supabase managed schemas/Storage/Auth/realtime/Vault/roles, R2 objects, provider state/secrets (Twilio, Resend, Documenso, Meta/Facebook, Render, Vercel, GitHub Actions) are not in the database dump and require separate treatment.
   - Restore, integrity-verification, local failure recovery, and production recovery outline (RPO = last verified manual dump; no assumed Supabase Free provider backups/PITR).
2. **Isolated rehearsal environment (`scripts/phase5f_rehearsal.ps1`, `scripts/phase5f_rehearsal_proxy.pl`).**
   - Provisions separate container `dba_prod_rehearsal_test`, volume `dba_prod_rehearsal_test_pgdata`, database `prod_rehearsal_test`, dedicated port `55432`, local random credentials in gitignored ACL-restricted `backend/.env.rehearsal`, and isolated networks. Never touches `dba_postgres_test` (refuses port 5432 and non-`*_rehearsal_test` names).
   - Database container is attached only to the internal-only Docker network `dba_prod_rehearsal_test_net` (outbound blocked). A stateless localhost-only TCP proxy (`phase5f_rehearsal_proxy.pl`, no credentials/data) exposes the DB on `127.0.0.1:55432` because Docker Desktop internal networks cannot publish host ports directly.
   - `setup`, `status`, `start`, `stop`, `verify`, `restore`, `teardown` (with `-PurgeVolume`). Restore enforces SHA-256 and expected source migration head, restores with `--single-transaction --exit-on-error --no-owner --no-privileges`, and writes `restore_report.json` with verified checksum and object/migration counts.
3. **Migration-only rehearsal runner (`scripts/phase5f_rehearsal_migrate.py`).**
   - Reuses canonical `db.connection.init_database()` (baseline DDL, unapplied migrations, canonical system-list insert) without starting the app, running QA/demo seeds, SMS backfills, or workers.
   - Fail-closed target guard: `APP_ENV=test`, loopback host, explicit non-5432 port, `*_rehearsal_test` database, `DB_SSL=disable`, no production write flag; env file must be separate from `.env`/`.env.test` and only `APP_ENV`/`DATABASE_URL`/`DB_SSL` are read; `DOTENV_FILE` forced to an empty temp file; provider env vars scrubbed.
   - Writes `migration_rehearsal_report.json` (initial/final/expected head, applied migrations, duration, before/after schema object and extension counts, reused audit schema-compatibility preflight, system-list presence, sanitized errors). `--run-audit` runs the existing read-only reconciliation audit in a minimal safe subprocess environment and records exit code/manifest checksum/counts.
4. **Rollout safeguards.** Documented in `PHASE5F_RECONCILIATION_READINESS.md` section 3.1 and the backup/rehearsal runbook: feature flags do not neutralize unflagged Phase 5F behavior/migration-on-merge changes; intermediate stacked PR merges must not trigger unintended production deployments; initial worklist comes from the isolated production-copy audit and later production findings must invalidate/re-review stale decisions; maintenance windows must preserve inbound activity from Twilio webhooks, bookmarklet ingest, Documenso callbacks, Meta/Facebook webhooks, scheduled reports, workers, and UI writes.

### Verification (synthetic only)

- Targeted unit tests: `pytest test_phase5f_rehearsal_migrate.py -q` -> **25 passed**.
- Synthetic upgrade rehearsal (`synthetic_rehearsal_test` at head 121): initial 121 -> final 123, applied 122/123, schema compatibility true (51 tables / 1049 columns), system lists 23/23, status passed, audit exit 0 with manifest checksum; fresh empty -> 123 applied 123 passed; idempotent 123 -> 123 applied 0 passed; production-looking target refused with exit code 2 before any connection.
- Synthetic dump/restore: SHA-256 verified, restored head 123 and object counts (143 tables, 675 indexes, 1677 constraints, 1 sequence, 3 triggers, 5 functions) matched source; checksum mismatch refused; verify report written.
- Isolation verified: `Internal=true` for DB network, outbound TCP/DNS blocked inside DB container, host connection succeeded only through the loopback proxy.
- Disposable synthetic databases/dumps removed afterward; `prod_rehearsal_test` left empty for the approved production-copy restore. No production credentials/data, no production connection, no frontend/QA/dev-stack changes.

### Changed files

- `backend/scripts/phase5f_rehearsal.ps1`
- `backend/scripts/phase5f_rehearsal_proxy.pl`
- `backend/scripts/phase5f_rehearsal_migrate.py`
- `backend/test_phase5f_rehearsal_migrate.py`
- `backend/docs/PHASE5F_BACKUP_AND_REHEARSAL.md`
- `backend/docs/PHASE5F_RECONCILIATION_READINESS.md`
- `backend/docs/PHASE5F_PROGRESS.md`

### Remaining limitations

- Production backup has not been taken; production has not been restored/migrated. The isolated rehearsal procedure is ready and synthetically verified only.
- Apply/revert reconciliation tooling, decision-manifest tooling, and schema hardening remain future gated work.
- Maintenance-window drain/capture/replay for inbound webhooks must be designed and tested before production reconciliation.

## Phase 5F.1B.6 — Reconciliation Audit Integrity Correction Pass

Status: bounded integrity correction on backend draft PR #121 (`feat/phase5f-reconciliation-audit-readiness`, base `feat/phase5f-organization-cleanup`) from baseline `1536b296b53b6ddea510921da572f2fd6a42d423`; migration head remains **123** (no migrations added); no frontend changes, generic apply/revert tooling, production access, ownership assignments, merges, or deployments. PR remains draft/open for independent review.

### Confirmed findings and dispositions

1. **A — Schema compatibility preflight (confirmed, corrected).**
   - Added a fail-closed, read-only preflight (`verify_schema_compatibility` / `evaluate_schema_compatibility`) inside the existing read-only transaction before fingerprint/full audit. It verifies `_migrations` reports a deployed migration head >= **123** and that every required audit table/column from the head-123 schema contract exists. Incompatible targets raise `SchemaCompatibilityError`, CLI exits non-zero with deployed/required heads and missing tables/columns, and target metadata records `schema_compatibility`; the audit never executes migrations.
   - Readiness documentation now explains how to identify the deployed schema (read-only `_migrations` and `information_schema.columns` queries) and to rehearse migrations plus run the full audit against an isolated restored production copy when the deployed schema is older; no production access or migration occurred.

2. **B — Fingerprint completeness (confirmed, corrected).**
   - `deal_buyer_engagements` is now in `FINGERPRINT_TABLES`, record totals, preservation counts and extended coverage; regression asserts it is fingerprinted and that mutating it changes its table/content digest (all material audit SQL dependencies were rechecked).

3. **C — Parent-reference integrity (confirmed, corrected).**
   - Added mismatch checks for same-organization relationships: `deal_events` event lead vs deal lead; `deal_handoff_events` handoff deal/lead and deal/lead association; `deal_assignment_agreements` buyer-engagement deal/lead/buyer association (agreement buyer compared only when non-null). Findings are reported as `inconsistent_record_reference` without rewriting records; legitimate nullable/shared references (NULL buyer, shared/NULL-organization buyers, optional agreement links, nullable lead organization cross-org guard) are preserved.

4. **D — Evidence aggregation (confirmed, corrected).**
   - `Collector.add_ambiguity` now merges all distinct evidence deterministically in canonical sorted order (deduplicated; single evidence remains an object, multiple distinct documents become a sorted list) while retaining reason/priority merging. Regression covers a receipt with simultaneous lead-association and void-evidence financial inconsistencies and an agreement with simultaneous marketing-cycle and buyer-engagement reference discrepancies.

5. **E — Governance classification (confirmed, corrected).**
   - Grant statistics and designation anomalies now use the approved canonical authority SQL semantics from `governance/service.py`, exposing `outstanding_rows`, `effective_rows`, `active_rows` (= effective), `suspended_rows`, `revoked_rows`, `historical_ineffective_rows`, `legacy_unbound_designation_rows` and full `effective_status_counts`. Intentionally ineffective historical grants (legacy unbound, removed designation, suspended designation, ineligible grantor/delegate, suspended/revoked) are preserved and counted for review rather than reported as live authority or requiring historical repair; genuine missing/mismatched designation provenance remains flagged. Regressions cover effective, unbound, removed, suspended, revoked and mismatched grants.

6. **F — Redaction (confirmed, corrected).**
   - Generic orphan-organization findings now pass table context to the display-name helper; sensitive newly covered domains never fall back to names/evidence/recipient/payload fields. Fallback identifiers no longer serialize arbitrary row columns: non-ID records use a stable non-disclosing SHA-256 digest while management review retains useful record IDs. Regressions cover orphan-organization findings on suppression/governance/agreement domains, manifest secret-token checks, and direct helper checks for expense names, recipient data, evidence and payloads.

### Verification (local)

- `pytest test_phase5f_reconciliation_audit.py -q`: **15 passed** (11 prior + 4 new real-PostgreSQL regressions covering schema preflight fail-closed behavior, redaction helpers/fingerprint dependencies, and all C/D/E/F integrity corrections), including deterministic manifests and unchanged database fingerprints.
- Focused Semgrep scan on modified production file `scripts/phase5f_reconciliation_audit.py`: **0 findings** (after annotated static canonical-SQL f-strings consistent with existing dynamic-SQL audit queries).
- Only the reconciliation audit suite was run locally; full-suite/CI verification is delegated to GitHub Actions at the final pushed draft PR head.

### Changed files

- `backend/scripts/phase5f_reconciliation_audit.py`
- `backend/test_phase5f_reconciliation_audit.py`
- `backend/docs/PHASE5F_RECONCILIATION_READINESS.md`
- `backend/docs/PHASE5F_PROGRESS.md`

### Remaining material limitations

- No production access, production schema migration, production audit execution, apply/revert tooling, ownership assignment, merge, or deployment was performed.
- If production is on an older schema, migration rehearsal and full audit must occur on an isolated restored production copy under separate approval; production migration remains separate.

## Phase 5F.1B.6 — Reconciliation Audit Readiness

Status: implemented and ready for independent review on a new backend draft branch stacked on `feat/phase5f-organization-cleanup`, from approved baseline `aed8017e84440e972d52359d81579a3f925a8d23` (PR #120); frontend PR #121 unchanged at `262a4b7d9ae3b8e96d28142469d4bffefdec1c48`; migration head remains **123** (no migrations added); PRs remain open/unmerged; no production access, reconciliation writes, ownership assignments, owner designations, apply/revert implementation, frontend changes, merges, or deployments.

### Findings and dispositions

1. **Extended audit coverage gaps closed.**
   - The read-only reconciliation audit now fingerprints and reports preservation/reference coverage for report subscriptions and legacy organization daily briefing recipients; communication suppressions, consents, revocation history, protected provenance and governance provenance tables; deal receipts, expenses, deal events, handoff events, task events, collaborators, assignment agreements, readiness items and marketing cycles; calendar reschedule history; communication obligation events; and SMS conversation assignment history.
   - Manifest schema version is now **2** with an `extended_coverage` section while preserving existing proposal and ambiguity semantics. Deterministic per-table fingerprints and `record_totals` cover every new table; orphan organization and parent-reference checks cover the applicable new tables.
   - Legitimate global report defaults, global suppressions, excluded demo/training scopes, legacy revocation rows without immutable operator evidence, legacy unbound grants, and retired daily-briefing configuration are distinguished from integrity issues and preserved for review.
   - Historical recording actors, revokers and assignees are labeled as historical references, never as current responsible owners; no automatic attribution proposals or historical rewrites were added.
2. **Audit safety and redaction.**
   - Database-enforced read-only execution remains intact; repeated audits produce deterministic manifests and leave the database fingerprint unchanged.
   - New anomaly checks use aggregate/statistics SQL and set-based queries returning only matching anomalies, avoiding per-record query loops and unbounded loading of large event/audit tables.
   - Manifest findings/counts redact recipient addresses, suppression/consent address keys, expense names/vendors/notes, receipt amounts, agreement payloads/provider responses, governance audit payload/evidence/reason text, and raw evidence notes.
3. **Management decision contract and production runbook documented.**
   - Added versioned contract `5f-reconciliation-decision-manifest/v1` in `backend/docs/PHASE5F_RECONCILIATION_READINESS.md`, bound to audit checksum, target database fingerprint, migration head, and individual proposal/ambiguity identifiers.
   - Documented approve/reject/defer with reviewer identity, authorized role, mandatory rationale, timestamp and change-ticket reference; documented blocking material issues versus explicitly deferrable harmless historical ambiguities.
   - Documented that a checksum alone does not authenticate management approval and specified independent approval-verification requirements for future apply tooling. Documented the required production sequence from authorized read-only audit through verified decisions, backup/PITR restore rehearsal, finding-specific controlled apply/revert tooling, isolated restored-database dry-run, approved reconciliation window, post-reconciliation validation, and separate audit-gated organization schema hardening. No provider, production operator, or production finding was assumed or invented; no apply/revert execution was implemented.

### Reproduction and regression evidence

- Added focused synthetic real-PostgreSQL regression fixtures covering all newly identified domains, including report subscriptions/legacy daily briefing recipients, suppressions/consents/protected provenance/revocation history/governance provenance, deal receipts/expenses/events/handoffs/tasks/collaborators/agreements/readiness/cycles, calendar reschedule history, communication obligation events, and SMS assignment history. Tests assert positive controls, reference/orphan findings, lifecycle/financial consistency findings, failure to convert historical actors into ownership proposals, redaction of secret recipient/address/financial/evidence tokens, deterministic repeat manifests, unchanged database state, and material-change fingerprint sensitivity across every newly covered table.
- `pytest test_phase5f_reconciliation_audit.py -q`: **11 passed** (9 prior + 2 new comprehensive real-PostgreSQL regression tests).
- Focused Semgrep scan on `scripts/phase5f_reconciliation_audit.py`: **0 findings**.
- Existing proposals and ambiguity classifications retained their approved semantics; no ownership or reference rewrite proposals were added for newly covered domains.

### Changed files

- `backend/scripts/phase5f_reconciliation_audit.py`
- `backend/test_phase5f_reconciliation_audit.py`
- `backend/docs/PHASE5F_RECONCILIATION_READINESS.md` (new)
- `backend/docs/PHASE5F_PROGRESS.md`

### Remaining material limitations

- Production read-only audit execution has not been run; no production findings exist in this checkpoint.
- Decision-manifest verification/signing tooling, backup/PITR restore rehearsal, and controlled apply/revert tooling are future gated work designed against actual production findings; management decision contract is documentation only.
- Legacy historical ambiguities are reported for management review; no automatic attribution, ownership assignment, or historical rewrite was performed.
- Full-suite verification is delegated to GitHub Actions at the final pushed draft PR head; local verification was limited to the reconciliation audit suite.

### Delivery verification

Final implementation commit SHA, exact required GitHub Actions results at that final SHA, and draft PR URL are reported in the delivery report for this push.

## Phase 5F.1B.5 — Proposal-Integrity Correction Pass

Status: final narrowly bounded correction on backend branch `feat/phase5f-organization-cleanup` (existing draft PR #120) from baseline `8602781d9fb7649b558779fcc0945e7133d3a547`; frontend PR #121 unchanged at `262a4b7d9ae3b8e96d28142469d4bffefdec1c48`; migration head remains **123**; both PRs open/unmerged; no production access, data writes, ownership assignments, migrations, frontend changes, new UI, wider runtime authorization refactors, merges, deploys, or subsequent-phase work.

### Confirmed findings and dispositions

1. **Organization eligibility for deterministic proposals (corrected).**
   - Relationship, opportunity (assigned-representative and ledger restoration), departmental restoration and calendar assignee restoration now require the record organization to be approved, non-demo and non-training through the `proposal_org_issue()` helper rather than `valid_orgs`.
   - Records in unapproved/ineligible organizations are preserved without proposal generation and reported as management-review ambiguities (`organization_not_approved_for_restoration_proposal`). Approved positive controls retain deterministic proposals.
2. **Cross-category proposal conflicts (corrected).**
   - `_proposal_conflicts_with_ambiguity()` now suppresses ownership/responsibility/assignee restoration proposals when a category G organization ambiguity affects the same record, including record-type aliases `lead` ↔ `lead_opportunity`.
   - Existing departmental suppression remains field-scoped, so an E dispositions ambiguity does not suppress an independent transaction-coordination proposal.
3. **Existing-organization reference consistency (corrected).**
   - Generic contact-linked existing-organization rows now validate configured explicit operator and parent references instead of returning after contact checks. Missing, excluded, cross-organization and unapproved references become management-review ambiguities.
   - Operator references are role-classified (`effective_responsibility` vs `historical_recording_actor`) in reasons and evidence; historical recording actors are not treated as effective responsibility. Existing-org effective responsibility mismatches produce cross-organization ambiguities; recording-actor mismatches are separately labeled.
   - SMS commitments are now included in the generic existing-org audit with conversation, event, obligation and callback-obligation parent consistency. Legitimate shared references (NULL-organization shared public buyers and NULL-organization shared campaign lists) remain preserved.

### Reproduction and regression evidence

- Three new real-PostgreSQL regression tests were added and run against baseline `8602781...` before correction; all three failed on the confirmed defects (proposals for unapproved-organization records; F/E proposals retained beside G organization conflicts; existing-org operator/parent/SMS-commitment inconsistencies unreported). The same tests pass after correction with positive controls for approved proposals retained.
- `pytest test_phase5f_reconciliation_audit.py -q`: **9 passed** (6 prior + 3 new real-PostgreSQL regressions), verifying deterministic checksums, unchanged database fingerprints across synthetic fixtures, and database-enforced read-only behavior.
- Focused Semgrep scan on `scripts/phase5f_reconciliation_audit.py`: **0 findings**.

### Changed files

- `backend/scripts/phase5f_reconciliation_audit.py`
- `backend/test_phase5f_reconciliation_audit.py`
- `backend/docs/PHASE5F_PROGRESS.md`

### Remaining material limitations

- Existing-org operator/parent consistency validation reports explicit reference conflicts as management-review ambiguities but does not rewrite historical actor/reference fields.
- Cold-inventory counts remain explicitly labeled preservation/classification counts, not canonical dial-eligible inventory.
- Production read-only audit execution, signed management decisions, apply/revert tooling and backup/PITR rehearsal remain outstanding.

### Delivery verification

Final implementation commit SHA and exact required GitHub CI job results at the final SHA are reported in the delivery report for this push; GitHub CI handles the full suite.

## Phase 5F.1B.5 — Reconciliation Audit Integrity Correction Pass

Status: bounded correction on backend branch `feat/phase5f-organization-cleanup` (existing draft PR #120) from approved baseline `0d8f9869952ca6745fe08798ee3ff647ae216eba`; frontend PR #121 unchanged at `262a4b7d9ae3b8e96d28142469d4bffefdec1c48`; migration head remains **123** (no migrations added); both PRs open/unmerged; no production access, reconciliation writes, owner assignments, new UI, merges, deploys, or subsequent-phase implementation.

### Confirmed findings and dispositions

1. **Authoritative ownership evidence (corrected).**
   - Relationship, opportunity, departmental and calendar restoration now evaluate only the latest authoritative ledger outcome. Same-timestamp ledger conflicts, ledger/contact organization mismatches, release/return/removal/invalidation/reassignment-required outcomes, pending handoffs, and current-vs-latest-ledger contradictions require management review instead of generating deterministic proposals. Backward history search (deal responsibility restoration) was removed.
   - Ledger candidates now require domain-specific live eligibility: relationship owner active/non-deleted/same-org; opportunity role/prospect dialer access/training restriction; dispositions and transaction-coordination capability/training restriction; event active/non-deleted/same-org. Explicit opportunity ownership on agent-linked opportunities is validated without substituting agent relationship ownership or acquisition credit.
2. **Obligation and inventory classification (corrected).**
   - Outstanding callbacks, Texted Back legacy lists and SMS commitments now take precedence over No Answer and ordinary inventory classification; their contacts stay excluded from cold inventory.
   - Effective obligation/commitment responsibility follows canonical semantics (callback: assigned → scheduled event assignee → contact relationship owner; message/SMS: conversation assignee → contact relationship owner). Missing, inactive, deleted, cross-organization and ineligible operators produce management-review ambiguities; recording/creating actors are no longer treated as responsible merely because an ID exists. Deadlines, attempt counts, scheduling and retry/state evidence are preserved unchanged.
   - Cold-inventory counts are explicitly labeled `preservation_classification_counts_not_dial_eligible` with `dial_eligible_inventory=false`; the previous misleading `eligible_counts` key was replaced by `classification_counts` because canonical dial eligibility is not evaluated in this checkpoint.
3. **Organization reconciliation evidence (corrected).**
   - Existing organizations are distinguished from approved, non-demo, non-training organizations eligible for restoration proposals. Unapproved targets withhold deterministic proposals and become management-review ambiguities.
   - Event, membership, generic contact-linked, deal/dependent and handoff derivations require consistent linked contact, explicit operator and parent references; missing, unresolved, contradictory, cross-sandbox or unapproved references withhold proposals and route to review. Collector conflict suppression also removes any proposal that conflicts with an ambiguity for the same record/field.
   - SMS conversation `prospect` references are normalized to the `lead` contact vocabulary for both NULL derivation and cross-organization detection. NULL-organization deals, deal dependents, responsibility history and opportunity handoffs are reported (with defensive derivation/ambiguity handling) instead of silently skipped.
   - Legitimate shared/public buyer provenance preservation remains intact and now also requires absence of `origin_lead_id`, matching confirmed public-buyer semantics.
4. **Reproduction evidence.** Three new real-PostgreSQL regression tests were run against baseline `0d8f986...` production script and failed on the confirmed defects (unexpected deal restoration past a returned ledger entry; legacy callback/Texted Back classified as No Answer/not excluded; proposal targeting an unapproved organization). The same tests pass after correction.

### Changed files

Production:
- `backend/scripts/phase5f_reconciliation_audit.py`

Tests:
- `backend/test_phase5f_reconciliation_audit.py`

Docs:
- `backend/docs/PHASE5F_PROGRESS.md`

### Targeted verification

- `pytest test_phase5f_reconciliation_audit.py -q`: **6 passed** (3 existing + 3 new real-PostgreSQL correction regressions), including deterministic manifest checksums, unchanged database fingerprints across synthetic fixtures, unchanged database-fingerprint checks in every new regression, and the existing database-enforced read-only (`SQLSTATE 25006`) test.
- New regressions cover: deal returned/release history, same-timestamp deal/disposition conflict, capability rejection, pending handoff precedence, opportunity same-timestamp/cross-org ledger conflict, agent-linked explicit owner validation, prospect dialer/training eligibility, assigned-representative vs ledger conflict, 3-row relationship same-timestamp conflict, relationship ledger org mismatch/current-vs-release conflict, calendar same-timestamp/current-vs-release conflicts, legacy callback/Texted Back precedence, canonical responsibility validation for creators/inactive/cross-org/missing and valid contact-owner fallback, SMS commitment responsibility, cold-inventory labeling, unapproved/missing/unresolved/operator/parent organization evidence withholding, SMS prospect→lead derivation/cross-org, NULL-deal/dependent defensive handling, and public-provenance preservation with origin-lead exclusion.
- Focused Semgrep scan on `scripts/phase5f_reconciliation_audit.py`: **0 findings**.
- No other production code changed, so no ownership/commitment/isolation suites outside reconciliation audit tests were required; no full local suites, migrations, frontend changes, production access, reconciliation writes, merges, or deploys performed.

### Remaining material limitations

- `deals.organization_id` (and current deal dependent tables) are `NOT NULL` in migration head 123, so a real-PostgreSQL fixture row with NULL organization could not be inserted without schema DDL; the NULL-deal/dependent reporting paths are implemented defensively and covered by the synthetic code paths for related records, but not by a real NULL-deal row fixture.
- Cold-inventory counts remain preservation/classification counts, not canonical dial-eligible inventory; this is explicitly labeled in the manifest.
- Production read-only audit execution, signed management decisions, apply/revert tooling, and backup/PITR rehearsal remain outstanding pre-production requirements; this correction pass made no production access or reconciliation writes.

### Delivery verification

Final implementation commit SHA, exact CI check results, and required-check verification are reported in the delivery report for this push; GitHub CI handles the full suite.

## Phase 5F.1B.5 - Training Isolation and Legacy Data Reconciliation Audit Tooling

Status: implemented and ready for independent review on backend branch `feat/phase5f-organization-cleanup` (existing draft PR #120; approved backend baseline `6ed19ec9cec0bee309bee2a10a1797bdf8d184fa`, frontend PR #121 unchanged at `262a4b7d9ae3b8e96d28142469d4bffefdec1c48`); migration head remains **123** (no migrations added); both PRs open/unmerged; no production access, reconciliation writes, ownership assignments, system-owner designations, merges, redeploys, or subsequent-phase work.

### Confirmed findings

1. **Training shared-pool authorization gap (confirmed).**
   - Training-context identities resolve to a per-employee sandbox organization (`training-sandbox-{operator_id}`). The canonical shared-record SQL predicate in `core/demo.py` excluded only `org-demo-sandbox` from `organization_id IS NULL` visibility, so a training sandbox caller could still list/read/modify shared public-pool buyers, and could reach shared system lists through legacy NULL-org list predicates.
   - Additional hardcoded shared-list predicates in `buyers/service.py` and `leads/service.py` repeated the demo-only exclusion, and `lists/memberships.py` allowed attaching memberships to a shared NULL-org list for any organization.
   - Legitimate organization visibility of the shared buyer pool, public buyer registration/signup, demo isolation, and DBA Academy sandbox provisioning had to remain intact.
2. **No read-only legacy reconciliation audit tooling existed.**
   - The codebase had production-like reconciliation scripts and environment guards, but no bounded read-only CLI that classifies legacy contacts/obligations/events/deals/organization records against the approved Phase 5F.1B.5 rules, produces deterministic proposal manifests/checksums, or generates an actionable management worklist.

### 1. Training isolation implementation

- `core/demo.py`: `shared_org_visible(organization_id)` now returns false for both demo and training-sandbox organizations (real organizations and inherited system `None` remain true). `shared_org_visibility_sql()` now emits `organization_id = org OR (organization_id IS NULL AND org <> 'org-demo-sandbox' AND org NOT LIKE 'training-sandbox-%')`. This centrally closes the shared-buyer/campaign-list visibility gap for every service using the canonical predicate (buyer reads/writes, dialer eligibility/policy, events contact validation, etc.).
- `buyers/service.py`: replaced the remaining hardcoded demo-only predicates in buyer listing, trash/empty-trash filtering, and target campaign lookup with the canonical helper; `record_no_answer` now also scopes its phase-3 pre-read by the canonical shared predicate so a training call cannot read shared-buyer list metadata. All buyer reads/writes remain inaccessible to training identities; shared public buyer access for real organizations is unchanged.
- `leads/service.py`: target campaign lookup and import-status lookup now use the canonical helper, so training cannot target/read shared lists through lead import flows.
- `prospects/service.py`: campaign-list visibility uses the canonical helper (training/demo excluded from shared lists; real organizations retain shared system-list visibility).
- `lists/service.py`: `_check_tenant_scope` now rejects shared (NULL-org) lists for demo and training organizations with the standard not-found behavior (no existence leak), while real organizations can still access shared system lists.
- `lists/memberships.py`: `add_membership` refuses to attach any membership to a shared NULL-org list for demo/training organizations (in addition to existing cross-org refusal). Training can still create/use its own sandbox lists and contacts.
- `lists/membership_router.py`: durable campaign listing now uses the canonical shared predicate; live company campaign membership listing remains scoped to legitimate organizations.
- **Academy compatibility preserved:** DBA Academy exercises already use per-sandbox `campaign_lists` equivalents (`db/training_seed.py::SANDBOX_LISTS`, owned by the training sandbox organization), not live shared system-list rows or company memberships. The existing sandbox snapshot/metadata path is preserved and covered by a regression asserting every required training list key is provisioned to the sandbox organization and none are NULL-org shared lists.
- Public buyer signup (`BuyerService.create_buyer` with organization None/website registration) remains functional and creates the confirmed shared-pool buyer; regression asserts training cannot see/modify it while a real company still can.

### 2. Read-only reconciliation audit tooling

New CLI: `backend/scripts/phase5f_reconciliation_audit.py`.

- **Safety and modes**
  - Uses the shared `db.environment.assert_safe_database_environment("read")` guard and `get_db_context(operation="read")`.
  - Both `--mode audit` (full classification/report/worklist) and `--mode dry-run` (proposal-manifest review) open one PostgreSQL `REPEATABLE READ READ ONLY` transaction and verify `SHOW transaction_read_only = on` before any query. Writes inside the audit scope fail at the database engine with SQLSTATE `25006` (read-only transaction), so read-only enforcement is database-enforced rather than convention-based.
  - Loads `DOTENV_FILE` when explicitly set (otherwise the existing local `.env` convention); refuses to bypass the environment guard. No apply/revert/mutation mode exists.
- **Deterministic manifest**
  - Sorted canonical JSON with `schema_version`, `tool`, `mode`, `read_only`, `rule_catalog`, `target` (`app_env`, safe host/port/db, `migration_head`, per-table + combined database fingerprint), `excluded_scopes` (demo/training organizations), `record_totals`, `intentional_shared`, `preserved`, `dialing_provenance`, `cold_inventory`, `counts` (`by_record_type`, `by_category`, `by_discrepancy`), `proposals`, `ambiguities`, `management_review` (worklist), and `manifest_checksum` (`sha256` of canonical manifest excluding the checksum field).
  - Database fingerprint: per-table row count + deterministic hash of every row (`MD5(t::text)` 60-bit sums) for 31 audited tables, combined with SHA-256. No wall-clock timestamps are included in the manifest/checksum.
- **Classification rules implemented**
  - **A — Untouched contacts and ordinary dialing inventory:** preserved unchanged; counts split untouched vs ordinary dialing inventory; list provenance counts (`list_id` or unassigned) and preserved eligibility fields recorded; no proposals.
  - **B — No Answer:** preserved historical attempts, retry policy/state (`no_answer_count`, No Answer lists, work-state attempt evidence) with evidence counts; never proposed for deletion/alteration.
  - **C — Nurture, Active Relationships, Dormant:** identifies missing ownership and conflicting attribution. Explicit `relationship_ownership_history` ledger rows (valid active same-org operator, non-release action) can support a management-approval proposal to restore owner; missing/invalid/foreign-owner conflicts, same-timestamp ledger conflicts, or absent ledgers produce actionable management-review ambiguities. Activity, notes, list membership, and acquisition credit are never used to fabricate ownership.
  - **D — Callbacks, Texted Back and other outstanding obligations:** open callbacks/message-response obligations and pending SMS commitments are preserved (state/deadline/contact/responsibility evidence); contacts with open obligations or callback/texted-back legacy work-state lists are explicitly excluded from cold inventory. Missing responsibility on open obligations is a high-priority worklist ambiguity; no obligation is proposed for closing/reassignment.
  - **E — Active opportunities and deals:** seller-track active opportunities (non-agent leads) are checked for acquisition responsibility: explicit valid `assigned_representative_id` (migration 113 seller semantics) or explicit opportunity-responsibility history can support a proposal; missing/external credit, reassignment-required flags, or pending handoffs become ambiguities/worklist items. Agent-linked opportunities are preserved with agent-linked semantics (no auto-created/acquisition-owner proposal). Active deals are checked separately for `dispositions` and `transaction_coordination` responsibility, with pending handoffs preserved and explicit responsibility ledger proposals when valid; each missing department is reported independently.
  - **F — Calendar events and follow-ups:** event scheduling/status/completion evidence and assignment history counts preserved; pending events missing assignee are flagged; valid latest explicit assignment-history entry can support an assignee restoration proposal; invalid/cross-org assignees are flagged as conflicts.
  - **G — Legacy organization records:** classifies intentional shared records (shared system lists, confirmed public signups: `source='public_form'` + `acquisition_method='website_registration'` + no acquisition operator + no origin lead), ambiguous/unexplained NULL-organization records, orphaned organization references (for 27 audited org-bearing tables), orphaned contact/membership/deal references, cross-organization inconsistencies (events, contacts, memberships, call logs, documents, SMS, obligations, allocations, deals/departments/handoffs/history), and unapproved organizations (with operator/contact counts). Deterministic organization derivation proposals are emitted only when an authoritative parent (linked contact/list/deal/event) is consistent; no blanket default-organization assignment occurs, and ambiguous/missing evidence is routed to management review.
- **Proposals and worklist**
  - Each proposal carries stable `proposal_id`, rule, category, record type/id/display name/org, field/current/proposed value, sorted evidence, reason, and `requires_management_approval: true`.
  - Each ambiguity carries stable `ambiguity_id`, classification, priority, sorted actionable reasons, structured evidence, and suggested action. `management_review.worklist` merges ambiguities and proposal reviews sorted by priority/category/record with record IDs/names/org/issue/reasons/action so owners need not search the CRM manually.

### 3. Management review process and production runbook

**Management review of unresolved records (business owners + operations lead):**

1. Run the local/staging read-only audit, verify target fingerprint + migration head + manifest checksum, and approve a review assignment per worklist item. Treat the manifest/worklist as the record of record IDs, displayed names, organization, issue category, evidence summary, and next action.
2. **Agent/buyer relationship ownership:** reviewers verify ownership against source relationship/assignment records or direct employee confirmation. Explicit ledger restoration proposals are approved/rejected individually; conflicts (inactive/missing/cross-org owner, ledger/current mismatch) require a written ownership decision. Never use call activity, notes, list membership, acquisition credit, or performance metrics as ownership evidence.
3. **Active opportunity/deal responsibility:** confirm acquisition responsibility for seller-track opportunities separately from disposition and transaction-coordination responsibility on active deals. Preserve agent-linked opportunity semantics, pending handoffs, pricing/financial fields, and existing responsibility history; assign missing responsibilities through the normal authorized workflow after approval.
4. **Unassigned commitments and calendar events:** preserve callback/texted-back/SMS deadlines, retry policy, work-state evidence, event times, assignment history, and completion evidence. Assign a responsible operator before any inventory cleanup; outstanding obligations stay excluded from cold inventory until resolved normally.
5. **Organization and shared-pool ambiguities:** confirm intentional shared records (confirmed public buyer signups, shared system lists) and preserve them. For unexplained NULL-org records, orphans, cross-org inconsistencies, and unapproved organizations, reviewers trace source evidence and decide retention/repair/isolation per record class; no blanket assignment to the default organization is permitted. Management decisions are recorded against manifest record IDs/proposal IDs before any future reconciliation.

**Subsequent production audit, approval, controlled reconciliation, validation, recovery and rollout sequence (not yet executed):**

1. **Read-only production audit:** authorized operator runs `phase5f_reconciliation_audit.py --mode audit --output-dir <out>` against production with explicit production environment configuration (never a developer `.env`), read-only credentials/transaction. Archive the manifest, fingerprint, checksum, summary, and worklist. Confirm `read_only=true`, migration head, and no unexpected excludes.
2. **Management disposition and approval:** business owners review the worklist and proposal manifest, resolve ambiguities, and sign off an explicit approved reconciliation scope (proposal IDs, record IDs, exceptions). No production data is changed during this step.
3. **Pre-change safety:** verify a current backup/PITR restore point and perform a restore rehearsal for the target database; record the pre-change database fingerprint; schedule a write freeze/controlled window and rollback authority.
4. **Controlled reconciliation (future separate checkpoint):** only after independent review of the production audit findings and approval, build/verify narrowly scoped apply and revert tooling (not built in this checkpoint) that binds to the approved manifest/checksum, re-verifies the target fingerprint before writing, applies only approved proposal IDs in idempotent batches with audit logging, and never performs blanket ownership/contribution/financial/performance attribution. No new management UI is built yet; requirements are to be finalized after the production read-only audit establishes actual needs.
5. **Post-reconciliation validation:** compare table counts/fingerprints against expected deltas, verify preserved invariants (no-answer attempts/work state, open obligations/deadlines, event scheduling/assignment history/completion evidence, agent-linked opportunity semantics, intentional shared records, financial/deal history, training/demo isolation), run targeted application smoke checks, and confirm no unapproved writes.
6. **Recovery and rollout:** if validation fails, stop rollout, restore from verified PITR/backup or the approved revert manifest, confirm fingerprint restoration, and reopen management review. On success, roll out in monitored stages with explicit owner communication, follow-up audit, and documentation of accepted residual limitations.

**Outstanding pre-production requirements:** production read-only audit execution and independent review of its actual findings; signed management decisions for ambiguities/proposals; verified production backup/PITR restore rehearsal; approved apply/revert tooling designed against the audit results (with manifest binding/checksum enforcement, audit logging, and rollback); validation/invariant runbook sign-off; no production credentials or writes in development. No apply/revert tooling or management UI was added in 5F.1B.5.

### Changed files

Production:
- `backend/core/demo.py`
- `backend/buyers/service.py`
- `backend/leads/service.py`
- `backend/prospects/service.py`
- `backend/lists/service.py`
- `backend/lists/memberships.py`
- `backend/lists/membership_router.py`
- `backend/scripts/phase5f_reconciliation_audit.py` (new read-only CLI)

Tests:
- `backend/test_phase5f_training_isolation_db.py` (new targeted real-PostgreSQL regressions)
- `backend/test_phase5f_reconciliation_audit.py` (new targeted reconciliation/read-only/determinism regressions)

Docs:
- `backend/docs/PHASE5F_PROGRESS.md` (this section)

### Targeted verification (local)

- Local `testdb` safely upgraded from migration **120 to 123** with `init_database()` (additive migrations only); existing QA data preserved; no `.env.test`, feature-flag, mocked-integration, or QA seed changes. Post-upgrade head `123`; representative QA row counts preserved (`organizations=564`, `operators=1809`, `leads=456`, `agents=937`, `buyers=1885`, `events=326`, `campaign_lists=567`, `campaign_memberships=2611`, `deals=13`, `communication_obligations=161`).
- New training isolation suite `test_phase5f_training_isolation_db.py` — **4 passed** against real PostgreSQL: training cannot list/read/update/delete/record-no-answer/move shared public-pool or other-company buyers while legitimate company access and public buyer signup still work; training/demo cannot claim shared/foreign lists; training cannot attach memberships to shared or live company campaign lists while sandbox lists and company memberships work; Academy sandbox provisioning retains all required training-list equivalents scoped to the sandbox org with zero shared NULL-org lists.
- New reconciliation suite `test_phase5f_reconciliation_audit.py` — **3 passed** against real PostgreSQL: database-enforced read-only rejection with SQLSTATE `25006`, unchanged database/table fingerprints, deterministic audit/dry-run manifests and checksum validation, intentional shared public buyer/system preservation, ambiguous NULL-org reporting without default-org assignment, explicit-ledger ownership proposals, no fabricated ownership from acquisition credit/notes/activity, conflicting attribution detection, outstanding obligation preservation/exclusion from cold inventory, active opportunity/deal responsibility detection, event responsibility proposals/ambiguities, cross-org event/membership detection, membership org derivation proposal, unapproved organization reporting, actionable worklist, and fixture cleanup.
- Focused existing regression selection (`test_demo_account.py`, `test_academy.py`, `test_list_claims.py`, `test_list_creation.py`, `test_environment_guard.py`) plus the two new suites: **92 passed**.
- Local CLI runs (`--mode audit`) produced deterministic manifest checksums (two consecutive runs identical) and an actionable worklist; dry-run exercises the same read-only enforced path.
- Focused Semgrep scan on changed production files: `scripts/phase5f_reconciliation_audit.py` **0 findings**; other changed files show only pre-existing heuristic dynamic-SQL/placeholder-in-string warnings on unchanged lines (`lists/membership_router.py:244`, `lists/service.py:192`, `lists/service.py:422`) — no new findings introduced.
- Full local suites, repository-wide scans, Playwright/browser QA, frontend changes, migrations, production access, reconciliation writes, owner assignments, system-owner designations, PR merges, redeploys, and phase 5F.1B.6+ work were intentionally not performed per instructions.

### CI evidence

- Backend branch `feat/phase5f-organization-cleanup`, existing draft PR #120 (stacked; not merged).
- Implementation commit: `ba6e4dbb62e88666affbf3e8d844dfba48aed4be`
- CI run: https://github.com/korybecker/DBA-Systems-Backend/actions/runs/53231287728
- Results at that SHA: `unit-tests` **1251 passed / 310 skipped**; `test` **1559 passed / 2 skipped**; mandatory PostgreSQL integration gate `collected=296 executed_passed=296 executed_failed=0 skipped=0 forbidden_db_skips=0`; bootstrap verified fresh + idempotent rerun + 110→head upgrade `migrations=123 head=123`; gate environment `migrations=123 head=123`.
- This documentation-only follow-up records the exact implementation SHA and CI evidence; CI at the final pushed documentation HEAD is verified separately in the delivery report.
- Frontend PR #121 unchanged except narrowly necessary Academy compatibility correction — none was required (Academy sandbox list equivalents already satisfy compatibility; no frontend changes).

### Remaining limitations / pre-production notes

- Reconciliation tooling is intentionally read-only/audit-only: no production apply/revert tooling or new management UI was built; its requirements are deferred until the production read-only audit establishes actual needs.
- Fingerprint hashes use deterministic row-content MD5 sums (60-bit paired sums + counts); they are intended for change detection/audit evidence, not cryptographic row authentication against an active adversary.
- Ambiguity detection is conservative and evidence-based; production results may identify additional legacy edge classes for management decisions, but the tool never assigns default org, owner, contribution credit, financial evidence, or performance attribution automatically.
- The local testdb QA dataset contains pre-existing fixture anomalies (orphaned org references, ambiguous NULL-org records) intentionally surfaced by the audit; they were not cleaned up or modified.

### Approximate elapsed time

Approximately 40 minutes of implementation, local DB upgrade/testing, Semgrep verification, documentation, and CI monitoring.

## Phase 5F.1B.4 - Final Transactional and Coverage-Consistency Correction

Status: bounded correction on backend branch `feat/phase5f-organization-cleanup` (existing draft PR #120) from baseline `493ab3137e124ff001b11e3b66fa8a8f29fbe95a`; frontend unchanged at `262a4b7d9ae3b8e96d28142469d4bffefdec1c48`; migration 123 unchanged (no new migration, approved coverage model preserved); both PRs open/unmerged; no production access, real communications, merge or deploy.

### Confirmed findings and corrections

1. **Explicit-period successful sync bypassed full required-scope coverage verification.**
   - `_period_snapshot_status` returned complete immediately after a successful sync without re-running `_get_period_coverage()`; historical cached Twilio categories or Meta accounts contributing to the period total could therefore be silently uncovered.
   - Correction: successful explicit-period syncs now re-evaluate persisted coverage for every required scope (tracked plus cached contributing categories/accounts). If any contributing historical scope lacks verified coverage, the provider is reported `complete=False`, `coverage_status="missing"` (not verified/authoritative) even though the configured scope refresh succeeded.
2. **Month-to-date completeness inferred from snapshot freshness alone.**
   - MTD summary paths used `_ensure_fresh_*`/freshness to set complete/verified_zero without persisted coverage evidence.
   - Correction: MTD completeness now requires persisted `billing_snapshot_coverage` evidence spanning the full month-to-date period for every required category/account. Fresh cached rows without coverage are `coverage_status="missing"`, `complete=False` and never `verified_zero`; verified zero requires persisted full-period coverage. Dry-run MTD remains read-only and uses the same coverage evidence.
3. **Sync writes were not atomic and lacked overlap protection / provider response validation.**
   - Correction:
     - `sync_twilio_usage` and `sync_meta_spend` now run fetch/validation + snapshot upserts + scoped reconciliation deletes + coverage evidence writes inside one database transaction (`self.db.transaction()`), so any failure rolls back all three together.
     - Each sync acquires a PostgreSQL transaction-scoped advisory lock (`pg_advisory_xact_lock(hashtext('billing_snapshot_sync'), hashtext(provider))`) before fetching, serializing overlapping synchronization operations per provider while allowing Twilio/Meta independence.
     - Provider responses are structurally validated (list payload, object rows, valid `usage_date`, non-negative integer `price_cents`/`spend_cents`, valid currency when present) after all pages are fetched and before any upsert/reconciliation delete; malformed responses map to the existing sync error types and leave snapshots/coverage untouched.

### Changed files (this correction)
- `billing/service.py`
- `test_billing.py`
- `test_phase5f_report_isolation_db.py`
- `docs/PHASE5F_PROGRESS.md`

### Targeted verification (local)
- Directly affected suites (`test_billing.py`, `test_reports.py`, `test_phase5f_report_isolation_db.py`): **96 passed** against local `testdb` / `.env.test`.
- New regressions cover: explicit-period success with historical cached category/account -> missing coverage; MTD fresh cache without coverage -> missing/not verified_zero and with persisted coverage -> verified_zero; malformed provider response rejected before reconciliation; real PostgreSQL transaction rollback for both Twilio and Meta confirming snapshot upserts, scoped deletes and coverage evidence are rolled back together when coverage write fails.
- Focused Semgrep CLI (`p/owasp-top-ten` + `p/python`) on `billing/service.py`: **0 findings**.
- Migration 123 unchanged; provider pagination helpers, sparse-response support, out-of-scope historical preservation, organization isolation, read-only dry runs, and previously approved A/C implementations preserved. No frontend work.

### Remaining limitations
- The advisory lock is held during provider fetch inside the transaction to serialize overlapping sync operations deterministically; this can lengthen a transaction during provider latency, which is accepted for snapshot consistency.
- Existing snapshot rows from before migration 123 remain unverified until a successful full-period synchronization records coverage evidence; no backfill was performed.
- Raw cached platform amounts remain present in backward-compatible API fields when coverage is missing/unconfigured/stale; reports/CSV explicitly qualify them as non-authoritative for those components.

## Phase 5F.1B.4 - Final Billing Snapshot Integrity Correction

Status: bounded correction on backend branch `feat/phase5f-organization-cleanup` (existing draft PR #120) from approved SHA `860121bd8ad87b62c6b7b7ce17a120dd0cdf2c4a`; frontend unchanged at `262a4b7d9ae3b8e96d28142469d4bffefdec1c48`; migration head now **123** (additive coverage evidence only); both PRs open/unmerged; no production access, real communications, workflow execution against production, merge or deploy.

### Confirmed findings and corrections

1. **Coverage inference from min/max snapshot dates was not proof of completeness.**
   - `_read_period_coverage()` treated cached rows spanning the first and last date as covering the period, ignoring interior gaps and required Twilio categories / Meta accounts.
   - Correction: explicit-period completeness is now verified from persisted `billing_snapshot_coverage` evidence for every required scope: all tracked Twilio categories (plus any cached category contributing in the period) and the configured Meta account (plus any cached account contributing in the period), with coverage rows whose verified range contains the requested inclusive period. Matching cache endpoints without coverage evidence now yields `coverage_status="missing"`, `complete=False`.
2. **Successful synchronization did not reconcile stale cached rows omitted by the new provider response.**
   - Correction: after a successful full-period provider response, `sync_twilio_usage` deletes cached rows for each tracked category in the exact period whose dates were not returned; `sync_meta_spend` deletes cached rows for the configured account in the exact period whose dates were not returned. Rows outside the exact period/category/account scope are preserved. Legitimate sparse responses (omitted zero-activity days) are not fabricated into zero rows; provider pagination remains in the existing provider helpers and coverage is recorded only after all pages/required scopes complete successfully.
3. **Unconfigured providers could contribute cached costs to totals without qualification.**
   - Correction: primary-organization platform costs now expose `twilio_coverage_status` / `meta_coverage_status` with authoritative states `complete`, `verified_zero`, `stale`, `missing`, `unconfigured`, `not_applicable` alongside `complete`/`stale`/`configured`. Unconfigured providers return `configured=False`, `complete=False`, `coverage_status="unconfigured"`; raw cached amounts remain available for backward-compatible API fields, but monthly email and billing CSV explicitly label them as unverified cached costs and qualify totals as non-authoritative for that component. Non-primary organizations remain `not_applicable` and never see platform costs.

### Why persistent coverage metadata was necessary (migration 123)

Additional persistent metadata was necessary before introducing a migration: with sparse provider responses, a verified zero-activity period, missing interior cache, and a previously verified period after a provider outage all look identical in snapshot rows alone, and dry runs must remain mutation-free while still reporting accurate completeness. In-memory state could not distinguish these across requests, restarts or later provider failures. Migration `123_billing_snapshot_coverage.py` adds one additive idempotent table keyed by `(provider, scope_key, period_start, period_end)` storing `verified_at` and observed `record_count`. No historical snapshot rows are backfilled or rewritten; pre-existing cache rows remain unverified (missing coverage) until a successful synchronization records evidence. Historical rows outside exact sync scope and prior coverage/evidence rows are preserved.

### Coverage state behavior

- `complete`: configured provider, verified full-period coverage, nonzero cost.
- `verified_zero`: configured provider, verified full-period coverage, verified zero cost/activity (no fabricated rows).
- `stale`: configured provider, previously verified full-period coverage retained after a failed refresh; cached cost shown with stale qualification.
- `missing`: configured provider, no verified full-period coverage (interior gaps, partial categories/accounts, missing cache); cost is unavailable/not authoritative.
- `unconfigured`: provider credentials are unset; cached historical cost is labeled unverified and totals are qualified.
- `not_applicable`: non-primary organization (platform costs excluded by isolation).

### Changed files (this correction)
- `db/migrations/123_billing_snapshot_coverage.py` (new additive coverage evidence table)
- `billing/service.py` (coverage evidence verification, exact-scope reconciliation, coverage states, unconfigured qualification, sparse/paginated provider support)
- `billing/schemas.py` (coverage status fields)
- `billing/report.py` (accurate CSV status and total qualification labels)
- `reports/tasks.py` (accurate monthly email labels and unconfigured-stale-missing qualification)
- `scripts/ci_prepare_test_database.py` (expected migration head 123 and coverage-table schema gate)
- `test_billing.py`, `test_reports.py`, `test_phase5f_global_governance_db.py` (focused regressions and head-123 compatibility assertions)
- `docs/PHASE5F_PROGRESS.md`

### Targeted verification (local)
- Directly affected suites (`test_billing.py`, `test_reports.py`, `test_billing_seed.py`, `test_migration_runner.py`, `test_phase5f_report_isolation_db.py`): **106 passed** against local `testdb` / `.env.test`.
- New focused regressions cover: missing interior coverage despite matching endpoints; legitimate zero-activity periods and sparse responses; successful refresh followed by provider failure; previously cached records omitted by a new response (including preserving out-of-scope rows); unconfigured providers with historical cached costs; accurate monthly email and CSV completeness/qualification labels for complete, verified-zero, stale, missing, unconfigured and not-applicable states.
- Migration 123 applied idempotently to local `testdb` (verified columns and re-run safety).
- Focused Semgrep CLI (`p/owasp-top-ten` + `p/python`) on modified production files: **0 findings**.
- No frontend changes; local QA data/.env.test preserved; no full local suite or repository-wide Semgrep run; no production workflow executed.

### Remaining delivery/data limitations
- Existing snapshot rows created before migration 123 have no coverage evidence and are reported as missing/unverified until a successful full-period synchronization records coverage.
- Raw API cached amounts remain present for backward compatibility when status is unconfigured/missing/stale; only qualified report/CSV rendering and coverage fields mark them non-authoritative. No unverified cached cost is relabeled as verified zero.
- Coverage rows are retained per verified period/scope as evidence (small additive rows, no pruning added here); historical snapshot rows outside the exact synchronized scope are preserved and not backfilled.
- Previously accepted A (concurrency) and C (delivery-time authorization) implementations are unchanged.

## Phase 5F.1B.4 - Integrity Correction (Concurrency, Previous-Month Completeness, Delivery-Time Authorization)

Status: narrowly bounded correction on backend branch `feat/phase5f-organization-cleanup` (existing draft PR #120); frontend unchanged at `262a4b7d9ae3b8e96d28142469d4bffefdec1c48`; migration head remains **122** (no new migration, no new queue); both PRs open/unmerged; no production workflow executed, no real email delivery, no production access.

### Confirmed findings and corrections

#### A. Report concurrency normalization
- Finding: `.github/workflows/reports.yml` used `github.event.schedule` (cron expression) for scheduled runs and `github.event.inputs.report_type` for manual runs, so a manual execution and the scheduled execution of the same report type could overlap.
- Correction: workflow-level concurrency group is now `email-reports-${{ (workflow_dispatch && report_type) || (cron monthly -> monthly_financial_summary) || (cron weekly -> weekly_team_performance) || 'daily_briefing' }}`. Manual and scheduled runs of the same report type share one canonical group; different report types retain independent groups. `cancel-in-progress: false` preserved.
- Sequential rerun deduplication (`report_subscriptions.last_sent_at` vs fixed schedule delivery window) is unchanged and covered by existing + new dispatch tests.
- No delivery queue, schema change, or exactly-once claim introduced.

#### B. Previous-month financial completeness
- Finding: explicit previous-calendar-month summaries called the generic rolling `_ensure_fresh_*` path (30-day Twilio/Meta sync window and generic recent-snapshot freshness), which could omit early-month snapshots for a 31-day month and could serve generic recent cache on delayed execution without proving coverage of the requested month.
- Correction in `billing/service.py`:
  - Explicit-period summaries (`period_start`/`period_end`) synchronize Twilio/Meta with the exact inclusive requested period bounds, regardless of generic freshness, via explicit `start_date`/`end_date` parameters on `sync_twilio_usage` and `sync_meta_spend`.
  - After sync/failure/dry-run, period coverage is verified from cached snapshots spanning `start_day..end_day`; summary exposes `twilio_complete` / `meta_complete` alongside existing `*_stale`/`*_configured` fields.
  - On refresh failure with incomplete coverage: `stale=True`, `complete=False`; cached subset remains visible in API data but monthly email labels the provider cost `Unavailable (incomplete snapshot coverage)` and marks the total `(Twilio unavailable/incomplete)` / `(Meta unavailable/incomplete)` or `(stale - refresh failed)` instead of presenting it as authoritative.
  - Manual billing CSV includes Twilio/Meta snapshot status rows (`Not configured`, `Unavailable (incomplete snapshot coverage)`, `Stale (refresh failed)`, `Complete`).
  - Ordinary MTD billing behavior, unconfigured/mock mode, primary-organization-only platform cost visibility and mutation-free dry runs (`refresh_snapshots=False` makes no provider calls) are preserved. No provider idempotency/exactly-once claim added.

#### C. Delivery-time authorization
- Finding: dispatch revalidated before generation and once before entering the delivery phase, but did not revalidate organization/subscription/recipient membership immediately before each provider send; pending follow-up notifications were emitted without a final live organization/operator check.
- Correction:
  - Each provider send now calls `ReportsService.resolve_delivery` immediately before the send (and again after communication eligibility evaluation). If the organization becomes ineligible, subscription disabled/deleted, or recipient membership changes/removed during execution, subsequent sends stop (`emails_skipped_unauthorized` recorded); sends already accepted by the provider are not withdrawn.
  - Pending follow-up notifications are validated immediately before emission: subscription/org delivery eligibility is rechecked, payload organization must match the report organization, and each recipient is checked through canonical live org/operator eligibility (`auth.service.load_eligible_operator_organization`, demo/training org exclusion, same organization, `is_active=1`, `deleted_at IS NULL`, and `core.training.is_training_restricted`). Stale cross-organization or restricted-operator notifications are skipped (`notifications_skipped_unauthorized`).
  - Already-accepted sends cannot be withdrawn and no elaborate exactly-once mechanism added; delivery remains at-least-once under concurrent/crash races.

### Changed files (this correction)
- `.github/workflows/reports.yml`
- `billing/service.py`, `billing/schemas.py`, `billing/report.py`
- `reports/service.py`, `reports/tasks.py`
- `test_reports.py`, `test_billing.py`, `test_phase5f_report_isolation_db.py`
- `docs/PHASE5F_PROGRESS.md`

### Targeted verification (local)
- Backend targeted suites (`test_reports.py`, `test_billing.py`, `test_phase5f_report_isolation_db.py`, `test_phase5f_authorization_db.py`): **93 passed** against local `testdb` / `.env.test`.
  - New coverage: 28/29/30/31-day month exact sync bounds; missing early-month snapshot detection; delayed execution fully covering previous month; dry-run no provider calls; monthly email incomplete/stale labeling; pre-send revalidation stopping on recipient removal / disabled subscription / ineligible org; pending notification live operator eligibility mutations (inactive, cross-org, training-restricted) mocked and real PostgreSQL; workflow concurrency group normalization.
- Focused Semgrep CLI (`p/owasp-top-ten` + `p/python`) on modified production files: **0 findings**.
- Migration head unchanged **122**; frontend and local QA data/.env.test preserved; no production workflow executed; no real communications.

### Remaining delivery limitations
- A send already accepted by Resend before a mid-execution authorization change is not withdrawn (provider wrapper has no cancellation/idempotency key); concurrent runs or crash after provider acceptance before timestamp update may duplicate. Ordinary sequential reruns of a completed reporting period are suppressed via `last_sent_at` and the fixed schedule window.
- Previous-month platform costs are only authoritative when the full requested period was successfully synchronized or cached snapshots demonstrably span it; incomplete/stale data is explicitly labeled and withheld from authoritative display, but existing cached/partial snapshot rows are not rewritten or backfilled.
- Unconfigured Twilio/Meta credentials remain mock-mode/not configured (no network sync); no historical ownership/attribution backfill is performed.

## Phase 5F.1B.4 - Scheduled Report Organization Isolation

Status: implemented on backend branch `feat/phase5f-organization-cleanup` (existing draft PR #120); frontend change on `feat/phase5f-organization-cleanup` (existing draft PR #121); migration head remains **122** (no new migration required); both PRs left open/unmerged; no production reporting workflow executed, no real email delivery, no production access.

### Findings and decisions

1. **Explicit organization scope (confirmed):** `reports/service.py` used `_settings_org()` / `DEFAULT_ORG_ID` fallbacks and allowed `get_subscriptions(None)`; `get_subscribers()` merged a NULL-organization global fallback row for organizations without their own row; `billing/service.py` allowed `get_summary(None)` / `get_expense_report(None)` and used an optional organization predicate.
   - Report settings, subscriber resolution, content generation, billing aggregation and delivery recording now require an explicit non-empty organization id and fail closed with `OrganizationScopeError`.
   - NULL-organization global report rows are retired from effective settings and delivery resolution. Existing global/historical rows are preserved unchanged for reconciliation (no delete/rewrite/backfill).
   - Delivery eligibility requires an approved, non-demo (`is_demo=0` and not `DEMO_ORG_ID`), non-training (`NOT LIKE training-sandbox-%`) organization with its own enabled subscription and at least one recipient.
   - Live organization eligibility and current subscription configuration are revalidated before generation and again immediately before delivery; delivery uses the fresh recipient list.
   - Report settings router applies canonical `require_admin` + `require_not_demo` (live authorization, demo and training restrictions). Unapproved organizations already fail session resolution.
   - Existing behavior preserved: DBA Systems remains an internal single-company application; no new multi-tenant product functionality was introduced.
2. **Daily briefing isolation defects (confirmed):**
   - Removed the fail-open `(e.organization_id = $2 OR $2 IS NULL)` predicate.
   - Linked leads, agents, buyers and operators join with `organization_id = $1`; events with mismatched/corrupted linked entity references are excluded from the email. Soft-deleted buyer behavior is preserved.
   - Follow-up notification recipients resolve through live, same-organization operator joins (`is_active=1`, `deleted_at IS NULL`, same organization, live training eligibility). Inactive, deleted, training-restricted or other-organization operators are never notified; legitimate same-organization events and notifications remain.
   - Daily reporting day boundaries use the organization's configured analytics timezone (default `America/New_York`) converted to UTC `[start, end)` bounds, not the execution machine's local timezone or UTC date slicing.
3. **Monthly financial reporting (confirmed):**
   - Billing summary and expense report require explicit organization scope; expense SQL uses exact `organization_id = $1` equality.
   - Platform-wide Twilio/Meta cost snapshots are included only for the primary `org-driven-by-assets` (`DEFAULT_ORG_ID`) organization; other organizations receive zero platform costs and no platform snapshot sync side effect.
   - Scheduled monthly financial summary now covers the previous calendar month (billing costs, expense totals, canonical performance `custom` period), label from that covered month. Manual billing report remains month-to-date and inherits the same primary-only platform cost rule and own-expense filtering.
   - Existing platform-wide snapshots are not attributed to organizations; no fabricated org-level attribution or historical backfill.
   - Canonical analytics definitions, historical employee attribution and inclusion of inactive employees with legitimate historical activity in weekly performance reports are preserved.
4. **Fixed reporting schedules (confirmed):**
   - `reports/schedule.py` defines fixed schedules: daily briefing every morning (local day), weekly team performance every Monday (trailing 7 days preserved), monthly financial summary first of each month covering the previous calendar month. Calendar boundaries and DST use `ZoneInfo` in the organization's configured analytics timezone (default `America/New_York`), never the execution machine timezone.
   - Existing delivery hour preserved: workflow crons remain `0 12 * * *` (12:00 UTC).
   - Backend validation accepts only the fixed schedule per report type (optional confirmation; incompatible values rejected 422); responses expose fixed `schedule`, `allowed_schedules=[fixed]`, `schedule_description`, and identify incompatible stored history via `stored_schedule` / `schedule_incompatible` without rewriting it.
   - Empty recipients are allowed only while disabled; enabled reports require at least one recipient (backend validation and frontend guidance aligned). Disabled reports never deliver.
   - Frontend report panel removes schedule selection, displays the fixed schedule text, flags incompatible historical schedules, and allows saving empty recipients only when disabled.
   - No general scheduling engine implemented.
5. **Runner/workflow hardening (confirmed):**
   - `scripts/run_report.py` validates report types against `REPORT_CATALOG`; requires an explicit `--organization-id` OR `--all-eligible-organizations` mutually exclusive selector; supports `--dry-run` (read-only DB context, no provider sends, no notifications, no delivery timestamp updates, no billing snapshot refresh).
   - Workflow `.github/workflows/reports.yml` passes dispatch inputs through environment variables into shell arrays/quoted args (no direct shell interpolation), requires manual organization id and dry-run input, preserves scheduled fan-out across eligible organizations, restricts jobs to `refs/heads/main`, uses minimal `contents: read` permissions, concurrency group with `cancel-in-progress: false`, and `environment: production`.
   - Human configuration required: GitHub repository Settings -> Environments -> `production` should require reviewers/restrict deployment branches to `main`; `DATABASE_URL` and `RESEND_API_KEY` should be scoped to that environment/protected branch. The workflow `if` restricts executable refs, but environment protection rules require human setup.
   - Rerun deduplication uses persisted `report_subscriptions.last_sent_at` against the fixed schedule delivery window (daily local day, weekly local week starting Monday, monthly local calendar month) via `reports/schedule.py::delivery_already_recorded`.
   - No exactly-once claim: there is no atomic claim/lock, concurrent runs can duplicate; provider wrapper does not send an idempotency key; if at least one recipient succeeds `last_sent_at` is stamped so an ordinary rerun skips remaining failed recipients (partial delivery limitation); a crash after send before timestamp update can duplicate on rerun; if all sends fail no timestamp is stamped and a rerun retries all recipients.
6. **Legacy-data reconciliation (documented only; no automatic ownership assignment, no backfills, no production data changes).**

### Mandatory pre-production reconciliation queries

Run read-only and reconcile manually before rollout:

```sql
-- 1. NULL-org report subscriptions and duplicate global defaults
SELECT report_type, COUNT(*) AS global_rows
FROM report_subscriptions
WHERE organization_id IS NULL AND deleted_at IS NULL
GROUP BY report_type;

SELECT report_type, COUNT(*) AS row_count, array_agg(id) AS ids
FROM report_subscriptions
WHERE organization_id IS NULL AND deleted_at IS NULL
GROUP BY report_type HAVING COUNT(*) > 1;

-- 2. Organizations relying on retired global default recipients
SELECT o.id, o.name, s.report_type
FROM report_subscriptions s
CROSS JOIN organizations o
LEFT JOIN report_subscriptions own
  ON own.organization_id = o.id
 AND own.report_type = s.report_type
 AND own.deleted_at IS NULL
WHERE s.organization_id IS NULL AND s.deleted_at IS NULL AND s.enabled = 1
  AND o.is_approved = 1
  AND COALESCE(o.is_demo, 0) = 0
  AND o.id <> 'org-demo-sandbox'
  AND o.id NOT LIKE 'training-sandbox-%'
  AND own.id IS NULL;

-- 3. Incompatible legacy schedule configurations
SELECT id, organization_id, report_type, schedule,
       CASE report_type
         WHEN 'daily_briefing' THEN 'daily'
         WHEN 'weekly_team_performance' THEN 'weekly'
         WHEN 'monthly_financial_summary' THEN 'monthly'
       END AS fixed_schedule
FROM report_subscriptions
WHERE deleted_at IS NULL
  AND schedule IS DISTINCT FROM CASE report_type
         WHEN 'daily_briefing' THEN 'daily'
         WHEN 'weekly_team_performance' THEN 'weekly'
         WHEN 'monthly_financial_summary' THEN 'monthly'
       END;

-- 4. Residual organizations.daily_briefing_emails configuration
SELECT id, name, daily_briefing_emails
FROM organizations
WHERE daily_briefing_emails IS NOT NULL
  AND btrim(daily_briefing_emails) <> ''
  AND daily_briefing_emails <> '[]';

-- 5. NULL/blank-org report source records (review; snapshots are platform-wide by design)
SELECT 'events' AS source, COUNT(*) FROM events WHERE organization_id IS NULL OR btrim(organization_id) = ''
UNION ALL SELECT 'leads', COUNT(*) FROM leads WHERE organization_id IS NULL OR btrim(organization_id) = ''
UNION ALL SELECT 'agents', COUNT(*) FROM agents WHERE organization_id IS NULL OR btrim(organization_id) = ''
UNION ALL SELECT 'buyers', COUNT(*) FROM buyers WHERE organization_id IS NULL OR btrim(organization_id) = ''
UNION ALL SELECT 'operators', COUNT(*) FROM operators WHERE organization_id IS NULL OR btrim(organization_id) = ''
UNION ALL SELECT 'expense_items', COUNT(*) FROM expense_items WHERE organization_id IS NULL OR btrim(organization_id) = '';

-- 6. Invalid cross-organization entity and operator references
SELECT e.id, e.organization_id AS event_org, e.lead_id, l.organization_id AS lead_org,
       e.agent_id, a.organization_id AS agent_org, e.buyer_id, b.organization_id AS buyer_org
FROM events e
LEFT JOIN leads l ON l.id = e.lead_id
LEFT JOIN agents a ON a.id = e.agent_id
LEFT JOIN buyers b ON b.id = e.buyer_id
WHERE e.deleted_at IS NULL
  AND (
    (e.lead_id IS NOT NULL AND (l.id IS NULL OR l.organization_id IS DISTINCT FROM e.organization_id))
    OR (e.agent_id IS NOT NULL AND (a.id IS NULL OR a.organization_id IS DISTINCT FROM e.organization_id))
    OR (e.buyer_id IS NOT NULL AND (b.id IS NULL OR b.organization_id IS DISTINCT FROM e.organization_id))
  );

SELECT e.id, e.organization_id, e.operator_id, op.id AS operator_pk, op.organization_id AS operator_org,
       op.is_active, op.deleted_at
FROM events e
JOIN operators op ON op.username = e.operator_id
WHERE op.organization_id IS DISTINCT FROM e.organization_id
   OR op.is_active <> 1
   OR op.deleted_at IS NOT NULL;

SELECT e.id, e.organization_id, e.assigned_operator_id, op.organization_id AS operator_org,
       op.is_active, op.deleted_at
FROM events e
JOIN operators op ON op.id = e.assigned_operator_id
WHERE op.organization_id IS DISTINCT FROM e.organization_id
   OR op.is_active <> 1
   OR op.deleted_at IS NOT NULL;
```

### Changed files

Backend production:
- `reports/schedule.py` (new fixed schedule/period/dedupe helpers)
- `reports/schemas.py` (fixed schedule catalog, response/request validation)
- `reports/service.py` (explicit org scope, no DEFAULT_ORG_ID/global fallback, live delivery resolution, record_sent org scope)
- `reports/router.py` (require_not_demo, fixed schedule validation, disabled-empty recipients)
- `reports/tasks.py` (daily briefing isolation/notifications, previous-month billing, dry-run/revalidation/dedupe)
- `billing/service.py` (explicit org, own expenses, primary-only platform costs, previous-month window, dry-run snapshot read-only)
- `scripts/run_report.py` (canonical validation, explicit selector, dry-run)
- `.github/workflows/reports.yml` (safe inputs, trusted ref, permissions, concurrency, manual org/dry-run)

Backend tests/docs:
- `test_phase5f_report_isolation_db.py` (new real PostgreSQL/ASGI regressions)
- `test_reports.py`, `test_billing.py`, `test_phase5f_authorization_db.py` (updated contracts + regressions)
- `docs/PHASE5F_PROGRESS.md` (this section)

Frontend:
- `src/api/client.ts`, `src/hooks/useReportSettings.ts`
- `src/components/presenters/ReportSettingsPanel.tsx`
- `src/components/presenters/ReportSettingsPanel.test.tsx` (new)

### Targeted verification (local)

- Backend targeted suites (`test_reports.py`, `test_billing.py`, `test_phase5f_report_isolation_db.py`, `test_phase5f_authorization_db.py`): **84 passed** against local `testdb` (includes real PostgreSQL delivery eligibility/global-row retirement, live eligibility/subscription changes, daily related-entity + notification recipient isolation, monthly expense/platform cost isolation, weekly inactive historical attribution, fixed schedule/DST/previous-month boundaries, manual targeting, dry-run safety, rerun dedup).
- Frontend: `npx tsc --noEmit --pretty false` passed; `npx vitest run src/components/presenters/ReportSettingsPanel.test.tsx` **4 passed**.
- Headed Playwright verification (Microsoft Edge via cached playwright-core, temporary local Vite preview page removed afterward): report settings panel displayed fixed schedule "Every morning", had 0 schedule `<select>` controls, showed legacy schedule warning, rejected empty recipients while enabled, allowed save with empty recipients after disabling, 0 console errors.
- Focused Semgrep CLI (`p/owasp-top-ten` + `p/python` backend; `p/owasp-top-ten` + `p/typescript` frontend) on all modified/new production files: **0 findings**.
- Migration head unchanged **122**; local `testdb`/`.env.test`/QA data/mocked integrations preserved; test-created rows cleaned; no full local suite or repository-wide Semgrep run; no production reporting workflow executed; no real email sent.

### CI evidence

- Backend implementation commit: `36c562bce88392a34be2d68bada585a95457fa39` (initial CI run https://github.com/korybecker/DBA-Systems-Backend/actions/runs/53191534495 failed 3 regressions: environment-guard literal check on `run_report.py` and two existing daily-briefing test stubs missing the analytics-settings fetchrow; corrected in next commit without weakening assertions).
- Backend CI-fix commit (verified successful): `96a06278eb8875439808e2462312432761d9b536` - CI run https://github.com/korybecker/DBA-Systems-Backend/actions/runs/53192145923
  - `unit-tests`: **1233 passed / 300 skipped** (DB integration suites skipped by design in unit-only mode).
  - `test`: **1531 passed / 2 skipped** (only sibling frontend clone absent).
  - Mandatory PostgreSQL integration gate: `collected=289 executed_passed=289 executed_failed=0 skipped=0 forbidden_db_skips=0`; bootstrap verified `migrations=122 head=122` fresh and 110->head upgrade.
- Frontend commit (verified successful): `262a4b7d9ae3b8e96d28142469d4bffefdec1c48` - CI run https://github.com/korybecker/DBA-Systems-Frontend/actions/runs/53191568072 (typecheck, unit tests, build passed). PR #121 head matches.
- Both PRs remain open and unmerged (draft). A docs-only follow-up commit records this evidence and must pass CI at the exact final pushed backend HEAD before completion.

### Outstanding limitations / risks

- Partial/concurrent delivery limitations described above; exactly-once delivery is not guaranteed by existing delivery state/provider wrapper.
- Historical NULL-org rows, legacy schedules, residual `organizations.daily_briefing_emails`, NULL-org events and cross-org entity/operator references require the manual reconciliation above; code intentionally preserves them and excludes affected rows from delivery where they cannot be safely attributed.
- GitHub `production` environment reviewer/branch protection and secret scoping require human repository configuration.
- Daily briefing reports an event as excluded when its linked lead/agent/buyer belongs to another organization; reconciliation should identify and correct such corrupted references.
- Existing weekly report behavior uses trailing 7 days ending on the delivery day (preserved); no general scheduling engine or arbitrary schedule support exists.

### Approximate elapsed time

Approximately 55 minutes of implementation, targeted local tests, Semgrep, headed Playwright verification, and documentation (excluding CI wait).

## Phase 5F.1B.3 — Final Bounded Corrections

Status: implemented on backend branch `feat/phase5f-organization-cleanup` (existing draft PR #120) from approved SHA `c59f207274e0d3eb763827a583fa050befd257e4`; migration head remains **122** (no migration required); frontend PR #121 unchanged at `4206646cafd43e5b1b7cf606daa19e7f7d7ea6ad`; backend-only; no production access, merge, deploy, or Phase 5F.1B.4 work.

### Findings and dispositions

1. **Suppression retry exhaustion (confirmed):** `communications/eligibility.py::record_suppression()` exhausted its four conflict retries by returning any existing active row without applying protected-provenance merge rules; this could report success while a pre-existing administrative row stayed administratively revocable.
   - Fixed by extracting the merge rules into `_merge_existing_suppression()` used by both normal locked reads and conflict recovery, and by making retry exhaustion reacquire the active row with `SELECT ... FOR UPDATE` and apply the exact same merge rules. The merge verifies the provenance UPDATE rowcount and that protected incoming evidence is durably classified protected; if the row still cannot be safely merged/represented it raises explicit retryable `SuppressionWriteConflict` (`retryable=True`) instead of returning success. Existing transaction, provenance, scope, expiry/minimum-expiry, and recipient-resubscription behavior preserved.
   - Regression: `test_suppression_retry_exhaustion_merges_or_raises_retryable_conflict` (real PostgreSQL via hidden-conflict wrapper: fallback upgrades admin → protected with expiry cleared and rejects unsafe exhaustion with no row written).
2. **Audit sanitization (confirmed):** `communications/service.py::revoke_suppression()` copied historical free-text suppression reasons and submitted revocation reasons into governance audit `reason`, `previous_state.reason`, and `new_state.revocation_reason` without sanitization.
   - Fixed centrally in `governance/audit.py::insert_governance_audit` with bounded `sanitize_audit_text` / `_sanitize_reason_fields`: masks email addresses using the approved `mask_address` convention (`b***@domain`), masks telephone numbers (`***-***-1234`), redacts bearer/sensitive key-value/secret-token placeholders (`[REDACTED]`), preserves plain-language mandatory reason text, and bounds audit reason fields to 500 characters. Applies to new audit writes only (top-level `reason` plus reason/`*_reason` fields in previous/new/evidence state); immutable operator ids/organization attribution and suppression-row mandatory reasons are preserved; historical audit rows are never rewritten.
   - Regression: `test_audit_sanitizes_reason_fields_without_rewriting_history` with synthetic emails, phones and sensitive placeholders in both stored historical suppression reason and submitted revocation reason; verifies masks/redaction, meaningful reason retention, immutable operator attribution, suppression-row evidence retention, and unchanged historical audit row.
3. **Effective governance grant status (confirmed):** grant responses reported `active = revoked_at IS NULL AND suspended_at IS NULL`, and `active_only=true` filtered only `revoked_at IS NULL`, so designation-unbound/mismatched/removed/suspended grants and grants with ineligible grantor/delegate appeared active/effective.
   - Fixed `governance/service.py` with a single joined grant query (`_GRANT_SELECT_SQL`) that computes `effective`, `outstanding` (unrevoked lifecycle row), and `effective_status` (`effective`, `revoked`, `suspended`, `designation_unbound`, `designation_missing`, `designation_mismatch`, `designation_removed`, `designation_suspended`, `grantor_ineligible`, `delegate_ineligible`) in one query (no N+1), mirroring canonical operator/organization eligibility and designation binding. `active` now reflects effective authority; `active_only=true` lists only effective grants. Create/revoke responses use the same joined query. Stale outstanding grants still occupy the unique active slot so renewal still requires explicit revocation; suspended/stale grants remain historically listed with `active_only=false`.
   - Regression: `test_effective_grant_status_and_active_only_filter` (real PostgreSQL/ASGI: effective creation, unbound legacy grant exclusion + explicit revoke before renewal, owner removal/re-designation, owner suspension, delegate suspension, grantor/delegate ineligibility statuses, single-query listing count).
4. **Provisioning documentation accuracy:** updated `docs/SYSTEM_OWNER_PROVISIONING.md` to state that database triggers cover only operator/organization eligibility fields (activation/deletion, organization change, training/requalification, organization approval/demo) and that identity/credential-recovery paths are not trigger inputs (they cannot independently trigger suspension, and never clear suspension or restore suspended authority).

### Changed files (this bounded correction)

Production:
- `backend/communications/eligibility.py` (retry-exhaustion merge + `SuppressionWriteConflict`)
- `backend/governance/audit.py` (bounded audit reason sanitization)
- `backend/governance/service.py`, `backend/governance/schemas.py` (effective/outstanding grant status, effective-only `active_only`, joined single-query responses)

Tests/docs:
- `backend/test_phase5f_governance_integrity_db.py` (3 new focused regressions)
- `backend/docs/SYSTEM_OWNER_PROVISIONING.md` (accurate trigger coverage/recovery claims)
- `backend/docs/PHASE5F_PROGRESS.md` (this section)

### Focused local verification

- New/affected governance + eligibility suites: **65 passed** (`test_phase5f_governance_integrity_db.py` now **11 passed**, plus `test_phase5f_global_governance_db.py`, `test_phase5f_global_governance.py`, `test_phase5f_authorization.py`, `test_phase5f_authorization_db.py`, `test_communication_eligibility.py`).
- Affected buyers/marketing/SMS unit suites: **261 passed**.
- Focused Semgrep (`p/owasp-top-ten`, 152 rules) on modified production files: **0 findings**.
- Migration head unchanged **122**; local test environment/flags/mocks preserved; test-created local artifacts cleaned; no frontend changes/Playwright required.
- CI verification for both required checks and the mandatory PostgreSQL gate at the exact final pushed SHA is recorded in the delivery report.

## Phase 5F.1B.3 — Focused Governance Integrity Corrections

Status: implemented on backend branch `feat/phase5f-organization-cleanup` (existing draft PR #120); migration head is now **122** (additive correction migration on top of 121); frontend PR #121 unchanged at `4206646cafd43e5b1b7cf606daa19e7f7d7ea6ad`; backend-only; no production access, production owner designation, merge, deploy, or Phase 5F.1B.4 work.

### Reproduced findings and dispositions

- **Correction A — Protected suppression provenance lifecycle (confirmed):** `communications/eligibility.py::record_suppression()` returned a pre-existing administrative row unchanged when protected recipient evidence arrived, so a pre-existing `admin_manual` suppression (including expired or all/marketing-scoped rows) concealed a later SMS STOP or email unsubscribe and remained administratively revocable; concurrent insert/revoke races could also lose protected evidence or return a generated id that was never inserted.
  - Fixed by making suppression recording transactional with row locking (`SELECT ... FOR UPDATE` on the active row plus `ON CONFLICT DO NOTHING` conflict retry/re-selection so only real row ids are returned). Merge rules now: non-administrative protected incoming evidence upgrades provenance, scope, creator and clears an administrative expiration/extends indefinite protection regardless of existing all/marketing scope; protected provenance is never downgraded or expired by later administrative writes; administrative-to-administrative writes merge conservatively (never shorten expiry); administrative revocation uses the same row lock/policy check so concurrent revocation/promotion serializes safely and cannot leave protected restrictions revocable. Admin `revoke_suppression_by_id` also locks transactionally. Recipient-driven resubscription (`revoke_suppression_by_address`) remains functional and preserves verified resubscription semantics. Generic admin consent recording still cannot bypass protected suppressions (canonical eligibility checks suppression before consent).
  - Regressions use real writers (`MarketingService.record_unsubscribe`, `SmsService._apply_opt_out`, `CommunicationEligibilityService.record_suppression`, `CommunicationService.revoke_suppression`) and canonical PostgreSQL eligibility in `test_phase5f_governance_integrity_db.py`, including concurrent creation/promotion/revocation.
- **Correction B.1 — Stale delegated grants after owner re-designation (confirmed):** delegation validity only checked that the grantor had *any* active designation, so removing and re-designating the same owner silently reactivated prior grants.
  - Migration 122 adds `global_suppression_grants.granted_by_designation_id` bound to the original designation row; new grants store the owner's active designation id. Authority resolution (`governance/authority.py` owner/grant/capabilities paths) requires the bound designation to be active, non-suspended and owned by the same grantor. Legacy unbound (NULL) grants fail closed until explicitly renewed. Grant/revoke audit retains designation evidence.
- **Correction B.2 — Ordinary paths restoring suspended privileged authority (confirmed):** deactivating an owner/delegate and then reactivating/recovering/updating identity through ordinary admin paths restored authority because eligibility was only live-derived.
  - Migration 122 adds durable `suspended_at` / `suspension_reason` to `system_owner_designations` and `global_suppression_grants`, plus additive PostgreSQL triggers on operator eligibility-relevant updates and organization approval/demo updates. When an owner/delegate becomes ineligible (or an eligibility transition crosses an ineligible state), active designations/grants are durably suspended with append-only audit entries (`system_owner.suspended`, `global_suppression_grant.suspended`). Ordinary reactivation, credential recovery, identity changes and later eligibility restoration never clear suspension. Controlled owner recovery is the documented out-of-band remove + re-designate procedure (new designation id); delegate renewal requires explicit owner revoke + re-grant. Multiple owners and ordinary employee administration are unaffected.
- **Correction B.3 — Transactional authorization consistency (confirmed):** privileged mutations did not lock the live operator/organization designation state used for authorization, so an uncommitted deactivation/eligibility change could race a successful privileged mutation.
  - `load_operator_context(..., lock=True)` now locks the live operator row and its organization row `FOR SHARE`; owner/grant/designation reads use `FOR SHARE` under the same transaction. Global/delegate revocation, grant/revoke, provisioning and organization-admin suppression revocation (now revalidating live admin role, eligibility, organization and immutable operator identity inside the transaction) serialize with concurrent eligibility/designation/grant changes. Focused PostgreSQL regressions cover concurrent deactivation and designation removal.
- **Correction C — Audit completeness (confirmed):** governance audit stored only the target suppression organization, so global targets (NULL) did not distinguish the acting operator's organization; suppression rows lacked immutable revoking operator id and revocation reason.
  - Migration 122 adds `governance_audit_log.actor_organization_id` (exposed in governance audit API), `communication_suppressions.revoked_by_operator_id`, and `communication_suppressions.revocation_reason` (immutable operator id + meaningful mandatory reason written atomically with every administrative revocation via both organization-admin and global paths; response exposes them). Historical suppression rows/revocations are not rewritten (existing revoked rows keep NULL new fields; new CHECK requires both fields together once populated). Audit state/evidence continues to use masked addresses only and contains no raw recipient PII or secrets. Resubscription by address does not fabricate administrative operator evidence.

### Changed files (Correction A/B/C)

Production:
- `backend/db/migrations/122_phase5f_governance_integrity.py` (new, additive; migration 121 and earlier untouched)
- `backend/communications/eligibility.py`, `service.py`, `schemas.py`
- `backend/governance/authority.py`, `service.py`, `audit.py`, `schemas.py`
- `backend/scripts/ci_prepare_test_database.py` (head 122, new column/trigger assertions, upgrade delta)

Tests:
- `backend/test_phase5f_governance_integrity_db.py` (new real PostgreSQL/ASGI regressions for A/B/C lifecycle and concurrency)
- `backend/test_phase5f_global_governance_db.py` (fresh/upgrade migration assertions updated to head 122 plus 121→122 historical-preservation upgrade test)
- Directly affected existing fixtures/assertions updated for new SQL shapes/audit fields (`test_phase5f_authorization.py`, `test_phase5f_authorization_db.py`, `test_phase5f_global_governance.py`, `test_communication_eligibility.py`, `test_buyers.py`, `test_marketing.py`, `sms_test_helpers.py`); no assertions weakened.

Docs:
- `backend/docs/PHASE5F_PROGRESS.md` (this section)
- `backend/docs/SYSTEM_OWNER_PROVISIONING.md` (durable suspension, designation-bound delegation, controlled recovery)
- `backend/docs/communication-eligibility.md` (protected provenance merge/lifecycle + administrative revocation evidence)

### Targeted verification (local)

- New `test_phase5f_governance_integrity_db.py`: **8 passed** against local PostgreSQL `testdb` at head 122 (protected unsubscribe/SMS STOP/all/marketing transitions, admin write non-downgrade/expiry clearing, concurrent creation/promotion/revocation, owner re-designation delegation isolation, admin reactivation/delegate suspension/identity changes, training/org eligibility suspension, transactional authorization concurrency, actor/target organization audit + immutable revocation evidence + no raw PII).
- Directly affected local suites: governance/authorization unit/PostgreSQL (`test_phase5f_authorization.py`, `test_phase5f_global_governance.py`, `test_communication_eligibility.py`, `test_phase5f_global_governance_db.py`, `test_phase5f_authorization_db.py`) and communication/SMS/buyers/marketing affected suites passed; migration fresh and 120→122 / 121→122 upgrade verified on disposable databases (dropped afterward).
- Local `testdb` upgraded additively to head **122**; `.env.test`, feature flags, mocked integrations and existing QA data preserved; test-created artifacts removed.
- Focused Semgrep CLI (`p/owasp-top-ten`, 152 rules) on the 9 modified production files (`db/migrations/122_phase5f_governance_integrity.py`, `communications/eligibility.py`, `communications/service.py`, `communications/schemas.py`, `governance/authority.py`, `governance/service.py`, `governance/audit.py`, `governance/schemas.py`, `scripts/ci_prepare_test_database.py`): **0 findings**.
- Final CI status for the exact pushed final SHA is recorded below; mandatory PostgreSQL gate executed without forbidden skips.

### CI evidence (implementation commit)

- Backend branch `feat/phase5f-organization-cleanup`, existing draft PR: https://github.com/korybecker/DBA-Systems-Backend/pull/120 (not merged).
- Implementation commit: `b9f53fd0d90c5fd348c2907b84e5bf939f0a7d76`
- CI run: https://github.com/korybecker/DBA-Systems-Backend/actions/runs/53180770764
- Results: `unit-tests` **1222 passed / 293 skipped** (including 8 new governance integrity DB regressions skipped by design in unit-only mode); `test` **1513 passed / 2 skipped** (only sibling frontend clone absent); bootstrap verified `migrations=122 head=122` fresh and 110→122 upgrade; mandatory PostgreSQL integration gate `collected=282 executed_passed=282 executed_failed=0 skipped=0 forbidden_db_skips=0`.
- Both required checks completed successfully at the exact pushed implementation SHA. A docs-only follow-up commit records this evidence and is verified at the final pushed documentation HEAD.

### Remaining limitations

- Historical pre-122 delegated grants with NULL `granted_by_designation_id` intentionally fail closed until an owner explicitly revokes and re-grants them.
- Owner/delegate suspension is durable by design; reactivation or recovery of an account through ordinary administration does not restore privileged authority and requires the documented controlled owner remove+re-designate procedure or explicit grant revoke+re-grant.
- No production owners designated and no production access; legacy production ownership/data reconciliation remains the mandatory future checkpoint before rollout.
- Frontend PR #121 untouched; no Playwright needed for this backend-only correction.

## Phase 5F.1B.3 — Global Suppression Governance

Status: implemented on backend branch `feat/phase5f-organization-cleanup` (existing draft PR #120); migration head is now **121**; backend-only (frontend PR #121 unchanged at `4206646cafd43e5b1b7cf606daa19e7f7d7ea6ad`); no production owners designated; no production access, merge, deployment, legacy-data reconciliation, or 5F.1B.4 work.

### Decisions and implementation

- **System-owner authority (independent of administrator role):** Added `system_owner_designations` (immutable `operators.id` keyed, multiple active owners supported, default empty). Designation/removal exists only through the controlled out-of-band procedure `governance/authority.py::provision_system_owner` / `deprovision_system_owner`, exposed by `scripts/system_owners.py` with mandatory `--confirm`, immutable `--operator-id`, actor identity, reason and evidence reference. No HTTP endpoint, admin action, seed, or migration grants owner authority. Owner/delegate evaluation is live (`governance/authority.py`) and fails closed for inactive, deleted, unapproved, demo, training-restricted, training-organization and training-context identities; authority is bound to immutable operator id so username/identity changes, account creation, deactivation/reactivation and recovery paths cannot transfer or restore authority.
- **Delegated global suppression authority:** Added `global_suppression_grants` with grant/revocation reasons, timestamps, actor identities, immutable delegate/grantor ids and identity snapshots, preserved history, and a unique partial index for active grants per delegate. Only eligible system owners can grant/revoke (owner-only governance APIs); delegates cannot grant to themselves or others. Grant/revoke/owner-procedure transactions acquire a PostgreSQL transaction advisory lock plus row locks, preventing concurrent duplicate-grant/revocation races. Active delegation requires the granting owner to remain an eligible active owner (removal/deactivation makes delegations ineffective immediately).
- **Protected suppression policy:** Added `communications/suppression_policy.py` conservative allowlist: only `source='admin_manual'` records whose stored reason does not carry opt-out/consent/DNC/request semantics are administratively revocable. All actual consent/opt-out sources (`sms_inbound`, `email_unsubscribe`, `legacy_backfill`, `manual_dnc`, `phase2d_call_outcome`, backfill sources, etc.), `admin_manual` reasons carrying protected semantics, and unknown/ambiguous provenance fail closed on both organization-scoped and global manual revocation paths. Generic admin consent recording does not revoke protected suppressions. Existing token-verified public resubscribe and inbound SMS START/recipient-driven resubscription workflows are preserved and still record verified consent evidence. Existing protected suppression provenance is never rewritten into an administratively revocable record by later generic suppression writes (hard-scope promotion preserves provenance).
- **Governance audit:** Added append-only `governance_audit_log` (database trigger rejects UPDATE/DELETE) with organization scope, action, immutable actor/target operator ids, identity snapshots, target, reason, previous/new JSON state, sanitized evidence references (masked address only, no raw recipient PII/secrets/unrestricted evidence), timestamp and sequence. Owner designation/removal, delegation grant/revoke, and manual suppression revocations write audit entries atomically in the same transaction as their state change. Governance audit APIs are system-owner-only; existing organization audit boundaries are unchanged.
- **API/migration:** Additive migration `121_global_suppression_governance.py` (no historical migration modified, no automatic grants, no existing suppression rewrite, enforcement unchanged). Extended `POST /api/communications/suppressions/{id}/revoke` with required audited reason and explicit `scope="global"`; global rows require explicit scope plus live owner/delegate authority, org rows retain live organization-admin authority subject to protected policy. Added owner-only endpoints under `/api/governance`: `GET /owners`, `GET/POST /global-suppression-grants`, `POST /global-suppression-grants/{grant_id}/revoke`, `GET /audit`. `/api/auth/me` exposes live-derived `is_system_owner` and `can_manage_global_suppressions`. Errors use existing canonical RFC 7807 problem conventions.
- **Provisioning/recovery documentation:** Added `docs/SYSTEM_OWNER_PROVISIONING.md` with designation, removal, listing, break-glass recovery, safety controls and the mandatory future legacy data/ownership reconciliation checkpoint; updated `docs/communication-eligibility.md` for governance/protected-policy behavior.

### Changed files

Production:
- `backend/db/migrations/121_global_suppression_governance.py` (new, additive)
- `backend/governance/__init__.py`, `errors.py`, `audit.py`, `authority.py`, `service.py`, `schemas.py`, `router.py` (new)
- `backend/communications/suppression_policy.py` (new)
- `backend/communications/service.py`, `router.py`, `schemas.py`, `eligibility.py`
- `backend/auth/router.py`
- `backend/scripts/system_owners.py` (new out-of-band procedure)
- `backend/main.py`
- `backend/scripts/ci_prepare_test_database.py` (migration head 121 guard/assertions/upgrade delta)

Tests:
- `backend/test_phase5f_global_governance.py` (new unit regressions)
- `backend/test_phase5f_global_governance_db.py` (new real PostgreSQL/ASGI regressions)
- `backend/test_phase5f_authorization.py`, `test_phase5f_authorization_db.py`, `test_communication_eligibility.py`, `test_buyers.py`, `test_marketing.py`, `sms_test_helpers.py` (directly affected fixtures/assertions updated for required reason/provenance policy; no assertions weakened)

Docs:
- `backend/docs/PHASE5F_PROGRESS.md` (this section)
- `backend/docs/SYSTEM_OWNER_PROVISIONING.md` (new)
- `backend/docs/communication-eligibility.md` (updated)

### Targeted verification (local)

- New unit suite `test_phase5f_global_governance.py`: **4 passed** (default-denied capabilities/allowlist, protected provenance allowlist/fail-closed, live owner/delegate evaluation incl. inactive/deleted/unapproved/demo/training/training-context/removed grantor/revoked grant, no HTTP owner-designation route, script confirmation guard).
- New real PostgreSQL/ASGI suite `test_phase5f_global_governance_db.py`: **7 passed** against local `testdb` (head 121), covering default-denied owner/global authority; controlled provisioning of multiple owners; ordinary admin self-escalation/account-creation/reactivation/identity-change denial; delegation lifecycle, delegate non-delegation, live revocation, concurrent grant/revoke races, ineligible targets; protected opt-out/ambiguous-provenance denial via org/global paths, authorized administrative revocation, generic consent bypass denial, legitimate token-gated resubscription + enforcement before/after; cross-org/demo/training/unapproved/inactive/deleted isolation; atomic audit rollback on simulated audit failure, append-only trigger, historical identity/suppression preservation; fresh migration 121 and 120→121 upgrade with legacy suppression preserved and default-zero owners/grants.
- Directly affected existing tests: `test_phase5f_authorization.py` + `test_phase5f_global_governance.py` **16 passed**; `test_phase5f_authorization_db.py` **8 passed**; unit/API batch (`test_phase5a_api.py`, `test_demo_account.py`, `test_phase5f_org_cleanup.py`, `test_communication_eligibility.py`, `test_buyers.py`, `test_marketing.py`) **188 passed**; PostgreSQL batch (`test_phase2d_post_call_db.py`, `test_phase2e_response_workflow_db.py`, `test_phase2e_sms_foundations_db.py`, `test_phase5f_org_cleanup_db.py`) **17 passed**; SMS suites (`test_sms_service.py`, `test_sms_webhook.py`, `test_sms_dnc_blocks_calls.py`, `test_sms_directory_agent_attribution.py`, `test_sms_media.py`, `test_twilio_mock.py`) **129 passed**; `test_call_recordings.py` + `test_live_coaching.py` **13 passed**.
- Local `testdb` upgraded additively to migration head **121** with existing QA suppressions preserved (`communication_suppressions=1` before/after); `.env.test`, QA datasets, feature flags and mocked integrations untouched.
- Focused Semgrep CLI (`p/owasp-top-ten`, 152 rules) on the 16 changed production files (`db/migrations/121_global_suppression_governance.py`, `governance/*`, `communications/suppression_policy.py`, `communications/service.py`, `communications/router.py`, `communications/schemas.py`, `communications/eligibility.py`, `auth/router.py`, `scripts/system_owners.py`, `main.py`, `scripts/ci_prepare_test_database.py`): **0 findings**.
- CI-prep schema assertion helper was validated against local `testdb` (migration 121 head/tables/unique partial indexes/append-only trigger); new migration test also verified fresh migration and 120→121 upgrade on disposable databases, both dropped afterward.

### Limitations and mandatory future checkpoint

- Legacy/ambiguous suppression rows (including migration 077 backfills and `manual_dnc`/`phase2d_call_outcome`) fail closed by design and cannot be administratively revoked through generic revocation; legitimate recipient-driven resubscription remains the supported path where applicable. If an existing workflow cannot be safely classified, its restriction is preserved; no broader consent-system redesign was undertaken.
- `admin_manual` remains the only allowlisted administrative revocation source; free-text reasons carrying opt-out/consent/DNC/request semantics are also denied conservatively.
- No production owners were designated, and no actual production owners are hardcoded or seeded. The provisioning script is documented for controlled use under an approved change ticket; production writes retain the standard environment write guard.
- **Mandatory future release checkpoint before production rollout:** complete the read-only legacy operational data and ownership reconciliation (identify the two business owners' immutable operator ids, reconcile legacy owner/NULL-organization operational records, document approved changes) before designating production owners or rolling out 5F.1B.3.
- Frontend PR #121 was not modified; browser verification was therefore not performed/required.
- CI results at the implementation commit are recorded below; the docs-only follow-up commit that records this evidence is verified at the final pushed documentation HEAD.

### CI evidence (implementation commit)

- Backend branch `feat/phase5f-organization-cleanup`, existing draft PR: https://github.com/korybecker/DBA-Systems-Backend/pull/120 (not merged).
- Implementation commit: `9639b8affb81ff0db9cb5a1016db7f01d9be1246`
- CI run: https://github.com/korybecker/DBA-Systems-Backend/actions/runs/53173474351
- Results: `unit-tests` **1222 passed / 284 skipped** (including 7 new governance DB regressions skipped by design in unit-only mode); `test` **1504 passed / 2 skipped** (missing sibling frontend clone only); mandatory PostgreSQL integration gate `collected=273 executed_passed=273 executed_failed=0 skipped=0 forbidden_db_skips=0`; bootstrap and gate verified `migrations=121 head=121`.
- Both required checks completed successfully at the exact pushed implementation SHA; no CI failures or test weakening were required.

### Approximate elapsed time

Approximately 75 minutes of implementation, local PostgreSQL/ASGI/unit verification, focused checks, and documentation.

## Phase 5F.1B.2 — Transaction-Integrity Concurrency Correction

Status: implemented and pushed to backend PR #120 (`feat/phase5f-organization-cleanup`); migration head remains **120**; no frontend changes; CI evidence recorded below.

### Finding and disposition

**Confirmed: a rejected concurrent agent-track ingestion could persist scraped-agent business mutations before the HTTP 403.**

- **Reproduction (pre-fix, real PostgreSQL/ASGI):** the existing concurrent conflict regression was extended so the agent-track payload included scraped-agent contact details (`agent_name`, `agent_email`, `agent_phone`) that trigger agent creation, campaign-list creation, membership, and acquisition evidence. `ingest_webhook_lead()` resolved the scraped agent before `create_lead()` entered its conflict-resolution transaction. After the uncommitted seller transaction committed, the request correctly returned HTTP 403 from `create_lead()`'s row-locked re-authorization, but the earlier agent row persisted (`COUNT(*) == 1`), and the pre/post fingerprint changed for `agents`, `campaign_lists`, `acquisition`, and `memberships`. Pre-fix the extended regression failed at the persisted-agent assertion.
- **Correction:** `leads/service.py::ingest_webhook_lead()` now opens one `transaction()` and runs all ingestion-related business mutations through a connection-bound `LeadService` (`_ingest_webhook_lead_transactional`), so scraped-agent creation/restoration/enrichment, campaign-list and membership writes, acquisition evidence, lead insert, and stage history share the same transaction and connection. `create_lead()` retains its nested savepoint, row-locked conflict re-read, and existing-domain authorization check; raising `IngestExistingDomainError` now rolls back the entire outer ingestion transaction before the canonical 403 is returned. The initial existing-conflict authorization check is preserved. The best-effort `lead.ingested` notification is emitted after the transaction commits, so notification failures cannot roll back committed ingestion and the prior best-effort contract is unchanged.
- **Preserved behavior:** existing row-lock protections, legitimate agent and seller ingestion, same-track idempotent retries, organization-scoped deduplication and isolation, explicit agent-reference validation, and post-commit notifications remain intact.

### Changed files

Production:
- `backend/leads/service.py`

Tests:
- `backend/test_phase5f_ingest_corrections_db.py` (extended concurrent conflict regression with scraped-agent contact details and pre/post non-lead content fingerprint)

Docs:
- `backend/docs/PHASE5F_PROGRESS.md` (this section)

### Targeted verification

- Extended regression `test_phase5f_ingest_corrections_db.py::test_cross_track_ingest_conflict_authorization`: pre-fix failed with the scraped agent persisted after the expected 403; post-fix **1 passed** against real PostgreSQL `testdb`, asserting the agent is absent and the non-lead content fingerprint (`agents`, `campaign_lists`, acquisition events, memberships, notifications, stage history) is unchanged.
- Combined directly affected ingestion suites (`test_phase5f_ingest_corrections_db.py`, `test_phase5f_ingest_auth_db.py`, `test_phase5f_authorization_db.py`, `test_phase5f_authorization.py`, `test_ingest_dedup.py`, `test_apikeys.py`, `test_directory_agents.py`, `test_agent_email_states.py`) with CI-equivalent feature-flag defaults: **70 passed**. Local `.env.test`, `testdb`, QA rows (`leads=210`, `operators=35`), mocked integrations, and migration head **120** remained untouched.
- Focused Semgrep CLI (`p/owasp-top-ten`) on `leads/service.py`: **152 rules, 1 target, 0 findings**.

### CI evidence (transaction-integrity correction)

- Backend branch `feat/phase5f-organization-cleanup`, existing PR: https://github.com/korybecker/DBA-Systems-Backend/pull/120 (stacked; not merged).
- Implementation commit: `4d62b4d3a01e2e5ea5e3c0912de48301116b8bab`
- CI run: https://github.com/korybecker/DBA-Systems-Backend/actions/runs/53161848696
- Results: `unit-tests` **1218 passed / 277 skipped**; `test` **1493 passed / 2 skipped**; mandatory PostgreSQL integration gate `collected=266 executed_passed=266 executed_failed=0 skipped=0 forbidden_db_skips=0`; bootstrap and gate verified `migrations=120 head=120`.

## Phase 5F.1B.2 — Duplicate-Resolution Acquisition-Domain Authorization Correction

Status: implemented and pushed to backend PR #120 (`feat/phase5f-organization-cleanup`); migration head remains **120**; no frontend changes; CI evidence recorded below.

### Finding and disposition

**Confirmed: an agent-only credential could resolve a seller-track ingestion-key conflict, receive the seller lead id, and append supplementary evidence.**

- **Reproduction (pre-fix, real PostgreSQL/ASGI):** an agent-only operator (`agent_dialer_access = 1`, `prospect_dialer_access = 0`) posted an agent-track payload (`kanban_stage: Agent Listing`, `source: Zillow`) matching the existing seller-track lead's organization and ingestion key. The incoming-payload check authorized the agent track, then `create_lead()` resolved the conflict by organization + ingestion key without checking the existing record's acquisition domain. The pre-fix regression failed with `201 != 403` and returned the existing seller `lead_id`.
- **Correction:** `leads/service.py` now exposes the shared `ingest_track_authorized()` helper (live `has_agent_access` / `has_prospect_access`, admins bypass as before), classifies the existing conflict record with the canonical `classify_acquisition_track()`, and raises `IngestExistingDomainError` when the existing track is outside the caller's authorized domain. `ingest_webhook_lead()` computes the ingestion key before agent resolution and checks an existing same-organization row before any agent resolution or evidence mutation. `create_lead()`'s conflict path re-reads the committed row with `SELECT ... FOR UPDATE` inside the shared `transaction()` helper, re-authorizes it, and only then appends supplementary acquisition evidence or returns its id — covering concurrent conflict resolution and avoiding a check-then-mutate race. `leads/router.py` reuses the shared authorization helper and maps the conflict-domain rejection to the same canonical RFC 7807 403 `forbidden` problem with zero business-data mutations.
- **Preserved behavior:** legitimate same-track agent and seller retries remain idempotent; organization isolation remains `organization_id + ingest_key`; valid bookmarklet `Agent Listing` ingestion (including listings with no extracted agent contact details), explicit agent-reference validation, and the existing ingestion-key uniqueness model (migration 120) are unchanged. Denied cross-track requests are rejected before agent creation, seller ID disclosure, or supplementary acquisition/stage/notification mutations.

### Changed files

Production:
- `backend/leads/service.py`
- `backend/leads/router.py`

Tests:
- `backend/test_phase5f_ingest_corrections_db.py` (new section D regression `test_cross_track_ingest_conflict_authorization`)
- `backend/test_ingest_dedup.py` (mock conflict lookup now carries acquisition-track fields)
- `backend/test_apikeys.py` (mock conflict lookup now carries acquisition-track fields)

Docs:
- `backend/docs/PHASE5F_PROGRESS.md` (this section)

### Targeted verification

- New regression `test_phase5f_ingest_corrections_db.py::test_cross_track_ingest_conflict_authorization`: pre-fix failed with 201 returning the seller lead id; post-fix **1 passed** against real PostgreSQL `testdb`. Covers agent-track payload variants (bare `Agent Listing`, agent-associated payload, listing source) matching an existing seller ingestion key, all denied 403 with seller id absent and a content fingerprint (leads, agents, campaign lists, acquisition events, memberships, notifications, stage history) unchanged; legitimate same-track seller and agent retries remain idempotent; an identical key in another organization creates a separate listing lead; concurrent conflict resolution with an uncommitted seller transaction holding the ingestion key proves the request passes the initial lookup, blocks in `INSERT`, then is denied 403 after commit with the seller row unchanged and zero supplementary acquisition/stage/notification/agent rows.
- Combined directly affected local ingestion suites (`test_phase5f_ingest_corrections_db.py`, `test_phase5f_ingest_auth_db.py`, `test_phase5f_authorization_db.py`, `test_phase5f_authorization.py`, `test_ingest_dedup.py`, `test_apikeys.py`, `test_agent_email_states.py`): **67 passed** (mock suites run with CI-equivalent feature-flag defaults; local `.env.test` remains untouched with its QA flags).
- Focused Semgrep CLI (`p/owasp-top-ten`) on `leads/service.py` and `leads/router.py`: **152 rules, 2 targets, 0 findings**.
- Pending migration **120** applied to local `testdb` only; existing QA rows preserved (`leads=210`, `operators=35`), head remains **120**.

### CI evidence

- Backend branch `feat/phase5f-organization-cleanup`, existing PR: https://github.com/korybecker/DBA-Systems-Backend/pull/120 (stacked; not merged).
- Implementation commit: `909c61688abfc9db82bcafe34edcfb0d11e6bf53`
- CI run: https://github.com/korybecker/DBA-Systems-Backend/actions/runs/53158543687
- Results: `unit-tests` **1218 passed / 277 skipped**; `test` **1493 passed / 2 skipped**; mandatory PostgreSQL integration gate `collected=266 executed_passed=266 executed_failed=0 skipped=0 forbidden_db_skips=0`; bootstrap and gate verified `migrations=120 head=120`.

## Phase 5F.1B.2 — Final Ingestion-Domain Authorization Correction

Status: implemented and ready for independent review on backend PR #120 (`feat/phase5f-organization-cleanup`); migration head remains **120**; no frontend changes; CI evidence recorded below.

### Finding and disposition

**Confirmed: agent-only credentials could create seller-domain records through `POST /api/webhook/ingest`.**

- **Reproduction (pre-fix, real PostgreSQL/ASGI):** an agent-only employee (`agent_dialer_access = 1`, `prospect_dialer_access = 0`) with a canonical ingest API key posted a non-agent payload (`owner_name`/`owner_phone`, no `Agent Listing` stage, no agent association). The ingestion service defaulted `kanban_stage` to `Ingested` and returned **201 Created**. The resulting row classifies as `seller` under the canonical acquisition-track classifier (the same predicate as `analytics/service.py::get_sources`: not `Agent Listing`, not a `Zillow`/`Agent Listing` source, and `agent_id IS NULL`). The new regression failed pre-fix with `201 != 403`, confirming the finding.
- **Correction:** `leads/constants.py` now defines the canonical `ACQUISITION_TRACK_AGENT` / `ACQUISITION_TRACK_SELLER` tracks, `LISTING_ACQUISITION_SOURCES`, and `classify_acquisition_track()`, mirroring the analytics population classifier and the Phase 5E Direct-to-Agent / Direct-to-Seller workspace tracks. `leads/service.py::ingest_webhook_acquisition_track()` projects the fields the ingestion path will persist (stage, source/`lead_source`, explicit or resolvable agent association) and classifies the payload before any mutation. `leads/router.py::_require_ingest_domain()` enforces the payload's live departmental domain after identity resolution and before `LeadService` is invoked: agent-track payloads require live agent access (`has_agent_access`, admins bypass) and seller-track payloads require live prospect access (`has_prospect_access`), failing closed with the canonical RFC 7807 403 `forbidden` scope problem and zero business-data mutations.
- **Preserved behavior:** valid bookmarklet ingestion remains functional, including `Agent Listing` property listings where agent contact information could not be extracted (the lead is created with `agent_id = NULL` and canonically classifies as `listing`); listing-source scrapes and explicit/scraped agent associations remain agent-domain; explicit agent-reference validation, organization-scoped deduplication, API-key revocation, training/demo/approval gates, and organization isolation are unchanged. A legitimate non-agent ingestion path remains available only to identities with the corresponding live prospect-domain authorization (for example multi-responsibility or administrator identities), rather than being silently permitted through agent access.
- No migration was introduced; head remains **120**. No frontend changes, production access, merge, or deployment were performed.

### Changed files

Production:
- `backend/leads/constants.py`
- `backend/leads/service.py`
- `backend/leads/router.py`

Tests:
- `backend/test_phase5f_ingest_corrections_db.py` (new section D regression)
- `backend/test_ingest_dedup.py` (direct-handler fixture now includes the authenticated agent-domain scope flags)

Docs:
- `backend/docs/PHASE5F_PROGRESS.md` (this section)

### Targeted verification

- New regression `test_phase5f_ingest_corrections_db.py::test_ingestion_domain_authorization_blocks_seller_domain_payloads`: pre-fix failed with 201; post-fix **1 passed** against real PostgreSQL `testdb`. Covers three agent-only seller payload variants (bare owner name/phone, explicit `Ingested`/`Referral` with owner data, and non-resolvable agent-name-only) all denied 403 with unchanged content fingerprint and zero leads; valid agent-only `Agent Listing` ingestion with no extracted agent contact details accepted 201 and canonically `listing`; multi-responsibility seller ingestion accepted 201 with canonical `seller` classification and operator/org attribution; live prospect-access revocation blocks seller ingestion (including re-delivery against the existing seller row) with fingerprint unchanged; restoring access re-enables it.
- Directly affected local suites (`test_phase5f_ingest_corrections_db.py`, `test_phase5f_ingest_auth_db.py`, `test_phase5f_authorization_db.py`, `test_phase5f_authorization.py`, `test_apikeys.py`, `test_ingest_dedup.py`, `test_agent_email_states.py`): **66 passed**.
- Focused Semgrep CLI (`p/owasp-top-ten`) on the three modified production files: **152 rules, 3 targets, 0 findings**.
- Local `testdb`, QA data, `.env.test`, mocked integrations, and running services were left untouched.

### CI evidence

- Backend branch `feat/phase5f-organization-cleanup`, existing draft PR: https://github.com/korybecker/DBA-Systems-Backend/pull/120 (stacked; not merged).
- Implementation commit: `51a15b7869281e4580308c7e4738dedb292b5706`
- CI run: https://github.com/korybecker/DBA-Systems-Backend/actions/runs/53098841168
- Results: `unit-tests` **1218 passed / 276 skipped**; `test` **1492 passed / 2 skipped**; mandatory PostgreSQL integration gate `collected=265 executed_passed=265 executed_failed=0 skipped=0 forbidden_db_skips=0`; bootstrap and gate verified `migrations=120 head=120`.

## Phase 5F.1B.2 — Independent-Review Correction Pass

Status: implemented and ready for independent review on backend PR #120 (`feat/phase5f-organization-cleanup`); CI green at correction commit `193966e8e875f6cbd9b3e5c08e29687596150aa8`; migration head is now **120**; frontend PR #121 unchanged (bookmarklet already sends canonical Bearer auth for both routes).

### Findings and dispositions

**A. Live departmental authorization — corrected.**
- Both bookmarklet routes (`POST /api/webhook/ingest` and `POST /api/webhook/ingest/directory-agents`) are agent-acquisition-domain ingestion: the single-listing route creates/links scraped agent-listings (`kanban_stage = Agent Listing`), and the directory route creates agents and directory lists. The canonical requirement for both is live agent-domain access via the existing `has_agent_access` helper (admins bypass; non-admins need `agent_dialer_access`). Prospect-only operators are intentionally not ingestion-authorized; multi-responsibility operators, agent-only operators, managers with agent access, and administrators remain supported. Both routes are gated at the credential layer regardless of payload fields, so `kanban_stage: Agent Listing` or embedded agent details cannot bypass the boundary.
- `apikeys/service.py`: `authenticate_ingest_key` now selects live `prospect_dialer_access` / `agent_dialer_access`, builds the full identity dict, and enforces `has_agent_access(identity)` on every request before returning. Existing keys minted before a permission change or revocation fail closed with the same generic `None` → 401 `auth-failed` (no enumeration oracle). Training, demo, organization-approval, operator-active, revocation, and ingest-scope checks are unchanged.
- `apikeys/router.py`: `POST /api/api-keys` now requires live agent acquisition access (`has_agent_access(current_user)`) after the existing `require_not_demo` organization/demo/training gate, returning the canonical RFC 7807 403 `forbidden` problem with the standard agent-access message. Operators without agent access can still list (`GET`) and revoke (`DELETE`) their existing keys.
- Removed the now-unnecessary record id argument from the best-effort `last_used_at` failure log line after Semgrep flagged the log statement as a potential credential leak; no secrets/key ids are logged.

**B. Organization-scoped ingestion deduplication — corrected.**
- Reproduced the defect: migration 056 created a global unique partial index on `leads(ingest_key)`, and `create_lead` used `ON CONFLICT (ingest_key)` plus an unscoped `SELECT id FROM leads WHERE ingest_key = $1`. Two approved organizations ingesting the same normalized address + source URL resolved the first organization's lead id.
- Added additive migration `120_ingest_key_org_scope.py`: drops the global `idx_leads_ingest_key` and creates unique partial index `idx_leads_ingest_key_org ON leads(organization_id, ingest_key) WHERE ingest_key IS NOT NULL`. No previous migration edited, no rows deleted, no organization backfill performed. Because the prior global unique index already prevented duplicates, no inconsistent pre-existing `(organization_id, ingest_key)` pairs can exist; local check confirmed 0 duplicate pairs and 0 `ingest_key` rows with null/empty organization.
- `leads/service.py`: `create_lead` now uses `ON CONFLICT (organization_id, ingest_key) WHERE ingest_key IS NOT NULL DO NOTHING`, resolves conflicts only with `WHERE organization_id = $1 AND ingest_key = $2`, and raises instead of returning anything if a same-organization conflict cannot be resolved. Same-organization idempotency, acquisition evidence preservation, and concurrent deduplication are preserved.
- Directory-agent deduplication was inspected: all lookups (`get_agent_by_email`, `get_agent_by_license`, `get_agent_by_phone`, `get_scraped_agent_by_name_and_brokerage`, directory-list advisory lock/lookup) are organization-scoped with the validated organization id; added two-organization regression coverage confirming identical directory pages create independent agents, lists, memberships, and acquisition events. Pre-existing global `agents.email` uniqueness remains unchanged (out of scope); duplicate cross-org emails are skipped without revealing the other organization's record.
- Also removed remaining ingest-path `DEFAULT_ORG_ID` fallbacks in `resolve_scraped_agent` and `get_or_create_agent_campaign_list` so both now require a non-empty server-side organization.

**C. Explicit agent reference authorization — corrected.**
- `leads/service.py`: when `agent_id` is supplied to `ingest_webhook_lead`, it is validated through canonical `AgentService.get_agent_by_id(agent_id, organization_id=org_id)` before any lead/agent/acquisition/membership/notification mutation. Missing, empty, soft-deleted, and cross-organization ids all raise the same `IngestAgentReferenceError`; the handler maps it to one opaque RFC 7807 400 `https://dba-system.example.com/errors/invalid-agent-reference` problem whose body never includes the supplied id or another organization's data. Validation occurs before scraped-agent resolution, so a payload cannot pair an invalid explicit id with agent details to create records instead.
- Valid same-organization explicit agent references still associate the lead without creating or mutating an agent and keep normal scraped-agent resolution intact when no explicit id is supplied.

### Changed files

Production:
- `backend/apikeys/service.py`
- `backend/apikeys/router.py`
- `backend/leads/service.py`
- `backend/leads/router.py`
- `backend/db/migrations/120_ingest_key_org_scope.py` (new, additive)
- `backend/scripts/ci_prepare_test_database.py` (migration 120 head guard/assertions and upgrade delta 111–120)

Tests:
- `backend/test_phase5f_ingest_corrections_db.py` (new real PostgreSQL + ASGI suite for A/B/C)
- `backend/test_apikeys.py`, `backend/test_ingest_dedup.py`, `backend/test_phase5f_authorization.py` (mock/unit fixtures updated for organization-scoped SQL and live permission fields)

Docs:
- `backend/docs/PHASE5F_PROGRESS.md` (this file)

### Targeted verification

- New `test_phase5f_ingest_corrections_db.py`: **3 passed** against real PostgreSQL `testdb`.
  - Departmental permissions: agent-only/multi/manager-with-agent/admin workflows accepted on both routes with correct lead/agent/list/membership/acquisition ownership; prospect-only key creation denied 403; prospect-only existing key listed and revoked; stale prospect-only key rejected 401 on both routes even with Agent Listing/agent payload fields; live `agent_dialer_access` revocation invalidated an already-minted key on both routes and restoration re-enabled it; every denied path asserted a content fingerprint (digests across leads, agents, lists, events, memberships, notifications, stage history) unchanged, not just row counts.
  - Organization-scoped dedup: identical listing by two organizations produced two distinct leads/agents/evidence/notifications with relationship ownership verified by content; same-organization retry returned the same lead id/agent and no new evidence/notification; concurrent ASGI requests over a real multi-connection pool produced one lead, one acquisition event, one notification per recipient, and `lead_created` flags `[True, False]`; identical directory pages produced separate org-owned lists/agents/memberships; database uniqueness verified per organization (same-org duplicate insert raises `UniqueViolationError`).
  - Explicit agent references: valid same-org association verified; cross-org, missing, empty, and soft-deleted references returned identical opaque 400 bodies with unchanged fingerprints and no lead/agent/evidence/membership/notification creation even with scraped-agent payload fields present.
- Combined directly affected local suites (`test_phase5f_ingest_corrections_db.py`, `test_phase5f_ingest_auth_db.py`, `test_phase5f_authorization_db.py`, `test_phase5f_authorization.py`, `test_apikeys.py`, `test_ingest_dedup.py`, `test_agent_email_states.py`, `test_directory_agents.py`, `test_demo_account.py`, `test_phase3a_db.py::test_campaign_list_lookup_is_organization_scoped`): **85 passed**.
- Migration 120 local disposable-database verification: fresh `init_database()` (and idempotent rerun) → head 120 with `idx_leads_ingest_key_org`; 110 → head upgrade → old `idx_leads_ingest_key` at 110 replaced by `idx_leads_ingest_key_org` at 120; disposable databases dropped afterward. Main local `testdb` upgraded to head 120 with existing QA data preserved.
- Focused Semgrep local CLI (`p/owasp-top-ten`) on six modified production files: **152 rules, 0 findings** after the log-message fix.
- Local backend restarted (background process `bgp_2cfb0c9f5001M0N5D1HTwVSIA0`, PID 31080) with preserved `APP_ENV=test`, `DOTENV_FILE=.env.test`, Phase 3/4/5 flags; startup complete and frontend left running on 5173.

### CI evidence (correction implementation commit)

- Branch `feat/phase5f-organization-cleanup`, PR https://github.com/korybecker/DBA-Systems-Backend/pull/120 (draft, stacked; not merged).
- Correction implementation commit: `9421549d63d1772856637e5c5410cf65e5bb5caa`
- CI fix commit: `193966e8e875f6cbd9b3e5c08e29687596150aa8` (updated `scripts/ci_prepare_test_database.py` expected migration head guard to 120; prior run 53096540151 failed only on the hardcoded expected head 119)
- Passing CI run: https://github.com/korybecker/DBA-Systems-Backend/actions/runs/53096847039
- Results: `unit-tests` **1218 passed / 275 skipped**; `test` **1491 passed / 2 skipped**; mandatory PostgreSQL gate `collected=264 executed_passed=264 executed_failed=0 skipped=0 forbidden_db_skips=0`; bootstrap `migrations=120 head=120`; gate environment `migrations=120 head=120`.

### Remaining limitations

- Migration 120 is additive and requires the prior global unique index (or none) on `leads.ingest_key`; fresh bootstrap and 110→head upgrade are verified locally and in CI. No historical data rewrite was needed or performed.
- `agents.email` retains its pre-existing global unique constraint; directory ingestion of an email already held by another organization is skipped with a generic reason and does not leak the other organization's record. Changing that cross-domain schema was outside this correction pass.
- No frontend changes were required; the existing bookmarklet/API-key UI remains compatible. Phase 5F.1B.3+ work (global suppression authorization, scheduled report isolation, organization schema hardening) remains untouched.

### Approximate elapsed time

Approximately 15 minutes of implementation, local regression/migration verification, Semgrep, CI monitoring, and documentation.

## Phase 5F.1B.2 — Retirement of Legacy Unauthenticated and Shared-Secret Ingestion

Status: implemented and ready for independent review; pushed to the existing backend draft PR #120 on `feat/phase5f-organization-cleanup`; CI green at implementation commit `d04aeaa19afbff6b9daf6ccd52f473b17379cf49`; no migrations (head remains 119); no frontend changes required.

### Findings

- Both bookmarklet ingestion routes (`POST /api/webhook/ingest` and `POST /api/webhook/ingest/directory-agents` in `leads/router.py`) shared the `ingest_identity` dependency. It accepted a per-operator `Authorization: Bearer dba_...` key, but otherwise fell back to `verify_ingest_secret` (`X-Ingest-Secret` / `INGEST_WEBHOOK_SECRET`, skipped entirely when the env var was unset) and returned `None`.
- A `None` identity caused both `LeadService.ingest_webhook_lead` and `LeadService.ingest_directory_agents` (plus `get_or_create_agent_directory_list`) to fall back to `DEFAULT_ORG_ID`, creating forged/legacy rows with no operator attribution.
- The shipped bookmarklet (`frontend/src/bookmarklet/scraper.mjs` and built `INSTALL.md`) already authenticates exclusively with `Authorization: Bearer dba_...` from Settings → API Keys; no frontend code referenced the shared secret.
- `main.py` CORS allowed the obsolete `X-Ingest-Secret` header and `.env.test.example` still documented `INGEST_WEBHOOK_SECRET`.
- Existing `ApiKeysService.authenticate_ingest_key` already enforced live active operator, approved organization, ingest scope, demo exclusion (`is_demo` + canonical demo id), and DBA Academy training/requalification/sandbox restrictions with a generic fail-closed result.

### Implementation

- `leads/router.py`: removed `verify_ingest_secret` and the legacy password/header/no-credential path. `ingest_identity` now requires `Authorization: Bearer dba_...` and delegates only to the existing `ApiKeysService.authenticate_ingest_key`; missing, malformed, non-`dba_`, invalid, revoked, deactivated, wrong-scope, demo, training-restricted, unapproved-org, and sandbox credentials all fail closed with one generic RFC 7807 401 (`auth-failed`, no enumeration oracle) before the handler runs. Both handlers now require the resolved identity dict (rejecting direct-call sentinels) and take organization/operator attribution solely from the authenticated server-side identity. Removed now-unused imports.
- `leads/service.py`: `ingest_webhook_lead`, `ingest_directory_agents`, and `get_or_create_agent_directory_list` now require a non-empty `organization_id` (raise `ValueError` otherwise) instead of falling back to `DEFAULT_ORG_ID`; lead, notification, agent, list, membership, and acquisition-event attribution use that validated server-side organization and operator id.
- `main.py`: removed `X-Ingest-Secret` from the CORS allowlist.
- `.env.test.example`: removed `INGEST_WEBHOOK_SECRET`.
- No competing API-key implementation was added; existing keys and bookmarklet workflows are unchanged. Historical migration 012 comment was left untouched (applied migrations are never edited).

### Changed files

Production:
- `backend/leads/router.py`
- `backend/leads/service.py`
- `backend/main.py`
- `backend/.env.test.example`

Tests:
- `backend/test_phase5f_ingest_auth_db.py` (new real PostgreSQL + ASGI regressions for both ingestion endpoints)
- `backend/test_apikeys.py`
- `backend/test_ingest_dedup.py`
- `backend/test_directory_agents.py`
- `backend/test_agent_email_states.py` (CI-only direct handler calls updated to pass the resolved identity)

Docs:
- `backend/docs/PHASE5F_PROGRESS.md` (this file)

### Targeted verification

- New real PostgreSQL/ASGI suite `test_phase5f_ingest_auth_db.py`: **2 passed** against isolated local `testdb` (`127.0.0.1:5432/testdb`). Both endpoints are covered for: valid keys with lead/agent/list/membership/acquisition attribution; missing, malformed, non-`dba_`, forged, revoked, and wrong-scope keys; legacy `X-Ingest-Secret` even when `INGEST_WEBHOOK_SECRET` is set; cross-organization payload manipulation ignored in favour of key identity; inactive operator, live organization approval revocation, demo flag, training restriction/requalification (with qualification restoring access), and training-sandbox organizations; row-count snapshots proving zero mutations on every rejected request; duplicate-ingestion idempotency; and directory-list/membership inventory consistency with isolated second-organization attribution.
- Directly affected suites: `test_phase5f_ingest_auth_db.py`, `test_phase5f_authorization_db.py::test_ingest_api_key_enforces_training_demo_scopes_and_attribution`, `test_apikeys.py`, `test_ingest_dedup.py`, `test_directory_agents.py`, `test_phase5f_authorization.py` — **40 passed**.
- `test_agent_email_states.py`: **18 passed** locally with local env `MARKETING_TEST_MODE=false` (the pre-existing marketing test-mode check is environment-dependent; the 4 ingest tests updated for canonical identity pass).
- Focused Semgrep local CLI (`p/owasp-top-ten`) on the modified production files `leads/router.py`, `leads/service.py`, `main.py`: **152 rules, 3 targets, 0 findings**.
- Live backend verification: restarted only the backend process with preserved `APP_ENV=test`, `DOTENV_FILE=.env.test`, and existing Phase 3/4/5 feature flags; unauthenticated, legacy `X-Ingest-Secret`, and unauthenticated directory requests now return generic 401 `auth-failed` with zero rows created.
- Headed Playwright against the running local stack: admin login reached `/dashboard`; `/settings?tab=api-keys` listed existing keys; created a temporary synthetic key (`phase5f-temp-browser-key`) and confirmed the one-time save modal and Active list row; revoked it through the UI and confirmed the `Revoked` row; **0 application console errors** (only pre-existing favicon 404). The temporary key row was removed from local `testdb` afterward; existing QA data was preserved.
- Local dev services left running: backend `http://127.0.0.1:8000` (background process `bgp_2cfb0c9f5001M0N5D1HTwVSIA0`, PID 31608) and existing Vite frontend `http://127.0.0.1:5173`.

### CI evidence (implementation commit)

- Backend branch: `feat/phase5f-organization-cleanup`, PR: https://github.com/korybecker/DBA-Systems-Backend/pull/120 (draft, stacked; not merged)
- Implementation commit: `d04aeaa19afbff6b9daf6ccd52f473b17379cf49`
- CI run: https://github.com/korybecker/DBA-Systems-Backend/actions/runs/53094256940
- Results: `unit-tests` **1218 passed / 272 skipped**; `test` **1488 passed / 2 skipped** (missing sibling frontend clone only); mandatory PostgreSQL integration gate `collected=261 executed_passed=261 executed_failed=0 skipped=0 forbidden_db_skips=0`; bootstrap and gate verified `migrations=119 head=119`.
- Initial CI run 53093861355 failed only in `test_agent_email_states.py` (4 direct `ingest_lead` handler calls without the now-required identity); fixed in `d04aeaa` by passing the resolved identity, with no assertions weakened, and the rerun passed.

### Decisions and remaining limitations

- Legacy unauthenticated and shared-secret ingestion is fully retired; both bookmarklet ingestion endpoints now accept only canonical operator-scoped API keys. The existing `ApiKeysService` remains the single key implementation.
- Per approved decisions, organization isolation, operator attribution, public buyer registration, and unrelated public website integrations were intentionally preserved untouched.
- No migrations, schema changes, frontend changes, production access, external communications, PR merges, or deployments were performed.
- Remaining Phase 5F checkpoints are untouched: 5F.1B.3 global suppression revocation authority, 5F.1B.4 scheduled report isolation, and audit-gated organization schema hardening.

### Approximate elapsed time

Approximately 15 minutes of implementation, targeted verification, browser QA, CI monitoring, and documentation.

## Phase 5F.1B.1 — Removal of Public Organization Signup

Status: implemented and ready for independent review; draft PRs open on stacked branches; CI green at the implementation commits; no migrations.

### Approved Phase 5F.1B decisions

1. DBA Systems is exclusively an internal application for Driven By Assets LLC. Public organization registration is removed entirely.
2. Legacy unauthenticated/shared-secret ingestion will be retired in 5F.1B.2; the owner knows of no dependent legacy integrations outside the bookmarklet.
3. Explicit global suppression revocation authority will be introduced in 5F.1B.3, default disabled, with owner-authorized grant/revoke and audited reasons. No ordinary administrator self-grant, platform-wide bypass, or demo/training access.
4. Existing organization and operator records are preserved pending a read-only data audit.
5. The existing organization model, demo and training isolation, and organization-level authorization are retained. Broader schema hardening is deferred until audit approval.
6. Scheduled report isolation correction is deferred to 5F.1B.4.
Only 5F.1B.1 was authorized and implemented in this checkpoint.

### Implementation

Backend:
- Removed `POST /api/organizations/signup` and the exclusively signup-specific `organizations` package (`router.py`, `service.py`, `schemas.py`, `__init__.py`).
- Removed the router import/registration from `main.py`; no replacement public organization-creation path exists.
- Preserved existing authentication, approved/pending organization eligibility, bootstrap seeding, internal Admin Team employee creation, demo tenant provisioning/login, and DBA Academy per-employee training sandbox provisioning.
- No existing organization or operator records were modified, deactivated, deleted, or reassigned; no migrations were added (head remains 119).
- Updated the Phase 5A API scenario to seed its pending organization directly and assert the signup route returns 404 with zero records created.
- Added `test_phase5f_org_cleanup.py` (route/OpenAPI absence + 404) and `test_phase5f_org_cleanup_db.py` (real PostgreSQL: 404 with unchanged organization/operator counts; approved/pending organization eligibility; bootstrap seeding to default org; internal employee creation; demo provisioning/login; Academy sandbox provisioning).
- Updated `backend/AGENTS.md` local guidance to remove obsolete public signup/rate-limit references (`AGENTS.md` is gitignored and not part of the commit).

Frontend:
- Removed `src/components/OrgSignupModal.tsx`, the landing-page `Create Organization` action/modal path, and `OrgSignupRequest`/`OrgSignupResponse`/`apiSignupOrganization` from `src/api/client.ts`.
- Updated the `PendingApproval` copy used by the login ORG_PENDING branch so it no longer implies public registration.
- Preserved the landing page, login experience, demo access, and Admin Team employee-creation workflow.
- Added `src/pages/OrgSignupRemoval.test.tsx` covering absence of registration controls/modal/signup requests, absence of the obsolete client export, available login form, and functional demo login/read-only demo state.

### Targeted verification

- Backend selection (`test_phase5f_org_cleanup.py`, `test_phase5f_org_cleanup_db.py`, `test_phase5a_api.py`, `test_bootstrap_org_db.py`, `test_openapi_schema.py`): **10 passed** against local isolated `testdb`.
- Focused demo/academy selection (`test_demo_account.py`, `test_academy.py` with demo/seed/sandbox/training filter): **24 passed**.
- Frontend typecheck: `npx tsc --noEmit --pretty false` passed.
- Frontend focused tests: `npx vitest run src/pages/OrgSignupRemoval.test.tsx` — **4 passed**.
- Focused Semgrep: `main.py` and `Landing.tsx` — no findings. `client.ts` and `PendingApproval.tsx` were scanned via ASCII-sanitized temp copies because the Semgrep MCP runner hits the Windows `charmap` decode failure on pre-existing non-ASCII bytes — no findings on the sanitized copies.
- Headed Playwright against the local mocked stack: landing page shows only `Sign In` with no `Create Organization` control or signup modal; admin login reaches `/dashboard`; `/admin/team` loads and `+ Create Employee` opens the employee-creation modal with First Name/Email/Password fields; **0 console errors**.
- Local dev stack: restarted only the affected backend with preserved `APP_ENV=test`, `DOTENV_FILE=.env.test`, and existing feature flags; `/` returns 200, admin login returns 200, `POST /api/organizations/signup` returns 404. An accidental probe signup accepted by the stale pre-restart backend was inspected and removed from local `testdb`; no QA dataset was modified.

### CI evidence (implementation commits)

- Backend commit: `68119d70f4a2f0b46784a9e2912242baa93b0c13`
  - PR: https://github.com/korybecker/DBA-Systems-Backend/pull/120 (draft, stacked on `feat/phase5f-authorization-foundation`)
  - CI run: https://github.com/korybecker/DBA-Systems-Backend/actions/runs/53091487573
  - Results: `unit-tests` **1217 passed / 270 skipped** (including the 2 new cleanup DB tests skipped by design in unit-only mode); `test` **1485 passed / 2 skipped** (missing sibling frontend clone only); mandatory PostgreSQL integration gate `collected=259 executed_passed=259 executed_failed=0 skipped=0 forbidden_db_skips=0`; bootstrap and gate verified `migrations=119 head=119`.
- Frontend commit: `4206646cafd43e5b1b7cf606daa19e7f7d7ea6ad`
  - PR: https://github.com/korybecker/DBA-Systems-Frontend/pull/121 (draft, stacked on `feat/phase5f-deal-calendar-integrity`)
  - CI run: https://github.com/korybecker/DBA-Systems-Frontend/actions/runs/53091488968
  - Results: `ci` passed in 1m35s; TypeScript check passed; **132 test files / 836 tests passed, 1 skipped**; production build succeeded.

### Delivery and remaining checkpoints

- Branches: `feat/phase5f-organization-cleanup` in both repositories.
- Only 5F.1B.1 is implemented; subsequent work remains untouched and unauthorized until review.
- Remaining checkpoints: 5F.1B.2 legacy unauthenticated/shared-secret ingestion retirement; 5F.1B.3 explicit global suppression revocation authority (default disabled, owner-authorized grant/revoke with audited reasons); 5F.1B.4 scheduled report isolation correction; read-only organization/operator ownership data audit before any backfill/schema hardening; preserved legacy compatibility items noted under 5F.1A below.
- Limitations: full suites were left to CI by instruction; the docs-only follow-up commit records this evidence and its own CI is verified separately at the final pushed documentation HEAD; no migrations, production access, external communications, merges, deployments, ingestion changes, suppression changes, or report-filtering changes were performed.

### Approximate elapsed time

Approximately 20 minutes of implementation, targeted verification, Playwright QA, CI monitoring, and documentation.

---

## Phase 5F.1A — Authorization Foundation Progress

Status: independent review correction pass complete; draft PR open; CI green at the verification commit shown below.

## Independent review correction pass (approved baseline `7c18498`)

Three findings were reproduced independently and corrected without migrations (migration head remains 119), frontend changes, or Phase 5F.1B/5F.2 work:

1. **Twilio recording authorization (`twilio_integration/router.py::get_recording_audio`).**
   - Confirmed: the alternate JWT path validated the live organization but skipped the live DBA Academy training restriction and checked only the fixed `DEMO_ORG_ID` value, not the live organization `is_demo` flag.
   - Disposition: the live operator reload now selects `training_required`, `training_qualified_at`, and `training_requalification_required` and applies `is_training_restricted` (403 `training-required`) before any Twilio provider call; training-sandbox organizations are denied (403 `training-restricted`); demo eligibility uses the live `organizations.is_demo` row plus the canonical demo id (403 `demo-restricted`). Existing recording ownership, domain, organization, manager scope, query-token/header-token compatibility, and Range forwarding are unchanged.

2. **Ingestion API-key eligibility (`apikeys/service.py::authenticate_ingest_key`).**
   - Confirmed: key authentication validated organization existence/approval but ignored live training/requalification state and demo isolation, so an existing key could keep ingesting after the operator became training-restricted or the organization became demo.
   - Disposition: the key lookup now reads live training fields and `organizations.is_demo`. Training-restricted/requalification-required operators and training-sandbox organizations fail closed with the same generic `None`/401 authentication failure; demo-flagged and canonical demo organizations also fail closed. Valid bookmarklet ingestion, key scopes, revocation, attribution (`acquired_by_operator_id`), and generic authentication failure behavior are preserved. Regression coverage exercises `POST /api/webhook/ingest` against real PostgreSQL, including zero lead/acquisition side effects on every denial and valid lead org/operator attribution.

3. **Immutable JWT identity binding (`core/deps.py`, `/api/auth/me`, Twilio recording auth).**
   - Investigation: `operators.username` is `UNIQUE NOT NULL` in the baseline schema with no migration dropping it; no supported account lifecycle operation updates `username` or hard-deletes operators (admin update only changes activation/role/scopes/manager/department fields; signup/create duplicate checks plus the DB unique constraint reject reuse). Username reuse/reassignment is therefore not reachable through supported API lifecycle operations, but username-based token resolution would inherit a different account if a username were ever reassigned by an unsupported/manual data operation.
   - Disposition: login tokens already carry the immutable `oid` operator UUID claim. `AuthService.token_operator_id_matches` now rejects (401 `auth-failed`) any token whose `oid` claim does not match the live username-resolved operator in `get_current_user`, `/api/auth/me`, and recording audio authentication. Tokens without an `oid` claim remain compatible through the legacy username path (documented compatibility limitation below); live role/organization authorization still comes from live DB rows, not token claims. No session redesign or schema change was introduced.

Boundary preserved: the deprecated unauthenticated/no-credential legacy ingest path was not changed and is recorded as a Phase 5F.1B prerequisite (see remaining prerequisites below).

### Correction test evidence

- Unit regressions: `test_phase5f_authorization.py` — 12 passed (added API-key training/qualification/requalification/demo cases and matching/mismatched/legacy `oid` token cases).
- Real PostgreSQL/API regressions: `test_phase5f_authorization_db.py` — 8 passed against local isolated `testdb` via ASGI HTTP + database effects: valid ingestion attribution, training/requalification/demo/revoked/wrong-scope/forged-key ingestion denials with no lead rows, immutable `oid` binding across `/auth/me` + `/leads` + recording audio, username reassignment simulated via direct SQL, live training/qualification/requalification and demo-flag recording authorization with provider-not-called assertions for denials, and query-token/header-token/Range preservation.
- Directly affected suites: `test_phase5f_authorization.py`, `test_apikeys.py`, `test_demo_account.py`, `test_access_scopes.py`, `test_academy.py`, `test_twilio_mock.py` — 91 passed; `test_call_recordings.py` — 9 passed with CI-like `CALLBACK_WORKFLOW_ENABLED=false` (local `.env.test` enables Phase 2C workflow against pre-existing mock gaps unrelated to this correction); real PostgreSQL recording auth test `test_phase2_communication_db.py::test_call_filters_details_contact_candidates_notes_messages_and_recording_auth` — 1 passed.
- Focused Semgrep on all five modified production files (`auth/service.py`, `auth/router.py`, `core/deps.py`, `apikeys/service.py`, `twilio_integration/router.py`): no findings introduced; only the pre-existing heuristic credential-log warning remains (logs `key_id` only).
- Correction implementation/test commit: `937a0839cd8eef83250da22d34d1f1fb5b9c512e`.
- CI at that commit: run https://github.com/korybecker/DBA-Systems-Backend/actions/runs/53071312056 — `unit-tests` 1215 passed / 268 skipped; `test` 1481 passed / 2 skipped (missing sibling frontend clone only); PostgreSQL integration gate `collected=257 executed_passed=257 executed_failed=0 skipped=0 forbidden_db_skips=0`, migrations=119 head=119.
- Remaining correction limitations: legacy tokens minted without the `oid` claim continue username-only resolution until natural expiry (no forced session invalidation in this pass); the deprecated unauthenticated/no-credential legacy ingest path remains accepted when `INGEST_WEBHOOK_SECRET` is unset/valid and is a Phase 5F.1B prerequisite; correction is docs-complete and ready for independent review.

## Approved Phase 5F decisions (baseline for 5F.1A)

- DBA Systems is an internal application for Driven By Assets LLC, not a multi-tenant SaaS product.
- Driven By Assets is the intended single active business organization, with isolated demo and training environments.
- Preserve existing organization records, shared data, historical records, and communication suppression history.
- Replace implicit NULL-organization unrestricted authority with explicit, narrowly scoped authorization.
- Do not introduce a blanket platform administrator bypass.
- Public organization self-registration will be closed in 5F.1B.
- Database backfills and schema hardening require an audit first. Ambiguous account ownership requires separate approval.
- Preserve global/shared suppression enforcement and audited revocation.
- Agent-only representatives must eventually have canonical acquisition handoff access without unrelated prospect-directory permissions.
- Preserve necessary legacy compatibility and rollback behavior until production stabilization.

## Confirmed findings and 5F.1A dispositions

| Confirmed finding | Disposition in 5F.1A |
| --- | --- |
| NULL-org admin/manager/employee authenticated as unscoped operators (login skipped approval check when org id was falsy; `get_current_user` did not validate organization ownership; `/auth/me` returned organization: null). | Corrected centrally: login, live session dependency, `/auth/me`, and `/api/auth/operators` all fail closed with RFC 7807 `org-required` (missing/blank/dangling org) or `org-pending` (unapproved org). Live operator + live organization rows are authoritative. |
| `/auth/me`, Twilio recording proxy token auth, and ingest API-key identity were alternate authenticated entry points bypassing the session boundary. | All three now apply the same live organization eligibility check. Legacy no-credential ingest remains an explicit trusted legacy path only. |
| `get_scoped_operator_ids` returned unrestricted `None` for admin identities with no organization. | Admin no longer returns unrestricted scope without a non-empty organization; invalid/missing org returns `[]` (fail closed). Manager query is also equality-scoped to the caller org. |
| `list_org_operators(None)` returned active operators from every organization. | Service requires a non-empty org (`OrganizationScopeError`); SQL is equality-only. |
| Admin service NULL-org/optional predicates widened employee listing, deactivation impact, employee updates, and audit log to all organizations. | Directly affected methods require organization scope (`require_organization_id`) and use equality predicates. `require_admin`/`require_manager_or_admin`/domain gates also reject missing org identities defense-in-depth. |
| Global suppression revocation relied on a NULL-organization "platform" actor; a NULL actor also bypassed the cross-org guard. | `revoke_suppression` and suppression/consent actor resolution require a non-empty org actor; cross-org revocation returns 404; global (`organization_id IS NULL`) revocation fails closed 403 `forbidden` until explicit global authority exists. Global/shared enforcement and org-scoped audited revocation remain intact. |
| Admin settings/platform fallback and default-org service fallbacks could be reached via NULL-org admins. | NULL-org admin identities are blocked at the boundary; `_settings_org` `DEFAULT_ORG_ID` fallback is retained only for legacy internal compatibility and is documented as non-authoritative for user access. |
| No explicit global-authority capability exists without a migration. | Deferred schema representation documented below; global suppression revocation fails closed instead of retaining the accidental NULL-org bypass. |

## Authorization contract

1. **Authenticated organization-scoped operators.** A protected HTTP identity must resolve to a live, active, non-deleted operator with a non-empty `organization_id` that resolves to an existing, approved `organizations` row. Role, organization, demo, and training flags come from live rows, not token claims.
   - Missing/blank/dangling organization: HTTP 403 `https://dba-system.example.com/errors/org-required`.
   - Existing but unapproved organization: HTTP 403 `https://dba-system.example.com/errors/org-pending` (login retains `code: ORG_PENDING` and `organization_name`).
   - Applies to `/api/auth/login`, `/api/auth/me`, all `get_current_user` protected routes, role/domain dependencies, `/api/twilio/recordings/{sid}/audio` token auth, and API-key ingest identity.
2. **Trusted internal jobs and system processes.** Background workers, scheduled reports, webhooks, bootstrap seeds, and scripts call services directly without an HTTP identity and may explicitly pass `organization_id=None` for system-wide work. That value must never be populated from an authenticated request identity. Services that are both user-facing and background-facing must validate authenticated callers at their boundary; remaining optional-org service signatures are documented as deferred below.
3. **Intentionally shared/global and historical records.** Rows with `organization_id IS NULL` remain visible/enforced only through explicit shared-record SQL predicates (e.g., global suppressions, shared buyer pool, system lists, global templates, global report defaults), with demo exclusion preserved (`DEMO_ORG_ID`). Shared visibility is not proof of caller authority.
4. **Exceptional administrative operations requiring system-wide/shared authority.** No blanket `platform_admin` bypass exists. Operations without explicit capability storage fail closed. Proposed 5F.1B representation: an explicit operator capability, e.g. `operators.can_manage_global_suppressions` (boolean, default 0) or a dedicated capability-grant table with grantor/timestamp/revocation audit, exposed in `get_current_user`. Until then global suppression revocation fails closed while global suppression enforcement and org-scoped revocation audit remain active.

Tooling: `backend/core/authorization.py` defines the scope contract, `OrganizationScopeError`, and `require_organization_id`; auth-service domain exceptions map to RFC 7807 in routers/deps.

## Authorization inventory (remaining NULL-organization dependencies)

### 1. Corrected authenticated caller authorization (this checkpoint)

- `core/deps.py`: live organization eligibility in `get_current_user`; org gate in `require_admin`, `require_manager_or_admin`, `require_not_demo`, `_require_scope`; fail-closed `get_scoped_operator_ids`; live `is_demo` from org row.
- `auth/service.py`: `load_eligible_operator_organization`; login reject missing/dangling/unapproved org; `require_profile_organization`; `list_org_operators` requires org and equality predicate.
- `auth/router.py`: controlled RFC 7807 `org-required` / `org-pending` for login, `/me`, `/operators`.
- `apikeys/service.py`: `authenticate_ingest_key` join/check existing approved organization; machine identity fails closed.
- `twilio_integration/router.py`: recording audio alternate token path applies live organization boundary.
- `admin/service.py`: `list_employees`, `create_employee`, `get_deactivation_impact`, `update_employee`, `list_audit_log` require org and use equality predicates.
- `communications/service.py`: suppression/consent actor must carry org; global revocation fails closed; cross-org revocation 404; org-scoped audited revocation preserved.

### 2. Legitimate trusted system/background operations (explicit non-HTTP scope)

- `main.py` startup workers: `CallbackService.process_overdue_callbacks`, `SmsResponseOverdueWorker.process_overdue`.
- `scripts/process_callback_overdue.py`, scheduled-report/auth bootstrap scripts, report dispatch tasks (`reports/service.py` `get_subscriptions(None)` global defaults), notifications (`notifications/service.py` optional org/default org), communication eligibility evaluation for system dispatch (`communications/eligibility.py`), webhook/signature-verified integrations, `db/seed.py`, `db/training_seed.py::ensure_training_environment`, legacy no-credential ingest fallback.
- Verified internal service scopes still work directly (e.g., global suppression listing `list_suppressions(None)` returns only global rows; report global defaults; valid API-key ingest; AdminService scoped calls) without granting equivalent user-facing NULL-org access.

### 3. Intentional shared/global record visibility

Explicit `organization_id IS NULL` visibility/enforcement predicates remain (not caller-authority bypasses):

- Communications: global suppression list/visibility (`communications/service.py:183,188`) and global enforcement in `communications/eligibility.py`.
- Buyer shared pool and shared entities: `buyers/service.py:2052,2225,3087`.
- Leads shared/system list visibility: `leads/service.py:233,1767`; system lists `prospects/service.py:38,48`.
- Marketing shared entities/templates: `marketing/service.py:453,488,594,620,785,1380,1398,1756,1778,2338`.
- Documents/handoffs/templates: `documents/service.py:311-426`, `documenso/service.py:1040`, `handoffs/service.py:322,327,387`.
- Inventory/calls/callbacks/commitments/timeline/SMS/dialer shared records: `inventory/service.py` (14 nullable-org predicates), `calls/service.py:1447`, `callbacks/service.py` (9), `commitments/service.py:507,550,1092,1538`, `timeline/service.py:2187,2305,2365,2584`, `sms/service.py:632,654,2605`, `dialer/service.py:141-142`, `twilio_integration/service.py:3904`.

### 4. Historical compatibility behavior (preserved, not widened)

- `DEFAULT_ORG_ID` fallbacks retained for legacy/internal paths: `admin/service.py:1459-1466` (settings), `reports/service.py:70-71`, `agents/service.py`, `documenso/service.py:2127`, `facebook_leads/service.py:323`, `leads/service.py` (multiple), `lists/service.py:182`, `notifications/service.py`, `sms/service.py`, `twilio_integration/service.py`.
- Shared/demo helpers `core/demo.py`, seeded master org/seed operators (`db/seed.py`), legacy ingest no-credential fallback.
- Public buyer intake still creates shared-pool buyers (`buyers/router.py:252`, `organization_id=None` provisioning path); public signup/registration closure remains deferred.

### 5. Deferred ownership, suppression, provisioning, and schema hardening (5F.1B+)

- Audit existing operators with NULL/invalid organization ownership, legacy approval state, and default-org assumptions before any backfill; ambiguous ownership requires separate approval. Migration 120 / ownership backfills excluded from 5F.1A.
- `organizations` eligibility currently uses `is_approved`; durable lifecycle/archival flags and operator org `NOT NULL` hardening require audited schema change.
- Public organization self-registration/signup closure.
- Global suppression ownership migration and explicit global-management capability storage (proposed representation above).
- Service-level optional-org predicates remaining in 21 modules (~90 occurrences): `inventory` 14, `calls` 10, `callbacks` 9, `core/ownership` 7, `post_call` 5, `buyers` 4, `twilio_integration` 3, `events` 3, `analytics/router` 2, `documenso` 2, and 1 each in `workspaces`, `core/role_history`, `events/router`, `core/acquisition`, `work`, `app_calendar`, `analytics/service`, `academy`, `sms`, `marketing`, `leads`. These are no longer reachable with NULL org from authenticated HTTP due to the corrected boundary, but should be converted to explicit system-scope context in later checkpoints.
- The four Phase 5F.2 concurrency findings and acquisition/disposition integration changes are explicitly out of scope.

## Changed files

Production:
- `backend/core/authorization.py` (new)
- `backend/auth/service.py`
- `backend/auth/router.py`
- `backend/core/deps.py`
- `backend/apikeys/service.py`
- `backend/admin/service.py`
- `backend/communications/service.py`
- `backend/twilio_integration/router.py`

Correction pass additionally updated (no new production files/migrations):
- `backend/auth/service.py` (immutable `oid` binding helper)
- `backend/auth/router.py` (`/auth/me` `oid` mismatch 401)
- `backend/core/deps.py` (session `oid` mismatch 401)
- `backend/apikeys/service.py` (live training/demo eligibility)
- `backend/twilio_integration/router.py` (live training/demo eligibility + `oid` binding)

Tests:
- `backend/test_phase5f_authorization.py` (new unit/ASGI-fake regressions)
- `backend/test_phase5f_authorization_db.py` (new real PostgreSQL/ASGI regressions)
- Updated existing fakes/expectations for live org eligibility and removed implicit NULL-org platform expectations:
  `test_access_scopes.py`, `test_academy.py`, `test_analytics_calls.py`, `test_apikeys.py`, `test_billing.py`, `test_call_recordings.py`, `test_communication_eligibility.py`, `test_contract_archive.py`, `test_demo_account.py`, `test_live_coaching.py`, `test_offer_custom_document.py`, `test_offer_preview.py`, `test_offline_forward.py`, `test_phase2e_meaningful_analytics_db.py`, `test_phase5a_api.py`, `test_reports.py`, `test_subject_to_offer.py`, `test_team_scoping.py`, `test_twilio_mock.py`, `test_verbal_offers.py`, and shared `sms_test_helpers.py`.

Docs:
- `backend/docs/PHASE5F_PROGRESS.md` (this file)

## Delivery / verification record

- Branch: `feat/phase5f-authorization-foundation` stacked on `feat/phase5e-departmental-workspaces` (backend PR #118 baseline `03387204bda3b5126e7c65357f2ab353663cec15`).
### Approval-baseline CI (superseded by correction run above)

- Implementation commit SHA: `185dd2f9f6cb808028402c6b3756f323c4f55d8c` (Phase 5F.1A implementation + CI correction commit)
- PR URL: https://github.com/korybecker/DBA-Systems-Backend/pull/119 (draft, stacked on `feat/phase5e-departmental-workspaces`)
- Exact CI run URL: https://github.com/korybecker/DBA-Systems-Backend/actions/runs/53069303035
- CI result at that SHA: `unit-tests` 1213 passed / 265 skipped (unit-only DB skips by design); `test` 1476 passed / 2 skipped (frontend sibling clone absent); PostgreSQL integration gate: collected=254 executed_passed=254 executed_failed=0 skipped=0 forbidden_db_skips=0. Initial CI run 53068533754 exposed remaining auth fixtures and a pre-existing month-boundary analytics seed; both were corrected in commit `185dd2f` without weakening assertions.

### Local targeted test evidence

- `test_phase5f_authorization.py`: 10 passed (real HTTP via FastAPI/TestClient, fake DB) covering NULL-org admin/manager/employee login + session + `/auth/me`, dangling/unapproved org, stale claims/live invalidation, valid users, capability-only agent access, defensive dependency gates, `list_org_operators`/`get_scoped_operator_ids`, API-key identity, admin service org requirement, global suppression fail-closed + org revoke, internal eligibility helper.
- `test_phase5f_authorization_db.py`: 5 passed against real PostgreSQL (`dba_postgres_test:5432/testdb`) via ASGI HTTP + database effect assertions: NULL-org identities across login/session/profile/Twilio, live invalidation and stale claims, cross-org lead/admin read + mutation isolation, default-org admin/manager/rep + agent-only + demo + training + feature-disabled compatibility, shared/global suppression visibility/enforcement/audited org revocation/fail-closed global revocation, API-key identity fail-closed, trusted internal/system scopes (global list, report global defaults, AdminService).
- Targeted existing affected suites: `test_phase5a_api.py`, `test_demo_account.py`, `test_twilio_mock.py`, `test_apikeys.py`, `test_communication_eligibility.py`, `test_request_validation_endpoints.py`, `test_team_scoping.py`, `test_phase2_calls_api.py`, `test_call_recordings.py::test_settings_http_surface` — 85 passed after local env `MARKETING_TEST_MODE=false` and the intentional settings surface update (the two marketing test-mode checks are environment-dependent; they pass with test mode disabled).
- CI-failure correction verification: `test_academy.py`, `test_sms_service.py`, `test_sms_media.py`, and `test_phase2e_meaningful_analytics_db.py` — 104 passed after fixing the remaining shared SMS/auth fakes and the month-boundary batch seed (no assertions weakened).
- Existing fakes in billing/analytics/contract/offer/reports/live-coaching/offline-forward/verbal-offer/SMS/academy suites were updated only to answer the new live-organization eligibility query; no security assertions were weakened. (Local baseline worktree confirmed unrelated pre-existing local failures in `test_offline_forward.py`/`test_call_recordings.py` service-level inbound org-resolution mocks.)
- Focused Semgrep scans on every changed production source file: no findings introduced. One pre-existing heuristic credential-log warning (`apikeys/service.py:203` logs only `key_id`) was not introduced by this change.

### PostgreSQL gate evidence

- Local real PostgreSQL integration run: `test_phase5f_authorization_db.py` 5 passed, 0 skipped, against isolated local `testdb`.
- CI mandatory PostgreSQL integration gate: run https://github.com/korybecker/DBA-Systems-Backend/actions/runs/53069303035 — `collected=254 executed_passed=254 executed_failed=0 skipped=0 forbidden_db_skips=0` (full suite 1476 passed, 2 skipped for missing sibling frontend clone only).

### Remaining material risks and 5F.1B prerequisites

- Unauthenticated/no-credential legacy ingestion remains accepted when `INGEST_WEBHOOK_SECRET` is unset or valid (returning no operator identity and falling back to the default organization); it must be retired/closed in 5F.1B. Existing per-operator API-key ingestion now enforces live training/requalification and demo eligibility.
- Legacy session tokens minted before the `oid` claim existed continue username-based resolution until expiry; they cannot be identity-bound to an immutable operator UUID without forced re-authentication. Live role/organization checks still apply.
- Global suppression revocation is intentionally unavailable (fails closed) until 5F.1B adds explicit global authority/capability storage. Global suppression enforcement and org-scoped audited revocation remain operational.
- Existing NULL-org operator rows / legacy platform accounts cannot authenticate after this change; operational ownership audit is required before any backfill or deactivation decision.
- Remaining service-level optional organization filters (~90 occurrences across 21 modules) rely on routers now always passing validated non-null org; direct service misuse is mitigated only for the directly affected admin/auth/suppression methods in this checkpoint. Converting all services to an explicit system-scope sentinel/context is deferred.
- Public signup/provisioning paths still exist and must be closed in 5F.1B.
- Full backend/local dev servers were left running and untouched; no production access, external messaging, or deployment was performed.

### Approximate elapsed time

Approximately 35 minutes of implementation/verification work.
