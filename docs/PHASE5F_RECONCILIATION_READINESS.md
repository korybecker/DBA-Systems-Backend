# Phase 5F.1B.6 — Reconciliation Audit Readiness Contract and Production Runbook

Status: documentation and read-only audit coverage only. This document defines the
versioned management decision-manifest contract and the required production
sequence. It does **not** implement apply/revert execution, authorize production
access, designate production operators, assume a production provider, create
ownership assignments, or invent production findings.

Baselines for this readiness checkpoint:

- Backend draft PR #121 (`feat/phase5f-reconciliation-audit-readiness`, stacked on
  `feat/phase5f-organization-cleanup`): correction baseline
  `1536b296b53b6ddea510921da572f2fd6a42d423`
- Frontend: unchanged by this correction (`262a4b7d9ae3b8e96d28142469d4bffefdec1c48`)
- Migration head: **123** (no migrations added)

---

## 1. Audit coverage extension (audit manifest schema version 2)

The read-only reconciliation audit (`backend/scripts/phase5f_reconciliation_audit.py`)
now covers the preservation and reference-integrity domains below. Every listed
table is part of the deterministic database fingerprint and record totals.
Extended preservation counts and checks are exposed in the manifest under
`extended_coverage`; existing ownership proposals and ambiguity classifications
keep their approved semantics.

| Domain | Tables / fields covered | Checks |
| --- | --- | --- |
| Report subscriptions and legacy daily briefing recipients | `report_subscriptions`; `organizations.daily_briefing_emails` (retired column) | Organization/global scope classification, duplicate active global defaults, recipient payload/entry validity without exposing addresses, fixed-schedule compatibility, enabled-without-recipient organization subscriptions, legacy recipient counts and missing active subscription review |
| Communication suppressions | `communication_suppressions` | Active/revoked/global counts, revocation evidence history, protected-provenance classification via the canonical suppression policy, revocation actor and source-entity reference consistency, no address-key exposure |
| Communication consents | `communication_consents` | Granted/revoked/global counts, status/revocation-timestamp consistency, entity reference consistency, no address-key/evidence exposure |
| Communication governance and protected provenance | `system_owner_designations`, `global_suppression_grants`, `governance_audit_log` | Canonical authority classification of grants as revoked, suspended, outstanding, historical/ineffective (`designation_unbound`, `designation_removed`, `designation_suspended`, ineligible grantor/delegate) and effectively authorized (`active` = `effective`) using the approved `governance/service.py` semantics; legacy unbound and intentionally ineffective historical grants are counted for review, not reported as live authority or required to be historically repaired; operator reference consistency, grant-to-designation provenance inconsistencies (missing/mismatched designation), append-only audit-log preservation/counts, no state/evidence payload exposure |
| Deal receipts and expenses | `deal_receipts`, `expense_items` | Receipt active/voided counts, deal/lead/organization and lead-association integrity, void-state evidence consistency, expense active/soft-deleted/NULL-organization counts, no amounts/vendor/notes exposure |
| Deal history and coordination records | `deal_events`, `deal_handoff_events`, `deal_task_events`, `deal_collaborators`, `deal_assignment_agreements`, `deal_buyer_engagements`, `deal_readiness_items`, `deal_marketing_cycles` | Parent deal/lead/buyer/handoff/task/cycle/engagement reference consistency including same-organization deal-event deal/lead association, handoff-event handoff/deal/lead association, and assignment-agreement buyer-engagement deal/lead/buyer association; legitimate nullable/shared references (NULL buyer, shared/NULL-organization buyers, optional agreement links) remain preserved; organization consistency, lifecycle state consistency, historical actor reference roles, buyer engagements fingerprinted and counted, no payload/provider-response/financial exposure |
| Calendar reschedule history | `event_reschedule_history` | Event/org consistency, historical NULL-organization review without automatic backfill, historical assignment/recording-actor reference consistency |
| Communication obligation events | `communication_obligation_events` | Obligation/org reference consistency, event-type preservation counts, historical assignee/recording-actor reference consistency |
| SMS conversation assignment history | `sms_conversation_assignment_history` | Conversation existence/count preservation, historical assignment/recording-actor reference consistency, no current-owner reassignment proposals |

Safety properties verified by the local reconciliation audit suite:

1. **Read-only enforcement retained.** Audits run in the existing database-enforced
   read-only transaction; synthetic fixtures verify the database fingerprint is
   unchanged across audits.
2. **Deterministic manifests.** Canonical serialization and checksum remain
   stable for repeated audits of unchanged data; material record changes alter
   the corresponding per-table fingerprint digest and combined fingerprint.
3. **Redaction.** Recipient addresses, suppression/consent address keys,
   expense names/vendors/notes, receipt amounts, agreement payloads/provider
   responses, governance audit payload/evidence/reason text, and raw evidence
   notes are not emitted in manifest findings or extended coverage summaries.
4. **Bulk set-based processing.** New coverage uses aggregate/statistics SQL and
   set-based anomaly queries with only matching anomalies fetched; there are no
   per-record query loops and no unbounded row loads for large event/audit tables.
5. **Historical actor semantics.** Historical recording actors, revokers, and
   historical assignees are labeled as historical references. They are never
   treated as current responsible owners, and no attribution or history rewrite
   proposals are generated for the newly covered historical domains.
6. **Legitimate nullable/global/shared/historical/excluded records.** Global
   report defaults and global suppressions are preserved as shared/global;
   excluded demo/training scopes are not flagged as reconciliation errors;
   legacy revocation evidence gaps, legacy unbound grants, and retired
   daily-briefing configuration are reported as preserved history for review.
7. **Fail-closed schema compatibility preflight.** Before the full audit (and
   before fingerprinting), the read-only transaction verifies the deployed
   migration head is at least **123** and that every required audit table/column
   from the head-123 schema contract exists. Incompatible targets fail closed
   with a non-zero exit and identify deployed/required heads plus missing
   tables/columns; no migration is executed by the audit.
8. **Fingerprint completeness.** Material audit evidence dependencies, including
   `deal_buyer_engagements` queried during assignment-agreement validation, are
   part of `FINGERPRINT_TABLES`; targeted regressions fail if material changes to
   a fingerprinted dependency leave the fingerprint unchanged.
9. **Deterministic evidence aggregation.** Repeated findings for the same
   record/issue code merge reasons and priority while retaining every distinct
   supporting evidence document in canonical sorted order (single evidence stays
   a single object; multiple distinct documents become a sorted list). A record
   with simultaneous reference or financial integrity discrepancies is tested.
10. **Redaction helpers.** Generic orphan-organization findings pass the table
    context to display-name resolution; expense names, evidence text, recipient
    data, and protected payloads are never emitted through display-name or
    fallback-identifier helpers. Non-ID fallback identifiers use a stable
    non-disclosing digest, while management review keeps the record ID.

### 1.1 Schema compatibility identification and rehearsal

Identify the deployed schema before any production audit, using read-only
queries against the target:

```sql
SELECT MAX(version) AS deployed_migration_head FROM _migrations;
SELECT version, name, applied_at FROM _migrations ORDER BY version;
SELECT table_name, column_name
FROM information_schema.columns
WHERE table_schema = current_schema()
ORDER BY table_name, ordinal_position;
```

The audit's preflight performs the equivalent catalog/migration checks itself
(without writing) and records `target.schema_compatibility` in the manifest.
When the deployed schema is older than head 123 (or reports missing required
tables/columns): do **not** migrate production during an audit. Instead, obtain
an isolated restored copy of the production database, rehearse the pending
migrations there through the normal approved migration path, and run the full
read-only audit against that isolated copy to preview findings and compatibility.
Any production migration remains a separate, approved, change-controlled action
outside the audit; development sessions never access production.

The exact Windows procedure for the manual production backup from Supabase,
restoring into the isolated `prod_rehearsal_test` environment, running the
migration-only rehearsal runner (`scripts/phase5f_rehearsal_migrate.py`), and
running the existing audit is in `docs/PHASE5F_BACKUP_AND_REHEARSAL.md`.
Production is Supabase Free tier: provider-managed backups/PITR are **not**
assumed. Manual verified backups (SHA-256 + tested isolated restore) are
mandatory. The initial management worklist should come from the isolated
production-copy audit; later production findings must be compared against that
worklist, and decisions bound to a stale manifest/fingerprint must be
invalidated and re-reviewed.

---

## 2. Management decision-manifest contract (version 1)

This contract is versioned and applies to future reconciliation and schema
hardening decisions derived from an audit manifest. It is **contract
documentation only**; no apply/revert implementation exists in this phase.

### 2.1 Canonical binding fields

A decision manifest MUST be a JSON object with the following required fields:

```json
{
  "contract_version": "5f-reconciliation-decision-manifest/v1",
  "decision_manifest_id": "uuid",
  "created_at": "ISO-8601 UTC",
  "audit_binding": {
    "audit_manifest_schema_version": 2,
    "audit_manifest_checksum": "sha256",
    "target_database_fingerprint": "sha256 combined database fingerprint",
    "migration_head": 123,
    "audit_artifact_reference": "immutable reference or digest of archived audit manifest"
  },
  "decisions": [
    {
      "decision_id": "uuid",
      "item_kind": "proposal|ambiguity",
      "item_id": "individual proposal or ambiguity identifier from the audit manifest",
      "record_type": "record type from the bound audit manifest",
      "record_id": "record id from the bound audit manifest",
      "decision": "approve|reject|defer",
      "reviewer_identity": "authenticated reviewer identity",
      "reviewer_role": "authorized management role",
      "rationale": "mandatory non-empty rationale",
      "decided_at": "ISO-8601 UTC",
      "change_ticket_reference": "mandatory change-ticket identifier",
      "scope_conditions": "optional explicit conditions/limitations",
      "expires_at": "optional ISO-8601 UTC expiry for time-bounded decisions"
    }
  ],
  "manifest_integrity": {
    "hash_algorithm": "sha256",
    "decision_manifest_digest": "sha256 of canonical decision content"
  }
}
```

Binding rules:

- The decision manifest MUST bind to exactly one audit artifact by audit
  checksum, target database fingerprint, and migration head. A decision manifest
  MUST NOT be reused across different audit checksums, target fingerprints, or
  migration heads.
- Each decision MUST identify an individual proposal or ambiguity by its
  manifest identifier (`item_kind` + `item_id`, corroborated by `record_type`
  and `record_id`). Wildcard, range, or blanket approvals are not valid.
- Every applicable item MUST have a decision record; missing decisions are
  unresolved. Duplicate conflicting decisions for the same item are invalid.
- `approve`, `reject`, and `defer` require reviewer identity, authorized
  reviewer role, mandatory non-empty rationale, `decided_at`, and
  `change_ticket_reference`.
- `defer` is permitted only for harmless historical ambiguities explicitly
  described in the rationale. Material unresolved issues cannot be deferred to
  unblock the affected operation.

### 2.2 Blocking rules

Unresolved **material** authorization, ownership, active obligation, financial
integrity, or schema-blocking issues MUST prevent the affected reconciliation
or organization schema-hardening operation. This includes, without limitation:

- unresolved material authorization or protected-provenance integrity issues;
- unresolved ownership/responsibility ambiguities or rejected proposals affecting
  the operation;
- unresolved active communication obligations or protection/consent conflicts;
- unresolved financial integrity inconsistencies (for example receipt-to-deal/lead
  conflicts or contradictory receipt void evidence);
- unresolved schema-blocking references or blockers that prevent a safe,
  reversible, audited operation.

Harmless historical ambiguities may be explicitly deferred with rationale.
An operation MUST be scoped so that a blocking issue prevents only the affected
operation; unrelated approved work is not silently broadened or bypassed.

### 2.3 Independent approval-verification requirement

A checksum verifies artifact integrity only; **a checksum alone does not
authenticate management approval**. Future apply tooling MUST independently
verify approval before executing any write, including at minimum:

- Authenticated reviewer identity resolution against the authoritative operator
  directory and confirmation that the reviewer holds authorized management
  authority for the affected organization/scope at decision time.
- Cryptographic signature or trusted approval-system verification of the
  decision manifest (for example signed artifact or verified approval record),
  with independent validation of the signer/approver identity and chain of
  trust; a self-computed digest is insufficient.
- Separation-of-duties and conflict checks required by the change-ticket and
  approval process, corroborated against the authoritative change-ticket record.
- Completeness and exact-binding verification: canonical manifest digest,
  audit checksum, target database fingerprint, migration head, individual item
  identifiers, absence of unresolved material items, and rejection/deferral of
  any item outside the approved operation.
- Immutable archival of the audit manifest, decision manifest, verification
  result, apply/revert plan, and execution evidence.
- Fail-closed behavior: any missing identity proof, signature/verification
  failure, binding mismatch, unauthorized reviewer, missing rationale or ticket,
  or unresolved blocking item prevents execution and produces an auditable error.

The verification mechanism and trust anchor are to be selected and implemented
with the future apply tooling; this document intentionally does not assume a
production provider or cryptographic product.

---

## 3. Production runbook (required sequence)

The following sequence is mandatory before any production reconciliation or
organization schema-hardening write. Production is Supabase Free tier with
manual verified backups (no assumed provider backups/PITR);
see `docs/PHASE5F_BACKUP_AND_REHEARSAL.md`. Operators, approval systems, and
findings are intentionally not assumed here.

1. **Isolated production-copy audit, then authorized production read-only
   audit.**
   Follow `docs/PHASE5F_BACKUP_AND_REHEARSAL.md`: create a manual verified
   backup of the production application database (Supabase Free tier has no
   assumed provider backups/PITR), restore it into the isolated
   `prod_rehearsal_test` environment, rehearse migrations through head 123 with
   `scripts/phase5f_rehearsal_migrate.py`, and run the read-only reconciliation
   audit on that isolated copy to produce the initial management worklist.
   After production has separately reached head 123 through an approved
   deployment, run the read-only reconciliation audit against the explicitly
   authorized production target in a database-enforced read-only session/role.
   Confirm the fail-closed schema compatibility preflight passes (deployed
   migration head >= 123 and required tables/columns present; see section 1.1).
   Archive the immutable audit manifest, checksum, target database fingerprint,
   migration head, schema compatibility result, and execution metadata. Compare
   production findings with the isolated-copy worklist: if the fingerprint,
   checksum, migration head, or records differ, invalidate stale decisions and
   re-review changed/new items before reconciliation.
2. **Independent review of findings.**
   Independent reviewers examine the audit artifact, preservation counts,
   proposals, ambiguities, redaction properties, and any operational caveats.
   Reviewers do not silently rewrite findings or infer production facts that
   were not recorded.
3. **Verified management decisions.**
   Produce the versioned decision manifest bound to the archived audit
   checksum, target fingerprint, migration head, and individual item IDs.
   Apply the blocking rules and independently verify reviewer authority and
   approval authentication per section 2.3 before any write planning.
4. **Manual verified backup and restore rehearsal before reconciliation writes.**
   Supabase Free tier does not provide assumed provider-managed backups/PITR.
   Produce a manual verified application-database backup (SHA-256 + TOC +
   manifest) outside Git/cloud-synced storage, and prove restore into the
   isolated rehearsal environment per `docs/PHASE5F_BACKUP_AND_REHEARSAL.md`.
   Document the restore path, integrity verification, retention (including at
   least two verified backups), and measured recovery time before any
   production write is authorized. The application database backup is not a
   complete disaster-recovery backup; R2 objects and provider/secrets state
   require separate treatment.
5. **Controlled apply/revert tooling designed against actual findings.**
   Design and independently review controlled, reversible apply/revert tooling
   against the actual approved findings and decision manifest. Do not implement
   or run generic destructive tooling before findings are known. Tooling must
   enforce read-only preflight, exact decision binding, idempotency, scoped
   writes, and audit logging.
6. **Dry-run and validation on an isolated restored database.**
   Rehearse the full apply and revert flow on an isolated restored copy of the
   actual target database. Validate row-level counts, fingerprints, invariants,
   preservation of historical records, redaction, and rollback behavior.
7. **Explicitly approved reconciliation window.**
   Execute production reconciliation only in an explicitly approved change
   window with named authorized roles, verified decision manifest, tested
   tooling, backup/PITR readiness, monitoring, and stop/rollback criteria.
8. **Post-reconciliation validation.**
   Run the read-only audit again (or an equivalent independent validation),
   compare manifests/fingerprints and expected deltas, verify preserved records
   and unresolved issues, and archive evidence. Re-enter management review for
   any unexpected result.
9. **Separate, audit-gated organization schema hardening.**
   Apply organization schema hardening only as a separate change after
   reconciliation validation, with its own audit evidence, decision manifest,
   apply/revert validation, approval window, and post-change verification. Do
   not bundle schema hardening into reconciliation writes.

### 3.1 Rollout, deployment, and maintenance safeguards

- **Feature flags alone do not neutralize unflagged Phase 5F behavior changes.**
  `PHASE4_ENABLED`, `PHASE5D_ENABLED`, and `PHASE5E_ENABLED` default off, but
  the stacked Phase 5F code also contains unflagged authorization,
  organization-cleanup, ingest-scope, governance, audit-readiness, and startup
  migration behavior. Merging backend code to `main` triggers a Render deploy
  whose startup runs `init_database()` and applies migrations to production;
  the merge is therefore a production behavior and schema change even with
  feature flags off. Do not merge the stack to `main` until the isolated
  rehearsal, restore rehearsal, and approved production window are complete.
- **Intermediate stacked PR merges must not trigger unintended production
  deployments.** Render and Vercel deploy from `main`. Keep stacked PRs based
  on prior feature branches and do not retarget/merge intermediate PRs into
  `main`. Verify `main` protection and deployment settings before integration,
  and either merge the verified stack in one approved window or explicitly
  coordinate/disable automatic production deployment during integration. Never
  push directly to `main`.
- **Initial worklist and stale-decision handling.** The initial management
  worklist comes from the isolated production-copy audit. Compare later
  production findings against it by manifest checksum, target fingerprint,
  migration head, record IDs, issue codes, and counts. Decisions bound to a
  differing manifest/fingerprint or to changed/removed/new records are stale
  and must be invalidated and re-reviewed; never apply a decision manifest
  bound to one database state against another.
- **Maintenance windows must not lose inbound activity.** A write-freeze or
  reconciliation window must account for Twilio inbound SMS/status webhooks,
  bookmarklet `/api/webhook/ingest`, Documenso callbacks/webhooks,
  Meta/Facebook lead webhooks, scheduled email reports, overdue callback/SMS
  response workers, and UI writes. Document provider retry/redelivery behavior,
  notify staff to avoid bookmarklet submissions, deliberately pause reports and
  workers, capture/reconcile missed callbacks after the window, and design/test
  a concrete drain/capture/replay mechanism for every inbound channel before
  production reconciliation. Take a fresh production audit/fingerprint
  immediately before applying approved reconciliation and abort on drift.

---

## 4. Remaining limitations and review boundary

- This review boundary covers 5F.1B.6 plus the 5F.1B.7 backup/rehearsal
  preparation (`PHASE5F_BACKUP_AND_REHEARSAL.md`); the backup/rehearsal tooling
  has been validated only against disposable synthetic databases.
- No production access, production backup, production read-only audit run,
  production findings, reconciliation writes, ownership assignments, owner
  designations, apply/revert execution, production migrations, frontend
  changes, PR merges, or deployments were performed.
- The read-only audit reports integrity and preservation findings; it does not
  resolve ambiguities, rewrite mismatched parent references, or fabricate
  historical attribution. Parent-reference inconsistencies are reported without
  modifying records and without migrating production schemas.
- Decision-manifest validation/verification tooling, production restore of the
  actual backup, apply/revert tooling, and schema hardening remain future gated
  work designed against actual findings.
- The migration-only rehearsal runner reuses canonical migrations and
  system-list seeding only; it deliberately does not start the application, run
  QA/demo seeds, run SMS backfills, or start workers.
