# System-Owner Provisioning and Recovery Procedure (Phase 5F.1B.3)

System-owner authority is independent of the administrator role, defaults to
**no designated owners**, and supports multiple designated owners. There is
deliberately **no HTTP endpoint**, ordinary administrator action, employee
management operation, seeded account, or migration that can designate a system
owner. Designation and removal are performed only through the controlled
out-of-band procedure in `backend/scripts/system_owners.py`, using immutable
`operators.id` values.

## Safety properties

- Owner records are keyed by immutable operator id (`operators.id`), never by
  username or email. Username/identity changes do not transfer authority.
- Every designation/removal writes an append-only `governance_audit_log` row
  with actor identity, target immutable id + identity snapshot, timestamp,
  reason, previous/new state, and evidence reference.
- Authority is evaluated live on every request. Inactive, deleted, unapproved,
  demo, training-restricted, training-organization and training-context
  identities fail closed.
- Authority loss due to an eligibility change covered by the additive
  PostgreSQL triggers (operator account deactivation/`deleted_at`,
  organization change, training restriction/requalification, or organization
  approval/demo change) is **durably suspended** on the active
  designation/grant row with an append-only audit entry. Ordinary reactivation
  or later eligibility restoration does not clear suspension. Identity and
  credential-recovery paths are not trigger inputs and therefore do not
  independently trigger suspension, but they also never clear an existing
  suspension or restore suspended authority (authority is bound to the
  immutable operator id, and only the controlled recovery/explicit renewal
  procedures below restore it).
- Delegated global-suppression grants are separate rows granted/revoked only by
  an eligible system owner (never by delegates). Active grants are unique per
  delegate and preserve full grant/revocation history. Each grant is bound to
  the granting owner's original designation id; removing/re-designating an
  owner creates a new designation id and does not revive prior grants
  (pre-migration/unbound grants fail closed until explicitly renewed).
  Removing/deactivating a granting owner makes their delegations ineffective
  immediately.
- Privileged mutation authorization locks the live operator/organization row
  and designation/grant rows in the same transaction, so concurrent
  eligibility/designation/authority changes serialize with mutations.
- The script requires `--confirm` for mutations and uses the standard database
  environment guard. Production writes additionally require explicit
  `APP_ENV=production` and `ALLOW_PRODUCTION_DATABASE_WRITES=true`; do not use
  this procedure against production as part of the 5F.1B.3 checkpoint.

## Locate the immutable operator id

Use a read-only query or an approved admin/operator lookup. Confirm the target
operator is active, non-deleted, belongs to an approved non-demo, non-training
organization, and is not training-restricted:

```sql
SELECT o.id, o.username, o.organization_id, o.is_active, o.deleted_at,
       o.training_required, o.training_qualified_at,
       o.training_requalification_required,
       org.is_approved, COALESCE(org.is_demo, 0) AS is_demo
FROM operators o
LEFT JOIN organizations org ON org.id = o.organization_id
WHERE o.id = '<operator-uuid>';
```

Never pass a username as `--operator-id`; the procedure looks up only the exact
immutable id and fails closed if no matching eligible operator exists.

## Designate a system owner

Run from `backend/` in the approved test/local environment with the standard
environment file/connection settings:

```powershell
python scripts/system_owners.py designate `
  --operator-id <operator-uuid> `
  --actor "change-ticket:CHG-123 / operator:alice" `
  --reason "Business owner designation approved by CHG-123" `
  --evidence-reference "CHG-123" `
  --confirm
```

This inserts one active `system_owner_designations` row and one
`system_owner.designated` audit row. Assigning a second owner is the same
command with the second immutable operator id. Designating an already-active
owner fails without duplicating a row.

## Remove a system-owner designation

```powershell
python scripts/system_owners.py remove `
  --operator-id <operator-uuid> `
  --actor "change-ticket:CHG-456 / operator:alice" `
  --reason "Ownership ended per CHG-456" `
  --evidence-reference "CHG-456" `
  --confirm
```

Removal sets `removed_at`, `removed_by_identity`, `removal_reason`, and writes
a `system_owner.removed` audit row; history is preserved. Removal takes effect
immediately; reactivating/recovering the account later does not restore owner
authority because the active designation is gone. Any delegated grants made by
the removed owner immediately stop being effective (delegations are bound to
the original designation id); an active owner can revoke the stale grant row
and re-grant if needed.

If an owner/delegate loses authority through ordinary administrator action or
an eligibility change covered by the database triggers (deactivation/deletion,
organization change, training restriction/requalification, organization
approval/demo change), the designation/grant is marked suspended
(`suspended_at`/`suspension_reason`) and an append-only
`system_owner.suspended` or `global_suppression_grant.suspended` audit row is
written. The triggers observe only operator/organization eligibility columns;
identity changes and credential recovery are not trigger inputs and do not
independently set suspension. Ordinary reactivation, identity changes,
credential recovery or eligibility restoration do **not** clear suspension or
restore suspended authority.

## Controlled recovery after suspension

- **Owner:** remove the suspended designation with the `remove` command above
  (this closes the historical row), then designate the eligible operator again
  with the `designate` command under the same approved change ticket. The new
  designation has a new id; old delegated grants bound to the prior designation
  remain ineffective.
- **Delegate:** an active owner explicitly revokes the suspended grant
  (`POST /api/governance/global-suppression-grants/{grant_id}/revoke` with a
  reason) and then grants renewed authority only where approved. A suspended
  grant still occupies the delegate's unique active slot until revoked.

Suspension history (and the reason) remains on the historical rows and in the
governance audit log.

## List current/historical designations

```powershell
python scripts/system_owners.py list
```

Owners can also inspect governance state via the owner-only APIs:

- `GET /api/governance/owners`
- `GET /api/governance/global-suppression-grants`
- `POST /api/governance/global-suppression-grants`
- `POST /api/governance/global-suppression-grants/{grant_id}/revoke`
- `GET /api/governance/audit`

## Recovery procedure (break-glass)

Use this documented procedure when no designated owner remains, or when all
owners are unavailable/locked out:

1. Open a recorded change ticket identifying the approved recovery operator and
   the immutable `operators.id` of the eligible operator to designate.
2. Verify the target operator's live eligibility with the read-only query above
   (active, non-deleted, approved non-demo/non-training org, training complete).
3. From a controlled operations host with direct database access, run the
   `designate` command with the change ticket as `--actor`/`--evidence-reference`
   and a clear reason. This writes the designation and audit row atomically.
4. Verify via `GET /api/auth/me` (`is_system_owner=true`,
   `can_manage_global_suppressions=true`) and confirm the audit entry via the
   owner-only audit API.
5. Designate the second business owner through the same procedure, then remove
   any stale/former owner designation with the `remove` command.
6. If a prior owner's delegation must be revoked after their removal, use the
   new owner's `POST /api/governance/global-suppression-grants/{grant_id}/revoke`
   with an audited reason, then re-grant only where approved.

No recovery action may be performed through an HTTP account-management,
credential-recovery, reactivation or identity-change path; those paths cannot
grant or restore owner authority. If the operator's prior designation is
suspended, use `remove` followed by `designate` so a fresh controlled
designation (with new audit evidence) is created; a stale or suspended grant
must be revoked and re-granted by an active owner.

## Administrative suppression revocation evidence

Administrative suppression revocations (organization-admin and global
owner/delegate paths) record the immutable revoking operator id
(`communication_suppressions.revoked_by_operator_id`) and mandatory revocation
reason in the suppression row, in addition to the append-only governance audit
entry. Audit records store the target suppression's organization in
`organization_id` (NULL for global targets) and the acting operator's
organization separately in `actor_organization_id`. Recipient-driven
resubscription does not create administrative revocation evidence.

## Legacy data and ownership reconciliation checkpoint

No existing production owners were designated in this checkpoint, and no legacy
operator/organization ownership data was reconciled. **Before production
rollout**, teams must complete a mandatory read-only legacy operational data and
ownership reconciliation checkpoint: identify the two intended business owners'
immutable operator ids, review legacy owner/NULL-organization data, and designate
owners only through the procedure above under an approved change ticket.
