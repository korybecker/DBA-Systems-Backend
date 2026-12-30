# Phase 5F Security Completion Requirements (Deferred)

This document records confirmed NULL-organization authorization exposures found
during the Phase 5D environment reproducibility pass. It is a tracking
requirement for Phase 5F security completion only; no Phase 5F implementation or
broad authorization redesign was performed here.

## Confirmed findings

Fresh bootstrap operators (`admin`, `operator`) were previously inserted without
`organization_id`, which bypassed organization approval checks and triggered
fail-open authorization filters that treat `organization_id IS NULL` as
unrestricted/platform scope. Bootstrap operators now belong to
`org-driven-by-assets`; deliberate platform/legacy semantics and shared-record
behavior remain unchanged pending explicit replacement.

Authorization paths that unintentionally widen access when the caller's
organization ID is missing include:

- `auth/service.py`: organization approval check is skipped for falsy
  `organization_id`; `list_org_operators(None)` returns all organizations'
  active operators.
- `core/deps.py`: authenticated identity carries `organization_id=None` without
  fail-closed rejection; `require_admin` is role-only; `require_not_demo`
  does not block NULL-org actors from demo/training sandboxes;
  admin operator-scope helper returns unrestricted scope for NULL org.
- `admin/service.py`: employee listing/deactivation-impact/employee update and
  audit-log queries widen to all organizations for NULL org (the audit-log
  comment says org-less entries only, but SQL returns every organization).
  A NULL-org admin can also create additional NULL-org employees.
- `leads/service.py` and `buyers/service.py`: optional org clauses are omitted
  when `organization_id` is falsy, exposing cross-org reads, exports, trash,
  updates, and buyer lists/blasts.
- `callbacks/`, `calls/`, `communications/`, `sms/`, `events/`, `inventory/`,
  `analytics/`, `post_call/`, and `work/` services contain
  `$n::TEXT IS NULL OR organization_id = $n` caller-scope filters that become
  unrestricted for NULL org.
- NULL-org actors are not `is_demo` and can potentially read or mutate
  demo/training sandbox rows whose org filters are skipped.

Deliberate behavior to preserve until explicitly replaced:

- Global/shared communication suppressions (`organization_id IS NULL`) are
  currently revocable only by platform-scope administrators.
- Shared-record visibility (`organization_id IS NULL` for shared templates,
  shared pools, and legacy rows) is separate from caller-scope NULL semantics.
- Legacy/no-org row review and platform fallbacks in settings/telephony exist
  for compatibility and must not be removed without a replacement data plan.

## Future cleanup acceptance criteria

1. Audit actual operator rows with `organization_id IS NULL`; distinguish
   deliberate accounts from legacy data before any backfill.
2. Provide an explicit platform capability/role (or migrate legitimate platform
   duties to the default organization) instead of overloading NULL org.
3. Fail closed when authenticated user-facing services receive a missing
   organization ID; replace `None` caller-scope sentinels with explicit internal
   methods/system scope.
4. Transition global suppression ownership/revocation to the default
   organization or an explicit global-ownership model and update policy docs.
5. Remove NULL-to-default-org compatibility fallbacks after no NULL operator
   accounts remain.
6. Add schema hardening (non-null operator organization ownership/FK) only after
   data audit and backfill approval; preserve existing org IDs/relationships.
7. Preserve and extend organization-isolation regression coverage throughout.
