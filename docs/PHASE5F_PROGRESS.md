# Phase 5F.1A — Authorization Foundation Progress

Status: implementation complete; draft PR open; CI green at the verification commit shown below.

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

Tests:
- `backend/test_phase5f_authorization.py` (new unit/ASGI-fake regressions)
- `backend/test_phase5f_authorization_db.py` (new real PostgreSQL/ASGI regressions)
- Updated existing fakes/expectations for live org eligibility and removed implicit NULL-org platform expectations:
  `test_access_scopes.py`, `test_academy.py`, `test_analytics_calls.py`, `test_apikeys.py`, `test_billing.py`, `test_call_recordings.py`, `test_communication_eligibility.py`, `test_contract_archive.py`, `test_demo_account.py`, `test_live_coaching.py`, `test_offer_custom_document.py`, `test_offer_preview.py`, `test_offline_forward.py`, `test_phase2e_meaningful_analytics_db.py`, `test_phase5a_api.py`, `test_reports.py`, `test_subject_to_offer.py`, `test_team_scoping.py`, `test_twilio_mock.py`, `test_verbal_offers.py`, and shared `sms_test_helpers.py`.

Docs:
- `backend/docs/PHASE5F_PROGRESS.md` (this file)

## Delivery / verification record

- Branch: `feat/phase5f-authorization-foundation` stacked on `feat/phase5e-departmental-workspaces` (backend PR #118 baseline `03387204bda3b5126e7c65357f2ab353663cec15`).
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

- Global suppression revocation is intentionally unavailable (fails closed) until 5F.1B adds explicit global authority/capability storage. Global suppression enforcement and org-scoped audited revocation remain operational.
- Existing NULL-org operator rows / legacy platform accounts cannot authenticate after this change; operational ownership audit is required before any backfill or deactivation decision.
- Remaining service-level optional organization filters (~90 occurrences across 21 modules) rely on routers now always passing validated non-null org; direct service misuse is mitigated only for the directly affected admin/auth/suppression methods in this checkpoint. Converting all services to an explicit system-scope sentinel/context is deferred.
- Public signup/provisioning paths still exist and must be closed in 5F.1B.
- Full backend/local dev servers were left running and untouched; no production access, external messaging, or deployment was performed.

### Approximate elapsed time

Approximately 35 minutes of implementation/verification work.
