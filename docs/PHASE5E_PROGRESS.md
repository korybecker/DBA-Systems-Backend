# Phase 5E Checkpoint Progress

Canonical specification: `docs/PHASE5E_DEPARTMENTAL_WORKSPACES.md`.

## Branch state

- Backend branch: `feat/phase5e-departmental-workspaces` (from Phase 5D head);
  draft PR #118 is open against `feat/phase5d-transaction-coordination`:
  https://github.com/korybecker/DBA-Systems-Backend/pull/118
  (Phase 5E.2 contract head `4ddf3ce42954fb366508dc821bbf3bb9d6b8afe3`;
  Phase 5E.3 progress record commit `2b83d6fc7e4967a36c467de05e25c50dfe53ae6a`).
- Frontend branch: `feat/phase5e-departmental-workspaces` (from Phase 5D head
  `0f603fc7f7f998e86e0d8fc7c899b2f8c6ec6cf7`); draft PR #119 is open against
  `feat/phase5d-transaction-coordination`:
  https://github.com/korybecker/DBA-Systems-Frontend/pull/119
  (5E.3 implementation commit
  `d8b96ba8e912fdccc5d2321aad92bcdf770b7080`).
- No pull request has been merged or deployed for Phase 5E yet.

## Checkpoint status

| Checkpoint | Status | Notes |
|---|---|---|
| 5E.1 | Implemented; awaiting review | Flag, catalog, resolver, context endpoint, unit + PostgreSQL permission-matrix tests |
| 5E.2 | Implemented; awaiting review | Canonical deal/task access, live capability resolution, redaction, scope/responsibility filtering, cross-deal task API |
| 5E.3 | Implemented; awaiting review | Frontend workspace shell, role-aware nav/switcher, operational Home, hub routes, browser verification |
| 5E.4 | Not started | Shared modules and universal My Work |
| 5E.5 | Not started | Acquisitions workspace |
| 5E.6 | Not started | Authorized deal context and Dispositions workspace |
| 5E.7 | Not started | Transaction Coordination workspace |
| 5E.8 | Not started | Team Oversight, Administration navigation, final verification |

## 5E.1 - Backend workspace contract

### Delivered

- Added `PHASE5E_ENABLED` (default off).
- Added canonical workspace/module metadata in `workspaces/catalog.py`.
- Added pure authorization resolver in `workspaces/resolver.py`.
- Added database-backed context service and authenticated
  `GET /api/workspaces/context` endpoint.
- Added unit permission-matrix tests and real PostgreSQL integration tests.
- Saved the approved specification and this progress document.

### Changed files

- `core/feature_flags.py`
- `main.py`
- `workspaces/__init__.py`
- `workspaces/catalog.py`
- `workspaces/resolver.py`
- `workspaces/service.py`
- `workspaces/router.py`
- `test_phase5e_workspaces.py`
- `test_phase5e_workspaces_db.py`
- `docs/PHASE5E_DEPARTMENTAL_WORKSPACES.md`
- `docs/PHASE5E_PROGRESS.md`

No migrations. No frontend files changed.

### Verification

- `python -m pytest -q test_phase5e_workspaces.py` with unit-only mode:
  8 passed.
- `python -m pytest -q test_phase5e_workspaces_db.py` against the local
  PostgreSQL 18 `testdb` with the tracked test-environment variables loaded:
  4 passed.
- Combined unit + PostgreSQL run (`test_phase5e_workspaces.py` and
  `test_phase5e_workspaces_db.py`): 12 passed.
- Syntax compilation of changed Python modules passed.

### Design decisions recorded

- The context endpoint always returns 200 for an authenticated request. With the
  feature flag off it returns `enabled: false` and empty lists without querying
  the database.
- Workspace visibility derives only from effective domain access, role scope,
  explicit capability flags, and dependent feature availability. Primary
  department affiliation only selects `primary_workspace_key` and ordering.
- Module catalog and hrefs are canonical across both repositories so later
  checkpoints do not invent alternate keys.
- Acquisitions modules are split for Direct-to-Agent and Direct-to-Seller.
  Offers follow draft/official capability (or manager/admin role within the
  domain); official offers/contracts follow official capability (or
  manager/admin role). Release requires Phase 4 + 5D and acquisition deal
  participation.
- Disposition modules follow buyer access or operational disposition
  capabilities. Marketing and assignment modules follow their explicit
  capabilities.
- Transaction Coordination modules require Phase 4 + 5D and coordination or
  closing capability as appropriate. No contact-domain scope is required by the
  resolver for those capabilities.
- Team Oversight is manager/admin only with team/company scope metadata.
  Workload additionally requires allocation plus a domain; attention requires
  Phase 4; deal handoffs require Phase 4 + 5D; acquisition handoffs require
  prospect access.
- Training-restricted and training-context identities fail closed to an empty
  disabled context as defense in depth, in addition to the existing
  `get_current_user` training gate.
- `personal.calendar` is the only module universally available to unrestricted
  authenticated users, keeping Home usable before any domain configuration.

### Material findings for later checkpoints

- Phase 5D deal service permissions support capability-only participants, but
  the deals router and frontend `/deals` and `/leads/:id` guards still require
  prospect or buyer access. This blocks TC-only users and must be corrected in
  5E.2/5E.6 without opening lead or buyer directories.
- Deal notifications and commitments link to `/leads/{id}?deal=...&task=...` and
  related parameters. Those routes currently require prospect access and do not
  focus the referenced task/handoff. 5E.6 owns the authorized deal-context
  resolution.
- `/api/handoffs` requires prospect access. Agent-only representatives therefore
  do not receive the acquisition handoffs module; Direct-to-Agent outreach and
  offers remain usable. 5E.5 should revisit whether agent-originated opportunity
  handoffs need a separate capability-scoped path.
- Capability-only TC users cannot use contact-domain commitments or the current
  contact-centric My Work queues. 5E.2 must provide the deal-authorized
  cross-deal task API and 5E.4 must compose My Work modules so hidden modules
  are not fetched.
- `GET /api/deals` lacks self-only filtering for managers/admins. 5E.2 owns
  `scope=mine` and responsibility filters used by workspace hrefs.
- Home and workspace hrefs include future view/filter parameters
  (`/work?view=...`, `/deals?scope=...`). Those consumers are delivered in
  5E.2-5E.8; the context contract is stable.

### Remaining work for 5E.1 review

- Review and approve the resolver matrix and endpoint contract.
- Commit record: see `Checkpoint commit` below.
- Do not begin 5E.2 until 5E.1 is approved.

### Checkpoint commit

- Implementation commit: `0a88e6c4b5721ebe379fdcb6bef018e746ea4831`
  (`feat(workspaces): add Phase 5E workspace contract`).
- Progress record: this file is updated in the follow-up documentation commit on
  top of the implementation commit.

## 5E.2 - Backend deal access, redaction, and task workspace projection

### Delivered

- Added canonical acquisition and effective task ownership SQL helpers in
  `deals/ownership.py`:
  - acquisition owner falls back from opportunity owner to agent owner to
    assigned representative;
  - task owner prefers an explicit responsible operator, then department
    responsibility/acquisition ownership.
- Added Phase 5E live scope and capability resolution in `deals/permissions.py`.
  For authenticated users with `PHASE5E_ENABLED`, capabilities, role, active
  status, and organization are loaded from the operator row on each request so
  capability revocation takes effect immediately. When Phase 5E is disabled the
  existing caller-supplied user context is retained for compatibility.
- Aligned deal authorization with canonical deal permissions:
  - capability-only and task-responsible participants can reach deal endpoints
    when they have a legitimate deal/task relationship;
  - deal-discoverability requires deal-domain access or an effective owned task;
  - existing manager team scope and admin company scope are preserved.
- Added `GET /api/deals` query support:
  - `scope=mine|team|company`, with team restricted to managers and company to
    administrators;
  - `responsibility=acquisitions|dispositions|transaction_coordination`;
  - scope and responsibility filters are applied before counts and pagination;
  - default scope remains company for admins, team for managers, and personal
    for other users where applicable.
- Expanded financial, buyer-detail, and nested metadata redaction across deal
  detail/list, timeline events, contributions, buyer engagements, assignment
  agreements, agreement history, and selected-buyer payloads.
  - Acquisition price visibility follows canonical acquisition permissions
    (including accepted agent-only access).
  - Disposition financial visibility still requires the canonical financial or
    disposition/TC authority; buyer directory access alone does not grant it.
  - Buyer identity/contact fields are hidden unless `can_view_buyer_details` is
    true.
- Extended deal context and discovery to include effective acquisition owners,
  effective task owners, deal-scoped contributions, and task responsibility.
- Added cross-deal transaction task projection:
  - `GET /api/deal-workflow/tasks` is an authenticated, Phase 5E-gated route;
  - supports `scope=mine|team|company`, status filters, department filtering,
    pagination, and counts computed before pagination;
  - returns effective responsible operator, deal/lead context, and canonical
    `/leads/{lead_id}?deal={deal_id}&task={task_id}` deep links;
  - overdue, due-today, and upcoming counts use the organization timezone.
- Updated workspace module visibility so `acquisitions.release` follows
  acquisition deal participation for agent-only and prospect users, consistent
  with the approved module contract.
- Added PostgreSQL-backed Phase 5E.2 regression tests covering agent-only
  acquisition access/release/redaction, TC/task-only projection and completion
  boundaries, financial-viewer/correction-manager/buyer-only redaction,
  manager/admin scope parity, pagination, constant query counts, live
  revocation, and Phase 5E-disabled compatibility.
- Updated Phase 5E workspace unit and PostgreSQL tests for the aligned release
  module visibility and agent-only expectations.

### Changed files

- `core/phase5e.py` (new)
- `deals/ownership.py` (new)
- `deals/permissions.py`
- `deals/service.py`
- `deals/router.py`
- `deal_workflow/service.py`
- `deal_workflow/assignment_service.py`
- `deal_workflow/task_service.py`
- `deal_workflow/router.py`
- `workspaces/resolver.py`
- `test_phase5e_deal_access_db.py` (new)
- `test_phase5e_workspaces.py`
- `test_phase5e_workspaces_db.py`
- `docs/PHASE5E_PROGRESS.md`

No migrations. No frontend files changed.

### Verification

All test runs used the local PostgreSQL 18 `testdb` with `.env.test` loaded
unless a flag override is noted.

- Combined Phase 5E.2 and key 5D regression run
  (`test_phase5e_deal_access_db.py`, `test_phase5e_workspaces.py`,
  `test_phase5e_workspaces_db.py`, `test_phase5d_release_db.py`,
  `test_phase5d_transaction_tasks_db.py`,
  `test_phase5d_r2_legacy_deals_db.py`): **26 passed**.
- Remaining Phase 5D workflow suite (responsibilities, marketing/auth,
  assignments R1/R2/PDF, cross-system, final integrity, legacy deals,
  blast history): **37 passed**.
- Phase 5D workflow suite re-run with `PHASE5E_ENABLED=true`: **42 passed**.
- Phase 4 legacy deal/auth/analytics regression suite with
  `PHASE5D_ENABLED=false` and `PHASE5E_ENABLED=false`: **17 passed**.
- Syntax compilation of all changed Python modules and tests passed.
- Focused Semgrep scan (`p/owasp-top-ten` + `p/python`, 156 rules across the
  changed production files and new tests): **0 findings**.
- GitHub Actions CI at implementation commit
  `9e9f9b711446f3eab800095e10740f82d75b2635`: **success** (unit-tests and
  PostgreSQL integration test jobs):
  https://github.com/korybecker/DBA-Systems-Backend/actions/runs/52884728399

### Decisions and findings recorded

- Live operator loading is intentionally gated to `PHASE5E_ENABLED` so Phase
  5E-disabled environments retain the prior user-context behavior exactly.
- `GET /api/deals` now returns `scope` and `responsibility` metadata with the
  result page. Authorization and responsibility filters run in SQL before the
  count and pagination queries.
- Task-only and capability-only deal participants receive only the deal rows
  tied to their responsibility or explicit capability; they do not receive
  directory access.
- Canonical financial redaction is preserved: buyer-domain access grants buyer
  detail and acquisition-price visibility where canonical rules allow, but does
  not by itself grant disposition financial visibility. A 5D timeline redaction
  regression caught an over-broad buyer clause during verification; the final
  rule reuses the canonical financial/ownership formula.
- Cross-deal task queries keep a constant query count for both small and large
  result sets (verified by the query-count regression test), avoiding per-task
  N+1 lookups.
- Task due-today/upcoming tests calculate due timestamps at organization-local
  noon offsets so results are deterministic across UTC/local date boundaries.

### Remaining work and limitations for later checkpoints

- Frontend Phase 5E work has not started; 5E.3 owns the frontend shell,
  navigation, and operational Home.
- Notification and task deep links now target the canonical deal context, but
  frontend authorized-context resolution for `/leads/:id?deal=...&task=...` is
  delivered in 5E.6/5E.7; directory routes remain gated.
- Full workspace module composition and universal My Work remain in 5E.4.
- No saved workspace preference or schema change was introduced.

### Checkpoint commit

- Implementation commit: `9e9f9b711446f3eab800095e10740f82d75b2635`
  (`feat(phase5e): align deal access and task workspace backend`).
- Progress record: this file is updated in the follow-up documentation commit on
  top of the implementation commit.
- Next checkpoint: 5E.3 (frontend shell, navigation, Home) after review.

## Phase 5E.2 focused integrity correction pass (updated 2026-12-31)

### Desktop synchronization and environment

- Synchronized desktop workspace to backend branch
  `feat/phase5e-departmental-workspaces`, starting from
  `492909c985d25b8e8ed843e479a55a5df365e1df` (implementation `9e9f9b7`).
- Frontend repository remains on `feat/phase5d-transaction-coordination` at
  `0f603fc7f7f998e86e0d8fc7c899b2f8c6ec6cf7`; no Phase 5E frontend
  implementation changes were started and Phase 5D ancestry is preserved.
- Read `docs/PHASE5E_DEPARTMENTAL_WORKSPACES.md` and
  `docs/PHASE5E_PROGRESS.md` plus the desktop `.kilo` handoff notes.
- Verified local PostgreSQL Docker `dba_postgres_test` on `127.0.0.1:5432`,
  database `testdb`, migration head **119**, existing `backend/venv` and
  `frontend/node_modules` dependencies, `.env.test` preserved untouched, and
  all paid integrations remaining mocked/disabled.
- Started and left healthy persistent desktop servers:
  - backend `http://127.0.0.1:8000` (handle
    `bgp_2ca1cf77000132FQJhSEsEo7DB`, process `7068`) with explicit
    `APP_ENV=test`, `DOTENV_FILE=.env.test`, `PHASE4_ENABLED=true`,
    `PHASE5D_ENABLED=true`, `PHASE5E_ENABLED=true`, SMS/Phase 3 flags and
    startup migrations/seeds completed;
  - frontend `http://127.0.0.1:5173` (handle
    `bgp_2ca1d19e0001llgjR32dda0gPN`, process `32812`).
  - Both health checks returned HTTP 200; QA datasets were not modified.

### Finding-by-finding disposition

1. **Acquisition ownership semantics - corrected.**
   - `deals/ownership.py::acquisition_owner_sql()` now mirrors
     `handoffs/service.py::_effective_opportunity_owner()` exactly: explicit
     opportunity owner wins, `opportunity_reassignment_required=1` suppresses
     fallback, and only direct-to-seller opportunities (`agent_id IS NULL`)
     fall back to the assigned representative. Agent relationship owners are
     never promoted to opportunity ownership.
   - `deal_workflow/task_service.py` acquisition opportunity authority now uses
     the canonical effective owner only.
   - `_can_manage_release()`, release readiness and contract-evidence
     authorization now require current deal read/write authorization and use
     the canonical owner (Phase 5E) or legacy opportunity owner (Phase 5E
     disabled), preserve scoped-manager authority, and reject revoked domains,
     relationship-only owners, former owners after transfer, and
     management-reassignment relationship fallback. `_require_management_authority`
     also requires current deal read authorization.
   - Corrected the agent-only test that previously relied on relationship-owner
     fallback; tests now create/transfer opportunity ownership through
     `HandoffService.manager_assign_opportunity`. Added realistic canonical
     creation, transfer, management-reassignment, revocation, release/evidence,
     and relationship-owner regressions.

2. **Feature-disabled compatibility - corrected.**
   - Canonical department-derived task involvement is only used when both
     Phase 5D and Phase 5E are enabled; with Phase 5E disabled deal context and
     list SQL use explicit task assignment only, and manager deal scope no
     longer widens to task responsibility.
   - List/detail gates now match Phase 5D record semantics for
     prospect/buyer/domain-capability users, relationship-only ownership,
     explicit task responsibility, and scoped management.
   - Added regressions covering Phase 5E disabled, Phase 5D disabled with
     Phase 5E enabled, prospect/buyer access, relationship-only ownership,
     task-only/inherited task responsibility, and scoped manager release.

3. **Task list authorization/pagination mismatch - corrected.**
   - `DealService.list_deals()` applies the complete per-deal authorization
     predicate (including effective task responsibility when the actor has no
     constant deal-domain access) inside the shared SQL `WHERE` before count and
     pagination.
   - Added multi-page regression with task responsibility on Deal A and
     historical non-task contribution involvement on Deal B; total/pages match
     visible task deals only and deal detail/list parity holds. Constant query
     count test still passes for both deal list and cross-deal task list
     (`<= 8` queries and unchanged small-vs-large counts).

4. **Financial, task-evidence, buyer-detail and assignment-evidence redaction - corrected.**
   - `DealService.get_deal_by_lead()` and `_engagement_public()` redact offer
     amounts when disposition financial visibility is denied, buyer fields/notes
     without buyer visibility, and task/assignment event notes/evidence/metadata
     without the applicable task-evidence authority.
   - Cross-deal and per-deal task projections (`_task_public`, `_event_public`,
     `list_tasks`) redact completion evidence/notes, waiver reasons, event
     reasons and nested metadata keys (`completion_evidence`, `completion_notes`,
     `waiver_reason`, `execution_evidence`, `execution_notes`) unless the viewer
     has disposition financial visibility or authorized correction authority.
     This preserves the Phase 5D timeline task-evidence policy while keeping
     correction-manager operational notes/reasons available.
   - Assignment overview/agreements redact execution evidence, execution notes,
     provider error/response (per buyer/financial visibility), history notes and
     assignment-execution evidence document/reference fields; deal public
     assignment evidence reference/document id are also redacted.
   - Added response-body regressions for task-only, buyer-only, financial-only
     and correction-manager participants.

5. **Canonical task responsibility and DST date boundaries - corrected.**
   - `deals/ownership.py::effective_task_owner_sql()` now distinguishes explicit
     assignment (survives capability revocation), live department
     responsibility (active operator, organization, capability and training
     validity; revocations remove responsibility), canonical acquisition
     opportunity ownership, and historical attribution. Shared expression is used
     by commitments collector, task list/discovery, task mutation authority,
     notifications/event projections, timeline deal context, workspace task
     discovery, and analytics workload acquisition ownership.
   - Task list results exclude soft-deleted opportunities across cross-deal
     tasks, deal context, commitments, timeline, analytics and workspace
     discovery; established task responsibility remains reachable through
     authorized deal-context endpoints.
   - `deal_workflow/task_service.py::_task_day_bounds()` reuses canonical
     `commitments.service._local_day_bounds()` for organization-local due-today
     boundaries. Added spring-forward/fall-back DST regressions (23h/25h days).

6. **Workspace contract for financial-only, correction-only and task-only participants - established.**
   - **Financial-only** (`can_view_deal_financials` or
     `can_manage_deal_financials` without buyer domain, Phase 5D):
     `dispositions.deal_financials` in existing Dispositions workspace, href
     `/deals?scope=mine`; personal Calendar only; no buyer/operational
     capabilities or new workspace/department.
   - **Authorized correction-only manager** (`can_manage_deal_corrections`):
     `team_oversight.deal_corrections` in existing Team Oversight workspace,
     href `/deals?scope=team`; preserves role-based team modules without adding
     operational disposition/acquisition capabilities; employees with only the
     correction flag gain nothing.
   - **Task-only participant** (effective pending task on non-deleted
     opportunity): existing `transaction_coordination.tasks` module in
     Transaction Coordination workspace plus personal Tasks; no other
     workspace/directory or invented department. Workspace service resolves this
     from canonical task responsibility.
   - Preserved **outgoing acquisition departmental handoffs**:
     `acquisitions.release` remains visible to authorized acquisition deal
     participants (including agent-only users) without granting disposition
     workspace access.
   - Preserved **capability-only commitments requirement** for 5E.4: capability-
     only deal participants must receive their deal/task/handoff commitments
     through authorized deal context without being granted contact-domain
     access; `personal.commitments` remains unchanged for now and is recorded as
     5E.4 composition work.

### Frontend composition work recorded for later checkpoints (not implemented)

- **5E.3:** render workspace/module navigation from `/api/workspaces/context`,
  including capability-only modules (`dispositions.deal_financials`,
  `team_oversight.deal_corrections`, `transaction_coordination.tasks`) and
  preserve role-gated routes; operational Home.
- **5E.4:** compose My Work modules for task-only and capability-only
  participants from authorized deal/task/handoff sources and calendar
  commitments; do not rely on contact-domain-only commitments endpoints or hide
  modules that are the user's only legitimate work surface.
- **5E.5:** acquisition workspace outgoing departmental handoff/release surface
  for canonical opportunity owners and agent-only participants; preserve
  acquisition release module visibility without disposition access.
- **5E.6:** authorized deal context for financial-only
  (`/deals?scope=mine`) and correction-only team deals
  (`/deals?scope=team`), honoring existing response redaction and correction
  controls.
- **5E.7:** task deep links `/leads/:id?deal=...&task=...` for task-only and
  authorized participants; canonical deal-context resolution.
- **5E.8:** final navigation/my-work composition cleanup and cross-role
  verification.

### Verification (targeted only; full backend suite not run locally)

- Final Phase 5E selection (`test_phase5e_deal_access_db.py`,
  `test_phase5e_task_integrity_db.py`, `test_phase5e_workspaces.py`,
  `test_phase5e_workspaces_db.py`): **25 passed**.
- Phase 5D coordination selection (`test_phase5d_release_db.py`,
  `test_phase5d_transaction_tasks_db.py`,
  `test_phase5d_responsibilities_db.py`, `test_phase5d_cross_system_db.py`,
  `test_phase5d_final_integrity_db.py`, assignment suites): **61 passed**.
- Phase 5B/5C ownership/commitment selection: **20 passed**.
- Phase 4 analytics/deal attribution/integrity selection: **18 passed**.
- Phase 5A timeline/corrections selection: **13 passed**.
- Python compilation of all changed modules passed.
- Focused Semgrep scan (`p/owasp-top-ten` + `p/python`) across changed
  production files/regressions: **0 findings** (MCP runner charmap issue worked
  around with UTF-8 CLI; only non-finding taint fixpoint timeout warnings).
- Query-count scalability verified by existing regression: deal list and
  cross-deal task list stay <=8 queries and unchanged from small to large data.
- Dev servers and testdb verified healthy after implementation.

### Changed files

- `analytics/performance.py`
- `commitments/service.py`
- `deal_workflow/assignment_service.py`
- `deal_workflow/service.py`
- `deal_workflow/task_service.py`
- `deals/ownership.py`
- `deals/permissions.py`
- `deals/service.py`
- `timeline/service.py`
- `workspaces/catalog.py`
- `workspaces/resolver.py`
- `workspaces/service.py`
- `test_phase5e_deal_access_db.py`
- `test_phase5e_task_integrity_db.py` (new)
- `test_phase5e_workspaces.py`
- `test_phase5e_workspaces_db.py`
- `docs/PHASE5E_PROGRESS.md`

No migrations. No frontend files changed. No production access, real external
communications, merges, deployments, Phase 5E.3 or Phase 5F work.

### Branch state and limitations

- Implementation commit:
  `0db47333d29a6101f1bebe7309aed42f5d00cf23` on
  `feat/phase5e-departmental-workspaces`; pushed to existing backend draft
  PR #118 (progress record commit follows on the same branch).
- Limitation: explicit task assignment remains visible to the assignee after
  capability revocation (Phase 5D behavior); department-derived responsibility
  requires live capability/training. `personal.commitments` remains
  contact-domain scoped pending 5E.4 composition for capability-only users.
- Limitation: legacy job/contract evidence fields on deal events from
  non-task/non-assignment acquisition events remain governed by existing
  financial/buyer redaction; no broader redaction of operational acquisition
  notices was introduced.

## Phase 5E.2 independent-review authorization and confidentiality correction pass (2026-12-31)

Reviewed at `de36ef3ffb1e4b2c282114c280c3e0167511dce6`; implementation commit for
this pass is `892481c3fc2a3386c6c8190c8a8444b4f14fb90c` on
`feat/phase5e-departmental-workspaces` (backend draft PR #118).

### Finding dispositions

1. **Buyer communication and financial event redaction - corrected.**
   - `deals/service.py::get_deal_by_lead()` now applies event-specific
     authorization/projection rather than relying only on metadata substring
     redaction:
     - `email_reply_recorded` events are omitted from general deal event history
       when buyer details are not visible (matching Contact Timeline's dedicated
       buyer-reply visibility policy), and `from_email`/buyer fields are stripped
       from metadata without buyer visibility.
     - For `funds_received`, `correction` (receipt update/void and deal
       corrections), and `financial_updated` events, restricted viewers without
       disposition financial visibility no longer receive `notes`,
       `correction_reason`, or `evidence_reference`; metadata snapshots
       (`previous`, `new`, `changed_fields`, evidence notes/references, receipt,
       funding, fee, amount fields) are stripped recursively.
     - Assignment-related event metadata strips document/provider/reference/
       execution evidence fields for non-financial viewers; buyer contribution
       types and financial contribution types (`funds_received_recorded`,
       `assignment_prepared`, `assignment_secured`) are filtered and their
       metadata deep-stripped consistently.
     - `redact_deal_metadata()` buyer tokens were extended to include
       `buyer_phone` and `from_email` for defense in depth in existing callers.
   - Verified actual response bodies for prospect-only/acquisition, buyer-only,
     financial-only, and correction-manager participants.

2. **Assignment evidence redaction bypass - corrected.**
   - `_agreement_public()` now gates `external_reference` and
     `execution_evidence` by disposition financial visibility, `document_id` by
     combined buyer+financial evidence visibility, `buyer_engagement_id` by buyer
     visibility, provider fields by buyer visibility with nested financial/
     evidence stripping on `provider_response` when financial visibility is
     absent, and `execution_notes` by combined buyer+financial visibility.
   - Every `_agreement_public()` call now receives explicit permissions,
     including dispatch, external execution recording, agreement execution,
     replay/idempotent-return, and failure/replay mutation responses. Dispatch
     top-level document/provider identifiers are also redacted for restricted
     responders.
   - Assignment overview history notes and metadata now require combined buyer+
     financial evidence visibility; metadata is recursively stripped of private
     assignment fields (`reference`, `document_id`, `external_reference`,
     provider/execution evidence, buyer email/phone, `from_email`, `subject`).
   - Added regressions using actual external execution recording and replay,
     verifying restricted executors still complete the operation while not
     receiving evidence back, plus read responses for acquisition/buyer/
     financial/task-only viewers and full-visibility authorized actors.

3. **Acquisition release authorization after partial permission revocation - corrected.**
   - Added `DealPermission.has_acquisition_authority` (acquisition domain
     participation: prospect access, or Phase 5E agent access when enabled).
   - `_can_manage_release()` now requires canonical opportunity ownership plus
     generic deal write plus live acquisition authority for employees; unrelated
     buyer, financial-management, disposition, or TC capabilities no longer
     preserve acquisition release or contract-evidence authority after
     acquisition access is revoked.
   - Preserved administrator bypass and scoped-manager authority (manager in
     deal-team scope with current deal write); preserved Phase 5E-disabled
     seller-only compatibility and relationship-only/management-reassignment
     restrictions, and kept ordinary deal read access intact.
   - Regressions cover agent-only owner, seller-only owner, former acquisition
     employee retaining buyer/financial/TC capability, multi-responsibility
     employee, scoped manager, administrator, opportunity transfer, management
     reassignment state, and Phase 5E-disabled mode.

4. **Deleted opportunity direct-access consistency - corrected.**
   - Direct Deals API detail and mutations now reject soft-deleted opportunities
     with 404 for ordinary operational access and stale task/deal deep links:
     `get_deal_by_lead`, deal upsert, engagement create/update, email reply
     recording, receipt create, and receipt update/void (void requires correction
     authority and is denied for ordinary users).
   - Preserved authorized recovery and administrative correction: administrators
     retain direct recovery access/correction; scoped managers with live
     `can_correct` retain detail access and audited receipt void/correction;
     leads trash restoration remains in the Leads trash module; task and
     workflow endpoints continue to reject deleted opportunities; no historical
     rows are destructively deleted (deal/receipt/task rows verified intact and
     ordinary access/task lists restored after lead restoration).

### Verification

- New regression file `test_phase5e_review_correction_db.py`: 4 tests covering
  all four findings; each confirmed failing before the fixes (status/field
  evidence captured during pass).
- Complete targeted regression selection (Phase 5E deal access/tasks/
  workspaces/review corrections, Phase 5D release/tasks/responsibilities/cross-
  system/final integrity/assignments, Phase 5C handoffs/integrity/corrections,
  Phase 4 analytics/deals/attribution/integrity/corrections, Phase 5A timeline/
  API/corrections/integrity): **111 passed**.
- Focused Semgrep (`p/owasp-top-ten` + `p/python`) on the five changed Python
  files: **0 findings** (only non-finding taint fixpoint timeout warnings).
- No new migration. Running local backend/frontend, testdb, `.env.test`, QA
  data, and mocked integrations preserved.

### Changed files in this pass

- `deals/service.py`
- `deals/permissions.py`
- `deal_workflow/service.py`
- `deal_workflow/assignment_service.py`
- `test_phase5e_review_correction_db.py` (new)
- `docs/PHASE5E_PROGRESS.md`

### Limitations / deliberate policies

- Deal `notes` remains visible to authorized deal readers as operational deal
  context; financial evidence hidden is the event `notes`/`evidence_reference`/
  financial snapshots and evidence metadata, not the active deal's operational
  notes field.
- Provider error/status/response remain available with buyer visibility (and
  financial-token/nested-evidence redaction when financial visibility is
  absent); external execution references and execution evidence remain
  financial-visibility gated.
- Correction-capable managers retain task/assignment operational evidence needed
  for authorized corrections (`can_correct`) while financial deal-event
  notes/evidence remain financial-visibility gated.
- Administrators and correction-authorized scoped managers may access trashed
  opportunities for recovery/administrative correction; ordinary users and stale
  task links receive 404 until restoration. Historical rows are retained.

## 5E.3 - Frontend workspace shell, role-aware navigation, and operational Home (2026-12-31)

### Delivered

- Added canonical workspace context client contract
  (`apiGetWorkspaceContext`, `WorkspaceContextResponse`,
  `WorkspaceDescriptor`, `WorkspaceModuleDescriptor`) for
  `GET /api/workspaces/context`.
- Added session/scope-keyed `lib/workspaceContext.ts` + `useWorkspaceContext`:
  one in-flight request shared across Layout/Home/workspace routes, scope-key
  invalidation on identity/role/domain/capability/training changes, reset on
  token save/logout, no request for training-restricted sessions, and safe
  disabled fallback on failure.
- Added pure `lib/workspaceNavigation.ts` navigation builder and wired Layout to
  it:
  - Home direct link at `/dashboard`.
  - Context-driven workspace switcher (role-aware, de-duplicated, active label
    inside workspace hubs, desktop + mobile parity).
  - Existing canonical permission-gated groups preserved (Pipeline, Execution,
    Intelligence, System); no new permission inference from presets or nav
    visibility.
  - Pre-Phase-5E navigation unchanged when the context is disabled.
- Added `/workspaces/:slug` workspace shell hub route with canonical workspace
  switcher, module cards using server-supplied hrefs, primary/scope badges, and
  redirect to `/dashboard` when the context is disabled or the workspace is not
  present in the canonical context.
- Added operational Home at `/dashboard` for Phase 5E-enabled unrestricted
  authenticated users: workspace shortcuts with primary emphasis, personal
  module shortcuts, today's calendar/commitments, and recent seller leads only
  when the canonical context grants those modules. No performance scorecard or
  hidden-module requests; sections load incrementally.
- Gated existing shell-only call/SMS badge summary requests and PostCallHost by
  effective domain/call access so capability-only roles do not call hidden
  module endpoints.
- Preserved training redirects, demo restrictions, existing URLs/history
  behavior, and Phase 5E-disabled dashboard/navigation compatibility.
- Added unit/component/hook tests and saved 19 browser verification screenshots
  in `frontend/docs/phase5e3-screenshots/`.

### Changed files

Backend (this progress record only):
- `docs/PHASE5E_PROGRESS.md`

Frontend (`feat/phase5e-departmental-workspaces`, implementation commit
`d8b96ba8e912fdccc5d2321aad92bcdf770b7080`, draft PR #119 against
`feat/phase5d-transaction-coordination`):
- `src/api/client.ts`
- `src/App.tsx`
- `src/lib/auth.ts`
- `src/lib/workspaceContext.ts` (new)
- `src/lib/workspaceContext.test.ts` (new)
- `src/lib/workspaceNavigation.ts` (new)
- `src/lib/workspaceNavigation.test.ts` (new)
- `src/hooks/useWorkspaceContext.ts` (new)
- `src/hooks/useWorkspaceContext.test.tsx` (new)
- `src/hooks/useOperationalHome.ts` (new)
- `src/hooks/useOperationalHome.test.tsx` (new)
- `src/hooks/useCallsNavBadge.ts`
- `src/hooks/useSmsNavBadge.ts`
- `src/hooks/shellNavBadges.test.tsx` (new)
- `src/components/Layout.tsx`
- `src/components/containers/DashboardContainer.tsx`
- `src/components/containers/OperationalHomeContainer.tsx` (new)
- `src/components/containers/WorkspaceHubRoute.tsx` (new)
- `src/components/presenters/OperationalHomePresenter.tsx` (new)
- `src/components/presenters/OperationalHomePresenter.test.tsx` (new)
- `src/components/presenters/WorkspaceHubPresenter.tsx` (new)
- `src/components/presenters/WorkspaceHubPresenter.test.tsx` (new)
- `docs/phase5e3-screenshots/*.png` (19 screenshots)

No backend contract changes, no migrations, no merges/deployments, no
production access, and no Phase 5E.4-5E.8 or 5F implementation.

### Verification

- Frontend TypeScript: `npx tsc --noEmit --pretty false` passed.
- Targeted frontend tests: 11 files / 55 tests passed, including 32 new
  Phase 5E.3 tests (workspace navigation contracts for disabled/legacy,
  administrator, agent-only, financial-only, correction-only, task-only,
  multi-responsibility and de-duplication; context loader dedupe/scope/reset/
  training-restriction/failure fallback; operational Home module-scoped
  requests; presenter and workspace hub contracts; shell badge gating) plus
  affected regression suites (`usePhase4Config`, `TrainingPresenters`,
  `DashboardPresenter`, `useCommitmentSummary`).
- Frontend production build: `npm run build` passed.
- Focused Semgrep on all changed source files (existing non-UTF8-readable
  `src/api/client.ts` scanned via an ASCII-normalized copy): 0 findings.
- Playwright MCP headed-browser verification against the locally running app:
  - Administrator: operational Home, four workspaces, workspace switcher,
    workspace hub, canonical module link (`/leads`) + browser back/reload,
    Calendar shortcut.
  - Representative/appointment setter (`phase4.qa.setter`) and full-cycle
    acquisitions (`phase4.qa.fullcycle`): workspace shortcuts, primary badge,
    personal module shortcuts, switcher.
  - Dispositions (`phase4.qa.dispositions`), TC (`phase5.qa.tcowner`), manager
    (`phase4.qa.manager`), multi-responsibility manager (`phase5.qa.dmgr`):
    context-derived navigation, distinct multi-responsibility workspaces without
    duplicates, capability/financial/correction/task contracts.
  - Capability-only (`phase5.qa.dispowner`): dispositions-only Home/hub, no
    leads/commitments/performance/callback/post-call/SMS-summary requests, zero
    failed API responses, inaccessible workspace URL redirect to `/dashboard`.
  - Direct-to-seller-only (`phase5.qa.acquisitions`), buyer-only
    (`phase5.qa.dispositions`), and a temporary agent-only verification account:
    independent direct-to-agent/seller/buyer access without cross-leakage;
    temporary account and its presence row removed afterward.
  - Training-restricted (`phase5.qa.training`): `/training` redirect, no
    workspace context request, workspace URL remains confined to training.
  - Phase 5E disabled (`PHASE5E_ENABLED=false`): legacy Dashboard/navigation
    unchanged, no operational Home/workspace switcher, workspace URL redirects
    to legacy Dashboard; local backend restored to `PHASE5E_ENABLED=true`.
  - Mobile viewport (390px): mobile nav trigger, groups, and workspace links
    verified.
- Screenshots saved in `frontend/docs/phase5e3-screenshots/`:
  `01-admin-home.png`, `01b-admin-workspace-team.png`,
  `02-setter-home.png`, `03-fullcycle-home.png`,
  `04-dispositions-home.png`, `05-tc-home.png`, `06-tc-workspace.png`,
  `07-manager-home.png`, `08-multiresponsibility-home.png`,
  `09-capability-only-home.png`,
  `09b-capability-only-dispositions-hub.png`,
  `10-direct-seller-home.png`,
  `10b-direct-seller-acquisitions-hub.png`,
  `11-agent-only-home.png`,
  `11b-agent-only-acquisitions-hub.png`, `12-buyer-only-home.png`,
  `13-training-restricted.png`,
  `14-feature-disabled-legacy-dashboard.png`, `15-mobile-nav.png`.

### Limitations / deferred checkpoint boundaries

- Workspace module deep links whose destination route/context is owned by later
  checkpoints remain contract links for now: 5E.4 (universal My Work/task
  modules; `/work?view=transaction_tasks` currently falls back to the existing
  Work default view for domain users and redirects capability-only users to
  Dashboard), 5E.6 (financial-only `/deals?scope=mine` and correction-only
  `/deals?scope=team` route access), and 5E.7 (workspace-specific hub modules).
- Existing global Twilio token/presence initialization remains unchanged in the
  app shell.
- Workspace routes redirect to `/dashboard` for disabled/unknown contexts; no
  standalone 404 was added for new Phase 5E routes so rollback remains graceful.
- Local `testdb`, `.env.test`, QA datasets, mocked integrations, and running
  frontend/backend development services were preserved (temporary agent-only
  verification account removed).

## 5E.3 - Independent-review correction pass (2026-12-31)

### Finding dispositions

1. **Workspace context failure and revalidation — fixed.**
   - `lib/workspaceContext.ts` now models explicit statuses
     (`idle|loading|ready|error|isolated`), `hasData`, `requestId`,
     `lastAttemptAt`, `lastSucceededAt` so an authoritative disabled feature
     response is distinct from a failed request.
   - Initial failures render a recoverable `WorkspaceContextErrorState`
     (dashboard/workspace routes) plus a global retry banner in Layout instead
     of mounting legacy Dashboard data hooks. Revalidation failures preserve
     the last authoritative snapshot and surface a retryable warning.
   - `useWorkspaceContext` adds generation/request-id guards, abort-on-scope
     change, shared caching and in-flight dedupe, and bounded revalidation:
     60s interval plus focus/visibility refresh with a 15s throttle (manual
     retry/refresh bypasses). Bounded ticks also refresh `/api/auth/me` before
     context revalidation when unchanged so live capability/responsibility/
     task-only changes update both workspace modules and profile-gated
     canonical navigation/route guards.
   - Operational Home Refresh now force-revalidates workspace context in
     addition to authorized Calendar/lead card data.
2. **Personally scoped recent seller leads — fixed canonically.**
   - Added opt-in `personal_seller=true` filter to `GET /api/leads`
     (`leads/router.py`, `leads/service.py`). It enforces seller intent
     (`buyer_intent` false) and canonical `acquisition_owner_sql` ownership:
     explicit opportunity ownership wins, relationship assignment is not
     promoted, durable reassignment suppresses fallback, and direct-to-seller
     responsibility fallback is preserved. Filtering happens before counts and
     pagination; the global Leads page scope is unchanged unless it opts in.
   - Operational Home requests
     `/api/leads?personal_seller=true&sort_by=created_at&sort_dir=desc&per_page=5`.
     Managers and administrators see only their own personal seller activity.
   - Added `test_phase5e_home_seller_leads_db.py` covering mixed buyer/seller
     rows, two representatives, fallback/relationship/reassignment cases,
     manager/admin personal-only results, filtered pagination/counts, and
     unchanged global Leads results.
3. **Context lifecycle and isolated training — fixed.**
   - Workspace scope keys now include the active isolated training context.
     Entering a training exercise invalidates/cancels production context
     immediately and renders an isolated disabled snapshot without requesting
     production workspace context; exiting starts a fresh production fetch so
     sandbox state cannot contaminate the production shell.
   - Request-generation guards cover A -> B -> A transitions, logout/login,
     resets, concurrent requests, and stale Calendar/lead responses. SMS/calls
     navigation badge hooks also ignore stale in-flight responses across access
     transitions.
   - Added frontend lifecycle/training/stale tests and a backend DB regression
     (`test_phase5e_workspaces_db.py`) proving production, qualified-preview
     isolated-training, mandatory-restricted, and restored production contexts
     behave correctly (existing resolver already blocked isolated context).
4. **Home Calendar and commitment integrity — fixed.**
   - Operational Home now consumes the single `/api/calendar` response for both
     today's appointments (`days`) and the canonical `commitments` projection +
     `commitments_error`; the separate `/api/commitments/summary` call was
     removed from Home (no duplicate counts/redundant endpoint).
   - Appointments and commitments render in distinct cards, preserve backend
     canonical deduplication and organization-timezone/DST month boundaries,
     expose shared/overdue commitment badges, and surface partial commitment
     retrieval failures instead of treating them as zero.

### Correction commits

Backend (`feat/phase5e-departmental-workspaces`, draft PR #118
https://github.com/korybecker/DBA-Systems-Backend/pull/118):
- `f6f5861b385522a2b48ab0e6244787a2dc62e8d0` — canonical personal-seller leads
  filter + backend Home/training-isolation regressions.
- Progress-record documentation commit follows on the same branch.

Frontend (`feat/phase5e-departmental-workspaces`, draft PR #119
https://github.com/korybecker/DBA-Systems-Frontend/pull/119):
- `afd2a80ed878cc14495f83936b3c2b4ba0ccd2a8` — context error/retry state,
  bounded revalidation, training isolation, stale-response guards, personal
  seller lead query, Home Calendar commitments, badge stale guards, tests,
  screenshots.
- `f423001b3b5bc2aa7fcd8aa61bd14852c9240299` — live profile permission refresh
  during bounded workspace revalidation + regression test and refreshed
  capability-update screenshot.

### Correction verification

- Frontend: `npx tsc --noEmit --pretty false` passed; targeted Vitest
  14 files / 75 tests passed (including 13 workspace-context lifecycle tests,
  8 operational Home tests, 8 presenter tests, 7 badge stale/access tests, and
  14 affected regression suites); `npm run build` passed; focused Semgrep on
  changed source files 0 findings.
- Backend: targeted PostgreSQL tests 22 passed
  (`test_phase5e_home_seller_leads_db.py`, `test_phase5e_workspaces_db.py`,
  `test_phase5d_final_integrity_db.py`, `test_ownership_concurrency_db.py`);
  focused Semgrep on changed leads files surfaced no new issues (only
  pre-existing generic asyncpg dynamic-SQL pattern warnings in unrelated
  `leads/service.py` sections).
- Playwright MCP headed-browser verification (local app, backend restored to
  `PHASE5E_ENABLED=true` unless noted):
  - Representative/appointment setter (`phase4.qa.setter`): Home requested
    `/api/leads?personal_seller=true&sort_by=created_at&sort_dir=desc&per_page=5`
    (200, total 13; returned 5 newest all with `buyer_intent=false` and
    canonical acquisition owner = setter), no `/api/commitments/summary`,
    Calendar commitments card showed 3 canonical items, Home Refresh bumped
    context/calendar/leads requests 2->3 / 1->2 / 1->2 all 200.
  - Manager (`phase4.qa.manager`): personal-seller query returned only 1
    canonical-owned lead (`phase5-qa-lead-handoff-reassigned`), not team/org
    book. Administrator (`admin`): personal-seller query returned 0 own leads
    despite global org book; commitments card showed 1 canonical item.
  - Capability-only (`phase5.qa.dispowner`): dispositions workspace only,
    Calendar commitment `deal_handoff` displayed in Home, no leads/commitments
    summary/performance requests, zero failed API responses.
  - Task-only (temporary `phase5e3.qa.taskonly` + temporary pending deal task):
    TC tasks workspace only, Calendar commitment `transaction_task` rendered in
    Home commitments card, no leads/summary/performance requests, zero failed
    API responses; temporary task/operator/presence removed afterward.
  - Async context failure: intercepted `/api/workspaces/context` abort showed
    error card + retry banner, no Operational Home, and zero legacy dashboard
    data requests; unroute + Retry restored Home and commitments card.
  - Live external-session capability change: temporarily granted
    `phase5.qa.dispowner` prospect access in DB; after bounded focus
    revalidation `/api/auth/me` + `/api/workspaces/context` both 200 and nav
    updated to Acquisitions + Pipeline (Leads/Prospects/Shared Inventory) +
    My Work, Home showed 2 workspaces and seller leads card; reverting DB and
    next bounded revalidation removed Acquisitions/Pipeline/leads card and
    restored dispositions-only Home. QA dispowner access restored to 0.
  - Isolated training (`admin` opening published exercise
    `9e8aa623-97aa-5053-9595-3668f54d2094` via SPA transition): training banner
    shown, workspace switcher hidden, legacy shell nav, zero context requests
    during the exercise; exiting to `/dashboard` triggered fresh production
    context fetch (2->3), restored 4 workspaces and workspace switcher, zero
    failed requests.
  - Phase 5E disabled (`PHASE5E_ENABLED=false`): legacy Dashboard heading shown
    with no error state/banner, legacy nav groups, 1 authoritative context
    request, workspace URL redirected to legacy Dashboard, zero failed
    requests; backend restored to `PHASE5E_ENABLED=true` afterward.
- New correction screenshots in `frontend/docs/phase5e3-screenshots/`:
  `c01-rep-home.png`, `c02-rep-home-refreshed.png`, `c03-manager-home.png`,
  `c04-admin-home.png`, `c05-capability-only-home.png`,
  `c06-task-only-home.png`, `c07-context-error-retry.png`,
  `c08-context-recovered.png`, `c09-live-capability-update.png`,
  `c10-training-isolated.png`, `c11-training-exit-production-home.png`,
  `c12-feature-disabled-legacy-dashboard.png`.

### CI evidence

- Frontend final correction head
  `f423001b3b5bc2aa7fcd8aa61bd14852c9240299`: workflow run
  `52904686172` — `ci` pass (1m34s), Vercel pass, Vercel Preview Comments pass.
- Backend correction head
  `f6f5861b385522a2b48ab0e6244787a2dc62e8d0`: workflow run
  `52903814155` — `unit-tests` pass (2m52s), `test` pass (3m54s).
- Progress-record docs commit follows on PR #118 and is verified on the same
  branch before completion.

### Remaining limitations

- Bounded live context/profile revalidation runs on focus/visibility (15s
  threshold) and a 60s interval, plus manual Home Refresh; changes made by
  another session may take up to that bounded window without manual refresh.
- Universal My Work/task modules remain 5E.4, financial/correction deal route
  expansion remains 5E.6, and workspace-specific hub modules remain 5E.7.
- Existing global Twilio token/presence initialization remains unchanged in the
  app shell.
- Local `testdb`, `.env.test`, QA datasets, mocked integrations, and running
  development services were preserved; temporary verification accounts/tasks
  were removed and the temporary capability mutation on `phase5.qa.dispowner`
  was reverted.

## 5E.4 - Universal My Work, shared modules and personal commitments (2026-12-31)

### Carry-forward findings corrected

1. **Authentication refresh lifecycle - fixed.**
   - `lib/auth.ts` now tracks a monotonic session generation plus a profile
     request sequence. `saveToken`/`removeToken` invalidate outstanding profile
     refreshes; `fetchMe` captures token, generation, request sequence and the
     active isolated-training flag at request start and applies a response only
     when all four still match. Overlapping refreshes apply in request order
     only (latest wins), `A -> B -> A` transitions cannot apply an old A
     profile, and a stale 401 only logs out the session that issued it.
   - `api/client.ts` records the token used for every response in a WeakMap
     (`apiFetch`); a delayed 401 for a superseded token throws `APIError` for
     its caller without logout/redirect, while a 401 for the current session
     still logs out and redirects to `/login`.
   - `useWorkspaceContext` bounded ticks re-check live auth/training state
     after `fetchMe` and skip revalidation if the session changed; SMS/calls
     navigation badge hooks include session identity/permissions/training in
     their scope key and ignore stale responses across scope transitions that
     retain access.
   - Added `src/lib/auth.test.ts`, `src/api/client.session.test.ts`, and stale
     session badge tests covering delayed responses after logout/login,
     A -> B -> A, overlapping out-of-order refreshes, stale/current 401,
     entering/exiting isolated training during an outstanding refresh, and
     retained-access stale badge responses.

2. **Canonical commitment coverage / Home regression - fixed.**
   - `commitments/service.py` extends the canonical personal commitment
     projection to capability-only deal participants: when lead-directory
     access is absent, the lead entity is collected but filtered to
     `deal_handoff`, `transaction_task` and `assignment_execution`
     responsibility-owned commitments. Contact names/phones are only hydrated
     for domains the caller may browse; capability-only participants receive
     only deal context/address metadata.
   - Commitment summary/list now dedupe canonical ids across allowed domains
     and deal sources, include a bounded actionable `preview` (up to 4 overdue
     + 4 due-today items, preserving prior-month overdue and immediate
     callbacks), expose `timezone`, `domains`, `includes_deal_commitments` and
     per-source `errors` for partial-failure reporting. Failures in one source
     no longer fail the whole response; callers render partial warnings while
     full failures render error/retry states instead of zero counts.
   - `workspaces/resolver.py` grants `personal.commitments` to capability-only
     dispositions/coordination participants and task-only participants when
     deal workflow responsibilities/access exist, without granting prospect,
     agent or buyer directory modules.
   - Operational Home no longer uses Calendar's narrower monthly commitment
     projection: it requests `/api/commitments/summary` when
     `personal.commitments` is granted and renders the canonical counts,
     due-today/overdue distinctions, prior-month overdue, immediate callbacks,
     organization-timezone labels and partial failures alongside Calendar
     appointments (Calendar remains independently requested only when granted).
   - Added backend PostgreSQL regressions in
     `test_phase5e_my_work_commitments_db.py` covering capability-only
     disposition queue handoffs, task-only immediate/overdue transaction tasks,
     user-owned lead commitment exclusion, contact redaction, domain-filter
     denial, manager/other-operator denial, buyer+deal dedupe, partial source
     failure reporting, DST 23h/25h day bounds, organization-timezone
     due-today/overdue classification, and prior-month/immediate coverage.
   - Updated workspace resolver unit/DB expectations and added frontend Home
     hook/presenter tests for canonical summary usage, partial/full failures,
     capability-only/task-only commitment rendering, independent calendar
     errors, module-scoped requests and stale-response guards.

### Universal My Work implementation

- `/work` is now resolved through `WorkRoute`: canonical enabled contexts
  render `UniversalWorkContainer`; authoritative disabled contexts preserve the
  legacy domain-gated Phase 3 page; isolated training redirects to Dashboard;
  capability-only/task-only operators with legitimate modules are not blocked
  by directory-domain route guards.
- `lib/myWork.ts` derives available modules from server `personal_modules` in
  canonical order and supports URL-backed `?view=` and queue `?domain=` deep
  links, valid default selection, and rejection of hidden/unauthorized module
  URLs. Navigation updates wouter history (browser back/forward + reload) and
  only the selected module mounts and fetches.
- Modules reuse canonical surfaces/endpoints:
  - Personal commitments (`CommitmentsModule` + `usePersonalCommitments`) with
    status/type/page filters, URL sync, due/overdue/immediate badges, partial
    errors, pagination, loading/empty/error/retry, and directory-href gating.
  - Agent/seller/buyer work queues reuse `WorkContainer` in module mode with a
    fixed authorized domain, hiding domain tabs and unrelated handoff modules;
    retry states added for config/summary/list errors.
  - Acquisition opportunity handoffs reuse `HandoffInbox` (loading/empty/error/
    retry); departmental deal handoffs reuse `DealHandoffInbox` with
    URL-backed `department` and `box` deep links; transaction tasks use
    `TransactionTasksModule` + `useTransactionTasks` against the existing
    `/api/deal-workflow/tasks` endpoint with `scope=mine` always, counts,
    filters, pagination and loading/empty/error/retry states.
  - Task-only/capability-only views never mount or request work queues,
    directory handoffs or deal handoff modules they are not granted; canonical
    commitment/transaction task links to inaccessible directories are hidden.
- Workspace navigation now includes My Work when any canonical personal My Work
  module is available, including capability-only/task-only operators.
- Live permission changes during bounded revalidation recompute available
  modules, unmount removed modules, select a valid fallback, and refresh the
  selected module's data (`accessSignature` keying + manual refresh).

### Verification

- Frontend: `npx tsc --noEmit --pretty false` passed; `npm run test:run`
  passed **108 files / 704 tests** (new auth lifecycle, API client stale 401,
  My Work selection/container, timeline href gating, Home canonical summary,
  workspace navigation, badge stale-scope tests included); `npm run build`
  passed (356 modules, dist size warning unchanged).
- Backend: targeted PostgreSQL regression selection passed **43 tests**
  (`test_phase5e_workspaces.py`, `test_phase5e_workspaces_db.py`,
  `test_phase5e_my_work_commitments_db.py`, `test_phase5e_deal_access_db.py`,
  `test_phase5e_home_seller_leads_db.py`, `test_phase5e_review_correction_db.py`,
  `test_phase5e_task_integrity_db.py`, `test_phase5b_commitments_db.py`,
  `test_phase5b_integrity_pass_db.py`).
- Focused Semgrep: new/changed frontend files 0 findings; changed backend files
  surfaced only the pre-existing generic asyncpg dynamic-SQL pattern at
  `commitments/service.py:2064` (fixed-literal SET fragments, unrelated to
  this change); no new findings.
- Playwright MCP (headed local browser, backend `PHASE5E_ENABLED=true` unless
  noted):
  - Administrator: Home requested `/api/commitments/summary` (not Calendar
    monthly commitments), displayed 2 open commitments; `/work` canonicalized
    to `/work?view=commitments` with all 7 modules; tab clicks produced
    `/work?view=deal_handoffs` and `/work?view=transaction_tasks`, fetch only
    selected module; back twice restored deal handoffs then commitments;
    deep link `/work?view=deal_handoffs&department=dispositions&box=queue`
    loaded shared queue offer and survived reload; mobile viewport (390px
    target) rendered horizontally scrollable module tabs with no page-level
    horizontal overflow.
  - Agent-only employee (`phase5e4.qa.agentonly`, temporary): Home had
    commitments card, no seller leads card; `/work` tabs only Commitments +
    Agent work queue; `/work?domain=agent` fetched only
    `/api/work/summary?domain=agent` and `/api/work/items?domain=agent...`;
    hidden `/work?view=buyer_work` fell back to commitments with no buyer
    request.
  - Seller-only employee (`phase5e4.qa.selleronly`, temporary): Home showed
    seller leads card + commitments; tabs Commitments, Seller work queue,
    Opportunity handoffs; requests only lead work queue + `/api/handoffs`,
    no agents/buyers/deal/tasks.
  - Buyer-only employee (`phase5e4.qa.buyeronly`, temporary): Home no seller
    leads card; tabs Commitments + Buyer work queue; `/work?view=buyer_work`
    fetched only buyer work summary/items, no leads/agents/handoffs/deal.
  - Multi-responsibility employee (`phase5e4.qa.multi`, temporary): all 7
    modules present; Home commitments showed Deal handoff immediate due today;
    transaction tasks and deal handoff modules loaded via canonical endpoints.
  - Manager (`phase4.qa.manager`): Home showed team oversight workspace
    shortcut but personal commitments were empty; My Work exposed only personal
    modules (Commitments, three work queues, Opportunity handoffs), no team
    commitment data mixed in.
  - Dispositions capability-only (`phase5.qa.dispowner`): Home showed
    Deal handoff commitment immediate due today, no leads card; My Work tabs
    only Commitments + Deal handoffs; canonical deep link
    `/work?view=deal_handoffs&department=dispositions&box=queue` displayed the
    shared queue offer with Claim action; no directory requests.
  - Transaction task-only (`phase5e4.qa.taskonly`, temporary + 1 due-today task
    + 1 immediate task): Home showed 2 open transaction task commitments
    (Due today 2) with no directory open links; My Work tabs only Commitments +
    Transaction tasks; task module requested scope=mine, showed Pending 2 /
    Due today 1 / Upcoming 1, filter URL updated to
    `?view=transaction_tasks&status=overdue` and empty state; no open-task
    directory links for task-only.
  - Training-restricted (`phase5.qa.training`): login and `/work` remained on
    `/training` with production features locked.
  - Isolated training (`admin` opening published exercise
    `9e8aa623-97aa-5053-9595-3668f54d2094` via SPA transition): training banner
    shown, workspace switcher hidden, zero `/api/workspaces/context` requests
    during the exercise; leaving the exercise restored the fresh production
    shell.
  - Live permission change: temporarily granted `phase5.qa.dispowner` prospect
    access; after 16.5s + focus, `/api/auth/me` and context revalidated and My
    Work tabs expanded to Commitments, Seller work queue, Opportunity handoffs,
    Deal handoffs with Pipeline nav; reverting and repeating revalidation
    removed those modules and nav without reload. QA access restored to 0.
  - Feature-disabled (`PHASE5E_ENABLED=false`): capability-only `/work`
    redirected to legacy Dashboard; admin saw legacy Dashboard (no operational
    Home/workspace switcher) and legacy My Work with Agents/Buyers/Seller
    Prospects tabs, Shared Inventory and handoffs; backend restored to
    `PHASE5E_ENABLED=true` afterward and `/work` returned to universal modules.
  - Temporary QA accounts/tasks were removed; `phase5.qa.dispowner` access
    restored; local testdb, `.env.test`, QA datasets, mocked integrations and
    running services preserved.

### Commits

Backend (`feat/phase5e-departmental-workspaces`, draft PR #118):
- `64763fcd3839a304aac930a9b95c6c21bf3e7aa4` - canonical personal
  commitments, capability-only My Work resolver access, backend regressions.
- Progress-record documentation commit follows on the same branch.

Frontend (`feat/phase5e-departmental-workspaces`, draft PR #119):
- `28c4ace757ef5d72efab229d13b6e5503bf09212` - auth refresh lifecycle and
  stale-401 guards, universal My Work composition/modules, canonical Home
  commitment summary, tests, screenshots.

### Limitations / deferred boundaries

- Deal deep-link expansion beyond existing supported destinations (for
  example opening a capability-only/task-only lead/deal destination) remains
  later-checkpoint scope (5E.6/5E.7); inaccessible directory links are hidden
  from capability-only/task-only presentation.
- Full acquisitions/dispositions/transaction-coordination workspace hub
  composition, dedicated `/work` task-completion actions, and Team Oversight
  remain assigned to later checkpoints.
- Bounded live profile/context revalidation still runs on focus/visibility
  (15s throttle) and a 60s interval plus manual refresh.
- No migrations were added (head remains 119); no production access,
  deployments, merges or real external communications occurred.

### CI evidence

- Backend head `89f2e08c1efca4cba803ed0755a00a641466bea6`: workflow run
  `52910473776` - `unit-tests` pass (2m7s), `test` pass (4m23s).
- Frontend head `28c4ace757ef5d72efab229d13b6e5503bf09212`: workflow run
  `52910481834` - `ci` pass (1m28s), Vercel pass, Vercel Preview Comments pass.
- Progress-record documentation commit follows on PR #118 and is verified on
  the same branch before completion.

### Thorough investigation follow-up (2026-12-31)

The Phase 5E.4 implementation was re-audited after the initial green CI
reported above. The audit found and corrected the following gaps:

1. **Auth profile refresh cancellation was generation-only.** `fetchMe` now
   uses an `AbortController` per request: session invalidation
   (`saveToken`/`removeToken`) aborts any in-flight profile refresh and a newer
   refresh aborts the superseded one, in addition to the existing
   token/generation/request-sequence/training-context guards. Added tests for
   abort on session invalidation and supersession. Also fixed the API client's
   AbortSignal-incompatibility fallback to rebuild headers for the current
   token so a retried request cannot pair stale headers with a new recorded
   response token.
2. **Live responsibility changes within an unchanged module set did not
   refresh module data.** `UniversalWorkContainer` now forwards the bounded
   workspace revalidation timestamp (`lastSucceededAt`) as a refresh signal to
   the mounted module (commitments, work queues, both handoff inboxes,
   transaction tasks). Hooks/containers refresh on that signal without
   remounting or losing filters. `Refresh access` now refreshes `/api/auth/me`
   before revalidating the workspace context, and skips stale-scope
   revalidation when the profile scope changed (the hook's scope effect loads
   the new scope).
3. **Stale responses in shared handoff/work-queue modules.** Added
   request-sequence and session-scope guards (token/profile/role/org/
   capabilities/training via `workspaceContextScopeKey`) to
   `useDealHandoffInbox`, `HandoffInbox`, and `WorkContainer` summary/list
   loaders, plus scope-change reset and refresh-signal handling. This prevents
   a delayed response from a prior session/permission scope (or rapid filter
   change) from overwriting current data. Added
   `useDealHandoffInbox.session.test.ts` and expanded `Work` container tests.
4. **Same-module URL filter changes were ignored.** `CommitmentsModule` and
   `TransactionTasksModule` now sync local filter state when the wouter search
   prop changes externally (deep links/history), while still using
   replaceState for local filter changes so in-progress filters are not
   clobbered. Added regression test for external
   `?view=commitments&status=overdue&page=2` navigation.
5. **Filter and error-state completeness.** Added Acquisitions to the
   transaction task department filter, relationship check-in/parked review to
   the commitment type filter, explicit Retry on departmental handoff inbox
   errors, and accurate partial-failure empty-state copy on Home and My Work
   commitments. Universal same-module canonicalization effect now depends on
   search changes.

Verification for this follow-up:
- Frontend: `npx tsc --noEmit --pretty false` pass; `npm run test:run`
  **109 files / 710 tests** pass; `npm run build` pass; focused Semgrep 0
  findings (one pre-existing JSX parse warning for `&status=` in an href
  string).
- Browser (Playwright MCP headed, local stack): `phase5.qa.dispowner` My Work
  commitments showed the pending deal handoff; inserting a temporary pending
  transaction task assigned to the operator, waiting 16.5s and dispatching
  window focus caused `/api/auth/me` + `/api/workspaces/context` revalidation
  and the mounted commitments module re-fetched and displayed
  `Due today Â· Transaction task Â· Task: Investigation live responsibility task`
  without reload; deleting the task and repeating revalidation removed it.
  Clicking `Refresh access` issued `/api/auth/me`,
  `/api/workspaces/context` and `/api/commitments?status=open&page=1&per_page=25`.
  Temporary task removed; QA datasets preserved.
- Frontend commit `8423bcc11975ec7f3b71a86b77b6f1990cdef876`; progress-record
  documentation commit follows on the same branch.

---

## Phase 5E.5 Acquisitions workspace and bounded 5E.4 corrections (2026-12-31)

### Baseline

- Backend branch `feat/phase5e-departmental-workspaces`, draft PR #118, started
  from reviewed head `0c79ed3bb632bc02e7960b243724d8382a4cf3bf`.
- Frontend branch `feat/phase5e-departmental-workspaces`, draft PR #119, started
  from reviewed head `8423bcc11975ec7f3b71a86b77b6f1990cdef876`.
- Migration head 119 (no new migrations). Local dev stack preserved with
  `APP_ENV=test`, `DOTENV_FILE=.env.test`, `PHASE4_ENABLED=true`,
  `PHASE5D_ENABLED=true`, `PHASE5E_ENABLED=true`, mocked integrations.

### Bounded Phase 5E.4 corrections and dispositions

1. **Assignment execution commitment authorization - confirmed and fixed.**
   `commitments/service.py` selected agreement responsibility with raw
   `COALESCE(dr.operator_id, tcr.operator_id)` from `deal_responsibilities`,
   which let revoked-capability and inactive operators keep receiving
   assignment execution commitments and could fall back to an ineligible TC
   owner. The collector now resolves responsibility with the same live
   departmental-eligibility rule used by task ownership
   (`deals.ownership.live_department_owner_sql`): current disposition owner
   must be active/in-organization/training-valid with live
   `can_manage_dispositions` (or admin), with a live-eligible TC fallback
   (`can_coordinate_transactions`); no new responsibility rows are invented,
   no per-deal queries were added, and `deal_responsibility_history` records
   are untouched. Commitments list and summary now evaluate buyer-detail
   visibility per deal in batched canonical deal-context queries (live
   `resolve_deal_scope` + `permissions_for_scope`) and strip buyer detail keys
   from nested evidence/metadata for restricted viewers (for example a
   manager without buyer/disposition authority). Task-only participants retain
   only explicit task commitments; manager oversight of a direct report does
   not grant assignment responsibility.
   Regression file: `test_phase5e_4_corrections_db.py` covering capability
   revocation, inactive owner, responsibility transfer with historical row
   preservation, eligible TC fallback and precedence, task-only participation,
   restricted/admin/manager buyer visibility in list + summary preview/evidence/
   metadata.
2. **Feature-flag compatibility - confirmed and fixed.** The Phase 5E.4
   all-domain/deal-only commitment expansion (`include_deal_only`) ran in both
   list and summary regardless of `PHASE5E_ENABLED`. Both paths now gate that
   widened reachability on `phase5e_enabled()`, while preserving legitimate
   Phase 5D behavior: users with existing domain access (for example prospect
   access through the lead source) still receive authorized deal commitments
   with the flag off. Added direct API regressions for list and summary in both
   flag states, including capability-only versus domain-authorized users.
3. **Session-aware unauthorized responses - confirmed and fixed.**
   The frontend API client associated responses only with the issuing token,
   so a delayed 401 from a superseded session could log out a newer session
   when the token string was reused after logout/login. `lib/auth.ts` now
   exposes the existing monotonic `getSessionGeneration()`; `api/client.ts`
   records both token and generation per response and only logs out for a
   current-session 401. Genuine current-session 401 logout behavior is
   preserved. Added focused `client.session.test.ts` regression for same-token
   logout/login; no authentication redesign.

### Phase 5E.5 Acquisitions workspace implementation

- Reused existing server workspace resolver/modules and canonical endpoints
  (no parallel sources of truth, no new backend endpoints or migrations).
  Backend catalog/resolver already gates direct-to-agent, direct-to-seller,
  handoffs, offers, contracts, release and training isolation; 5E.5 applies
  those authorized modules in the frontend.
- Added `lib/acquisitions.ts`, `AcquisitionsWorkspaceContainer`,
  `AcquisitionsWorkspacePresenter`, and wired `/workspaces/acquisitions` in
  `WorkspaceHubRoute`. Direct-to-Agent and Direct-to-Seller are independent
  URL-backed tracks (`?track=agent|seller`), canonicalized to an authorized
  default (including rejecting unauthorized track params). Each track renders
  only server-authorized modules with URL-backed canonical destinations
  (`/agents?owner=mine`, `/leads?view=list&opportunity_owner=mine`,
  `/work?view=acquisition_handoffs&scope=...`, `/deals?scope=mine&
  responsibility=acquisitions`), plus its authorized personal work queue.
  Personal operational scope is separated from managerial/company oversight
  links derived only from the authorized `team_oversight` workspace.
- URL-backed filter hook (`useUrlFilters`) powers `?track=`, Leads
  (`view`, `stage`, `source`, `opportunity_owner`, `search`), Agents
  (`owner`, `relationship`, `acquisition`, `market`, preserving `?agent=`) and
  Deals (`stage`, `scope`, `responsibility`) with deep links, direct reloads,
  history push, popstate restore and unrelated-param preservation. Leads list
  hydrates filters and requests the canonical `/api/leads` params; Agents
  owner filter requests `/api/agents?...&owner=mine`; Deals requests
  `/api/deals?...&scope=mine&responsibility=acquisitions`.
- Agent-only acquisition representatives can open the release module: `/deals`
  route now admits `PHASE4`-enabled agent access when prospect/buyer access is
  absent, and buyer-search requests are skipped when the viewer lacks buyer
  access. Unauthorized modules are neither rendered nor fetched (route guards
  and server-resolved modules).
- Phase 5E-disabled compatibility preserved: with `PHASE5E_ENABLED=false`,
  `/api/workspaces/context` returns `{enabled:false, ...}`, `/workspaces/*`
  redirects to Dashboard, legacy navigation renders, and canonical Leads URL
  filters still work.

### Verification

- Backend local targeted PostgreSQL selection: **51 passed**
  (`test_phase5e_4_corrections_db.py`, `test_phase5e_deal_access_db.py`,
  `test_phase5e_my_work_commitments_db.py`, `test_phase5e_workspaces.py`,
  `test_phase5e_workspaces_db.py`, `test_phase5e_review_correction_db.py`,
  `test_phase5e_home_seller_leads_db.py`, `test_phase5e_task_integrity_db.py`,
  `test_phase5d_cross_system_db.py`, `test_phase5d_final_integrity_db.py`,
  `test_phase5d_responsibilities_db.py`, `test_phase5d_release_db.py`).
  Environment note: local `testdb` had recorded migration 119 but a stale
  `deal_events_event_type_check` constraint missing migration-118 event types;
  restored the intended migration-118 constraint on the local testdb before
  rerunning (no migration file changes).
- Frontend: `npx tsc --noEmit --pretty false` passed; `npm run test:run`
  **113 files / 726 tests passed** (new acquisition track/module, URL filter,
  Leads deep-link, presenter/container, session tests); `npm run build`
  passed.
- Focused Semgrep: new/changed backend corrections and frontend 5E.5 files
  0 findings except the pre-existing generic dynamic-SQL warning at
  `commitments/service.py` (unchanged shape involving fixed fragments).
  Semgrep MCP hit a Windows cp1252 decode error on `api/client.ts` and
  `WorkspaceHubRoute.tsx`; local Semgrep CLI (`p/owasp-top-ten`) scanned both
  with 0 findings.
- Playwright MCP (headed local browser, `PHASE5E_ENABLED=true` unless noted;
  temporary QA accounts created with `phase5e5.qa.*` and removed afterward):
  - Agent-only employee: `/workspaces/acquisitions` canonicalized to
    `?track=agent` with only Direct to Agent + offers/contracts/release; no
    seller/handoffs modules; workspace context/module hub made no
    leads/agents/deals requests. `/agents?owner=mine` loaded with `owner=mine`
    and requested `/api/agents?...&owner=mine` with no `/api/leads`;
    `/deals?scope=mine&responsibility=acquisitions` opened with both filters
    selected and no buyer-search request.
  - Seller-only employee: only Direct to Seller track with handoffs/offers/
    contracts/release, seller work queue and seller directory link; no agent
    module. Deep link `/leads?view=list&opportunity_owner=mine&stage=Under
    Contract` requested canonical filters, survived reload, changed to
    `opportunity_owner=unassigned` with URL update, and browser Back restored
    the prior URL/state; stage search param remained in URL.
  - Appointment setter (seller + draft offers, no official offers): seller
    track showed offers but not contracts; no agent track.
  - Full-cycle representative (both domains + offer capabilities): both track
    tabs rendered; clicking Direct to Seller updated URL to `?track=seller`
    and switched module hrefs; browser Back restored `?track=agent`; reload
    preserved it.
  - Multi-responsibility employee: both acquisition tracks plus independent
    Dispositions workspace switcher; switching to `/workspaces/dispositions`
    preserved personal scope; Leads and Agents deep links hydrated correctly.
  - Manager: acquisitions workspace showed Personal operational scope and a
    separate Managerial oversight section with only authorized team oversight
    links; personal module links remained mine-scoped.
  - Administrator: both tracks, post-login redirect preserved, separate
    Company oversight section and full workspace switcher.
  - Restricted account (no domain access): direct `/workspaces/acquisitions`
    redirected to Dashboard with no acquisition hub and zero leads/agents/deals
    requests.
  - Training-isolated account: login and workspace route remained on
    `/training` with production features locked and zero leads/agents/deals
    requests.
  - Live capability changes: revoking agent access + offer capabilities
    immediately removed the acquisitions workspace/direct workspace route
    (redirect Dashboard) and blocked `/agents` with zero `/api/agents`
    requests; revoking `can_send_official_offers` removed Contracts from the
    seller track while Offers remained.
  - Feature-disabled (`PHASE5E_ENABLED=false`): context returned
    `enabled:false`, Dashboard had no Workspaces navigation, workspace route
    redirected to Dashboard, and `/leads?view=list&opportunity_owner=mine`
    remained usable with URL filters. Backend restored to
    `PHASE5E_ENABLED=true` afterward.
  - Screenshots recorded under `.kilo/screenshots/phase5e5-*.png`:
    acquisitions (agentonly, selleronly, setter, fullcycle-seller, multi,
    manager, admin), agents-agentonly-filter, deals-agentonly-release,
    leads-selleronly-filter, live-capability-seller, restricted-dashboard,
    training-isolated, flag-disabled-dashboard, flag-disabled-leads.
  - Temporary accounts removed; QA datasets, `.env.test`, local testdb,
    mocked integrations and running dev services preserved.

### Commits

- Backend `feat/phase5e-departmental-workspaces` (PR #118):
  - `d4137b1ea079d015d9ed8ae32dd0822df1cadf89` - bounded Phase 5E.4
    commitment authorization, flag gating, buyer redaction corrections and
    regressions.
- Frontend `feat/phase5e-departmental-workspaces` (PR #119):
  - `d67faad` - session-generation-aware stale 401 correction and regression.
  - `517858356f5c801391bc7960f428a547d881fee2` - Phase 5E.5 Acquisitions
    workspace, URL-backed filters, route/request gating and tests.
- Progress-record documentation commit follows on the same branches and is
  verified before completion.

### CI evidence

- Backend head `d4137b1ea079d015d9ed8ae32dd0822df1cadf89`: workflow run
  `52916776644` (https://github.com/korybecker/DBA-Systems-Backend/actions/runs/52916776644)
  - `unit-tests` pass (2m25s; 1203 passed, 258 skipped);
    `test` pass (4m29s; mandatory PostgreSQL integration gate executed 247,
    passed 247, 0 failures, 0 skipped/forbidden skips; 1459 passed, 2 skipped;
    bootstrap verified migrations=119 head=119).
- Frontend head `517858356f5c801391bc7960f428a547d881fee2`: workflow run
  `52916776016` (https://github.com/korybecker/DBA-Systems-Frontend/actions/runs/52916776016)
  - `ci` pass (1m36s), Vercel pass, Vercel Preview Comments pass.

### Limitations / deferred boundaries

- Dispositions and Transaction Coordination workspace hubs, full deal-context
 /detail surfaces and financial/receipt workflows remain 5E.6-5E.8 scope.
- Agent/Leads URL filters cover the workspace operational filters; legacy
  secondary filters remain local state.
- Acquisitions track links rely on existing canonical pages and modals; no
  new offer/contract/release endpoints or migrations were added.
- Live permission changes were verified by reload/route guard/context
  revalidation; existing bounded background revalidation remains as built in
  5E.4.
- No merge, deploy, production access, or real external communications
  occurred; stopping after 5E.5 for independent review.

---

## Phase 5E.6 — Authorized Deal Context and Dispositions Workspace (plus bounded 5E.5 integrity corrections)

### Findings corrected

1. **Canonical acquisition directory filtering (5E.5 review finding).**
   - The Acquisition Direct-to-Seller workspace link previously used
     `/leads?view=list&opportunity_owner=mine`, which only matched explicit
     `leads.opportunity_owner_operator_id` and bypassed the canonical effective
     acquisition owner resolver.
   - Direct-to-Seller directory and offers/contracts links now use
     `/leads?view=list&personal_seller=true`. The canonical `personal_seller`
     projection filters `COALESCE(buyer_intent,0)=0`, `agent_id IS NULL`, and
     `acquisition_owner_sql(...) = caller` before counts/pagination; it retains
     explicit opportunity ownership, Direct-to-Seller assigned-representative
     fallback only when no agent relationship exists, and suppresses fallback
     when durable management reassignment is required. Agent-associated
     opportunities and buyer-intent rows are excluded from the seller track.
   - The global Leads directory and its `opportunity_owner=mine` filter keep
     their original explicit-ownership semantics; only the workspace link opts
     into the canonical seller projection. Leads UI shows an explicit
     Direct-to-Seller filter badge with Clear, and changing the global
     opportunity-owner filter clears the seller projection.
   - Direct-to-Agent remains the canonical `/agents?owner=mine` relationship
     owner directory.

2. **Feature-gated Deals route authorization (5.5 review finding).**
   - `/deals` previously admitted `canAccessAgents` unconditionally after the
     5E.5 widening. A dedicated `DealsRoute` guard now:
     - waits for canonical workspace context and renders explicit loading and
       recoverable error states;
     - when Phase 5E is disabled/unavailable, restores legacy
       `canAccessProspects || canAccessBuyers` admission (agent-only denied);
     - when Phase 5E is enabled, admits legacy prospect/buyer access plus
       authoritative server-resolved deal modules (`acquisitions.release`,
       disposition deals/financials/handoffs/marketing/assignment agreements,
       TC handoffs/tasks/deals/closing readiness, team deal handoffs/corrections,
       and personal deal handoffs) without widening `/leads`, `/agents`, or
       `/buyers` directory gates.
   - Denied users are redirected before `Deals`/browse components mount, so no
     `/api/deals` requests are issued.

3. **Deal-page request and URL lifecycle (5.5 review finding).**
   - Extracted shared `useDealDetail` plus list guards with AbortController,
     request-sequence and live `workspaceContextScopeKey` guards covering deal
     list, deal detail, buyer options and operators. Stale filter responses,
     previous selected-deal responses and prior-session responses are ignored.
   - Rapid filter/scope changes reset page before fetching and never issue a
     stale page request; live scope changes cancel in-flight detail/mutation
     requests, clear stale restricted detail, and revalidate against live
     permissions. Buyer options are cleared immediately when buyer directory
     access is revoked and re-fetched only if still authorized.
   - `useUrlFilters` now synchronizes with wouter's canonical location store
     (pushState/replaceState/popstate), preserving unrelated query parameters
     and supporting same-route query navigation, direct loads and back/forward.
   - Deal scope options mirror backend authorization exactly: employees
     `mine`; managers `mine` + `team`; administrators `mine` + `company`
     (admin `scope=team` remains rejected by backend). Removing the `lead`
     query param clears the selected detail; same-deal focus identity is
     retained through refresh/back/forward.

4. **Canonical marketing permission alignment.**
   - `DealPermission` now computes `can_view_marketing`,
     `can_prepare_marketing` and `can_approve_marketing` using the same
     disposition-participant / manager-in-scope model as
     `deal_workflow/marketing_access.py`, keeping marketing view authority
     independent from approve, buyer-directory, financial, assignment and
     correction authority.

### Implemented (Phase 5E.6)

- **Authorized deal context** (`/leads/:id` deal-only routing):
  - `LeadRoute` keeps ordinary `LeadDetail` immediately available for
    authorized prospect users. Deal-only users with authoritative deal modules
    are routed to `AuthorizedDealContextContainer`, which loads only
    `/api/deals/by-lead/:lead_id` via the reusable `useAuthorizedDealContext`
    / `useDealDetail` boundary. It never requests `/api/leads/:id` or
    `/api/deals/buyers` unless separately authorized.
  - Explicit, distinguishable loading, forbidden (403), not-found/unavailable
    (404), disabled (deal/Phase 5D workflow not enabled), retryable error and
    linked-deal mismatch states are rendered.
  - Reuses canonical `DealsPresenter` and existing fields/workflow components
    in context mode (no list chrome, no back button, refresh detail). Only
    authorized sections/actions render; read-only lifecycle for
    capability-only readers without write/correction authority; explicit
    Restricted values/badges for acquisition price, disposition financials and
    buyer data; receipts ledger restricted/card when unauthorized; buyer
    engagement/email replies replaced by explicit restricted notice; marketing
    panel mounted only when `can_view_marketing` (no hidden 403 request).
  - Linked `deal`, `task`, `dealHandoff` and `handoff` query identity is
    preserved across navigation, reload, browser back/forward and same-route
    query updates. Task panel highlights the linked task and shows explicit
    unavailable state; workflow panel shows linked handoff identity/unavailable
    state; mismatched deal id shows explicit warning instead of another deal.
  - Marketing, assignment lifecycle and task panels continue to use existing
    canonical endpoints/permissions; assignment execution/dispatch, marketing
    prepare/approve, correction and financial authority are independent.
  - Preserves live revocation: window-focus auth/context revalidation changes
    scope, clears/revalidates detail and buyer options, and updates redaction
    in place while the deal remains open. Training isolation and
    feature-disabled compatibility are preserved.

- **Dispositions workspace** (`/workspaces/dispositions`):
  - New `DispositionsWorkspaceContainer` / `DispositionsWorkspacePresenter`
    composes only server-authorized module descriptors and personal modules.
  - Personal operational scope links canonical surfaces: disposition deals
    (`/deals?scope=mine&responsibility=dispositions`), deal financials
    (`/deals?scope=mine`), disposition handoffs
    (`/work?view=deal_handoffs&department=dispositions`), authorized buyer
    directory (`/buyers`), buyer work queue (`/work?domain=buyer`), buyer
    marketing and assignment agreement preparation inside authorized deals.
  - Manager/company oversight is rendered separately only when the server
    grants the team oversight workspace modules (workload, attention, deal
    handoffs, deal corrections, etc.); unauthorized modules are absent from
    props and never rendered. No data-module API requests are made by the hub.
  - Future 5E.7 can reuse the `useAuthorizedDealContext` / `DealContext`
    boundaries without adding parallel ownership/agreement/financial systems.

- No database migrations were added; migration head remains 119. Existing
  canonical workflow services/endpoints are reused unchanged except the
  additive marketing permission fields.

### Verification

- Backend local targeted PostgreSQL selection: **63 passed**
  (`test_phase5e_workspaces.py`, `test_phase5e_workspaces_db.py`,
  `test_phase5e_my_work_commitments_db.py`, `test_phase5e_deal_access_db.py`,
  `test_phase5e_home_seller_leads_db.py`,
  `test_phase5e_review_correction_db.py`, `test_phase5e_task_integrity_db.py`,
  `test_phase5d_marketing_db.py`, `test_phase5d_r2_marketing_auth_db.py`,
  `test_phase5d_release_db.py`, `test_phase5d_responsibilities_db.py`,
  `test_phase5d_cross_system_db.py`, `test_phase5d_final_integrity_db.py`,
  `test_phase5b_commitments_db.py`, `test_phase5b_integrity_pass_db.py`).
  Added regressions: canonical seller projection excludes agent-associated
  explicit-owner rows while global directory stays unchanged; financial,
  correction-manager (view marketing true but prepare/approve false), buyer
  and task redaction boundaries assert marketing permission flags.
- Frontend: `npx tsc --noEmit --pretty false` passed; `npm run test:run`
  **120 files / 756 tests passed** (new tests: route guards for both flag
  states, same-route URL filter sync, canonical seller links, deal lifecycle
  stale response/session/scope/buyer revocation, scope option visibility,
  authorized deal-context states and restricted/read-only presentation,
  linked task/handoff focus, Dispositions workspace presenter); `npm run
  build` passed.
- Focused Semgrep CLI (`p/owasp-top-ten`) on 25 changed/new production files:
  0 findings, 0 parse errors (Semgrep MCP remaining Windows cp1252 decode
  limitation; replaced raw JSX ampersands with expression strings in the
  touched presenter).
- Playwright MCP (headed local browser, mocked integrations, temporary
  `phase5e6.qa.*` accounts/data created and removed afterward):
  - Seller-only: acquisitions seller link pointed to
    `/leads?view=list&personal_seller=true`; API returned only explicit +
    DTS fallback QA leads (excluded reassigned, agent-associated, buyer-intent);
    global `/leads?opportunity_owner=mine` returned explicit + agent + buyer
    rows, confirming global semantics unchanged.
  - Dual-domain: both acquisition tracks; seller projection returned only
    dual seller lead (excluded agent-associated); global owner filter returned
    both; `/agents?owner=mine` returned the dual-owned agent. Seller-only direct
    `/agents` access remains denied by domain gates.
  - Agent-only: acquisitions showed only agent track; `/deals` admitted when
    5E enabled with `/api/deals` and no buyer/leads requests.
  - Buyer-only: Dispositions hub showed deals + buyer relationships + buyer
    work queue; `/deals` loaded with `/api/deals/buyers` 200 and no leads;
    uninvolved deal detail returned 403.
  - Dispositions owner (`phase5.qa.dispowner`, no prospect/buyer directory
    access): hub showed deals/handoffs/marketing/assignment/financials modules
    and no buyer directory; handoffs link loaded
    `/work?view=deal_handoffs&department=dispositions` with
    `/api/deal-workflow/handoffs?...department=dispositions` 200; deal deep
    link `/leads/phase5-qa-lead-deal5d?deal=phase5-qa-deal-5d-1&task=phase5-qa-task-closing-pending&dealHandoff=phase5-qa-deal-handoff-accepted`
    rendered Deal context with linked task/handoff identity, marketing/assignment
    panels, no `/api/leads/:id` and no `/api/deals/buyers`; webhook/mocked
    marketing/assignment integration only read/authorization checked, no real
    dispatch performed. Same-route `history.pushState` changed linked task
    focus, browser Back restored prior focus/handoff, reload preserved identity.
  - Financial-only: `can_view_disposition_financials=true`,
    `can_view_buyer_details=false`, `can_view_marketing=false`,
    `can_correct=false`; hub only Deal financials module; read-only lifecycle,
    receipts visible read-only without add action, buyer section restricted,
    no marketing panel/request; task focus rendered; no lead/buyer requests.
  - Correction-only manager: `can_correct=true`, financial/buyer/marketing
    false; team oversight modules included deal corrections/handoffs;
    deal deep link rendered correction controls/save, buyer/receipts restricted,
    no marketing request, no lead/buyer requests; forbidden direct link for an
    unrelated deal returned 403 and rendered explicit forbidden state.
  - Marketing prepare vs approve: prepare-only showed
    `can_prepare_marketing=true`, `can_approve_marketing=false`, marketing
    overview 200, prepare controls present and zero approve buttons;
    approve-only showed the inverse with no prepare controls. Both had buyer
    details false and buyer directory 403.
  - Assignment authority distinction: owner had
    `can_dispatch_assignment=true`, `can_execute_assignment=true`; marketing
    roles had both false; TC owner had assignment read access without buyer
    directory (403) and executed-deal permissions shown read-only; no dispatch
    was performed.
  - Manager (`phase5.qa.dmgr`): Dispositions hub separated Personal operational
    scope from Managerial oversight links; `/deals` scope options were
    `mine,team`; API `scope=team` 200 and `scope=company` 403.
  - Administrator: hub separated personal modules from Company oversight;
    `/deals` scope options `mine,company` (no team option); API
    `scope=team` 403 and `scope=company` 200. CSRF/authorization checked via
    actual response bodies.
  - Restricted account: direct `/deals`, `/leads/:id?deal=...`, `/leads`,
    `/workspaces/dispositions` all redirected to `/dashboard` with zero
    `/api/deals` or `/api/leads` requests.
  - Training-isolated account: login and direct `/deals`, deal deep link,
    dispositions workspace remained on `/training` with zero deal/lead/context
    requests.
  - Rapid filters/URL/history: `/deals?scope=company&unrelated=keep` with a
    delayed stage request then immediate stage change produced only final
    closed-stage state, URL `...&stage=closed`, retained `unrelated=keep`,
    browser Back restored `stage=buyer_interest`; scope/responsibility filters
    remained synchronized.
  - Live revocation while deal open: revoked
    `can_view_deal_financials` for the financial-only account; window focus
    triggered `/api/auth/me` 200 and revalidated
    `/api/deals/by-lead/...` 200 with `can_view_disposition_financials=false`;
    receipts switched from ledger to explicit restricted card, lifecycle
    stayed read-only, linked task identity preserved; restored afterward.
  - Phase 5E-disabled (`PHASE5E_ENABLED=false`): context returned
    `enabled:false`; agent-only `/deals` redirected to Dashboard with zero
    `/api/deals` requests; financial-only `/deals` and `/leads/:id` redirected
    with zero deal/lead requests; legacy seller prospect `/deals` loaded (200)
    and `/leads?view=list&personal_seller=true` still returned canonical
    explicit + fallback rows. Backend restored to `PHASE5E_ENABLED=true`.
  - Temporary QA accounts/data removed; QA datasets (`phase5-qa-deal-5d-1`,
    `phase5.qa.dispowner`, etc.), `.env.test`, local testdb, mocked
    integrations and running dev services preserved.

### Commits

- Backend `feat/phase5e-departmental-workspaces` (PR #118):
  - `edf76bfd609df8c4b204f9bb7ac839cd98b5cb3b` — canonical seller directory
    filtering, marketing permission alignment and backend regressions.
- Frontend `feat/phase5e-departmental-workspaces` (PR #119):
  - `88bda8aa7cbf4b967edc309b3d0538905f500181` — bounded 5E.5 corrections and
    Phase 5E.6 authorized deal context, Dispositions workspace, lifecycle/route
    guards and tests.
- Progress-record documentation commit follows on the backend branch and is
  verified before completion.

### CI evidence

- Backend implementation head
  `edf76bfd609df8c4b204f9bb7ac839cd98b5cb3b`: workflow run `52987097162`
  (https://github.com/korybecker/DBA-Systems-Backend/actions/runs/52987097162)
  — `unit-tests` passed (2m1s); mandatory PostgreSQL `test` passed (3m57s)
  with fresh bootstrap + 110→head upgrade and complete PostgreSQL suite.
- Frontend implementation head
  `88bda8aa7cbf4b967edc309b3d0538905f500181`: workflow run `52987090426`
  (https://github.com/korybecker/DBA-Systems-Frontend/actions/runs/52987090426)
  — `ci` passed (1m21s: typecheck, unit tests, build).

### Material remaining limitations / deferred boundaries

- Transaction Coordination workspace hub, closing/commitment workspace
  composition and any broader TC deal workspace remain 5E.7 scope; only the
  reusable authorized deal-context boundary was prepared.
- Dispositions hub composes canonical authorized links and server module
  descriptors; full tables/queues remain on their canonical pages (Deals,
  Buyers, My Work handoff inbox) rather than being duplicated in the hub.
- Deal-context marketing/assignment/task actions reuse existing canonical
  endpoints; browser verification exercised authorization, read-only/restricted
  states and mocked integrations only. No real dispatch, external
  communication, deployment or production access occurred.
- Existing known drift (e.g. duplicated client 401/problem helpers) was not
  widened; no repository-wide refactor was attempted.
- Stopping after 5E.6 for independent review; 5E.7+ not started.

## Phase 5E.7 — Transaction Coordination workspace and bounded 5E.6 integrity corrections

### Starting point and environment verification (2026-12-31 laptop)

- Fast-forwarded both repositories on `feat/phase5e-departmental-workspaces`
  to the approved remote PR heads:
  - Backend PR #118: `4326f55a6321b1d4195fd9247636b9962e97d4e2`.
  - Frontend PR #119: `88bda8aa7cbf4b967edc309b3d0538905f500181`.
- Verified the local Windows environment without assuming desktop paths or
  modifying `.env.test`:
  - Python virtual environment present; application requirements aligned to
    `requirements.txt` pins (installed missing/mismatched app pins only).
  - Frontend `node_modules` present and dependency tree valid.
  - PostgreSQL 18 test container `dba_postgres_test` healthy; migration head
    confirmed at **119** via `_migrations`; no schema change or migration was
    added or needed.
  - Feature flags verified in the running test configuration; development
    backend restarted with the current code and `PHASE5E_ENABLED=true` for
    browser verification, then restored. Existing frontend dev server, QA
    datasets, mocked integrations and laptop `.env.test` were preserved.
  - Semgrep 1.190.0 available (`.kilo-tools`); headed Playwright available via
    the cached `playwright` package with installed Microsoft Edge.
- No material unresolved business decision required clarification; the
  approved specification was implementable as written.

### Findings and dispositions

1. **Live deal responsibility revalidation (5E.6 correction).**
   - Finding: deal list/detail hooks only revalidated on
     `workspaceContextScopeKey` changes. Individual departmental responsibility
     transfers, collaborator removal, task reassignment, manager reporting-line
     changes and revocation while a deal remained open did not change that key
     or available capability modules, so already-mounted deal lists, authorized
     deal context and nested release/task/marketing/assignment panels could
     remain stale.
   - Disposition: added the bounded `useWorkspaceRevalidationTick` mechanism
     (`frontend/src/hooks/useWorkspaceRevalidation.ts`) driven by the existing
     authoritative workspace-context success signal (`lastSucceededAt`, the
     same bounded signal used by Universal My Work), with scope-transition
     baseline suppression to avoid duplicate boot fetches. Wired it into
     `useDealDetail`, `useDeals`, `useDealWorkflow`,
     `useDealTransactionTasks`, `useDealMarketing`,
     `useDealAssignmentDisposition`, `LeadDealWorkflowPanel` and
     `DealWorkflowPanel` focus resolution. Each mounted surface refetches once
     per successful context revalidation; stale list/detail/action responses
     are sequence-guarded; 401/403/404 responses clear restricted detail,
     workflows, tasks, marketing and assignment data. No request storms or
     duplicate per-surface fetches were observed (asserted in hook tests and
     browser network checks).
   - Tests: `useDealLiveRevalidation.test.tsx`,
     `useDealWorkflowHooks.isolation.test.tsx`, backend closing/access
     regressions, and live headed browser checks for responsibility transfer,
     collaborator removal, task reassignment, manager reporting-line change and
     revocation while open.

2. **Deal mutation lifecycle isolation (5E.6 correction).**
   - Finding: `useDealDetail` guarded mutation replies by a mutation sequence
     and scope only. `loadDetail` (selection change, reopen, refresh) and
     `clearDetail` did not invalidate pending mutation ownership, so delayed
     errors/success text/saving state could leak across A → B or A → B → A,
     and a stale successful returned detail could overwrite a fresher/reopened
     selection; clear also left loading ownership intact. Shared deal workflow
     hooks had the same stale action/refresh exposure.
   - Disposition: added a selection/refresh epoch plus sequence/scope guards in
     `useDealDetail`; every load, clear, reopen, scope/logout-login and
     permission change now invalidates mutation UI ownership (loading, error,
     success, returned detail). Server mutation requests are never aborted,
     cancelled or discarded; a delayed successful response that is stale never
     writes its payload or notice but triggers authoritative reconciliation
     (reload current deal detail when the same deal/scope is mounted, and list
     `onChanged`), while stale failures are ignored. Applied the same
     deal/lead/scope/epoch guards, transient-UI clearing, revoked-data clearing
     and durable-success reconciliation to `useDealWorkflow`,
     `useDealTransactionTasks`, `useDealMarketing` and
     `useDealAssignmentDisposition`.
   - Tests: `useDealMutationIsolation.test.tsx` (A → B delayed failure,
     A → B → A delayed success, clear/reopen success and failure, concurrent
     refresh, logout/login, permission/scope change) and
     `useDealWorkflowHooks.isolation.test.tsx` (shared hooks delayed success
     and failure after selection switch, live revalidation during action).

3. **Independent closing capability defect found during 5E.7 verification.**
   - Finding: a closing-only operator holding a raw transaction-coordination
     responsibility (no `can_coordinate_transactions`) could still create a
     transaction-coordination handoff because handoff creation accepted
     `holds_department` without the department operational capability.
   - Disposition: `deal_workflow/service.py` now requires
     `holds_department and can_operate` for that branch. Management/admin and
     authorized department paths are unchanged. Regression asserts closing-only
     cannot create coordination handoffs or complete coordination tasks,
     receives field/receipt/buyer redaction, can read closing readiness, and
     that mismatched task deep links return 404 without crossing deals.
   - Tests: `test_closing_only_capability_workspace_contract` and
     `test_closing_only_capability_deal_readiness_and_task_restrictions`.

### Phase 5E.7 implementation details

- **Transaction Coordination workspace hub**
  - Added `lib/transactionCoordination.ts`,
    `TransactionCoordinationWorkspaceContainer.tsx` and
    `TransactionCoordinationWorkspacePresenter.tsx`, routed by
    `WorkspaceHubRoute.tsx`.
  - Exposes only server-authorized canonical modules: Coordination handoffs,
    Transaction tasks, Coordination deals, Closing readiness, plus the
    authorized personal deal-handoff queue; remaps links to the
    `transaction_coordination` department and canonical `/work` and `/deals`
    URLs.
  - Keeps personal operational scope separate from manager/company oversight
    (`team_oversight`/company workspace modules are rendered in a distinct
    oversight section only when authorized). Task-only participants see only
    Transaction tasks; closing-only sees only Coordination deals and Closing
    readiness; capability-only coordinators need no prospect/agent/buyer
    directory access.
  - The hub composes canonical links only; no record-management tables are
    duplicated and the hub issues no module data requests.
- **Canonical deep links and link gating**
  - `commitmentTargetHref` accepts an explicit deal-context permission from
    the authorized workspace context, allowing authorized task/handoff deep
    links (`/leads/:id?deal=...&task=...`, `/leads/:id?dealHandoff=...`) and
    `/deals` links for capability/task-only users without directory access,
    while still withholding plain lead/prospect links. Wired through
    Universal My Work commitments, personal task module Open links and
    Operational Home commitments.
  - On the prospect-capable Lead Detail route, `LeadDetail` parses deal/task/
    handoff query parameters and `LeadDealWorkflowPanel` validates the resolved
    canonical deal. Matching targets pass focus through to the existing
    release/task panels; mismatched deal, missing/deleted deal, revoked access
    or stale targets render explicit unavailable/mismatch states and never
    render unrelated deal detail or misleading workflow actions.
  - `DealWorkflowPanel` resolves a focused handoff not present in the recent
    workflow page via the authorized handoff-detail endpoint and verifies
    `deal_id` matches the current deal, showing unavailable on mismatch or
    revoked/deleted records. Task focus continues to resolve only through the
    current deal's authorized task list.
- **Preserved invariants**
  - Reused existing Phase 4/5D/5E APIs, permissions, commitments, readiness,
    task lifecycle, audited closing exceptions and redaction; no competing
    models or schemas.
  - Task completion never closes a deal or creates a receipt (verified in
    backend tests and headed browser verification).
  - Phase 5E-disabled compatibility and isolated training behavior preserved;
    hidden/unauthorized workspace modules mount no requests; hub/list/detail
    layouts remain responsive (mobile hub checked at 390×844 with no overflow).
  - No migration introduced; schema unchanged.

### Test, scan and browser evidence

- **Backend**
  - New/updated tests passed: closing-only workspace contract
    (`test_phase5e_workspaces_db.py`), closing-only deal/readiness/task/handoff
    restrictions plus mismatched task 404 (`test_phase5e_deal_access_db.py`).
  - Local Phase 4/5A–5E regression suite with PostgreSQL integration gate:
    `144 passed` in 17m14s; gate reported `collected=133`,
    `executed_passed=133`, `executed_failed=0`, `skipped=0`,
    `forbidden_db_skips=0`, migration head 119.
  - CI mandatory PostgreSQL gate passed (see CI evidence).
- **Frontend**
  - `node_modules/.bin/tsc --noEmit --pretty false`: passed (exit 0).
  - Targeted new/changed tests passed: 6 new files plus affected Phase 5D/5E
    suites (25 new regression tests across live revalidation, mutation
    isolation, shared hook isolation, TC workspace presenter/helpers, prospect
    lead deep-link wrapper and commitment link gating).
  - Full `vitest run` on this laptop: passed `125` files / `781` tests.
    (A preliminary run under concurrent backend-suite load hit the unrelated
    existing `PowerDialerContainer.test.tsx` buyer follow-up timing assertion;
    that test passed immediately in isolation, and the subsequent clean full
    run passed all 781 tests. CI `Unit tests` also passed at the final
    implementation head.)
  - Production build: `npm run build` passed (Vite 5.4.21, 373 modules,
    built in 25.81s; only pre-existing chunk-size/browserslist notices).
- **Semgrep**
  - Focused scan on all 29 changed/new files (including tests) with
    `p/owasp-top-ten`, `p/python`, `p/typescript`: **0 findings** (230 rules
    run, exit 0).
- **Headed Playwright browser verification (Microsoft Edge, not headless)**
  - `75` checks passed, `0` failures; `33` screenshots and machine-readable
    results recorded in `outputs/phase5e7/results.json` (screenshots
    `01`–`33` in `outputs/phase5e7/`).
  - Scenarios verified with live backend/PostgreSQL and mocked integrations:
    - Coordinator-only (`phase5.qa.tcowner`): canonical hub modules/quick
      links, no unauthorized module requests, My Work task link, task and
      handoff deep-link focus, mismatched/missing/deleted/unauthorized deep
      links, commitments link, Calendar link, notification link.
    - Coordinator mobile 390×844: hub usable with no horizontal overflow.
    - Task-only temporary operator: only Transaction tasks module, no
      deals/handoffs/closing/oversight links, My Work and commitments/Calendar
      links, assigned-task deep link focus, financial/buyer/evidence/receipt
      redaction, UI task completion left deal unclosed with no receipt, live
      task reassignment cleared mounted access, unauthorized deal showed no
      unrelated info.
    - Closing-only temporary operator: only deals + closing readiness, no
      handoffs/tasks/oversight, redaction, read-only coordination tasks with no
      completion/handoff/management controls, live departmental responsibility
      transfer cleared deal/closing/restricted panels.
    - Multi-responsibility temporary operator with prospect access: all TC
      modules, prospect Lead Detail destination plus task focus, mismatch
      warning, live collaborator removal cleared nested task panel while lead
      detail remained authorized.
    - Manager (`phase5.qa.dmgr`): personal TC scope separated from managerial
      oversight; live manager reporting-line addition/removal revalidated a
      mounted team-scoped deal list and removed the out-of-team deal.
    - Admin (`admin`): all canonical modules plus company oversight.
    - Training-restricted (`phase5.qa.training`): landed in training flow,
      TC workspace hub not rendered and no deal/TC module requests issued.
    - Phase 5E disabled (`PHASE5E_ENABLED=false`, `.env.test` unchanged):
      capability-only workspace hub/My Work routes redirected with no hidden
      module requests; legacy prospect `/deals` and Lead Detail remained
      available. Backend restored to `PHASE5E_ENABLED=true`.
  - Temporary verification operators, cloned deal/lead, task, handoff,
    notification, collaborator and responsibility fixtures were removed after
    testing; QA dataset (`phase5-qa-deal-5d-1`, QA tasks/receipts, QA accounts)
    and local testdb preserved.

### Commits

- Backend `feat/phase5e-departmental-workspaces` (PR #118):
  - `7feaf440a906b71c5ef63e2b8aecdd8e8ec443b5` — Phase 5E.7 capability
    guard correction (`deal_workflow/service.py`) and closing-only
    workspace/deal/task/handoff PostgreSQL regressions.
- Frontend `feat/phase5e-departmental-workspaces` (PR #119):
  - `fb8414ad712da61b93c3ded621f1c38c7fa31550` — bounded 5E.6 live
    revalidation and mutation lifecycle isolation corrections, Phase 5E.7
    Transaction Coordination workspace hub, deep-link/link gating updates and
    targeted tests.
- This progress-record documentation commit follows on the backend branch and
  is verified before completion.

### CI evidence

- Backend implementation head
  `7feaf440a906b71c5ef63e2b8aecdd8e8ec443b5`: workflow run `53022245417`
  (https://github.com/korybecker/DBA-Systems-Backend/actions/runs/53022245417)
  — `unit-tests` passed (2m36s); mandatory PostgreSQL `test` passed (4m26s)
  with fresh bootstrap + 110→head upgrade and complete PostgreSQL suite.
- Frontend implementation head
  `fb8414ad712da61b93c3ded621f1c38c7fa31550`: workflow run `53022249286`
  (https://github.com/korybecker/DBA-Systems-Frontend/actions/runs/53022249286)
  — `ci` passed (1m35s: typecheck, unit tests, build).

### Material remaining limitations / deferred boundaries

- The Transaction Coordination hub composes canonical authorized links and
  module cards; full lists, queues and actions remain on the canonical Deals,
  My Work handoffs/tasks, Calendar and Commitments surfaces rather than being
  duplicated into the hub.
- Closing-only visibility to specific deals still depends on server-authorized
  involvement (canonical/recorded transaction-coordination responsibility or
  legacy closing-coordinator assignment); the workspace exposes the closing
  readiness module but never widens deal authorization.
- A preliminary local full-suite run under heavy concurrent load hit one
  unrelated existing PowerDialer timing flake; it passed in isolation and the
  clean full local run plus CI passed the complete frontend suite.
- No schema migration, deployment, production access, real external
  communication, Phase 5E.8 or Phase 5F work was performed.
- Stopping after 5E.7 for independent review.

---

## Phase 5E.8 — Team Oversight, Administration navigation and rollout readiness

### Bounded 5E.7 independent-review corrections

**A. Background refresh must not interrupt active work (frontend)**

- Findings: bounded workspace revalidation ticks and same-record manual
  post-mutation refreshes called the same detail/list loaders used for initial
  navigation. `useDealDetail` flipped `detailLoading`, cleared `saving` and
  bumped mutation selection epochs, which could unmount nested workflow panels
  and clear pending action ownership. `LeadDealWorkflowPanel` also reset its
  resolved state on every tick, unmounting `DealWorkflowPanel` and discarding
  unsaved evidence/notes drafts. The nested workflow, marketing, assignment
  disposition and transaction-task hooks cleared busy/action/notice state on
  every tick.
- Disposition / implementation:
  - `useDealDetail` now distinguishes initial/selection loads from same-record
    background revalidation. Background revalidation keeps the detail and
    mounted surface, does not flip `detailLoading`/`detailStatus('loading')`,
    does not clear `saving`/notices, and does not bump selection/mutation
    ownership. An authoritative mutation response invalidates any older
    in-flight background refresh so a stale refresh cannot overwrite a durable
    save. 401/403/404 background responses still clear detail, drafts, controls
    and mutation ownership; transient background failures preserve the last
    authorized view until the next bounded tick.
  - `DealsPresenter` resets its form only on selected-lead change (including
    authorization revoking detail), preserving authorized unsaved edits across
    same-record refreshes.
  - `LeadDealWorkflowPanel` keeps the nested panel mounted on same-lead ticks;
    selection/scope changes still reset with an explicit loading state, and
    401/403/404 background revocation hides and unmounts the panel/drafts.
  - `useDealWorkflow`, `useDealTransactionTasks`, `useDealMarketing` and
    `useDealAssignmentDisposition` skip ownership/notice/loading reset for
    same-deal background ticks while retaining selection/scope invalidation and
    reconciliation of stale durable actions. Revocation in background bumps
    epochs, clears busy ownership and clears restricted data.
  - Focused regressions added/updated: draft preservation across same-lead
    revalidation, pending mutation busy ownership and stale-refresh isolation,
    revocation clearing draft/controls, and updated workflow-action ownership
    expectations.

**B. TC handoff navigation for mixed-capability employees (frontend)**

- Finding: `buildTransactionCoordinationModuleLinks` converted the general
  `personal.deal_handoffs` module (legitimately granted by Dispositions
  management) into a TC-specific handoff card/quick link whenever a TC closing
  workspace existed, even without `can_coordinate_transactions`.
- Disposition: TC-specific handoff cards and quick links now require the
  canonical server-authorized `transaction_coordination.handoffs` module.
  `personal.deal_handoffs` is no longer injected into the TC hub without that
  authority. Dispositions handoff access (`dispositions.handoffs` /
  `personal.deal_handoffs`) and independent closing capability are preserved.
  Added a focused mixed-capability regression (Dispositions management +
  closing, no coordination capability) asserting TC handoffs are absent while
  Dispositions handoffs remain authorized.

### Phase 5E.8 implementation

**Team Oversight workspace**

- Added `frontend/src/lib/teamOversight.ts`,
  `TeamOversightWorkspaceContainer.tsx` and
  `TeamOversightWorkspacePresenter.tsx`, wired through `WorkspaceHubRoute` for
  `workspace.key === 'team_oversight'` (`/workspaces/team`).
- Composes only server-authorized canonical modules in canonical order:
  - Team workload: existing `/workload` page.
  - Team calendar: existing `/calendar?scope=all`; `useCalendar` and
    `CalendarContainer` now honor and preserve the URL-backed `scope=all`
    filter so the deep link selects the authorized all-appointments view.
  - Attention/operational exceptions: existing `/performance?view=team` for
    managers; administrators are mapped to company scope
    `/performance?view=company`; `usePerformance` honors the allowed
    URL-backed `view` tab on initial load/scope resolution.
  - Deal handoff oversight: reuses existing `DealHandoffInbox` locked to the
    management `all` box (team-scoped for managers, company-scoped for admins
    by server authorization), with personal queue/claim/accept/decline/return
    actions hidden; only reassign/withdraw-management actions remain.
  - Acquisition handoff oversight: reuses existing `HandoffInbox` locked to
    the management `managed` box (team/company scoped by backend); personal
    accept/decline/withdraw actions hidden, management reassignment retained.
    My Work `/work?view=acquisition_handoffs&box=managed` now honors the
    URL-backed `box` parameter.
  - Authorized deal corrections: maps to existing
    `/deals?scope=team` for manager-team workspaces and
    `/deals?scope=company` for administrator-company workspaces; absent when
    the canonical correction module is not authorized.
- Manager team oversight and administrator company oversight derive scope from
  the authoritative server workspace descriptor (`workspace.scope`); managers'
  personal operational workspaces and quick links remain separate from
  oversight. Hidden/unauthorized modules are not rendered or mounted and issue
  no requests. `refreshSignal` from bounded workspace context revalidation
  refreshes mounted oversight inboxes; removing a module unmounts its inbox.
- Training-restricted, agent-only, prospect-only, buyer-only, capability-only
  and multi-responsibility behavior remains server-authoritative and
  unchanged.

**Administration navigation**

- `workspaceNavigation` now retains an explicit admin-only global
  **Administration** navigation group (`id: administration`,
  `testId: nav-administration`) containing the existing legitimate admin
  destinations (`/admin/team`, `/admin/billing`, `/marketing`) for
  administrators only, without exposing admin destinations to managers or
  employees and without creating a departmental Administration workspace or
  workspace switcher entry. Admin destinations are not duplicated in
  Execution/System in Phase 5E-enabled navigation. Disabled-context legacy
  navigation remains the pre-Phase-5E rollback shape.

### Rollout readiness

- **Existing feature flags** (no new flags; no migration beyond head 119):
  - Prerequisite/rollout flags: `PHASE3_ALLOCATION_ENABLED=true`,
    `PHASE3_WORK_QUEUES_ENABLED=true`,
    `PHASE3_CONTINUOUS_ALLOCATION_ENABLED=true`, `PHASE4_ENABLED=true`,
    `PHASE5D_ENABLED=true`, and `PHASE5E_ENABLED=true` for Phase 5E rollout.
  - Callback/SMS workflow flags remain unchanged and independent.
- **Rollout prerequisites**: migration head 119 applied; prerequisite flags
  enabled in dependency order (Phase 3 → Phase 4 → Phase 5D → Phase 5E);
  authoritative manager reporting lines (`manager_id`) and live operator
  capabilities configured; mock/log-only local integrations preserved; no
  production flag activation performed in this checkpoint.
- **Workspace routing / deep links verified**: `/workspaces/team` resolves via
  canonical workspace slug; `/workspaces/team` redirects to `/dashboard` when
  5E is disabled or unauthorized; scope-aware deep links
  `/calendar?scope=all`, `/performance?view=team|company`,
  `/work?view=acquisition_handoffs&box=managed`, and
  `/deals?scope=team|company` resolve through existing pages; Administration
  destinations remain global admin-only nav.
- **Feature-disabled compatibility**: with `PHASE5E_ENABLED=false`, workspace
  routes redirect without mounting workspace hubs, no oversight handoff
  requests are issued, and legacy `/deals` and lead detail routes remain
  available. Backend restored to `PHASE5E_ENABLED=true` after verification;
  `.env.test` unchanged.
- **Known limitations / boundaries**:
  - Team workload, team calendar, attention/performance and corrections remain
    canonical existing pages linked from the hub; full tables/queues are not
    duplicated into the hub. Deal and acquisition handoff oversight reuse the
    existing inbox components in locked management mode rather than building a
    competing assignment/reporting model.
  - Background refresh preserves authorized drafts and busy ownership, but
    selection/scope changes and authorization revocation intentionally discard
    drafts/controls. Transient same-record refresh errors keep the last
    authorized view until the next successful bounded revalidation.
  - Deal handoff oversight is management-box (`box=all`) only; acquisition
    handoff oversight is management-box (`box=managed`) only; backend
    authorization remains authoritative for team vs company scope.
  - Training isolation and Phase 5E-disabled rollback behavior depend on the
    existing server context contract; no Phase 5F functionality was added.
- **Rollback behavior**: disable `PHASE5E_ENABLED` to restore legacy routing
  and pre-Phase-5E navigation without schema rollback (no migrations added);
  local `.env.test` and QA data remain intact.

### Targeted verification (Phase 5E.8)

- **Frontend unit/regression tests** (targeted only; full suite not rerun
  locally): new/updated Phase 5E.8 suites plus directly affected 5E.6/5E.7
  suites passed, including `TeamOversightWorkspacePresenter.test.tsx` (7 tests),
  `workspaceNavigation.test.ts` (10 tests), TC mixed-capability tests,
  `useDealMutationIsolation`, `useDealWorkflowHooks.isolation`,
  `useDealLiveRevalidation`, `LeadDealWorkflowPanel` (7 tests),
  `useCalendar.assignee`, `usePerformance`, `UniversalWorkContainer`,
  `myWork`, and DealsPresenter context/corrections suites.
- **Frontend TypeScript/build**: `npx tsc --noEmit --pretty false` passed;
  `npm run build` passed (Vite 5.4.21; only pre-existing chunk/browserslist
  notices).
- **Backend targeted PostgreSQL tests** (existing authorization/scope suites,
  no backend code change): 6 passed — manager/admin oversight scope separation,
  capability-only dispositions/coordination, multi-responsibility ordering,
  no-access/training workspace exclusion, manager/admin cross-organization
  scope filter, training-context isolation.
- **Semgrep**: focused scan on all 26 modified/new frontend files
  (`p/owasp-top-ten`, `p/typescript`, metrics off): **0 findings** (79 rules
  run, 0 errors, exit 0); `outputs/phase5e8/semgrep.json`.
- **Headed Playwright browser verification** (Microsoft Edge, headed; reusable
  script `outputs/phase5e8/verify.cjs`):
  - Phase 5E enabled: **79/79 checks passed**, **0 failed**; screenshots `01`–`13`
    and `results.json` in `outputs/phase5e8/`. Covered manager team oversight,
    admin company oversight + Administration navigation, ordinary
    employee/capability-only exclusions, multi-responsibility personal/oversight
    separation, background refresh draft preservation and live revocation,
    mixed-capability TC handoff gating with preserved Dispositions handoffs,
    mobile 390×844 overflow/navigation, training isolation, and deep links.
  - Phase 5E disabled (`PHASE5E_ENABLED=false`, backend restarted then restored
    true): **7/7 checks passed**, `results-disabled.json`; workspace routes
    redirected, no hubs rendered, legacy deals/lead detail remained available.
  - Temporary mixed-capability operator and revocation fixture changes were
    removed/restored; QA data, `.env.test`, local testdb and mocked
    integrations preserved.

### Phase 5E.8 final focused integrity corrections (completion gate)

**Bounded scope**: only the three completion-gate findings below were addressed;
no Phase 5F work, backend source change, or migration was introduced.

1. **Deal form reconciliation (frontend)**
   - Finding: `DealsPresenter` reset the form only when `detail?.lead.id`
     changed, so untouched fields kept stale values after authoritative
     same-record updates and could overwrite newer server values; partial
     authorization revocation also left restricted drafts in state.
   - Disposition: added localized authoritative reconciliation in
     `DealsPresenter.tsx` mirroring each field's rendered authorization and
     restricted predicates. Clean/unedited fields adopt authoritative values;
     authorized dirty drafts are preserved; newly restricted financial/buyer
     values and associated receipt/engagement/reply drafts are cleared even on
     HTTP 200 redacted refreshes; selection/session/lead changes still reset all
     state. `useDealDetail.saveDeal` now returns the persisted
     `DealDetailResponse` so submitted fields reconcile successfully with the
     persisted response while retaining receipt idempotency and busy-state
     protections. Added `DealsPresenter.reconcile.test.tsx` (external financial
     update followed by notes-only save, persisted-response reconciliation,
     200 partial revocation/redaction, selection change).
2. **Calendar authorization and request lifecycle (frontend)**
   - Finding: an open team/company calendar did not normalize an unauthorized
     `scope=all` selection on live demotion or reporting-scope changes, and
     background/manual requests lacked uniform stale/session guards.
   - Disposition: `useCalendar.ts` now derives authorized views from live
     role/options, falls back to `mine` for unauthorized/unknown parameters,
     clears restricted data/open detail on session-scope change or 401/403, and
     routes initial, bounded workspace-revalidation, and manual loads through
     one sequence/context-guarded loader. Reporting-scope changes revalidate
     through the existing workspace context lifecycle and
     `useOrgOperators` refresh signal. `CalendarContainer.tsx` strips
     unauthorized `scope` URL parameters, preserves authorized manager/admin
     `scope=all`, and closes restricted completion detail when data is cleared.
     Added `useCalendar.lifecycle.test.tsx` (demotion, reporting-scope
     revalidation, unauthorized deep link, overlapping/stale responses,
     session isolation, authorization-failure cleanup).
3. **Readiness checklist drafts (frontend)**
   - Finding: the checklist draft initializer rebuilt the draft map from
     `wf.readiness?.checklist` on every identity change, discarding authorized
     unsaved edits on same-record refreshes.
   - Disposition: `DealWorkflowPanel.tsx` now tracks an authoritative baseline
     per record context and reconciles sparse dirty drafts: clean items adopt
     updates, authorized dirty drafts survive same-record refreshes, successful
     saves clear the submitted draft only if unchanged, and permission/record
     changes clear drafts. Extended `DealWorkflowPanel.test.tsx` with targeted
     Phase 5E.8 cases (same-record dirty preservation/clean adoption, successful
     mutation reconciliation, permission revocation, record-context change).

**Changed files**: frontend `DealsPresenter.tsx`, `useDealDetail.ts`,
`useCalendar.ts`, `CalendarContainer.tsx`, `useOrgOperators.ts`,
`DealWorkflowPanel.tsx`, `DealsPresenter.reconcile.test.tsx` (new),
`useCalendar.lifecycle.test.tsx` (new), `DealWorkflowPanel.test.tsx`; backend
progress document plus a targeted test-only month-boundary fix in
`test_phase5d_final_integrity_db.py` (calendar commitment authorization test
now queries the month of `due_at` so runs near a month boundary do not exclude
the newly seeded event/task; no backend product code change).

**Verification (final code)**:
- Targeted Vitest: new/updated suites plus directly affected deal/workspace
  suites passed locally; final focused run 5 files/36 tests passed
  (`DealsPresenter.reconcile`, `DealsPresenter.corrections`,
  `useCalendar.lifecycle`, `useCalendar.assignee`, `DealWorkflowPanel`).
- TypeScript: `npx tsc --noEmit --pretty false` passed.
- Build: `npx vite build` passed (existing chunk/browserslist notices only).
- Semgrep focused scan on the 6 changed source files (`p/owasp-top-ten`,
  `p/typescript`, metrics off): 0 findings, 0 errors;
  `outputs/phase5e8/semgrep-corrections.json`.
- Headed Playwright reusable focused session
  (`outputs/phase5e8/verify-corrections.cjs`, results
  `outputs/phase5e8/results-corrections.json`): **26/26 checks passed** across
  the three corrected workflows - deal clean-field adoption + dirty draft
  preservation + notes-only save preserving newer financial server value +
  200 partial revocation redaction; checklist dirty draft preservation + clean
  authoritative adoption + successful save reconciliation + permission
  revocation clearing; manager authorized calendar `scope=all`, live role
  demotion removing team filter/URL scope with no further unauthorized
  `scope=all` requests, and employee unauthorized deep-link fallback.
- Environment: local testdb migration head 119 confirmed; `.env.test`, QA
  datasets, mocked integrations, and QA fixtures restored after browser checks;
  dev backend (with rollout flags supplied via process environment, `.env.test`
  unchanged) and frontend left running for manual testing.

**Remaining limitations**: same-record background refresh preserves authorized
drafts by design while selection/session/authorization changes intentionally
discard them; browser verification used the local mocked/log-only integrations
and synthetic QA fixtures only. No backend code or migration changes were
required.

### Final commits / CI

- Backend `feat/phase5e-departmental-workspaces` (PR #118): this progress
  record update (implementation verification documented here; no backend
  production code change).
- Frontend `feat/phase5e-departmental-workspaces` (PR #119): bounded 5E.7
  corrections A/B regressions plus Phase 5E.8 Team Oversight, Administration
  navigation and rollout-readiness implementation.
- Final CI status and mandatory PostgreSQL gate counts are monitored at the
  exact final head SHAs and reported with the completion summary; no merges,
  deployments, production access, external communications or Phase 5F work
  performed. Stopping after Phase 5E.8 for independent review.
