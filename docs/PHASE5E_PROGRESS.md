# Phase 5E Checkpoint Progress

Canonical specification: `docs/PHASE5E_DEPARTMENTAL_WORKSPACES.md`.

## Branch state

- Backend branch: `feat/phase5e-departmental-workspaces` (from Phase 5D head);
  draft PR #118 is open against `feat/phase5d-transaction-coordination`.
- Frontend branch: `feat/phase5e-departmental-workspaces` (from Phase 5D head;
  no frontend changes in 5E.1 or 5E.2).
- No pull request has been merged or deployed for Phase 5E yet.

## Checkpoint status

| Checkpoint | Status | Notes |
|---|---|---|
| 5E.1 | Implemented; awaiting review | Flag, catalog, resolver, context endpoint, unit + PostgreSQL permission-matrix tests |
| 5E.2 | Implemented; awaiting review | Canonical deal/task access, live capability resolution, redaction, scope/responsibility filtering, cross-deal task API |
| 5E.3 | Not started | Frontend shell, navigation, Home |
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
