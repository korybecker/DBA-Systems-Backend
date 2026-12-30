# Phase 5E Checkpoint Progress

Canonical specification: `docs/PHASE5E_DEPARTMENTAL_WORKSPACES.md`.

## Branch state

- Backend branch: `feat/phase5e-departmental-workspaces` (from Phase 5D head).
- Frontend branch: `feat/phase5e-departmental-workspaces` (from Phase 5D head;
  no frontend changes in 5E.1).
- No pull requests opened, merged, or deployed for Phase 5E yet.

## Checkpoint status

| Checkpoint | Status | Notes |
|---|---|---|
| 5E.1 | Implemented; awaiting review | Flag, catalog, resolver, context endpoint, unit + PostgreSQL permission-matrix tests |
| 5E.2 | Not started | Backend deal/task access and personal-scope filtering |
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
