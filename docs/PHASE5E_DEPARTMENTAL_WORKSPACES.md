# Phase 5E - Departmental Workspaces, Role-Aware Dashboards, and Navigation

Status: approved design, implementation in checkpoints.
Branch convention: `feat/phase5e-departmental-workspaces` in both repositories,
branched from the latest Phase 5D branches (not `main`). Checkpoints are stacked
and unmerged.

## Objective

Make daily employee workflows intuitive and responsibility-driven while reusing
the canonical ownership, allocation, work-state, commitment, deal, assignment,
task, and analytics systems from Phases 2-5D. Phase 5E must not duplicate
queues, metrics, permissions, contact records, or business logic.

## Approved decisions

1. All unrestricted authenticated users land on operational Home at
   `/dashboard`. Training-gated redirects are preserved.
2. There is one Acquisitions workspace, composed from effective capabilities and
   domain access.
3. Transaction-coordination-only and other authorized deal participants can
   access their legitimate deal responsibilities without unrelated directory
   permissions.
4. Existing direct-report manager scope is retained.
5. No database-backed saved workspace preference.
6. Transaction task actions deep-link to the canonical deal context.
7. Team Oversight begins with actionable summaries, attention lists, handoffs,
   and links to existing oversight tools.
8. Suggested-capability administration UI is deferred; responsibility presets
   remain descriptive.

## Required constraints

- Acquisitions supports Direct-to-Agent and Direct-to-Seller independently.
  Agent-only representatives must have a usable workspace without
  prospect-directory access. Offer, contract, outreach, opportunity, and release
  modules follow individual capabilities.
- Home is a concise daily operational overview. My Work is the universal
  personal execution workspace. Departmental workspaces are workflow hubs.
  Full tables and queues are not duplicated across them.
- Deal-specific access reuses canonical deal permissions and redaction. The
  frontend must not load unauthorized lead or buyer records and merely hide
  them. Existing notification links resolve to the authorized deal context
  without exposing directory information.
- Personal operational scope is separate from team/company oversight, including
  for managers and administrators with multiple responsibilities.
- Authorization and relevant filters apply before pagination, aggregation, and
  counts. Organization, training, demo, capability, team, and scope restrictions
  remain enforced.
- Workspace visibility derives from usable authorized modules, never from
  responsibility presets alone.
- Responsive layout, feature-disabled compatibility, existing URLs,
  notification links, and reliable back-button behavior are preserved.
- Relevant sections load incrementally. Avoid hidden-module requests, redundant
  requests, unbounded queries, stale responses, and per-record N+1 queries.
- No database migration is planned. Any future schema change must be justified
  before implementation.

## Surface model

- **Home** (`/dashboard`): concise operational landing for unrestricted users.
  Composed from authorized personal modules and workspace shortcuts. No
  historical performance scorecards.
- **My Work** (`/work`): universal personal execution workspace. Composed from
  authorized personal modules (queues, commitments, handoffs, transaction
  tasks). A TC-only user can use the task and handoff modules without contact
  directory access.
- **Acquisitions** (`/workspaces/acquisitions`): Direct-to-Agent,
  Direct-to-Seller, opportunity handoffs, offers, official offers/contracts,
  and release to Dispositions modules.
- **Dispositions** (`/workspaces/dispositions`): buyer relationships,
  disposition deals, disposition handoffs, buyer marketing, and assignment
  agreements.
- **Transaction Coordination** (`/workspaces/transaction-coordination`):
  coordination handoffs, transaction tasks, coordination deals, and closing
  readiness.
- **Team Oversight** (`/workspaces/team`): manager team-scoped and admin
  company-scoped workload, team calendar, attention, deal handoff oversight,
  and acquisition handoff oversight modules.
- **Administration**: remains an admin-only global navigation group, not a
  departmental workspace. The `administration` preset does not grant admin
  tools.

Existing Leads, Buyers, Deals, Shared Inventory, Work, Calendar, Messages,
Calls, Documents, and Performance pages remain the canonical record and
execution views. Workspaces link to them with URL-backed filters.

## Canonical workspace/module contract

The resolver lives in `workspaces/resolver.py` with metadata in
`workspaces/catalog.py`. Visibility is derived from effective domain access,
role, explicit capability flags, and dependent feature availability:

- `PHASE3_WORK_QUEUES_ENABLED` gates personal work-queue modules.
- `PHASE3_ALLOCATION_ENABLED` gates team workload.
- `PHASE4_ENABLED` gates deal-dependent modules.
- `PHASE5D_ENABLED` gates departmental handoff, marketing, assignment, task,
  and release modules.
- `PHASE5E_ENABLED` gates the entire workspace context. When off, the endpoint
  returns `{enabled: false, workspaces: [], personal_modules: []}` and the
  frontend keeps existing navigation and dashboard behavior.

Primary department and responsibility affiliations may order or emphasize
available workspaces. They never make an unauthorized workspace visible.

### Module highlights

- Acquisitions: `acquisitions.direct_to_agent` requires agent access;
  `acquisitions.direct_to_seller` and `acquisitions.handoffs` require prospect
  access; `acquisitions.offers` requires an acquisition domain plus an offer
  capability (or manager/admin role); `acquisitions.contracts` requires official
  offer capability (or manager/admin role); `acquisitions.release` requires
  Phase 4 + 5D and acquisition deal participation.
- Dispositions: `buyer_relationships` requires buyer access; `deals` requires
  Phase 4 plus buyer access or an operational disposition capability;
  `handoffs` requires Phase 4 + 5D + disposition management capability;
  `marketing` follows prepare/approve capabilities; `assignment_agreements`
  follows dispatch/execute capabilities.
- Transaction Coordination: `handoffs` requires Phase 4 + 5D + coordination
  capability; `tasks` requires coordination capability; `deals` and
  `closing_readiness` allow coordination or closing capability.
- Team Oversight: only manager/admin roles. Workload additionally requires
  allocation and at least one domain; attention requires Phase 4; deal handoffs
  require Phase 4 + 5D; acquisition handoffs require prospect access.
- Personal: calendar is always available to unrestricted users; commitments and
  domain work queues follow domain access and work-queue flags; transaction
  tasks follow coordination capability; personal deal handoffs follow
  disposition-management or coordination capability.

## Context endpoint

`GET /api/workspaces/context` is authenticated through `get_current_user`, so
organization isolation, training restriction, and demo restrictions use the
existing gates. It returns descriptors and module availability only; it does
not return counts or records.

Response shape when enabled:

```json
{
  "enabled": true,
  "default_route": "/dashboard",
  "primary_workspace_key": "acquisitions",
  "workspaces": [
    {
      "key": "acquisitions",
      "label": "Acquisitions",
      "description": "...",
      "href": "/workspaces/acquisitions",
      "scope": "personal",
      "modules": [
        {
          "key": "acquisitions.direct_to_agent",
          "label": "Direct to Agent",
          "description": "...",
          "href": "/agents",
          "workspace": "acquisitions"
        }
      ]
    }
  ],
  "personal_modules": []
}
```

When `PHASE5E_ENABLED` is off, the endpoint returns `enabled: false` with empty
lists and no database query.

## Compatibility, rollback, and deferred work

- Preserve `/dashboard`, all existing routes, notification links, query
  parameters, and back-button behavior.
- `/leads/:id` deals with authorized deal context while retaining the existing
  link shape; Lead Detail remains the destination when the user has prospect
  access.
- Rollback is flipping `PHASE5E_ENABLED` and restarting/deploying. New behavior
  that widens deal reachability must remain gated. No migration or cleanup is
  required.
- Defer to Phase 5F: legacy dashboard/route removal, NULL-organization
  hardening, broad permission/hierarchy redesign, and legacy cleanup.

## Checkpoint plan

| Checkpoint | Scope |
|---|---|
| 5E.1 | Backend workspace contract: flag, canonical resolver, context endpoint, permission-matrix tests |
| 5E.2 | Backend deal/task access alignment, cross-deal task list, personal-scope deal filtering |
| 5E.3 | Frontend shell, context hook, navigation, workspace switcher, operational Home |
| 5E.4 | Shared modules, universal My Work, transaction-task and handoff modules |
| 5E.5 | Acquisitions workspace and URL-backed workspace filters |
| 5E.6 | Authorized deal context and Dispositions workspace |
| 5E.7 | Transaction Coordination workspace |
| 5E.8 | Team Oversight, Administration navigation, final verification and rollout readiness |

Each checkpoint preserves PostgreSQL integration verification, targeted
regression tests, browser walkthroughs where UI changes exist, focused Semgrep
scans, and stacked unmerged pull requests. Do not merge, deploy, access
production, perform real communications, or begin Phase 5F without explicit
approval.
