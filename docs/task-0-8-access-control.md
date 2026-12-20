# Task 0.8 — Administrative permissions and operational access review

Scope: DBA System authorization model for adding acquisition and disposition
employees. This document records the pre-change inventory/access matrix, the
implemented changes, the post-change access matrix, the backward-compatible
migration strategy, and the manual administrator verification checklist.

> Verification in this task used only local synthetic fixtures and mocked
> integrations (`.env.test`, Dev admin account, Twilio/Resend/Documenso mock
> modes). No production records were accessed and no real user permissions
> were modified.

---

## 1. Inventory (before Task 0.8)

### Roles and hierarchy
- **Roles** (`core/deps.py` `ROLE_ADMIN` / `ROLE_MANAGER` / `ROLE_EMPLOYEE`,
  DB CHECK from migration 013): lowercase `admin`, `manager`, `employee`.
- **Manager relationship**: `operators.manager_id` self-FK. Managers are
  validated on assignment via `/api/admin/team` (same org, active, manager/admin
  role, no self-management, no cycles). `get_scoped_operator_ids()` returns:
  - admin → `None` (unrestricted)
  - manager → `[self] + active direct reports` (org filtered)
  - employee → `[self]`
- **Organization boundaries**: optional `organization_id` service parameter;
  routers pass `current_user["organization_id"]`. Admin team endpoints scope
  employee lists and mutations by the admin's organization. `NULL`
  organization = platform/legacy shared records.
- **Authentication**: JWT with `jti`; `get_current_user` reloads the operator
  from DB on every request and rejects missing/deleted/inactive accounts
  (401). `/auth/me` checks `is_active`/`deleted_at`; login refuses deactivated
  accounts. Ingest API keys resolve to the creating operator and reject
  missing/inactive/deleted operators. **Gap found:** the Twilio recording
  audio endpoint accepted the query-string JWT with signature verification
  only (no live active-operator reload, no scope/org/ownership check).
- **Domain scopes** (pre-change): `prospect_dialer_access` and
  `agent_dialer_access` only. Admins bypass all scope checks.
  - `require_prospect_access` gated `/api/leads`, `/api/prospects`,
    `/api/buyers` (entire buyer module), lead/buyer call logs and mock calls,
    buyer events (via `has_prospect_access`), and list claiming for all
    non-agent list types (including `BUYER`), plus buyer SMS kinds (frontend
    gate only for messages; API had no buyer 1:1 SMS path except admin-only
    batch skip).
  - `require_agent_access` gated `/api/agents` and agent dialer surfaces.
  - `require_manager_or_admin` gated `/api/analytics/team`,
    `/api/dialer/active-calls`, `/api/dialer/coaching/join`, team-leadership
    surfaces, and custom `custom_html` document editing; frontend
    `canUseOfferTools` hid offer/contract actions from employees.
  - `require_admin` gated `/api/admin/*` (team management, org settings),
    `/api/organizations/{id}` settings update, marketing wizard, billing,
    distributions/offer configuration, buyer create/delete/blasts/markets,
    list deletion, custom offer templates, API-key settings, and destructive
    admin operations.
- **Audit trail**: no dedicated table existed for administrative changes to
  roles, scopes, activation or manager assignments (only domain-specific
  history such as `lead_stage_history`).
- **Buyer actions were coupled to prospect access**, with several actions
  admin-only: buyer create/update/delete, markets update, blasts, bulk text.
  There was no independent buyer/disposition scope.

### Pre-change access matrix (role/scope → capability)

| Capability | Admin | Manager (scopes) | Employee (prospect+agent) | Employee (prospect only) | Employee (agent only) |
|---|---|---|---|---|---|
| Admin team / org settings | Full | 403 | 403 | 403 | 403 |
| Marketing / billing / distributions / API-key admin | Full | 403 | 403 | 403 | 403 |
| Prospect leads/dialer (`/api/leads`, `/api/prospects`) | Full | Prospect flag | Yes | Yes | 403 |
| Seller communications (`/api/leads/{id}/communications`) | Full | Any authenticated (gap) | Yes | Yes | Yes (gap) |
| Agent directory/dialer | Full | Agent flag | Yes | 403 | Yes |
| Buyer directory / detail / list move / no-answer | Full | Prospect flag | Yes | Yes | 403 |
| Buyer update (all fields incl. markets) | Full | 403 (admin only) | 403 | 403 | 403 |
| Buyer create / delete / blasts / batch text | Full | 403 | 403 | 403 | 403 |
| Buyer events / follow-ups | Full | Prospect flag | Yes | Yes | 403 |
| Buyer call logs / mock call / outbound scope | Full | Prospect flag | Yes | Yes | 403 |
| Buyer SMS conversations (read) | Full | Any org member (org-gated only) | Yes | Yes | Yes (gap) |
| Buyer 1:1 SMS send | Full | 403 | 403 | 403 | 403 |
| Lead/agent SMS conversations (read) | Full | Any org member | Yes | Yes | Yes (gap) |
| SMS batch (prospect/agent kinds) | Full | Scope filtered | Scoped | Scoped | Scoped |
| SMS batch (buyer kind) | Full | 403 | 403 | 403 | 403 |
| Contract draft/send (execution) | Full | Yes (frontend hidden for employees) | 403 on frontend only (gap backend) | 403 UI only | 403 UI only |
| Contract custom HTML | Full | Yes | 403 | 403 | 403 |
| Call recordings audio | Any valid JWT incl. deactivated (gap); no scope/org check | Same gap | Same gap | Same gap | Same gap |
| Lead/agent/buyer events agenda | Full | Buyer hidden w/o prospect | All lead/agent visible | All lead/agent visible | All lead/agent visible (gap: no seller/agent domain filtering) |
| Analytics activity/funnel/sources/operators | Full (org) | Org aggregates | Org aggregates | Org aggregates | Org aggregates |
| Analytics team leaderboard | Full | Self+reports | 403 | 403 | 403 |
| List claim/delete | All / delete | Scope-limited claim; delete 403 | All claim; delete 403 | Prospect lists | Agent lists |
| Trash (leads/agents/events) | Full | Scope tabs | Prospect+agent | Prospect | Agent |

---

## 2. Implemented changes

### Backend
1. **Migration 083 (`db/migrations/083_buyer_access_audit.py`)**
   - Adds `operators.buyer_dialer_access INTEGER NOT NULL DEFAULT 0`.
   - Backfills `buyer_dialer_access = 1` where `prospect_dialer_access = 1`
     (documented backward-compatible strategy — see §3).
   - Creates `admin_audit_log` (id, organization_id, actor/target operator
     ids/usernames, action `employee.created|employee.updated`, JSON
     `changes`, `created_at`) with indexes.
2. **Scope dependency (`core/deps.py`, `auth/service.py`, `auth/router.py`)**
   - Identity now carries `buyer_dialer_access`; `/api/auth/me` returns it.
   - Added `require_buyer_access`, `has_buyer_access`, `has_agent_access`.
   - Admins bypass all scope checks.
3. **Admin team API (`admin/schemas.py`, `admin/service.py`, `admin/router.py`)**
   - Create/update/list employees expose `buyer_dialer_access`; new accounts
     default buyer access **off** (prospect/agent defaults unchanged).
   - Every create/update that changes role, activation, prospect/agent/buyer
     scopes, manager assignment or inbound-call routing writes
     `admin_audit_log` in the same transaction.
   - New admin-only `GET /api/admin/audit-log?target_operator_id=&limit=`
     (org-scoped, newest first).
   - **Lockout guard**: demoting or deactivating an active admin is rejected
     with RFC 7807 `409 conflict` unless another active admin remains in the
     same organization. Self-deactivation remains blocked; self-demotion as
     the last admin is blocked by the same guard.
   - Organization signup creates its bootstrap admin with buyer access = 1
     (admins bypass scopes anyway; explicit for consistency).
4. **Buyers (`buyers/router.py`, `buyers/schemas.py`)**
   - Directory list, markets, detail, list move/qualification, no-answer and
     relationship-field updates now require **buyer scope** (admins bypass)
     instead of prospect scope.
   - `PATCH /api/buyers/{id}`: buyer-scoped operators may update approved
     relationship fields (`full_name`, `phone`, `email`, `buyer_type`,
     `is_nationwide`, `facebook_url`, `mailing_*`, `notes`). Attempting
     `markets` or any other admin field → 403 RFC 7807. Admins retain full
     updates. Buyer create/delete/blasts/distributions/market-review stay
     admin-only. `POST /api/buyers/from-lead/{lead_id}` stays prospect-scoped
     (seller qualification); disposition qualification uses Active Deals move.
5. **Lists (`lists/service.py`)**
   - List claim/create scope map: `AGENT` → agent scope, `BUYER` → buyer
     scope, otherwise prospect scope. Missing scope → 403
     `ScopeForbiddenError` (fail-closed default).
6. **Events & calendar (`events/router.py`, `events/service.py`,
   `app_calendar/*`)**
   - Domain-scope visibility for all three event types: lead events require
     prospect scope, agent events agent scope, buyer events buyer scope.
     Unfiltered agenda/calendar/trash reads hide out-of-scope domains;
     create/filter/mutate require matching scope (404/403 as appropriate).
7. **SMS (`sms/router.py`, `sms/service.py`)**
   - Conversation list, thread messages, mark-read and unread counts are
     domain-filtered by the caller's scopes (admins see all). Explicit
     disallowed `kind`/`entity_kind` filter → 403. Out-of-scope thread → 404.
   - 1:1 buyer SMS send allowed with buyer scope (previously admin-only);
     buyer **bulk** texts remain admin-only.
8. **Calls & recordings (`twilio_integration/*`)**
   - Call log and mock-call domain gates follow the record's domain
     (lead→prospect, agent→agent, buyer→buyer); call logs are additionally
     organization-bound via the entity's org and operator-scoped
     (self/manager team/admin).
   - Outbound TwiML scope resolution now includes `buyer_dialer_access` and
     **fails closed** when the supplied operator identity is unknown or
     inactive (deactivated WebRTC session cannot keep dialing).
   - Recording audio endpoint now: reloads live operator (401 if inactive/
     missing), enforces domain scope (403), organization boundary (404),
     and employee/manager/admin call-ownership scoping (404).
9. **Communications (`communications/router.py`)**
   - `GET /api/leads/{lead_id}/communications` now requires prospect scope,
     closing seller contact-link access for agent/buyer-only employees.
10. **Contract execution (`documenso/router.py`)**
    - `draft-offer` and `send-offer` now require manager/admin role,
      matching the frontend `canUseOfferTools` visibility; employees get
      403 RFC 7807 even if they bypass the UI. Custom-HTML restriction
      unchanged. Preview stays read-only.

### Frontend
- `lib/auth.ts`: `OperatorProfile.buyer_dialer_access` + `canAccessBuyers`.
- `api/client.ts`: team employee/create/update payloads include
  `buyer_dialer_access`.
- `AdminTeamPresenter.tsx`: independent “Buyer / Disposition Access” toggle in
  create/edit modals, Buyer Dialer column badge; create form defaults off.
- `App.tsx` + `Layout.tsx`: `/buyers` route and nav use buyer scope;
  `/dialer/:listId?type=buyer` checks buyer scope; `/messages` accessible to
  any of the three scopes; buyers nav no longer requires prospect access.
- `useListPage.ts` / `useBuyers.ts`: buyer list access flag is
  `buyer_dialer_access`.
- `BuyersContainer.tsx` / `BuyersPresenter.tsx`: buyer-scoped operators get
  profile editing; admin-only actions (Add Buyer, row edit with markets,
  batch text, blast history, delete) remain admin-gated.
- `BuyerDetailsModal.tsx`: relationship-field editing for buyer scope;
  Markets editor and `markets` PATCH field only for admins.
- `useSmsThreads.ts` / `MessagesPresenter.tsx`: kind filter tabs derived from
  the caller's scopes (Prospect/Agent/Buyer tabs hidden when unavailable).
- `AddEventModal.tsx` / `CalendarContainer.tsx`: event type choices filtered
  to the operator's scopes (buyer-only defaults to Buyer Follow-up).
- `OfferModal.tsx`: Draft/Envelope contract execution buttons hidden for
  employees, matching the manager/admin backend gate.
- `pages/Messages.tsx`: doc note updated.

---

## 3. Backward-compatible migration strategy

- `buyer_dialer_access` is added with `DEFAULT 0`, so any newly created
  operator starts **without** buyer access unless an administrator enables it.
- Migration 083 backfills `buyer_dialer_access = 1` for existing operators who
  already had `prospect_dialer_access = 1`. Rationale: buyer functionality was
  historically reachable through prospect scope (directory, buyer dialer,
  buyer follow-ups/calls/notes), so this preserves existing workflows instead
  of silently removing buying capability from current staff. No operator who
  previously lacked buyer-facing access receives the new scope (agent-only or
  scope-less accounts stay at 0).
- Administrators bypass all scopes, so no administrator loses access and the
  organization cannot be locked out; the last-admin guard prevents removing
  the final active admin via demotion or deactivation.
- Administrators can immediately narrow or expand any employee's prospect,
  agent and buyer scopes independently from **Admin → Team → Edit**.

---

## 4. Updated access matrix (after Task 0.8)

| Capability | Admin | Manager with scope | Employee acquisition-only (prospect=1, buyer=0) | Employee disposition-only (buyer=1, prospect=0, agent=0) | Employee combined (prospect=1, buyer=1) | Agent-only |
|---|---|---|---|---|---|---|
| Admin team / org settings / billing / marketing / API-key admin | Full | 403 | 403 | 403 | 403 | 403 |
| Prospect leads/prospects/dialer | Full | Prospect flag | Yes | 403 | Yes | 403 |
| Seller communications links | Full | Prospect flag | Yes | 403 | Yes | 403 |
| Lead events / calendar seller follow-ups | Full | Prospect flag | Yes | Hidden/403 | Yes | Hidden/403 |
| Agent directory/dialer/events | Full | Agent flag | 403/hidden | 403/hidden | Agent flag | Yes |
| Buyer directory/detail/list move/no-answer | Full | Buyer flag | 403 | Yes | Yes | 403 |
| Buyer relationship-field edit (`PATCH`) | Full incl. markets | Relation fields only | 403 | Relation fields only | Relation fields only | 403 |
| Buyer markets / create / delete / blasts / batch text | Full | 403 | 403 | 403 | 403 | 403 |
| Buyer follow-ups / events | Full | Buyer flag | 403/hidden | Yes | Yes | 403 |
| Buyer call logs / mock call / outbound call scope | Full | Buyer flag + team scope | 403 | Yes (own/team logs) | Yes | 403 |
| Buyer SMS conversations (read/mark-read/unread) | Full | Buyer flag | 403/hidden | Yes | Yes | 403 |
| Buyer 1:1 SMS send | Full | Buyer flag | 403 | Yes | Yes | 403 |
| Lead/agent SMS conversations | Full | Matching flags | Prospect only | Hidden | Prospect (+agent if set) | Agent only |
| SMS batch (prospect/agent) | Full | Scoped | Scoped | 403 | Scoped | Scoped |
| SMS batch (buyer) | Full | 403 | 403 | 403 | 403 | 403 |
| Contract draft/send (execution) | Full | Yes | 403 | 403 | 403 | 403 |
| Contract preview / custom HTML | Full / admin+MGR | Custom HTML MGR+ | Preview only | Preview only | Preview only | Preview only |
| Call recordings audio | Full | Team scope + domain | Own/team + domain | Own/team buyer only | Own/team allowed domains | Own/team agent only |
| Analytics activity/funnel/sources/operators | Full org | Org aggregates | Org aggregates | Org aggregates | Org aggregates | Org aggregates |
| Analytics team leaderboard | Full | Self+reports | 403 | 403 | 403 | 403 |
| List claim (prospect/agent/buyer) | All | Matching flags | Prospect only | Buyer only | Prospect + Buyer | Agent only |
| List delete (destructive bulk) | Yes | 403 | 403 | 403 | 403 | 403 |
| Trash empty/permanent delete (leads/agents/events) | Full | Scope tabs | Prospect | 403 (no prospect/agent) | Prospect | Agent |
| Audit log (`GET /api/admin/audit-log`) | Yes | 403 | 403 | 403 | 403 | 403 |

Notes:
- Deactivated or soft-deleted operators are rejected on every protected
  request via live operator reload (`get_current_user`), `/auth/me`, ingest
  API keys, outbound TwiML identity resolution, and recording audio.
- All records remain organization-scoped; cross-org lookups return 404/empty.
- Administrators always bypass scope checks and retain all existing
  operational capabilities.

---

## 5. Manual administrator verification checklist

Use the local dev stack (`DOTENV_FILE=.env.test`, `admin` /
`SEED_ADMIN_PASSWORD`) or a staging environment with synthetic accounts only.

### A. Admin baseline / no lockout
- [ ] Log in as an administrator; confirm all existing admin pages load
      (Team, Marketing, Billing, Buyers, Leads, Agents, Messages, Trash,
      Admin settings).
- [ ] In **Admin → Team**, create an employee with Prospect=on, Agent=off,
      Buyer=off. Confirm the new row shows only “Prospect Dialer”.
- [ ] Confirm the new-employee form defaults “Buyer / Disposition Access” to
      off.
- [ ] Try to change your own role from admin to employee (or deactivate the
      last active admin). Confirm the request is rejected (409) and your admin
      access still works. With a second active admin present, demotion works.
- [ ] Open `GET /api/admin/audit-log` while signed in as admin; confirm the
      employee creation and the buyer-scope toggle from step B appear with
      actor, target, timestamp and before/after values. Confirm a non-admin
      receives 403.

### B. Acquisition-only employee
- [ ] Create/edit an employee: Prospect=on, Agent=off, Buyer=off.
- [ ] Sign in in a private window. Confirm nav shows Leads/Prospects/Trash/
      Messages (Prospect tab only) and **no Buyers nav item**.
- [ ] Visit `/buyers` directly → redirected; `GET /api/buyers` → 403.
- [ ] Confirm buyer events do not appear in Calendar/agenda and buyer
      conversations are absent from Messages (explicit buyer filter → 403).
- [ ] Confirm leads, lead call logs, lead SMS, lead follow-ups and seller
      communications work normally.
- [ ] Confirm SMS batch to buyer kind is rejected (admin-only) and list
      claiming of a BUYER list → 403.

### C. Disposition-only employee
- [ ] Create/edit an employee: Prospect=off, Agent=off, Buyer=on.
- [ ] Sign in in a private window. Confirm nav shows Buyers and Messages
      (Buyers tab only); no Leads/Prospects/Trash/Agents nav.
- [ ] Buyers page loads the buyer directory, buyer lists claimable, buyer
      details visible, buyer follow-ups/events visible and editable.
- [ ] Place a mocked buyer call and confirm it succeeds; a mocked lead/agent
      call returns 403.
- [ ] Open a buyer profile → **Edit**: name/phone/email/type/mailing/notes
      save successfully; the **Markets** editor is not shown. Submitting a
      `markets` PATCH via API returns 403. Confirm Add Buyer / Delete /
      Batch Text / Blast buttons are absent, and their API calls return 403.
- [ ] Buyer SMS conversation opens in Messages; reply sends (1:1); buyer
      batch/blast approval remains blocked (403).
- [ ] Confirm lead/seller endpoints (`/api/leads`, lead communications, lead
      events) and agent endpoints return 403/hidden.
- [ ] Confirm call recordings: own buyer call recording plays; another
      employee's recording returns 404; seller/agent recordings return 403.

### D. Combined employee and manager
- [ ] Set an employee Prospect=on, Buyer=on, Agent=off; confirm both
      acquisition and disposition surfaces work and lists of both types are
      claimable.
- [ ] Log in as a manager with a direct report; confirm call logs, SMS
      conversations and recordings for the direct report are visible within
      allowed domains, team analytics loads, and another team's data is
      absent.

### E. Deactivation and credentials
- [ ] With an employee signed in, have the admin deactivate that account.
- [ ] Confirm the employee's next API call returns 401 and the UI redirects
      to login.
- [ ] Confirm their previously issued token fails on recording audio and any
      outbound TwiML call identity is rejected.
- [ ] Confirm any ingest API key created by the deactivated operator is
      rejected (401).
- [ ] Reactivate the account and confirm a fresh login works.

### F. Organization boundaries and admin-only areas
- [ ] As an admin of org A, attempt to read/update an org B operator, buyer,
      list or event id → 404/empty, never data.
- [ ] As a disposition employee, attempt org settings PATCH, team
      management, marketing wizard, billing read/write, API-key admin,
      distribution config, contract draft/send and bulk SMS → 403 RFC 7807.
