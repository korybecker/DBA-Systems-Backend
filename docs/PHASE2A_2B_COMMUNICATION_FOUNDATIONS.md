# Phase 2A & 2B — Communication Foundations and Centralized Calls

Status: implemented and verified. This document covers only Phase 2A
(communication foundations) and Phase 2B (centralized Calls workspace).
Callback routing/resolution, post-call outcomes, Messages resolution, and
contact integration remain for Phase 2C–2F.

## 1. Scope delivered

### Phase 2A — Communication foundations
- Additive migrations for call attribution/snapshots, organization number
  mappings, phone associations/classifications, intake exceptions,
  communication obligations, evidence/audit tables, append-only notes, and a
  conservative legacy review queue.
- Canonical organization-aware phone identity resolver.
- Organization resolution from receiving business number / messaging service,
  with single-organization fallback and an idempotent intake-exception queue.
- Shared obligation service with callback and message-response kinds:
  creation/merge, atomic assignment, attempts, resolution, dismissal,
  reopening, evidence links, and append-only audit events.
- Append-only communication notes.
- Conservative, idempotent legacy callback-list backfill and read-only report.
- New call records now capture organization, phone/contact snapshot, provider
  status, actor UUIDs, and relationship-owner-at-call snapshot. Inbound missed
  fallback now records its missing/busy disposition for all caller types.

### Phase 2B — Centralized Calls workspace
- Backend `GET /api/calls` global organization-scoped history with server-side
  pagination, search, filters, visibility rules, and RFC 7807 errors.
- Read-only grouped callbacks at `GET /api/calls/needs-callback` and
  `GET /api/calls/obligations/{id}`.
- Call detail at `GET /api/calls/{id}` with contact context, canonical phone
  candidates, existing notes, linked callback work, recent calls/messages, and
  authorized recording metadata.
- Authorized filter options at `GET /api/calls/filter-options`.
- New **Calls** page under Execution beside Calendar and Messages with primary
  views, responsibility/search/date controls, secondary filters, dense table,
  grouped Needs Callback view, contextual details panel, recording playback,
  and navigation to contacts/Messages.
- Backend recording authorization tightened for organization checks and
  unknown/unlinked recordings (admin-only).

## 2. Migrations and schema

### `094_communication_identity_and_attribution`
Extends existing `call_logs` additively:

- `organization_id`, `contact_phone`, `contact_phone_key`,
  `contact_name_snapshot`, `from_phone_key`, `to_phone_key`
- `provider_status`, `answered_at`, `ended_at`
- `initiated_by_operator_id`, `answered_by_operator_id` (operator UUIDs;
  legacy `operator_id` username remains for compatibility)
- `relationship_owner_operator_id_at_call`
- `business_outcome`, `business_outcome_source`, `outcome_recorded_at`,
  `outcome_recorded_by_operator_id` (columns prepared for Phase 2D; no new
  outcome workflow activated yet)
- `context_list_id` (optional call-context snapshot for Campaign filtering)
- Indexes and CHECK constraints for the new vocabulary.

New tables:

- `organization_communication_numbers` — maps receiving phone keys and/or
  messaging-service SIDs to an organization. Partial unique indexes prevent an
  active number/service from mapping to multiple organizations.
- `contact_phone_associations` — explicit/manual phone-to-contact associations
  (supplements entity primary/secondary/potential-contact numbers).
- `communication_phone_classifications` — org-scoped persistent
  spam/wrong-number/vendor/unrelated classifications; wrong-number can be
  association-specific. DNC remains in the existing suppression system.
- `communication_intake_exceptions` — restricted idempotent queue for
  unresolved organization/ingress events.

Backfill performed in this migration only when verifiable:

- `call_logs.organization_id` from linked lead/agent/buyer.
- Legacy outbound `operator_id` username → `initiated_by_operator_id` only
  when exactly one operator matches within the call organization.
- Legacy inbound `operator_id` username → `answered_by_operator_id` only when
  unambiguous. No ownership, campaign, responsibility, resolution, or outcome
  is fabricated.

### `095_communication_obligations`
New tables:

- `communication_obligations` — shared work item with `kind`
  (`callback`, `message_response`) and fixed channel-specific states.
  - Callbacks: `needs_callback`, `scheduled`, `resolved`, `dismissed`.
  - Message responses: `needs_response`, `awaiting_reply`, `resolved`,
    `dismissed`.
  - Unique partial indexes enforce one open callback per
    `(organization, phone_key, context_key)` and one open message-response
    obligation per conversation.
  - Callback responsibility is stored on the obligation. Message-response
    obligations intentionally do NOT store an assignee; `sms_conversations`
    remains the single authoritative assignment source.
  - State-specific constraints require resolution/dismissal timestamps,
    dismissal reasons, explanatory text for `other`, and schedule evidence.
- `communication_obligation_sources` — evidence links to every underlying
  missed call/message/event/resolution (a source row can belong to one
  obligation per role).
- `communication_obligation_events` — append-only created/state/assignment/
  attempt/schedule/resolution/dismissal/reopen/source/notification audit.
- `communication_legacy_review` — reviewable queue for legacy callback-list
  entries that lack reliable evidence or a usable phone/organization.
- `communication_notes` — append-only notes linked to call, conversation,
  obligation, and optional contact snapshot.

Legacy backfill is conservative and idempotent:

- Only contacts on the four callback lists are considered.
- An obligation is created only when there is at least one inbound missed/busy
  call with no later answered call or meaningful interaction.
- All unresolved missed calls become sources; context key is entity-scoped so
  distinct contacts sharing a number are not arbitrarily merged.
- The obligation is assigned only to an active owner/assigned representative
  in the same organization; otherwise it is unassigned.
- List entries without missed-call evidence, missing phone, or missing
  organization are preserved in `communication_legacy_review` rather than
  discarded.
- Entries demonstrably addressed afterward create no obligation or review row.
- `Call Again` and `Texted Back` lists are untouched. No `list_id` retirement
  occurs in Phase 2A/2B.

## 3. New backend modules

| Module | Purpose |
|---|---|
| `communications/identity.py` | Canonical `PhoneIdentityService` and `CommunicationOrganizationService` (mapping, single-org fallback, intake exceptions) |
| `communications/obligations.py` | Shared `CommunicationObligationService` with atomic create/merge, assign/release/delegate authorization, acknowledge, attempts, resolve, dismiss, reopen, message-response transitions, and evidence/audit |
| `communications/notes.py` | Append-only `CommunicationNoteService` |
| `calls/constants.py`, `schemas.py`, `service.py`, `router.py` | Phase 2B Calls vertical slice |
| `core/phone.py` reuse | Normalization/phone-key SQL expression; no parallel normalization |
| `twilio_integration/service.py` | Captures Phase 2A snapshots during inbound ring, missed fallback, inbound attribution, outbound preparation, and mock calls |
| `twilio_integration/router.py` | Recording authorization now enforces organization and unknown/unlinked admin-only rule |

### Phone identity behavior

`PhoneIdentityService.resolve(phone, organization_id, context_entity=...)`:

- Evaluates agent primary and secondary phones (excludes `phone_type=broker`),
  buyer phone, lead owner phone and `potential_contacts`, and explicit
  associations.
- Is organization-scoped and returns all candidates with match sources.
- Deduplicates the same contact matched by multiple sources.
- Marks multiple agent matches as `shared_line` and does not silently select.
- Selects automatically only for a single unambiguous candidate or an explicit
  existing communication context.
- Never silently chooses an entity type by priority.

This resolver is wired into Calls detail context. Messaging/caller-lookup
routing still uses their legacy paths until their authorized milestones; the
resolver is ready for Phase 2C/2E to unify those paths.

### Organization resolution behavior

`CommunicationOrganizationService.resolve_inbound(to_phone, messaging_service_sid)`:

1. Explicit active mapping by messaging-service SID.
2. Explicit active mapping by normalized phone key.
3. Conflicting phone/service mappings return unresolved.
4. Falls back only when exactly one approved, non-demo, non-training
   organization exists.
5. Unresolved events can be stored idempotently in
   `communication_intake_exceptions`.

The existing unknown-call auto-prospect workflow remains unchanged in Phase
2A/2B by design (retired in Phase 2C); the resolver/exception path is ready
for that migration.

## 4. API contracts

All endpoints require authentication and return RFC 7807 problem details on
errors (`forbidden`, `not-found`, `validation-error`).

### `GET /api/calls`
Query parameters:

- `page` (default 1), `per_page` (1–100, default 25)
- `view`: `all` | `missed` | `inbound` | `outbound` | `unknown`
- `responsibility`: `all` | `my_calls` | `my_relationships` |
  `assigned_to_me` | `unassigned` | `team` | `employee`
- `operator_id` (required with `employee`, validated against scope)
- `date_from`, `date_to` (ISO date or datetime; historical calls default to
  the last 30 days when both are omitted)
- `contact_type`: `agent` | `buyer` | `lead` | `unknown`
- `direction`: `inbound` | `outbound`
- `outcome`: a Phase 2D business outcome slug (only actually recorded outcomes
  match; legacy dispositions are never converted into fabricated outcomes)
- `resolution_status`: `needs_callback` | `scheduled` | `resolved` |
  `dismissed` | `none`
- `campaign` (list id; call context snapshot or current contact membership)
- `market` (`"City, ST"` or `"ST"`)
- `relationship_status`
- `q` (contact name or phone)

Response: `{ items, total, page, per_page, pages }`. Each row includes
contact/type, direction, result code/label (legacy-compatible), employee,
timestamp, duration, recording availability/authorization, contact context
restriction, open callback indicator, and missed flag.

### `GET /api/calls/needs-callback`
Same pagination; supports `responsibility`, `operator_id`, `contact_type`,
`campaign`, `market`, `relationship_status`, `q`, and optional
`date_from`/`date_to`. **No default date window**: outstanding work remains
visible regardless of age unless the caller explicitly filters dates.

Response items are grouped callback obligations with `source_count` (missed
calls), first/most recent missed timestamps, first-required-attention clock,
attempt count/last attempt, assignee, relationship owner/status, state, schedule
and derived overdue flag.

### `GET /api/calls/{id}` and `GET /api/calls/obligations/{id}`
- Call detail: call context, linked obligations, notes, recent visible
  calls/messages, associated lead/agent/buyer context, and recording metadata.
- Obligation detail: grouped read-only callback plus its visible underlying
  call records and notes.
- Recording SID is returned only when the caller is authorized; otherwise
  `recording_available` and `recording_authorized` communicate the restriction.

### `GET /api/calls/filter-options`
Returns authorized operators, campaigns, markets, contact types, outcomes,
resolution statuses, relationship statuses, and directions.

### Existing recording endpoint
`GET /api/twilio/recordings/{recording_sid}/audio` preserves domain/operator
authorization, now also checks organization and denies unlinked/unknown
recordings to non-admins; org-scoped admins require a verifiable call
organization (platform admins may review legacy rows with no organization).

## 5. Authorization and visibility

Calls access: admins and operators with at least one of
`prospect_dialer_access`, `agent_dialer_access`, `buyer_dialer_access`, or
`receives_inbound_calls`. Training-restricted/context requests are blocked by
the existing `/api/calls` prefix exclusion in `core/deps.py`; demo read access
is preserved and no mutating Calls endpoints were added.

Row visibility:

| User | Visible calls |
|---|---|
| Employee | Own initiated/answered calls; calls on relationships currently owned/assigned to them (domain-scoped); calls linked to open obligations assigned to them; authorized unassigned callback work in domains they can access; unidentified calls only if inbound-eligible |
| Manager | Own visibility plus authorized direct reports' activity/owned relationships/assigned work (domain-scoped) |
| Administrator | Organization-wide; platform admin (`organization_id=None`) can see all organizations |
| Inbound-only | Authorized unidentified calls in the organization and own handled calls; own known-contact activity retains call details but contact context and recordings remain domain-restricted |

- Explicit `contact_type`/`operator_id` filters outside scope return 403.
- Cross-organization details return 404.
- Recording authorization remains operator/team/domain/org based; assignment
  alone never grants recording access.
- `receives_inbound_calls` is now returned by `/api/auth/me` and the user
  identity for Calls gating.

## 6. Compatibility mechanisms

- Legacy `call_logs.operator_id` and `disposition` remain intact; new UUID and
  provider/outcome columns are additive. Existing analytics using legacy
  dispositions continue to work.
- Legacy dispositions map to read-only result labels in Calls
  (`No Answer`, `No Answer (VM Drop)`→Voicemail, `Answered`/`Follow-up`,
  `missed`, `busy`). `business_outcome` remains NULL unless actually recorded.
- Legacy callback lists are untouched as operational lists in 2A/2B; the
  migration only creates obligations for reliable evidence and a review queue
  for ambiguous entries. No list writes were removed or redirected yet.
- Both legacy and new call/message insert paths still work; existing
  telephony, number rotation/sticking, forwarding, SMS assignment, and
  analytics tests pass.
- Phone resolver/association tables are additive and do not alter existing
  inbound ring targets or auto-prospect creation in this phase.
- `CallService` duplicate name exists in `twilio_integration` (provider
  service) and `calls` (read service); modules are separate and not aliased.

## 7. Historical backfill and local report

Run the read-only report:

```powershell
$env:DOTENV_FILE='.env.test'
backend\venv\Scripts\python backend\scripts\report_phase2_backfill.py
```

Local dev DB after migration + QA seed (2026-12-27):
- Migrations 094 and 095 applied.
- `call_logs`: 34 rows, all with `organization_id`; 23 outbound UUID callers
  and 6 inbound answerers backfilled from unambiguous legacy usernames; 10
  relationship-owner snapshots captured for new QA rows.
- Obligations: 3 open callback obligations (QA seed) with 5 sources and 9
  audit events.
- Legacy callback review: 0 rows in local dev (no eligible legacy list
  entries); automated PostgreSQL test exercises reliable conversion, addressed
  skip, missing-evidence review, missing-phone review, source linking, and
  idempotent rerun.
- QA phone association: 1; organization number mapping: 1.
- No historical ownership/responsibility/resolution/outcome was fabricated.

## 8. Local QA data and manual verification

Seed (idempotent, local test DB only):

```powershell
$env:DOTENV_FILE='.env.test'
backend\venv\Scripts\python backend\scripts\seed_phase2_qa.py
```

QA logins (same password as seeded dev admin, `SEED_ADMIN_PASSWORD`):
- `phase2.qa.manager` (manager; team includes QA reps/inbound)
- `phase2.qa.rep.a`
- `phase2.qa.rep.b`
- `phase2.qa.inbound` (inbound-only, no dialer scopes)

Seed contents:
- Three missed calls for QA Agent Alpha grouped into one callback with 3
  sources (including a >30-day-old missed call).
- Unassigned unknown callback for `6155559999`; associated-number unknown call
  `6155559399` matching a lead co-owner phone association.
- Agent/buyer/seller calls across inbound/outbound, missed, answered,
  unsuccessful (`No Answer`, VM drop), productive conversation, coverage by
  another rep, old-date call (>30 days), and unknown handled by inbound-only.
- One pending SMS conversation with inbound/outbound messages, one meaningful
  interaction for a productive call, and one communication note.

Manual verification steps:
1. Start backend with `DOTENV_FILE=.env.test` and frontend `npm run dev`.
2. Log in as `phase2.qa.manager`, open **Execution → Calls**.
3. Confirm default All Calls shows the last 30 days with the dense table and
   no dashboard/console errors.
4. Open **Needs Callback**: verify 3 grouped callbacks, QA Agent Alpha shows
   3 missed calls with first/missed timestamps and QA Rep A; note no
   resolution/assignment controls.
5. Click the QA Agent Alpha group and confirm the read-only details panel plus
   three underlying missed calls; clicking one opens call detail with contact
   context, candidates, messages, notes, and callback summary.
6. Click **Unknown Callers** and confirm unknown rows open details with Call
   action, no Text link, and matched-contact candidate context where a number
   matches an existing contact.
7. Open a rep-handled call (e.g. QA Agent Beta) as manager and confirm
   authorized **Load recording** appears.
8. Log in as `phase2.qa.inbound` and confirm Calls opens, shows unidentified
   work, and does not show general agent/buyer/seller calls.
9. Confirm existing Messages, Power Dialer, Leads, and Calendar pages still
   load and work.

Playwright verification completed against local dev: Calls list loaded with
13 calls; Needs Callback rendered 3 grouped rows (QA Agent Alpha with 3 missed
calls, responsible QA Rep A); obligation detail read-only panel and underlying
call navigation worked; unknown-caller detail had no Text link; manager saw
authorized recording control for a team-handled call; inbound-only login saw
only its 3 unidentified/own calls with no QA agent/buyer/seller rows.
Mobile/responsive layout was not separately screenshot-verified; CSS uses the
existing responsive primitives.

## 9. Test evidence

Run date: 2026-12-27.

Backend (PostgreSQL-backed tests included; paid keys unset, dummy JWT config):
```powershell
$env:DOTENV_FILE='.env.test'; $env:MARKETING_TEST_MODE='0'
$env:SECRET_KEY='test-secret-key-for-pytest-only'; $env:ALGORITHM='HS256'
backend\venv\Scripts\python -m pytest -q
```
Result: **1204 passed**, 243 warnings (pre-existing deprecation/JWT length
warnings).

New backend tests:
- `test_phase2_calls_api.py` — route ordering, RFC 7807 mappings, query/envelope
  contract, training exclusion.
- `test_phase2_communication_db.py` — migration DDL idempotency, phone
  resolver primary/secondary/ambiguous/broker/association/cross-org, org
  resolution/mapping conflict/idempotent exception, obligation merge/assign/
  attempts/resolve concurrency/dismiss/reopen/notes, message-response lifecycle,
  conservative idempotent legacy backfill, Calls visibility matrix/filters/
  details/recordings, inbound missed snapshot capture, mock-call snapshot.
- Updated provider test fakes for new snapshot queries/SQL; existing
  telephony/SMS/analytics/access/academy/demo/Phase 1 tests all pass.

Frontend:
```powershell
cd frontend
npx tsc --noEmit --pretty false
npm run test:run
npm run build
```
Result: tsc clean; **502 tests passed (69 files)**; production build succeeded
(1,082 kB JS / 171 kB CSS, pre-existing chunk-size warning only).

Semgrep (`p/owasp-top-ten`) scan of all changed/new backend and frontend files:
**0 findings**. Two pre-existing findings in modified files were annotated as
false positives with rationale: operator UUID logging in `auth/service.py`
(no credential is logged) and test-only mock JWT payload decoding in
`test_twilio_mock.py` (production paths verify JWTs).

New frontend tests:
- `src/hooks/useCalls.test.tsx` — 30-day default, Needs Callback date
  semantics, Specific Employee default, list/detail 403 restricted states.
- `src/components/presenters/CallsPresenter.test.tsx` — table rows/selection,
  grouped callback rows without resolution controls, collapsed secondary
  filters, restricted state.
- `src/components/presenters/CallsDetailsPanel.test.tsx` — contact context,
  candidates, notes, recording authorized/restricted, working Call/Text/contact
  links, unknown no-Text rule, read-only callback panel.

## 10. Dependencies remaining for Phase 2C–2F

- **2C Callback management/routing**: wire missed inbound + explicit callback
  creation to `CommunicationObligationService`; switch fallback/ring routing to
  canonical resolver; assign to active owner with lead-assigned-representative
  precedence; replace list callback moves; unknown caller associate/create
  actions; persistent number classification; operational exception/admin queue
  and multi-tenant ingestion; deactivation handling; callback assignment/
  resolution APIs/UI, notifications, overdue processing, scheduled-event sync.
- **2D Post-call outcomes**: outcome recording API/UI across dialer/manual/
  inbound/callback; provider/AMD separation; transactional side effects;
  DNC/relationship/follow-up/meaningful-interaction actions; legacy analytics
  compatibility mapping/query updates; required-outcome tracking.
- **2E Messages/dialing interruption**: response-state wiring using
  `record_inbound_message`/`record_outbound_message`; automated/batch/opt-out
  classification; assignment/deactivation; explicit cross-channel resolution;
  contact-level dialing hold replacing Texted Back list writes; Messages UI
  resolution controls/filters and badges.
- **2F Contact integration/retirement**: compact shared Communication section
  on Agent/Buyer/Lead surfaces, buyer call/text entry points, outstanding
  indicators/prefilled links, notification dedupe/badges, legacy callback list
  read-only transition and retirement, final backfill/cleanup.
- Global future dependencies: timeline/opportunity/My Work analytics will read
  these obligation/activity/audit fields; department workspaces should filter
  the same shared tables/services rather than duplicating communication data.

## 11. Deliberately not built in 2A/2B

- No runtime callback obligation creation from webhooks, callback assignment/
  resolution UI/API, scheduled-event synchronization, or overdue notifications.
- No post-call outcome workflow or new call outcome UI (columns only).
- No Messages resolution state activation, dialing holds, or Texted Back
  retirement.
- No unknown-caller auto-prospect removal/identification actions (foundations
  and read-only candidate display only).
- No department ACLs/workspaces, My Work dashboard, analytics dashboards, or
  contact profile redesign.
- No unified communication inbox or generalized workflow engine.
