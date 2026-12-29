# Phase 2D — Unified Post-Call Outcomes and Disposition Workflow

Status: implemented on stacked branch `feat/phase2d-post-call-outcomes` (targets
`feat/phase2c-callback-management`). Phase 2D only: Messages/Texted Back
redesign remains Phase 2E, contact communication timelines/calendar depth
Phase 2F, dynamic queues Phase 3, and analytics dashboard redesign a later
dedicated phase.

## Architecture and implementation decisions

### 1. Single canonical outcome vocabulary and separation of concepts

- Reused the existing 10 canonical `business_outcome` values from migration
  094 (`no_answer, voicemail, busy, failed, wrong_number, brief_contact,
  productive_conversation, requested_callback, not_interested,
  do_not_contact`) as the shared vocabulary for agents, buyers, seller
  prospects, and unknown callers. Context differences change button ordering
  and available secondary actions only.
- Call results stay layered:
  - provider/system technical result (`provider_status`, `disposition` mirror),
  - human contact / business outcome (`business_outcome`,
    `business_outcome_source`, `outcome_state`),
  - relationship change (`relationship_status_history` explicit action),
  - next actions (`events` with `event_purpose` + `source_call_log_id`,
    callback obligations),
  - meaningful interaction (`contact_meaningful_interactions`, source-linked).
- Appointment booking, qualification, relationship changes, opportunity
  creation, and offers remain independent, attributable actions; they are not
  outcome values.

### 2. Automatic technical outcomes (zero-click)

- Reliable provider results auto-record through
  `PostCallService.record_automatic_technical_outcome`:
  - provider no-answer → `no_answer` + existing No Answer queue mechanics,
  - AMD / mock-confirmed voicemail → `voicemail` + existing VM Drop queue
    mechanics,
  - busy → `busy` (no list/counter penalty),
  - failed/canceled → `failed` (no list/counter penalty).
- Queue mechanics run only for `call_context='queue'` (Power Dialer queue
  calls). `adhoc`, `direct`, `callback`, and `inbound` contexts never mutate
  campaign lists or queue counters. Mechanics run exactly once inside the
  same row-locked transaction as the outcome write.
- AMD and late provider callbacks never overwrite an employee-confirmed
  outcome. Provider failures never increment no-answer counters or move lists.
- Provider status vocabulary matches migration 094 (`no_answer` underscore).

### 3. Required outcomes and persistence

- `call_logs.outcome_state` (`not_required` / `required` / `recorded`) tracks
  connected calls needing human classification. Outbound dispatch/mock start
  and accepted inbound calls set `required`; auto technical outcomes and
  employee submissions set `recorded`; missed inbound calls remain callback
  obligations with `not_required` and no fabricated outcome.
- Power Dialer auto-advance is gated until the call outcome is resolved
  (successful submission or reliable automatic technical result).
- Direct/inbound calls use a persistent global host (`PostCallHost`) with a
  server-backed "Outcomes pending" indicator/list; minimizing keeps the call
  in `outcome_state='required'` across navigation, refresh, logout, and new
  sessions. Per-call drafts persist in localStorage.
- The host stacks above Calls drawers; the incoming call modal stacks above
  the host (`z-[10000]`) so an outstanding outcome never blocks answering a
  new inbound call.

### 4. Coordinated transactional submission and idempotency

- New modular backend domain `backend/post_call/` (router, schemas, service)
  keeps telephony and callback service files from growing further.
- `POST /api/post-call/outcomes` executes one transaction with a
  `SELECT ... FOR UPDATE` lock on the call row:
  outcome + append-only communication note + meaningful interaction + contact
  association/creation + phone classification + event scheduling + explicit
  relationship/lead-assignment update + callback resolution/creation + DNC
  suppression/dismissal + audit/idempotency row.
- Idempotency: client submission id (`Idempotency-Key` header) stored in
  `call_outcome_submissions` under a unique `(COALESCE(organization_id,''),
  idempotency_key)` index. Replays return the stored result with
  `idempotent_replay=true`; no duplicate notes, events, meaningful rows,
  obligations, or suppressions. A second submission without a key on an
  employee-recorded outcome returns 409 and directs to correction.
- Failures roll back the entire submission; the frontend preserves contact,
  notes, selections, and draft, reusing the same idempotency key on retry.

### 5. Corrections and audit

- `POST /api/post-call/calls/{call_id}/correction` requires a non-empty reason.
  Allowed actors: the recording employee, the call's employee when correcting
  an automatic outcome, and managers/admins within scope.
- `call_outcome_submissions` stores previous/new outcome, previous source,
  actor, timestamp, correction reason, payload, and result. Calls detail shows
  the outcome history.
- Correction side effects reuse the same transactional submission appliers:
  - Correcting to **Do Not Contact** requires an explicit confirmed
    `do_not_contact` action; it atomically applies the organization-wide
    all-channel suppression (idempotently), sets only the linked contact's
    DNC flag, dismisses applicable outstanding callbacks with audited
    `do_not_contact` reason and reconciles linked events, and records the
    correction audit with applied action results.
  - Correcting to **Requested Callback** creates a new `requested_callback`
    obligation or links an existing open obligation for the call/contact/phone
    (preventing duplicates), optionally schedules it with timezone, and
    optionally assigns it to an active authorized employee; linked callback
    events carry `event_purpose='callback'`, booking attribution, and the
    source call log id.
  - Correcting **away from Do Not Contact** never revokes the suppression or
    clears the entity flag automatically; administrators must revoke through
    the existing suppression administration path. Other independent actions
    (events, relationship history, obligations, suppressions) are never
    silently reversed.
- Correcting meaningful attribution creates or removes the source-linked
  meaningful interaction and recomputes contact maintenance timestamps.
- Corrections replace the compatibility `disposition` mirror consistently.

### 5a. Environment safeguards

See `docs/ENVIRONMENT_SAFETY.md`: explicit `APP_ENV` identification plus
database-target validation now gates every connection helper, migration/
initialization/seed path, operational script, and PostgreSQL test fixture, with
explicit production write confirmation (`ALLOW_PRODUCTION_DATABASE_WRITES=true`).

### 6. Meaningful-interaction rules

Implemented centrally in `post_call.service.compute_meaningful` and mirrored
in `frontend/src/lib/postCall.ts`:

| Outcome | Meaningful |
|---|---|
| Productive Conversation | Automatic `true` |
| Requested Callback | Only with explicit substantive-conversation confirmation |
| Not Interested | Only with explicit substantive-conversation confirmation |
| Brief Contact | Never |
| Wrong Number | Never |
| Do Not Contact | Never |
| Technical outcomes | Never |

One source-linked record per call (`source_type='call'` with the call SID,
using the existing unique index); seller prospects use the same shared
`record_meaningful_interaction` infrastructure. Brief vs Productive guidance
is shown in the form.

### 7. Relationships, ownership, appointments, and follow-ups

- No outcome automatically establishes or changes relationship status,
  ownership, buyer qualification, or lead assignment. Relationship updates are
  explicit actions routed through `apply_relationship_status_change` (Phase 1
  ownership/reason/history rules; auto-ownership only when the employee
  explicitly selects Nurture/Active on an unowned relationship).
- `Not Interested` remains distinct from `Disqualified` and `Do Not Contact`.
- Seller prospects keep assigned representative + stage/opportunity workflows;
  no seller relationship lifecycle was introduced.
- `events` gained `event_purpose` (`follow_up` / `appointment` / `callback`),
  `source_call_log_id`, `booked_by_operator_id`, `booked_at`,
  `rescheduled_at`, `reschedule_count`, `no_show_at`, and status `No Show`.
  Bookings for another active same-org employee set the event assignee without
  transferring relationship ownership; original booking attribution survives
  reassignment/rescheduling; no-show is not treated as completed; historical
  events are defaulted to `follow_up` and not retroactively classified.

### 8. Callback integration (reuses Phase 2C)

- When a connected call has an open Phase 2C callback obligation, the unified
  panel embeds the callback section and requires an explicit resolution:
  Resolve / Keep Outstanding / Schedule Next / Dismiss. Defaults are suggested
  by outcome but never submitted implicitly.
- Reuses `CallbackService.resolve`, `keep_outstanding`, `schedule_callback`,
  persistent-contact evidence validation, attempt recording, assignment, and
  event creation; `origin='requested_callback'` and new source role
  `requested_callback` create/link obligations from Requested Callback
  outcomes (scheduled when a time is agreed, otherwise unscheduled
  outstanding). Duplicate obligations/events are prevented by obligation
  merge/linking + submission idempotency.
- Technical unsuccessful callback attempts continue under Phase 2C rules and
  make no post-call prompt.
- The separate global `CallbackResolutionPrompt` is no longer mounted; the
  unified host/panel replaces it for calls. Manual obligation actions in the
  Calls workspace remain available.

### 9. Do Not Contact and suppression

- DNC requires explicit confirmation showing consequences (organization-wide
  all-channel suppression for the affected phone, contact DNC flag,
  outstanding callback dismissal, admin-only revocation).
- Creates an org-scoped `channel='all'`, `scope='all'` suppression through
  existing eligibility infrastructure; sets `do_not_contact=1` only on the
  explicitly identified linked contact (never other contacts sharing the
  number); dismisses applicable open callback obligations with audited
  `dismissal_reason='do_not_contact'` and reconciles linked events.
- Authorized employees can record DNC for calls in their existing scope; no
  general suppression-administration permissions were granted. Existing
  admin suppression endpoints remain the revocation path.
- DNC is independent of relationship status and preserves history.

### 10. Notes

- Post-call notes are stored as append-only `communication_notes` linked to
  the originating call and applicable obligation. General contact notes stay
  independent; retries/meaningful creation never duplicate notes.

### 11. Unknown callers

- Outcomes, internal notes, optional phone classification, DNC, requested
  callbacks, and optional existing-contact association or seller-prospect
  creation are supported. No CRM contact is created automatically.

### 12. Legacy compatibility and analytics

- Legacy disposition controls replaced by unified outcomes in Power Dialer;
  `Dead` removed from the dialer strip (Trash remains in contact details);
  `Call Again` remains as a queue action (now via the post-call panel's
  queue checkbox); `Texted Back` remains untouched for Phase 2E; relationship
  and opportunity actions remain accessible.
- `call_logs.disposition` is maintained as a compatibility mirror
  (human outcomes → `Answered`; technical mappings as before) while
  `business_outcome` is authoritative.
- Dialer retry gating and agent/buyer answered stats use structured outcomes
  with historical fallback; analytics conversation/contact formulas use
  dual-era definitions (structured human outcomes for new rows, legacy
  duration/disposition fallback for historical rows without fabricated
  outcomes). Wrong Number never counts as reaching the intended contact.
- New `GET /api/analytics/outcomes?period=daily|monthly|yearly|all` returns
  foundational totals and breakdowns by employee contribution, relationship
  ownership at call time, contact type, and descriptive responsibility
  metadata: outbound attempts, human contacts, productive conversations,
  meaningful interactions, requested callbacks, successful callbacks,
  appointments booked/assigned/completed/no-shows, DNC requests, wrong
  numbers, outstanding required outcomes. No dashboard redesign was done.
- Recording purge on legacy `disposition-cleanup('No Answer')` was left for
  old clients, but the new outcome workflow never calls it and never deletes
  recordings or clears recording references.

## Migrations

`backend/db/migrations/102_phase2d_post_call_outcomes.py` (additive,
idempotent; head after 101):

- `call_logs.outcome_state` (+ CHECK, indexes) and `call_logs.call_context`
  (+ CHECK, index); existing rows with `business_outcome` backfilled to
  `recorded`; unclassified historical rows untouched.
- `call_outcome_submissions` table (idempotency/audit, unique key index).
- `events`: `event_purpose`, `source_call_log_id`, `booked_by_operator_id`,
  `booked_at`, `rescheduled_at`, `reschedule_count`, `no_show_at`, expanded
  status CHECK with `No Show`, indexes.
- `relationship_status_history.source_call_log_id` (+ index).
- `communication_obligation_sources` source role `requested_callback`;
  `communication_obligations.dismissal_reason` includes `do_not_contact`.
- Baseline `db/connection.py` events status CHECK mirrored to include
  `No Show`.

## API additions / extensions

- `GET /api/post-call/context?call_id=|call_sid=` — contact/relationship/
  callback/outcome permissions context for the unified form.
- `POST /api/post-call/outcomes` — coordinated submission (Idempotency-Key).
- `POST /api/post-call/calls/{call_id}/correction` — audited correction.
- `GET /api/post-call/outstanding` — outstanding required outcomes.
- `GET /api/analytics/outcomes` — foundational outcome metrics.
- `GET /api/calls`/detail extended with `outcome_state`, outcome source,
  recorded-by name, call context, permissions, `outcome_required_count`,
  `outcome_state` filter, and `linked_actions` (events, relationship changes,
  suppressions, outcome submission history, meaningful interaction).
- Twilio:
  - `prepare-call` accepts `dial_mode` `queue|adhoc|direct`; direct calls
    store `call_context='direct'` and never trigger queue mechanics.
  - mock-call accepts `dial_mode`; `mock-call/{sid}/end` accepts
    `simulated_result=no_answer|voicemail|busy|failed` for deterministic dev
    QA of automatic technical outcomes; connected mock ends leave
    `outcome_state='required'`.
  - customer call-status callback handles terminal non-completed statuses
    (`no-answer`, `busy`, `failed`, `canceled`) via the shared automatic
    outcome path; AMD voicemail delegates outcome + queue mechanics to the
    same path.

## Remaining dependencies / deferred work

- Phase 2E: Messages and Texted Back redesign.
- Phase 2F: unified contact communication timelines and deeper Calendar
  integration (post-call already books follow-ups/appointments on the shared
  event model).
- Phase 3: dynamic campaign/queue redesign; `Call Again` stays a legacy queue
  move until then.
- Analytics KPI dashboard presentation is deferred; endpoints/data exist.
- Department-specific UI overhaul remains future work; departments and
  responsibilities stay descriptive metadata and existing authorization rules
  remain authoritative.
- Live Twilio account configuration was not changed; real provider status
  callback handling for `no-answer`/`busy`/`failed`/`canceled` is implemented
  in application code for deployment by the human gatekeeper.

## Verification (local dev, zero-cost mock mode)

- Backend: full `pytest` suite — **1272 passed** (isolated test infra:
  `.env.test` with `APP_ENV=test`, local testdb `localhost`, paid API keys
  blanked, `MARKETING_TEST_MODE=0`, `CALLBACK_WORKFLOW_ENABLED=false` so
  legacy-suite tests keep their expected defaults while Phase 2C/2D DB tests
  set their own flags).
- Frontend: `npx tsc --noEmit --pretty false` clean; `npm run test:run`
  **75 files / 517 tests passed**; `npm run build` succeeded.
- Regression tests added after review:
  - PostgreSQL (`test_phase2d_post_call_db.py`): correction to DNC requires
    explicit confirmation and atomically applies suppression/entity flag/
    callback dismissal/event reconciliation/audit; correction to Requested
    Callback creates or links exactly one obligation with optional schedule
    and assignee; idempotent replay; correcting away from DNC preserves
    suppression and entity flag; correcting away from Requested Callback
    preserves obligation/event.
  - Environment safeguards (`test_environment_guard.py`, 13 tests):
    missing/invalid/conflicting `APP_ENV` fails closed; non-production refuses
    production/managed/ambiguous targets before any connection; production
    write/migrate/seed requires explicit `ALLOW_PRODUCTION_DATABASE_WRITES=true`;
    `init_database`, `get_db_context`, config validation, seed scripts, and
    test fixtures never call `asyncpg.connect` on unsafe/missing config; all
    DB-touching scripts carry guards; deployment docs/workflow updated. No test
    connects to production.
  - Frontend (`useCallOutcomeEditor.test.tsx`, 5 tests): DNC confirmation
    gating + action payload, outcome-switch reset, Requested Callback optional
    schedule/timezone/assignee payload, unscheduled assignee-only correction,
    failed-submission field preservation + stable idempotency key reuse.
- Playwright QA against local stack (mock Twilio mode) using
  `backend/scripts/seed_phase2d_qa.py` (idempotent local testdb seed; QA logins
  `phase2.qa.rep.a` / `phase2.qa.rep.b` with the dev admin password).
  Screenshots are in `backend/docs/phase2d-qa/`:
  1. Power Dialer technical auto-advance after zero-click No Answer:
     `qa-01-dialer-auto-outcome.png` — notice "Recorded automatically: No
     Answer — moving to next contact.", queue advanced from 1 of 2 to 2 of 2.
  2. Productive conversation with explicit relationship update:
     `qa-02-productive-relationship.png`.
  3. Appointment booking for another representative (rep-b) from rep-a's
     Power Dialer call with relationship ownership unchanged:
     `qa-03-appointment-other-rep.png`.
  4. Buyer post-call workflow (unified host from outstanding outcome):
     `qa-04-buyer-post-call.png`.
  5. Seller prospect post-call workflow:
     `qa-05-seller-post-call.png`.
  6. Unknown inbound caller with optional seller-prospect creation:
     `qa-06-unknown-inbound-caller.png` (verified the call linked to the new
     lead and meaningful interaction recorded).
  7. Requested Callback creation + unified callback resolution:
     `qa-07a-requested-callback-create.png`,
     `qa-07b-callback-resolution.png` (obligation created
     `origin=requested_callback`, scheduled, resolved with successful contact).
  8. DNC explicit confirmation: `qa-08-dnc-confirmation.png` (Save disabled
     before confirmation, enabled after; org-wide all-channel suppression
     created, linked buyer `do_not_contact=1`).
  9. Outstanding outcomes filter + audited correction workflow:
     `qa-09a-outstanding-outcomes-filter.png`,
     `qa-09b-outcome-correction.png` (Calls filter returned 1 of 1;
     correction productive → brief with reason; meaningful row removed;
     correction row stored with previous/new outcome, actor, time, reason).
  10. Calls detail outcome attribution + linked actions timeline (appointment,
      relationship change, meaningful interaction, outcome history):
      `qa-10-calls-detail-linked-actions.png`.
- Additional DB verification: QA seed + Playwright flows confirmed
  `GET /api/analytics/outcomes?period=monthly` returned
  `{outbound_attempts:12, human_contacts:9, productive_conversations:6,
  meaningful_interactions:10, requested_callbacks:1,
  successful_callbacks:1, appointments_booked:3, appointments_assigned:3,
  dnc_requests:1, wrong_numbers:0, outstanding_required_outcomes:1}` with
  employee/owner/contact-type/responsibility breakdowns.
