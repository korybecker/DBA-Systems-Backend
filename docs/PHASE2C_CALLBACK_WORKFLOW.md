# Phase 2C — Callback Operations, Routing and Legacy Transition

This document covers deployment, controlled activation, verification and rollback for
Phase 2C. It is authored for the code on this branch; Phase 2A/2B migrations 094/095
remain untouched and update 096 is additive.

## Scope delivered

- Migration 096: callback attribution/scheduling/merge columns, relationship-owner
  snapshot, expanded source/event/review vocabularies, phone-level + entity-level
  reservations, operator occupancy for routing availability, call handling/review/
  recording-duration columns.
- Migration 097 (correction pass): reservation confirmation/audited-release fields
  (`confirmed_at`, `released_by_operator_id`, `release_notes`), scheduled-attempt
  occurrence marker (`last_attempt_scheduled_for`), and missing sticky caller-ID
  columns on leads/agents used by the real outbound dialing path.
- Migration 098 (second correction pass): atomic outbound initiation marker
  (`contact_reservations.initiation_call_sid`, `initiation_started_at`).
- Backend callbacks domain (`backend/callbacks/`): authorized lifecycle mutations
  (claim/assign/release/schedule/reschedule/cancel/note/resolve/dismiss/reopen),
  association/correction/creation, persistent phone classifications, forwarded-call
  review, legacy review, summary counts, overdue processor, legacy reconciliation.
- Telephony: true staged priority ring configuration (`CALLBACK_PRIORITY_RING_SECONDS`
  default 10, `CALLBACK_POOL_RING_SECONDS` default 15), canonical receiving-number org
  resolution, canonical caller identity, availability (active + inbound-enabled + fresh
  presence + not busy), offline forwarding classified as `forwarded_unconfirmed`,
  voicemail recording duration separated from live duration, terminal/out-of-order
  guarded fallback, unknown callers no longer auto-created as prospects, callback
  return attempt recording linked to provider-initiated customer leg.
- Events: one active linked non-recurring follow-up per scheduled callback, atomic
  reschedule/reassign/complete/cancel/trash synchronization, permanent-delete guard.
- Concurrency: phone+entity reservations for callback/inbound/campaign/direct,
  campaign queues skip outstanding callback obligations (including future scheduled),
  legacy callback list dialing disabled while the workflow is active, atomic
  claim-on-return and informative conflict responses.
- Notifications: callback catalog events, occurrence-aware dedupe, repeated-missed
  update-in-place (no new notification per repeated call), 15-minute overdue grace
  with immediate derived overdue state, deactivation notifications to management.
- Frontend: actionable Calls workspace tabs/counts/filters/rows/details/modals/timeline,
  Calls badge distinct from bell unread/historical missed, global lightweight post-call
  callback resolution prompt, forwarded-call review actions, legacy callback sidebar
  redirects to filtered Calls views, timezone-aware Calendar/contact event updates.
- QA: `backend/scripts/seed_phase2_qa.py` now also seeds Phase 2C scenarios (scheduled
  overdue, upcoming scheduled, DNC/restricted, forwarded-unconfirmed, ambiguous legacy
  review) alongside Phase 2A/2B data.

## Configuration

All settings are environment-driven; no organization IDs or business numbers are
hardcoded in runtime code.

| Variable | Default | Purpose |
|---|---|---|
| `CALLBACK_WORKFLOW_ENABLED` | `false` | Controlled activation switch. Off preserves legacy inbound fallback/list behavior for rollback. |
| `CALLBACK_PRIORITY_RING_SECONDS` | `10` | Stage 1 preferred individual ring timeout (clamped 5–60). |
| `CALLBACK_POOL_RING_SECONDS` | `15` | Stage 2 remaining available pool ring timeout (clamped 5–60). |
| `CALLBACK_OVERDUE_GRACE_MINUTES` | `15` | Notification grace; operational overdue remains immediate. |
| `CALLBACK_OVERDUE_WORKER_ENABLED` | `true` | In-process lifecycle worker enable/disable. |
| `CALLBACK_OVERDUE_WORKER_INTERVAL_SECONDS` | `60` | Worker cadence. |

Local dev (`backend/.env.test`) enables `CALLBACK_WORKFLOW_ENABLED=true` for QA only.
Production activation requires the readiness check below before setting the flag true.

## Receiving-number configuration and readiness

`backend/scripts/callback_numbers.py` is idempotent and never calls Twilio.

```bash
# Configure active receiving numbers for the approved production organization
python backend/scripts/callback_numbers.py configure \
  --org-id <ORG_ID> --phone "+1..." --phone "+1..." --label "Main line"

# Dry-run validation output (JSON)
python backend/scripts/callback_numbers.py validate --require-ready

# Production validation uses TWILIO_CALLER_IDS (comma-separated) or --numbers:
TWILIO_CALLER_IDS="+1...,+1..." python backend/scripts/callback_numbers.py validate --require-ready
```

Validation detects: unmapped configured numbers, duplicate active mappings, conflicting
mappings across organizations, inactive/deleted mappings for configured numbers, invalid
numbers, and mappings to unknown organizations. Non-zero exit means not ready; do not
activate routing until resolved. Unmapped/ambiguous inbound calls at runtime create a
`communication_intake_exceptions` row, alert admins, and return an unavailable message
instead of guessing an org or routing to a default org.

## Deployment and activation sequence

1. **Install schema/services** via the normal backend deployment (migration 096 runs at
   startup; no destructive statement, 094/095 untouched). Frontend deployment is safe
   before activation because the Calls workspace only issues callback API calls on user
   interaction and displays `Restricted`/`Forwarded` fields as optional additions.
2. **Configure and validate receiving numbers** using `callback_numbers.py configure`
   and `validate --require-ready`. Keep `CALLBACK_WORKFLOW_ENABLED=false`.
3. **Dry-run legacy reconciliation** (idempotent, no writes):
   ```bash
   python backend/scripts/reconcile_callbacks.py --dry-run
   ```
   Review counts and samples (converted, already-open, addressed cleanup, review/reasons).
   It covers legacy callback-list pointers, 095 backfill/review rows, activity after 095,
   secondary-phone evidence, addressed entries and ambiguous records.
4. **Review migration results** and resolve blockers (unexpected org/phone conflicts,
   receiving-number validation failures). Optionally run `scripts/seed_phase2_qa.py` only
   in local dev; never in production.
5. **Activate** by setting `CALLBACK_WORKFLOW_ENABLED=true` and restarting services.
   Then run the reconciliation **again with `--apply`** to capture transitional activity
   received around the flag flip:
   ```bash
   python backend/scripts/reconcile_callbacks.py --apply
   ```
   The guard requires a test DB unless `ALLOW_NON_TEST_DB=1` is explicitly set.
6. **Verify**:
   - `callback_numbers.py validate --require-ready` exit 0.
   - `reconcile_callbacks.py --dry-run` shows zero newly convertible/cleanable entries
     (pending ambiguous review entries may remain for the manager/admin Legacy Review UI).
   - Calls workspace `Needs Callback/Scheduled/Overdue/Resolved/Dismissed/Restricted`
     counts match `GET /api/callbacks/summary` and backend DB counts.
   - Test one inbound qualified webhook sequence in staging (or controlled test number)
     and one callback return in mock/no-real-send mode before live traffic.
   - Existing campaign memberships/contact rows are intact; legacy callback list IDs still
     exist and sidebar entries redirect to Calls. Call Again, No Answer, Texted Back and
     unrelated lists are unchanged.
7. Enable the overdue processor (default enabled) or configure an external cron to run
   `python backend/scripts/process_callback_overdue.py` every minute; concurrent workers
   are safe via occurrence-aware notification dedupe.

### Notification/outcome delivery note

For overdue processing, notification delivery is retried safely by leaving
`overdue_notified_at` null if the emit raises; re-runs reuse the occurrence dedupe key, so
no duplicate notification is created and a failed delivery is not permanently lost.
Repeated missed calls update the existing callback notification (and activity counters)
instead of creating a new bell row per call. Unread bell state is independent of
obligation resolution.

## Rollback procedure

Rollback is a controlled emergency action, not a data deletion.

1. **Never delete obligations, source links, events, notes, or audit rows.** Existing
   obligations remain valid history/work.
2. Set `CALLBACK_WORKFLOW_ENABLED=false` and restart backend processes. Inbound missed
   calls resume the legacy fallback path (auto-prospect + legacy callback list writes),
   and legacy callback list dialing is re-enabled because the dialer guard checks the same
   flag. Callback APIs and the Calls workspace remain available for work already created.
3. To avoid duplicate attempts during a long rollback, communicate that **existing**
   obligations are handled in Calls while **new** missed calls land in legacy callback
   lists; do not use both queues for the same contact. Optionally disable legacy callback
   list dialing again via a code/config rollback if the incident was caused by a list
   conflict.
4. Before re-enabling, run `reconcile_callbacks.py --dry-run` then `--apply`. It is
   idempotent: reliable legacy entries merge into open obligations by
   `(organization, phone, context)` and source uniqueness, ambiguous entries go to review,
   and addressed pointers are cleaned. Do not manually create duplicate obligations.
5. Re-enable `CALLBACK_WORKFLOW_ENABLED=true`, restart, and run `reconcile_callbacks.py
   --apply` once more to capture the transitional window. Verify counts and routing.
6. If migration 096 itself must be reverted, it only adds nullable/defaulted columns,
   tables and indexes; do not drop them in production (historical attribution/reservations
   rely on them). Disabling the flag is the supported rollback; schema rollback is not
   needed for operational safety.


## Correction-pass hardening (independent review)

- **Universal dialing reservations:** every outbound customer leg (callback return,
  campaign queue, direct/manual contact-detail dial, and legacy unlinked bridge) now
  atomically checks/acquires phone-level and applicable entity-level protection via
  `callbacks/reservations.py` BEFORE the provider customer leg is initiated. Compatible
  same-operator campaign/prepare holds are reused; any other active hold conflicts.
  Mock-call bootstrap uses the same reservation path; `/api/twilio/mock-call/{call_sid}/end`
  is the simulated provider end path. Direct/manual reservations populate `phone_key`.
- **Inbound protection for every answered call:** `on_inbound_call_answered` creates an
  inbound phone/entity hold even when no callback obligation matches (ordinary
  conversations), and releases it on the provider call-end path.
- **Confirmed-call release protection:** frontend disconnect/unused-release requests and
  dialer skip/release endpoints can free only unconfirmed, no-call-SID holds. Confirmed
  reservations are protected while an active call session or inbound occupancy exists,
  independent of short TTL expiry. Authorized management can view active reservations
  (`GET /api/callbacks/reservations`) and perform an audited stale release
  (`POST /api/callbacks/reservations/{id}/release`, required notes, actor/reason recorded,
  blocks confirmed live calls). Provider call-end webhooks release by call SID.
- **Accurate successful-contact attribution:** the post-call prompt no longer submits
  unconditional `successful_contact: true` for Keep Outstanding/Schedule Next/Resolve;
  a lightweight “I spoke with the contact” checkbox defaults false. Resolution/scheduling
  forms default contact confirmation false; forwarded-unconfirmed/voicemail evidence is
  rejected for successful contact. Browser conference acceptance is call connectivity,
  not proof the customer answered.
- **Scheduled commitment occurrence safety:** `record_callback_attempt` records
  `last_attempt_scheduled_for` for the current scheduled occurrence and reschedule clears
  it. Keep Outstanding consumes a schedule only when a recorded attempt belongs to the
  CURRENT occurrence and occurred at/after the deadline; there is no current-time fallback.
  Technical failures before customer-leg initiation record no attempt and preserve the
  schedule. Outcome notes distinguish confirmed human contact vs no confirmed contact.
- **Inbound routing authorization:** preferred/pool availability filters known agent/buyer/
  seller contacts by the matching agent/buyer/prospect dialer-access scope (admins bypass
  domain flags), while unknown callers retain the authorized general inbound pool. Employee
  availability still requires active account, inbound enabled, fresh browser presence and
  no active call session/occupancy. Explicitly assigned unknown callback responsibility is
  preferred when the unknown caller context is unambiguous (no ambiguous/shared candidates).
- **Activation state contract:** `GET /api/callbacks/config` exposes effective
  `enabled`, ring timings, overdue grace and worker state. Frontend sidebar callback links
  redirect to Calls only when enabled; when disabled they remain legacy callback lists,
  Calls shows a rollback banner while existing migrated obligations stay visible/actionable,
  legacy list dialing is restored, and overdue notifications pause without consuming
  markers. Deactivated employees still release existing callback work during rollback.
- **Timezone consistency:** reschedule forms initialize from authoritative UTC
  `scheduled_for` converted to the viewer's local timezone (never naive `event_time`);
  unchanged Calendar/contact reschedules (same displayed local time) keep the original UTC
  deadline; changed reschedules convert with explicit IANA timezone (DST-safe). Backend
  tests cover Central scheduling / Eastern viewing and DST boundary conversion.
- **Calls workspace usability:** outer tab renamed **Callbacks**, inner **Outstanding**;
  summary cards renamed **My Callbacks** / **Unassigned** and made actionable filters
  (`state=actionable` combines needs-callback + overdue scheduled). Tables render full
  width when nothing is selected; details open in a responsive right-side overlay drawer
  so tables are never compressed at 1280/1366/1440/1920 widths. Rows show elapsed
  outstanding age plus exact timestamp, nowrap badges, visible primary actions, and
  restriction indicators before action buttons. Legacy/provider technical call fields moved
  into secondary “Administrative & technical details”.
- **Maintainability:** callback orchestration extracted cohesive modules:
  `callbacks/reservations.py` (reservation service), `callbacks/scheduling.py` (timezone +
  scheduling mixin), `callbacks/notifications.py` (notification recipient/emit mixin),
  `callbacks/legacy.py` (reconciliation/review mixin), while `CallbackService` retains its
  public methods and transactional guarantees.

### Admin stale-reservation procedure

1. Manager/admin opens active reservations in scope (`GET /api/callbacks/reservations`).
2. Confirm the reservation is unconfirmed/unused OR expired with no active call session /
   occupancy. A live confirmed call cannot be force-released; wait for provider call-end or
   call disconnection webhook.
3. Release with required notes (`POST /api/callbacks/reservations/{id}/release`); the row
   records `released_by_operator_id`, `release_reason='management_stale_release'`, and notes.
   Linked callback obligations also receive a `state_changed` audit event.


## Second correction-pass hardening (follow-up review)

- **Inbound supersedes unused outbound holds:** `ReservationService.ensure_inbound_hold`
  locks matching active reservations. Confirmed live calls and an outbound initiation
  already underway are preserved; an UNUSED campaign/direct/prepare hold (no call SID,
  not confirmed, no initiation marker) is converted in place into confirmed inbound
  protection (purpose `inbound`, inbound operator/call SID, `confirmed_at`). The previous
  holder's later outbound request conflicts before any provider customer leg. Overlapping
  initiation is treated as active and preserved.
- **Atomic outbound initiation claim:** every provider customer leg (Twilio
  `prepare_outbound_call` and mock-call bootstrap) calls
  `ReservationService.begin_outbound_initiation` in a short transaction BEFORE the
  external provider request, then commits; no DB transaction is held across provider
  network I/O. Only one request can transition a reservation into
  `initiation_call_sid`/`initiation_started_at`; competing requests (including the same
  operator) conflict. Legitimate campaign/prepare holds transition cleanly for their
  owner. Duplicate requests for the same provider/agent `call_sid` are idempotent
  (`duplicate_in_progress`/`already_confirmed`) and return existing conference TwiML
  without dialing another customer leg. Provider failure releases the unconfirmed hold
  by reservation id, clearing initiation markers so retries work; confirmed active calls
  remain protected.
- **Centralized successful-contact evidence:** new `callbacks/contact_evidence.py` is used
  by Resolve, Keep Outstanding, Schedule Next/Reschedule, and callback completion paths.
  Supporting call evidence must match organization, callback phone/normalized phone key,
  and contact context; explicitly identified voicemail drops (`No Answer (VM Drop)`,
  voicemail), known machine dispositions, failed/busy/no-answer/missed/canceled/ringing/
  queued calls, and unconfirmed forwarding are rejected even when
  `successful_contact=True`. Provider completion/browser acceptance alone never records
  success; explicit employee confirmation remains required for legitimate conversations.
  `KeepOutstandingRequest` for voice/resolve validates the supporting `call_sid`; Schedule
  Next carries an optional `successful_contact_call_sid` for validation.
- **Prompt note preservation:** Schedule Next stores the internal note, supporting call
  SID, and explicit-contact flag in an in-memory signal
  (`frontend/src/hooks/callbackPromptContext.ts`), never in URL parameters; Calls consumes
  it to prefill the Schedule modal notes and submit supporting call evidence.
- **Calendar attempt-marker invalidation:** Event/Calendar reschedule synchronization sets
  `last_attempt_scheduled_for = NULL` whenever the linked deadline changes, matching the
  dedicated scheduling service. Rescheduling away from and back to the original deadline
  cannot reuse an old attempt.

### Second-pass regression tests

- `test_phase2c_corrections_db.py` now reproduces via actual telephony/mocked provider
  participant creation:
  inbound answer superseding an unused campaign reservation; two overlapping same-operator
  outbound requests with delayed provider response (distinct call SIDs) plus duplicate
  same-call-SID idempotency; failed provider initiation preserving schedule/releasing
  hold; voicemail-drop/negative-evidence rejection across Keep Outstanding, Resolve and
  Schedule Next with a legitimate answered-call positive case and wrong-context rejection;
  Calendar reschedule invalidating the attempt marker away and back.
- Frontend: `CallbackResolutionPrompt.test.tsx` verifies notes/call context are preserved
  in memory and absent from URL; `CallbackActionModals.test.tsx` verifies preserved note
  prefill and supporting call SID submission.

## Third correction-pass hardening (duplicate dialing)

Two duplicate-dialing edge cases independently reproduced after the second pass are
covered by additive migration `099_phase2c_outbound_dispatch_durability.py` and scoped
service fixes:

- **Initiation-marker protection on every ordinary release path.** `release_reservation`
  (owner and admin), `release_active_for_entity` (owner and admin), employee deactivation,
  and unused-hold release paths now refuse to release a reservation while
  `initiation_call_sid` is set. Legitimate provider failure (`release_unused_by_id`),
  confirmed call termination (`release_for_call_sid` matching `call_sid` or
  `initiation_call_sid`), and verified stale recovery (expiry / audited management release
  of expired holds, with live-session/occupancy checks now keyed by the initiation SID
  too) still release and clear the marker. `_expire_stale_reservations` also protects an
  in-flight initiation session and records abandoned initiation failures.
- **Durable per-call-SID dispatch guard.** `call_logs` stores
  `outbound_dispatch_state` (`initiating` / `initiated` / `failed`),
  `outbound_dispatch_reservation_id`, and claim/initiation/failure timestamps. The
  outbound request claims the `call_logs.call_sid` row atomically in a short transaction
  before any provider network call. Once the provider customer participant creation
  succeeds, the row is marked `initiated` permanently; a replayed request with the same
  agent CallSid (including after conference-end/reservation release) returns idempotent
  empty/join-conference TwiML and never creates a second customer leg. Verified
  pre-initiation failures (provider exception, not configured, eligibility/reservation
  failure before claim) and abandoned initiations cleared by expiry/management stale
  release may be retried with the same SID; a genuinely new SID dials normally.
- **No transaction spans provider I/O.** Claim, success marker, failure marker, and release
  updates are short separate statements/transactions around the mocked/provider call.
- **Regression coverage.** `test_phase2c_duplicate_dialing_db.py` adds PostgreSQL-backed
  tests for release-by-ID and release-by-entity during delayed provider initiation,
  same-SID replay after actual conference-end completion (sequential and concurrent),
  new-SID call after completion, same-SID retry after verified provider failure,
  same-SID recovery after abandoned initiation expiry, and normal campaign plus callback
  return flows, asserting actual mocked provider participant-creation counts.

## Fourth correction-pass hardening (uncertain dispatch outcomes)

Two remaining duplicate-dialing cases (provider accepted the participant but the
SDK raised a timeout; provider accepted but the process crashed before success
was persisted) are addressed by additive migration
`100_phase2c_uncertain_dispatch_reconciliation.py` and the following durable
state machine:

- **Dispatch states** on `call_logs`: `initiating` (claim acquired, provider
  request NOT sent yet), `dispatching` (durably committed immediately BEFORE
  `participants.create`; a crash here is potentially successful), `uncertain`
  (ambiguous provider response such as timeout/connection/5xx),
  `interrupted` (interrupted dispatch discovered on expiry/reconciliation),
  `initiated` (provider customer leg confirmed; permanent), and `failed`
  (confirmed pre-dispatch/request-rejection failure only, retryable). New audit
  columns record request/uncertain/interrupted/reconciled timestamps, the
  reconciliation evidence source, and the operator/notes for audited recovery.
- **Confirmed failure vs ambiguous outcome.** `_classify_provider_dispatch_exception`
  treats only request-shape/validation errors and explicit provider 4xx
  rejections (plus explicit pre-dispatch failures before the `dispatching`
  marker) as `failed`. Timeouts, connection/network errors, HTTP 408/429/5xx,
  and unknown exceptions after the provider request are `uncertain`; the
  reservation is NOT released, the session is NOT closed, and the same CallSid
  is never redispatched. Only a confirmed provider leg is marked `initiated`.
- **Provider-evidence reconciliation.** `CallService.reconcile_outbound_dispatch`
  uses durable session evidence (`customer_call_sid`), completed call logs,
  and the provider conference participants list (run off the event loop):
  - leg confirmed -> `initiated` with source recorded; provider-reported
    active legs retain/renew reservation protection (see fifth correction
    below), while terminal legs or verified safe recovery release stale holds;
  - inconclusive/unavailable evidence (including empty/no-match participant
    lists per the fifth correction) -> remains `uncertain`/`interrupted`,
    reservation stays protected, and redispatch is blocked.
  Reconciliation runs on ambiguous provider exceptions, on retry precheck for
  pending/uncertain dispatches, and is exposed as a service method for
  operations.
- **Expiry no longer authorizes redispatch.** `release_expired` and
  `_expire_stale_reservations` transition `dispatching` to `interrupted`; they
  release only unused/pre-dispatch (`initiating`) holds, marking those
  `failed`, and never release/rewrite potentially-successful dispatches on
  elapsed time alone. Confirmed stale-call cleanup (no active session) and
  call-termination webhooks still release normally.
- **Terminal call evidence.** Conference participant-join, completed customer
  call-status callbacks, and call-termination release paths resolve pending/
  uncertain/interrupted dispatches to `initiated` (provider leg existed) and
  release the reservation, so contact holds are not stranded. Mock call end
  remains unchanged.
- **Safe audited recovery when inconclusive.** The existing audited
  `management_release` path (notes + actor required, manager/admin scoped)
  may release an expired, unconfirmed reservation whose dispatch is
  `dispatching`/`uncertain`/`interrupted`, even if a ghost active session
  remains; it closes that ghost session and records
  `outbound_dispatch_reconciliation_source = 'management_audited_release'`,
  resolved-by operator, and notes. The old CallSid's dispatch guard stays
  blocked (conservative), while the reservation is released so the contact is
  not permanently stranded and a genuinely new SID can dial normally.
- **Regression coverage.** `test_phase2c_duplicate_dialing_db.py` now includes
  PostgreSQL-backed tests with mocked provider participant-creation counts for
  timeout-after-acceptance with provider evidence, inconclusive timeout +
  expiry protection + audited management recovery, crash-after-acceptance with
  expiry claiming no duplicate + provider-evidence reconciliation/stale
  release, pre-dispatch abandonment retry, plus the earlier release/reservation
  and normal campaign/callback return tests.

## Fifth correction-pass hardening (conservative evidence and active-leg hold)

Three remaining duplicate-dialing assumptions reported against commit
`26843b5` are fixed without changing the stacked PR structure:

- **Participant-list absence is never proof of failure.** Twilio's Participants
  API exposes only current participants and keeps no historical participation
  record. `_provider_participant_evidence` now returns `inconclusive` for an
  empty list (`provider_participants_empty`) and for a non-empty list with no
  matching customer participant (`provider_participants_no_match`), including
  agent-only or destination-mismatched lists. Only a present customer
  participant, recorded `customer_call_sid`, or provider call-status/completed
  log evidence establishes `leg_exists`. The `no_leg` reconciliation branch is
  reserved for explicit authoritative evidence and is no longer reachable from
  participant-list absence; same-SID replay protection and the reservation hold
  remain in place.
- **Only structured definitive rejections auto-fail.** The dispatch exception
  classifier no longer treats `ValueError`, `TypeError`, `KeyError` (including
  `json.JSONDecodeError`) or exception-message keywords as confirmed
  pre-dispatch failures. `failed` is returned only for a structured provider
  HTTP rejection (`status` / `status_code` / `response.status_code` 4xx except
  ambiguous 408/409/425/429). Pre-dispatch failures established by code phase
  before the durable `dispatching` marker remain retryable, and the simulated
  provider-rejection test double now raises a structured HTTP 400 error.
- **Active provider legs retain phone/entity protection.** Reconciliation
  classifies participant evidence as `active` vs `terminal` (unknown status is
  treated as active). For a provider-reported active customer call, an active
  reservation (even expired/unconfirmed, with its ghost session) is retained
  and renewed via `confirm_started` (confirmed_at + 4h expiry) so new-SID and
  same-SID dialing remain blocked. Terminal evidence releases via
  `release_for_call_sid` and closes the local session; terminal webhooks and
  audited `management_release` recovery continue to work. The dispatch outcome
  is still marked `initiated` permanently.
- **Transition audit and data backfill.** All state transitions that mark
  `failed` were reviewed: only pre-dispatch `initiating` expiry/abandonment,
  structured provider rejections, provider-not-configured, or explicit
  audited/terminal paths remain. Migration
  `101_phase2c_dispatch_evidence_conservative_backfill.py` moves legacy
  `failed` rows created by the old empty-list or generic-exception classifier
  back to `uncertain` so they cannot authorize duplicate redispatch; rows with
  structured HTTP rejections remain retryable.
- **Regression coverage.** Added PostgreSQL-backed tests in
  `test_phase2c_duplicate_dialing_db.py` for empty/agent-only/mismatched
  participant evidence staying inconclusive with same-SID and new-SID blocked,
  JSON-decode/keyword parsing failures after provider acceptance remaining
  uncertain with no duplicate participant, classifier positive/negative cases,
  and expired reservation with an in-progress provider leg remaining
  confirmed/renewed and blocking new SID until the actual conference-end
  terminal handler, after which a new SID dials normally.

## Verification status (kept distinct)

### Automated verification run in development

- Backend (fifth correction pass final): full `pytest` suite (all `test_*.py`, paid
  keys blanked, dummy secrets, `CALLBACK_WORKFLOW_ENABLED=false` in the process env so
  legacy default tests exercise rollback behavior while Phase 2C tests enable it via
  monkeypatch) — **1252 passed, 242 warnings in 540.30s**, including 17 PostgreSQL-backed
  tests in `test_phase2c_duplicate_dialing_db.py`; the fifth pass adds empty/agent-only/
  mismatched participant-evidence inconclusiveness, JSON-decode/keyword parsing-error
  ambiguity, classifier structured-rejection cases, and expired-reservation active-leg
  protection through terminal conference-end release.
- Backend (fourth correction pass final): full `pytest` suite (all `test_*.py`, paid
  keys blanked, dummy secrets, `CALLBACK_WORKFLOW_ENABLED=false` in the process env so
  legacy default tests exercise rollback behavior while Phase 2C tests enable it via
  monkeypatch) — **1245 passed, 242 warnings in 509.23s**, including 10 PostgreSQL-backed
  tests in `test_phase2c_duplicate_dialing_db.py`; the fourth pass adds mocked-provider
  participant-count regressions for timeout-after-acceptance (provider evidence and
  inconclusive/audited recovery), crash-after-acceptance (expiry must not redispatch,
  provider-evidence reconciliation releases stale reservation/session), and pre-dispatch
  abandonment recovery.
- Backend (third correction pass final): full `pytest` suite (all `test_*.py`, paid keys
  blanked, dummy secrets, `CALLBACK_WORKFLOW_ENABLED=false` in the process env so legacy
  default tests exercise rollback behavior while Phase 2C tests enable it via monkeypatch)
  — **1242 passed, 242 warnings in 491.26s**, including 7 new PostgreSQL-backed tests in
  `test_phase2c_duplicate_dialing_db.py` covering release-by-ID and release-by-entity during
  provider initiation, same-SID replay after actual conference-end completion (sequential
  and concurrent), new-SID subsequent calls, retry after verified provider failure,
  abandoned-initiation expiry recovery, and normal campaign/callback returns with mocked
  participant-creation counts.
- Backend (second correction pass final): full `pytest` suite (all `test_*.py`, paid keys
  blanked, dummy secrets) — **1235 passed, 242 warnings in 446.80s**, including 31 Phase 2C
  tests in `test_phase2c_callbacks_db.py`, `test_phase2c_telephony_db.py`, and
  `test_phase2c_corrections_db.py` covering universal reservations, inbound supersede of
  unused campaign holds, overlapping same-operator outbound initiation with delayed mocked
  provider responses and duplicate-call-SID idempotency, centralized successful-contact
  evidence (voicemail drop/negative rejection + legitimate positive), calendar attempt-
  marker invalidation away/back, confirmed-call release protection, management stale
  release, occurrence rules, inbound scope routing, activation disabled/enabled/rollback,
  timezone/DST, legacy reconciliation, signed webhook sequences and concurrent workers.
- Frontend (second correction pass final): `npx tsc --noEmit --pretty false`, `npm run test:run`
  — **73 files / 522 tests passed** (including CallbackResolutionPrompt explicit-contact and
  in-memory Schedule Next note preservation tests, CallbackWorkspace usability/rollback
  tests, CallbackActionModals timezone/default-success/note-prefill/supporting-call-SID
  tests), `npm run build` passed.
- Local QA dataset: `backend/scripts/seed_phase2_qa.py`; Playwright dev login and Calls
  workspace exercise with mocked communications (no real calls/texts/emails).

### Manual local QA performed

- Dev-stack Playwright login as QA representative (`phase2.qa.rep.a`), opened
  Needs Callback/Scheduled/Overdue/Restricted tabs, inspected detail timeline, opened
  Resolve and Reschedule modals, verified restricted actions are disabled and
  forwarded-unconfirmed review data renders.
- Exercised mock-mode callback return end-to-end (no real Twilio calls): claim an
  unassigned callback, start `Call Back`, confirm attempt recorded/reservation acquired,
  end the simulated call, verify the global resolution prompt, and resolve with call-log
  evidence; verified auto-advance to the next queue row and refreshed summary counts.
- Ran `callback_numbers.py validate`, `reconcile_callbacks.py --dry-run`, and
  `process_callback_overdue.py` against the local dev database; reset QA data with
  `seed_phase2_qa.py` before handoff.
- Correction-pass Playwright checks at 1280x720, 1366x768, 1440x900 and 1920x1080 confirmed:
  tables full width with no detail panel when unselected, primary row actions visible within
  the viewport, no page-level horizontal overflow, nowrap badges, and details opening in a
  fixed right-side 460px drawer without compressing the table. Verified rollback mode
  (`CALLBACK_WORKFLOW_ENABLED=false`): Calls shows the rollback banner with existing migrated
  obligations still visible, and sidebar Callbacks entries open legacy lists instead of Calls;
  with activation enabled, sidebar Callbacks redirects to filtered Calls.

### Outstanding real-device / staging verification (not claimed as verified)

- Actual Twilio Voice SDK staged priority ringing across real browser clients, busy/reject
  soft-key behavior, and offline-forward carrier voicemail detection on real phones.
- Real Twilio webhook signing/signature validation end-to-end for stage query params and
  timeout semantics.
- Real provider call-status/recording ordering and duration behavior for outbound callback
  returns and inbound voicemail recordings. Automated tests simulate these sequences and
  do not place real calls.

## Remaining dependencies for later phases

- **Phase 2D (comprehensive post-call outcomes):** reuses callback lifecycle endpoints
  (`resolve`, `keep-outstanding`, `schedule`, `dismiss`, source linking/attempt attribution);
  needs business-outcome capture, unified disposition UI, and human-vs-voicemail evidence
  beyond the compact callback resolution bar. No Phase 2D outcome vocabulary is written by
  Phase 2C.
- **Phase 2E (Messages/Texted Back):** callback resolution accepts explicit SMS evidence
  (`source_type='sms_message'`) but does not redesign Messages response management or
  replace Texted Back. Message obligation responsibility hooks remain Phase 2E.
- **Phase 2F (contact communication integration):** contact profiles show linked callback
  schedule/shared events through existing events; deep communication timelines/workspace
  unification and full Calendar scheduling UX remain Phase 2F.
- **Phase 3:** campaign/dynamic queue redesign still owns durable list allocation; Phase
  2C only adds callback holds/reservations and leaves list claiming untouched.
