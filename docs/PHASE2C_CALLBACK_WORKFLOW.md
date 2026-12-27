# Phase 2C — Callback Operations, Routing and Legacy Transition

This document covers deployment, controlled activation, verification and rollback for
Phase 2C. It is authored for the code on this branch; Phase 2A/2B migrations 094/095
remain untouched and update 096 is additive.

## Scope delivered

- Migration 096: callback attribution/scheduling/merge columns, relationship-owner
  snapshot, expanded source/event/review vocabularies, phone-level + entity-level
  reservations, operator occupancy for routing availability, call handling/review/
  recording-duration columns.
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

## Verification status (kept distinct)

### Automated verification run in development

- Backend: full `pytest` suite (all `test_*.py`, paid keys blanked, dummy secrets) including
  new `test_phase2c_callbacks_db.py` and `test_phase2c_telephony_db.py` (Postgres-backed
  lifecycle, authorization, event sync, reservations/campaign hold, notifications/overdue
  concurrency, legacy reconciliation/review, staged ring/forward/voicemail/out-of-order).
- Frontend: `npx tsc --noEmit --pretty false`, `npm run test:run` (including new
  `useCallbackWorkspace.test.tsx` and `CallbackResolutionPrompt.test.tsx`), `npm run build`.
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
