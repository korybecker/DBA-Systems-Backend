# Phase 2E — Messages, Response Management & Texted Back Retirement

## Scope delivered
- 2E-1 SMS safety, canonical organization/contact identity, immutable message attribution, durable dispatch idempotency, append-only delivery evidence, obligation foundations, dialer hold clause, deactivation release.
- 2E-2 Response APIs/read model, configurable business-hours SLA, assignment/notifications, internal notes, scheduling commitments, unknown-sender associate/create/merge/detach, classification/DNC, conservative Texted Back migration audit + reversible activation.
- 2E-3 Unified responsive Messages workspace, operational views, three-pane layout, attribution, drafts, failed-message retry, internal-note separation, admin response settings, actionable nav badge, Texted Back sidebar redirects.
- 2E-4 Episode-based meaningful SMS interactions + explicit confirmation, call-evidence cross-channel resolution UI, foundational messaging analytics and legacy SMS analytics org-scoping fix.

## Migrations (additive, sequential after production-applied 094–102)
Migrations 094–102 were **not modified**. Current head: **105**.

| Migration | Purpose |
|---|---|
| `103_phase2e_sms_foundations.py` | Message phone/company/sender/origin/classification/batch snapshots; `client_request_id` idempotency; status lifecycle expansion; `sms_message_status_events`; `sms_batches`/`sms_batch_recipients`; `sms_conversation_identity_history`; obligation `cycle_started_at`/`first_response_message_id`; `sms_response_settings`; indexes; conservative backfills. |
| `104_phase2e_response_workflow.py` | `sms_conversation_commitments` (follow-up/callback/appointment with independent due time/15-min grace evidence); `sms_texted_back_migration_items` dry-run/apply audit/review table. |
| `105_phase2e_meaningful_sms_episode_source.py` | Adds `sms_episode` to the meaningful-interaction source-type CHECK vocabulary. |

All three return a statement list and are idempotent. Apply only in the isolated test DB during development; production migrations require separate authorization.

## Feature flags / activation / rollback
- `SMS_RESPONSE_WORKFLOW_ENABLED` — **default off in production**, set `true` in local `backend/.env.test`.
  - When ON: obligations/notifications/workspace views active; inbound SMS never moves Texted Back lists (including START); manual reply can move Needs Response→Awaiting; Power Dialer queue holds `needs_response` (not awaiting); overdue worker enabled; meaningful episode auto-record on human reply.
  - When OFF (rollback): legacy Texted Back list movement resumes for inbound SMS; obligations/notifications/dialer holds are inactive; previously created obligations/history remain stored and are not deleted. Security/org-isolation, identity resolution, idempotency and monotonic delivery corrections stay active regardless of the flag.
- `SMS_RESPONSE_OVERDUE_WORKER_ENABLED` — default `true` (only effective when workflow flag is on).
- `SMS_RESPONSE_OVERDUE_WORKER_INTERVAL_SECONDS` — default `60` (clamped 5–3600).
- Texted Back migration: `backend/scripts/migrate_texted_back_obligations.py` (dry-run default, `--apply` writes; restricted to local `testdb`).

## Business rules implemented
- **Lifecycle:** `needs_response`, `awaiting_reply`, `resolved`, `dismissed`. Assignment, unread, overdue, scheduled commitments, restricted, unknown are attributes/derived views.
- **Inbound:** canonical org resolution from `To`/`MessagingServiceSid` (unmapped/ambiguous → admin-only `communication_intake_exceptions`, never default org); canonical `PhoneIdentityService` contact resolution (shared/ambiguous → Unknown triage). Conservative deterministic classification; required-response messages create one open obligation per conversation; repeated inbound adds evidence without resetting the deadline; awaiting→new inbound starts a new cycle (`cycle_started_at` reset, prior evidence preserved append-only).
- **Outbound:** manual 1:1 human replies only move obligations to awaiting after provider acceptance. Batch/automated/system do not satisfy. Failed/undelivered callbacks reopen awaiting work unless a newer inbound/newer valid reply/independent resolution exists, preserving deadline. Batch replies route by responsibility (assignee → relationship owner/assigned rep → shared queue), never launcher by default.
- **SLA:** org-configurable IANA timezone, business days/start/end, threshold (default 120 business minutes), monitoring toggle; closed hours excluded; scheduled commitments overdue after 15 minutes; restricted/awaiting/terminal excluded from response overdue counts.
- **Responsibility/replies:** explicit active assignee → active relationship owner (prospect uses `leads.assigned_representative_id`) → manual sender when no prior responsibility → shared queue. Employees may reply to self-owned or unassigned work (atomic first-send claim); managers/admins may reply as coverage with own sender attribution without changing assignment/relationship ownership; other employees blocked (403). Deactivation releases explicit conversation assignments with audit + management notification.
- **Identity:** one conversation per known relationship or unknown org+phone; per-message immutable from/to/company/sender/origin snapshots; unknown association/create explicit; merges/corrections manager/admin confirmation + identity history; no auto CRM creation/merges by phone.
- **Safety/delivery:** pre-dispatch durable idempotency key; no automatic redispatch on uncertain outcome; monotonic delivery status + append-only provider events; central eligibility checked immediately before dispatch; Twilio OptOutType respected and avoids duplicate provider-handled auto-replies; persisted automated replies; manual retry creates new linked message attributed to retrying employee.
- **Texted Back:** active mode stops all inbound list moves and preserves campaign list IDs/placement; nav links redirect to `/messages?view=needs_response&kind=...`; lists/seeds retained; backfill only clear evidence, ambiguous/no-evidence items recorded for read-only review; no fabricated history/meaningful records.
- **Meaningful SMS:** one `sms_episode` per response cycle (obligation + cycle_started_at) after substantive inbound + substantive human 1:1 reply, or explicit employee confirmation; excludes automated/batch/opt-out/in/help/trivial/reactions/spam/delivery/repeated; dedupes legacy per-message SMS records; seller prospects recorded as entity_type `lead`.
- **Power Dialer:** open `needs_response` holds ordinary campaign queues (contact or phone); awaiting does not hold; deliberate Messages/Calls/callback paths remain subject to eligibility/reservation/DNC.

## Key API additions (all additive; existing endpoints preserved)
- `GET /api/sms/workspace/conversations` (`view`, `q`, `entity_kind`, `assignee_operator_id`, `relationship_owner_operator_id`, `unread_only`, `unknown_only`, `restricted_only`, `response_state`, `sort`, pagination)
- `GET /api/sms/workspace/summary`, `GET /api/sms/workspace/conversations/{id}/context`
- `POST /api/sms/conversations/{id}/messages` (permission + idempotency), `POST .../messages/{message_id}/retry`
- `POST .../obligation/resolve|dismiss|reopen`, `POST .../schedule`, `POST .../meaningful`
- `GET/POST .../notes`
- `POST .../associate`, `.../detach`, `.../classify`, `.../dnc`
- `GET/PUT /api/sms/response-settings` (PUT admin-only)
- `GET /api/analytics/messages?period=...` — definitions in `docs/PHASE2E_MESSAGING_ANALYTICS.md`; legacy `/api/analytics/activity` SMS query fixed to scope via conversation organization.

## Known limitations
- Local Twilio mock does not emit delivery callbacks; manual QA uses `scripts/simulate_phase2e_sms.py` to simulate delivered/failed/undelivered events.
- Twilio webhooks require a configured auth token/signature; local QA simulator calls `SmsService` directly against testdb instead of bypassing signature verification.
- Existing Calls callback resolution API already supports `sms_message` evidence, but a contact-scoped message picker in the Calls modal is not added; Messages supports resolving SMS with linked call evidence.
- Associate-existing UI accepts an existing contact ID; candidate picker/full contact search is future polish.
- First-response analytics use current cycle timestamps for rows addressed in the period; prior cycles remain in append-only obligation evidence but are not re-aggregated historically.
- Retrying a media-only failed message requires re-attaching the image (422 with guidance); text retries are linked and attributed.
- Batch dispatch still runs in in-process background tasks (durable batch header/recipient attribution persisted); full durable campaign queue/retries remain Phase 3.
- Texted Back migration script is dev/test only; production execution requires explicit separate authorization. Legacy lists remain read-only/compatible.
- Frontend keeps the previous `MessagesPresenter`/`useSmsThreads` exports for untouched legacy tests; `/messages` uses the new `MessagesContainer` → `useMessagesWorkspace` → `MessagesWorkspacePresenter` stack.

## Test commands (isolated test DB)
- Backend Phase 2E suites:
  `$env:APP_ENV='test'; $env:DOTENV_FILE='.env.test'; backend/venv/Scripts/python -m pytest test_phase2e_sms_foundations_db.py test_phase2e_response_workflow_db.py test_phase2e_meaningful_analytics_db.py -q`
- Full backend regression (baseline suites expect these test-safety flags so marketing/callback legacy paths don't hit the local `.env.test` safety switches; paid keys blank):
  `$env:APP_ENV='test'; $env:DOTENV_FILE='.env.test'; $env:SMS_RESPONSE_WORKFLOW_ENABLED='0'; $env:CALLBACK_WORKFLOW_ENABLED='0'; $env:MARKETING_TEST_MODE='0';` + blank Twilio/Resend/Documenso/R2 keys + dummy `SECRET_KEY`/`ALGORITHM` + local `DATABASE_URL`, then `backend/venv/Scripts/python -m pytest -q --disable-warnings`.
- Frontend: `cd frontend; npx tsc --noEmit --pretty false; npm run test:run; npm run build`.

## Verification results (local isolated test DB, 2026-12-27/28)
- Full backend suite: **1283 passed, 242 warnings in 604s** (with paid keys blank, local test env flags for baseline suites, workflow flag off for legacy unit tests; Phase 2E DB tests explicitly enable workflow per test).
- Frontend: `npx tsc --noEmit --pretty false` passed; `npm run test:run` **76 files / 523 tests passed**; `npm run build` passed.
- Live Playwright (mock integrations, local stack): login/admin/manager/rep accounts; workspace views/search/filters; thread attribution; reply → Awaiting; internal notes; schedule callback; failed-message retry; unknown sender create/associate; mobile + 1280/1366/1440/1920 checks; admin response-deadline modal; Texted Back sidebar redirect.
- Screenshots in `.kilo/screenshots/`: `messages-1440-needs.png`, `messages-1280x720-needs.png`, `messages-1920x1080-workspace.png`, `messages-1920-resolve-modal.png`, `messages-mobile-390-thread.png`, `messages-settings-modal.png`.

## Review corrections pass (Phase 2E correction branch updates)
- **Power Dialer empty/error/exhausted state:** toolbar, campaign/list selector, Shared/My/Coverage queue controls, Back-to-origin and Refresh/Retry remain visible; loading vs empty campaign vs no eligible contacts vs exhausted session vs API failure are distinct; no misleading progress bar. Backend `POST /api/dialer/queue/eligibility` provides scope/eligible/excluded reason counts using queue eligibility predicates. Inactive Relationship Owners is never passed as a literal representative id.
- **No Answer starvation:** agent/buyer No-Answer min-count floors now computed in an eligible-candidate CTE AFTER all ownership/mode/market/retry/DNC/suppression/commitment/reservation/hold/exclusion filters. Seller-prospect queues have no min-count floor and are covered by regression sanity tests.
- **Pre-dispatch revalidation:** ordinary `queue`/`adhoc` campaign dispatch revalidates immediately before call-log/customer-leg creation in real provider and mock paths (SMS `needs_response` hold, callback hold, DNC/suppression, disqualification, ownership/established changes when queue context is present, active reservations/calls, optional retry window). Blocked prefetched contacts release only their applicable unused reservation, record no call/no retry increment, and show why skipped; deliberate `direct` calls and explicit callback-return paths remain exempt from campaign queue holds while retaining DNC/reservation protections. Frontend preflight `/api/dialer/dispatch-check` informs and advances to the next eligible contact.
- **Searchable association & SMS evidence:** `GET /api/sms/contacts/search` backs a searchable authorized contact picker (agent/brokerage, buyer/company, prospect/address/phone, phone suggestions); manual contact-id entry removed. `GET /api/sms/contact-messages` backs a contact/phone-scoped SMS evidence picker in Calls callback resolution (preview/direction/timestamp/employee/contact context); backend evidence validation unchanged.
- **QA empty-state data:** existing `phase1-qa-nashville-directory` preserved; new `phase2e-qa-directory-mixed` (5 agents: 1 eligible shared cold + owned/active/DNC/disqualified exclusions) and `phase2e-qa-directory-empty` seeded by `scripts/seed_phase2e_qa.py`. Phase 3 inventory direction: `PHASE3_INVENTORY_MODEL.md`.

## PR stack / merge order (do not self-merge)
1. Backend 2E-1 — https://github.com/korybecker/DBA-Systems-Backend/pull/105 (base Phase 2D backend)
2. Backend 2E-2 — https://github.com/korybecker/DBA-Systems-Backend/pull/106 (base 2E-1)
3. Frontend 2E-3 — https://github.com/korybecker/DBA-Systems-Frontend/pull/107 (base Phase 2D frontend)
4. Frontend 2E-4 — https://github.com/korybecker/DBA-Systems-Frontend/pull/108 (base 2E-3)
5. Backend 2E-4 — https://github.com/korybecker/DBA-Systems-Backend/pull/107 (base 2E-2)

Existing Phase 2C/2D PRs remain open for human review/merge ordering.
