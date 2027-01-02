# Outbound Communication Eligibility & Suppression

This document describes the centralized communication eligibility service
(`backend/communications/eligibility.py`), the suppression/consent data model
(migration 077), every outbound communication entry point and the eligibility
controls applied to it, and the outstanding legal/provider-policy decisions
that need an explicit business decision rather than a hidden default.

## Architecture

- **`communications.eligibility.CommunicationEligibilityService`** is the
  single source of truth for outbound eligibility. It is invoked when a
  campaign/batch is created/queued **and again immediately before every actual
  dispatch** (including background workers and previously queued campaigns).
- **Address-keyed suppression**: suppression is keyed on the normalized email
  (lowercased) or the 10-digit recipient phone key — never on the outbound
  caller ID / sending number / campaign membership. Duplicate contact rows,
  alternate campaign lists, reimports, and rotating Twilio caller IDs therefore
  resolve to the same eligibility check.
- **Organization scope**:
  - `organization_id` on suppression records is the owning organization, or
    `NULL` for global/shared scope (shared buyer pool rows with
    `buyers.organization_id IS NULL`, and the global CAN-SPAM
    `email_unsubscribes` list).
  - Evaluation only matches suppressions and duplicate contact rows in the
    sending organization or the shared pool. Private records in another
    organization never affect eligibility and cannot be listed, revoked, or
    referenced (404) by an unrelated organization's admin.
  - A shared-pool buyer suppression is stored globally so every tenant using
    the shared pool honors it. Global suppression rows require explicit
    authorized global revocation (`scope="global"`): only an eligible designated
    system owner or an active eligible delegated holder (granted/revoked by an
    owner with audited reasons via migration 121 governance tables) may revoke
    eligible global rows. Ordinary administrators retain organization-scoped
    authority only; platform-wide bypass is not available.
- **Protected suppression policy (Phase 5F.1B.3)**:
  - Administrative revocation is allowlisted conservatively to manual
    administrative restrictions (`source='admin_manual'`) whose stored reason
    does not indicate opt-out/consent/do-not-contact semantics.
  - Recipient email unsubscribes, SMS STOP/opt-outs, recipient-requested Do Not
    Call restrictions, legacy/ambiguous backfill records, and unrecognized
    provenance fail closed for every manual revocation path (organization and
    global), even with an operator-supplied reason.
  - Existing recipient-driven resubscription workflows (token-gated public
    resubscribe and inbound SMS START) remain preserved and record verified
    consent evidence; generic admin consent recording does not revoke protected
    suppressions.
  - Manual suppression revocations require a reason and atomically
    write an append-only governance audit entry (owner-only governance audit
    access); suppression rows remain soft-revoked and preserved. Administrative
    revocations also record the immutable revoking operator id and reason on
    the suppression row (migration 122); governance audit stores the target
    suppression organization separately from the acting operator's
    organization (including NULL target organization for global targets).
  - Recording protected recipient evidence (email unsubscribe, SMS STOP,
    protected/manual-DNC reasons) upgrades a pre-existing administrative
    suppression in place regardless of all/marketing scope, preserves or
    restores indefinite expiration, and protected provenance can never be
    downgraded or expired by a later administrative write. Concurrent
    creation/promotion/revocation serialize transactionally so protected
    evidence is not discarded and no nonexistent suppression id is returned.
- **Purposes**: `promotional`, `transactional`, `internal`.
  - `promotional` enforces hard do-not-contact, all channel suppressions,
    email unsubscribes, `buyers.email_subscribed`, consent revocations and the
    configurable strict-consent gate.
  - `transactional` preserves legitimate transactional workflows: hard
    suppressions (`scope='all'`: entity `do_not_contact`, SMS/STOP, manual hard
    suppression) still block, while marketing-scope restrictions (email
    unsubscribe) do not block unless
    `COMMUNICATION_ENFORCE_MARKETING_SUPPRESSION_ON_TRANSACTIONAL=1`.
  - `internal` (operator report mail, internal SMS alerts, marketing test
    sends) validates the address and organization isolation only; it bypasses
    recipient marketing suppression by design.
- **Consent evidence** lives in `communication_consents`, keyed by channel +
  address key, with `source`, `evidence`, `granted_at`, `revoked_at`. It is
  recorded by explicit actions (inbound SMS `START`/`YES`, unsubscribe-page
  resubscribe, admin consent API). Contact imports/skip-trace rows never
  create consent records: existence of a phone/email is not consent.
- **Suppression records** (`communication_suppressions`) store reason, source,
  source entity, timestamps, scope (`all` vs `marketing`), optional expiry,
  and `revoked_at`/`revoked_by` plus immutable administrative
  `revoked_by_operator_id`/`revocation_reason` evidence (migration 122).
  Revocation is soft (rows are preserved for audit); nothing hard-deletes
  opt-out history. Migration 077 backfills
  `leads/agents/buyers.do_not_contact`, `buyers.email_subscribed=0`,
  `email_unsubscribes`, and closed/opted-out `sms_conversations`.

## Summary matrix — every outbound communication entry point

| # | Pathway / entry point | Code path | Channel | Purpose | Queue/creation-time controls | Pre-dispatch re-evaluation | Suppressed/failed reporting |
|---|---|---|---|---|---|---|---|
| 1 | Individual SMS (`POST /api/sms`) | `sms/service.py:send_message` → `_deliver_message` | SMS | promotional (opt-in nudge is a transactional reply exception) | entity scope/contact resolution | Full central check keyed on recipient phone: validity, deleted/inactive, org, `do_not_contact`, duplicate records, SMS/STOP + call suppression, consent; closed conversation | `403 sms-opted-out` / `sms-contact-unavailable` with safe reason text |
| 2 | Batch SMS (`POST /api/sms/batch`) | `sms/service.py:send_batch` → background `_run_batch_task` → `_deliver_message` | SMS | promotional | Central eligibility per phone before queueing; dedupe shared phones | Re-evaluated again in `_deliver_message` before Twilio dispatch (opt-outs after queue are skipped) | `skipped[].reason` (`dnc`, `suppressed`, `not_found`, `no_phone`, `scope`) + `suppressed_count`; skipped recipients never counted as queued/sent |
| 3 | Individual calls / WebRTC device (`POST /api/twilio/voice/outbound`) | `twilio_integration/service.py:prepare_outbound_call` | Call | promotional | Operator org resolved; entity loaded | Central check on dialed number/entity: DNC, suppression (SMS STOP blocks calling too), duplicate records, deleted/inactive, org mismatch, invalid/missing phone. Caller-ID rotation happens independently and cannot bypass recipient-keyed suppression | `DNC_BLOCKED_TWIML` (safe message, no payload/PII) or `SCOPE_REJECT_TWIML`; never bridges a `<Conference>` |
| 4 | Power dialer calls (prospect/agent/buyer dialers) | Same outbound webhook as #3; queue/disposition doesn't call providers directly | Call | promotional | Operator access flags + org | Same as #3 at actual dial | Same as #3 |
| 5 | Simulated/mock calls (`POST /api/twilio/mock-call`) | `twilio_integration/service.py:initiate_mock_call` | Call | promotional | Resolves entity when available | Same central check when the entity row resolves | `403 communication-suppressed` RFC 7807 with safe message |
| 6 | Buyer blasts — manual + auto-queued from Documenso contract webhook (automated follow-up) | `buyers/service.py:match_buyers_for_lead` / `enqueue_blast` → approval → `buyers/tasks.py:_process` | Email | promotional | Matching prefilters `do_not_contact`, `email_subscribed`, `email_unsubscribes`; snapshot of recipients; explicit approval gate | Worker re-evaluates every recipient immediately before Resend: buyer row reloaded (`deleted_at`, `do_not_contact`, `email_subscribed`), duplicate buyer records, central suppression, org/shared-pool scope; opt-out after queue **and** after approval excluded | `blast_recipients.status='suppressed'` + `suppressed_at/reason/source`; `blast_queue.suppressed_count` (plus `failed_count`); `sent_count` excludes suppressed; blast completes with `completed` when only suppression occurred; notification states suppressed count; never a provider failure |
| 7 | Marketing broadcasts & agent offer emails (`POST /api/marketing/entries/{id}/send`, single + batch) | `marketing/service.py:queue_send` → `process_entry_sends` (background/worker) | Email | promotional | Central eligibility per buyer/agent at queue time; campaign audience/status restrictions; unsubscribe + duplicate records | Re-evaluated immediately before Resend using fresh entity row + suppression/consent state; campaign deleted/paused/audience mismatch blocked; opt-out between queue and dispatch skipped | `marketing_sends.status='skipped'`, `error`, `suppressed_at`, `suppressed_reason`; `process_entry_sends` returns `{sent, failed, suppressed}`; `list_sends` exposes suppression fields |
| 8 | Marketing test sends | `marketing/service.py:queue_test_send` → `process_entry_sends` (`is_test=1`) | Email | internal | Operator supplies test address; `test_mode` restriction bypassed for test sends | Address validity + internal classification; intentionally bypasses marketing suppression per existing test-send behavior | Row marked sent/skipped; not part of audience suppression counts |
| 9 | Email unsubscribe / resubscribe (outbound-relevant state changes) | `marketing/service.py:record_unsubscribe` / `record_resubscribe`; public token routes | — | — | Unsubscribe writes `email_unsubscribes`, buyer flag **and** global marketing-scope suppression with reason/source/timestamp; resubscribe revokes suppression (preserving history) and records consent evidence | Applies to every later queue/dispatch | Audit rows retained with `revoked_at` on resubscribe |
| 10 | SMS inbound opt-out/opt-in (state changes that gate future outbound) | `sms/service.py:handle_inbound_sms` → `_apply_opt_out` / `_apply_opt_in` | — | — | STOP sets entity `do_not_contact=1`, closes conversation, inserts SMS+Call `scope='all'` suppressions keyed on phone (global when sender unknown), records revoked consent | Blocks future SMS/call across duplicate records and reimports; START revokes phone suppressions + records granted consent | Suppression reason `sms_opt_out`, source `sms_inbound`, timestamps preserved |
| 11 | Retries and resends | Buyer blast re-enqueue (`force=true`), marketing re-queue/re-dispatch, SMS re-send | Email/SMS/Call | promotional | New queue rows still pass queue-time checks | Every dispatch retry goes through the same fresh pre-dispatch evaluation; campaign membership is not a bypass (address-keyed suppression + duplicate-row checks) | Same suppressed outcomes as the originating pathway |
| 12 | Documenso draft offer email (transactional contract workflow) | `documenso/service.py:send_draft_offer` | Email | transactional | Resolved lead/agent context | Central check immediately before Resend: hard do-not-contact/suppression blocked; marketing unsubscribe does not block transactional drafts (configurable) | `403` `OfferError` with safe message; no email sent, no mutation after check |
| 13 | Documenso official signature envelopes | `documenso/service.py:send_offer` → Documenso provider | Email (provider) | transactional | Org scoping/idempotency preserved | Delivered by Documenso; treated as legally required transactional workflow outside marketing suppression (documented decision below) | Provider/idempotency outcomes unchanged |
| 14 | Internal report emails (daily briefing / weekly team performance / monthly financial summary) | `reports/tasks.py:dispatch_report` | Email | internal | Operator subscribers only | Internal address validation immediately before Resend; no marketing suppression applies | Existing failure summary; invalid addresses reported safely |
| 15 | Facebook lead alert SMS (org-configured operator numbers) | `facebook_leads/alerts.py:send_facebook_lead_sms` | SMS | internal | Org-config numbers only | Internal phone validation immediately before Twilio; no marketing suppression applies | Best-effort; invalid numbers skipped and logged without PII |
| 16 | Inbound auto-replies (STOP/START confirmations, missed-call reply) | `sms/service.py:_best_effort_reply` | SMS | transactional | Triggered only by inbound keyword/flow | **Exempt** from suppression by design: an opt-out confirmation must always send even after STOP recorded the suppression | Best-effort log only |
| 17 | Eligibility/governance APIs (no send) | `communications/router.py` (`POST /api/communications/eligibility`, suppressions, consents, policy) | — | — | Auth + admin for mutations; org-scoped | Used by frontend preflight feedback (safe reason/message, no PII) and admin management | Masked addresses (`***`), reasons/sources/timestamps |

## Configurable controls (company policy / jurisdiction)

Read from the environment at evaluation time; surfaced by
`GET /api/communications/policy` together with the documented outstanding
decisions:

| Variable | Default | Effect |
|---|---|---|
| `COMMUNICATION_CONSENT_REQUIRED_CHANNELS` | empty | Comma-separated channels (`email`, `sms`, `call`) or `channel:purpose` tokens for which **promotional** sends require a granted consent record in `communication_consents`. Enables a strict express-consent gate without code changes. |
| `COMMUNICATION_ENFORCE_MARKETING_SUPPRESSION_ON_TRANSACTIONAL` | `0`/false | When true, marketing-scope suppressions (e.g. email unsubscribe) also block transactional sends. Default preserves transactional workflows after marketing opt-out. |

Hard do-not-contact, SMS STOP, deleted contacts, invalid contact data,
organization mismatch, and active campaign restrictions are always enforced
for promotional/transactional sends (internal communications validate address
+ organization only).

## Outstanding legal / provider-policy decisions (not invented in code)

These are intentionally left at documented defaults and exposed in
`GET /api/communications/policy`:

1. **Express consent requirement per channel** (TCPA/email marketing):
   default is the existing opt-out suppression model; decide which channels
   (if any) must require stored granted consent and enable
   `COMMUNICATION_CONSENT_REQUIRED_CHANNELS`.
2. **Quiet hours**: not enforced; define company/jurisdiction timezone and
   window rules before implementation.
3. **Provider bounce/complaint suppression**: provider webhook hard-bounce or
   spam-complaint events are not automatically converted into suppressions;
   confirm provider policy and wire explicitly.
4. **Transactional after unsubscribe**: default allows transactional email
   after a marketing unsubscribe; confirm legal position and set the env flag
   if transactional must also be blocked.
5. **Shared-pool suppression governance**: global suppression revocation is
   implemented through explicit system-owner/delegated authority and protected
   opt-out policy (migrations 121 and 122, Phase 5F.1B.3). Remaining business approval:
   complete the mandatory legacy operational data and ownership reconciliation
   checkpoint before production rollout, and do not designate production owners
   outside the documented out-of-band provisioning procedure.
6. **Documenso official envelopes and inbound opt-out confirmations**: treated
   as legally required transactional workflows that are exempt from marketing
   suppression; confirm with counsel.
