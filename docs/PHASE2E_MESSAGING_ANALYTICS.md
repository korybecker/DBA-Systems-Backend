"""
backend/docs/PHASE2E_MESSAGING_ANALYTICS.md

Phase 2E foundational messaging metrics & denominators (no dashboard redesign).
Endpoint: GET /api/analytics/messages?period=daily|weekly|monthly|yearly|all

All endpoints are organization-scoped through `sms_conversations.organization_id`
and the requested period boundaries. The legacy `/api/analytics/activity`
`sourcing.sms_sent/sms_failed` now uses the same conversation-org scoping fix
(previously `message_logs.lead_id` leaked agent/buyer NULL-lead rows).

| Metric | Definition / denominator |
|---|---|
| human_outbound_messages | Outbound 1:1 manual messages (`origin='manual'`, `is_batch=0`, attributed sender) in period; grouped by sender employee. |
| batch_outbound_messages | Outbound messages with `origin='batch'` or `is_batch=1`. Never counted in individual human activity. |
| automated_outbound_messages | Compliance/system auto-replies (`origin` automated/system). Persisted since Phase 2E-1. |
| inbound_messages / human_inbound_messages | All stored inbound rows; human excludes automated, acknowledgment, opt_out/in/help, spam, delivery notices, reactions. |
| unique_contacts_messaged | Distinct known relationship (`entity_kind:entity_id`) with an outbound message in the period. |
| unique_conversations | Distinct conversations with any message (inbound or outbound) in the period. |
| delivery_rate | delivered / terminal outbound; terminal = delivered + failed/undelivered. Pending/sent-only excluded from denominator. |
| failure_rate | failed (status failed/undelivered or provider_status failed/undelivered) / terminal outbound. |
| response_cycles_created | Obligations created in period + state-changed events `inbound_message_after_response` (new cycle after a prior reply). |
| cycles_addressed | `first_addressed_at` in period (provider-accepted human reply, explicit mark-addressed, or cross-channel resolution). |
| cycles_resolved | `resolved_at` in period (explicit completion only; awaiting is not resolved). |
| outstanding_needs_response | Current `needs_response` obligations in org excluding restricted/opted-out/DNC/classified threads. |
| overdue_current | Current non-restricted needs_response cycles past business-hours deadline using `sms_response_settings`; repeated inbound never resets cycle_started_at. |
| first_response_seconds | `first_addressed_at - cycle_started_at` for cycles addressed in period; avg/median; current-cycle basis (reopened cycles reset cycle_started_at, prior cycle evidence remains in obligation events/sources). |
| employee_response_seconds | Same elapsed time grouped by the operator who addressed the cycle (`first_addressed_by_operator_id`), not relationship owner. |
| meaningful_sms_interactions | `contact_meaningful_interactions` rows occurring in period with source_type `sms_episode` (or legacy `sms`), counted once per response cycle; legacy per-message records are not duplicated. |
| appointments_from_messages | `sms_conversation_commitments` type appointment created in period; completion from linked event status. |
| cross_channel_resolutions | Resolved obligations whose resolution channel is not sms/manual (call, in_person, email, etc.) or resolution reason is phone_call/appointment_booked/callback_resolved/meeting. |
| opt_out_messages | Inbound messages classified opt_out in period. |
| sms_suppressions_created / manual_dnc_applied / opt_out_suppressions | Rows in `communication_suppressions` created in period for all/sms channels; manual DNC vs opt-out source/reason split. |
| campaign reply_rate | Per batch created in period: distinct batch conversations with any inbound message within 7 days of batch creation / distinct conversations with a delivered/accepted/sent batch message. Window fixed at 7 days from batch creation. Batch/automated sends never inflate individual employee metrics. |

Historical limitations:
- Company number/sender/recipient snapshots, status events, batch IDs, and
  episode meaningful records begin with Phase 2E. Older rows contribute only
  durable legacy fields; unavailable history is not fabricated.
- Manual retries are new manual messages attributed to the retrying employee
  with `retry_of_message_id` linking the original failed message.
"""
