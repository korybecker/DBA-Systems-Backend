"""
backend/analytics/registry.py

Canonical Phase 4 metric registry shared by Analytics, Dashboard, Workload,
reports and drilldowns.

Each metric declares what it measures, its category, unit, default period basis,
and for ratios the numerator/denominator semantics and minimum ranking
threshold. Responses include the registry key, numerator, denominator, sample
size and threshold eligibility so the frontend never has to re-implement
definitions.
"""

from __future__ import annotations

from typing import Any, Optional

from core.role_history import (
    ROLE_APPOINTMENT_SETTER,
    ROLE_DISPOSITIONS,
    ROLE_FULL_CYCLE,
    ROLE_ORDER,
    ROLE_LABELS,
    ROLE_TRANSACTION_COORDINATOR,
    ROLE_ADMINISTRATOR,
)

CATEGORY_ACTIVITY = "activity"
CATEGORY_PRODUCTIVITY = "productivity"
CATEGORY_CONVERSION = "conversion"
CATEGORY_RESULTS = "results"
CATEGORY_WORKLOAD = "workload"
CATEGORY_RELATIONSHIPS = "relationships"
CATEGORY_DISPOSITIONS = "dispositions"
CATEGORY_DATA_QUALITY = "data_quality"

CATEGORY_LABELS: dict[str, str] = {
    CATEGORY_ACTIVITY: "Activity",
    CATEGORY_PRODUCTIVITY: "Productivity",
    CATEGORY_CONVERSION: "Conversion",
    CATEGORY_RESULTS: "Results",
    CATEGORY_WORKLOAD: "Workload health",
    CATEGORY_RELATIONSHIPS: "Relationship development",
    CATEGORY_DISPOSITIONS: "Dispositions",
    CATEGORY_DATA_QUALITY: "Data quality",
}

THRESHOLD_LABELS: dict[str, str] = {
    "valid_attempts": "valid attempts",
    "human_contacts": "live contacts",
    "meaningful_conversations": "meaningful conversations",
    "eligible_appointments": "eligible appointments",
    "eligible_offers": "eligible offers",
}

# Metric key -> metadata. `basis` describes the canonical evidence basis;
# legacy estimates are separate metric keys with basis='legacy_estimate'.
METRICS: dict[str, dict[str, Any]] = {
    # ── Activity (event-period, performed actor) ───────────────────────────
    "valid_attempts": {
        "label": "Valid call attempts",
        "category": CATEGORY_ACTIVITY,
        "unit": "count",
        "basis": "recorded",
        "description": "Outbound calls actually attempted by the employee, excluding technical provider failures, pending dispatches and uncertain/interrupted dispatches.",
    },
    "technical_failures": {
        "label": "Technical call failures",
        "category": CATEGORY_ACTIVITY,
        "unit": "count",
        "basis": "recorded",
        "description": "Outbound dispatch rows failed or canceled by provider/network; shown separately and excluded from outreach metrics.",
    },
    "pending_dispatches": {
        "label": "Pending / uncertain dispatches",
        "category": CATEGORY_ACTIVITY,
        "unit": "count",
        "basis": "recorded",
        "description": "Initiating, dispatching, uncertain or interrupted dispatches not counted as valid attempts or customer contact.",
    },
    "inbound_calls_answered": {
        "label": "Inbound calls handled",
        "category": CATEGORY_ACTIVITY,
        "unit": "count",
        "basis": "recorded",
        "description": "Inbound calls answered by the employee in the period.",
    },
    "talk_time_seconds": {
        "label": "Talk time",
        "category": CATEGORY_ACTIVITY,
        "unit": "seconds",
        "basis": "recorded",
        "description": "Total connected call duration in seconds for calls handled by the employee.",
    },
    "sms_1to1_sent": {
        "label": "1:1 SMS sent",
        "category": CATEGORY_ACTIVITY,
        "unit": "count",
        "basis": "recorded",
        "description": "Individual (non-batch) outbound SMS sent by the employee.",
    },
    "finalized_attempts": {
        "label": "Finalized structured attempts",
        "category": CATEGORY_ACTIVITY,
        "unit": "count",
        "basis": "recorded",
        "description": "Valid outbound attempts with a finalized structured outcome (recorded disposition). Pending outcomes are excluded from conversion denominators and shown separately.",
    },
    "pending_outcomes": {
        "label": "Calls pending outcome",
        "category": CATEGORY_ACTIVITY,
        "unit": "count",
        "basis": "recorded",
        "description": "Valid call attempts awaiting a required post-call outcome; not counted as a live contact or in the contact-rate conversion denominator.",
    },
    "human_contacts": {
        "label": "Live contacts",
        "category": CATEGORY_ACTIVITY,
        "unit": "count",
        "basis": "recorded",
        "description": "Live contacts count valid outbound calls with recorded outcomes indicating that the intended person was reached (brief contact, productive conversation, callback request, not interested, do not contact). Multiple successful calls to the same person may count separately. No Answer, Voicemail, Busy, Wrong Number, Gatekeeper, technical failures and pending outcomes are excluded.",
    },
    "meaningful_human_contacts": {
        "label": "Live contacts with meaningful conversation",
        "category": CATEGORY_ACTIVITY,
        "unit": "count",
        "basis": "recorded",
        "description": "Unique finalized structured live outbound contacts with a linked confirmed meaningful conversation. Numerator for the meaningful conversation rate (aligned subset of live contacts).",
    },
    "completed_outreach": {
        "label": "Completed outreach",
        "category": CATEGORY_ACTIVITY,
        "unit": "count",
        "basis": "recorded",
        "description": "Valid outbound attempts whose post-call business outcome was recorded (including non-contact outcomes). Corrections count once at the final outcome.",
    },
    "meaningful_conversations": {
        "label": "Meaningful conversations",
        "category": CATEGORY_ACTIVITY,
        "unit": "count",
        "basis": "recorded",
        "description": "Meaningful conversations represent substantive interactions attributed to the employee and may include multiple communication channels such as calls, SMS episodes or manual conversation records. Ordinary dials and technical call activity never count.",
    },
    "call_meaningful_conversations": {
        "label": "Meaningful call conversations",
        "category": CATEGORY_ACTIVITY,
        "unit": "count",
        "basis": "recorded",
        "description": "Confirmed meaningful conversations whose source evidence is a call handled by the employee.",
    },
    "legacy_attempts": {
        "label": "Legacy attempts (estimate)",
        "category": CATEGORY_ACTIVITY,
        "unit": "count",
        "basis": "legacy_estimate",
        "description": "Pre-structured-outcome outbound calls where outcome recording was not required. Kept separate from structured metrics.",
    },
    "legacy_human_contacts_estimate": {
        "label": "Legacy live contacts (estimate)",
        "category": CATEGORY_ACTIVITY,
        "unit": "count",
        "basis": "legacy_estimate",
        "description": "Legacy duration/disposition heuristic estimate; never combined with structured live contacts or used for rankings.",
    },
    "appointments_booked": {
        "label": "Appointments booked",
        "category": CATEGORY_ACTIVITY,
        "unit": "count",
        "basis": "recorded",
        "description": "Appointments booked by the employee, classified by booking date. Follow-ups and callbacks are excluded.",
    },
    "appointments_conducted": {
        "label": "Appointments conducted",
        "category": CATEGORY_ACTIVITY,
        "unit": "count",
        "basis": "recorded",
        "description": "Appointments conducted by the employee (conducting employee, falling back to completion evidence/assignee only where recorded on legacy completed rows).",
    },
    "appointments_completed": {
        "label": "Appointments completed",
        "category": CATEGORY_ACTIVITY,
        "unit": "count",
        "basis": "recorded",
        "description": "Appointments marked Completed, classified by scheduled occurrence date for attendance analysis.",
    },
    "handoffs_originated": {
        "label": "Handoffs originated",
        "category": CATEGORY_ACTIVITY,
        "unit": "count",
        "basis": "recorded",
        "description": "Property opportunity handoffs initiated by the employee, classified by handoff creation date.",
    },
    "handoffs_accepted": {
        "label": "Handoffs accepted",
        "category": CATEGORY_ACTIVITY,
        "unit": "count",
        "basis": "recorded",
        "description": "Incoming opportunity handoffs explicitly accepted by the employee, classified by acceptance date.",
    },
    "handoffs_accepted_outcome": {
        "label": "Originated handoffs accepted",
        "category": CATEGORY_RESULTS,
        "unit": "count",
        "basis": "recorded",
        "description": "Handoffs originated by the employee that were accepted by the recipient, classified by acceptance date.",
    },
    "handoffs_declined": {
        "label": "Handoffs declined",
        "category": CATEGORY_RESULTS,
        "unit": "count",
        "basis": "recorded",
        "description": "Handoffs originated by the employee that the recipient declined, classified by decline date.",
    },
    "handoffs_withdrawn": {
        "label": "Handoffs withdrawn",
        "category": CATEGORY_RESULTS,
        "unit": "count",
        "basis": "recorded",
        "description": "Handoffs originated by the employee that were withdrawn before acceptance, classified by withdrawal date.",
    },
    "handoffs_returned": {
        "label": "Handoffs returned",
        "category": CATEGORY_RESULTS,
        "unit": "count",
        "basis": "recorded",
        "description": "Accepted handoffs originated by the employee that were later returned, classified by return date.",
    },
    "appointments_no_show": {
        "label": "Appointment no-shows",
        "category": CATEGORY_ACTIVITY,
        "unit": "count",
        "basis": "recorded",
        "description": "Appointments marked No Show, classified by scheduled occurrence date. Reported separately from cancellations and pending.",
    },
    "appointments_canceled": {
        "label": "Appointments canceled",
        "category": CATEGORY_ACTIVITY,
        "unit": "count",
        "basis": "recorded",
        "description": "Appointments marked Canceled, reported separately from show/no-show rates.",
    },
    "appointments_pending": {
        "label": "Appointments pending",
        "category": CATEGORY_ACTIVITY,
        "unit": "count",
        "basis": "recorded",
        "description": "Appointments still pending with occurrence date in the period.",
    },
    "appointments_rescheduled": {
        "label": "Appointment reschedules",
        "category": CATEGORY_ACTIVITY,
        "unit": "count",
        "basis": "recorded",
        "description": "Reschedule events recorded for appointments booked by the employee. A reschedule is never counted as a new appointment.",
    },
    "drafts_sent": {
        "label": "Offer drafts sent",
        "category": CATEGORY_ACTIVITY,
        "unit": "count",
        "basis": "recorded",
        "description": "Unique leads reaching Draft Sent in the period attributed to the employee who sent the draft.",
    },
    "offers_submitted": {
        "label": "Offers submitted",
        "category": CATEGORY_ACTIVITY,
        "unit": "count",
        "basis": "recorded",
        "description": "Unique leads whose offer was submitted in the period, attributed from recorded offer/submission evidence.",
    },
    "contracts_signed": {
        "label": "Acquisition contracts secured",
        "category": CATEGORY_ACTIVITY,
        "unit": "count",
        "basis": "recorded",
        "description": "Unique leads whose acquisition contract was executed in the period. Webhook/system transitions use recorded document/offer evidence and never current ownership.",
    },
    "buyer_qualifications": {
        "label": "Buyer qualifications",
        "category": CATEGORY_DISPOSITIONS,
        "unit": "count",
        "basis": "recorded",
        "description": "Buyer qualification/profile transitions to qualified performed by the employee in the period.",
    },
    "buyer_human_contacts": {
        "label": "Buyer live contacts",
        "category": CATEGORY_DISPOSITIONS,
        "unit": "count",
        "basis": "recorded",
        "description": "Structured live contacts with buyer relationships in the period.",
    },
    "contacts_worked": {
        "label": "Contacts worked",
        "category": CATEGORY_PRODUCTIVITY,
        "unit": "count",
        "basis": "recorded",
        "description": "Distinct contacts with at least one valid outbound attempt by the employee in the period.",
    },
    "distributions_created": {
        "label": "Deal distributions created",
        "category": CATEGORY_DISPOSITIONS,
        "unit": "count",
        "basis": "recorded",
        "description": "Buyer distribution records created by the employee for deal marketing.",
    },
    "buyer_engagements": {
        "label": "Buyer engagements",
        "category": CATEGORY_DISPOSITIONS,
        "unit": "count",
        "basis": "recorded",
        "description": "Buyer-deal engagement records created for specific deals by the employee (interest, negotiation contacts).",
    },
    "buyer_offers_made": {
        "label": "Buyer offers made",
        "category": CATEGORY_DISPOSITIONS,
        "unit": "count",
        "basis": "recorded",
        "description": "Buyer offers recorded against deals by the employee. Rejected/withdrawn negotiations remain offers activity but never completed dispositions.",
    },
    "email_replies": {
        "label": "Buyer email replies",
        "category": CATEGORY_DISPOSITIONS,
        "unit": "count",
        "basis": "recorded",
        "description": "Verified buyer email replies recorded by the employee for a deal.",
    },
    "marketing_drafts_created": {
        "label": "Marketing drafts created",
        "category": CATEGORY_DISPOSITIONS,
        "unit": "count",
        "basis": "recorded",
        "description": "Marketing/broadcast entries or distributions created by the employee.",
    },
    "marketing_approvals": {
        "label": "Marketing approvals",
        "category": CATEGORY_DISPOSITIONS,
        "unit": "count",
        "basis": "recorded",
        "description": "Buyer blast approvals performed by the employee (approval action, not automated delivery).",
    },
    "automated_emails_sent": {
        "label": "Automated emails delivered",
        "category": CATEGORY_DISPOSITIONS,
        "unit": "count",
        "basis": "recorded",
        "description": "System-recorded sent email deliveries, shown as campaign operations and not employee accomplishments.",
    },
    "email_delivery_failed": {
        "label": "Automated emails failed",
        "category": CATEGORY_DISPOSITIONS,
        "unit": "count",
        "basis": "recorded",
        "description": "System-recorded failed marketing/blast recipient deliveries.",
    },
    "email_suppressed": {
        "label": "Automated emails suppressed",
        "category": CATEGORY_DISPOSITIONS,
        "unit": "count",
        "basis": "recorded",
        "description": "Skipped/suppressed recipients (unsubscribed or unavailable).",
    },
    "assignments_secured": {
        "label": "Assignment agreements secured",
        "category": CATEGORY_DISPOSITIONS,
        "unit": "count",
        "basis": "recorded",
        "description": "Deals reaching Assignment Agreement Signed in the period, credited to the employee who secured the signed assignment.",
    },
    "deals_closed": {
        "label": "Closed deals",
        "category": CATEGORY_DISPOSITIONS,
        "unit": "count",
        "basis": "recorded",
        "description": "Deals whose closing completed in the period (closed deal). Signed assignment alone is not a closed deal.",
    },
    "deal_fell_through": {
        "label": "Deals fell through",
        "category": CATEGORY_DISPOSITIONS,
        "unit": "count",
        "basis": "recorded",
        "description": "Deals marked Fell Through in the period. Not a completed disposition.",
    },
    "closings_coordinated": {
        "label": "Closings coordinated",
        "category": CATEGORY_DISPOSITIONS,
        "unit": "count",
        "basis": "recorded",
        "description": "Deals whose closing was coordinated by the transaction coordinator (explicit closing coordinator assignment when the deal closed).",
    },
    "on_time_closings": {
        "label": "On-time closings",
        "category": CATEGORY_DISPOSITIONS,
        "unit": "count",
        "basis": "recorded",
        "description": "Coordinated closings completed on or before the recorded closing target date.",
    },
    "late_closings": {
        "label": "Late closings",
        "category": CATEGORY_DISPOSITIONS,
        "unit": "count",
        "basis": "recorded",
        "description": "Coordinated closings completed after a recorded closing target date.",
    },
    "unknown_target_closings": {
        "label": "Closings with unknown target",
        "category": CATEGORY_DISPOSITIONS,
        "unit": "count",
        "basis": "recorded",
        "description": "Coordinated closings without a recorded closing target date; excluded from on-time/late denominator.",
    },
    # ── Results / financial ────────────────────────────────────────────────
    "acquisition_contract_value_cents": {
        "label": "Acquisition contract value",
        "category": CATEGORY_RESULTS,
        "unit": "currency",
        "basis": "recorded",
        "description": "Sum of acquisition contract purchase prices for contracts executed in the period. Purchase price is contract value, not revenue.",
    },
    "buyer_assignment_price_cents": {
        "label": "Buyer assignment price",
        "category": CATEGORY_RESULTS,
        "unit": "currency",
        "basis": "recorded",
        "description": "Contracted buyer assignment price for assignment-signed/closed deals in the period where recorded; unknown stays unknown.",
    },
    "expected_assignment_fee_cents": {
        "label": "Expected assignment fee",
        "category": CATEGORY_RESULTS,
        "unit": "currency",
        "basis": "recorded",
        "description": "Expected assignment fee where explicitly recorded; unknown is not coerced to zero.",
    },
    "actual_assignment_fee_cents": {
        "label": "Actual assignment fee",
        "category": CATEGORY_RESULTS,
        "unit": "currency",
        "basis": "recorded",
        "description": "Actual assignment fees recorded for closed/assignment deals in the period; unknown is excluded and reported as unknown.",
    },
    "funds_received_cents": {
        "label": "Funds received",
        "category": CATEGORY_RESULTS,
        "unit": "currency",
        "basis": "recorded",
        "description": "Actual funds received toward assignment fees, tracked separately from contract execution and closing.",
    },
    "outstanding_receivables_cents": {
        "label": "Outstanding assignment fees",
        "category": CATEGORY_RESULTS,
        "unit": "currency",
        "basis": "recorded",
        "description": "Actual assignment fee minus funds received, computed only where both values are known.",
    },
    "deal_gross_profit_cents": {
        "label": "Gross profit",
        "category": CATEGORY_RESULTS,
        "unit": "currency",
        "basis": "recorded",
        "description": "Actual assignment fee minus recorded actual assignment costs; computed only where both actual values are known.",
    },
    "avg_days_contract_to_assignment": {
        "label": "Days contract to assignment",
        "category": CATEGORY_RESULTS,
        "unit": "days",
        "basis": "recorded",
        "description": "Average days from acquisition contract execution to signed assignment agreement for assignments secured in the period.",
    },
    "avg_days_contract_to_close": {
        "label": "Days contract to close",
        "category": CATEGORY_RESULTS,
        "unit": "days",
        "basis": "recorded",
        "description": "Average days from acquisition contract execution to completed closing for closed deals in the period.",
    },
    # ── Conversion rates ───────────────────────────────────────────────────
    "contact_rate": {
        "label": "Contact rate",
        "category": CATEGORY_CONVERSION,
        "unit": "rate",
        "numerator": "human_contacts",
        "denominator": "finalized_attempts",
        "threshold_key": "valid_attempts",
        "basis": "recorded",
        "description": "Live contacts divided by finalized structured outbound call attempts. Pending outcomes and uncertain/failed dispatches are excluded; legacy attempts are reported separately.",
    },
    "attempts_per_worked_contact": {
        "label": "Attempts per contact worked",
        "category": CATEGORY_PRODUCTIVITY,
        "unit": "rate",
        "numerator": "valid_attempts",
        "denominator": "contacts_worked",
        "threshold_key": "valid_attempts",
        "basis": "recorded",
        "description": "Valid outbound attempts divided by distinct contacts worked in the period. Lower can indicate efficient first-contact routing; shown with counts, not as a standalone ranking target.",
    },
    "legacy_contact_rate_estimate": {
        "label": "Legacy contact rate (estimate)",
        "category": CATEGORY_CONVERSION,
        "unit": "rate",
        "numerator": "legacy_human_contacts_estimate",
        "denominator": "legacy_attempts",
        "threshold_key": "valid_attempts",
        "basis": "legacy_estimate",
        "description": "Legacy duration/disposition heuristic contact rate; separately labelled and never used for structured rankings.",
    },
    "meaningful_conversation_rate": {
        "label": "Meaningful conversation rate",
        "category": CATEGORY_CONVERSION,
        "unit": "rate",
        "numerator": "meaningful_human_contacts",
        "denominator": "human_contacts",
        "threshold_key": "human_contacts",
        "basis": "recorded",
        "description": "Finalized structured live outbound contacts with a linked confirmed meaningful conversation divided by structured live contacts (aligned numerator/denominator).",
    },
    "appointment_booking_rate": {
        "label": "Appointment booking rate",
        "category": CATEGORY_CONVERSION,
        "unit": "rate",
        "numerator": "appointments_booked",
        "denominator": "meaningful_conversations",
        "threshold_key": "meaningful_conversations",
        "basis": "recorded",
        "description": "Appointments booked divided by confirmed meaningful conversations in the period (period activity ratio).",
    },
    "appointment_show_rate": {
        "label": "Appointment show rate",
        "category": CATEGORY_CONVERSION,
        "unit": "rate",
        "numerator": "appointments_completed",
        "denominator": "eligible_appointments",
        "threshold_key": "eligible_appointments",
        "basis": "recorded",
        "description": "Completed appointments divided by completed plus no-show appointments (cancellations, reschedules and pending are reported separately).",
    },
    "appointment_no_show_rate": {
        "label": "Appointment no-show rate",
        "category": CATEGORY_CONVERSION,
        "unit": "rate",
        "numerator": "appointments_no_show",
        "denominator": "eligible_appointments",
        "threshold_key": "eligible_appointments",
        "basis": "recorded",
        "description": "No-show appointments divided by completed plus no-show appointments.",
    },
    "draft_to_offer_rate": {
        "label": "Draft to offer rate",
        "category": CATEGORY_CONVERSION,
        "unit": "rate",
        "numerator": "offers_submitted",
        "denominator": "drafts_sent",
        "threshold_key": "eligible_offers",
        "basis": "recorded",
        "description": "Lead offers submitted divided by lead drafts sent in the period.",
    },
    "offer_to_contract_rate": {
        "label": "Offer to contract rate",
        "category": CATEGORY_CONVERSION,
        "unit": "rate",
        "numerator": "contracts_signed",
        "denominator": "offers_submitted",
        "threshold_key": "eligible_offers",
        "basis": "recorded",
        "description": "Acquisition contracts executed divided by offers submitted in the period.",
    },
    "buyer_qualification_rate": {
        "label": "Buyer qualification rate",
        "category": CATEGORY_DISPOSITIONS,
        "unit": "rate",
        "numerator": "buyer_qualifications",
        "denominator": "buyer_human_contacts",
        "threshold_key": "human_contacts",
        "basis": "recorded",
        "description": "Buyer qualification transitions performed by the employee divided by structured live contacts with buyers.",
    },
    "offer_to_assignment_rate": {
        "label": "Buyer offer to assignment rate",
        "category": CATEGORY_DISPOSITIONS,
        "unit": "rate",
        "numerator": "assignments_secured",
        "denominator": "buyer_offers_made",
        "threshold_key": "eligible_offers",
        "basis": "recorded",
        "description": "Signed assignment agreements divided by buyer offers recorded in the period; rejected or withdrawn negotiations are not dispositions.",
    },
    "assignment_to_close_rate": {
        "label": "Assignment to closed rate",
        "category": CATEGORY_DISPOSITIONS,
        "unit": "rate",
        "numerator": "deals_closed",
        "denominator": "assignments_secured",
        "threshold_key": "eligible_offers",
        "basis": "recorded",
        "description": "Closed deals divided by assignments secured in the period.",
    },
    # ── Workload health ────────────────────────────────────────────────────
    "active_assigned_contacts": {
        "label": "Active assigned contacts",
        "category": CATEGORY_WORKLOAD,
        "unit": "count",
        "basis": "recorded",
        "description": "Current contacts owned/allocated to the employee in active work state.",
    },
    "unworked_overdue_count": {
        "label": "Unworked allocations past threshold",
        "category": CATEGORY_WORKLOAD,
        "unit": "count",
        "basis": "recorded",
        "description": "Active allocations without legitimate first outreach beyond the configured business-day threshold. Legacy estimated allocation dates are excluded.",
    },
    "worked_needs_decision_count": {
        "label": "Worked contacts needing next action",
        "category": CATEGORY_WORKLOAD,
        "unit": "count",
        "basis": "recorded",
        "description": "Worked contacts with no appropriate next action beyond the configured threshold; intentionally parked, restricted or blocked contacts are excluded.",
    },
    "overdue_commitments_total": {
        "label": "Overdue commitments",
        "category": CATEGORY_WORKLOAD,
        "unit": "count",
        "basis": "recorded",
        "description": "Individual open commitments past their responsible employee's deadline (events, callbacks, SMS response SLA, SMS commitments). Each canonical commitment is counted once, so multiple overdue commitments on one contact each count; parked follow-ups and relationship check-ins are reported separately. Applied against distinct contact IDs for workload avoidance.",
    },
    "pending_transaction_tasks": {
        "label": "Pending transaction tasks",
        "category": CATEGORY_WORKLOAD,
        "unit": "count",
        "basis": "recorded",
        "description": "Open structured transaction tasks for which the operator is the named responsible representative or the current accountable department owner (task completion never fabricates closing or receipts).",
    },
    "overdue_transaction_tasks": {
        "label": "Overdue transaction tasks",
        "category": CATEGORY_WORKLOAD,
        "unit": "count",
        "basis": "recorded",
        "description": "Pending structured transaction tasks whose recorded deadline is past (organization timezone/DST-aware due dates stored normalized to UTC).",
    },
    "tc_coordinated_active_deals": {
        "label": "TC-coordinated active deals",
        "category": CATEGORY_WORKLOAD,
        "unit": "count",
        "basis": "recorded",
        "description": "Currently active deals where the operator holds an accepted or management-authorized Transaction Coordination responsibility (current accountability, not completed-outcome credit).",
    },
    "active_disposition_responsibilities": {
        "label": "Active Dispositions responsibilities",
        "category": CATEGORY_WORKLOAD,
        "unit": "count",
        "basis": "recorded",
        "description": "Currently active deals where the operator is the accountable Dispositions owner (current accountability, not completed-outcome credit).",
    },
    "historical_disposition_responsibilities": {
        "label": "Historical Dispositions responsibilities",
        "category": CATEGORY_WORKLOAD,
        "unit": "count",
        "basis": "recorded",
        "description": "Deals where the operator previously held Dispositions responsibility preserved in historical attribution after transfer, without granting current operational access or rewriting prior credit.",
    },
    "overdue_events": {
        "label": "Overdue events",
        "category": CATEGORY_WORKLOAD,
        "unit": "count",
        "basis": "recorded",
        "description": "Individual pending calendar events/callbacks past their scheduled deadline for which the employee is responsible (commitment count, not unique contacts).",
    },
    "overdue_sms_responses": {
        "label": "Overdue SMS responses",
        "category": CATEGORY_WORKLOAD,
        "unit": "count",
        "basis": "recorded",
        "description": "Individual SMS response obligations past the existing business-hours SLA (commitment count, not unique contacts).",
    },
    "overdue_sms_commitments": {
        "label": "Overdue SMS commitments",
        "category": CATEGORY_WORKLOAD,
        "unit": "count",
        "basis": "recorded",
        "description": "Individual pending SMS conversation commitments past their scheduled time (commitment count, not unique contacts).",
    },
    "parked_due_count": {
        "label": "Parked follow-ups due",
        "category": CATEGORY_WORKLOAD,
        "unit": "count",
        "basis": "recorded",
        "description": "Parked follow-up review commitments whose specified review date has arrived (one per parked contact); reported separately for visibility, not as negligence.",
    },
    "overdue_relationship_maintenance": {
        "label": "Overdue relationship check-ins",
        "category": CATEGORY_WORKLOAD,
        "unit": "count",
        "basis": "recorded",
        "description": "Current maintained relationships whose canonical check-in deadline has passed under the existing maintenance schedule; counted separately from operational overdue commitments (one per relationship contact).",
    },
    "oldest_unworked_business_days": {
        "label": "Oldest unworked allocation",
        "category": CATEGORY_WORKLOAD,
        "unit": "business_days",
        "basis": "recorded",
        "description": "Age in business days of the oldest current active allocation without legitimate first outreach (recorded allocation dates only).",
    },
    # ── Relationship development ───────────────────────────────────────────
    "relationships_established_new": {
        "label": "Newly established relationships",
        "category": CATEGORY_RELATIONSHIPS,
        "unit": "count",
        "basis": "recorded",
        "description": "Relationships newly reaching Nurture or Active from Cold/unknown in the period, credited to the employee who performed the status change. Repeated submissions and ownership assignments are excluded.",
    },
    "relationships_progressed": {
        "label": "Nurture to Active progressions",
        "category": CATEGORY_RELATIONSHIPS,
        "unit": "count",
        "basis": "recorded",
        "description": "Relationships progressing from Nurture to Active in the period, credited to the employee performing the transition.",
    },
    "relationships_reactivated": {
        "label": "Dormant relationships reactivated",
        "category": CATEGORY_RELATIONSHIPS,
        "unit": "count",
        "basis": "recorded",
        "description": "Dormant relationships returning to Nurture or Active in the period, credited to the employee performing the transition.",
    },
    "relationship_meaningful_interactions": {
        "label": "Relationship meaningful interactions",
        "category": CATEGORY_RELATIONSHIPS,
        "unit": "count",
        "basis": "recorded",
        "description": "Confirmed meaningful interactions with agents/buyers attributed to the employee performing the interaction.",
    },
    "relationships_recent_meaningful": {
        "label": "Relationships with recent meaningful contact",
        "category": CATEGORY_RELATIONSHIPS,
        "unit": "count",
        "basis": "recorded",
        "description": "Current Nurture/Active relationships owned by the employee with a meaningful interaction in the last 30 days (ownership is operational context).",
    },
    "relationship_checkin_adherence_rate": {
        "label": "Relationship check-in adherence",
        "category": CATEGORY_RELATIONSHIPS,
        "unit": "rate",
        "numerator": "relationships_on_track",
        "denominator": "relationships_on_track_or_overdue",
        "threshold_key": "eligible_appointments",
        "basis": "recorded",
        "description": "Current Nurture/Active relationships within their maintenance check-in deadline divided by relationships on track or overdue, using the existing configurable maintenance schedule.",
    },
    # ── Data quality ───────────────────────────────────────────────────────
    "calls_missing_outcome": {
        "label": "Calls missing required outcome",
        "category": CATEGORY_DATA_QUALITY,
        "unit": "count",
        "basis": "recorded",
        "description": "Outbound attempts with outcome_state=required and no recorded business outcome.",
    },
    "unattributed_calls": {
        "label": "Unattributed calls",
        "category": CATEGORY_DATA_QUALITY,
        "unit": "count",
        "basis": "recorded",
        "description": "Calls in scope with no recorded initiating/answering employee.",
    },
    "legacy_calls": {
        "label": "Legacy-era calls",
        "category": CATEGORY_DATA_QUALITY,
        "unit": "count",
        "basis": "legacy_estimate",
        "description": "Calls from the pre-structured-outcome era (outcome_state=not_required).",
    },
    "contacts_missing_source": {
        "label": "Contacts missing source",
        "category": CATEGORY_DATA_QUALITY,
        "unit": "count",
        "basis": "recorded",
        "description": "Contacts acquired in the period with no recorded original acquisition source/campaign.",
    },
    "deals_missing_financials": {
        "label": "Deals with unknown financials",
        "category": CATEGORY_DATA_QUALITY,
        "unit": "count",
        "basis": "recorded",
        "description": "Assignment-signed or closed deals where actual fee or funds received is not recorded (unknown, not zero).",
    },
    "operators_without_role_history": {
        "label": "Employees without role history coverage",
        "category": CATEGORY_DATA_QUALITY,
        "unit": "count",
        "basis": "recorded",
        "description": "Employees whose events in the period have no recorded role snapshot (historical roles are not fabricated).",
    },
}

# Which metric groups are most relevant to each responsibility preset.
ROLE_METRIC_KEYS: dict[str, dict[str, list[str]]] = {
    ROLE_APPOINTMENT_SETTER: {
        "activity": [
            "valid_attempts", "human_contacts", "meaningful_conversations",
            "appointments_booked", "appointments_rescheduled", "appointments_pending",
            "handoffs_originated",
        ],
        "conversion": [
            "contact_rate", "meaningful_conversation_rate", "appointment_booking_rate",
            "appointment_show_rate", "appointment_no_show_rate",
        ],
        "results": [
            "appointments_booked", "appointments_completed", "appointments_no_show",
            "appointments_canceled", "assisted_contracts_signed",
            "handoffs_originated", "handoffs_accepted_outcome",
            "handoffs_declined", "handoffs_withdrawn", "handoffs_returned",
        ],
        "workload": [
            "active_assigned_contacts", "unworked_overdue_count",
            "worked_needs_decision_count", "overdue_commitments_total",
        ],
    },
    ROLE_FULL_CYCLE: {
        "activity": [
            "valid_attempts", "human_contacts", "meaningful_conversations",
            "appointments_conducted", "appointments_completed", "drafts_sent",
            "offers_submitted", "contracts_signed", "handoffs_accepted",
        ],
        "conversion": [
            "contact_rate", "meaningful_conversation_rate", "appointment_show_rate",
            "draft_to_offer_rate", "offer_to_contract_rate",
        ],
        "results": [
            "appointments_conducted", "drafts_sent", "offers_submitted",
            "contracts_signed", "acquisition_contract_value_cents",
            "handoffs_accepted",
        ],
        "relationships": [
            "relationships_established_new", "relationships_progressed",
            "relationships_reactivated", "relationship_meaningful_interactions",
            "relationship_checkin_adherence_rate",
        ],
        "workload": [
            "active_assigned_contacts", "unworked_overdue_count",
            "worked_needs_decision_count", "overdue_commitments_total",
            "overdue_relationship_maintenance",
        ],
    },
    ROLE_DISPOSITIONS: {
        "activity": [
            "buyer_engagements", "buyer_offers_made", "buyer_qualifications",
            "assignments_secured", "deals_closed", "email_replies",
            "marketing_drafts_created", "marketing_approvals",
        ],
        "dispositions": [
            "buyer_qualifications", "buyer_engagements", "buyer_offers_made",
            "assignments_secured", "deals_closed", "deal_fell_through",
            "actual_assignment_fee_cents", "funds_received_cents",
            "outstanding_receivables_cents", "avg_days_contract_to_assignment",
            "avg_days_contract_to_close",
        ],
        "conversion": [
            "buyer_qualification_rate", "offer_to_assignment_rate",
            "assignment_to_close_rate",
        ],
        "relationships": [
            "relationships_established_new", "relationships_progressed",
            "relationships_reactivated", "relationship_meaningful_interactions",
            "relationship_checkin_adherence_rate",
        ],
        "workload": [
            "active_assigned_contacts", "worked_needs_decision_count",
            "overdue_commitments_total", "overdue_relationship_maintenance",
        ],
    },
    ROLE_TRANSACTION_COORDINATOR: {
        "results": [
            "assignments_secured", "deals_closed", "closings_coordinated",
            "on_time_closings", "late_closings", "unknown_target_closings",
            "avg_days_contract_to_close",
        ],
        "workload": [
            "worked_needs_decision_count", "overdue_commitments_total",
            "overdue_events",
        ],
    },
    ROLE_ADMINISTRATOR: {
        "activity": ["valid_attempts", "meaningful_conversations", "contracts_signed"],
        "results": ["contracts_signed", "assignments_secured", "deals_closed"],
        "workload": [
            "active_assigned_contacts", "unworked_overdue_count",
            "worked_needs_decision_count", "overdue_commitments_total",
        ],
    },
}

# Extra assisted/downstream metric labels used in role result cards.
ASSISTED_METRIC_METADATA: dict[str, dict[str, Any]] = {
    "assisted_contracts_signed": {
        "label": "Assisted contracts (appointments or accepted handoffs)",
        "category": CATEGORY_RESULTS,
        "unit": "count",
        "basis": "recorded",
        "description": "Acquisition contracts executed in the period on leads where the employee booked a completed appointment or originated an accepted handoff before the milestone. Deduplicated per lead, employee and milestone; full-cycle representatives receive primary milestone credit.",
    },
    "assisted_assignments_secured": {
        "label": "Assisted assignments (appointments or accepted handoffs)",
        "category": CATEGORY_RESULTS,
        "unit": "count",
        "basis": "recorded",
        "description": "Signed assignments on deals whose lead had a prior completed appointment booked or accepted handoff originated by the employee; deduplicated per lead, employee and milestone.",
    },
}


def metric_metadata(key: str) -> dict[str, Any]:
    if key in METRICS:
        return {**METRICS[key], "key": key}
    if key in ASSISTED_METRIC_METADATA:
        return {**ASSISTED_METRIC_METADATA[key], "key": key}
    return {
        "key": key,
        "label": key.replace("_", " ").title(),
        "category": CATEGORY_ACTIVITY,
        "unit": "count",
        "basis": "recorded",
        "description": "",
    }


def registry_payload() -> dict[str, Any]:
    metrics = [metric_metadata(key) for key in sorted(list(METRICS.keys()) + list(ASSISTED_METRIC_METADATA.keys()))]
    return {
        "categories": [
            {"key": key, "label": label} for key, label in CATEGORY_LABELS.items()
        ],
        "metrics": metrics,
        "metrics_by_key": {m["key"]: m for m in metrics},
        "role_families": [
            {"key": role, "label": ROLE_LABELS[role], "metric_groups": ROLE_METRIC_KEYS.get(role, {})}
            for role in list(ROLE_ORDER) + ["unspecified"]
        ],
        "threshold_labels": THRESHOLD_LABELS,
        "basis_labels": {
            "recorded": "Recorded",
            "legacy_estimate": "Legacy estimate",
            "derived_legacy": "Derived from history",
            "explicit_role": "Explicit role evidence",
            "unavailable": "Unavailable",
        },
    }


def metric_object(
    key: str,
    *,
    value: Optional[float | int] = None,
    numerator: Optional[int] = None,
    denominator: Optional[int] = None,
    sample_size: Optional[int] = None,
    threshold: Optional[int] = None,
    threshold_key: Optional[str] = None,
    sufficient_sample: Optional[bool] = None,
    basis: Optional[str] = None,
    note: Optional[str] = None,
    available: bool = True,
    extra: Optional[dict[str, Any]] = None,
) -> dict[str, Any]:
    meta = metric_metadata(key)
    resolved_basis = basis or meta.get("basis") or "recorded"
    if not available:
        value = None
    out: dict[str, Any] = {
        "key": key,
        "label": meta.get("label", key),
        "category": meta.get("category"),
        "unit": meta.get("unit", "count"),
        "value": value,
        "numerator": numerator,
        "denominator": denominator,
        "sample_size": sample_size if sample_size is not None else (denominator if denominator is not None else (value if isinstance(value, int) else None)),
        "threshold": threshold,
        "threshold_key": threshold_key,
        "sufficient_sample": sufficient_sample,
        "rankable": bool(sufficient_sample) if sufficient_sample is not None else False,
        "basis": resolved_basis,
        "available": available,
        "description": meta.get("description", ""),
    }
    if note:
        out["note"] = note
    if extra:
        out.update(extra)
    return out


def count_metric(key: str, value: Optional[int], *, basis: Optional[str] = None, note: Optional[str] = None, extra: Optional[dict[str, Any]] = None) -> dict[str, Any]:
    available = value is not None
    return metric_object(
        key,
        value=value if value is not None else 0,
        sample_size=value if value is not None else None,
        basis=basis,
        note=note,
        available=available,
        extra=extra,
    )


def rate_metric(
    key: str,
    numerator: int,
    denominator: int,
    *,
    threshold: int,
    threshold_key: str,
    basis: Optional[str] = None,
    note: Optional[str] = None,
) -> dict[str, Any]:
    available = denominator > 0
    value = (float(numerator) / float(denominator)) if available else None
    sufficient = available and denominator >= int(threshold or 0)
    if not available:
        note = note or "No eligible denominator in this period."
    elif not sufficient:
        note = note or f"Below minimum sample of {threshold} {THRESHOLD_LABELS.get(threshold_key, threshold_key)}."
    return metric_object(
        key,
        value=value,
        numerator=numerator if available else None,
        denominator=denominator if available else None,
        sample_size=denominator if available else 0,
        threshold=threshold,
        threshold_key=threshold_key,
        sufficient_sample=sufficient,
        basis=basis,
        note=note,
        available=available,
    )
