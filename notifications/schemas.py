"""
backend/notifications/schemas.py

Pydantic schemas for the in-app notification system plus the event-type
registry. The registry is the single source of truth for:
- tier assignment (mandatory = admin-controlled org-wide; optional = per-user)
- the display label/description rendered by the Settings -> Notifications panel

Vocabulary rule: every event_type emitted anywhere in the codebase (documenso
webhook, buyer blast task, Twilio call fallback, list claims, admin team, lead
ingest, daily briefing) must exist here, or NotificationService.emit() logs
and skips it. Do not invent ad-hoc strings at emit sites.
"""

from __future__ import annotations

from typing import Optional

from pydantic import BaseModel, Field

# Tier vocabulary — mirrors the two-tier model in the notification
# preferences UI (Settings -> Notifications) and migration 020.
TIER_MANDATORY = "mandatory"
TIER_OPTIONAL = "optional"

# Event registry: event_type -> {tier, label, description}.
# MANDATORY events are controlled organization-wide by admins only;
# OPTIONAL events are controlled per-operator.
NOTIFICATION_CATALOG: dict[str, dict[str, str]] = {
    "contract.signed": {
        "tier": TIER_MANDATORY,
        "label": "Contract signed",
        "description": "A seller signed the purchase agreement (lead goes Under Contract).",
    },
    "contract.declined": {
        "tier": TIER_MANDATORY,
        "label": "Contract declined",
        "description": "A seller declined or rejected the purchase agreement.",
    },
    "contract.expired": {
        "tier": TIER_MANDATORY,
        "label": "Contract expired",
        "description": "A signature envelope expired without being completed.",
    },
    "call.missed": {
        "tier": TIER_MANDATORY,
        "label": "Missed call",
        "description": "An inbound call was missed or went to voicemail.",
    },
    # Phase 2C callback obligations. Mandatory items cover directly assigned
    # or newly actionable work; optional items cover pool/general activity.
    "callback.new": {
        "tier": TIER_MANDATORY,
        "label": "New callback",
        "description": "A new actionable callback obligation needs follow-up.",
    },
    "callback.assigned": {
        "tier": TIER_MANDATORY,
        "label": "Callback assigned to you",
        "description": "A callback obligation was assigned or delegated to you.",
    },
    "callback.reopened": {
        "tier": TIER_MANDATORY,
        "label": "Callback reopened",
        "description": "A resolved or dismissed callback was reopened and needs attention.",
    },
    "callback.overdue": {
        "tier": TIER_MANDATORY,
        "label": "Scheduled callback overdue",
        "description": "A scheduled callback passed its deadline by at least 15 minutes.",
    },
    "callback.reassignment_required": {
        "tier": TIER_MANDATORY,
        "label": "Callback needs reassignment",
        "description": "An employee was deactivated with outstanding callback responsibility.",
    },
    "callback.pool_activity": {
        "tier": TIER_OPTIONAL,
        "label": "Callback queue activity",
        "description": "A callback was returned to the authorized pool or otherwise changed without being assigned to you.",
    },
    "callback.claim_release": {
        "tier": TIER_OPTIONAL,
        "label": "Callback claim or release acknowledgement",
        "description": "A callback you claimed was released, or your claim was acknowledged.",
    },
    "communication.intake_exception": {
        "tier": TIER_MANDATORY,
        "label": "Unmapped inbound communication",
        "description": "An inbound call or message reached a receiving number without a verified organization mapping.",
    },
    "blast.zero_recipients": {
        "tier": TIER_MANDATORY,
        "label": "Blast: no matching buyers",
        "description": "A signed contract matched no buyers in its market.",
    },
    "blast.awaiting_approval": {
        "tier": TIER_MANDATORY,
        "label": "Blast awaiting approval",
        "description": "A signed contract is queued for its market's buyers and needs admin approval to send.",
    },
    "blast.failed": {
        "tier": TIER_MANDATORY,
        "label": "Buyer blast failed",
        "description": "The buyer blast emails could not be delivered.",
    },
    "blast.completed": {
        "tier": TIER_OPTIONAL,
        "label": "Buyer blast sent",
        "description": "A signed contract was emailed to the buyer list.",
    },
    "document.viewed": {
        "tier": TIER_OPTIONAL,
        "label": "Envelope viewed",
        "description": "A party opened the signature envelope.",
    },
    "lead.ingested": {
        "tier": TIER_OPTIONAL,
        "label": "New inbound lead",
        "description": "A new lead arrived from an external source (bookmarklet / webhook).",
    },
    # Mandatory tier: Meta ad conversions are high-intent speed-to-lead
    # events, so admins control the org-wide switch (recipient_operator_id
    # IS NULL). Distinct from the per-operator lead.ingested catch-all.
    "lead.facebook_ingested": {
        "tier": TIER_MANDATORY,
        "label": "New Facebook lead",
        "description": "A new lead arrived from a Meta/Facebook ad form (organization-wide, admin-controlled).",
    },
    # Second half of the two-step Meta funnel: the Instant Form captures
    # name + phone (no address in the housing special ad category), then the
    # seller submits the property address on the website. Mandatory for the
    # same reason as lead.facebook_ingested — the lead only becomes actionable
    # once the address is in hand.
    "lead.property_completed": {
        "tier": TIER_MANDATORY,
        "label": "Property info completed",
        "description": "A lead finished submitting their property details on the website (organization-wide, admin-controlled).",
    },
    "followup.due": {
        "tier": TIER_OPTIONAL,
        "label": "Follow-up due",
        "description": "A scheduled follow-up or meeting for a lead, agent, or buyer is due today.",
    },
    "team.call_started": {
        "tier": TIER_OPTIONAL,
        "label": "Teammate on a live call",
        "description": "A team member is on a live call (managers and admins).",
    },
    "list.claim_released": {
        "tier": TIER_OPTIONAL,
        "label": "List claim released",
        "description": "An administrator released your claimed list.",
    },
    "team.employee_created": {
        "tier": TIER_OPTIONAL,
        "label": "New team member",
        "description": "A new employee account was created in your organization.",
    },
    "team.manager_changed": {
        "tier": TIER_OPTIONAL,
        "label": "Reporting line changed",
        "description": "Your manager assignment was updated.",
    },
    # DBA Academy continuing-education notifications (Phase 1). Optional tier:
    # each operator controls them; links jump directly to the lesson.
    "training.ce_assigned": {
        "tier": TIER_OPTIONAL,
        "label": "New continuing education assigned",
        "description": "A continuing education lesson was assigned to you.",
    },
    "training.ce_due_soon": {
        "tier": TIER_OPTIONAL,
        "label": "Continuing education deadline approaching",
        "description": "A continuing education assignment is approaching its completion deadline.",
    },
    "training.ce_overdue": {
        "tier": TIER_OPTIONAL,
        "label": "Continuing education overdue",
        "description": "A continuing education assignment passed its deadline (production access is not affected).",
    },
    "sms.received": {
        "tier": TIER_MANDATORY,
        "label": "New text message",
        "description": "An inbound SMS arrived from an agent, prospect, or buyer.",
    },
    "sms.failed": {
        "tier": TIER_OPTIONAL,
        "label": "Text failed to deliver",
        "description": "An outbound SMS could not be delivered.",
    },
    "sms.opt_out": {
        "tier": TIER_MANDATORY,
        "label": "Contact opted out",
        "description": "A contact replied STOP and is blocked from texting and calls until they reply START.",
    },
    "sms.needs_response": {
        "tier": TIER_MANDATORY,
        "label": "Text needs a response",
        "description": "A conversation needs a human response.",
    },
    "sms.assigned": {
        "tier": TIER_MANDATORY,
        "label": "Conversation assigned to you",
        "description": "A text conversation was assigned or transferred to you.",
    },
    "sms.overdue": {
        "tier": TIER_MANDATORY,
        "label": "Text response overdue",
        "description": "A conversation needing response passed its configured deadline.",
    },
    "sms.commitment_overdue": {
        "tier": TIER_MANDATORY,
        "label": "Text follow-up overdue",
        "description": "A follow-up, callback, or appointment scheduled from Messages passed its due time.",
    },
    "sms.reopened": {
        "tier": TIER_MANDATORY,
        "label": "Text response reopened",
        "description": "A failed reply returned a conversation to Needs Response.",
    },
    "sms.reassignment_required": {
        "tier": TIER_MANDATORY,
        "label": "Text conversation needs reassignment",
        "description": "A deactivated employee's conversation returned to the shared queue.",
    },
    "sms.pool_activity": {
        "tier": TIER_OPTIONAL,
        "label": "Shared text queue activity",
        "description": "An unassigned conversation in your domain received activity.",
    },
    # Phase 5C acquisition handoffs.
    "handoff.created": {
        "tier": TIER_MANDATORY,
        "label": "Incoming opportunity handoff",
        "description": "A property opportunity was handed off to you and is awaiting acceptance.",
    },
    "handoff.accepted": {
        "tier": TIER_OPTIONAL,
        "label": "Handoff accepted",
        "description": "The receiving representative accepted your opportunity handoff.",
    },
    "handoff.declined": {
        "tier": TIER_MANDATORY,
        "label": "Handoff declined",
        "description": "The receiving representative declined your opportunity handoff.",
    },
    "handoff.withdrawn": {
        "tier": TIER_OPTIONAL,
        "label": "Handoff withdrawn",
        "description": "A pending opportunity handoff was withdrawn.",
    },
    "handoff.returned": {
        "tier": TIER_MANDATORY,
        "label": "Handoff returned / needs reassignment",
        "description": "An accepted opportunity handoff was returned or needs management reassignment.",
    },
    "handoff.reassigned": {
        "tier": TIER_MANDATORY,
        "label": "Handoff reassigned",
        "description": "An opportunity handoff was reassigned to you.",
    },
    "handoff.assigned": {
        "tier": TIER_MANDATORY,
        "label": "Opportunity responsibility assigned",
        "description": "A manager assigned you responsibility for a property opportunity.",
    },
    # Phase 5D deal coordination handoffs, tasks, and assignment agreements.
    "deal_handoff.offered": {
        "tier": TIER_MANDATORY,
        "label": "Incoming departmental responsibility handoff",
        "description": "A deal responsibility was handed off to you and is awaiting acceptance.",
    },
    "deal_handoff.queue_offer": {
        "tier": TIER_OPTIONAL,
        "label": "Available departmental handoff",
        "description": "A shared department queue offer is available for eligible representatives to claim.",
    },
    "deal_handoff.accepted": {
        "tier": TIER_OPTIONAL,
        "label": "Departmental handoff accepted",
        "description": "The receiving representative accepted a deal responsibility handoff.",
    },
    "deal_handoff.declined": {
        "tier": TIER_MANDATORY,
        "label": "Departmental handoff declined",
        "description": "The receiving representative declined a deal responsibility handoff.",
    },
    "deal_handoff.withdrawn": {
        "tier": TIER_OPTIONAL,
        "label": "Departmental handoff withdrawn",
        "description": "A pending deal responsibility handoff was withdrawn.",
    },
    "deal_handoff.returned": {
        "tier": TIER_MANDATORY,
        "label": "Departmental handoff returned",
        "description": "An accepted deal responsibility was returned to the shared queue.",
    },
    "deal_handoff.reassigned": {
        "tier": TIER_MANDATORY,
        "label": "Departmental responsibility assigned / reassigned",
        "description": "A manager assigned or reassigned departmental deal responsibility to you.",
    },
    "transaction_task.assigned": {
        "tier": TIER_MANDATORY,
        "label": "Transaction task assigned",
        "description": "A structured transaction task was assigned or reassigned to you.",
    },
    "transaction_task.completed": {
        "tier": TIER_OPTIONAL,
        "label": "Transaction task completed",
        "description": "A transaction task you created or coordinate was completed with recorded evidence.",
    },
    "transaction_task.updated": {
        "tier": TIER_OPTIONAL,
        "label": "Transaction task updated",
        "description": "A transaction task was rescheduled, waived, failed, canceled, reopened, or corrected.",
    },
    "assignment_agreement.dispatched": {
        "tier": TIER_OPTIONAL,
        "label": "Assignment agreement dispatched",
        "description": "An assignment agreement was dispatched for signature (dispatch is not execution).",
    },
    "assignment_agreement.executed": {
        "tier": TIER_MANDATORY,
        "label": "Assignment execution verified",
        "description": "Verified execution evidence was recorded for an assignment agreement.",
    },
}

MANDATORY_NOTIFICATION_TYPES: list[str] = [
    event_type for event_type, entry in NOTIFICATION_CATALOG.items()
    if entry["tier"] == TIER_MANDATORY
]

OPTIONAL_NOTIFICATION_TYPES: list[str] = [
    event_type for event_type, entry in NOTIFICATION_CATALOG.items()
    if entry["tier"] == TIER_OPTIONAL
]


class NotificationItem(BaseModel):
    """One feed row returned to the bell dropdown / notifications list."""

    id: str
    event_type: str = Field(description="Registered slug from NOTIFICATION_CATALOG")
    title: str
    body: str
    entity_type: Optional[str] = None
    entity_id: Optional[str] = None
    link: Optional[str] = None
    read_at: Optional[str] = None
    created_at: str


class NotificationListResponse(BaseModel):
    """Pagination envelope shared by every list endpoint (root AGENTS.md)."""

    items: list[NotificationItem]
    total: int
    page: int
    per_page: int
    pages: int


class UnreadCountResponse(BaseModel):
    """Unread badge count for the bell icon."""

    unread_count: int


class PreferenceItem(BaseModel):
    """One toggle row for the Settings -> Notifications panel."""

    event_type: str
    tier: str = Field(description="'mandatory' (admin org-wide) or 'optional' (per-user)")
    label: str
    description: str
    enabled: bool


class PreferencesResponse(BaseModel):
    """Full catalog merged with the effective enabled state."""

    items: list[PreferenceItem]


class PreferenceUpdateRequest(BaseModel):
    """Toggle one event type (per-user for optional, admin for mandatory)."""

    event_type: str
    enabled: bool
