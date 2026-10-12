"""
backend/sms/schemas.py

Pydantic v2 schemas and shared constants for the SMS Messaging Service.

Request/response models for the 1:1 send, the batch text endpoint, and the
conversation/message reads. Enum-like vocabulary mirrors the DB CHECK
constraints in migration 027 and the frontend SmsEntityKind / SmsConversation
types in frontend/src/lib/types.ts — change every copy together.

The consent keyword sets are the app-side source of truth for Twilio Opt-Out
Management: a contact that replies one of OPT_OUT_KEYWORDS is closed and
cannot be texted OR called again until they opt back in.
"""

from __future__ import annotations

from typing import Literal

from pydantic import BaseModel, Field, field_validator, model_validator
from typing_extensions import TypedDict

# ── Shared vocabulary ────────────────────────────────────────────────────────

# Conversation entity kinds exposed to the API. 'unknown' is webhook-internal
# only (an inbound SMS from a number that resolves to no CRM row).
VALID_ENTITY_KINDS = frozenset({"agent", "prospect", "buyer"})

# Batch recipient ceiling — mirrors the product cap (spec: <= 1000). This
# bounds the number of REQUEST recipients, not the number of SMS actually
# sent: a prospect with multiple phones can fan out to several sends.
BATCH_MAX_RECIPIENTS = 1000

# Hard ceiling on the number of outbound SMS a single batch may fan out to
# (owner_phone + potential_contacts when include_all_contacts is set). Without
# this, one "batch" could explode into thousands of sequential sends whose
# Twilio delivery-status callbacks look like a runaway loop. Enforced after
# per-recipient resolution, in SmsService.send_batch.
BATCH_MAX_SENDS = 500

# Outbound SMS body length ceiling (pre-encoding), shared by the 1:1 and batch
# send bodies. Mirrors the frontend SMS_BODY_MAX (frontend/src/lib/smsLimits.ts)
# so a composer can never submit a body the API would reject with a 422.
SMS_BODY_MAX = 2000

# Consent keywords — EXACT match on the trimmed, uppercased body.
OPT_OUT_KEYWORDS = frozenset({"STOP", "STOPALL", "UNSUBSCRIBE", "CANCEL", "END", "QUIT"})
OPT_IN_KEYWORDS = frozenset({"START", "YES", "UNSTOP"})
HELP_KEYWORDS = frozenset({"HELP"})

# Registered campaign templates (spintax sources in templates/sms_campaigns.json).
VALID_TEMPLATE_KEYS = frozenset({
    "agent_missed_call",
    "homeowner_offer",
    "buyer_deal",
    "meta_lead_no_pickup",
    "agent_missed_appointment",
    "agent_initial_no_answer",
    "buyer_market_deal",
})

# Skip reasons for the batch result payload.
VALID_SKIP_REASONS = frozenset({"no_phone", "dnc", "scope", "not_found"})

# Conversation/message status vocabularies (mirror migration 027 CHECKs).
VALID_CONVERSATION_STATUSES = frozenset({"open", "closed"})
VALID_MESSAGE_STATUSES = frozenset({"sent", "delivered", "failed"})
VALID_MESSAGE_DIRECTIONS = frozenset({"inbound", "outbound"})


# ── Request models ───────────────────────────────────────────────────────────

class SmsSendRequest(BaseModel):
    """One 1:1 SMS to a resolved agent, prospect, or buyer."""

    entity_kind: Literal["agent", "prospect", "buyer"] = Field(
        ..., description="Which entity table the recipient belongs to."
    )
    entity_id: str = Field(..., description="agents.id / leads.id / buyers.id of the recipient.")
    body: str = Field(
        ..., min_length=1, max_length=SMS_BODY_MAX,
        description=f"Message body (1..={SMS_BODY_MAX} characters after strip).",
    )

    @field_validator("body")
    @classmethod
    def _strip_body(cls, v: str) -> str:
        body = v.strip()
        if not body:
            raise ValueError("body must not be blank")
        return body


class SmsBatchRecipient(BaseModel):
    """One recipient of a batch text."""

    kind: Literal["agent", "prospect", "buyer"] = Field(
        ..., description="Which entity table the recipient belongs to."
    )
    entity_id: str = Field(..., description="agents.id / leads.id / buyers.id of the recipient.")


class SmsBatchRequest(BaseModel):
    """Batch text: one campaign template key XOR one literal body."""

    template_key: Literal[
        "agent_missed_call",
        "homeowner_offer",
        "buyer_deal",
        "meta_lead_no_pickup",
        "agent_missed_appointment",
        "agent_initial_no_answer",
        "buyer_market_deal",
    ] | None = Field(
        default=None, description="Registered campaign template key."
    )
    body: str | None = Field(
        default=None, max_length=SMS_BODY_MAX,
        description=(
            f"Literal body override (one of template_key/body required); "
            f"at most {SMS_BODY_MAX} characters."
        ),
    )
    recipients: list[SmsBatchRecipient] = Field(
        ..., max_length=BATCH_MAX_RECIPIENTS,
        description="Recipients to text; deduplicated by (kind, entity_id).",
    )
    list_ids: list[str] = Field(
        default_factory=list, max_length=16,
        description=(
            "Campaign list IDs this batch originates from (the composer's "
            "selected prospect/agent lists). The lists are stamped "
            "last_texted_at when the batch queues so the UI can tag them "
            "as Texted."
        ),
    )
    include_all_contacts: bool = Field(
        default=False,
        description=(
            "Prospect fan-out opt-in. When False (default) a prospect is "
            "texted ONLY on its verified owner_phone. When True the batch "
            "also blasts every phone in the lead's potential_contacts "
            "(unverified bulk-import contacts), subject to BATCH_MAX_SENDS."
        ),
    )

    @field_validator("list_ids")
    @classmethod
    def _dedupe_list_ids(cls, v: list[str]) -> list[str]:
        out: list[str] = []
        seen: set[str] = set()
        for lid in v:
            lid = lid.strip()
            if lid and lid not in seen:
                seen.add(lid)
                out.append(lid)
        return out

    @field_validator("body")
    @classmethod
    def _strip_body(cls, v: str | None) -> str | None:
        if v is None:
            return None
        body = v.strip()
        return body or None

    @model_validator(mode="after")
    def _exactly_one_source(self) -> "SmsBatchRequest":
        """One and only one of template_key / body is required."""
        if bool(self.template_key) == bool(self.body):
            raise ValueError("Exactly one of template_key or body must be provided.")
        return self

    @field_validator("recipients")
    @classmethod
    def _dedupe_recipients(cls, v: list[SmsBatchRecipient]) -> list[SmsBatchRecipient]:
        seen: set[tuple[str, str]] = set()
        out: list[SmsBatchRecipient] = []
        for r in v:
            key = (r.kind, r.entity_id)
            if key in seen:
                continue
            seen.add(key)
            out.append(r)
        return out


# ── Response models ──────────────────────────────────────────────────────────

class SmsMessageItem(BaseModel):
    """One message row in a conversation thread."""

    id: str
    conversation_id: str
    direction: Literal["inbound", "outbound"]
    body: str
    status: Literal["sent", "delivered", "failed"]
    created_at: str


class SmsConversationItem(BaseModel):
    """One conversation row for the Messages rail."""

    id: str
    entity_kind: Literal["agent", "prospect", "buyer", "unknown"]
    entity_id: str | None
    contact_name: str | None
    contact_phone: str
    status: Literal["open", "closed"]
    unread_count: int
    last_message_at: str
    last_message_body: str | None
    last_message_direction: Literal["inbound", "outbound"] | None
    opted_out_at: str | None


class SmsListResponse(BaseModel):
    """Pagination envelope shared by every list endpoint (root AGENTS.md)."""

    items: list[SmsConversationItem]
    total: int
    page: int
    per_page: int
    pages: int


class SmsMessagesResponse(BaseModel):
    """Pagination envelope for a single thread's messages."""

    items: list[SmsMessageItem]
    total: int
    page: int
    per_page: int
    pages: int


class SmsBatchSkippedItem(TypedDict):
    """One skipped recipient of a batch text, with the skip reason."""

    entity_id: str
    kind: str
    reason: str  # no_phone | dnc | scope | not_found


class SmsBatchResponse(BaseModel):
    """202 Accepted result of POST /api/sms/batch."""

    queued_count: int
    skipped_count: int
    skipped: list[SmsBatchSkippedItem] = Field(default_factory=list)


class SmsUnreadCounts(BaseModel):
    """Aggregate unread counts for the nav dot and the rail."""

    total: int
    by_kind: dict[str, int]
