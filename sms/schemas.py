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

from typing import Any, Literal, Optional
import re

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator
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

# Outbound media (image) rules. Only these types may be attached to a send —
# all three are universally MMS-eligible and web-renderable. Inbound media is
# NOT restricted to this set (hands-free formats like HEIC are accepted and
# converted server-side); this gate is outbound-only.
OUTBOUND_IMAGE_TYPES = frozenset({"image/jpeg", "image/png", "image/gif"})

# Twilio MMS media limits: <= 5 MB per message and <= 10 media URLs per message.
# Mirrored on the upload endpoint (rejects an oversized/unknown-type file) and
# on the send schema (caps media_ids per message).
SMS_MEDIA_MAX_BYTES = 5 * 1024 * 1024
SMS_MEDIA_MAX_ATTACHMENTS = 10

# Preview/label used when a message carries media but no caption text, so the
# conversation rail, notifications, and empty bubbles never render blank.
MEDIA_ONLY_PLACEHOLDER = "[Photo]"

# Consent keywords — EXACT match on the trimmed, uppercased body.
OPT_OUT_KEYWORDS = frozenset({"STOP", "STOPALL", "UNSUBSCRIBE", "CANCEL", "END", "QUIT"})
OPT_IN_KEYWORDS = frozenset({"START", "YES", "UNSTOP"})
HELP_KEYWORDS = frozenset({"HELP"})

# The seven canonical campaign templates seeded by migration 045 as global
# rows in sms_templates (bodies from templates/sms_campaigns.json). This is the
# pre-DB fallback registry the service still resolves against when the table is
# empty/unavailable; admins can add further keys through /api/sms/templates.
VALID_TEMPLATE_KEYS = frozenset({
    "agent_missed_call",
    "homeowner_offer",
    "buyer_deal",
    "meta_lead_no_pickup",
    "agent_missed_appointment",
    "agent_initial_no_answer",
    "buyer_market_deal",
    "buyer_outreach",
})

# Recipient kinds a template body is written for (mirrors VALID_ENTITY_KINDS;
# the DB CHECK on sms_templates.audience enforces the same three). The pickers
# filter templates to the thread/batch recipient kind.
VALID_TEMPLATE_AUDIENCES = frozenset({"agent", "prospect", "buyer"})

# Template keys are stable slugs stored on sms_messages / message_logs, so they
# must stay URL/filename safe. Mirrors the seed ids; enforced on create.
TEMPLATE_KEY_PATTERN = re.compile(r"^[a-z0-9_]{2,64}$")

# Skip reasons for the batch result payload.
VALID_SKIP_REASONS = frozenset({
    "no_phone", "dnc", "scope", "not_found", "suppressed",
})

# Conversation/message status vocabularies (mirror migration 027 + 103 CHECKs).
VALID_CONVERSATION_STATUSES = frozenset({"open", "closed"})
VALID_MESSAGE_STATUSES = frozenset({"queued", "accepted", "sent", "delivered", "failed", "undelivered"})
VALID_MESSAGE_DIRECTIONS = frozenset({"inbound", "outbound"})
VALID_MESSAGE_ORIGINS = frozenset({"inbound", "manual", "batch", "automated", "system"})


# ── Request models ───────────────────────────────────────────────────────────

class SmsSendRequest(BaseModel):
    """One 1:1 message to a resolved agent, prospect, or buyer.

    Carries either a text body, one or more previously-uploaded media ids, or
    both — an image-only message (media_ids with an empty body) is valid.
    """

    entity_kind: Literal["agent", "prospect", "buyer"] = Field(
        ..., description="Which entity table the recipient belongs to."
    )
    entity_id: str = Field(..., description="agents.id / leads.id / buyers.id of the recipient.")
    body: str = Field(
        default="", max_length=SMS_BODY_MAX,
        description=f"Message body (optional when media_ids are present); <= {SMS_BODY_MAX} characters.",
    )
    media_ids: list[str] = Field(
        default_factory=list, max_length=SMS_MEDIA_MAX_ATTACHMENTS,
        description=(
            "Ids returned by POST /api/sms/media. Images only; "
            f"at most {SMS_MEDIA_MAX_ATTACHMENTS} per message."
        ),
    )
    client_request_id: str | None = Field(
        default=None, max_length=128,
        description="Caller-generated idempotency key for this send request.",
    )
    contact_phone: str | None = Field(
        default=None, max_length=32,
        description="Optional saved contact phone to send to; defaults to the contact's primary phone.",
    )
    reply_to_message_id: str | None = Field(
        default=None, max_length=64,
        description="Optional message id this outbound message replies to.",
    )
    retry_of_message_id: str | None = Field(
        default=None, max_length=64,
        description="Optional failed message id being manually retried.",
    )

    @field_validator("body")
    @classmethod
    def _strip_body(cls, v: str) -> str:
        return (v or "").strip()

    @field_validator("media_ids")
    @classmethod
    def _dedupe_media_ids(cls, v: list[str]) -> list[str]:
        out: list[str] = []
        seen: set[str] = set()
        for mid in v:
            mid = (mid or "").strip()
            if mid and mid not in seen:
                seen.add(mid)
                out.append(mid)
        return out

    @model_validator(mode="after")
    def _require_content(self) -> "SmsSendRequest":
        if not self.body and not self.media_ids:
            raise ValueError("A message must have a body or at least one attachment.")
        return self


class SmsBatchRecipient(BaseModel):
    """One recipient of a batch text."""

    kind: Literal["agent", "prospect", "buyer"] = Field(
        ..., description="Which entity table the recipient belongs to."
    )
    entity_id: str = Field(..., description="agents.id / leads.id / buyers.id of the recipient.")


class SmsBatchRequest(BaseModel):
    """Batch text: one campaign template key XOR one literal body."""

    template_key: str | None = Field(
        default=None, max_length=64,
        description=(
            "Registered campaign template key (sms_templates registry, managed "
            "via /api/sms/templates). Validated against the live registry in "
            "SmsService.send_batch — the set is no longer a static Literal so "
            "admins can create custom templates."
        ),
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

    @field_validator("template_key")
    @classmethod
    def _validate_template_key(cls, v: str | None) -> str | None:
        if v is None:
            return None
        key = v.strip()
        if not key:
            return None
        if not TEMPLATE_KEY_PATTERN.match(key):
            raise ValueError("template_key must be a lowercase slug (a-z, 0-9, _).")
        return key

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


# ── Template CRUD models (sms_templates registry) ────────────────────────────

class SmsTemplateCreateRequest(BaseModel):
    """POST /api/sms/templates — create a new campaign template (ADMIN only)."""

    template_key: str = Field(
        ..., min_length=2, max_length=64,
        description="Stable slug stored on message_logs; a-z, 0-9, underscore.",
    )
    label: str = Field(..., min_length=1, max_length=120, description="Display label.")
    audience: Literal["agent", "prospect", "buyer"] = Field(
        ..., description="Recipient kind this copy is written for."
    )
    body: str = Field(
        ..., min_length=1, max_length=SMS_BODY_MAX,
        description="Spintax body with {{ variable }} tokens.",
    )

    @field_validator("template_key")
    @classmethod
    def _slug(cls, v: str) -> str:
        key = v.strip()
        if not TEMPLATE_KEY_PATTERN.match(key):
            raise ValueError("template_key must be a lowercase slug (a-z, 0-9, _).")
        return key

    @field_validator("label", "body")
    @classmethod
    def _strip_required(cls, v: str) -> str:
        out = v.strip()
        if not out:
            raise ValueError("must not be blank")
        return out


class SmsTemplateUpdateRequest(BaseModel):
    """PATCH /api/sms/templates/{template_key} — edit a template (ADMIN only).

    Uses model_dump(exclude_unset=True) so an omitted field is left untouched
    (clear-vs-ignore semantics); the key itself is immutable.
    """

    label: str | None = Field(default=None, min_length=1, max_length=120)
    audience: Literal["agent", "prospect", "buyer"] | None = Field(default=None)
    body: str | None = Field(default=None, min_length=1, max_length=SMS_BODY_MAX)
    is_active: bool | None = Field(default=None)

    @field_validator("label", "body")
    @classmethod
    def _strip_optional(cls, v: str | None) -> str | None:
        if v is None:
            return None
        out = v.strip()
        if not out:
            raise ValueError("must not be blank")
        return out


# ── Response models ──────────────────────────────────────────────────────────

class SmsTemplateItem(BaseModel):
    """One resolved campaign template (org override shadowing the global row)."""

    id: str
    organization_id: str | None = None
    template_key: str
    label: str
    audience: Literal["agent", "prospect", "buyer"]
    body: str
    version: int
    is_active: bool
    created_at: str
    updated_at: str


class SmsTemplateListResponse(BaseModel):
    """Bare list envelope for GET /api/sms/templates (todo: pagination later)."""

    items: list[SmsTemplateItem]


class SmsMessageMediaItem(BaseModel):
    """One stored attachment on a message.

    The bytes are streamed from GET /api/sms/media/{id}; the client fetches
    each id to a blob URL so the JWT never appears in an <img> query string.
    """

    id: str
    content_type: str
    byte_size: int
    filename: str | None = None


class SmsMediaUploadResponse(BaseModel):
    """Result of POST /api/sms/media — a staged outbound image upload.

    `id` is passed back inside SmsSendRequest.media_ids to attach the image to
    a message.
    """

    id: str
    content_type: str
    byte_size: int
    filename: str | None = None


class SmsMessageItem(BaseModel):
    """One message row in a conversation thread."""

    id: str
    conversation_id: str
    direction: Literal["inbound", "outbound"]
    body: str
    status: Literal["queued", "accepted", "sent", "delivered", "failed", "undelivered"]
    created_at: str
    # Attachment count stamped at insert time. When it exceeds len(media) the
    # client renders a placeholder while the background download finishes.
    num_media: int = 0
    media: list[SmsMessageMediaItem] = Field(default_factory=list)
    # Outbound attribution: stable operator id (existing sms_messages.operator_id
    # stores the username/JWT sub) and hydrated display name. Inbound messages
    # keep operator_id NULL — the external sender is the contact.
    operator_id: str | None = None
    operator_name: str | None = None
    # Phase 2E immutable message-level snapshots + attribution/evidence.
    sender_operator_id: str | None = None
    from_phone: str | None = None
    to_phone: str | None = None
    company_number: str | None = None
    origin: str | None = None
    classification: str | None = None
    provider_status: str | None = None
    error_code: str | None = None
    batch_id: str | None = None
    template_key: str | None = None
    is_batch: bool = False
    reply_to_message_id: str | None = None
    retry_of_message_id: str | None = None
    status_updated_at: str | None = None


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
    # Ownership-aware shared inbox (migration 089). assigned_operator_id is
    # the EFFECTIVE conversation responsibility: explicit conversation
    # assignment if set, otherwise the agent/buyer relationship owner.
    assigned_operator_id: str | None = None
    assigned_operator_name: str | None = None
    assignment_source: str = "unassigned"  # conversation | relationship | unassigned
    conversation_assigned_manually: bool = False
    relationship_owner_operator_id: str | None = None
    relationship_owner_name: str | None = None


class SmsConversationAssignmentRequest(BaseModel):
    """Body for PUT /api/sms/conversations/{id}/assignment."""

    operator_id: Optional[str] = Field(
        None,
        description="Operator id to assign conversation responsibility to; null clears the override.",
    )


class SmsConversationAssignmentResponse(BaseModel):
    """Updated conversation responsibility (never changes relationship owner)."""

    id: str
    assigned_operator_id: Optional[str] = None
    assigned_operator_name: Optional[str] = None
    assignment_source: str = "unassigned"
    conversation_assigned_manually: bool = False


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
    reason: str  # no_phone | dnc | scope | not_found | suppressed


class SmsBatchResponse(BaseModel):
    """202 Accepted result of POST /api/sms/batch."""

    queued_count: int
    skipped_count: int
    suppressed_count: int = 0
    skipped: list[SmsBatchSkippedItem] = Field(default_factory=list)
    batch_id: str | None = None


class SmsUnreadCounts(BaseModel):
    """Aggregate unread counts for the nav dot and the rail."""

    total: int
    by_kind: dict[str, int]


# ── Phase 2E response workflow schemas ──────────────────────────────────────

class SmsResponseSettingsResponse(BaseModel):
    organization_id: str
    overdue_monitoring_enabled: bool = True
    timezone: str = "America/New_York"
    business_days: list[int] = Field(default_factory=lambda: [1, 2, 3, 4, 5])
    business_start_minutes: int = 540
    business_end_minutes: int = 1020
    response_threshold_minutes: int = 120
    is_persisted: bool = False
    updated_by_operator_id: str | None = None
    updated_at: str | None = None

    @field_validator("overdue_monitoring_enabled", mode="before")
    @classmethod
    def _bool_monitoring(cls, v):
        return bool(int(v)) if isinstance(v, (int, str)) and str(v).isdigit() else bool(v)

    @field_validator("business_days", mode="before")
    @classmethod
    def _days_list(cls, v):
        if isinstance(v, str):
            return [int(x) for x in v.replace(" ", "").split(",") if x]
        return v


class SmsResponseSettingsUpdate(BaseModel):
    overdue_monitoring_enabled: bool = True
    timezone: str = Field(..., min_length=1, max_length=64)
    business_days: list[int] = Field(..., min_length=1, max_length=7)
    business_start_minutes: int = Field(..., ge=0, le=1439)
    business_end_minutes: int = Field(..., ge=1, le=1440)
    response_threshold_minutes: int = Field(..., ge=1, le=10080)

    @field_validator("timezone")
    @classmethod
    def _valid_timezone(cls, v: str) -> str:
        from zoneinfo import ZoneInfo, ZoneInfoNotFoundError
        try:
            ZoneInfo(v.strip())
        except (ZoneInfoNotFoundError, ValueError) as exc:
            raise ValueError("timezone must be a valid IANA timezone name") from exc
        return v.strip()

    @field_validator("business_days")
    @classmethod
    def _valid_days(cls, v: list[int]) -> list[int]:
        if any(day < 1 or day > 7 for day in v):
            raise ValueError("business_days must contain ISO weekdays 1-7")
        if not v:
            raise ValueError("At least one business day is required")
        return sorted(set(v))

    @model_validator(mode="after")
    def _valid_hours(self):
        if self.business_end_minutes <= self.business_start_minutes:
            raise ValueError("business_end_minutes must be after business_start_minutes")
        return self


class SmsConversationSendRequest(BaseModel):
    body: str = Field(default="", max_length=SMS_BODY_MAX)
    media_ids: list[str] = Field(default_factory=list, max_length=SMS_MEDIA_MAX_ATTACHMENTS)
    client_request_id: str | None = Field(default=None, max_length=128)
    contact_phone: str | None = Field(default=None, max_length=32)
    reply_to_message_id: str | None = Field(default=None, max_length=64)
    retry_of_message_id: str | None = Field(default=None, max_length=64)

    @field_validator("body")
    @classmethod
    def _strip_body(cls, v: str) -> str:
        return (v or "").strip()

    @model_validator(mode="after")
    def _require_content(self):
        if not self.body and not self.media_ids:
            raise ValueError("A message must have a body or at least one attachment.")
        return self


class SmsResolveRequest(BaseModel):
    reason: str = Field(default="mark_addressed", max_length=64)
    channel: str = Field(default="manual", max_length=32)
    source_type: str | None = Field(default=None, max_length=32)
    source_id: str | None = Field(default=None, max_length=128)
    notes: str | None = Field(default=None, max_length=4000)


class SmsDismissRequest(BaseModel):
    reason: str = Field(..., max_length=64)
    notes: str | None = Field(default=None, max_length=4000)
    source_type: str | None = Field(default=None, max_length=32)
    source_id: str | None = Field(default=None, max_length=128)


class SmsReopenRequest(BaseModel):
    reason: str | None = Field(default=None, max_length=500)


class SmsScheduleRequest(BaseModel):
    commitment_type: Literal["follow_up", "callback", "appointment"]
    scheduled_for: str = Field(..., max_length=64)
    notes: str | None = Field(default=None, max_length=4000)
    assigned_operator_id: str | None = Field(default=None, max_length=64)
    mark_addressed: bool = False
    resolution_reason: str | None = Field(default=None, max_length=64)


class SmsNoteCreateRequest(BaseModel):
    body: str = Field(..., min_length=1, max_length=4000)

    @field_validator("body")
    @classmethod
    def _strip_note(cls, v: str) -> str:
        out = v.strip()
        if not out:
            raise ValueError("Note content is required")
        return out


class SmsAssociationRequest(BaseModel):
    action: Literal["associate", "create"]
    entity_kind: Literal["prospect", "agent", "buyer"] | None = None
    entity_id: str | None = Field(default=None, max_length=64)
    name: str | None = Field(default=None, max_length=200)
    address: str | None = Field(default=None, max_length=500)
    confirm_merge: bool = False
    reason: str | None = Field(default=None, max_length=500)


class SmsDetachRequest(BaseModel):
    reason: str | None = Field(default=None, max_length=500)


class SmsClassifyRequest(BaseModel):
    classification: Literal["spam", "wrong_number", "vendor", "unrelated"]
    notes: str | None = Field(default=None, max_length=2000)
    clear: bool = False


class SmsDncRequest(BaseModel):
    notes: str | None = Field(default=None, max_length=2000)


class SmsRetryRequest(BaseModel):
    client_request_id: str | None = Field(default=None, max_length=128)
    contact_phone: str | None = Field(default=None, max_length=32)


class SmsMeaningfulRequest(BaseModel):
    notes: str | None = Field(default=None, max_length=2000)


class SmsFlexibleResponse(BaseModel):
    model_config = ConfigDict(extra="allow")


class SmsWorkspaceListResponse(SmsFlexibleResponse):
    items: list[dict[str, Any]]
    total: int
    page: int
    per_page: int
    pages: int
    counts: dict[str, Any]
    settings: dict[str, Any]
    workflow_enabled: bool


class SmsWorkspaceSummaryResponse(SmsFlexibleResponse):
    counts: dict[str, Any]
    settings: dict[str, Any]
    workflow_enabled: bool


class SmsWorkspaceContextResponse(SmsFlexibleResponse):
    conversation: dict[str, Any]
    contact: dict[str, Any]
    obligations: list[dict[str, Any]]
    obligation: dict[str, Any] | None = None
    commitments: list[dict[str, Any]]
    notes: list[dict[str, Any]]
    recent_calls: list[dict[str, Any]]
    permissions: dict[str, Any]


class SmsContactSearchResponse(SmsFlexibleResponse):
    items: list[dict[str, Any]]
    total: int


class SmsContactMessagesResponse(SmsFlexibleResponse):
    items: list[dict[str, Any]]
