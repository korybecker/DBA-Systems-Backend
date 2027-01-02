"""
backend/communications/eligibility.py

Central outbound communication eligibility service.

Every outbound pathway (1:1 SMS, batch SMS, individual calls, power-dialer
calls, buyer blasts, marketing broadcasts, agent offer emails, automated
follow-ups, retries/resends, and test sends) evaluates recipients through
`CommunicationEligibilityService.evaluate(...)` immediately before dispatch
(and again when a campaign is queued). The decision is address-keyed —
normalized email or last-10-digit phone — so duplicate records, alternate
campaign lists, and rotating outbound caller IDs can never bypass a
suppression.

Eligibility inputs:
- channel: email / sms / call
- purpose: promotional / transactional / internal (internal is used for
  operator test sends and internal report mail; it only validates the address)
- organization and sending identity (org mismatch is rejected; shared records
  with organization_id NULL belong to the shared buyer pool and stay usable)
- recipient identity + normalized address + validity
- recipient deleted/inactive status
- entity do_not_contact flags across duplicate records in the same
  organization or shared pool
- canonical suppression records (organization scoped, or global when NULL),
  channel-specific, with promotional-only (`scope='marketing'`) vs hard
  (`scope='all'`) semantics
- email unsubscribe records (email_unsubscribes + buyers.email_subscribed)
- consent evidence (communication_consents) — separate from contact data;
  skip-traced/imported records never create consent rows
- campaign restrictions (deleted/paused campaign, audience mismatch, test
  mode) supplied by the caller

Outstanding legal / provider-policy decisions are documented in
`docs/communication-eligibility.md` and surfaced (never silently invented) by
the configurable policy flags below:

- COMMUNICATION_CONSENT_REQUIRED_CHANNELS — comma-separated channels
  (email, sms, call) or `channel:purpose` tokens for which promotional sends
  require a granted consent record. Default: empty (no express-consent gate
  beyond existing opt-out suppression, matching current system behavior).
- COMMUNICATION_ENFORCE_MARKETING_SUPPRESSION_ON_TRANSACTIONAL — 1/true to
  also honor marketing-scope suppressions (e.g. email unsubscribe) for
  transactional sends. Default: 0 (transactional workflows are preserved).

The module owns all eligibility/suppression SQL for the communications
domain. Callers pass already-loaded recipient rows when they have them to
avoid redundant lookups, but every dispatch decision is still made against
fresh DB state.
"""

from __future__ import annotations

import os
import re
import uuid
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Iterable, Optional

from core.db import transaction
from core.demo import DEMO_ORG_ID
from core.email import is_synthetic_placeholder_email
from core.phone import phone_key
from communications.suppression_policy import classify_suppression_revocation

# ── Vocabulary ──────────────────────────────────────────────────────────────

CHANNEL_EMAIL = "email"
CHANNEL_SMS = "sms"
CHANNEL_CALL = "call"
VALID_CHANNELS = (CHANNEL_EMAIL, CHANNEL_SMS, CHANNEL_CALL)
_CHANNEL_ALIASES = {
    "email": CHANNEL_EMAIL,
    "e-mail": CHANNEL_EMAIL,
    "mail": CHANNEL_EMAIL,
    "sms": CHANNEL_SMS,
    "text": CHANNEL_SMS,
    "call": CHANNEL_CALL,
    "phone": CHANNEL_CALL,
    "voice": CHANNEL_CALL,
}

SUPPRESSION_CHANNEL_ALL = "all"
VALID_SUPPRESSION_CHANNELS = (SUPPRESSION_CHANNEL_ALL, CHANNEL_EMAIL, CHANNEL_SMS, CHANNEL_CALL)

PURPOSE_PROMOTIONAL = "promotional"
PURPOSE_TRANSACTIONAL = "transactional"
PURPOSE_INTERNAL = "internal"
VALID_PURPOSES = (PURPOSE_PROMOTIONAL, PURPOSE_TRANSACTIONAL, PURPOSE_INTERNAL)

SCOPE_ALL = "all"
SCOPE_MARKETING = "marketing"
VALID_SCOPES = (SCOPE_ALL, SCOPE_MARKETING)

CONSENT_GRANTED = "granted"
CONSENT_REVOKED = "revoked"
VALID_CONSENT_STATUSES = (CONSENT_GRANTED, CONSENT_REVOKED)

# Result reason codes (stable across API/telemetry; never embed contact PII).
REASON_ELIGIBLE = "eligible"
REASON_NO_CONTACT = "no_contact"
REASON_INVALID_CONTACT = "invalid_contact"
REASON_SYNTHETIC_EMAIL = "synthetic_email"
REASON_BOUNCED = "bounced"
REASON_DO_NOT_CONTACT = "do_not_contact"
REASON_SUPPRESSED = "suppressed"
REASON_UNSUBSCRIBED = "unsubscribed"
REASON_CONSENT_REQUIRED = "consent_required"
REASON_CONSENT_REVOKED = "consent_revoked"
REASON_DELETED = "deleted"
REASON_INACTIVE = "inactive"
REASON_ORG_MISMATCH = "org_mismatch"
REASON_CAMPAIGN_RESTRICTED = "campaign_restricted"
REASON_NOT_FOUND = "not_found"
REASON_PHONE_CLASSIFIED = "phone_classified"

# Reasons that block any outbound channel for the recipient.
HARD_BLOCK_REASONS = frozenset({
    REASON_DO_NOT_CONTACT,
    REASON_SUPPRESSED,
    REASON_DELETED,
    REASON_ORG_MISMATCH,
    REASON_NOT_FOUND,
    REASON_PHONE_CLASSIFIED,
})

_SAFE_MESSAGES = {
    REASON_ELIGIBLE: "This recipient is eligible for this communication.",
    REASON_NO_CONTACT: "This contact has no usable {channel} address on file.",
    REASON_INVALID_CONTACT: "This contact's {channel} address is not valid.",
    REASON_SYNTHETIC_EMAIL: (
        "This email address is a generated placeholder and cannot receive email."
    ),
    REASON_BOUNCED: (
        "This email address previously bounced and cannot be emailed."
    ),
    REASON_DO_NOT_CONTACT: (
        "This contact opted out and cannot be contacted on this channel."
    ),
    REASON_SUPPRESSED: (
        "This contact is suppressed and cannot be contacted on this channel."
    ),
    REASON_UNSUBSCRIBED: (
        "This contact has unsubscribed from these emails and cannot be emailed."
    ),
    REASON_CONSENT_REQUIRED: (
        "Consent is required before sending this type of message to this contact."
    ),
    REASON_CONSENT_REVOKED: (
        "This contact has revoked consent for this communication channel."
    ),
    REASON_DELETED: "This contact has been deleted.",
    REASON_INACTIVE: "This contact is inactive.",
    REASON_ORG_MISMATCH: (
        "This contact is not available to the sending organization."
    ),
    REASON_CAMPAIGN_RESTRICTED: (
        "The campaign's current settings do not allow sending to this recipient."
    ),
    REASON_NOT_FOUND: "This contact could not be found.",
    REASON_PHONE_CLASSIFIED: (
        "This phone number has a persistent classification that restricts outbound communication."
    ),
}

_CHANNEL_LABELS = {
    CHANNEL_EMAIL: "email",
    CHANNEL_SMS: "phone",
    CHANNEL_CALL: "phone",
}

_EMAIL_RE = re.compile(
    r"^[A-Za-z0-9.!#$%&'*+/=?^_`{|}~-]+@"
    r"[A-Za-z0-9](?:[A-Za-z0-9-]{0,61}[A-Za-z0-9])?"
    r"(?:\.[A-Za-z0-9](?:[A-Za-z0-9-]{0,61}[A-Za-z0-9])?)+$"
)

_ENTITY_TYPE_ALIASES = {
    "lead": "prospect",
    "leads": "prospect",
    "prospect": "prospect",
    "prospects": "prospect",
    "agent": "agent",
    "agents": "agent",
    "buyer": "buyer",
    "buyers": "buyer",
}

_ENTITY_TABLES = {"prospect": "leads", "agent": "agents", "buyer": "buyers"}

_ENTITY_SELECTS = {
    "prospect": (
        "SELECT id, organization_id, do_not_contact, deleted_at, "
        "owner_email AS email, owner_phone AS phone FROM leads WHERE id = $1"
    ),
    "agent": (
        "SELECT id, organization_id, do_not_contact, deleted_at, "
        "email, phone, email_status FROM agents WHERE id = $1"
    ),
    "buyer": (
        "SELECT id, organization_id, do_not_contact, email_subscribed, "
        "deleted_at, email, phone FROM buyers WHERE id = $1"
    ),
}


# ── Helpers ─────────────────────────────────────────────────────────────────


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()


def normalize_email(value: Any) -> Optional[str]:
    """Return the canonical lowercased email address, or None when invalid."""
    if value is None:
        return None
    cleaned = str(value).strip().lower()
    if not cleaned or len(cleaned) > 254:
        return None
    if not _EMAIL_RE.match(cleaned):
        return None
    return cleaned


def normalize_phone(value: Any) -> Optional[str]:
    """Return the last-10-digits phone key, or None when invalid/missing."""
    key = phone_key(value)
    if not key or len(key) != 10:
        return None
    return key


def normalize_channel(value: Any) -> Optional[str]:
    if value is None:
        return None
    return _CHANNEL_ALIASES.get(str(value).strip().lower())


def normalize_purpose(value: Any) -> str:
    cleaned = str(value or "").strip().lower()
    return cleaned if cleaned in VALID_PURPOSES else PURPOSE_PROMOTIONAL


def normalize_entity_type(value: Any) -> Optional[str]:
    if value is None:
        return None
    return _ENTITY_TYPE_ALIASES.get(str(value).strip().lower())


def normalize_suppression_channel(value: Any) -> Optional[str]:
    if value is None:
        return SUPPRESSION_CHANNEL_ALL
    cleaned = str(value).strip().lower()
    if cleaned in VALID_SUPPRESSION_CHANNELS:
        return cleaned
    return normalize_channel(cleaned)


def normalize_scope(value: Any) -> str:
    cleaned = str(value or "").strip().lower()
    return cleaned if cleaned in VALID_SCOPES else SCOPE_ALL


def mask_address(address_key: Optional[str]) -> str:
    """Return a non-sensitive display form of a normalized address."""
    key = (address_key or "").strip()
    if not key:
        return ""
    if "@" in key:
        local, _, domain = key.partition("@")
        visible = local[:1] if local else ""
        return f"{visible}***@{domain}"
    digits = re.sub(r"\D", "", key)
    if len(digits) >= 4:
        return f"***-***-{digits[-4:]}"
    return "***"


def _channel_label(channel: str) -> str:
    return _CHANNEL_LABELS.get(channel, "contact")


def _message_for_reason(reason: str, channel: str) -> str:
    template = _SAFE_MESSAGES.get(reason, _SAFE_MESSAGES[REASON_SUPPRESSED])
    return template.format(channel=_channel_label(channel))


def _truthy(value: Any) -> bool:
    if isinstance(value, bool):
        return value
    if value is None:
        return False
    if isinstance(value, (int, float)):
        return value != 0
    return str(value).strip().lower() in ("1", "true", "yes", "on")


def _env_flag(name: str) -> bool:
    return _truthy(os.getenv(name))


def _entity_value(entity: Optional[dict], *keys: str) -> Any:
    if not entity:
        return None
    for key in keys:
        if key in entity and entity.get(key) is not None:
            return entity.get(key)
    return None


# ── Policy (company/jurisdiction-configurable controls) ────────────────────


@dataclass(frozen=True)
class CommunicationPolicy:
    """Configurable controls read from the environment at evaluation time.

    The defaults preserve existing production behavior; jurisdiction- or
    provider-specific requirements are switched on explicitly (see
    docs/communication-eligibility.md for the documented outstanding
    decisions rather than hard-coded assumptions).
    """

    consent_required_channels: frozenset[str]
    enforce_marketing_suppression_on_transactional: bool
    block_transactional_on_do_not_contact: bool = True

    def consent_required(self, channel: str, purpose: str) -> bool:
        if purpose != PURPOSE_PROMOTIONAL:
            return False
        return channel in self.consent_required_channels


def _parse_consent_channels(raw: Optional[str]) -> frozenset[str]:
    channels: set[str] = set()
    for token in (raw or "").split(","):
        cleaned = token.strip().lower()
        if not cleaned:
            continue
        channel_part = cleaned.split(":", 1)[0].strip()
        mapped = normalize_channel(channel_part)
        if mapped:
            channels.add(mapped)
    return frozenset(channels)


def get_policy() -> CommunicationPolicy:
    """Read the configurable communication policy from the environment."""
    return CommunicationPolicy(
        consent_required_channels=_parse_consent_channels(
            os.getenv("COMMUNICATION_CONSENT_REQUIRED_CHANNELS", "")
        ),
        enforce_marketing_suppression_on_transactional=_env_flag(
            "COMMUNICATION_ENFORCE_MARKETING_SUPPRESSION_ON_TRANSACTIONAL"
        ),
        block_transactional_on_do_not_contact=True,
    )


# ── Decision model + domain exception ───────────────────────────────────────


@dataclass(frozen=True)
class EligibilityResult:
    """Outcome of one eligibility evaluation.

    `reason` is a stable, non-PII reason code; `detail` is a user-safe
    explanation; `source`/`suppression_reason`/`suppression_id` capture where a
    restriction came from for auditing.
    """

    eligible: bool
    reason: str
    detail: str
    channel: str
    purpose: str
    source: Optional[str] = None
    suppression_reason: Optional[str] = None
    suppression_id: Optional[str] = None
    address_key: Optional[str] = None
    entity_type: Optional[str] = None
    entity_id: Optional[str] = None

    def to_public_dict(self) -> dict:
        """Safe API shape — never includes the normalized address or entity id."""
        return {
            "eligible": self.eligible,
            "reason": self.reason,
            "message": self.detail,
        }


class CommunicationSuppressed(Exception):
    """Raised by dispatch paths when the central eligibility check blocks a send."""

    def __init__(
        self,
        reason: str,
        detail: Optional[str] = None,
        *,
        source: Optional[str] = None,
        suppression_reason: Optional[str] = None,
    ):
        self.reason = reason
        self.detail = detail or _message_for_reason(reason, CHANNEL_CALL)
        self.source = source
        self.suppression_reason = suppression_reason
        super().__init__(self.detail)


# ── Service ─────────────────────────────────────────────────────────────────


class SuppressionWriteConflict(RuntimeError):
    """Retryable suppression persistence conflict.

    Raised when concurrent suppression writes exhaust the bounded conflict
    retry window and the active row cannot be safely merged while holding its
    row lock.
    """

    retryable = True


class CommunicationEligibilityService:
    """Single source of truth for outbound communication eligibility."""

    def __init__(self, db):
        self.db = db

    # ── Entity loading ──────────────────────────────────────────────────────

    async def load_entity(
        self, entity_type: Optional[str], entity_id: Optional[str]
    ) -> Optional[dict]:
        """Fetch a recipient row (including deleted rows) by canonical kind."""
        kind = normalize_entity_type(entity_type)
        if not kind or not entity_id:
            return None
        row = await self.db.fetchrow(_ENTITY_SELECTS[kind], str(entity_id))
        return dict(row) if row is not None else None

    # ── Eligibility evaluation ──────────────────────────────────────────────

    async def evaluate(
        self,
        *,
        channel: str,
        purpose: str = PURPOSE_PROMOTIONAL,
        organization_id: Optional[str] = None,
        entity_type: Optional[str] = None,
        entity_id: Optional[str] = None,
        email: Optional[str] = None,
        phone: Optional[str] = None,
        entity: Optional[dict] = None,
        campaign: Optional[dict] = None,
        is_test: bool = False,
        sender_identity: Optional[str] = None,
    ) -> EligibilityResult:
        """Evaluate one recipient for one outbound communication.

        Callers should invoke this immediately before dispatch (queued
        campaigns and background workers must re-evaluate: opt-outs that
        arrive after queueing/approval take effect before any provider call).
        """
        norm_channel = normalize_channel(channel)
        norm_purpose = normalize_purpose(purpose)
        if norm_channel is None:
            return self._result(
                False, REASON_INVALID_CONTACT, CHANNEL_EMAIL, norm_purpose,
                entity_type=entity_type, entity_id=entity_id,
            )

        kind = normalize_entity_type(entity_type)
        target_id = entity_id or _entity_value(entity, "id")
        if kind is None and target_id and entity is not None:
            kind = normalize_entity_type(_entity_value(entity, "entity_type", "kind"))

        # Load the recipient row when the caller did not already provide it.
        if entity is None and kind and target_id:
            entity = await self.load_entity(kind, target_id)
            if entity is None:
                return self._result(
                    False, REASON_NOT_FOUND, norm_channel, norm_purpose,
                    entity_type=kind, entity_id=str(target_id),
                )
        elif entity is not None:
            try:
                entity = dict(entity)
            except TypeError:
                pass

        if target_id is None and entity is not None:
            target_id = _entity_value(entity, "id")

        # ── Address extraction + validation ────────────────────────────
        if norm_channel == CHANNEL_EMAIL:
            raw_address = email or _entity_value(entity, "email", "owner_email")
            address_key = normalize_email(raw_address)
            if raw_address is None or str(raw_address).strip() == "":
                return self._result(
                    False, REASON_NO_CONTACT, norm_channel, norm_purpose,
                    entity_type=kind, entity_id=target_id,
                )
            if address_key is None:
                return self._result(
                    False, REASON_INVALID_CONTACT, norm_channel, norm_purpose,
                    entity_type=kind, entity_id=target_id,
                )
            # Known synthetic placeholders (legacy @scraped.com convention) and
            # bounced addresses are never outbound destinations, even for
            # internal/test sends and even if a workflow bypasses queue checks.
            if is_synthetic_placeholder_email(raw_address):
                return self._result(
                    False, REASON_SYNTHETIC_EMAIL, norm_channel, norm_purpose,
                    entity_type=kind, entity_id=target_id, address_key=address_key,
                    source="synthetic_placeholder",
                )
            if isinstance(entity, dict):
                email_status = str(entity.get("email_status") or "").strip().lower()
                if email_status == "bounced":
                    return self._result(
                        False, REASON_BOUNCED, norm_channel, norm_purpose,
                        entity_type=kind, entity_id=target_id, address_key=address_key,
                        source="email_status",
                    )
        else:
            raw_address = phone or _entity_value(entity, "phone", "owner_phone")
            address_key = normalize_phone(raw_address)
            if raw_address is None or str(raw_address).strip() == "":
                return self._result(
                    False, REASON_NO_CONTACT, norm_channel, norm_purpose,
                    entity_type=kind, entity_id=target_id,
                )
            if address_key is None:
                return self._result(
                    False, REASON_INVALID_CONTACT, norm_channel, norm_purpose,
                    entity_type=kind, entity_id=target_id,
                )

        # ── Internal communications bypass recipient suppression ───────
        # Operator test sends and internal report mail still require a valid
        # address (validated above) but are not marketing outreach.
        if norm_purpose == PURPOSE_INTERNAL:
            return self._eligible(
                norm_channel, norm_purpose, address_key,
                entity_type=kind, entity_id=target_id, source="internal_bypass",
            )

        entity_org = _entity_value(entity, "organization_id")
        if (
            organization_id is not None
            and entity_org is not None
            and entity_org != organization_id
        ):
            return self._result(
                False, REASON_ORG_MISMATCH, norm_channel, norm_purpose,
                entity_type=kind, entity_id=target_id, address_key=address_key,
            )
        scope_org = organization_id if organization_id is not None else entity_org

        # ── Persistent phone classifications (Phase 2C) ──────────────────
        # Global classifications apply to every contact; entity-specific
        # (wrong-number) rows apply only to that association so a shared
        # number remains usable for other legitimate contacts.
        if norm_channel in (CHANNEL_SMS, CHANNEL_CALL) and scope_org:
            try:
                from callbacks.service import callback_workflow_enabled

                classification_checks_enabled = callback_workflow_enabled()
            except Exception:
                classification_checks_enabled = False
            class_entity_type = "lead" if kind == "prospect" else kind
            classified = None
            if classification_checks_enabled:
                classified = await self.db.fetchrow(
                    """
                    SELECT classification
                    FROM communication_phone_classifications
                    WHERE organization_id = $1
                      AND phone_key = $2
                      AND cleared_at IS NULL
                      AND classification IN ('spam', 'vendor', 'wrong_number')
                      AND (
                          entity_type IS NULL
                          OR ($3::TEXT IS NOT NULL AND entity_type = $3 AND entity_id = $4)
                      )
                    ORDER BY CASE classification
                        WHEN 'wrong_number' THEN 0
                        WHEN 'spam' THEN 1
                        ELSE 2
                    END
                    LIMIT 1
                    """,
                    scope_org, address_key, class_entity_type, target_id,
                )
            if classified:
                cls_name = classified["classification"]
                return self._result(
                    False, REASON_PHONE_CLASSIFIED, norm_channel, norm_purpose,
                    entity_type=kind, entity_id=target_id, address_key=address_key,
                    source=f"classification:{cls_name}",
                    suppression_reason=cls_name,
                )

        policy = get_policy()

        # ── Recipient deleted / inactive / direct DNC flag ─────────────
        if entity is not None:
            if _entity_value(entity, "deleted_at"):
                return self._result(
                    False, REASON_DELETED, norm_channel, norm_purpose,
                    entity_type=kind, entity_id=target_id, address_key=address_key,
                    source="entity_deleted",
                )
            if entity.get("is_active") is not None and not _truthy(entity.get("is_active")):
                return self._result(
                    False, REASON_INACTIVE, norm_channel, norm_purpose,
                    entity_type=kind, entity_id=target_id, address_key=address_key,
                    source="entity_inactive",
                )
            if _truthy(entity.get("do_not_contact")):
                if (
                    norm_purpose == PURPOSE_TRANSACTIONAL
                    and not policy.block_transactional_on_do_not_contact
                ):
                    pass
                else:
                    return self._result(
                        False, REASON_DO_NOT_CONTACT, norm_channel, norm_purpose,
                        entity_type=kind, entity_id=target_id, address_key=address_key,
                        source="entity_flag",
                    )

        # ── Campaign restrictions ──────────────────────────────────────
        if campaign:
            restriction = self._campaign_restriction(
                campaign, norm_purpose, kind, is_test
            )
            if restriction:
                return self._result(
                    False, REASON_CAMPAIGN_RESTRICTED, norm_channel, norm_purpose,
                    entity_type=kind, entity_id=target_id, address_key=address_key,
                    source=restriction,
                )
            campaign_org = campaign.get("organization_id")
            if (
                organization_id is not None
                and campaign_org is not None
                and campaign_org != organization_id
            ):
                return self._result(
                    False, REASON_ORG_MISMATCH, norm_channel, norm_purpose,
                    entity_type=kind, entity_id=target_id, address_key=address_key,
                    source="campaign_org",
                )

        # ── Email unsubscribe (CAN-SPAM; promotional by default) ───────
        enforce_marketing = (
            norm_purpose == PURPOSE_PROMOTIONAL
            or policy.enforce_marketing_suppression_on_transactional
        )
        if norm_channel == CHANNEL_EMAIL and enforce_marketing:
            if entity is not None and entity.get("email_subscribed") is not None:
                if not _truthy(entity.get("email_subscribed")):
                    return self._result(
                        False, REASON_UNSUBSCRIBED, norm_channel, norm_purpose,
                        entity_type=kind, entity_id=target_id, address_key=address_key,
                        source="entity_email_subscribed",
                    )
            unsub = await self.db.fetchval(
                "SELECT 1 FROM email_unsubscribes WHERE LOWER(email) = LOWER($1)",
                address_key,
            )
            if unsub:
                return self._result(
                    False, REASON_UNSUBSCRIBED, norm_channel, norm_purpose,
                    entity_type=kind, entity_id=target_id, address_key=address_key,
                    source="email_unsubscribes",
                )

        # ── Duplicate-record suppression (same org or shared pool) ─────
        if norm_channel in (CHANNEL_SMS, CHANNEL_CALL):
            duplicate_rows = await self._phone_records(address_key)
        else:
            duplicate_rows = await self._email_records(address_key)
        for row in duplicate_rows:
            row_org = row.get("organization_id")
            if scope_org is not None and row_org is not None and row_org != scope_org:
                continue
            if scope_org is None and row_org is not None:
                continue
            if _truthy(row.get("do_not_contact")):
                return self._result(
                    False, REASON_DO_NOT_CONTACT, norm_channel, norm_purpose,
                    entity_type=kind, entity_id=target_id, address_key=address_key,
                    source=f"entity:{row.get('entity_type')}",
                )
            if (
                norm_channel == CHANNEL_EMAIL
                and enforce_marketing
                and row.get("email_subscribed") is not None
                and not _truthy(row.get("email_subscribed"))
            ):
                return self._result(
                    False, REASON_UNSUBSCRIBED, norm_channel, norm_purpose,
                    entity_type=kind, entity_id=target_id, address_key=address_key,
                    source=f"entity:{row.get('entity_type')}:email_subscribed",
                )

        # ── Canonical suppression records (address-keyed) ──────────────
        suppressions = await self._active_suppressions(
            address_key, norm_channel, scope_org
        )
        now_iso = _now()
        for row in suppressions:
            row_channel = row.get("channel") or SUPPRESSION_CHANNEL_ALL
            if row_channel not in (SUPPRESSION_CHANNEL_ALL, norm_channel):
                continue
            expires_at = row.get("expires_at")
            if expires_at and str(expires_at) <= now_iso:
                continue
            row_scope = row.get("scope") or SCOPE_ALL
            if (
                norm_purpose == PURPOSE_TRANSACTIONAL
                and row_scope == SCOPE_MARKETING
                and not policy.enforce_marketing_suppression_on_transactional
            ):
                continue
            stored_reason = str(row.get("reason") or "suppressed")
            mapped_reason = (
                REASON_UNSUBSCRIBED
                if (norm_channel == CHANNEL_EMAIL and stored_reason == "email_unsubscribe")
                else REASON_SUPPRESSED
            )
            return self._result(
                False, mapped_reason, norm_channel, norm_purpose,
                entity_type=kind, entity_id=target_id, address_key=address_key,
                source=row.get("source") or "communication_suppressions",
                suppression_reason=stored_reason,
                suppression_id=row.get("id"),
            )

        # ── Consent evidence + configurable strict-consent policy ──────
        consent = await self._latest_consent(address_key, norm_channel, scope_org)
        if consent is not None and consent.get("status") == CONSENT_REVOKED:
            if norm_purpose == PURPOSE_PROMOTIONAL:
                return self._result(
                    False, REASON_CONSENT_REVOKED, norm_channel, norm_purpose,
                    entity_type=kind, entity_id=target_id, address_key=address_key,
                    source=consent.get("source") or "communication_consents",
                )
        if policy.consent_required(norm_channel, norm_purpose):
            if consent is None or consent.get("status") != CONSENT_GRANTED:
                return self._result(
                    False, REASON_CONSENT_REQUIRED, norm_channel, norm_purpose,
                    entity_type=kind, entity_id=target_id, address_key=address_key,
                    source="policy:consent_required",
                )

        return self._eligible(
            norm_channel, norm_purpose, address_key,
            entity_type=kind, entity_id=target_id, source=sender_identity,
        )

    # ── Decision builders ───────────────────────────────────────────────────

    @staticmethod
    def _result(
        eligible: bool,
        reason: str,
        channel: str,
        purpose: str,
        *,
        entity_type: Optional[str] = None,
        entity_id: Optional[str] = None,
        address_key: Optional[str] = None,
        source: Optional[str] = None,
        suppression_reason: Optional[str] = None,
        suppression_id: Optional[str] = None,
    ) -> EligibilityResult:
        return EligibilityResult(
            eligible=eligible,
            reason=reason,
            detail=_message_for_reason(reason, channel),
            channel=channel,
            purpose=purpose,
            source=source,
            suppression_reason=suppression_reason,
            suppression_id=suppression_id,
            address_key=address_key,
            entity_type=entity_type,
            entity_id=str(entity_id) if entity_id is not None else None,
        )

    @classmethod
    def _eligible(
        cls,
        channel: str,
        purpose: str,
        address_key: str,
        *,
        entity_type: Optional[str] = None,
        entity_id: Optional[str] = None,
        source: Optional[str] = None,
    ) -> EligibilityResult:
        return cls._result(
            True, REASON_ELIGIBLE, channel, purpose,
            entity_type=entity_type, entity_id=entity_id,
            address_key=address_key, source=source,
        )

    @staticmethod
    def _campaign_restriction(
        campaign: dict,
        purpose: str,
        entity_kind: Optional[str],
        is_test: bool,
    ) -> Optional[str]:
        if _entity_value(campaign, "deleted_at"):
            return "campaign_deleted"
        status = str(campaign.get("status") or "").strip().lower()
        if purpose == PURPOSE_PROMOTIONAL and status and status != "active":
            return "campaign_status"
        if _truthy(campaign.get("test_mode")) and not is_test:
            return "campaign_test_mode"
        allowed = campaign.get("allowed_entity_types") or campaign.get("audience")
        if allowed:
            if isinstance(allowed, str):
                allowed_set = {normalize_entity_type(allowed)}
            else:
                allowed_set = {normalize_entity_type(item) for item in allowed}
            allowed_set.discard(None)
            if entity_kind and allowed_set and entity_kind not in allowed_set:
                return "campaign_audience"
        return None

    # ── Read helpers ────────────────────────────────────────────────────────

    async def _phone_records(self, address_key: str) -> list[dict]:
        rows: list[dict] = []
        queries = (
            (
                "prospect",
                "SELECT id, organization_id, do_not_contact FROM leads "
                "WHERE owner_phone_key = $1 AND deleted_at IS NULL",
            ),
            (
                "agent",
                "SELECT id, organization_id, do_not_contact FROM agents "
                "WHERE phone_key = $1 AND deleted_at IS NULL",
            ),
            (
                "buyer",
                "SELECT id, organization_id, do_not_contact FROM buyers "
                "WHERE phone_key = $1 AND deleted_at IS NULL",
            ),
        )
        for entity_type, query in queries:
            fetched = await self.db.fetch(query, address_key)
            for row in fetched or []:
                item = dict(row)
                item["entity_type"] = entity_type
                rows.append(item)
        return rows

    async def _email_records(self, address_key: str) -> list[dict]:
        rows: list[dict] = []
        queries = (
            (
                "prospect",
                "SELECT id, organization_id, do_not_contact FROM leads "
                "WHERE LOWER(owner_email) = LOWER($1) AND deleted_at IS NULL",
            ),
            (
                "agent",
                "SELECT id, organization_id, do_not_contact FROM agents "
                "WHERE LOWER(email) = LOWER($1) AND deleted_at IS NULL",
            ),
            (
                "buyer",
                "SELECT id, organization_id, do_not_contact, email_subscribed "
                "FROM buyers WHERE LOWER(email) = LOWER($1) AND deleted_at IS NULL",
            ),
        )
        for entity_type, query in queries:
            fetched = await self.db.fetch(query, address_key)
            for row in fetched or []:
                item = dict(row)
                item["entity_type"] = entity_type
                rows.append(item)
        return rows

    async def _active_suppressions(
        self,
        address_key: str,
        channel: str,
        organization_id: Optional[str],
    ) -> list[dict]:
        if organization_id is None:
            rows = await self.db.fetch(
                "SELECT id, organization_id, channel, scope, reason, source, "
                "source_entity_type, source_entity_id, created_at, expires_at "
                "FROM communication_suppressions "
                "WHERE address_key = $1 AND channel IN ('all', $2) "
                "AND organization_id IS NULL AND revoked_at IS NULL "
                "ORDER BY created_at DESC",
                address_key, channel,
            )
        elif organization_id == DEMO_ORG_ID:
            # Demo tenant only evaluates its own seeded dummy data — never
            # the platform's global (organization_id NULL) suppressions.
            rows = await self.db.fetch(
                "SELECT id, organization_id, channel, scope, reason, source, "
                "source_entity_type, source_entity_id, created_at, expires_at "
                "FROM communication_suppressions "
                "WHERE address_key = $1 AND channel IN ('all', $2) "
                "AND organization_id = $3 AND revoked_at IS NULL "
                "ORDER BY created_at DESC",
                address_key, channel, organization_id,
            )
        else:
            rows = await self.db.fetch(
                "SELECT id, organization_id, channel, scope, reason, source, "
                "source_entity_type, source_entity_id, created_at, expires_at "
                "FROM communication_suppressions "
                "WHERE address_key = $1 AND channel IN ('all', $2) "
                "AND (organization_id IS NULL OR organization_id = $3) "
                "AND revoked_at IS NULL "
                "ORDER BY created_at DESC",
                address_key, channel, organization_id,
            )
        return [dict(row) for row in (rows or [])]

    async def _latest_consent(
        self,
        address_key: str,
        channel: str,
        organization_id: Optional[str],
    ) -> Optional[dict]:
        if organization_id is None:
            row = await self.db.fetchrow(
                "SELECT id, status, source, evidence, granted_at, revoked_at "
                "FROM communication_consents "
                "WHERE address_key = $1 AND channel = $2 "
                "AND organization_id IS NULL "
                "ORDER BY created_at DESC LIMIT 1",
                address_key, channel,
            )
        elif organization_id == DEMO_ORG_ID:
            row = await self.db.fetchrow(
                "SELECT id, status, source, evidence, granted_at, revoked_at "
                "FROM communication_consents "
                "WHERE address_key = $1 AND channel = $2 "
                "AND organization_id = $3 "
                "ORDER BY created_at DESC LIMIT 1",
                address_key, channel, organization_id,
            )
        else:
            row = await self.db.fetchrow(
                "SELECT id, status, source, evidence, granted_at, revoked_at "
                "FROM communication_consents "
                "WHERE address_key = $1 AND channel = $2 "
                "AND (organization_id IS NULL OR organization_id = $3) "
                "ORDER BY created_at DESC LIMIT 1",
                address_key, channel, organization_id,
            )
        return dict(row) if row is not None else None

    # ── Suppression writes ──────────────────────────────────────────────────

    async def _merge_existing_suppression(
        self,
        conn,
        existing: dict,
        *,
        norm_scope: str,
        source: Optional[str],
        reason: str,
        created_by: Optional[str],
        expires_at: Optional[str],
        incoming_protected: bool,
        incoming_is_admin_manual: bool,
        address_key: str,
    ) -> dict:
        existing_scope = normalize_scope(existing.get("scope"))
        existing_source = existing.get("source")
        existing_reason = existing.get("reason")
        existing_expires = existing.get("expires_at")
        existing_protected = not classify_suppression_revocation(
            {"source": existing_source, "reason": existing_reason}
        ).allowed
        merged_scope = (
            SCOPE_ALL
            if existing_scope == SCOPE_ALL or norm_scope == SCOPE_ALL
            else SCOPE_MARKETING
        )
        if incoming_protected and not existing_protected:
            merged_source = source
            merged_reason = reason
            merged_created_by = created_by
            merged_expires = expires_at
        elif incoming_protected and existing_protected:
            if not incoming_is_admin_manual:
                # Genuine protected recipient evidence supersedes earlier
                # protected evidence.
                merged_source = source
                merged_reason = reason
                merged_created_by = created_by
            else:
                # A generic administrative write (even with protective reason
                # wording) cannot downgrade protected provenance.
                merged_source = existing_source
                merged_reason = existing_reason
                merged_created_by = existing.get("created_by")
            if existing_expires is None or expires_at is None:
                merged_expires = None
            else:
                merged_expires = max(str(existing_expires), str(expires_at))
        elif existing_protected:
            # Administrative writes cannot downgrade protected provenance,
            # weaken its scope, or expire it.
            merged_source = existing_source
            merged_reason = existing_reason
            merged_created_by = existing.get("created_by")
            merged_expires = existing_expires
        else:
            if norm_scope == SCOPE_ALL and existing_scope != SCOPE_ALL:
                merged_source = source
                merged_reason = reason
                merged_created_by = created_by
            else:
                merged_source = existing_source
                merged_reason = existing_reason
                merged_created_by = existing.get("created_by")
            if existing_expires is None or expires_at is None:
                merged_expires = None
            else:
                merged_expires = max(str(existing_expires), str(expires_at))
        if (
            merged_scope != existing_scope
            or merged_source != existing_source
            or merged_reason != existing_reason
            or merged_created_by != existing.get("created_by")
            or merged_expires != existing_expires
        ):
            result = await conn.execute(
                "UPDATE communication_suppressions SET scope = $2, "
                "reason = $3, source = $4, created_by = $5, "
                "expires_at = $6 WHERE id = $1",
                existing.get("id"),
                merged_scope,
                merged_reason,
                merged_source,
                merged_created_by,
                merged_expires,
            )
            if _rowcount(result, default=1) <= 0:
                raise SuppressionWriteConflict(
                    "Suppression row changed during provenance merge; retry."
                )
        if incoming_protected and classify_suppression_revocation(
            {"source": merged_source, "reason": merged_reason}
        ).allowed:
            raise SuppressionWriteConflict(
                "Protected suppression provenance was not durably represented."
            )
        return {
            "id": existing.get("id"),
            "already_existed": True,
            "address_key": address_key,
            "created_at": existing.get("created_at"),
            "scope": merged_scope,
            "source": merged_source,
            "reason": merged_reason,
            "expires_at": merged_expires,
        }

    async def record_suppression(
        self,
        *,
        channel: str,
        address: Optional[str],
        reason: str,
        source: Optional[str] = None,
        scope: str = SCOPE_ALL,
        organization_id: Optional[str] = None,
        entity_type: Optional[str] = None,
        entity_id: Optional[str] = None,
        created_by: Optional[str] = None,
        expires_at: Optional[str] = None,
    ) -> Optional[dict]:
        """Persist (idempotently) a suppression record for an address.

        Addresses are normalized to the same key used by eligibility, so a
        reimport or duplicate record with different formatting still matches.
        Returns the inserted row dict (or None when the address is unusable).
        """
        norm_channel = normalize_suppression_channel(channel)
        if norm_channel is None:
            return None
        norm_scope = normalize_scope(scope)
        raw = str(address or "").strip()
        if not raw:
            return None
        if norm_channel == CHANNEL_EMAIL:
            address_key = normalize_email(raw)
        elif norm_channel in (CHANNEL_SMS, CHANNEL_CALL):
            address_key = normalize_phone(raw)
        elif "@" in raw:
            address_key = normalize_email(raw)
        else:
            address_key = normalize_phone(raw)
        if not address_key:
            return None

        incoming_protected = not classify_suppression_revocation(
            {"source": source, "reason": reason}
        ).allowed
        incoming_is_admin_manual = (
            str(source or "").strip().lower() == "admin_manual"
        )
        async with transaction(self.db) as conn:
            for _ in range(4):
                existing = await conn.fetchrow(
                    "SELECT id, created_at, source, reason, scope, expires_at, "
                    "created_by FROM communication_suppressions "
                    "WHERE channel = $1 AND address_key = $2 "
                    "AND organization_scope = $3 AND revoked_at IS NULL "
                    "LIMIT 1 FOR UPDATE",
                    norm_channel, address_key, organization_id or "",
                )
                if existing is not None:
                    return await self._merge_existing_suppression(
                        conn,
                        dict(existing),
                        norm_scope=norm_scope,
                        source=source,
                        reason=reason,
                        created_by=created_by,
                        expires_at=expires_at,
                        incoming_protected=incoming_protected,
                        incoming_is_admin_manual=incoming_is_admin_manual,
                        address_key=address_key,
                    )

                suppression_id = str(uuid.uuid4())
                now = _now()
                result = await conn.execute(
                    """
                    INSERT INTO communication_suppressions (
                        id, organization_id, organization_scope, channel, scope,
                        address_key, reason, source, source_entity_type,
                        source_entity_id, created_by, created_at, expires_at
                    ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)
                    ON CONFLICT DO NOTHING
                    """,
                    suppression_id,
                    organization_id,
                    organization_id or "",
                    norm_channel,
                    norm_scope,
                    address_key,
                    reason,
                    source,
                    entity_type,
                    str(entity_id) if entity_id else None,
                    created_by,
                    now,
                    expires_at,
                )
                if _rowcount(result, default=1) > 0:
                    return {
                        "id": suppression_id,
                        "already_existed": False,
                        "address_key": address_key,
                        "created_at": now,
                        "scope": norm_scope,
                        "source": source,
                        "reason": reason,
                        "expires_at": expires_at,
                    }
            # Conflict persisted across retries. Re-acquire the active row
            # under a row lock and apply the same protected-provenance merge
            # rules; never return an unmerged existing row.
            existing = await conn.fetchrow(
                "SELECT id, created_at, source, reason, scope, expires_at, "
                "created_by FROM communication_suppressions "
                "WHERE channel = $1 AND address_key = $2 "
                "AND organization_scope = $3 AND revoked_at IS NULL "
                "LIMIT 1 FOR UPDATE",
                norm_channel, address_key, organization_id or "",
            )
            if existing is None:
                raise SuppressionWriteConflict(
                    "Suppression write conflict persisted after retry; retry."
                )
            return await self._merge_existing_suppression(
                conn,
                dict(existing),
                norm_scope=norm_scope,
                source=source,
                reason=reason,
                created_by=created_by,
                expires_at=expires_at,
                incoming_protected=incoming_protected,
                incoming_is_admin_manual=incoming_is_admin_manual,
                address_key=address_key,
            )

    async def revoke_suppression_by_address(
        self,
        *,
        address: Optional[str],
        channels: Iterable[str] = (SUPPRESSION_CHANNEL_ALL,),
        organization_id: Optional[str] = None,
        revoked_by: Optional[str] = None,
    ) -> int:
        """Revoke active suppression rows for an address (explicit opt-in).

        Rows are marked revoked (never deleted) so the historical opt-out is
        preserved for audit.
        """
        raw = str(address or "").strip()
        if not raw:
            return 0
        address_key = normalize_email(raw) if "@" in raw else normalize_phone(raw)
        if not address_key:
            return 0
        norm_channels = []
        for item in channels:
            mapped = normalize_suppression_channel(item)
            if mapped and mapped not in norm_channels:
                norm_channels.append(mapped)
        if not norm_channels:
            norm_channels = [SUPPRESSION_CHANNEL_ALL]
        now = _now()
        placeholders = ", ".join(f"${idx + 4}" for idx in range(len(norm_channels)))
        params: list = [now, revoked_by, address_key, *norm_channels]
        org_clause = ""
        if organization_id is not None:
            params.append(organization_id)
            if organization_id == DEMO_ORG_ID:
                org_clause = f" AND organization_id = ${len(params)}"
            else:
                org_clause = f" AND (organization_id IS NULL OR organization_id = ${len(params)})"
        else:
            org_clause = " AND organization_id IS NULL"
        result = await self.db.execute(
            "UPDATE communication_suppressions SET revoked_at = $1, revoked_by = $2 "
            f"WHERE address_key = $3 AND channel IN ({placeholders}) "
            f"AND revoked_at IS NULL{org_clause}",
            *params,
        )
        return _rowcount(result)

    async def revoke_suppression_by_id(
        self,
        suppression_id: str,
        *,
        organization_id: Optional[str] = None,
        revoked_by: Optional[str] = None,
        revoked_by_operator_id: Optional[str] = None,
        revocation_reason: Optional[str] = None,
    ) -> bool:
        """Revoke one suppression row, enforcing scope and protected policy.

        Manual revocation by id fails closed for protected/opt-out/ambiguous
        provenance. Recipient-driven resubscription uses
        revoke_suppression_by_address instead. Returns False when the row is
        not found, outside the caller's scope, or not administratively
        revocable.
        """
        async with transaction(self.db) as conn:
            row = await conn.fetchrow(
                "SELECT id, organization_id, source, reason "
                "FROM communication_suppressions "
                "WHERE id = $1 AND revoked_at IS NULL LIMIT 1 FOR UPDATE",
                suppression_id,
            )
            if row is None:
                return False
            row = dict(row)
            row_org = row.get("organization_id")
            if organization_id is None:
                if row_org is not None:
                    return False
            elif row_org != organization_id:
                return False
            if not classify_suppression_revocation(row).allowed:
                return False
            result = await conn.execute(
                "UPDATE communication_suppressions "
                "SET revoked_at = $1, revoked_by = $2, "
                "revoked_by_operator_id = $4, revocation_reason = $5 "
                "WHERE id = $3 AND revoked_at IS NULL",
                _now(),
                revoked_by,
                suppression_id,
                revoked_by_operator_id,
                revocation_reason,
            )
            return _rowcount(result, default=1) > 0

    # ── Consent writes ──────────────────────────────────────────────────────

    async def record_consent(
        self,
        *,
        channel: str,
        address: Optional[str],
        status: str = CONSENT_GRANTED,
        source: str,
        evidence: Optional[str] = None,
        organization_id: Optional[str] = None,
        entity_type: Optional[str] = None,
        entity_id: Optional[str] = None,
        created_by: Optional[str] = None,
    ) -> Optional[dict]:
        """Persist explicit consent evidence (or a revocation) for a channel.

        Contact data imports / skip-traced records never call this method —
        consent exists only when a human action (inbound START keyword,
        explicit resubscribe, admin-recorded written consent) provides it.
        """
        norm_channel = normalize_channel(channel)
        if norm_channel is None:
            return None
        norm_status = str(status or CONSENT_GRANTED).strip().lower()
        if norm_status not in VALID_CONSENT_STATUSES:
            return None
        raw = str(address or "").strip()
        if not raw:
            return None
        if norm_channel == CHANNEL_EMAIL:
            address_key = normalize_email(raw)
        elif norm_channel in (CHANNEL_SMS, CHANNEL_CALL):
            address_key = normalize_phone(raw)
        elif "@" in raw:
            address_key = normalize_email(raw)
        else:
            address_key = normalize_phone(raw)
        if not address_key:
            return None

        consent_id = str(uuid.uuid4())
        now = _now()
        revoked_at = now if norm_status == CONSENT_REVOKED else None
        await self.db.execute(
            """
            INSERT INTO communication_consents (
                id, organization_id, channel, address_key, status, source,
                evidence, entity_type, entity_id, granted_at, revoked_at,
                created_by, created_at
            ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)
            """,
            consent_id,
            organization_id,
            norm_channel,
            address_key,
            norm_status,
            source,
            evidence,
            entity_type,
            str(entity_id) if entity_id else None,
            now,
            revoked_at,
            created_by,
            now,
        )
        return {
            "id": consent_id,
            "channel": norm_channel,
            "status": norm_status,
            "source": source,
            "granted_at": now,
            "revoked_at": revoked_at,
        }


def _rowcount(result: Any, default: int = 0) -> int:
    """Parse asyncpg's 'UPDATE n' status string defensively."""
    if isinstance(result, int):
        return result
    if isinstance(result, str):
        parts = result.strip().split()
        if parts and parts[-1].isdigit():
            return int(parts[-1])
    return default
