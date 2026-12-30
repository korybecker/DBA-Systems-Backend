"""
backend/sms/service.py

SMS Messaging Service: all SQL and business rules for 1:1 and batch texting.

Owns:
- contact resolution (agent / prospect / buyer via the DOMAIN service classes)
- conversation lifecycle (create/get, close on opt-out, reopen on opt-in)
- the send pipeline (variable substitution BEFORE spintax, SMS_BODY_MAX cap,
  Twilio delivery, message_logs mirror for analytics)
- the inbound webhook logic (STOP/START/YES/UNSTOP/HELP exact-keyword consent,
  inbound storage, sms.received / sms.opt_out notifications)
- directory-agent inbound attribution: unknown reply numbers are linked back to
  the directory agent via recent outbound calls + message name/brokerage hints,
  with an idempotent startup backfill for existing Unknown threads
- the status-callback update path (sms.failed notifications to senders)
- unread tracking (sms_conversation_reads) for the Messages rail and nav dot

Cross-domain rule: entity lookups go through AgentService / LeadService /
BuyerService — never raw SQL for identity resolution from this module. The
only exceptions are small template-variable derivations (e.g. an agent's
latest property address) and the entity rows' own do_not_contact mutations,
which live here because they are the SMS opt-out contract.
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import re
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Optional

import asyncpg
import httpx
from fastapi import BackgroundTasks

from agents.service import AgentService
from buyers.service import BuyerService
from communications.eligibility import (
    CHANNEL_CALL,
    CHANNEL_SMS,
    PURPOSE_PROMOTIONAL,
    REASON_CAMPAIGN_RESTRICTED,
    REASON_CONSENT_REQUIRED,
    REASON_CONSENT_REVOKED,
    REASON_DO_NOT_CONTACT,
    REASON_INACTIVE,
    REASON_SUPPRESSED,
    REASON_UNSUBSCRIBED,
    SCOPE_ALL,
    CommunicationEligibilityService,
)
from communications.identity import (
    CommunicationOrganizationService,
    PhoneIdentityService,
)
from sms.provenance import (
    add_interval_sql_clause,
    apply_authorization_to_conversation_rows,
    authorized_intervals_for_conversations,
    intervals_are_unrestricted,
    timestamp_authorized,
)
from sms.workflow import (
    classify_inbound_message,
    normalize_twilio_opt_out_type,
    response_workflow_enabled,
)
from core.address import parse_address_market
from core.db import transaction
from core.deps import ROLE_ADMIN
from core.images import extension_for, process_image
from core.models import DEFAULT_ORG_ID
from core.ownership import (
    OwnershipForbiddenError,
    OwnershipTargetInvalidError,
    assert_can_change_ownership,
    validate_owner_operator,
)
from core.phone import phone_key
from core.storage import KeyNotFoundError, get_storage
from facebook_leads.schemas import FACEBOOK_SOURCE
from leads.service import LeadService
from sms.schemas import (
    BATCH_MAX_RECIPIENTS,
    BATCH_MAX_SENDS,
    HELP_KEYWORDS,
    MEDIA_ONLY_PLACEHOLDER,
    OPT_IN_KEYWORDS,
    OPT_OUT_KEYWORDS,
    OUTBOUND_IMAGE_TYPES,
    SMS_BODY_MAX,
    SMS_MEDIA_MAX_BYTES,
    VALID_ENTITY_KINDS,
    VALID_TEMPLATE_AUDIENCES,
    SmsBatchResponse,
)
from twilio_integration.service import TwilioService, get_twilio_service
from twilio_integration.spintax import resolve_spintax

logger = logging.getLogger(__name__)


# ── Consent auto-replies (best-effort, async, never block the webhook ACK) ──

OPT_OUT_CONFIRMATION = (
    "You are unsubscribed. Reply START to resubscribe. Help: reply HELP."
)
OPT_IN_CONFIRMATION = (
    "You are resubscribed to Driven By Assets. Reply STOP to opt out, HELP for help."
)
HELP_AUTO_REPLY = (
    "Driven By Assets: For help, contact support@drivenbyassets.com or visit "
    "https://drivenbyassets.com. Msg rates may apply. Reply STOP to opt out."
)

# Kind label for notification bodies.
KIND_LABELS = {
    "agent": "Agent",
    "prospect": "Prospect",
    "buyer": "Buyer",
    "unknown": "Unknown",
}

# The system No-Answer lists that a batch text clears the recipient from.
# Once an agent/prospect has been sms-blasted they must not sit in a No
# Answer list (the list is the "not contacted yet" pipeline queue), so the
# batch flow delists them — they stay visible in All Agents / All Prospects
# via list_id = NULL. Mirrors the frontend AGENT_BATCH_TEXT_LIST and the
# prospects No Answer sidebar button.
#
# Per-kind SET, not a single id: a prospect can also sit on the dialable
# Facebook redial queue (A-series decision 1, Option B) and a batch text
# must clear that one too — otherwise the lead could be texted and then
# dialed again as an un-contacted no-answer.
NO_ANSWER_LIST_IDS = {
    "agent": {"agent-no-answer-list"},
    "prospect": {"prospect-no-answer-list", "prospect-facebook-no-answer-list"},
}

# A contact who REPLIES by text is engaged and should leave the automated dial
# loop. Agents move only off a No-Answer queue; prospects move from any list
# (including list_id = NULL after a batch-text delist), because an engaged buyer
# needs a deliberate follow-up regardless of where the blast left them.
TEXTED_BACK_LIST_IDS = {
    "agent": "agent-texted-back-list",
    "prospect": "prospect-texted-back-list",
}

# Max concurrent Twilio sends inside one batch run. Keeps the event loop
# responsive (no single-thread stall) while staying well under Twilio's
# per-account Messaging throughput, which would otherwise trigger 429s and
# the very retry storm this pipeline is built to avoid.
BATCH_SEND_CONCURRENCY = 5


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()


def _active_operator_guard(owner_expr: str, org_expr: str) -> str:
    """Require the owner to be an active, non-deleted operator in the org."""
    return (
        f"EXISTS (SELECT 1 FROM operators _ow WHERE _ow.id = {owner_expr}"
        f" AND _ow.deleted_at IS NULL AND COALESCE(_ow.is_active, 1) = 1"
        f" AND _ow.organization_id = {org_expr})"
    )


def _relationship_owner_sql(alias: str = "c") -> str:
    """
    SQL expression resolving the ACTIVE relationship owner for a conversation's
    contact: agents.owner_operator_id, buyers.assigned_representative_id, or
    the seller prospect's leads.assigned_representative_id. Inactive/deleted
    operators are treated as unassigned (never notified, never shown as owner).
    Conversation responsibility falls back to the shared queue when NULL.
    """
    agent_owner = f"""(
        SELECT a.owner_operator_id FROM agents a
        WHERE a.id = {alias}.entity_id AND a.deleted_at IS NULL
          AND a.owner_operator_id IS NOT NULL
          AND {_active_operator_guard('a.owner_operator_id', f'{alias}.organization_id')}
    )"""
    buyer_owner = f"""(
        SELECT b.assigned_representative_id FROM buyers b
        WHERE b.id = {alias}.entity_id AND b.deleted_at IS NULL
          AND b.assigned_representative_id IS NOT NULL
          AND {_active_operator_guard('b.assigned_representative_id', f'{alias}.organization_id')}
    )"""
    lead_owner = f"""(
        SELECT l.assigned_representative_id FROM leads l
        WHERE l.id = {alias}.entity_id AND l.deleted_at IS NULL
          AND l.assigned_representative_id IS NOT NULL
          AND {_active_operator_guard('l.assigned_representative_id', f'{alias}.organization_id')}
    )"""
    return f"""COALESCE(
        CASE WHEN {alias}.entity_kind = 'agent' THEN {agent_owner} END,
        CASE WHEN {alias}.entity_kind = 'buyer' THEN {buyer_owner} END,
        CASE WHEN {alias}.entity_kind = 'prospect' THEN {lead_owner} END
    )"""


def _effective_inbox_owner_sql(alias: str = "c") -> str:
    """
    SQL expression for the EFFECTIVE conversation responsibility: an explicit,
    active conversation assignment (sms_conversations.assigned_operator_id)
    wins; otherwise the active relationship owner applies. Assigning a
    conversation never writes the relationship owner columns.
    """
    active_assignment = f"""CASE WHEN {alias}.assigned_operator_id IS NOT NULL
        AND {_active_operator_guard(f'{alias}.assigned_operator_id', f'{alias}.organization_id')}
        THEN {alias}.assigned_operator_id END"""
    return f"COALESCE({active_assignment}, {_relationship_owner_sql(alias)})"


def _template_body() -> dict[str, str]:
    """
    Load the spintax campaign templates. The JSON file (templates/
    sms_campaigns.json) is the source; the in-code fallback keeps tests and
    unusual cwd runs alive without the file (defensive normalization).
    """
    try:
        path = Path(__file__).resolve().parent.parent / "templates" / "sms_campaigns.json"
        if path.is_file():
            data = json.loads(path.read_text(encoding="utf-8"))
            if isinstance(data, dict):
                return {str(k): str(v) for k, v in data.items()}
    except Exception:
        logger.exception("Failed to load sms_campaigns.json — using fallback templates")
    return {
        "agent_missed_call": "{Hi|Hello|Hey} {{agent_name}}, {this is|it's} Diego with Driven By Assets {following up on|reaching out about} our missed call {regarding|about} {{property_address}}. Are you the primary listing agent? Reply STOP to unsubscribe from Driven By Assets.",
        "homeowner_offer": "{Hi|Hello} {{homeowner_name}}, Diego {here|checking in} regarding your cash offer inquiry for {{property_address}}. {Are you available for|Do you have time for} a brief 5-minute call today? Reply STOP to unsubscribe from Driven By Assets.",
        "buyer_deal": "{We have|We've got} a new off-market property {available|under contract} in {{city_state}} matching your buy box ({{beds}}/{{baths}}, {{price}}). {View details here|More info}: https://drivenbyassets.com. Reply STOP to unsubscribe from Driven By Assets.",
        "meta_lead_no_pickup": "{Good morning|Good afternoon|Hi} {{homeowner_name}}, {this is|it's} Diego with Swiftly Sell Homebuyers. I was calling about a form you submitted {looking to|to} receive a cash offer for your property? Reply STOP to end.",
        "agent_missed_appointment": "{Hey|Hi} {{agent_name}}, it's Diego. I was following up about our call we planned to talk about some of your properties. {When's|When is} a good time to reconnect? Reply STOP to opt-out.",
        "agent_initial_no_answer": "{Hey|Hi} {{agent_name}}, Diego Britt here. I was calling about a listing. {Was wondering|Wondering} if you ever worked with investors before on your properties? {Would love to|Love to} connect. Reply STOP to end.",
        "buyer_market_deal": "Diego Britt reaching out. {New deal|New property} under contract in {{city_state}}. Still buying there? Reply YES for details. Reply STOP to end.",
        "buyer_outreach": "{Hi|Hello} {{homeowner_name}}, {this is|it's} {{operator_name}} with Driven By Assets. We're {looking for|seeking} buyers for off-market properties in {{city_state}}. {Are you currently buying|Are you actively buying} there? Reply STOP to opt out.",
    }


SMS_CAMPAIGN_TEMPLATES = _template_body()


def _substitute_variables(template: str, variables: dict[str, str]) -> str:
    """
    Replace {{ key }} tokens (flexible whitespace, mirroring the legacy
    `{{ first_name }}` style) with the per-recipient variable values.

    MUST run before resolve_spintax(): the spintax regex would otherwise
    mangle the double-braced tokens into `{key}` leftovers.
    """
    def _replace(match: re.Match) -> str:
        key = match.group(1).strip().lower()
        return variables.get(key, match.group(0))

    return re.sub(r"\{\{\s*([^{}]+?)\s*\}\}", _replace, template)


def _normalize_body(body: str) -> str:
    """Normalize message body: strip whitespace without destructive truncation."""
    return body.strip()

def _digits(phone: Optional[str]) -> Optional[str]:
    """Last-10-digits normalization key, or None for unparseable input.

    Delegates to the canonical core.phone.phone_key so every module keys phones
    identically (audit PR 4 §3).
    """
    return phone_key(phone)


# ── Directory-agent SMS attribution ─────────────────────────────────────────
# Directory agents are dialed at their public directory/tracking number, but
# their replies (carrier auto-replies and manual texts) arrive from the agent's
# real phone, which is not stored on the agent row. When an inbound sender does
# not match any lead/agent/buyer phone, correlate it back to the directory agent
# via (1) the agent's name/brokerage mentioned in the message body among agents
# called in the prior 72h, else (2) the outbound call that was live or had just
# started when the message arrived (carrier auto-replies fire during/right
# after the call; "sorry I missed your call" texts land within a minute or two).
_DIRECTORY_AGENT_NAME_LOOKBACK_HOURS = 72
_DIRECTORY_AGENT_CALL_RESPONSE_WINDOW_SECONDS = 120
_GENERIC_BROKERAGE_WORDS = frozenset({
    "realty", "real", "estate", "estates", "group", "team", "homes", "home",
    "properties", "property", "brokerage", "brokers", "company", "partners",
    "associates", "solutions", "services", "llc", "inc", "ltd", "corp", "the",
    "and", "of", "for", "with", "at",
})


def _sms_match_text(value: Optional[str]) -> str:
    """Lowercase, punctuation-collapsed text for word-boundary phrase matching."""
    return " ".join(re.sub(r"[^a-z0-9]+", " ", (value or "").lower()).split())


def _contains_normalized_phrase(haystack: str, needle: str) -> bool:
    if not haystack or not needle:
        return False
    return f" {needle} " in f" {haystack} "


def _distinctive_brokerage_tokens(brokerage: Optional[str]) -> list[str]:
    return [
        token
        for token in _sms_match_text(brokerage).split()
        if len(token) >= 4 and token not in _GENERIC_BROKERAGE_WORDS
    ]


def _parse_iso_datetime(value: Optional[str]) -> Optional[datetime]:
    if not value:
        return None
    try:
        parsed = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    except ValueError:
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed


def _prepare_call_candidates(calls: list[dict]) -> list[dict]:
    prepared: list[dict] = []
    for call in calls:
        call_dt = _parse_iso_datetime(call.get("call_created_at"))
        if call_dt is None or not call.get("id"):
            continue
        item = dict(call)
        item["_call_dt"] = call_dt
        prepared.append(item)
    prepared.sort(key=lambda c: c["_call_dt"], reverse=True)
    return prepared


def _calls_before_message(calls: list[dict], msg_dt: datetime) -> list[dict]:
    start = msg_dt - timedelta(hours=_DIRECTORY_AGENT_NAME_LOOKBACK_HOURS)
    return [c for c in calls if start <= c["_call_dt"] <= msg_dt]


def _call_window_candidate(msg_dt: datetime, calls: list[dict]) -> Optional[dict]:
    """Most recent outbound call live or just-started at msg_dt, if any."""
    best: Optional[dict] = None
    for call in calls:
        call_dt = call["_call_dt"]
        if call_dt > msg_dt:
            continue
        try:
            duration = int(call.get("call_duration") or 0)
        except (TypeError, ValueError):
            duration = 0
        window = max(duration, _DIRECTORY_AGENT_CALL_RESPONSE_WINDOW_SECONDS)
        if msg_dt <= call_dt + timedelta(seconds=window):
            if best is None or call_dt > best["_call_dt"]:
                best = call
    return best


def _pick_agent_from_messages(messages: list[dict], calls: list[dict]) -> Optional[dict]:
    """
    Choose a directory agent for unresolved inbound message(s), or None.

    Priority:
      1. Agent full name (two+ words) in the body, called within the prior 72h.
      2. Agent first name + a distinctive brokerage token in the body, called
         within the prior 72h (catches "This is Sheri, broker of MM Realty").
      3. Outbound call to the agent was active or had just started when the
         message arrived (duration window, with a 2-minute floor).

    Any ambiguity (multiple distinct agents in the winning tier) returns None
    rather than guessing.
    """
    prepared_calls = _prepare_call_candidates(calls)
    if not prepared_calls:
        return None
    parsed_messages: list[dict] = []
    for message in messages:
        msg_dt = _parse_iso_datetime(message.get("created_at"))
        if msg_dt is None:
            continue
        parsed_messages.append({
            "body": _sms_match_text(message.get("body")),
            "dt": msg_dt,
        })
    if not parsed_messages:
        return None

    full_name_hits: dict[str, dict] = {}
    for message in parsed_messages:
        body = message["body"]
        if not body:
            continue
        for call in _calls_before_message(prepared_calls, message["dt"]):
            name = _sms_match_text(call.get("full_name"))
            if len(name.split()) < 2:
                continue
            if _contains_normalized_phrase(body, name):
                full_name_hits[call["id"]] = call
    if full_name_hits:
        return next(iter(full_name_hits.values())) if len(full_name_hits) == 1 else None

    brokerage_hits: dict[str, dict] = {}
    for message in parsed_messages:
        body = message["body"]
        if not body:
            continue
        for call in _calls_before_message(prepared_calls, message["dt"]):
            name_parts = _sms_match_text(call.get("full_name")).split()
            first_name = name_parts[0] if name_parts else ""
            if len(first_name) < 3 or not _contains_normalized_phrase(body, first_name):
                continue
            tokens = _distinctive_brokerage_tokens(call.get("brokerage"))
            if any(_contains_normalized_phrase(body, token) for token in tokens):
                brokerage_hits[call["id"]] = call
    if brokerage_hits:
        return next(iter(brokerage_hits.values())) if len(brokerage_hits) == 1 else None

    call_window_hits: dict[str, dict] = {}
    for message in parsed_messages:
        hit = _call_window_candidate(message["dt"], prepared_calls)
        if hit:
            call_window_hits[hit["id"]] = hit
    if len(call_window_hits) == 1:
        return next(iter(call_window_hits.values()))
    return None


async def _resolve_directory_agent_for_messages(
    db, messages: list[dict]
) -> Optional[dict]:
    """Run directory-agent attribution over inbound message rows (live or backfill)."""
    times = [
        dt
        for dt in (_parse_iso_datetime(m.get("created_at")) for m in messages)
        if dt is not None
    ]
    if not times:
        return None
    since = min(times) - timedelta(hours=_DIRECTORY_AGENT_NAME_LOOKBACK_HOURS)
    until = max(times)
    calls = await AgentService(db).list_recent_directory_agent_calls(
        since.isoformat(), until.isoformat()
    )
    if not calls:
        return None
    return _pick_agent_from_messages(messages, calls)


async def backfill_unknown_agent_conversations(db) -> dict:
    """
    Idempotent startup repair for existing Unknown SMS threads that are really
    replies from directory agents.

    Reuses the live attribution rules against historical inbound messages and
    call_logs: reassigns `entity_kind='unknown'` conversations to the matching
    agent (contact_name updated, org aligned). Conversations with no inbound
    message, no confident match, or a conflicting existing agent conversation
    are left untouched. Safe to run on every boot (only unknown rows are read;
    the UPDATE is guarded on entity_kind='unknown').
    """
    conversations = await db.fetch(
        """
        SELECT id, organization_id, contact_phone, created_at
        FROM sms_conversations
        WHERE entity_kind = 'unknown' AND deleted_at IS NULL
        ORDER BY created_at ASC
        """
    )
    scanned = updated = skipped = 0
    for conversation in conversations:
        scanned += 1
        conv_id = conversation["id"]
        message_rows = await db.fetch(
            """
            SELECT body, created_at
            FROM sms_messages
            WHERE conversation_id = $1 AND direction = 'inbound'
            ORDER BY created_at ASC
            """,
            conv_id,
        )
        messages = [dict(row) for row in message_rows]
        if not messages:
            skipped += 1
            continue
        agent = await _resolve_directory_agent_for_messages(db, messages)
        if not agent:
            skipped += 1
            continue
        agent_id = str(agent["id"])
        target_org = (
            agent.get("organization_id")
            or conversation.get("organization_id")
            or DEFAULT_ORG_ID
        )
        conflict = await db.fetchrow(
            """
            SELECT id FROM sms_conversations
            WHERE organization_id = $1 AND entity_kind = 'agent' AND entity_id = $2
              AND deleted_at IS NULL
            LIMIT 1
            """,
            target_org,
            agent_id,
        )
        if conflict:
            skipped += 1
            continue
        status = await db.execute(
            """
            UPDATE sms_conversations
            SET organization_id = $1, entity_kind = 'agent', entity_id = $2,
                contact_name = $3
            WHERE id = $4 AND entity_kind = 'unknown' AND deleted_at IS NULL
            """,
            target_org,
            agent_id,
            agent.get("full_name"),
            conv_id,
        )
        if status.endswith(" 1"):
            updated += 1
        else:
            skipped += 1
    return {"scanned": scanned, "updated": updated, "skipped": skipped}


class SmsContactUnavailable(Exception):
    """Raised when a send target resolves to no contact or no phone number."""


class SmsOptedOut(Exception):
    """Raised when a send target is blocked by do_not_contact / closed thread."""


class SmsBatchTooLarge(Exception):
    """Raised when a batch's total outbound sends would exceed BATCH_MAX_SENDS."""


class SmsTemplateNotFound(Exception):
    """Raised when a batch/send names a template_key absent from the registry."""


class SmsTemplateDuplicate(Exception):
    """Raised when creating a template whose key already exists."""


class SmsTemplateInvalid(Exception):
    """Raised when a template body/audience fails registry validation."""


class SmsMediaInvalid(Exception):
    """Raised when an outbound attachment is an unsupported type (image-only)."""


class SmsMediaTooLarge(Exception):
    """Raised when an outbound attachment exceeds the Twilio MMS size limit."""


# Twilio media URLs end in /Media/ME<sid> (optionally with an extension); the
# trailing segment is the MediaSid used to purge the copy from Twilio storage
# once the bytes are safely in R2.
_MEDIA_SID_RE = re.compile(r"/Media/(ME[0-9a-fA-F]{32})")


def _media_sid_from_url(url: Optional[str]) -> Optional[str]:
    match = _MEDIA_SID_RE.search(url or "")
    return match.group(1) if match else None


def _normalize_media_payload(media: Optional[list[dict]]) -> list[dict]:
    """
    Defensive normalization of the webhook's media list (boundary rule).

    Accepts [{ordinal, url, content_type}]; drops entries without a URL and
    fills a missing ordinal from the list position so every attachment has a
    stable, unique key for the sms_message_media UNIQUE(message_id, ordinal).
    """
    out: list[dict] = []
    for idx, item in enumerate(media or []):
        if not isinstance(item, dict):
            continue
        url = item.get("url")
        if not url:
            continue
        try:
            ordinal = int(item["ordinal"]) if item.get("ordinal") is not None else idx
        except (TypeError, ValueError):
            ordinal = idx
        out.append({
            "ordinal": ordinal,
            "url": url,
            "content_type": item.get("content_type"),
        })
    return out


class SmsService:
    """All SMS business logic. `db` may be the app pool or a connection."""

    def __init__(self, db):
        self.db = db
        self.twilio: TwilioService = get_twilio_service()

    # ══════════════════════════════════════════════════════════════════════
    # TEMPLATE REGISTRY (sms_templates — CRUD owned by /api/sms/templates)
    # ══════════════════════════════════════════════════════════════════════
    #
    # A global row (organization_id IS NULL) is seeded by migration 045 and an
    # org row shadows it once an admin edits a template, so one tenant's copy
    # never leaks into another's. template_key is immutable — it is stored on
    # sms_messages / message_logs and referenced by historical sends, so an
    # edit may change label/audience/body but never the key.

    async def list_sms_templates(
        self, organization_id: Optional[str] = None
    ) -> list[dict]:
        """
        Active templates resolved for an org: org rows shadow global rows of
        the same key. Ordered by key so the admin table and the pickers are
        stable.
        """
        rows = await self.db.fetch(
            """
            SELECT * FROM sms_templates
            WHERE deleted_at IS NULL AND is_active = 1
              AND (organization_id IS NULL OR organization_id = $1)
            ORDER BY template_key ASC, organization_id NULLS LAST, version DESC
            """,
            organization_id,
        )
        # Per-key dedup: with NULLS LAST the org row sorts first, so the first
        # occurrence of a key is the effective (org-shadowed) template.
        seen: dict[str, dict] = {}
        for row in rows:
            key = str(row["template_key"])
            if key not in seen:
                seen[key] = dict(row)
        return list(seen.values())

    async def resolve_sms_template(
        self, template_key: str, organization_id: Optional[str] = None
    ) -> Optional[dict]:
        """One active template (org override shadowing the global row)."""
        row = await self.db.fetchrow(
            """
            SELECT * FROM sms_templates
            WHERE template_key = $1 AND deleted_at IS NULL AND is_active = 1
              AND (organization_id IS NULL OR organization_id = $2)
            ORDER BY organization_id NULLS LAST, version DESC
            LIMIT 1
            """,
            template_key, organization_id,
        )
        return dict(row) if row else None

    async def resolve_template_body(
        self, template_key: str, organization_id: Optional[str] = None
    ) -> Optional[str]:
        """
        The spintax source for `template_key`, or None when unknown.

        Reads the DB registry first; falls back to the in-code seed constant
        (SMS_CAMPAIGN_TEMPLATES) so tests and a pre-migration database still
        resolve the seven canonical keys. Defensive: a query failure (e.g. the
        table has not been created yet) degrades to the constant rather than
        500ing a batch.
        """
        try:
            row = await self.resolve_sms_template(template_key, organization_id)
        except Exception:
            logger.exception("sms_templates lookup failed — using fallback registry")
            row = None
        if row and row.get("body"):
            return str(row["body"])
        return SMS_CAMPAIGN_TEMPLATES.get(template_key)

    async def create_sms_template(
        self,
        *,
        template_key: str,
        label: str,
        audience: str,
        body: str,
        organization_id: Optional[str],
        actor_id: Optional[str],
    ) -> dict:
        """
        Create a new campaign template (ADMIN only). Rejects a key that already
        resolves for this org (409) so a create can never silently shadow an
        existing template.
        """
        if audience not in VALID_TEMPLATE_AUDIENCES:
            raise SmsTemplateInvalid(f"Invalid audience '{audience}'.")
        existing = await self.resolve_sms_template(template_key, organization_id)
        if existing is not None:
            raise SmsTemplateDuplicate(f"Template '{template_key}' already exists.")
        new_id = str(uuid.uuid4())
        now = _now()
        row = await self.db.fetchrow(
            """
            INSERT INTO sms_templates (
                id, organization_id, template_key, label, audience, body,
                version, is_active, created_by, created_at, updated_at
            ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$10)
            RETURNING *
            """,
            new_id, organization_id, template_key, label, audience, body,
            1, 1, actor_id, now,
        )
        return dict(row) if row else {
            "id": new_id, "organization_id": organization_id,
            "template_key": template_key, "label": label, "audience": audience,
            "body": body, "version": 1, "is_active": 1,
            "created_at": now, "updated_at": now,
        }

    async def update_sms_template(
        self,
        *,
        template_key: str,
        organization_id: Optional[str],
        actor_id: Optional[str],
        patch: dict,
    ) -> Optional[dict]:
        """
        Patch a template's label/audience/body/is_active (ADMIN only).

        When the resolved row is the global seed and an org context exists, an
        org override is cloned first so the edit is tenant-scoped (mirrors
        contract_templates). Version increments on every write. Returns None
        when the key is unknown (router 404).
        """
        current = await self.resolve_sms_template(template_key, organization_id)
        if current is None:
            return None
        if patch.get("audience") is not None and patch["audience"] not in VALID_TEMPLATE_AUDIENCES:
            raise SmsTemplateInvalid(f"Invalid audience '{patch['audience']}'.")

        # Clone a global seed into an org override before editing it, so a
        # tenant's change never mutates the shared global row.
        if organization_id and current.get("organization_id") is None:
            current = await self._clone_template_for_org(
                current, organization_id, actor_id
            )

        # Merge the patch onto the current row in Python, then write every
        # mutable column — simpler and safer than a dynamic SET list.
        label = patch["label"] if patch.get("label") is not None else current["label"]
        audience = patch["audience"] if patch.get("audience") is not None else current["audience"]
        body = patch["body"] if patch.get("body") is not None else current["body"]
        is_active = 1 if current.get("is_active", 1) else 0
        if patch.get("is_active") is not None:
            is_active = 1 if patch["is_active"] else 0
        row = await self.db.fetchrow(
            """
            UPDATE sms_templates
            SET label = $1, audience = $2, body = $3, is_active = $4,
                version = version + 1, updated_at = $5
            WHERE id = $6
            RETURNING *
            """,
            label, audience, body, is_active, _now(), current["id"],
        )
        return dict(row) if row else dict(current)

    async def delete_sms_template(
        self,
        *,
        template_key: str,
        organization_id: Optional[str],
    ) -> bool:
        """
        Soft-delete a template (ADMIN only). Returns False when the key is
        unknown. Never hard-deletes: historical message_logs keep their key, so
        the row must remain resolvable for audit. A global seed is soft-deleted
        in place (single-tenant deployment); an org override is removed only
        for that org.
        """
        current = await self.resolve_sms_template(template_key, organization_id)
        if current is None:
            return False
        now = _now()
        if organization_id and current.get("organization_id") is None:
            # Revoke a shared global for this tenant only: clone then hide.
            current = await self._clone_template_for_org(current, organization_id, None)
        await self.db.execute(
            "UPDATE sms_templates SET deleted_at = $1, updated_at = $1 WHERE id = $2",
            now, current["id"],
        )
        return True

    async def _clone_template_for_org(
        self, source: dict, organization_id: str, actor_id: Optional[str]
    ) -> dict:
        """Copy a global template row into an org-scoped override."""
        new_id = str(uuid.uuid4())
        now = _now()
        row = await self.db.fetchrow(
            """
            INSERT INTO sms_templates (
                id, organization_id, template_key, label, audience, body,
                version, is_active, created_by, created_at, updated_at
            ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$10)
            RETURNING *
            """,
            new_id, organization_id, source["template_key"], source["label"],
            source["audience"], source["body"], int(source.get("version") or 1),
            1 if source.get("is_active", 1) else 0, actor_id, now,
        )
        return dict(row) if row else {
            **source, "id": new_id, "organization_id": organization_id,
            "created_at": now, "updated_at": now,
        }

    # ══════════════════════════════════════════════════════════════════════
    # CONTACT RESOLUTION (cross-domain via domain service classes)
    # ══════════════════════════════════════════════════════════════════════

    @staticmethod
    def _prospect_phone_entries(
        row: dict, include_all_contacts: bool = False
    ) -> list[dict]:
        """
        Phone numbers to text on a prospect.

        Default (include_all_contacts=False): ONLY the verified owner_phone —
        a plain batch text must never fan out to unverified imported numbers.

        Opt-in (include_all_contacts=True): owner_phone first, then each phone
        in the potential_contacts JSON (unverified bulk-import contacts from
        DealMachine / Propwire CSVs, which the bulk-import adapter stores there
        instead of owner_phone). The caller is additionally bounded by
        BATCH_MAX_SENDS.

        Returns [{phone, name}] where name is the contact who owns that phone
        (falling back to owner_name). Dedupes by digits so a number in both
        sources is texted only once.
        """
        entries: list[dict] = []
        seen: set[str] = set()
        owner_name = (row.get("owner_name") or "").strip()
        owner_phone = (row.get("owner_phone") or "").strip()
        if owner_phone:
            key = re.sub(r"\D", "", owner_phone)
            if key:
                seen.add(key)
            entries.append({"phone": owner_phone, "name": owner_name})
        if not include_all_contacts:
            return entries
        raw = row.get("potential_contacts")
        if not raw:
            return entries
        try:
            contacts = json.loads(raw) if isinstance(raw, str) else raw
        except (TypeError, ValueError):
            return entries
        if not isinstance(contacts, list):
            return entries
        for contact in contacts:
            if not isinstance(contact, dict):
                continue
            cname = (contact.get("name") or owner_name).strip()
            for phone in contact.get("phones") or []:
                phone = str(phone).strip()
                if not phone:
                    continue
                key = re.sub(r"\D", "", phone)
                if key:
                    if key in seen:
                        continue
                    seen.add(key)
                entries.append({"phone": phone, "name": cname})
        return entries

    async def resolve_contact(
        self,
        kind: str,
        entity_id: str,
        organization_id: Optional[str],
        include_all_contacts: bool = False,
    ) -> Optional[dict]:
        """
        Resolve a recipient to {kind, entity_id, name, phone, phones, org_id,
        do_not_contact, row} via the domain service classes (never raw SQL
        from this module). None when the row is missing or has no phone.

        Prospects carry "phones": every number to text. By default that is
        just owner_phone; pass include_all_contacts=True to also include the
        potential_contacts numbers (batch fan-out opt-in).
        """
        if kind == "agent":
            row = await AgentService(self.db).get_agent_by_id(entity_id, organization_id=organization_id)
            if not row or not row.get("phone"):
                return None
            return {
                "kind": "agent",
                "entity_id": entity_id,
                "name": row.get("full_name"),
                "phone": row.get("phone"),
                "org_id": row.get("organization_id"),
                "do_not_contact": bool(row.get("do_not_contact")),
                "row": row,
            }
        if kind == "prospect":
            row = await LeadService(self.db).get_lead_by_id(entity_id, organization_id=organization_id)
            if not row:
                return None
            phone_entries = self._prospect_phone_entries(
                row, include_all_contacts=include_all_contacts
            )
            if not phone_entries:
                return None
            primary = phone_entries[0]
            return {
                "kind": "prospect",
                "entity_id": entity_id,
                "name": primary["name"] or row.get("owner_name") or "the homeowner",
                "phone": primary["phone"],
                "phones": phone_entries,
                "org_id": row.get("organization_id"),
                "do_not_contact": bool(row.get("do_not_contact")),
                "row": row,
            }
        if kind == "buyer":
            row = await BuyerService(self.db).get_buyer_by_id(entity_id, organization_id=organization_id)
            if not row or not row.get("phone"):
                return None
            return {
                "kind": "buyer",
                "entity_id": entity_id,
                "name": row.get("full_name"),
                "phone": row.get("phone"),
                "org_id": row.get("organization_id"),
                "do_not_contact": bool(row.get("do_not_contact")),
                "row": row,
            }
        return None

    async def resolve_inbound_sender(
        self,
        phone: str,
        body: Optional[str] = None,
        received_at: Optional[str] = None,
        organization_id: Optional[str] = None,
    ) -> dict:
        """
        Resolve an inbound sender to a conversation entity.

        When `organization_id` is supplied (the webhook path), resolution uses
        the Phase 2A canonical PhoneIdentityService scoped to that organization:
        unique matches route to the contact; ambiguous/shared numbers stay
        Unknown for explicit triage. Only an org-scoped existing conversation
        or the directory-agent heuristic may act as a secondary attribution
        path, and only inside the already-resolved organization.

        Direct callers without organization_id retain the legacy lookup for
        directory-agent tests; webhook intake never uses that unscoped path.
        """
        key = phone_key(phone) or _digits(phone)

        if organization_id:
            resolved = await PhoneIdentityService(self.db).resolve(
                phone, organization_id=organization_id
            )
            selected = resolved.get("selected")
            if selected:
                entity_type = str(selected.get("entity_type") or "")
                kind = "prospect" if entity_type == "lead" else entity_type
                if kind in VALID_ENTITY_KINDS and selected.get("entity_id"):
                    return {
                        "kind": kind,
                        "entity_id": str(selected["entity_id"]),
                        "name": selected.get("name"),
                        "organization_id": organization_id,
                        "row": None,
                        "resolution": "matched",
                        "candidates": resolved.get("matches") or [],
                    }
            if resolved.get("matches"):
                # Shared/ambiguous number: never pick one by priority.
                return {
                    "kind": "unknown",
                    "entity_id": None,
                    "name": None,
                    "organization_id": organization_id,
                    "row": None,
                    "resolution": resolved.get("resolution") or "ambiguous",
                    "candidates": resolved.get("matches") or [],
                }

            if key:
                existing = await self.db.fetchrow(
                    """
                    SELECT organization_id, entity_kind, entity_id, contact_name
                    FROM sms_conversations
                    WHERE organization_id = $1
                      AND entity_kind != 'unknown'
                      AND contact_phone_key = $2
                      AND deleted_at IS NULL
                    ORDER BY created_at ASC
                    LIMIT 1
                    """,
                    organization_id, key,
                )
                if existing and existing.get("entity_id"):
                    return {
                        "kind": existing["entity_kind"],
                        "entity_id": existing["entity_id"],
                        "name": existing.get("contact_name"),
                        "organization_id": organization_id,
                        "row": None,
                        "resolution": "existing_conversation",
                        "candidates": [],
                    }

                attributed = await _resolve_directory_agent_for_messages(
                    self.db,
                    [{"body": body or "", "created_at": received_at or _now()}],
                )
                if attributed:
                    agent_service = AgentService(self.db)
                    agent_id = str(attributed["id"])
                    full_agent = await agent_service.get_agent_by_id(
                        agent_id, organization_id=organization_id
                    ) or attributed
                    if str(full_agent.get("organization_id") or "") == organization_id:
                        return {
                            "kind": "agent",
                            "entity_id": agent_id,
                            "name": full_agent.get("full_name"),
                            "organization_id": organization_id,
                            "row": full_agent,
                            "resolution": "directory_agent",
                            "candidates": [],
                        }

            return {
                "kind": "unknown",
                "entity_id": None,
                "name": None,
                "organization_id": organization_id,
                "row": None,
                "resolution": resolved.get("resolution") or "unmatched",
                "candidates": resolved.get("matches") or [],
            }

        # ── Legacy direct-call path (unscoped; directory-agent tests) ──
        if key:
            existing = await self.db.fetchrow(
                """
                SELECT organization_id, entity_kind, entity_id, contact_name
                FROM sms_conversations
                WHERE entity_kind != 'unknown'
                  AND contact_phone_key = $1
                  AND deleted_at IS NULL
                ORDER BY created_at ASC
                LIMIT 1
                """,
                key,
            )
            if existing and existing.get("entity_id"):
                return {
                    "kind": existing["entity_kind"],
                    "entity_id": existing["entity_id"],
                    "name": existing["contact_name"],
                    "organization_id": existing["organization_id"],
                    "row": None,
                }

            lead = await self.db.fetchrow(
                """
                SELECT id, owner_name, organization_id FROM leads
                WHERE owner_phone_key = $1
                  AND deleted_at IS NULL
                ORDER BY created_at DESC
                LIMIT 1
                """,
                key,
            )
            if lead:
                return {
                    "kind": "prospect",
                    "entity_id": lead["id"],
                    "name": lead.get("owner_name") or "the homeowner",
                    "organization_id": lead.get("organization_id"),
                    "row": lead,
                }

            agent_service = AgentService(self.db)
            agent = await agent_service.get_agent_by_phone(phone)
            if agent:
                return {
                    "kind": "agent",
                    "entity_id": agent["id"],
                    "name": agent.get("full_name"),
                    "organization_id": agent.get("organization_id"),
                    "row": agent,
                }

            agent = await agent_service.get_agent_by_secondary_phone(phone)
            if agent:
                return {
                    "kind": "agent",
                    "entity_id": agent["id"],
                    "name": agent.get("full_name"),
                    "organization_id": agent.get("organization_id"),
                    "row": agent,
                }

            buyer = await BuyerService(self.db).get_buyer_by_phone(phone)
            if buyer:
                return {
                    "kind": "buyer",
                    "entity_id": buyer["id"],
                    "name": buyer.get("full_name"),
                    "organization_id": buyer.get("organization_id"),
                    "row": buyer,
                }

            attributed = await _resolve_directory_agent_for_messages(
                self.db,
                [{"body": body or "", "created_at": received_at or _now()}],
            )
            if attributed:
                agent_id = str(attributed["id"])
                full_agent = await agent_service.get_agent_by_id(agent_id) or attributed
                return {
                    "kind": "agent",
                    "entity_id": agent_id,
                    "name": full_agent.get("full_name"),
                    "organization_id": full_agent.get("organization_id"),
                    "row": full_agent,
                }

        return {
            "kind": "unknown",
            "entity_id": None,
            "name": None,
            "organization_id": None,
            "row": None,
            "resolution": "invalid",
            "candidates": [],
        }
    
    # ══════════════════════════════════════════════════════════════════════
    # CONVERSATIONS
    # ══════════════════════════════════════════════════════════════════════

    async def _record_identity_history(
        self,
        executor,
        *,
        organization_id: str,
        conversation_id: str,
        event_type: str,
        previous_entity_kind: Optional[str] = None,
        previous_entity_id: Optional[str] = None,
        new_entity_kind: Optional[str] = None,
        new_entity_id: Optional[str] = None,
        previous_phone: Optional[str] = None,
        new_phone: Optional[str] = None,
        actor_operator_id: Optional[str] = None,
        reason: Optional[str] = None,
        metadata: Optional[dict] = None,
    ) -> None:
        """Append an immutable identity change audit row (best-effort in fakes)."""
        try:
            await executor.execute(
                """
                INSERT INTO sms_conversation_identity_history (
                    id, organization_id, conversation_id, event_type,
                    previous_entity_kind, previous_entity_id,
                    new_entity_kind, new_entity_id,
                    previous_phone, new_phone, actor_operator_id, reason,
                    metadata, created_at
                ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14)
                """,
                str(uuid.uuid4()), organization_id, conversation_id, event_type,
                previous_entity_kind, previous_entity_id, new_entity_kind,
                new_entity_id, previous_phone, new_phone, actor_operator_id,
                reason, json.dumps(metadata or {}), _now(),
            )
        except Exception:
            logger.debug("SMS identity history insert skipped", exc_info=True)

    async def create_or_get_conversation(
        self,
        *,
        db=None,
        organization_id: Optional[str],
        entity_kind: str,
        entity_id: Optional[str],
        contact_phone: str,
        contact_name: Optional[str],
        last_message_at: str,
        actor_operator_id: Optional[str] = None,
        identity_reason: Optional[str] = None,
    ) -> dict:
        """Fetch the conversation for a known relationship/unknown phone or create it.

        Phase 2E identity rules:
        - Known relationships key strictly by (organization, kind, entity_id).
        - A phone-only fallback may reuse ONLY an Unknown thread (and promotes
          it with an audit row); it must never attach a message to a different
          known contact's conversation merely because they share a number.
        - Unknown threads key strictly by (organization, phone_key).
        """
        executor = db or self.db
        org = organization_id or DEFAULT_ORG_ID
        digits = phone_key(contact_phone) or _digits(contact_phone)

        row = None
        if entity_kind != "unknown" and entity_id:
            row = await executor.fetchrow(
                """
                SELECT * FROM sms_conversations
                WHERE organization_id = $1 AND entity_kind = $2 AND entity_id = $3
                  AND deleted_at IS NULL
                ORDER BY created_at ASC
                LIMIT 1
                """,
                org, entity_kind, entity_id,
            )

        if not row and digits:
            if entity_kind == "unknown":
                row = await executor.fetchrow(
                    """
                    SELECT * FROM sms_conversations
                    WHERE organization_id = $1 AND entity_kind = 'unknown'
                      AND contact_phone_key = $2 AND deleted_at IS NULL
                    ORDER BY created_at ASC
                    LIMIT 1
                    """,
                    org, digits,
                )
            else:
                # Only an Unknown thread for this phone may be promoted; never
                # hijack another known contact's thread.
                row = await executor.fetchrow(
                    """
                    SELECT * FROM sms_conversations
                    WHERE organization_id = $1 AND entity_kind = 'unknown'
                      AND contact_phone_key = $2 AND deleted_at IS NULL
                    ORDER BY created_at ASC
                    LIMIT 1
                    """,
                    org, digits,
                )

        if row:
            row_dict = dict(row)
            if entity_kind != "unknown" and row_dict.get("entity_kind") == "unknown":
                promoted_name = contact_name or row_dict.get("contact_name")
                await executor.execute(
                    """
                    UPDATE sms_conversations
                    SET organization_id = $1, entity_kind = $2, entity_id = $3,
                        contact_name = $4, last_message_at = $5
                    WHERE id = $6
                    """,
                    org, entity_kind, entity_id, promoted_name,
                    last_message_at, row_dict["id"],
                )
                await self._record_identity_history(
                    executor,
                    organization_id=org,
                    conversation_id=row_dict["id"],
                    event_type="promoted_unknown",
                    previous_entity_kind="unknown",
                    previous_entity_id=None,
                    new_entity_kind=entity_kind,
                    new_entity_id=entity_id,
                    previous_phone=row_dict.get("contact_phone"),
                    new_phone=row_dict.get("contact_phone"),
                    actor_operator_id=actor_operator_id,
                    reason=identity_reason or "canonical_contact_match",
                )
                row_dict.update({
                    "organization_id": org,
                    "entity_kind": entity_kind,
                    "entity_id": entity_id,
                    "contact_name": promoted_name,
                    "last_message_at": last_message_at,
                })
                return row_dict
            await executor.execute(
                "UPDATE sms_conversations SET last_message_at = $1 WHERE id = $2",
                last_message_at, row_dict["id"],
            )
            return row_dict

        conversation_id = str(uuid.uuid4())
        await executor.execute(
            """
            INSERT INTO sms_conversations (
                id, organization_id, entity_kind, entity_id, contact_phone,
                contact_name, status, opted_out_at, opted_in_at,
                last_message_at, created_at, deleted_at
            ) VALUES ($1, $2, $3, $4, $5, $6, 'open', NULL, NULL, $7, $7, NULL)
            """,
            conversation_id, org, entity_kind, entity_id, contact_phone,
            contact_name, last_message_at,
        )
        return {
            "id": conversation_id, "organization_id": org, "entity_kind": entity_kind,
            "entity_id": entity_id, "contact_phone": contact_phone,
            "contact_name": contact_name, "status": "open", "deleted_at": None,
            "last_message_at": last_message_at,
        }

    async def _get_conversation_by_entity(
        self, organization_id: Optional[str], entity_kind: str, entity_id: str
    ) -> Optional[dict]:
        org = organization_id or DEFAULT_ORG_ID
        row = await self.db.fetchrow(
            """
            SELECT * FROM sms_conversations
            WHERE organization_id = $1 AND entity_kind = $2 AND entity_id = $3
              AND deleted_at IS NULL
            LIMIT 1
            """,
            org, entity_kind, entity_id,
        )
        return dict(row) if row else None

    # ══════════════════════════════════════════════════════════════════════
    # OUTBOUND — 1:1 send + batch delivery
    # ══════════════════════════════════════════════════════════════════════

    @staticmethod
    def _contact_saved_phones(contact: dict) -> list[dict[str, str]]:
        """Unique saved contact phone entries [{phone, key}] (defensive)."""
        out: list[dict[str, str]] = []
        seen: set[str] = set()

        def add(value: Any) -> None:
            phone = str(value or "").strip()
            if not phone:
                return
            key = phone_key(phone) or _digits(phone)
            if not key or key in seen:
                return
            seen.add(key)
            out.append({"phone": phone, "key": key})

        add(contact.get("phone"))
        for entry in contact.get("phones") or []:
            if isinstance(entry, dict):
                add(entry.get("phone"))
            else:
                add(entry)
        row = contact.get("row") or {}
        add(row.get("phone"))
        add(row.get("phone_secondary"))
        return out

    async def _resolve_sender_operator_row(self, executor, operator_username: Optional[str], organization_id: Optional[str]) -> Optional[str]:
        if not operator_username:
            return None
        try:
            row = await executor.fetchrow(
                """
                SELECT id FROM operators
                WHERE LOWER(username) = LOWER($1)
                  AND deleted_at IS NULL
                  AND ($2::TEXT IS NULL OR organization_id = $2)
                LIMIT 1
                """,
                operator_username, organization_id,
            )
            return str(row["id"]) if row and row.get("id") else None
        except Exception:
            return None

    async def _latest_inbound_reply_preferences(self, conversation_id: Optional[str]) -> dict[str, Optional[str]]:
        if not conversation_id:
            return {"contact_phone": None, "company_number": None}
        try:
            row = await self.db.fetchrow(
                """
                SELECT from_phone, to_phone FROM sms_messages
                WHERE conversation_id = $1 AND direction = 'inbound'
                  AND from_phone IS NOT NULL
                ORDER BY created_at DESC LIMIT 1
                """,
                conversation_id,
            )
            if not row:
                return {"contact_phone": None, "company_number": None}
            return {
                "contact_phone": row.get("from_phone"),
                "company_number": row.get("to_phone"),
            }
        except Exception:
            return {"contact_phone": None, "company_number": None}

    async def _lookup_idempotent_message(
        self,
        *,
        organization_id: str,
        client_request_id: str,
        entity_kind: str,
        entity_id: str,
    ) -> Optional[dict]:
        row = await self.db.fetchrow(
            """
            SELECT * FROM sms_messages
            WHERE organization_id = $1 AND client_request_id = $2
            LIMIT 1
            """,
            organization_id, client_request_id,
        )
        if not row:
            return None
        data = dict(row)
        # Idempotency is scoped to the org + request key; returning the prior
        # message means a double-click/retry never dispatches a second SMS.
        return {
            "id": data["id"],
            "conversation_id": data["conversation_id"],
            "direction": data["direction"],
            "body": data.get("body") or "",
            "status": data.get("status") or "queued",
            "message_sid": data.get("message_sid"),
            "created_at": data.get("created_at"),
            "num_media": int(data.get("num_media") or 0),
            "media": [],
            "operator_id": data.get("operator_id"),
            "sender_operator_id": data.get("sender_operator_id"),
            "from_phone": data.get("from_phone"),
            "to_phone": data.get("to_phone"),
            "company_number": data.get("company_number"),
            "origin": data.get("origin"),
            "is_batch": bool(data.get("is_batch")),
            "provider_status": data.get("provider_status"),
            "error_code": data.get("error_code"),
            "idempotent_replay": True,
        }

    async def _deliver_message(
        self,
        *,
        kind: str,
        entity_id: str,
        body: str,
        operator_id: str,
        organization_id: Optional[str],
        template_key: Optional[str] = None,
        phone: Optional[str] = None,
        include_all_contacts: bool = False,
        client: Optional[httpx.AsyncClient] = None,
        media: Optional[list[dict]] = None,
        contact: Optional[dict] = None,
        is_batch: bool = False,
        batch_id: Optional[str] = None,
        client_request_id: Optional[str] = None,
        contact_phone: Optional[str] = None,
        reply_to_message_id: Optional[str] = None,
        retry_of_message_id: Optional[str] = None,
        sender_operator_id: Optional[str] = None,
        origin: Optional[str] = None,
        actor: Optional[dict] = None,
    ) -> dict:
        """
        Full outbound pipeline for ONE recipient: resolve, DNC-guard, normalize,
        durably claim an idempotent queued message BEFORE provider dispatch,
        send via Twilio, then persist delivery evidence and attribution.

        A provider timeout/uncertain outcome leaves the claimed row failed with
        an uncertainty error code and is never automatically re-dispatched.
        Manual retries create a new message linked through retry_of_message_id.
        """
        contact = contact or await self.resolve_contact(
            kind, entity_id, organization_id,
            include_all_contacts=include_all_contacts,
        )
        if contact is None:
            raise SmsContactUnavailable(
                "The contact has no phone number or no longer exists."
            )

        org_id = contact.get("org_id") or organization_id or DEFAULT_ORG_ID
        conversation = await self._get_conversation_by_entity(org_id, kind, entity_id)
        prefs = await self._latest_inbound_reply_preferences(
            conversation["id"] if conversation else None
        )

        saved_phones = self._contact_saved_phones(contact)
        saved_by_key = {item["key"]: item["phone"] for item in saved_phones}

        if phone:
            target_phone = str(phone).strip()
        elif contact_phone:
            wanted_key = phone_key(contact_phone) or _digits(contact_phone)
            if wanted_key not in saved_by_key:
                raise SmsContactUnavailable(
                    "The selected phone number is not saved for this contact."
                )
            target_phone = saved_by_key[wanted_key]
        else:
            preferred_key = phone_key(prefs.get("contact_phone") or "")
            if preferred_key and preferred_key in saved_by_key:
                target_phone = saved_by_key[preferred_key]
            else:
                target_phone = (contact.get("phone") or "").strip()

        if not target_phone:
            raise SmsContactUnavailable(
                "The contact has no phone number or no longer exists."
            )

        # Opt-in keyword bodies ("START"/"YES"/"UNSTOP") are the UI's
        # re-consent nudge to a closed thread — they may pass even when the
        # contact is DNC/closed; the conversation only reopens when the
        # contact replies the keyword (webhook path).
        is_opt_in_nudge = body.strip().upper() in OPT_IN_KEYWORDS
        if not is_opt_in_nudge:
            decision = await CommunicationEligibilityService(self.db).evaluate(
                channel=CHANNEL_SMS,
                purpose=PURPOSE_PROMOTIONAL,
                organization_id=organization_id or org_id,
                entity_type=kind,
                entity_id=entity_id,
                phone=target_phone,
                entity=contact.get("row"),
            )
            if not decision.eligible:
                if decision.reason in (
                    REASON_DO_NOT_CONTACT,
                    REASON_SUPPRESSED,
                    REASON_UNSUBSCRIBED,
                    REASON_CONSENT_REVOKED,
                    REASON_CONSENT_REQUIRED,
                    REASON_INACTIVE,
                    REASON_CAMPAIGN_RESTRICTED,
                ):
                    raise SmsOptedOut(decision.detail)
                raise SmsContactUnavailable(decision.detail)
        if contact["do_not_contact"] or (conversation and conversation.get("status") == "closed"):
            if not is_opt_in_nudge:
                raise SmsOptedOut(
                    "This contact opted out — texting and calling are blocked; "
                    "they must reply START/YES to re-enable."
                )

        # Idempotency check BEFORE provider dispatch (and before creating any
        # new conversation side effects for a replay).
        request_key = (client_request_id or "").strip() or str(uuid.uuid4())
        existing = await self._lookup_idempotent_message(
            organization_id=org_id,
            client_request_id=request_key,
            entity_kind=kind,
            entity_id=entity_id,
        )
        if existing:
            return existing

        substituted = await self._substitute_message_variables(
            body, contact, operator_id
        )
        final_body = _normalize_body(resolve_spintax(substituted))
        now = _now()

        media = media or []
        media_urls: list[str] = []
        storage = get_storage()
        for item in media:
            try:
                media_urls.append(
                    await storage.generate_presigned_url(item["r2_key"], expires_in=900)
                )
            except Exception:
                logger.exception(
                    "Failed to presign SMS media %s (skipping attachment)",
                    item.get("id"),
                )

        message_origin = origin or ("batch" if is_batch else "manual")
        preferred_from = (prefs.get("company_number") or "").strip() or None
        sender_uid = sender_operator_id or await self._resolve_sender_operator_row(
            self.db, operator_id, org_id
        )

        # Phase 2E reply permission + atomic claim for manual 1:1 sends.
        if not is_batch and message_origin == "manual" and actor and sender_uid:
            from sms.access import ensure_reply_permission

            if conversation is not None:
                conversation = await ensure_reply_permission(
                    self.db, conversation_id=conversation["id"], actor=actor,
                )

        # ── Durable claim before dispatch ───────────────────────────────────
        message_id = str(uuid.uuid4())
        claimed = False
        async with self.db.acquire() as conn:
            async with conn.transaction():
                if conversation is None:
                    conv = await self.create_or_get_conversation(
                        db=conn,
                        organization_id=org_id,
                        entity_kind=kind,
                        entity_id=entity_id,
                        contact_phone=target_phone,
                        contact_name=contact["name"],
                        last_message_at=now,
                        actor_operator_id=sender_uid,
                        identity_reason="manual_outbound" if not is_batch else "batch_outbound",
                    )
                    conv_id = conv["id"]
                else:
                    conv_id = conversation["id"]

                result = await conn.execute(
                    """
                    INSERT INTO sms_messages (
                        id, conversation_id, direction, body, status,
                        message_sid, operator_id, created_at, num_media,
                        is_batch, organization_id, to_phone, to_phone_key,
                        sender_operator_id, origin, batch_id, template_key,
                        client_request_id, reply_to_message_id,
                        retry_of_message_id, provider_status, status_updated_at
                    ) VALUES (
                        $1, $2, 'outbound', $3, 'queued',
                        NULL, $4, $5, $6,
                        $7, $8, $9, $10,
                        $11, $12, $13, $14,
                        $15, $16,
                        $17, 'queued', $5
                    )
                    ON CONFLICT (organization_id, client_request_id)
                    WHERE client_request_id IS NOT NULL DO NOTHING
                    """,
                    message_id, conv_id, final_body, operator_id, now,
                    len(media), 1 if is_batch else 0, org_id,
                    target_phone, phone_key(target_phone),
                    sender_uid, message_origin, batch_id, template_key,
                    request_key, reply_to_message_id, retry_of_message_id,
                )
                claimed = int(str(result).split()[-1]) > 0

        if not claimed:
            existing = await self._lookup_idempotent_message(
                organization_id=org_id,
                client_request_id=request_key,
                entity_kind=kind,
                entity_id=entity_id,
            )
            if existing:
                return existing
            raise SmsContactUnavailable("Could not claim the outbound message request.")

        # ── Provider dispatch (no automatic retry on uncertain outcome) ────
        try:
            send_kwargs: dict[str, Any] = {
                "to": target_phone,
                "body": final_body,
                "media_urls": media_urls or None,
                "client": client,
            }
            if preferred_from:
                send_kwargs["from_number"] = preferred_from
            try:
                sid = await self.twilio.send_sms_async(**send_kwargs)
            except TypeError:
                # Test/legacy Twilio doubles may not accept from_number.
                send_kwargs.pop("from_number", None)
                sid = await self.twilio.send_sms_async(**send_kwargs)
        except Exception as exc:
            uncertain = isinstance(exc, (asyncio.TimeoutError, httpx.TimeoutException, httpx.TransportError))
            err_code = "provider_acceptance_uncertain" if uncertain else "provider_dispatch_error"
            status_code = None
            if isinstance(exc, httpx.HTTPStatusError) and exc.response is not None:
                status_code = exc.response.status_code
                err_code = f"provider_http_{status_code}"
            failed_at = _now()
            async with self.db.acquire() as conn:
                async with conn.transaction():
                    await conn.execute(
                        """
                        UPDATE sms_messages
                        SET status = 'failed', provider_status = 'failed',
                            error_code = $1, status_updated_at = $2
                        WHERE id = $3 AND status = 'queued'
                        """,
                        err_code, failed_at, message_id,
                    )
                    await conn.execute(
                        """
                        INSERT INTO sms_message_status_events (
                            id, organization_id, conversation_id, message_id,
                            message_sid, provider_status, normalized_status,
                            error_code, received_at
                        ) VALUES ($1,$2,$3,$4,NULL,'failed','failed',$5,$6)
                        ON CONFLICT DO NOTHING
                        """,
                        str(uuid.uuid4()), org_id, conv_id, message_id,
                        err_code, failed_at,
                    )
                    await conn.execute(
                        """
                        UPDATE sms_conversations
                        SET last_message_at = $1, last_outbound_at = $1,
                            last_human_outbound_at = CASE WHEN $2 = 0 THEN $1 ELSE last_human_outbound_at END
                        WHERE id = $3
                        """,
                        failed_at, 1 if is_batch else 0, conv_id,
                    )
            logger.exception("SMS provider dispatch failed for message %s", message_id)
            raise

        from_phone = getattr(self.twilio, "last_message_from", None) or preferred_from
        from_key = phone_key(from_phone) if from_phone else None
        provider_status = getattr(self.twilio, "last_message_provider_status", None) or "sent"
        accepted_at = _now()

        # ── Persist accepted message + media + mirror + attribution ────────
        async with self.db.acquire() as conn:
            async with conn.transaction():
                await conn.execute(
                    """
                    UPDATE sms_messages
                    SET message_sid = $1, status = 'sent', provider_status = $2,
                        from_phone = $3, from_phone_key = $4,
                        company_number = $3, status_updated_at = $5
                    WHERE id = $6
                    """,
                    sid, provider_status, from_phone, from_key, accepted_at,
                    message_id,
                )
                await conn.execute(
                    """
                    INSERT INTO sms_message_status_events (
                        id, organization_id, conversation_id, message_id,
                        message_sid, provider_status, normalized_status,
                        received_at
                    ) VALUES ($1,$2,$3,$4,$5,$6,'sent',$7)
                    ON CONFLICT DO NOTHING
                    """,
                    str(uuid.uuid4()), org_id, conv_id, message_id, sid,
                    provider_status, accepted_at,
                )
                media_items: list[dict] = []
                for ordinal, item in enumerate(media):
                    media_row_id = str(uuid.uuid4())
                    await conn.execute(
                        """
                        INSERT INTO sms_message_media (
                            id, message_id, ordinal, r2_key, content_type,
                            byte_size, filename, created_at
                        ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
                        ON CONFLICT (message_id, ordinal) DO NOTHING
                        """,
                        media_row_id, message_id, ordinal, item["r2_key"],
                        item["content_type"], int(item["byte_size"]),
                        item.get("filename"), now,
                    )
                    media_items.append({
                        "id": media_row_id,
                        "content_type": item["content_type"],
                        "byte_size": int(item["byte_size"]),
                        "filename": item.get("filename"),
                    })
                    if item.get("id"):
                        await conn.execute(
                            "DELETE FROM sms_media_uploads WHERE id = $1", item["id"]
                        )
                await conn.execute(
                    """
                    INSERT INTO message_logs (
                        id, lead_id, channel, template_key, message_sid,
                        status, operator_id, created_at
                    ) VALUES ($1, $2, 'sms', $3, $4, 'sent', $5, $6)
                    """,
                    str(uuid.uuid4()),
                    entity_id if kind == "prospect" else None,
                    template_key, sid, operator_id, now,
                )
                await conn.execute(
                    """
                    UPDATE sms_conversations
                    SET last_message_at = $1, last_outbound_at = $1,
                        last_human_outbound_at = CASE WHEN $2 = 0 THEN $1 ELSE last_human_outbound_at END
                    WHERE id = $3
                    """,
                    now, 1 if is_batch else 0, conv_id,
                )
                # A manual 1:1 send to a genuinely unowned/new conversation
                # establishes sender responsibility (precedence step 3) without
                # touching relationship ownership.
                if not is_batch and message_origin == "manual" and sender_uid:
                    eff_row = await conn.fetchrow(
                        f"""
                        SELECT {_effective_inbox_owner_sql('c')} AS effective_owner
                        FROM sms_conversations c
                        WHERE c.id = $1
                        """,
                        conv_id,
                    )
                    if eff_row is not None and not eff_row.get("effective_owner"):
                        claimed = await conn.execute(
                            """
                            UPDATE sms_conversations
                            SET assigned_operator_id = $1, assigned_at = $2,
                                assigned_by_operator_id = $1
                            WHERE id = $3 AND assigned_operator_id IS NULL
                            """,
                            sender_uid, now, conv_id,
                        )
                        if int(str(claimed).split()[-1]) > 0:
                            try:
                                await conn.execute(
                                    """
                                    INSERT INTO sms_conversation_assignment_history (
                                        id, conversation_id, previous_operator_id,
                                        new_operator_id, assigned_by_operator_id,
                                        assigned_at, assignment_reason
                                    ) VALUES ($1,$2,NULL,$3,$4,$5,'first_send_claim')
                                    """,
                                    str(uuid.uuid4()), conv_id, sender_uid,
                                    sender_uid, now,
                                )
                            except Exception:
                                pass
                await self._bump_last_contacted(conn, kind, entity_id, now)

        if response_workflow_enabled() and not is_batch:
            await self._on_human_outbound_accepted(
                conversation_id=conv_id,
                message_id=message_id,
                sender_operator_id=sender_uid,
                operator_username=operator_id,
                occurred_at=accepted_at,
            )

        return {
            "id": message_id,
            "conversation_id": conv_id,
            "direction": "outbound",
            "body": final_body,
            "status": "sent",
            "message_sid": sid,
            "created_at": now,
            "num_media": len(media),
            "media": media_items,
            "operator_id": operator_id,
            "sender_operator_id": sender_uid,
            "from_phone": from_phone,
            "to_phone": target_phone,
            "company_number": from_phone,
            "origin": message_origin,
            "batch_id": batch_id,
            "template_key": template_key,
            "is_batch": bool(is_batch),
            "provider_status": provider_status,
            "status_updated_at": accepted_at,
        }

    async def _substitute_message_variables(
        self, body: str, contact: dict, operator_id: Optional[str]
    ) -> str:
        """Substitute {{ }} template variables in a 1:1 body (no-op when the
        body carries none). Runs BEFORE resolve_spintax — same ordering rule
        as the batch path."""
        if "{{" not in body:
            return body
        row = contact["row"] or {}
        variables: dict[str, str] = {
            "agent_name": contact["name"] or "there",
            "homeowner_name": contact["name"] or "there",
            "property_address": row.get("address")
            or (await self._latest_property_address(contact["entity_id"]))
            or "your property",
            "city_state": self._buyer_market_label(contact),
            "beds": "—",
            "baths": "—",
            "price": "$—",
        }
        if operator_id:
            op = await self.db.fetchrow(
                "SELECT first_name, last_name FROM operators WHERE LOWER(username) = LOWER($1)",
                operator_id,
            )
            if op:
                full = f"{op.get('first_name') or ''} {op.get('last_name') or ''}".strip()
                if full:
                    variables["operator_name"] = full
        return _substitute_variables(body, variables)

    @staticmethod
    def _buyer_market_label(contact: dict) -> str:
        row = contact.get("row") or {}
        markets = row.get("markets") or []
        if markets:
            first = markets[0]
            if first.get("city"):
                return f"{first['city']}, {first['state']}"
            return first.get("state") or "your area"
        # Buyer-intent prospects are still leads, so they have no buyer_markets
        # rows yet; derive the market from the property address instead of
        # falling back to the useless "your area".
        city, state = parse_address_market(row.get("address"))
        if city and state:
            return f"{city}, {state}"
        return state or "your area"

    @staticmethod
    async def _bump_last_contacted(conn, kind: str, entity_id: str, now: str) -> None:
        """Parity with prepare_outbound_call: agents carry last_contacted_at;
        leads/buyers stamp updated_at only (leads have no last_contacted_at
        column — only the 027 do_not_contact additions touch their schema)."""
        if kind == "agent":
            await conn.execute(
                "UPDATE agents SET last_contacted_at = $1, updated_at = $1 WHERE id = $2",
                now, entity_id,
            )
        else:
            table = "leads" if kind == "prospect" else "buyers"
            await conn.execute(
                f"UPDATE {table} SET updated_at = $1 WHERE id = $2",
                now, entity_id,
            )

    async def store_upload(
        self,
        *,
        data: bytes,
        content_type: Optional[str],
        filename: Optional[str],
        organization_id: Optional[str],
        actor_id: Optional[str],
    ) -> dict:
        """
        Stage one outbound image attachment (POST /api/sms/media).

        Outbound media is image-only and restricted to universally MMS-eligible,
        web-renderable types (jpeg/png/gif); anything else raises
        SmsMediaInvalid (router -> 422) and an over-limit file raises
        SmsMediaTooLarge (router -> 422). The bytes are resized/compressed by
        the shared image pipeline BEFORE they reach R2, so stored media is
        bubble-sized, and a staging row is written for the send path to claim.
        """
        ct = (content_type or "").split(";")[0].strip().lower()
        if ct not in OUTBOUND_IMAGE_TYPES:
            raise SmsMediaInvalid(
                "Only JPEG, PNG, or GIF images can be texted."
            )
        if len(data) > SMS_MEDIA_MAX_BYTES:
            raise SmsMediaTooLarge(
                f"Image exceeds the {SMS_MEDIA_MAX_BYTES // (1024 * 1024)} MB limit."
            )
        # Resize/compress in the backend; process_image returns a web-safe type
        # (jpeg, or png when alpha must be preserved).
        data, ct, ext = await process_image(data, ct)
        if ct not in OUTBOUND_IMAGE_TYPES:
            ct, ext = "image/jpeg", "jpg"
        media_id = str(uuid.uuid4())
        key = f"sms/outbound/{organization_id or DEFAULT_ORG_ID}/{media_id}.{ext}"
        await get_storage().put_object(key, data, content_type=ct)
        now = _now()
        await self.db.execute(
            """
            INSERT INTO sms_media_uploads (
                id, organization_id, r2_key, content_type, byte_size,
                filename, created_by, created_at
            ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
            """,
            media_id, organization_id, key, ct, len(data), filename, actor_id, now,
        )
        return {
            "id": media_id,
            "content_type": ct,
            "byte_size": len(data),
            "filename": filename,
        }

    async def _claim_uploads(
        self, media_ids: list[str], organization_id: Optional[str]
    ) -> list[dict]:
        """
        Resolve staged upload ids to their rows, org-scoped.

        Unknown ids and ids staged by another org are silently dropped (the
        send still proceeds with whatever remains) — never leak or cross-attach
        another tenant's upload.
        """
        claimed: list[dict] = []
        for media_id in media_ids:
            row = await self.db.fetchrow(
                "SELECT * FROM sms_media_uploads WHERE id = $1", media_id
            )
            if not row:
                continue
            row = dict(row)
            if (
                organization_id
                and row.get("organization_id")
                and row["organization_id"] != organization_id
            ):
                continue
            claimed.append(row)
        return claimed

    async def send_message(
        self,
        *,
        kind: str,
        entity_id: str,
        body: str,
        operator_id: str,
        organization_id: Optional[str],
        media_ids: Optional[list[str]] = None,
        client_request_id: Optional[str] = None,
        contact_phone: Optional[str] = None,
        reply_to_message_id: Optional[str] = None,
        retry_of_message_id: Optional[str] = None,
        sender_operator_id: Optional[str] = None,
        actor: Optional[dict] = None,
    ) -> dict:
        """1:1 send. Raises SmsContactUnavailable / SmsOptedOut for the router.

        A 1:1 send targets exactly ONE number, so it reads the contact's saved
        numbers (including potential contacts for imported prospects) and lets
        the caller deliberately pick `contact_phone`; otherwise it defaults to
        the last inbound number or primary phone.
        """
        media = await self._claim_uploads(media_ids or [], organization_id)
        if retry_of_message_id:
            original = await self.db.fetchrow(
                """
                SELECT m.id, c.entity_kind, c.entity_id, c.organization_id
                FROM sms_messages m
                JOIN sms_conversations c ON c.id = m.conversation_id
                WHERE m.id = $1 AND m.direction = 'outbound'
                  AND ($2::TEXT IS NULL OR c.organization_id = $2)
                """,
                retry_of_message_id, organization_id,
            )
            if not original:
                raise SmsContactUnavailable("The original failed message was not found.")
        result = await self._deliver_message(
            kind=kind, entity_id=entity_id, body=body,
            operator_id=operator_id, organization_id=organization_id,
            include_all_contacts=True,
            media=media,
            client_request_id=client_request_id,
            contact_phone=contact_phone,
            reply_to_message_id=reply_to_message_id,
            retry_of_message_id=retry_of_message_id,
            sender_operator_id=sender_operator_id,
            origin="manual",
            actor=actor,
        )
        # Phase 3 correction: only confirmed 1:1 sent/delivered SMS count as
        # initial outreach. Queued/accepted/failed/undelivered and bulk or
        # automated messages never contribute; status webhooks reconcile later
        # transitions through the same ledger key.
        try:
            if result and result.get("id"):
                from work.state import reconcile_sms_message_work_state
                await reconcile_sms_message_work_state(
                    self.db,
                    message=result,
                    provider_status=result.get("provider_status"),
                    normalized_status=result.get("status"),
                )
        except Exception:
            # Never fail an already-delivered SMS because derived state failed.
            pass
        return result

    async def send_conversation_message(
        self,
        conversation_id: str,
        actor: dict,
        data: Any,
    ) -> dict:
        """Send a 1:1 reply inside an existing conversation."""
        from sms.access import (
            allowed_kinds_for_user,
            ensure_reply_permission,
            get_conversation_record,
        )

        conv = await get_conversation_record(self.db, conversation_id)
        if not conv or conv.get("organization_id") != actor.get("organization_id"):
            from sms.response import MessageResponseNotFound

            raise MessageResponseNotFound("SMS conversation not found.")
        allowed = allowed_kinds_for_user(actor)
        if allowed is not None and conv.get("entity_kind") not in allowed:
            from sms.response import MessageResponseNotFound

            raise MessageResponseNotFound("SMS conversation not found.")
        if conv.get("entity_kind") not in ("agent", "buyer", "prospect") or not conv.get("entity_id"):
            raise SmsContactUnavailable(
                "Associate this unknown sender with a contact before replying."
            )
        await ensure_reply_permission(
            self.db, conversation_id=conversation_id, actor=actor
        )
        return await self.send_message(
            kind=conv["entity_kind"],
            entity_id=conv["entity_id"],
            body=data.body,
            operator_id=actor.get("username"),
            organization_id=conv["organization_id"],
            media_ids=data.media_ids,
            client_request_id=data.client_request_id,
            contact_phone=data.contact_phone,
            reply_to_message_id=data.reply_to_message_id,
            retry_of_message_id=data.retry_of_message_id,
            sender_operator_id=actor.get("operator_id"),
            actor=actor,
        )

    async def retry_conversation_message(
        self,
        conversation_id: str,
        message_id: str,
        actor: dict,
        data: Any,
    ) -> dict:
        """Manually retry a failed/undelivered outbound message as a NEW message.

        The original failed message and its sender remain untouched; the retry
        is attributed to the retrying employee and linked via retry_of_message_id.
        """
        from sms.access import allowed_kinds_for_user
        from sms.response import (
            MessageResponseConflict,
            MessageResponseInvalid,
            MessageResponseNotFound,
        )

        row = await self.db.fetchrow(
            """
            SELECT m.id, m.conversation_id, m.direction, m.status, m.num_media,
                   m.to_phone, m.created_at, m.organization_id,
                   c.entity_kind, c.entity_id
            FROM sms_messages m
            JOIN sms_conversations c ON c.id = m.conversation_id
            WHERE m.id = $1 AND m.conversation_id = $2
              AND c.deleted_at IS NULL
            """,
            message_id, conversation_id,
        )
        if not row:
            raise MessageResponseNotFound("Message not found in this conversation.")
        msg = dict(row)
        if msg.get("organization_id") != actor.get("organization_id"):
            raise MessageResponseNotFound("Message not found in this conversation.")
        allowed_kinds = allowed_kinds_for_user(actor)
        if allowed_kinds is not None:
            if msg.get("entity_kind") not in allowed_kinds:
                raise MessageResponseNotFound("Message not found in this conversation.")
            target_contact = (
                (msg.get("entity_kind"), str(msg.get("entity_id")))
                if msg.get("entity_kind") in ("agent", "buyer", "prospect") and msg.get("entity_id")
                else None
            )
            intervals_map = await authorized_intervals_for_conversations(
                self.db,
                organization_id=actor.get("organization_id"),
                conversations={conversation_id: msg.get("entity_kind")},
                allowed_kinds=allowed_kinds,
                target_contact=target_contact,
            )
            intervals = intervals_map.get(conversation_id, [])
            if not timestamp_authorized(msg.get("created_at"), intervals):
                raise MessageResponseNotFound("Message not found in this conversation.")
        if msg.get("direction") != "outbound" or msg.get("status") not in ("failed", "undelivered"):
            raise MessageResponseConflict(
                "Only failed or undelivered outbound messages can be retried."
            )
        body_row = await self.db.fetchrow(
            "SELECT body FROM sms_messages WHERE id = $1 AND conversation_id = $2",
            message_id, conversation_id,
        )
        body = (body_row.get("body") if body_row else "") or ""
        if not body.strip() and int(msg.get("num_media") or 0) > 0:
            raise MessageResponseInvalid(
                "This failed message contained media only. Re-attach the image and send a new message."
            )
        from sms.schemas import SmsConversationSendRequest

        req = SmsConversationSendRequest(
            body=body,
            client_request_id=data.client_request_id,
            contact_phone=data.contact_phone or msg.get("to_phone"),
            retry_of_message_id=message_id,
        )
        return await self.send_conversation_message(conversation_id, actor, req)

    # ── batch ──────────────────────────────────────────────────────────────

    @staticmethod
    def _has_kind_scope(user: dict, kind: str) -> bool:
        """Per-kind scope gate for batch recipients (admins bypass)."""
        if user.get("role") == ROLE_ADMIN:
            return True
        if kind == "prospect":
            return bool(user.get("prospect_dialer_access"))
        if kind == "agent":
            return bool(user.get("agent_dialer_access"))
        if kind == "buyer":
            # Buyer *bulk* texts remain an administrator-only capability
            # (Task 0.8 §7); 1:1 buyer texts follow buyer_dialer_access.
            return False
        return False

    async def _variables_for(
        self,
        contact: dict,
        *,
        template_key: str,
        user: dict,
        kind: Optional[str] = None,
        property_address: Optional[str] = None,
    ) -> dict[str, str]:
        """Per-recipient template variables — substituted BEFORE spintax.

        Known system templates get a hand-tuned variable set. A custom template
        (created through /api/sms/templates) gets the full documented superset
        for its kind so an admin-authored {{ token }} never resolves to a
        leftover brace the spintax pass would then mangle.
        """
        row = contact["row"] or {}
        if template_key == "agent_missed_call":
            address = property_address
            if address is None:
                # Fallback for callers that did not prefetch; the batch path
                # always supplies it (§5 O-5).
                address = await self._latest_property_address(contact["entity_id"])
            return {
                "agent_name": contact["name"] or "there",
                "operator_name": self._operator_display_name(user),
                "property_address": address or "your listing",
            }
        # Both agent pick-up follow-ups speak to the listing agent by name only.
        if template_key in ("agent_missed_appointment", "agent_initial_no_answer"):
            return {"agent_name": contact["name"] or "there"}
        if template_key == "homeowner_offer":
            return {
                "homeowner_name": contact["name"] or "there",
                "property_address": row.get("address") or "your property",
            }
        # Meta/Facebook ad-lead no-pickup follow-up greets the homeowner.
        if template_key == "meta_lead_no_pickup":
            return {"homeowner_name": contact["name"] or "there"}
        # Buyer templates name the contract's market (buyer_deal also carries
        # the buy-box detail slots). buyer_outreach targets buyer-intent leads
        # before qualification, so it greets the lead by name and asks whether
        # they are buying in that market.
        if template_key in ("buyer_deal", "buyer_market_deal"):
            return {
                "city_state": self._buyer_market_label(contact),
                "beds": "—",
                "baths": "—",
                "price": "$—",
            }
        if template_key == "buyer_outreach":
            return {
                "homeowner_name": contact["name"] or "there",
                "operator_name": self._operator_display_name(user),
                "city_state": self._buyer_market_label(contact),
            }
        # Custom/unknown template: expose every documented placeholder. Both
        # name aliases are supplied so an author may write either token.
        name = contact["name"] or "there"
        return {
            "agent_name": name,
            "homeowner_name": name,
            "operator_name": self._operator_display_name(user),
            "property_address": row.get("address") or "your property",
            "city_state": self._buyer_market_label(contact),
            "beds": "—",
            "baths": "—",
            "price": "$—",
        }

    @staticmethod
    def _operator_display_name(user: dict) -> str:
        full = (
            f"{user.get('first_name') or ''} {user.get('last_name') or ''}".strip()
        )
        return full or user.get("username") or "DBA"

    async def _latest_property_address(self, agent_id: str) -> Optional[str]:
        """Latest non-deleted listing address for an agent (template variable)."""
        row = await self.db.fetchrow(
            """
            SELECT address FROM leads
            WHERE agent_id = $1 AND deleted_at IS NULL
            ORDER BY created_at DESC
            LIMIT 1
            """,
            agent_id,
        )
        return row["address"] if row else None

    async def _latest_property_addresses(
        self, agent_ids: list[str]
    ) -> dict[str, Optional[str]]:
        """
        Latest non-deleted listing address per agent in ONE query (§5 O-5).

        DISTINCT ON (agent_id) with the matching ORDER BY returns exactly the
        same row the per-agent ORDER BY created_at DESC LIMIT 1 would.
        """
        if not agent_ids:
            return {}
        rows = await self.db.fetch(
            """
            SELECT DISTINCT ON (agent_id) agent_id, address
            FROM leads
            WHERE agent_id = ANY($1::text[]) AND deleted_at IS NULL
            ORDER BY agent_id, created_at DESC
            """,
            agent_ids,
        )
        return {r["agent_id"]: r["address"] for r in rows}

    async def send_batch(
        self,
        *,
        template_key: Optional[str],
        body: Optional[str],
        recipients: list[dict],
        user: dict,
        background_tasks: Optional[BackgroundTasks],
        list_ids: Optional[list[str]] = None,
        include_all_contacts: bool = False,
    ) -> SmsBatchResponse:
        """
        Queue a batch text. Per-recipient resolution + scope + DNC checks run
        synchronously so the 202 response carries accurate queued/skipped
        counts; the actual sends run as a BackgroundTask (the in-app queue)
        with per-recipient try/except so one failure never aborts the rest.

        Fan-out is OFF by default: a prospect contributes only its verified
        owner_phone. Pass include_all_contacts=True to also text every
        potential_contacts number. Either way the resolved total is bounded
        by BATCH_MAX_SENDS (raises SmsBatchTooLarge) so one "batch" can never
        explode into a runaway delivery/callback storm.

        Phone dedup is batch-wide: a digit-normalized number is texted only
        once per batch even when it appears on multiple recipients (e.g. a
        multi-property owner holding several lead rows). Entities whose
        numbers were covered — including entities deduped away — are still
        delisted from the No Answer lists (they were contacted). `list_ids`
        are stamped last_texted_at (the UI "Texted" tag).
        """
        if len(recipients) > BATCH_MAX_RECIPIENTS:
            raise SmsBatchTooLarge(
                f"Batch text supports at most {BATCH_MAX_RECIPIENTS} recipients."
            )

        # Resolve the template ONCE up front so an unknown/retired key fails
        # fast (422) before any recipient is resolved, texted, or delisted.
        source: Optional[str] = body
        if source is None:
            source = await self.resolve_template_body(
                template_key or "", user.get("organization_id")
            )
            if not source:
                raise SmsTemplateNotFound(
                    f"Unknown campaign template '{template_key}'."
                )

        queued: list[dict] = []
        skipped: list[dict] = []
        # Batch-wide, digit-normalized phone set: two leads sharing a number
        # must never both generate a send to it in one blast.
        seen_phones: set[str] = set()
        # Every recipient whose phone(s) are covered by the blast — including
        # recipients whose numbers were deduped against another recipient's —
        # so No Answer delisting treats them as contacted.
        covered: list[tuple[str, dict]] = []
        eligibility = CommunicationEligibilityService(self.db)

        # §5 O-5: only the agent_missed_call template needs the recipient
        # agent's latest listing address — fetch them all in ONE query rather
        # than one per queued phone.
        address_by_agent: dict[str, Optional[str]] = {}
        if (template_key or "") == "agent_missed_call":
            agent_ids = sorted(
                {r["entity_id"] for r in recipients if r["kind"] == "agent"}
            )
            address_by_agent = await self._latest_property_addresses(agent_ids)

        for rec in recipients:
            kind = rec["kind"]
            entity_id = rec["entity_id"]
            if not self._has_kind_scope(user, kind):
                skipped.append({"entity_id": entity_id, "kind": kind, "reason": "scope"})
                continue
            contact = await self.resolve_contact(
                kind, entity_id, user.get("organization_id"),
                include_all_contacts=include_all_contacts,
            )
            if contact is None:
                skipped.append({"entity_id": entity_id, "kind": kind, "reason": "not_found"})
                continue
            if contact["do_not_contact"]:
                skipped.append({"entity_id": entity_id, "kind": kind, "reason": "dnc"})
                continue
            # Every phone on the entity: prospects carry "phones"
            # (owner_phone, plus potential_contacts when opted in);
            # agents/buyers fall back to their single "phone".
            phone_entries = contact.get("phones")
            if not phone_entries and contact.get("phone"):
                phone_entries = [{"phone": contact["phone"], "name": contact["name"]}]
            if not phone_entries:
                skipped.append({"entity_id": entity_id, "kind": kind, "reason": "no_phone"})
                continue
            eligible_entries: list[dict] = []
            skip_reason: Optional[str] = None
            for entry in phone_entries:
                decision = await eligibility.evaluate(
                    channel=CHANNEL_SMS,
                    purpose=PURPOSE_PROMOTIONAL,
                    organization_id=user.get("organization_id"),
                    entity_type=kind,
                    entity_id=entity_id,
                    phone=entry["phone"],
                    entity=contact.get("row"),
                )
                if not decision.eligible:
                    if skip_reason is None:
                        skip_reason = self._batch_skip_reason(decision.reason)
                    continue
                eligible_entries.append(entry)
            if not eligible_entries:
                skipped.append({
                    "entity_id": entity_id, "kind": kind,
                    "reason": skip_reason or "suppressed",
                })
                continue
            for entry in eligible_entries:
                phone_key = _digits(entry["phone"])
                if phone_key is not None:
                    if phone_key in seen_phones:
                        # Already queued for another recipient in this batch
                        # (multi-property owner, owner_phone vs a
                        # potential_contacts entry elsewhere) — never text the
                        # same number twice in one blast. First recipient wins.
                        continue
                    seen_phones.add(phone_key)
                # Fail fast BEFORE mutating anything external: one batch may
                # never fan out past the hard send ceiling.
                if len(queued) >= BATCH_MAX_SENDS:
                    raise SmsBatchTooLarge(
                        f"Batch text would exceed the {BATCH_MAX_SENDS}-message "
                        "send limit; narrow the audience or leave "
                        "include_all_contacts off."
                    )
                per_contact = dict(contact)
                per_contact["name"] = entry.get("name") or contact["name"]
                queued.append({
                    "kind": kind,
                    "entity_id": entity_id,
                    "contact": per_contact,
                    "phone": entry["phone"],
                    "variables": await self._variables_for(
                        per_contact, template_key=template_key or "", user=user,
                        kind=kind,
                        property_address=(
                            address_by_agent.get(entity_id)
                            if kind == "agent" else None
                        ),
                    ),
                })
            # Every phone on this recipient is covered by the blast (queued or
            # deduped against an earlier recipient) — it was contacted.
            covered.append((kind, contact))

        batch_id: Optional[str] = None
        if queued:
            # Durable batch + recipient attribution MUST exist before any
            # provider dispatch so replies/deliveries can be traced to this
            # campaign even if the process restarts mid-run.
            batch_id = str(uuid.uuid4())
            batch_now = _now()
            await self.db.execute(
                """
                INSERT INTO sms_batches (
                    id, organization_id, created_by_operator_id,
                    created_by_username, template_key, body_preview,
                    source_list_ids, total_recipients, queued_count,
                    skipped_count, status, created_at, updated_at
                ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,'queued',$11,$11)
                """,
                batch_id, user.get("organization_id"),
                user.get("operator_id"), user.get("username"),
                template_key, (source or "")[:240],
                json.dumps(list_ids or []),
                len(queued) + len(skipped), len(queued), len(skipped),
                batch_now,
            )
            for item in queued:
                recipient_id = str(uuid.uuid4())
                item["_batch_recipient_id"] = recipient_id
                await self.db.execute(
                    """
                    INSERT INTO sms_batch_recipients (
                        id, batch_id, organization_id, entity_kind, entity_id,
                        phone, status, created_at, updated_at
                    ) VALUES ($1,$2,$3,$4,$5,$6,'queued',$7,$7)
                    """,
                    recipient_id, batch_id, user.get("organization_id"),
                    item["kind"], item["entity_id"], item.get("phone"),
                    batch_now,
                )
            for item in skipped:
                await self.db.execute(
                    """
                    INSERT INTO sms_batch_recipients (
                        id, batch_id, organization_id, entity_kind, entity_id,
                        phone, status, skip_reason, created_at, updated_at
                    ) VALUES ($1,$2,$3,$4,$5,NULL,'skipped',$6,$7,$7)
                    """,
                    str(uuid.uuid4()), batch_id, user.get("organization_id"),
                    item.get("kind"), item.get("entity_id"),
                    item.get("reason"), batch_now,
                )
            # The batch is queued, so every covered recipient has been blasted
            # — clear them off the No Answer lists before returning the 202.
            # The conditional `AND list_id = $3` never clobbers a newer
            # assignment, and skipped recipients were never texted.
            for kind, contact in covered:
                await self._delist_from_no_answer(kind, contact)
            await self._mark_lists_texted(
                list_ids or [], user.get("organization_id")
            )

        if queued and background_tasks is not None:
            background_tasks.add_task(
                self._run_batch_task,
                queued=queued,
                template_key=template_key,
                source=source,
                operator_id=user.get("username"),
                organization_id=user.get("organization_id"),
                include_all_contacts=include_all_contacts,
                batch_id=batch_id,
                sender_operator_id=user.get("operator_id"),
            )

        return SmsBatchResponse(
            queued_count=len(queued),
            skipped_count=len(skipped),
            suppressed_count=sum(
                1 for item in skipped if item.get("reason") in ("dnc", "suppressed")
            ),
            skipped=skipped,
            batch_id=batch_id,
        )

    @staticmethod
    def _batch_skip_reason(reason: str) -> str:
        """Map a central eligibility reason onto the SMS batch skip vocabulary."""
        if reason == REASON_DO_NOT_CONTACT:
            return "dnc"
        if reason in (
            REASON_SUPPRESSED,
            REASON_UNSUBSCRIBED,
            REASON_CONSENT_REVOKED,
            REASON_CONSENT_REQUIRED,
            REASON_INACTIVE,
            REASON_CAMPAIGN_RESTRICTED,
        ):
            return "suppressed"
        if reason in ("deleted", "not_found", "org_mismatch"):
            return "not_found"
        return "no_phone"

    async def _mark_lists_texted(
        self, list_ids: list[str], organization_id: Optional[str]
    ) -> None:
        """Stamp campaign_lists.last_texted_at for the lists a batch text
        originated from (the UI "Texted" tag).

        Scoped to the caller's org: only lists owned by that org OR the
        seeded system lists (organization_id IS NULL) are stamped, so one
        tenant can never mark another tenant's list as texted.
        """
        if not list_ids:
            return
        now = _now()
        if organization_id:
            await self.db.execute(
                """
                UPDATE campaign_lists
                SET last_texted_at = $1
                WHERE id = ANY($2::TEXT[])
                  AND deleted_at IS NULL
                  AND (organization_id = $3 OR organization_id IS NULL)
                """,
                now, list_ids, organization_id,
            )
        else:
            # No org context (system paths): any existing non-deleted list.
            await self.db.execute(
                """
                UPDATE campaign_lists
                SET last_texted_at = $1
                WHERE id = ANY($2::TEXT[])
                  AND deleted_at IS NULL
                """,
                now, list_ids,
            )

    async def _delist_from_no_answer(self, kind: str, contact: dict) -> None:
        """Clear a recipient off the system No Answer list for their kind.

        Called after a batch text is queued for the recipient. Only touches
        rows whose list_id still equals the No Answer list (conditional
        UPDATE), so a concurrent reassignment (AMD no-answer, dialer
        disposition, status change) is never clobbered. Delisting sets
        list_id = NULL: the contact stays in All Agents / All Prospects, just
        not in the "not contacted yet" pipeline queue.
        """
        # The row may sit on either No-Answer list (generic or the dialable
        # Facebook redial queue); guard on whichever it actually holds so a
        # concurrent reassignment is never clobbered.
        no_answer_lists = NO_ANSWER_LIST_IDS.get(kind)
        row = contact.get("row") or {}
        current_list = row.get("list_id")
        if not no_answer_lists or current_list not in no_answer_lists:
            return
        table = "leads" if kind == "prospect" else "agents"
        org = contact.get("org_id")
        org_clause = " AND organization_id = $4" if org else ""
        params: list = [_now(), contact["entity_id"], current_list]
        if org:
            params.append(org)
        await self.db.execute(
            f"UPDATE {table} SET list_id = NULL, updated_at = $1"
            f" WHERE id = $2 AND list_id = $3 AND deleted_at IS NULL{org_clause}",
            *params,
        )

    async def _move_to_texted_back(
        self, kind: str, entity_id: Optional[str], organization_id: Optional[str]
    ) -> None:
        """Move an engaged contact to the Texted Back list when they reply.

        An inbound reply is engagement: the contact leaves the automated dial
        loop and lands on the dedicated Texted Back list for their kind.

        - Agents move only off a No-Answer queue. The conditional UPDATE is
          guarded on each source list so a concurrent dialer/AMD reassignment is
          never clobbered.
        - Prospects move from any list (and from list_id = NULL after a batch-
          text delist). Buyer leads are the point: an engaged buyer must be
          worked deliberately even if the source list already released them.
        """
        target = TEXTED_BACK_LIST_IDS.get(kind)
        if not target or not entity_id:
            return

        if kind == "prospect":
            params: list = [target, _now(), entity_id]
            org_clause = ""
            if organization_id:
                params.append(organization_id)
                org_clause = f" AND organization_id = ${len(params)}"
            await self.db.execute(
                "UPDATE leads SET list_id = $1, updated_at = $2"
                " WHERE id = $3 AND list_id IS DISTINCT FROM $1"
                f" AND deleted_at IS NULL{org_clause}",
                *params,
            )
            return

        no_answer_lists = NO_ANSWER_LIST_IDS.get(kind)
        if not no_answer_lists:
            return
        table = "agents"
        # Loop rather than sorted(...)[0]: a kind may have more than one
        # No-Answer source (prospects already do — generic + Facebook). The
        # guard stays per-list so a newer assignment is never clobbered.
        for no_answer_list in sorted(no_answer_lists):
            params = [target, _now(), entity_id, no_answer_list]
            org_clause = ""
            if organization_id:
                params.append(organization_id)
                org_clause = f" AND organization_id = ${len(params)}"
            await self.db.execute(
                f"UPDATE {table} SET list_id = $1, updated_at = $2"
                f" WHERE id = $3 AND list_id = $4 AND deleted_at IS NULL{org_clause}",
                *params,
            )

    async def _run_batch_task(
        self,
        *,
        queued: list[dict],
        template_key: Optional[str],
        source: str,
        operator_id: str,
        organization_id: Optional[str],
        include_all_contacts: bool = False,
        batch_id: Optional[str] = None,
        sender_operator_id: Optional[str] = None,
    ) -> None:
        """
        Background delivery loop (FastAPI BackgroundTasks — the in-app task
        queue, previously Celery). Each recipient is independently
        substituted/spintaxed and sent; one failure never aborts the rest.
        Never asyncio.run(), never the sync send path.

        `source` is the already-resolved spintax template body (resolved once
        in send_batch against the DB registry). Execution is bounded by an
        asyncio.Semaphore (BATCH_SEND_CONCURRENCY) so the single-worker event
        loop never stalls on one slow Twilio POST while staying under Twilio's
        messaging throughput. ONE httpx.AsyncClient is reused for the whole run
        (no per-message connection-pool churn). Sends to the same entity are
        serialized with a per-entity lock so two phones on one lead can never
        race the sms_conversations unique index.
        """
        semaphore = asyncio.Semaphore(BATCH_SEND_CONCURRENCY)
        locks: dict[tuple[str, str], asyncio.Lock] = {}

        async def _deliver_one(item: dict) -> None:
            async with semaphore:
                # Serialize per (kind, entity_id): a prospect with several
                # phones shares one conversation; concurrent create-or-get
                # would violate idx_sms_conversations_entity.
                lock = locks.setdefault((item["kind"], item["entity_id"]), asyncio.Lock())
                async with lock:
                    try:
                        substituted = _substitute_variables(source, item["variables"])
                        result = await self._deliver_message(
                            kind=item["kind"],
                            entity_id=item["entity_id"],
                            body=substituted,
                            operator_id=operator_id,
                            organization_id=organization_id,
                            template_key=template_key,
                            phone=item.get("phone"),
                            include_all_contacts=include_all_contacts,
                            client=client,
                            contact=item.get("contact"),
                            is_batch=True,
                            batch_id=batch_id,
                            sender_operator_id=sender_operator_id,
                            origin="batch",
                        )
                        if item.get("_batch_recipient_id"):
                            await self.db.execute(
                                """
                                UPDATE sms_batch_recipients
                                SET status = 'sent', message_id = $1, updated_at = $2
                                WHERE id = $3
                                """,
                                result.get("id"), _now(), item["_batch_recipient_id"],
                            )
                    except SmsOptedOut:
                        if item.get("_batch_recipient_id"):
                            await self.db.execute(
                                """
                                UPDATE sms_batch_recipients
                                SET status = 'skipped', skip_reason = 'dnc', updated_at = $1
                                WHERE id = $2
                                """,
                                _now(), item["_batch_recipient_id"],
                            )
                        return
                    except Exception:
                        if item.get("_batch_recipient_id"):
                            await self.db.execute(
                                """
                                UPDATE sms_batch_recipients
                                SET status = 'failed', skip_reason = 'provider_error', updated_at = $1
                                WHERE id = $2
                                """,
                                _now(), item["_batch_recipient_id"],
                            )
                        logger.exception(
                            "Batch SMS delivery failed for %s recipient (best-effort)",
                            item["kind"],
                        )

        # Mock mode never opens a real connection; the client is a cheap,
        # empty pool that is closed in the finally block.
        client = httpx.AsyncClient(timeout=30.0)
        try:
            await asyncio.gather(*(_deliver_one(item) for item in queued))
            if batch_id:
                await self.db.execute(
                    """
                    UPDATE sms_batches SET status = 'completed', updated_at = $1
                    WHERE id = $2
                    """,
                    _now(), batch_id,
                )
        finally:
            await client.aclose()

    # ══════════════════════════════════════════════════════════════════════
    # INBOUND — consent keywords + storage + notifications
    # ══════════════════════════════════════════════════════════════════════

    async def _handle_unmapped_sms_intake(
        self,
        *,
        from_number: str,
        to_number: Optional[str],
        messaging_service_sid: Optional[str],
        message_sid: Optional[str],
        body: str,
        num_media: int,
    ) -> None:
        """Persist restricted intake evidence + alert platform admins; never route."""
        from datetime import datetime, timezone as _tz
        payload = json.dumps({
            "body_preview": (body or "")[:160],
            "num_media": num_media,
            "received_at": datetime.now(_tz.utc).isoformat(),
        })
        try:
            await CommunicationOrganizationService(self.db).record_intake_exception(
                channel="sms",
                reason="unmapped_or_ambiguous_receiving_number",
                provider_sid=message_sid,
                from_phone=from_number,
                to_phone=to_number,
                messaging_service_sid=messaging_service_sid,
                payload=payload,
            )
        except Exception:
            logger.exception("Failed to record unmapped SMS intake exception")
        try:
            admin_rows = await self.db.fetch(
                """
                SELECT id FROM operators
                WHERE deleted_at IS NULL AND is_active = 1
                  AND LOWER(role) = 'admin'
                """
            )
            recipients = [str(r["id"]) for r in admin_rows or []]
            if recipients:
                await self._emit(
                    event_type="communication.intake_exception",
                    organization_id=DEFAULT_ORG_ID,
                    title="Unmapped inbound text number",
                    body=(
                        "An inbound text reached a receiving number without a verified "
                        "organization mapping and was not routed. Review the intake exception."
                    ),
                    entity_type="sms",
                    entity_id=message_sid or str(uuid.uuid4()),
                    link="/messages?restricted=1",
                    recipient_operator_ids=recipients,
                )
        except Exception:
            logger.exception("Failed to alert admins for unmapped SMS intake")

    async def _on_inbound_requires_response(
        self,
        *,
        organization_id: str,
        conversation_id: str,
        message_id: str,
        occurred_at: str,
    ) -> Optional[dict]:
        """Create/update the conversation's single open response obligation."""
        try:
            from communications.obligations import CommunicationObligationService

            owner_id = await self._conversation_relationship_owner_id(conversation_id)
            return await CommunicationObligationService(self.db).record_inbound_message(
                organization_id=organization_id,
                conversation_id=conversation_id,
                message_id=message_id,
                occurred_at=occurred_at,
                relationship_owner_id=owner_id,
            )
        except Exception:
            logger.exception("Failed to record inbound message response obligation")
            return None

    async def _on_human_outbound_accepted(
        self,
        *,
        conversation_id: str,
        message_id: str,
        sender_operator_id: Optional[str],
        operator_username: Optional[str],
        occurred_at: str,
    ) -> Optional[dict]:
        """Satisfy an open response obligation only after provider acceptance."""
        try:
            conv = await self.db.fetchrow(
                "SELECT organization_id FROM sms_conversations WHERE id = $1",
                conversation_id,
            )
            if not conv:
                return None
            from communications.obligations import CommunicationObligationService

            obligation = await CommunicationObligationService(self.db).record_outbound_message(
                organization_id=str(conv["organization_id"]),
                conversation_id=conversation_id,
                message_id=message_id,
                occurred_at=occurred_at,
                operator_id=sender_operator_id,
            )
            if obligation:
                try:
                    from sms.meaningful import record_sms_cycle_meaningful

                    await record_sms_cycle_meaningful(
                        self.db,
                        conversation_id=conversation_id,
                        obligation=obligation,
                        outbound_message_id=message_id,
                        actor_operator_id=sender_operator_id,
                        explicit=False,
                    )
                except Exception:
                    logger.exception("Failed to record meaningful SMS episode")
            return obligation
        except Exception:
            logger.exception("Failed to mark response obligation awaiting after outbound")
            return None

    async def _dismiss_open_response_obligation(
        self,
        *,
        organization_id: str,
        conversation_id: str,
        reason: str,
        notes: Optional[str] = None,
        actor_operator_id: Optional[str] = None,
        source_type: Optional[str] = None,
        source_id: Optional[str] = None,
    ) -> None:
        try:
            row = await self.db.fetchrow(
                """
                SELECT id FROM communication_obligations
                WHERE organization_id = $1 AND conversation_id = $2
                  AND kind = 'message_response'
                  AND state IN ('needs_response', 'awaiting_reply')
                LIMIT 1
                """,
                organization_id, conversation_id,
            )
            if not row:
                return
            from communications.obligations import CommunicationObligationService

            await CommunicationObligationService(self.db).dismiss(
                row["id"],
                organization_id=organization_id,
                actor_operator_id=actor_operator_id,
                reason=reason,
                notes=notes,
                source_type=source_type,
                source_id=source_id,
            )
        except Exception:
            logger.exception("Failed to close message-response obligation")

    async def _reopen_on_delivery_failure(
        self,
        *,
        conversation_id: str,
        organization_id: Optional[str],
        message_id: str,
        occurred_at: str,
    ) -> Optional[dict]:
        if not response_workflow_enabled() or not organization_id:
            return None
        try:
            from communications.obligations import CommunicationObligationService

            return await CommunicationObligationService(self.db).reopen_after_failed_response(
                organization_id=organization_id,
                conversation_id=conversation_id,
                message_id=message_id,
                occurred_at=occurred_at,
            )
        except Exception:
            logger.exception("Failed to reopen response obligation after delivery failure")
            return None

    async def handle_inbound_sms(
        self,
        from_number: Optional[str],
        body: Optional[str],
        message_sid: Optional[str],
        media: Optional[list[dict]] = None,
        background_tasks: Optional[BackgroundTasks] = None,
        to_number: Optional[str] = None,
        messaging_service_sid: Optional[str] = None,
        opt_out_type: Optional[str] = None,
    ) -> None:
        """
        Full inbound SMS/MMS handling (called by the registered webhook route).

        Phase 2E organization safety runs on EVERY inbound message, regardless
        of the response-workflow flag: resolve the receiving organization first
        via CommunicationOrganizationService; unresolvable/multi-org ambiguity
        becomes a restricted intake exception and is never routed to a default
        org or contact.

        With the response-workflow flag OFF, legacy Texted Back list moves and
        per-message meaningful recording remain for rollback compatibility.
        With it ON, inbound SMS never mutates campaign/operational lists; a
        response obligation is created/updated for substantive human inbound
        messages and automated/ack/opt-out traffic is classified first.
        """
        if not from_number:
            return
        cleaned = (body or "").strip()
        keyword = cleaned.upper()
        media_items = _normalize_media_payload(media)
        workflow_on = response_workflow_enabled()
        classification = classify_inbound_message(
            cleaned,
            opt_out_type=opt_out_type,
            num_media=len(media_items),
        )
        provider_opt_out_type = normalize_twilio_opt_out_type(opt_out_type)
        # Twilio Advanced Opt-Out already sends its own STOP/START/HELP
        # confirmation. Do not send a duplicate automated reply when the
        # provider supplies OptOutType; still persist our compliance state.
        provider_handled_keyword = provider_opt_out_type in ("STOP", "START", "HELP")

        now = _now()
        org_id = await CommunicationOrganizationService(self.db).resolve_inbound(
            to_phone=to_number,
            messaging_service_sid=messaging_service_sid,
        )
        if not org_id:
            await self._handle_unmapped_sms_intake(
                from_number=from_number,
                to_number=to_number,
                messaging_service_sid=messaging_service_sid,
                message_sid=message_sid,
                body=cleaned,
                num_media=len(media_items),
            )
            return

        sender = await self.resolve_inbound_sender(
            from_number, body=cleaned, received_at=now,
            organization_id=org_id,
        )
        entity_kind = sender["kind"]
        entity_id = sender.get("entity_id")
        contact_name = sender.get("name")

        conversation = await self.create_or_get_conversation(
            organization_id=org_id,
            entity_kind=entity_kind,
            entity_id=entity_id,
            contact_phone=from_number,
            contact_name=contact_name,
            last_message_at=now,
            identity_reason="inbound_canonical_resolution" if entity_kind != "unknown" else "inbound_unknown",
        )
        inbox_owner_id = await self._conversation_inbox_owner_id(conversation["id"])
        owner_recipients = [inbox_owner_id] if inbox_owner_id else None
        conversation_link = f"/messages?conversation={conversation['id']}"

        message_id = await self._store_inbound_message(
            conversation_id=conversation["id"],
            body=cleaned,
            message_sid=message_sid,
            num_media=len(media_items),
            organization_id=org_id,
            from_phone=from_number,
            to_phone=to_number,
            classification=classification["classification"],
        )

        # ── STOP / opt-out ─────────────────────────────────────────────────
        if classification["classification"] == "opt_out":
            await self._apply_opt_out(
                entity_kind, entity_id, conversation["id"], now,
                from_number=from_number,
                organization_id=org_id,
                keyword=keyword or "STOP",
            )
            await self._dismiss_open_response_obligation(
                organization_id=org_id,
                conversation_id=conversation["id"],
                reason="do_not_contact",
                notes="Contact opted out by SMS.",
                source_type="sms_message",
                source_id=message_id or message_sid,
            )
            if message_id is not None:
                if not provider_handled_keyword:
                    await self._best_effort_reply(
                        from_number, OPT_OUT_CONFIRMATION,
                        conversation_id=conversation["id"],
                        organization_id=org_id,
                        to_phone=from_number,
                    )
                await self._emit(
                    event_type="sms.opt_out",
                    organization_id=org_id,
                    title="Contact opted out",
                    body=(
                        f"{KIND_LABELS.get(entity_kind, 'A contact')} replied STOP — "
                        "texting and calling are blocked until they reply START."
                    ),
                    entity_type="sms",
                    entity_id=message_sid or str(uuid.uuid4()),
                    link=conversation_link,
                    recipient_operator_ids=owner_recipients,
                )
            return

        # ── START / opt-in ─────────────────────────────────────────────────
        if classification["classification"] == "opt_in":
            await self._apply_opt_in(
                entity_kind, entity_id, conversation["id"], now,
                from_number=from_number,
                organization_id=org_id,
                keyword=keyword or "START",
            )
            if message_id is not None and not provider_handled_keyword:
                await self._best_effort_reply(
                    from_number, OPT_IN_CONFIRMATION,
                    conversation_id=conversation["id"],
                    organization_id=org_id,
                    to_phone=from_number,
                )
            if not workflow_on:
                await self._move_to_texted_back(entity_kind, entity_id, org_id)
            return

        # ── HELP ───────────────────────────────────────────────────────────
        if classification["classification"] == "help":
            if message_id is not None and not provider_handled_keyword:
                await self._best_effort_reply(
                    from_number, HELP_AUTO_REPLY,
                    conversation_id=conversation["id"],
                    organization_id=org_id,
                    to_phone=from_number,
                )
            return

        if not workflow_on:
            # Legacy rollback path: inbound engagement moved the contact onto
            # the kind's Texted Back list.
            await self._move_to_texted_back(entity_kind, entity_id, org_id)
        else:
            # Workflow cutover: never mutate campaign/operational list placement
            # on inbound; structural response work lives in obligations.
            pass

        if message_id is None:
            return

        # Phase 3C: substantive inbound engagement is reflected in work state
        # (first outreach completion / remove from No Answer). Automated STOP/
        # HELP handling returned above; bulk/outbound paths never reach here.
        if entity_kind in ("agent", "buyer", "prospect", "lead") and entity_id:
            try:
                from work.state import record_inbound_engagement
                await record_inbound_engagement(
                    self.db,
                    entity_type="lead" if entity_kind in ("prospect", "lead") else entity_kind,
                    entity_id=entity_id,
                    organization_id=org_id,
                    source_key=f"sms-in:{message_id}",
                    occurred_at=now,
                )
            except Exception:
                pass

        obligation = None
        if workflow_on:
            if classification.get("requires_response"):
                obligation = await self._on_inbound_requires_response(
                    organization_id=org_id,
                    conversation_id=conversation["id"],
                    message_id=message_id,
                    occurred_at=now,
                )
                if obligation:
                    await self._emit_needs_response_notification(
                        obligation=obligation,
                        conversation=conversation,
                        contact_name=contact_name,
                        from_number=from_number,
                    )
            # Meaningful SMS interaction recording is episode-based in Phase
            # 2E-4; per-message legacy writes are disabled under workflow mode.
        elif entity_kind in ("agent", "buyer", "prospect", "lead") and entity_id:
            # Phase 2E correctness fix: seller prospects use entity_kind
            # "prospect" and map to the meaningful-interaction contact type
            # "lead" (previously never recorded).
            try:
                from core.meaningful_interactions import record_meaningful_interaction

                await record_meaningful_interaction(
                    self.db,
                    entity_type="lead" if entity_kind in ("prospect", "lead") else entity_kind,
                    entity_id=entity_id,
                    organization_id=org_id,
                    source_type="sms",
                    source_id=message_id,
                    notes=(cleaned[:4000] if cleaned else None),
                    occurred_at=now,
                )
            except Exception:
                pass

        if media_items:
            ingest_kwargs = dict(
                conversation_id=conversation["id"],
                message_id=message_id,
                message_sid=message_sid,
                media=media_items,
                organization_id=org_id,
                entity_kind=entity_kind,
                contact_name=contact_name,
                from_number=from_number,
                body=cleaned,
                emit_received=not workflow_on,
            )
            if background_tasks is not None:
                background_tasks.add_task(self.ingest_inbound_media, **ingest_kwargs)
            else:
                await self.ingest_inbound_media(**ingest_kwargs)
            return

        if workflow_on:
            # Obligation-centric notification already emitted (deduped per
            # cycle); skip the legacy per-message sms.received bell.
            return

        emit_kwargs: dict[str, Any] = dict(
            event_type="sms.received",
            organization_id=org_id,
            title=f"New text from {contact_name or from_number}",
            body=f"{KIND_LABELS.get(entity_kind, 'Unknown')}: {cleaned[:80]}",
            entity_type="sms",
            entity_id=message_sid or str(uuid.uuid4()),
            link=conversation_link,
        )
        if owner_recipients:
            emit_kwargs["recipient_operator_ids"] = owner_recipients
        await self._emit(**emit_kwargs)

    async def ingest_inbound_media(
        self,
        *,
        conversation_id: str,
        message_id: str,
        message_sid: Optional[str],
        media: list[dict],
        organization_id: str,
        entity_kind: str,
        contact_name: Optional[str],
        from_number: str,
        body: str,
        emit_received: bool,
    ) -> None:
        """
        BackgroundTask: download each inbound attachment from Twilio, resize +
        compress it (HEIC/HEIF -> JPEG), store it in R2, link the
        sms_message_media row, then purge the Twilio copy. Best-effort per
        attachment — one failure never aborts the rest and the message row
        always survives (a placeholder body stands in when nothing renders).
        """
        stored_any = False
        storage = get_storage()
        for item in media:
            ordinal = item["ordinal"]
            try:
                fetched = await self.twilio.fetch_media(item["url"])
            except Exception:
                logger.exception("Inbound MMS download failed (best-effort)")
                continue
            if fetched is None:
                # Mock mode (no Twilio credentials): nothing to download.
                continue
            content_type, data = fetched
            data, content_type, ext = await process_image(data, content_type)
            key = (
                f"organizations/{organization_id}/sms/{conversation_id}"
                f"/{message_id}/{ordinal}.{ext}"
            )
            try:
                await storage.put_object(key, data, content_type=content_type)
            except Exception:
                logger.exception("Inbound MMS store failed (best-effort)")
                continue
            await self.db.execute(
                """
                INSERT INTO sms_message_media (
                    id, message_id, ordinal, r2_key, content_type,
                    byte_size, filename, created_at
                ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
                ON CONFLICT (message_id, ordinal) DO NOTHING
                """,
                str(uuid.uuid4()), message_id, ordinal, key, content_type,
                len(data), None, _now(),
            )
            stored_any = True
            # Bytes are safe in R2 — purge the Twilio copy (cost + retention).
            media_sid = _media_sid_from_url(item["url"])
            if media_sid and message_sid:
                await self.twilio.delete_media(message_sid, media_sid)

        if media and not stored_any and not body:
            # Nothing renderable and no caption — leave a placeholder so the
            # bubble is never blank.
            await self.db.execute(
                "UPDATE sms_messages SET body = $1 WHERE id = $2 AND body = ''",
                MEDIA_ONLY_PLACEHOLDER, message_id,
            )

        if emit_received:
            preview = body or MEDIA_ONLY_PLACEHOLDER
            inbox_owner_id = await self._conversation_inbox_owner_id(conversation_id)
            emit_kwargs: dict[str, Any] = dict(
                event_type="sms.received",
                organization_id=organization_id,
                title=f"New text from {contact_name or from_number}",
                body=f"{KIND_LABELS.get(entity_kind, 'Unknown')}: {preview[:80]}",
                entity_type="sms",
                entity_id=message_sid or str(uuid.uuid4()),
                link="/messages",
            )
            if inbox_owner_id:
                emit_kwargs["recipient_operator_ids"] = [inbox_owner_id]
            await self._emit(**emit_kwargs)

    async def _store_inbound_message(
        self,
        *,
        conversation_id: str,
        body: str,
        message_sid: Optional[str],
        num_media: int = 0,
        organization_id: Optional[str] = None,
        from_phone: Optional[str] = None,
        to_phone: Optional[str] = None,
        classification: Optional[str] = None,
    ) -> Optional[str]:
        """Insert one inbound message. Returns the new message id, or None on
        MessageSid replay (the caller re-ACKs but enqueues no further work)."""
        now = _now()
        message_id = str(uuid.uuid4())
        if organization_id is None:
            row = await self.db.fetchrow(
                "SELECT organization_id FROM sms_conversations WHERE id = $1",
                conversation_id,
            )
            organization_id = row.get("organization_id") if row else None
        # The message write and the conversation's last_message_at bump are one
        # unit of work so a crash never leaves a message with a stale thread
        # timestamp (the Messages rail orders by it).
        async with transaction(self.db) as conn:
            result = await conn.execute(
                """
                INSERT INTO sms_messages (
                    id, conversation_id, direction, body, status,
                    message_sid, operator_id, created_at, num_media,
                    organization_id, from_phone, from_phone_key, to_phone,
                    to_phone_key, company_number, origin, classification,
                    provider_status, status_updated_at
                ) VALUES (
                    $1, $2, 'inbound', $3, 'sent',
                    $4, NULL, $5, $6,
                    $7, $8, $9, $10,
                    $11, $10, 'inbound', $12,
                    'received', $5
                )
                ON CONFLICT (message_sid) WHERE message_sid IS NOT NULL DO NOTHING
                """,
                message_id, conversation_id, body, message_sid, now, num_media,
                organization_id, from_phone,
                phone_key(from_phone) if from_phone else None,
                to_phone, phone_key(to_phone) if to_phone else None,
                classification,
            )
            if int(str(result).split()[-1]) == 0:
                return None
            await conn.execute(
                """
                UPDATE sms_conversations
                SET last_message_at = $1, last_inbound_at = $1
                WHERE id = $2
                """,
                now, conversation_id,
            )
        return message_id

    async def _apply_opt_out(
        self,
        entity_kind: str,
        entity_id: Optional[str],
        conversation_id: str,
        now: str,
        *,
        from_number: Optional[str] = None,
        organization_id: Optional[str] = None,
        keyword: Optional[str] = None,
    ) -> None:
        # The entity do_not_contact flag and the conversation close are one
        # compliance unit: never close a thread while the entity is still
        # textable (or vice versa).
        async with transaction(self.db) as conn:
            if entity_id and entity_kind in VALID_ENTITY_KINDS:
                table = {
                    "agent": "agents",
                    "prospect": "leads",
                    "buyer": "buyers",
                }[entity_kind]
                await conn.execute(
                    f"UPDATE {table} SET do_not_contact = 1, updated_at = $1 WHERE id = $2",
                    now, entity_id,
                )
            await conn.execute(
                "UPDATE sms_conversations SET status = 'closed', opted_out_at = $1, last_message_at = $1 WHERE id = $2",
                now, conversation_id,
            )
        # Central suppression: STOP/SMS opt-out blocks SMS *and* calls for the
        # normalized phone across duplicate records, even if the entity flag is
        # reset by a later reimport or a duplicate row is used. Unknown senders
        # are suppressed globally so any future record for that number inherits
        # the opt-out.
        if from_number:
            eligibility = CommunicationEligibilityService(self.db)
            scope_org = organization_id if (entity_id and entity_kind in VALID_ENTITY_KINDS) else None
            for channel in (CHANNEL_SMS, CHANNEL_CALL):
                await eligibility.record_suppression(
                    channel=channel,
                    address=from_number,
                    reason="sms_opt_out",
                    source="sms_inbound",
                    scope=SCOPE_ALL,
                    organization_id=scope_org,
                    entity_type=entity_kind if entity_kind in VALID_ENTITY_KINDS else None,
                    entity_id=entity_id,
                    created_by="twilio_inbound",
                )
            await eligibility.record_consent(
                channel=CHANNEL_SMS,
                address=from_number,
                status="revoked",
                source="sms_stop_keyword",
                evidence=keyword or "STOP",
                organization_id=scope_org if entity_id else None,
                entity_type=entity_kind if entity_kind in VALID_ENTITY_KINDS else None,
                entity_id=entity_id,
                created_by="twilio_inbound",
            )

    async def _apply_opt_in(
        self,
        entity_kind: str,
        entity_id: Optional[str],
        conversation_id: str,
        now: str,
        *,
        from_number: Optional[str] = None,
        organization_id: Optional[str] = None,
        keyword: Optional[str] = None,
    ) -> None:
        async with transaction(self.db) as conn:
            if entity_id and entity_kind in VALID_ENTITY_KINDS:
                table = {
                    "agent": "agents",
                    "prospect": "leads",
                    "buyer": "buyers",
                }[entity_kind]
                await conn.execute(
                    f"UPDATE {table} SET do_not_contact = 0, updated_at = $1 WHERE id = $2",
                    now, entity_id,
                )
            await conn.execute(
                "UPDATE sms_conversations SET status = 'open', opted_in_at = $1, last_message_at = $1 WHERE id = $2",
                now, conversation_id,
            )
        # Explicit START/YES/UNSTOP is a new consent event: revoke historical
        # phone suppressions (rows are kept for audit) and record the granted
        # consent evidence separately from contact data.
        if from_number:
            eligibility = CommunicationEligibilityService(self.db)
            await eligibility.revoke_suppression_by_address(
                address=from_number,
                channels=(CHANNEL_SMS, CHANNEL_CALL),
                organization_id=organization_id,
                revoked_by="twilio_inbound",
            )
            await eligibility.record_consent(
                channel=CHANNEL_SMS,
                address=from_number,
                status="granted",
                source="sms_start_keyword",
                evidence=keyword or "START",
                organization_id=organization_id,
                entity_type=entity_kind if entity_kind in VALID_ENTITY_KINDS else None,
                entity_id=entity_id,
                created_by="twilio_inbound",
            )

    async def _best_effort_reply(
        self,
        to_number: str,
        body: str,
        *,
        conversation_id: Optional[str] = None,
        organization_id: Optional[str] = None,
        to_phone: Optional[str] = None,
    ) -> None:
        """Async compliance auto-reply, persisted as origin='automated'."""
        try:
            sid = await self.twilio.send_sms_async(to=to_number, body=body)
        except Exception:
            logger.exception("SMS consent auto-reply failed (best-effort)")
            return
        if not conversation_id:
            return
        try:
            now = _now()
            message_id = str(uuid.uuid4())
            from_phone = getattr(self.twilio, "last_message_from", None)
            await self.db.execute(
                """
                INSERT INTO sms_messages (
                    id, conversation_id, direction, body, status, message_sid,
                    operator_id, created_at, num_media, is_batch,
                    organization_id, to_phone, to_phone_key, from_phone,
                    from_phone_key, company_number, origin, provider_status,
                    status_updated_at
                ) VALUES (
                    $1,$2,'outbound',$3,'sent',$4,NULL,$5,0,0,
                    $6,$7,$8,$9,$10,$11,'automated','sent',$5
                )
                """,
                message_id, conversation_id, body, sid, now,
                organization_id, to_phone or to_number,
                phone_key(to_phone or to_number), from_phone,
                phone_key(from_phone) if from_phone else None, from_phone,
            )
            await self.db.execute(
                """
                INSERT INTO sms_message_status_events (
                    id, organization_id, conversation_id, message_id,
                    message_sid, provider_status, normalized_status, received_at
                ) VALUES ($1,$2,$3,$4,$5,'sent','sent',$6)
                ON CONFLICT DO NOTHING
                """,
                str(uuid.uuid4()), organization_id, conversation_id,
                message_id, sid, now,
            )
            await self.db.execute(
                """
                UPDATE sms_conversations
                SET last_message_at = $1, last_outbound_at = $1
                WHERE id = $2
                """,
                now, conversation_id,
            )
        except Exception:
            logger.exception("Failed to persist automated SMS reply (best-effort)")

    async def _emit(self, **kwargs: Any) -> None:
        """Notification emit — best-effort, mirrors the call.missed pattern."""
        try:
            from notifications.service import NotificationService

            await NotificationService(self.db).emit(**kwargs)
        except Exception:
            logger.exception("SMS notification emit failed (best-effort)")

    # ══════════════════════════════════════════════════════════════════════
    # READS — conversations, messages, unread
    # ══════════════════════════════════════════════════════════════════════

    async def list_sms_conversations(
        self,
        operator_id: str,
        organization_id: Optional[str],
        page: int = 1,
        per_page: int = 50,
        only_unread: bool = False,
        kind_filter: Optional[str] = None,
        entity_kind: Optional[str] = None,
        entity_id: Optional[str] = None,
        allowed_kinds: Optional[list[str]] = None,
        inbox_filter: Optional[str] = None,
    ) -> tuple[list[dict], int]:
        """Paginated conversations, newest last_message_at first, each with
        the operator's unread count and the latest message preview.

        The rail lists conversations with at least one inbound message, plus
        outbound-only threads created by a 1:1 cold text — a personally sent
        first touch must stay visible after a refresh. Batch-only outreach
        stays hidden: a blast can create hundreds of unanswered threads and
        must never flood the feed. Facebook/Meta ad-lead outreach is the one
        deliberate exception (speed-to-lead texting must be visible
        immediately, matched via the conversation's prospect entity_id ->
        leads.lead_source = 'Facebook'). Pass BOTH entity_kind AND entity_id
        to bypass the rule entirely for an explicit thread lookup: the
        frontend's /messages?contact= deep links resolve any outbound-only
        thread this way (the product rule governs the feed, not an explicit
        navigation to one thread)."""
        per_page = min(max(1, per_page), 100)
        page = max(1, page)
        offset = (page - 1) * per_page

        where: list[str] = ["c.deleted_at IS NULL"]
        params: list = []
        param_idx = 1
        if organization_id:
            where.append(f"c.organization_id = ${param_idx}")
            params.append(organization_id)
            param_idx += 1
        if allowed_kinds is not None:
            # Task 0.8 §11: conversations are domain-scoped like their entity
            # (prospect / agent / buyer access), not visible org-wide.
            where.append(f"c.entity_kind = ANY(${param_idx})")
            params.append(list(allowed_kinds))
            param_idx += 1
        if kind_filter:
            where.append(f"c.entity_kind = ${param_idx}")
            params.append(kind_filter)
            param_idx += 1
        if only_unread:
            where.append(f"""
                c.id IN (
                    SELECT m.conversation_id FROM sms_messages m
                    LEFT JOIN sms_conversation_reads r
                      ON r.conversation_id = m.conversation_id AND r.operator_id = ${param_idx}
                    WHERE m.direction = 'inbound'
                      AND (r.last_read_message_at IS NULL OR m.created_at > r.last_read_message_at)
                )
            """)
            params.append(operator_id)
            param_idx += 1
        if inbox_filter:
            owner_expr = _effective_inbox_owner_sql("c")
            if inbox_filter == "__unassigned__":
                where.append(f"({owner_expr}) IS NULL")
            else:
                where.append(f"({owner_expr}) = ${param_idx}")
                params.append(inbox_filter)
                param_idx += 1
        if entity_kind and entity_id:
            # Explicit thread lookup (deep link): bypass the reply-only rule.
            where.append(f"c.entity_kind = ${param_idx}")
            params.append(entity_kind)
            param_idx += 1
            where.append(f"c.entity_id = ${param_idx}")
            params.append(entity_id)
            param_idx += 1
        else:
            # Visibility rule: an inbound reply OR a 1:1 outbound cold text
            # makes the thread part of the feed. Batch-only outreach stays
            # out until the contact replies — a blast can create hundreds of
            # unanswered threads and must never flood the rail. The one
            # deliberate exception remains Facebook/Meta ad-lead outreach,
            # which surfaces as soon as we text the lead because the
            # speed-to-lead funnel must be visible immediately. A conversation
            # is Facebook-sourced when its prospect entity_id resolves to a
            # lead whose lead_source is 'Facebook'.
            where.append(
                "("
                "EXISTS (SELECT 1 FROM sms_messages mi WHERE mi.conversation_id = c.id"
                " AND (mi.direction = 'inbound'"
                " OR (mi.direction = 'outbound' AND mi.is_batch = 0)))"
                " OR (c.entity_kind = 'prospect' AND EXISTS ("
                "SELECT 1 FROM leads l WHERE l.id = c.entity_id"
                f" AND l.lead_source = ${param_idx} AND l.deleted_at IS NULL))"
                ")"
            )
            params.append(FACEBOOK_SOURCE)
            param_idx += 1

        where_sql = " AND ".join(where)
        total = await self.db.fetchval(
            f"SELECT COUNT(*) FROM sms_conversations c WHERE {where_sql}",
            *params,
        )

        params.extend([operator_id, per_page, offset])
        rel_owner_expr = _relationship_owner_sql("c")
        eff_owner_expr = _effective_inbox_owner_sql("c")
        rows = await self.db.fetch(
            f"""
            SELECT
                c.id, c.organization_id, c.entity_kind, c.entity_id,
                c.contact_phone, c.contact_name, c.status,
                c.opted_out_at, c.last_message_at, c.created_at,
                last_msg.body AS last_message_body,
                last_msg.direction AS last_message_direction,
                last_msg.num_media AS last_message_num_media,
                ({eff_owner_expr}) AS assigned_operator_id,
                (
                    SELECT TRIM(COALESCE(o.first_name, '') || ' ' || COALESCE(o.last_name, ''))
                    FROM operators o
                    WHERE o.id = ({eff_owner_expr}) AND o.deleted_at IS NULL
                    LIMIT 1
                ) AS assigned_operator_name,
                (c.assigned_operator_id IS NOT NULL) AS conversation_assigned_manually,
                ({rel_owner_expr}) AS relationship_owner_operator_id,
                (
                    SELECT TRIM(COALESCE(ro.first_name, '') || ' ' || COALESCE(ro.last_name, ''))
                    FROM operators ro
                    WHERE ro.id = ({rel_owner_expr}) AND ro.deleted_at IS NULL
                    LIMIT 1
                ) AS relationship_owner_name,
                (
                    SELECT COUNT(*) FROM sms_messages m
                    LEFT JOIN sms_conversation_reads r
                      ON r.conversation_id = m.conversation_id AND r.operator_id = ${param_idx}
                    WHERE m.conversation_id = c.id
                      AND m.direction = 'inbound'
                      AND (r.last_read_message_at IS NULL OR m.created_at > r.last_read_message_at)
                ) AS unread_count
            FROM sms_conversations c
            LEFT JOIN LATERAL (
                SELECT body, direction, num_media FROM sms_messages
                WHERE conversation_id = c.id
                ORDER BY created_at DESC
                LIMIT 1
            ) last_msg ON TRUE
            WHERE {where_sql}
            ORDER BY c.last_message_at DESC
            LIMIT ${param_idx + 1} OFFSET ${param_idx + 2}
            """,
            *params,
        )
        row_dicts = [dict(row) for row in rows]
        if allowed_kinds is not None and organization_id:
            row_dicts = await apply_authorization_to_conversation_rows(
                self.db, row_dicts,
                organization_id=organization_id,
                allowed_kinds=allowed_kinds,
                operator_id=operator_id,
            )
        items = []
        for row in row_dicts:
            item = dict(row)
            item["unread_count"] = item.get("unread_count") or 0
            item["entity_id"] = item.get("entity_id")
            item["contact_phone"] = item.get("contact_phone") or ""
            manual = bool(item.get("conversation_assigned_manually"))
            owner_id = item.get("assigned_operator_id")
            item["assigned_operator_id"] = owner_id
            item["assigned_operator_name"] = item.get("assigned_operator_name") or None
            item["conversation_assigned_manually"] = manual
            if manual and owner_id:
                item["assignment_source"] = "conversation"
            elif owner_id:
                item["assignment_source"] = "relationship"
            else:
                item["assignment_source"] = "unassigned"
            # A media-only last message has an empty body — surface a placeholder
            # so the rail never shows a blank preview line.
            if not item.get("last_message_body") and item.get("last_message_num_media"):
                item["last_message_body"] = MEDIA_ONLY_PLACEHOLDER
            items.append(item)
        return items, total or 0

    async def _conversation_inbox_owner_id(self, conversation_id: str) -> Optional[str]:
        """
        Effective inbox owner (explicit conversation assignment or the
        relationship owner). Best-effort so notification routing never breaks
        the inbound webhook if the lookup fails.
        """
        try:
            row = await self.db.fetchrow(
                f"""
                SELECT ({_effective_inbox_owner_sql('c')}) AS owner_id
                FROM sms_conversations c
                WHERE c.id = $1 AND c.deleted_at IS NULL
                """,
                conversation_id,
            )
            return row["owner_id"] if row else None
        except Exception:
            logger.debug("SMS inbox owner lookup failed (best-effort)", exc_info=True)
            return None

    async def _conversation_relationship_owner_id(self, conversation_id: str) -> Optional[str]:
        try:
            row = await self.db.fetchrow(
                f"""
                SELECT ({_relationship_owner_sql('c')}) AS owner_id
                FROM sms_conversations c
                WHERE c.id = $1 AND c.deleted_at IS NULL
                """,
                conversation_id,
            )
            return row["owner_id"] if row else None
        except Exception:
            return None

    async def _operator_display_name_by_id(self, operator_id: Optional[str]) -> Optional[str]:
        if not operator_id:
            return None
        try:
            row = await self.db.fetchrow(
                """
                SELECT TRIM(COALESCE(first_name, '') || ' ' || COALESCE(last_name, '')) AS name
                FROM operators
                WHERE id = $1 AND deleted_at IS NULL
                """,
                operator_id,
            )
            if not row:
                return None
            return row.get("name") or None
        except Exception:
            return None

    async def assign_conversation(
        self,
        conversation_id: str,
        new_operator_id: Optional[str],
        *,
        actor_operator_id: Optional[str],
        actor_role: Optional[str],
        organization_id: Optional[str],
        scoped_operator_ids: Optional[list[str]] = None,
        allowed_kinds: Optional[list[str]] = None,
    ) -> Optional[dict]:
        """
        Assign or clear conversation responsibility. This writes only
        sms_conversations.assigned_* — it never mutates the agent's or buyer's
        relationship owner. Setting null clears the override so the inbox falls
        back to the relationship owner.
        """
        query = (
            "SELECT id, organization_id, entity_kind, assigned_operator_id "
            "FROM sms_conversations WHERE id = $1 AND deleted_at IS NULL"
        )
        params: list[Any] = [conversation_id]
        if organization_id:
            query += " AND organization_id = $2"
            params.append(organization_id)
        row = await self.db.fetchrow(query, *params)
        if not row:
            return None
        conv = dict(row)
        if allowed_kinds is not None and conv.get("entity_kind") not in allowed_kinds:
            return None

        current_owner = conv.get("assigned_operator_id")
        assert_can_change_ownership(
            actor_role=actor_role,
            actor_operator_id=actor_operator_id,
            current_owner_operator_id=current_owner,
            new_owner_operator_id=new_operator_id,
            scoped_operator_ids=scoped_operator_ids,
        )
        if new_operator_id:
            await validate_owner_operator(
                self.db, new_operator_id, conv.get("organization_id") or organization_id
            )

        if new_operator_id != current_owner:
            now = _now()
            await self.db.execute(
                """
                UPDATE sms_conversations
                SET assigned_operator_id = $1, assigned_at = $2,
                    assigned_by_operator_id = $3
                WHERE id = $4
                """,
                new_operator_id,
                now,
                actor_operator_id,
                conversation_id,
            )
            await self.db.execute(
                """
                INSERT INTO sms_conversation_assignment_history (
                    id, conversation_id, previous_operator_id,
                    new_operator_id, assigned_by_operator_id, assigned_at,
                    assignment_reason
                ) VALUES ($1, $2, $3, $4, $5, $6, $7)
                """,
                str(uuid.uuid4()),
                conversation_id,
                current_owner,
                new_operator_id,
                actor_operator_id,
                now,
                "manual_assignment" if new_operator_id else "released",
            )
            if new_operator_id and new_operator_id != actor_operator_id:
                await self._emit_assignment_notification(
                    conversation_id=conversation_id,
                    organization_id=conv.get("organization_id") or organization_id,
                    new_operator_id=new_operator_id,
                    assigned_at=now,
                )

        if new_operator_id:
            effective_owner = new_operator_id
            manual = True
            source = "conversation"
        else:
            effective_owner = await self._conversation_relationship_owner_id(conversation_id)
            manual = False
            source = "relationship" if effective_owner else "unassigned"

        return {
            "id": conversation_id,
            "assigned_operator_id": effective_owner,
            "assigned_operator_name": await self._operator_display_name_by_id(effective_owner),
            "assignment_source": source,
            "conversation_assigned_manually": manual,
        }

    async def get_sms_messages(
        self,
        conversation_id: str,
        operator_id: str,
        organization_id: Optional[str],
        page: int = 1,
        per_page: int = 50,
        allowed_kinds: Optional[list[str]] = None,
    ) -> Optional[tuple[list[dict], int]]:
        """
        Paginated messages for one thread. Ordered created_at ASC on the wire
        (newest-first internally for pagination). Returns None when the
        conversation is missing, outside the caller's org scope, or belongs to
        a domain the caller lacks scope for."""
        per_page = min(max(1, per_page), 100)
        page = max(1, page)
        offset = (page - 1) * per_page

        if organization_id:
            row = await self.db.fetchrow(
                """
                SELECT id, entity_kind FROM sms_conversations
                WHERE id = $1 AND deleted_at IS NULL AND organization_id = $2
                """,
                conversation_id,
                organization_id,
            )
        else:
            row = await self.db.fetchrow(
                """
                SELECT id, entity_kind FROM sms_conversations
                WHERE id = $1 AND deleted_at IS NULL
                """,
                conversation_id,
            )
        if not row:
            return None
        intervals = [(None, None)]
        if allowed_kinds is not None:
            row_dict = dict(row)
            if row_dict.get("entity_kind") not in allowed_kinds:
                return None
            if organization_id:
                intervals_map = await authorized_intervals_for_conversations(
                    self.db,
                    organization_id=organization_id,
                    conversations={conversation_id: row_dict.get("entity_kind")},
                    allowed_kinds=allowed_kinds,
                )
                intervals = intervals_map.get(conversation_id, [])
                if not intervals:
                    return [], 0

        if intervals_are_unrestricted(intervals):
            count_clause = ""
            count_params: list = [conversation_id]
            msg_clause = ""
            msg_params: list = [conversation_id]
            msg_limit_placeholder = "$2"
            msg_offset_placeholder = "$3"
            fetch_params = [conversation_id, per_page, offset]
        else:
            count_params = [conversation_id]
            count_clause = add_interval_sql_clause(intervals, "created_at", count_params)
            msg_params = [conversation_id]
            iv_clause = add_interval_sql_clause(intervals, "created_at", msg_params)
            msg_clause = f" AND {iv_clause}"
            msg_limit_placeholder = f"${len(msg_params) + 1}"
            msg_offset_placeholder = f"${len(msg_params) + 2}"
            fetch_params = [*msg_params, per_page, offset]

        total = await self.db.fetchval(
            f"SELECT COUNT(*) FROM sms_messages WHERE conversation_id = $1"
            + (f" AND {count_clause}" if count_clause else ""),
            *count_params,
        )
        rows = await self.db.fetch(
            f"""
            SELECT id, conversation_id, direction, body, status, created_at,
                   num_media, operator_id, sender_operator_id, from_phone,
                   to_phone, company_number, origin, classification,
                   provider_status, error_code, batch_id, template_key,
                   reply_to_message_id, retry_of_message_id, status_updated_at,
                   is_batch,
                   (
                       SELECT TRIM(COALESCE(o.first_name, '') || ' ' || COALESCE(o.last_name, ''))
                       FROM operators o
                       WHERE o.username = sms_messages.operator_id
                         AND o.deleted_at IS NULL
                       LIMIT 1
                   ) AS operator_name
            FROM sms_messages
            WHERE conversation_id = $1{msg_clause}
            ORDER BY created_at DESC
            LIMIT {msg_limit_placeholder} OFFSET {msg_offset_placeholder}
            """,
            *fetch_params,
        )
        # Newest-first pagination, then reverse to oldest-first on the wire.
        items = []
        for r in reversed(rows):
            item = dict(r)
            item.setdefault("operator_id", None)
            item["operator_name"] = item.get("operator_name") or None
            item["is_batch"] = bool(item.get("is_batch"))
            item["provider_status"] = item.get("provider_status") or item.get("status")
            item.setdefault("origin", "inbound" if item.get("direction") == "inbound" else ("batch" if item.get("is_batch") else "manual"))
            items.append(item)
        await self._attach_media(items)
        return items, total or 0

    async def _attach_media(self, items: list[dict]) -> None:
        """Attach each message's sms_message_media rows (one batched query)."""
        ids = [it["id"] for it in items if it.get("id")]
        if not ids:
            return
        rows = await self.db.fetch(
            """
            SELECT id, message_id, ordinal, content_type, byte_size, filename
            FROM sms_message_media
            WHERE message_id = ANY($1::TEXT[])
            ORDER BY ordinal ASC
            """,
            ids,
        )
        by_message: dict[str, list[dict]] = {}
        for r in rows:
            by_message.setdefault(r["message_id"], []).append({
                "id": r["id"],
                "content_type": r["content_type"],
                "byte_size": r["byte_size"],
                "filename": r["filename"],
            })
        for it in items:
            it["media"] = by_message.get(it["id"], [])
            if not it.get("num_media"):
                it["num_media"] = len(it["media"])

    async def get_sms_media(
        self, media_id: str, organization_id: Optional[str],
        allowed_kinds: Optional[list[str]] = None,
    ) -> Optional[tuple[str, Optional[str], bytes]]:
        """
        Fetch one stored attachment's bytes for the authenticated serve route.

        Returns (content_type, filename, bytes), or None when the attachment is
        missing, its R2 object is gone, or it belongs to another org. The
        conversation the message belongs to carries the org, so cross-tenant
        reads are rejected even with a valid media id.
        """
        row = await self.db.fetchrow(
            "SELECT * FROM sms_message_media WHERE id = $1", media_id
        )
        if not row:
            return None
        row = dict(row)
        if organization_id:
            conv_org = await self.db.fetchval(
                """
                SELECT c.organization_id
                FROM sms_messages m
                JOIN sms_conversations c ON c.id = m.conversation_id
                WHERE m.id = $1
                """,
                row["message_id"],
            )
            if conv_org and conv_org != organization_id:
                return None
        if allowed_kinds is not None and organization_id:
            info = await self.db.fetchrow(
                """
                SELECT m.created_at, m.conversation_id, c.entity_kind
                FROM sms_messages m
                JOIN sms_conversations c ON c.id = m.conversation_id
                WHERE m.id = $1
                """,
                row["message_id"],
            )
            if not info:
                return None
            info_d = dict(info)
            if info_d.get("entity_kind") not in allowed_kinds:
                return None
            intervals_map = await authorized_intervals_for_conversations(
                self.db,
                organization_id=organization_id,
                conversations={info_d["conversation_id"]: info_d.get("entity_kind")},
                allowed_kinds=allowed_kinds,
            )
            intervals = intervals_map.get(info_d["conversation_id"], [])
            if not timestamp_authorized(info_d.get("created_at"), intervals):
                return None
        try:
            data = await get_storage().get_object(row["r2_key"])
        except KeyNotFoundError:
            return None
        return row["content_type"], row.get("filename"), data

    async def mark_conversation_read(
        self,
        conversation_id: str,
        operator_id: str,
        organization_id: Optional[str] = None,
        allowed_kinds: Optional[list[str]] = None,
    ) -> bool:
        """Upsert the operator's read cursor. Returns False when the
        conversation is missing, outside scope, or in a domain the caller
        cannot access (router -> 404)."""
        conv_q = "SELECT id, entity_kind FROM sms_conversations WHERE id = $1 AND deleted_at IS NULL"
        conv_params: list = [conversation_id]
        if organization_id:
            conv_q += " AND organization_id = $2"
            conv_params.append(organization_id)
        conv_row = await self.db.fetchrow(conv_q, *conv_params)
        if not conv_row:
            return False
        if allowed_kinds is not None and dict(conv_row).get("entity_kind") not in allowed_kinds:
            return False
        row = await self.db.fetchrow(
            "SELECT MAX(created_at) AS newest FROM sms_messages WHERE conversation_id = $1",
            conversation_id,
        )
        if row is None:
            return False
        await self.db.execute(
            """
            INSERT INTO sms_conversation_reads (conversation_id, operator_id, last_read_message_at)
            VALUES ($1, $2, $3)
            ON CONFLICT (conversation_id, operator_id)
            DO UPDATE SET last_read_message_at = EXCLUDED.last_read_message_at
            """,
            conversation_id, operator_id, row["newest"] or _now(),
        )
        return True

    async def unread_counts(
        self,
        operator_id: str,
        organization_id: Optional[str],
        allowed_kinds: Optional[list[str]] = None,
    ) -> dict:
        """{total, by_kind} of inbound messages after the operator's cursor,
        filtered to the domains the caller may access."""
        clauses: list[str] = []
        params: list = [operator_id]
        if organization_id:
            params.append(organization_id)
            clauses.append(f"AND c.organization_id = ${len(params)}")
        if allowed_kinds is not None:
            params.append(list(allowed_kinds))
            clauses.append(f"AND c.entity_kind = ANY(${len(params)})")
        extra = " ".join(clauses)

        rows = await self.db.fetch(
            f"""
            SELECT c.entity_kind, COUNT(*) AS cnt
            FROM sms_messages m
            JOIN sms_conversations c ON c.id = m.conversation_id
            LEFT JOIN sms_conversation_reads r
              ON r.conversation_id = m.conversation_id AND r.operator_id = $1
            WHERE m.direction = 'inbound'
              AND c.deleted_at IS NULL
              AND (r.last_read_message_at IS NULL OR m.created_at > r.last_read_message_at)
              {extra}
            GROUP BY c.entity_kind
            """,
            *params,
        )
        by_kind: dict[str, int] = {k: 0 for k in ("agent", "prospect", "buyer", "unknown")}
        for r in rows:
            by_kind[r["entity_kind"]] = int(r["cnt"] or 0)
        if allowed_kinds is not None and organization_id:
            try:
                hist_rows = await self.db.fetch(
                    "SELECT DISTINCT conversation_id FROM sms_conversation_identity_history WHERE organization_id = $1",
                    organization_id,
                )
                affected_ids = [r["conversation_id"] for r in hist_rows if r.get("conversation_id")]
                if affected_ids:
                    conv_rows = await self.db.fetch(
                        """
                        SELECT id, entity_kind FROM sms_conversations
                        WHERE organization_id = $1 AND id = ANY($2::TEXT[])
                          AND deleted_at IS NULL AND entity_kind = ANY($3::TEXT[])
                        """,
                        organization_id, affected_ids, list(allowed_kinds),
                    )
                    conv_kinds = {r["id"]: r["entity_kind"] for r in conv_rows}
                    if conv_kinds:
                        intervals_map = await authorized_intervals_for_conversations(
                            self.db, organization_id=organization_id,
                            conversations=conv_kinds, allowed_kinds=allowed_kinds,
                        )
                        restricted = {
                            cid: iv for cid, iv in intervals_map.items()
                            if not intervals_are_unrestricted(iv)
                        }
                        if restricted:
                            unread_rows = await self.db.fetch(
                                """
                                SELECT m.conversation_id, c.entity_kind, m.created_at
                                FROM sms_messages m
                                JOIN sms_conversations c ON c.id = m.conversation_id
                                LEFT JOIN sms_conversation_reads r
                                  ON r.conversation_id = m.conversation_id AND r.operator_id = $1
                                WHERE m.direction = 'inbound'
                                  AND m.conversation_id = ANY($2::TEXT[])
                                  AND c.deleted_at IS NULL
                                  AND (r.last_read_message_at IS NULL OR m.created_at > r.last_read_message_at)
                                """,
                                operator_id, list(restricted.keys()),
                            )
                            for ur in unread_rows:
                                cid = ur["conversation_id"]
                                if not timestamp_authorized(ur.get("created_at"), restricted[cid]):
                                    kind = ur["entity_kind"]
                                    by_kind[kind] = max(0, by_kind.get(kind, 0) - 1)
            except Exception:
                # Never fail the nav badge on metadata lookup; conservative
                # fallback keeps the base count rather than broadening access.
                pass
        return {"total": sum(by_kind.values()), "by_kind": by_kind}

    # ══════════════════════════════════════════════════════════════════════
    # STATUS CALLBACK
    # ══════════════════════════════════════════════════════════════════════

    async def update_message_status(
        self,
        message_sid: str,
        status: str,
        error_code: Optional[str] = None,
    ) -> dict | None:
        """
        Apply a Twilio status-callback update with monotonic transitions and
        append-only provider event evidence.

        `status` stays the backward-compatible normalized value
        (sent/delivered/failed); `provider_status` retains the raw Twilio
        lifecycle (queued/accepted/sent/delivered/failed/undelivered).
        Late/replayed callbacks never regress delivered/failed back to sent.
        """
        raw = (status or "").strip().lower()
        normalized = {
            "queued": "sent",
            "accepted": "sent",
            "sent": "sent",
            "delivered": "delivered",
            "failed": "failed",
            "undelivered": "failed",
        }.get(raw)
        if normalized is None:
            return None

        row = await self.db.fetchrow(
            "SELECT * FROM sms_messages WHERE message_sid = $1",
            message_sid,
        )
        if not row:
            return None
        row = dict(row)
        now = _now()
        current = row.get("status")

        # Append-only provider evidence: duplicate replay of the same
        # provider status is idempotent.
        try:
            await self.db.execute(
                """
                INSERT INTO sms_message_status_events (
                    id, organization_id, conversation_id, message_id,
                    message_sid, provider_status, normalized_status,
                    error_code, received_at
                ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)
                ON CONFLICT DO NOTHING
                """,
                str(uuid.uuid4()), row.get("organization_id"),
                row["conversation_id"], row["id"], message_sid,
                raw, normalized, error_code, now,
            )
        except Exception:
            logger.debug("Failed to append SMS status event", exc_info=True)

        # Delivered is terminal-success; failed is terminal-failure. Never
        # regress either state from an out-of-order older callback.
        if current == "delivered":
            return row
        if current == "failed" and normalized != "delivered":
            # Preserve the first terminal failure; provider_status reflects
            # either 'failed' or 'undelivered' for UI detail without churn.
            return row

        if current == normalized and (row.get("provider_status") == raw):
            return row

        await self.db.execute(
            """
            UPDATE sms_messages
            SET status = $1, provider_status = $2, error_code = $3,
                status_updated_at = $4
            WHERE message_sid = $5
            """,
            normalized, raw,
            None if normalized == "delivered" else (error_code or row.get("error_code")),
            now, message_sid,
        )
        try:
            await self.db.execute(
                "UPDATE message_logs SET status = $1 WHERE message_sid = $2",
                normalized, message_sid,
            )
        except Exception:
            logger.debug("Failed to mirror SMS status to message_logs", exc_info=True)

        updated = dict(row)
        updated["status"] = normalized
        updated["provider_status"] = raw
        updated["error_code"] = None if normalized == "delivered" else (error_code or row.get("error_code"))
        updated["status_updated_at"] = now

        try:
            from work.state import reconcile_sms_message_work_state
            await reconcile_sms_message_work_state(
                self.db, message=updated, provider_status=raw,
                normalized_status=normalized, occurred_at=now,
            )
        except Exception:
            logger.debug("Failed to reconcile SMS work state", exc_info=True)

        if normalized == "failed":
            if row.get("operator_id"):
                await self._emit_failed_notification(updated)
            reopened = await self._reopen_on_delivery_failure(
                conversation_id=row["conversation_id"],
                organization_id=row.get("organization_id"),
                message_id=row["id"],
                occurred_at=now,
            )
            if reopened:
                await self._emit_reopened_notification(updated, reopened)
        return updated

    async def _emit_failed_notification(self, message: dict) -> None:
        """sms.failed to the outbound operator (best-effort)."""
        try:
            from notifications.service import NotificationService

            operator_row = await self.db.fetchrow(
                "SELECT id, organization_id FROM operators WHERE LOWER(username) = LOWER($1)",
                message.get("operator_id"),
            )
            if not operator_row:
                return
            conv_id = message.get("conversation_id")
            await NotificationService(self.db).emit(
                event_type="sms.failed",
                organization_id=operator_row["organization_id"],
                title="Text failed to deliver",
                body="An outbound SMS could not be delivered to the contact.",
                entity_type="sms",
                entity_id=message.get("message_sid") or message["id"],
                link=f"/messages?conversation={conv_id}" if conv_id else "/messages",
                recipient_operator_ids=[str(operator_row["id"])],
                dedupe_suffix=f"failed:{message['id']}",
            )
        except Exception:
            logger.exception("sms.failed notification emit failed (best-effort)")

    async def _emit_assignment_notification(
        self,
        *,
        conversation_id: str,
        organization_id: Optional[str],
        new_operator_id: str,
        assigned_at: str,
    ) -> None:
        """Notify a newly assigned conversation owner (deduped per assignment)."""
        try:
            from notifications.service import NotificationService

            await NotificationService(self.db).emit(
                event_type="sms.assigned",
                organization_id=organization_id,
                title="Text conversation assigned to you",
                body="A conversation was assigned or transferred to you in Messages.",
                entity_type="sms",
                entity_id=conversation_id,
                link=f"/messages?conversation={conversation_id}",
                recipient_operator_ids=[new_operator_id],
                dedupe_suffix=f"assigned:{conversation_id}:{new_operator_id}:{assigned_at}",
            )
        except Exception:
            logger.exception("sms.assigned notification emit failed (best-effort)")

    async def _emit_reopened_notification(self, message: dict, obligation: dict) -> None:
        """Notify the responsible employee (or managers if unassigned)."""
        try:
            from notifications.service import NotificationService

            conv_id = message.get("conversation_id")
            owner_id = await self._conversation_inbox_owner_id(conv_id) if conv_id else None
            kwargs: dict[str, Any] = dict(
                event_type="sms.reopened",
                organization_id=message.get("organization_id") or obligation.get("organization_id"),
                title="Text response reopened",
                body="A reply could not be delivered; the conversation needs a response again.",
                entity_type="sms",
                entity_id=message.get("message_sid") or message["id"],
                link=f"/messages?conversation={conv_id}",
                dedupe_suffix=(
                    f"reopened:{obligation.get('id')}:"
                    f"{obligation.get('cycle_started_at')}"
                ),
            )
            if owner_id:
                kwargs["recipient_operator_ids"] = [owner_id]
            else:
                kwargs["recipient_roles"] = ["admin", "manager"]
            await NotificationService(self.db).emit(**kwargs)
        except Exception:
            logger.exception("sms.reopened notification emit failed (best-effort)")

    async def _emit_needs_response_notification(
        self,
        *,
        obligation: dict,
        conversation: dict,
        contact_name: Optional[str],
        from_number: str,
    ) -> None:
        """Deduped per response cycle; unassigned work alerts managers/admins."""
        try:
            from notifications.service import NotificationService

            owner_id = await self._conversation_inbox_owner_id(conversation["id"])
            kwargs: dict[str, Any] = dict(
                event_type="sms.needs_response",
                organization_id=conversation.get("organization_id"),
                title="Text needs a response",
                body=f"{contact_name or from_number} replied and needs a response.",
                entity_type="sms",
                entity_id=str(obligation.get("id") or conversation["id"]),
                link=f"/messages?conversation={conversation['id']}",
                dedupe_suffix=(
                    f"needs:{obligation.get('id')}:"
                    f"{obligation.get('cycle_started_at') or obligation.get('first_required_attention_at')}"
                ),
            )
            if owner_id:
                kwargs["recipient_operator_ids"] = [owner_id]
            else:
                kwargs["recipient_roles"] = ["admin", "manager"]
            await NotificationService(self.db).emit(**kwargs)
        except Exception:
            logger.exception("sms.needs_response notification emit failed (best-effort)")
