"""
backend/marketing/service.py

MarketingService: all SQL and business rules for the Marketing module
(SYSTEM_DESIGN.md — marketing/broadcast surface).

Owns:
- marketing_entries CRUD (admin-only; manual active/paused/closed toggle)
- the uploaded PDF per entry (flier for buyer broadcasts, offer for agent
  offers) — stored in the same R2 bucket as contract archives
- market coverage: how many buyers a broadcast market reaches (nationwide
  buyers always count; whole-state markets match every city in the state)
- the send queue: per-recipient marketing_sends rows (single + bulk) plus the
  CAN-SPAM one-click unsubscribe suppression list

Emails are dispatched by marketing/tasks.py (FastAPI BackgroundTasks — the
in-app task queue). Senders: buyers from deals@, agents from acquisitions@.
"""

from __future__ import annotations

import hashlib
import hmac
import json
import logging
import os
import re
import uuid
from base64 import urlsafe_b64encode
from datetime import datetime, timedelta, timezone
from typing import Any, Optional

import asyncpg
from fastapi import BackgroundTasks
from pydantic import ValidationError

from auth.service import SECRET_KEY
from communications.eligibility import (
    CHANNEL_EMAIL,
    PURPOSE_INTERNAL,
    PURPOSE_PROMOTIONAL,
    REASON_BOUNCED,
    REASON_CONSENT_REVOKED,
    REASON_DO_NOT_CONTACT,
    REASON_SYNTHETIC_EMAIL,
    REASON_UNSUBSCRIBED,
    SCOPE_MARKETING,
    CommunicationEligibilityService,
)
from core.address import street_of
from core.db import transaction
from core.email import is_synthetic_placeholder_email
from core.money import cents_to_dollars, dollars_to_cents
from marketing.tasks import process_marketing_sends

logger = logging.getLogger(__name__)

# ── Sender identities (the CAN-SPAM "from") ─────────────────────────────────
BUYER_FROM_EMAIL = "deals@drivenbyassets.com"
AGENT_FROM_EMAIL = "acquisitions@drivenbyassets.com"

# Physical postal address required by CAN-SPAM (§7704) in every commercial
# email footer. Defaults to the Driven By Assets business address; override via
# env if it ever changes.
POSTAL_ADDRESS = os.getenv(
    "MARKETING_POSTAL_ADDRESS",
    "Driven By Assets, 500 Hillside Court, Nashville, TN 37203",
).strip()

# Resend rejects a message whose combined attachment payload exceeds 25 MB. The
# generated-contract send attaches every current listing's PDF, so the builder
# stops adding files once the running raw-byte total would cross this ceiling
# (base64 transport adds ~33% overhead on top of the raw bytes below).
RESEND_MAX_ATTACHMENT_BYTES = 25 * 1024 * 1024

# Origin used for the human "unsubscribe" link (which lands on the CRM
# /unsubscribe page) and for the RFC 8058 one-click URL in the List-Unsubscribe
# header. Both default to the production SPA origin, whose /api rewrite proxies
# to the backend.
_SITE_BASE = os.getenv(
    "MARKETING_UNSUBSCRIBE_BASE_URL", "https://app.drivenbyassets.com"
).rstrip("/")


# ── Test-safety config ───────────────────────────────────────────────────────
# While MARKETING_TEST_MODE is on, real sends are refused; the only dispatcher
# is Send test, which emails a single chosen recipient (the operator's own test
# buyer/agent). This lets the module be exercised without any risk of reaching
# real buyers or agents. The default test recipients are optional conveniences.

def _env_flag(name: str) -> bool:
    return (os.getenv(name, "") or "").strip().lower() in ("1", "true", "yes", "on")


def marketing_test_settings() -> dict:
    """Read the test-safety config from the environment at call time."""
    return {
        "test_mode": _env_flag("MARKETING_TEST_MODE"),
        "test_buyer_email": (os.getenv("MARKETING_TEST_BUYER_EMAIL") or "").strip() or None,
        "test_agent_email": (os.getenv("MARKETING_TEST_AGENT_EMAIL") or "").strip() or None,
    }


_EMAIL_RE = re.compile(r"^[^@\s]+@[^@\s]+\.[^@\s]+$")


def _looks_like_email(value: str) -> bool:
    return bool(value) and bool(_EMAIL_RE.match(value.strip()))


class MarketingNotFoundError(Exception):
    """Raised when a marketing entry does not exist (or is soft-deleted)."""


class MarketingValidationError(Exception):
    """Raised when a marketing operation is invalid for the entry's state."""


# ─────────────────────────────────────────────────────────────────────────────
# One-click unsubscribe tokens (stateless HMAC over the email address)
# ─────────────────────────────────────────────────────────────────────────────

def build_unsubscribe_token(email: str) -> str:
    """Return a URL-safe HMAC-SHA256 token binding an email to SECRET_KEY."""
    digest = hmac.new(
        SECRET_KEY.encode("utf-8"),
        (email or "").strip().lower().encode("utf-8"),
        hashlib.sha256,
    ).digest()
    return urlsafe_b64encode(digest).decode("ascii").rstrip("=")


def verify_unsubscribe_token(email: str, token: str) -> bool:
    """Constant-time verification of an unsubscribe token."""
    if not email or not token:
        return False
    return hmac.compare_digest(build_unsubscribe_token(email), token)


def build_unsubscribe_url(email: str) -> str:
    """RFC 8058 one-click unsubscribe URL (List-Unsubscribe header)."""
    from urllib.parse import quote

    token = build_unsubscribe_token(email)
    return f"{_SITE_BASE}/api/marketing/unsubscribe?e={quote(email)}&t={token}"


def build_unsubscribe_page_url(email: str) -> str:
    """
    Human-facing unsubscribe URL embedded in the email footer. Lands on the CRM
    /unsubscribe page, which records the opt-out and offers a resubscribe CTA.
    """
    from urllib.parse import quote

    token = build_unsubscribe_token(email)
    return f"{_SITE_BASE}/unsubscribe?e={quote(email)}&t={token}"


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()


def _street_of(address: Optional[str]) -> str:
    """
    Street portion of a "Street, City, ST ZIP" address — everything before the
    first comma, trimmed. Delegates to the canonical core.address.street_of
    (audit PR 4 §3).
    """
    return street_of(address)


def _offer_subject(
    streets: list[str],
    property_count: Optional[int] = None,
    contract_count: Optional[int] = None,
) -> str:
    """
    Subject for an agent-offer email.

    Up to three covered properties list their streets:
      - one:    "Offer: 123 Test"
      - two:    "Offer: 123 Test & 246 Test W"
      - three:  "Offer: 123 Test, 246 Test W, & 369 Test E"

    More than three properties would produce an unusable subject, so it
    collapses to the contract count instead:
      - "Offers: 8 contracts" (a joint contract covering two homes counts once)

    `property_count` and `contract_count` are supplied by the send path from the
    current contract groups; the street-list fallback keeps direct helper calls
    (and the pre-generation single-PDF path) working.
    """
    cleaned = [s for s in (streets or []) if s]
    properties = property_count if property_count is not None else len(cleaned)
    if properties > 3 and contract_count is not None:
        noun = "contract" if contract_count == 1 else "contracts"
        return f"Offers: {contract_count} {noun}"
    if not cleaned:
        return "Offer: Property"
    if len(cleaned) == 1:
        return f"Offer: {cleaned[0]}"
    if len(cleaned) == 2:
        return f"Offer: {cleaned[0]} & {cleaned[1]}"
    return f"Offer: {', '.join(cleaned[:-1])}, & {cleaned[-1]}"


def _contract_key(lead_ids: list[str], property_address: Optional[str] = None) -> str:
    """
    Stable version-group key for one contract.

    A single listing keeps its raw lead id (so existing rows keep their group),
    a joint contract uses the order-independent sorted id pair, and a manual
    entry gets a deterministic hash of its address.
    """
    ids = sorted({(lead or "").strip() for lead in lead_ids if (lead or "").strip()})
    if ids:
        return "|".join(ids)
    token = (property_address or "manual").strip()
    return "manual:" + hashlib.sha256(token.encode("utf-8")).hexdigest()[:16]


# ── Persisted contract render options ────────────────────────────────────────
# The contract-language modifiers live on ContractTermsOptionsMixin and are
# rendered by the offer pipeline; they are stored beside each generated PDF so a
# later official-envelope dispatch reproduces the draft the agent received.
CONTRACT_OPTION_KEYS = (
    "include_emd",
    "buyer_pays_agent_fees",
    "include_included_items",
    "seller_belongings_days",
)

# Deal-mode economics from CreativeTermsMixin / NovationTermsMixin /
# SubjectToTermsMixin, stored separately from the contract-language options.
DEAL_TERM_KEYS = (
    "creative_deal",
    "down_payment",
    "amortization_period",
    "interest_rate",
    "balloon",
    "novation_deal",
    "seller_net",
    "flip_days",
    "subto_deal",
    "cash_to_seller",
    "loan_balance",
    "existing_interest_rate",
    "monthly_payment",
    "arrears_amount",
    "loan_servicer",
    "loan_number",
)

DEFAULT_CONTRACT_OPTIONS = {
    "include_emd": True,
    "buyer_pays_agent_fees": True,
    "include_included_items": True,
    "seller_belongings_days": None,
}


def _contract_options_from_terms(terms: dict) -> dict:
    """Extract the contract-language modifiers from a generate request."""
    return {key: terms.get(key) for key in CONTRACT_OPTION_KEYS}


def _deal_terms_from_terms(terms: dict) -> dict:
    """Extract the deal-mode economics from a generate request.

    Omit unset keys rather than storing None: booleans like `subto_deal` are
    not Optional on the offer request models, and their own defaults (False)
    are exactly the historical behavior.
    """
    return {
        key: terms.get(key)
        for key in DEAL_TERM_KEYS
        if terms.get(key) is not None
    }


def _parse_contract_options(raw: Optional[str]) -> dict:
    """
    Decode contract_options_json, defaulting missing/legacy values to the
    historical wording (all modifiers on, belongings days omitted -> 30).
    """
    options = dict(DEFAULT_CONTRACT_OPTIONS)
    if not raw:
        return options
    try:
        stored = json.loads(raw)
    except (TypeError, ValueError):
        return options
    if not isinstance(stored, dict):
        return options
    for key in ("include_emd", "buyer_pays_agent_fees", "include_included_items"):
        if isinstance(stored.get(key), bool):
            options[key] = stored[key]
    days = stored.get("seller_belongings_days")
    if isinstance(days, int) and not isinstance(days, bool) and 1 <= days <= 365:
        options["seller_belongings_days"] = days
    return options


def _parse_deal_terms(raw: Optional[str]) -> dict:
    """Decode render_terms_json, returning {} for legacy/unparsable rows."""
    if not raw:
        return {}
    try:
        stored = json.loads(raw)
    except (TypeError, ValueError):
        return {}
    if not isinstance(stored, dict):
        return {}
    return {
        key: stored.get(key)
        for key in DEAL_TERM_KEYS
        if key in stored and stored.get(key) is not None
    }


def _render_email_html(inner_html: str, footer_html: str) -> str:
    """
    Wrap the message + footer in a light branded HTML shell so marketing email
    reads as a real, formatted message. Inline styles only (transactional email
    clients strip <style> blocks) and table-based layout so the 600px card
    survives Outlook.
    """
    return (
        '<!DOCTYPE html><html><body style="margin:0;padding:0;background-color:#f3f4f6;">'
        '<table role="presentation" width="100%" cellpadding="0" cellspacing="0" border="0" '
        'style="background-color:#f3f4f6;padding:24px 12px;"><tr><td align="center">'
        '<table role="presentation" width="600" cellpadding="0" cellspacing="0" border="0" '
        'style="width:600px;max-width:100%;background-color:#ffffff;border-radius:10px;'
        'border:1px solid #e5e7eb;font-family:Arial,Helvetica,sans-serif;color:#111827;">'
        '<tr><td style="padding:20px 28px;border-bottom:1px solid #e5e7eb;">'
        '<span style="font-size:18px;font-weight:700;letter-spacing:-0.2px;">'
        "Driven By Assets</span></td></tr>"
        '<tr><td style="padding:24px 28px;font-size:15px;line-height:1.6;color:#111827;">'
        f"{inner_html}</td></tr>"
        '<tr><td style="padding:16px 28px 22px;border-top:1px solid #e5e7eb;'
        'font-size:12px;line-height:1.5;color:#6b7280;">'
        f"{footer_html}</td></tr>"
        "</table></td></tr></table></body></html>"
    )


def _parse_params(raw: Any) -> Optional[dict]:
    if not raw:
        return None
    if isinstance(raw, dict):
        return raw
    try:
        parsed = json.loads(raw)
        return parsed if isinstance(parsed, dict) else None
    except (TypeError, ValueError):
        return None


class MarketingService:
    def __init__(
        self,
        db: asyncpg.Connection,
        background_tasks: Optional[BackgroundTasks] = None,
    ):
        self.db = db
        self.background_tasks = background_tasks

    # ==========================================================================
    # ENTRY CRUD
    # ==========================================================================

    def _row_to_entry(self, row: Any) -> dict:
        entry = dict(row)
        entry["params"] = _parse_params(entry.get("params_json"))
        entry["has_document"] = bool(entry.get("document_storage_key"))
        # Never expose legacy generated placeholders through the API.
        if is_synthetic_placeholder_email(entry.get("agent_email")):
            entry["agent_email"] = None
        return entry

    async def create_entry(
        self,
        kind: str,
        organization_id: Optional[str] = None,
        created_by: Optional[str] = None,
        title: Optional[str] = None,
        lead_id: Optional[str] = None,
        agent_id: Optional[str] = None,
        market_city: Optional[str] = None,
        market_state: Optional[str] = None,
        market_id: Optional[str] = None,
        offer_type: Optional[str] = None,
        params: Optional[dict] = None,
        status: str = "active",
    ) -> Optional[dict]:
        """
        Insert a marketing entry. The title is derived from the linked lead
        address / agent name when omitted. Returns the created entry.
        """
        if kind not in ("buyer_broadcast", "agent_offer"):
            raise MarketingValidationError("Unknown entry kind.")
        if kind == "agent_offer" and not agent_id:
            raise MarketingValidationError("Agent offers require an agent.")

        derived_title = (title or "").strip() or None
        if derived_title is None:
            derived_title = await self._derive_title(kind, lead_id, agent_id)

        entry_id = str(uuid.uuid4())
        now = _now()
        params_json = json.dumps(params) if params else None

        await self.db.execute(
            """
            INSERT INTO marketing_entries (
                id, organization_id, kind, title, lead_id, agent_id,
                market_city, market_state, market_id, offer_type, params_json,
                status, created_by, created_at, updated_at
            ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $14)
            """,
            entry_id, organization_id, kind, derived_title, lead_id, agent_id,
            market_city, market_state, market_id, offer_type, params_json,
            status, created_by, now,
        )
        return await self.get_entry(entry_id, organization_id=organization_id)

    async def _derive_title(
        self, kind: str, lead_id: Optional[str], agent_id: Optional[str]
    ) -> Optional[str]:
        if lead_id:
            row = await self.db.fetchrow(
                "SELECT address FROM leads WHERE id = $1 AND deleted_at IS NULL",
                lead_id,
            )
            if row and row.get("address"):
                return row["address"]
        if kind == "agent_offer" and agent_id:
            row = await self.db.fetchrow(
                "SELECT full_name FROM agents WHERE id = $1 AND deleted_at IS NULL",
                agent_id,
            )
            if row and row.get("full_name"):
                return f"Offer — {row['full_name']}"
        return "Marketing entry"

    async def get_entry(
        self, entry_id: str, organization_id: Optional[str] = None
    ) -> Optional[dict]:
        """Fetch one non-deleted entry with joined lead/agent context."""
        params: list = [entry_id]
        org_clause = ""
        if organization_id:
            org_clause = " AND (e.organization_id IS NULL OR e.organization_id = $2)"
            params.append(organization_id)
        row = await self.db.fetchrow(
            f"""
            SELECT e.*, l.address AS lead_address,
                   a.full_name AS agent_name, a.email AS agent_email
            FROM marketing_entries e
            LEFT JOIN leads l ON l.id = e.lead_id
            LEFT JOIN agents a ON a.id = e.agent_id
            WHERE e.id = $1 AND e.deleted_at IS NULL{org_clause}
            """,
            *params,
        )
        if row is None:
            return None
        return self._row_to_entry(row)

    async def list_entries(
        self,
        page: int = 1,
        per_page: int = 50,
        organization_id: Optional[str] = None,
        kind: Optional[str] = None,
        status: Optional[str] = None,
        search: Optional[str] = None,
    ) -> tuple[list[dict], int]:
        """Paginated entries with optional kind/status/search filters."""
        per_page = min(max(1, per_page), 100)
        offset = (page - 1) * per_page

        where_clauses = ["e.deleted_at IS NULL"]
        params: list = []
        param_idx = 1
        if organization_id:
            where_clauses.append(
                f"(e.organization_id IS NULL OR e.organization_id = ${param_idx})"
            )
            params.append(organization_id)
            param_idx += 1
        if kind:
            where_clauses.append(f"e.kind = ${param_idx}")
            params.append(kind)
            param_idx += 1
        if status:
            where_clauses.append(f"e.status = ${param_idx}")
            params.append(status)
            param_idx += 1
        if search:
            where_clauses.append(
                f"(e.title ILIKE ${param_idx} OR e.market_city ILIKE ${param_idx} "
                f"OR l.address ILIKE ${param_idx} OR a.full_name ILIKE ${param_idx})"
            )
            params.append(f"%{search}%")
            param_idx += 1

        where_sql = " AND ".join(where_clauses)
        total = await self.db.fetchval(
            f"""
            SELECT COUNT(*) FROM marketing_entries e
            LEFT JOIN leads l ON l.id = e.lead_id
            LEFT JOIN agents a ON a.id = e.agent_id
            WHERE {where_sql}
            """,
            *params,
        )

        page_params = list(params) + [per_page, offset]
        rows = await self.db.fetch(
            f"""
            SELECT e.*, l.address AS lead_address,
                   a.full_name AS agent_name, a.email AS agent_email
            FROM marketing_entries e
            LEFT JOIN leads l ON l.id = e.lead_id
            LEFT JOIN agents a ON a.id = e.agent_id
            WHERE {where_sql}
            ORDER BY e.created_at DESC
            LIMIT ${param_idx} OFFSET ${param_idx + 1}
            """,
            *page_params,
        )
        entries = [self._row_to_entry(r) for r in rows]

        # Coverage: compute the matched-buyer count once per distinct market.
        coverage: dict[tuple, int] = {}
        for entry in entries:
            if entry.get("kind") != "buyer_broadcast" or not entry.get("market_state"):
                entry["buyer_count"] = None
                continue
            key = (entry.get("market_city"), entry.get("market_state"))
            if key not in coverage:
                buyers = await self.match_buyers_for_market(
                    entry.get("market_city"), entry.get("market_state"),
                    organization_id=organization_id,
                )
                coverage[key] = len(buyers)
            entry["buyer_count"] = coverage[key]

        return entries, total or 0

    async def update_entry(
        self,
        entry_id: str,
        fields: dict,
        organization_id: Optional[str] = None,
    ) -> Optional[dict]:
        """Apply a partial update (clear-vs-ignore semantics from the router)."""
        entry = await self.get_entry(entry_id, organization_id=organization_id)
        if entry is None:
            return None

        now = _now()
        set_clauses: list[str] = []
        params: list = []
        param_idx = 1

        for key in (
            "title", "lead_id", "agent_id", "market_city", "market_state",
            "market_id", "offer_type", "status",
        ):
            if key in fields:
                set_clauses.append(f"{key} = ${param_idx}")
                params.append(fields[key])
                param_idx += 1
        if "params" in fields:
            set_clauses.append(f"params_json = ${param_idx}")
            params.append(json.dumps(fields["params"]) if fields["params"] else None)
            param_idx += 1

        if not set_clauses:
            return entry

        set_clauses.append(f"updated_at = ${param_idx}")
        params.append(now)
        param_idx += 1

        params.append(entry_id)
        id_idx = param_idx
        param_idx += 1

        org_clause = ""
        if organization_id:
            org_clause = f" AND (organization_id IS NULL OR organization_id = ${param_idx})"
            params.append(organization_id)

        status = await self.db.execute(
            f"""
            UPDATE marketing_entries
            SET {', '.join(set_clauses)}
            WHERE id = ${id_idx} AND deleted_at IS NULL{org_clause}
            """,
            *params,
        )
        if int(status.split()[-1]) == 0:
            return None
        return await self.get_entry(entry_id, organization_id=organization_id)

    async def soft_delete_entry(
        self, entry_id: str, organization_id: Optional[str] = None
    ) -> bool:
        """Soft-delete an entry (never hard-delete)."""
        now = _now()
        if organization_id:
            status = await self.db.execute(
                """
                UPDATE marketing_entries
                SET deleted_at = $1, updated_at = $1
                WHERE id = $2 AND deleted_at IS NULL
                  AND (organization_id IS NULL OR organization_id = $3)
                """,
                now, entry_id, organization_id,
            )
        else:
            status = await self.db.execute(
                """
                UPDATE marketing_entries
                SET deleted_at = $1, updated_at = $1
                WHERE id = $2 AND deleted_at IS NULL
                """,
                now, entry_id,
            )
        return int(status.split()[-1]) > 0

    # ==========================================================================
    # DOCUMENT (uploaded flier / offer PDF)
    # ==========================================================================

    async def store_document(
        self,
        entry_id: str,
        filename: str,
        content_type: Optional[str],
        data: bytes,
        organization_id: Optional[str] = None,
    ) -> Optional[dict]:
        """
        Upload the entry's PDF to R2 and stamp its storage key. Validated as a
        real PDF (magic bytes) and capped at 20 MB. Returns the updated entry.
        """
        entry = await self.get_entry(entry_id, organization_id=organization_id)
        if entry is None:
            return None
        if not data:
            raise MarketingValidationError("The uploaded file is empty.")
        if len(data) > 20 * 1024 * 1024:
            raise MarketingValidationError("The uploaded file exceeds the 20 MB limit.")
        if not data.startswith(b"%PDF"):
            raise MarketingValidationError("Only PDF files can be uploaded.")

        safe_name = (filename or "document.pdf").replace("/", "_").replace("\\", "_")
        if not safe_name.lower().endswith(".pdf"):
            safe_name = f"{safe_name}.pdf"
        key = f"organizations/{organization_id or 'shared'}/marketing/{entry_id}/{safe_name}"

        from core.storage import get_storage

        await get_storage().put_object(key, data, content_type="application/pdf")

        now = _now()
        await self.db.execute(
            """
            UPDATE marketing_entries
            SET document_storage_key = $1, document_filename = $2, updated_at = $3
            WHERE id = $4 AND deleted_at IS NULL
            """,
            key, safe_name, now, entry_id,
        )
        return await self.get_entry(entry_id, organization_id=organization_id)

    async def get_entry_document(
        self, entry_id: str, organization_id: Optional[str] = None
    ) -> Optional[tuple[bytes, str]]:
        """Return (pdf_bytes, filename) for an entry's uploaded PDF, or None."""
        entry = await self.get_entry(entry_id, organization_id=organization_id)
        if entry is None or not entry.get("document_storage_key"):
            return None
        from core.storage import get_storage

        data = await get_storage().get_object(entry["document_storage_key"])
        filename = entry.get("document_filename") or "document.pdf"
        return data, filename

    # ==========================================================================
    # GENERATED CONTRACT DOCUMENTS (marketing_entry_documents, versioned)
    #
    # An agent offer's contract PDFs are generated per listing, persisted to R2,
    # and versioned: regenerating a listing creates the next version and makes
    # it current; revert flips the current flag back to an earlier version. The
    # send attaches every listing's current version (see _build_send_attachments).
    # ==========================================================================

    async def list_entry_documents(
        self, entry_id: str, organization_id: Optional[str] = None
    ) -> Optional[list[dict]]:
        """
        Every non-deleted generated/attached contract for an entry (newest
        version first per listing, listing address joined). Returns None when
        the entry does not exist or is out of scope so the router can 404.
        """
        entry = await self.get_entry(entry_id, organization_id=organization_id)
        if entry is None:
            return None
        rows = await self.db.fetch(
            """
            SELECT d.id, d.entry_id, d.lead_id, d.contract_key, d.version,
                   d.is_current, d.filename, d.title, d.source, d.created_by,
                   d.created_at, d.updated_at, l.address AS lead_address,
                   d.contract_options_json, d.render_terms_json,
                   d.purchase_price_cents, d.custom_html
            FROM marketing_entry_documents d
            LEFT JOIN leads l ON l.id = d.lead_id
            WHERE d.entry_id = $1 AND d.deleted_at IS NULL
            ORDER BY d.contract_key, d.version DESC
            """,
            entry_id,
        )
        links = await self.db.fetch(
            """
            SELECT dl.document_id, dl.lead_id, dl.position, l.address
            FROM marketing_entry_document_leads dl
            JOIN marketing_entry_documents d ON d.id = dl.document_id
            LEFT JOIN leads l ON l.id = dl.lead_id
            WHERE d.entry_id = $1 AND d.deleted_at IS NULL
            ORDER BY dl.document_id, dl.position
            """,
            entry_id,
        )
        covered: dict[str, list[dict]] = {}
        for link in links:
            covered.setdefault(link["document_id"], []).append(link)

        documents: list[dict] = []
        for row in rows:
            doc = dict(row)
            doc_links = covered.get(doc["id"], [])
            doc["lead_ids"] = [link["lead_id"] for link in doc_links]
            doc["property_addresses"] = [
                link["address"] for link in doc_links if link.get("address")
            ]
            # Legacy rows may predate the link table; fall back to the primary
            # lead so list responses stay complete for old contracts.
            if not doc["lead_ids"] and doc.get("lead_id"):
                doc["lead_ids"] = [doc["lead_id"]]
            if not doc["property_addresses"] and doc.get("lead_address"):
                doc["property_addresses"] = [doc["lead_address"]]
            # Parsed render inputs: the contract modifiers the operator chose for
            # this version, plus the deal terms and price needed to reproduce the
            # same contract as an official envelope. Legacy rows (NULL columns)
            # fall back to the historical defaults and a NULL price.
            doc["contract_options"] = _parse_contract_options(
                doc.get("contract_options_json")
            )
            doc["render_terms"] = _parse_deal_terms(doc.get("render_terms_json"))
            cents = doc.get("purchase_price_cents")
            doc["purchase_price"] = cents_to_dollars(cents)
            documents.append(doc)
        return documents

    async def _resolve_contract_addresses(
        self, lead_ids: list[str], organization_id: Optional[str]
    ) -> dict[str, str]:
        """
        Map listing id -> address for every property a contract covers, scoped
        to the entry's organization. Missing/out-of-scope ids are simply absent
        from the result so the caller can reject the generation.
        """
        if not lead_ids:
            return {}
        rows = await self.db.fetch(
            """
            SELECT id, address
            FROM leads
            WHERE id = ANY($1::text[]) AND deleted_at IS NULL
              AND ($2::text IS NULL OR organization_id IS NULL OR organization_id = $2)
            """,
            lead_ids, organization_id,
        )
        return {
            row["id"]: row["address"]
            for row in rows
            if row.get("address")
        }

    async def generate_entry_documents(
        self,
        entry_id: str,
        items: list[dict],
        terms: Optional[dict] = None,
        organization_id: Optional[str] = None,
        created_by: Optional[str] = None,
    ) -> Optional[list[dict]]:
        """
        Render and persist one draft contract PDF per listing for an agent
        offer, creating the next version in each (entry, listing) group and
        marking it current.

        Each item is {lead_id, purchase_price, property_address?, custom_html?};
        `terms` carries the shared deal economics (creative/novation/subject-to)
        validated by MarketingContractGenerateRequest. Returns the created rows,
        or None when the entry is missing/out of scope.
        """
        entry = await self.get_entry(entry_id, organization_id=organization_id)
        if entry is None:
            return None
        if entry.get("kind") != "agent_offer":
            raise MarketingValidationError("Contracts can only be generated for agent offers.")

        terms = terms or {}
        contract_options = _contract_options_from_terms(terms)
        deal_terms = _deal_terms_from_terms(terms)
        contract_options_json = json.dumps(contract_options, sort_keys=True)
        render_terms_json = json.dumps(deal_terms, sort_keys=True)
        entry_org = entry.get("organization_id") or organization_id
        now = _now()
        created: list[dict] = []
        first_key: Optional[str] = None
        first_name: Optional[str] = None

        # Normalize each item into one contract group: one listing (single
        # offer) or several (joint purchase), with one combined asking price.
        # Legacy `lead_id` input is folded into `lead_ids` so older clients keep
        # generating single-listing contracts.
        normalized: list[dict] = []
        all_lead_ids: list[str] = []
        for item in items:
            lead_ids: list[str] = []
            for raw in [*(item.get("lead_ids") or []), item.get("lead_id")]:
                token = str(raw).strip() if raw else ""
                if token and token not in lead_ids:
                    lead_ids.append(token)
            for lead_id in lead_ids:
                if lead_id not in all_lead_ids:
                    all_lead_ids.append(lead_id)
            normalized.append({
                **item,
                "lead_ids": lead_ids,
                "lead_id": lead_ids[0] if lead_ids else None,
            })

        address_by_lead = await self._resolve_contract_addresses(all_lead_ids, entry_org)
        missing = [lead_id for lead_id in all_lead_ids if lead_id not in address_by_lead]
        if missing:
            raise MarketingValidationError("One or more selected listings were not found.")

        for item in normalized:
            addresses = [
                address_by_lead[lead_id]
                for lead_id in item["lead_ids"]
                if address_by_lead.get(lead_id)
            ]
            if item["lead_ids"] and len(addresses) != len(item["lead_ids"]):
                raise MarketingValidationError(
                    "Every property in a joint contract needs a street address."
                )
            if not item["lead_ids"]:
                manual = (item.get("property_address") or "").strip()
                addresses = [manual] if manual else []
            item["property_addresses"] = addresses
            item["property_address"] = item.get("property_address") or (
                addresses[0] if addresses else None
            )
            item["contract_key"] = _contract_key(
                item["lead_ids"], item.get("property_address")
            )

        contract_keys = list(dict.fromkeys(item["contract_key"] for item in normalized))

        # One grouped version lookup for every contract key in this batch.
        # A joint contract's key is its sorted listing ids, so regenerating the
        # same group bumps V2 for the single PDF that covers all its properties.
        max_rows = await self.db.fetch(
            """
            SELECT contract_key, MAX(version) AS max_version
            FROM marketing_entry_documents
            WHERE entry_id = $1 AND deleted_at IS NULL
              AND contract_key = ANY($2::text[])
            GROUP BY contract_key
            """,
            entry_id, contract_keys,
        )
        version_ceiling: dict[str, int] = {
            r["contract_key"]: int(r["max_version"] or 0) for r in max_rows
        }

        # Demote every affected contract's current version in ONE UPDATE so the
        # partial unique index (one current per entry+contract) holds when the
        # new rows land.
        await self.db.execute(
            """
            UPDATE marketing_entry_documents
            SET is_current = 0, updated_at = $1
            WHERE entry_id = $2 AND deleted_at IS NULL AND is_current = 1
              AND contract_key = ANY($3::text[])
            """,
            now, entry_id, contract_keys,
        )

        from core.storage import get_storage

        insert_params: list[tuple] = []
        link_params: list[tuple] = []
        for item in normalized:
            lead_id = item["lead_id"]
            pdf_bytes, filename = await self._render_listing_pdf(
                entry, item, terms, organization_id
            )
            # Monotonic per-contract version: existing ceiling + 1, bumped again
            # if the same contract key appears twice in one request.
            version = version_ceiling.get(item["contract_key"], 0) + 1
            version_ceiling[item["contract_key"]] = version

            safe_name = (filename or "contract.pdf").replace("/", "_").replace("\\", "_")
            if not safe_name.lower().endswith(".pdf"):
                safe_name = f"{safe_name}.pdf"
            key = (
                f"organizations/{entry_org or 'shared'}/marketing/{entry_id}"
                f"/documents/{lead_id or 'manual'}/v{version}_{safe_name}"
            )

            await get_storage().put_object(key, pdf_bytes, content_type="application/pdf")

            doc_id = str(uuid.uuid4())
            title = entry.get("title")
            price_cents = dollars_to_cents(item.get("purchase_price"))
            purchase_price_cents = int(price_cents) if price_cents is not None else None
            insert_params.append((
                doc_id, entry_id, lead_id, item["contract_key"], version, key,
                safe_name, title, created_by, now,
                contract_options_json, render_terms_json, purchase_price_cents,
                item.get("custom_html"),
            ))
            for position, covered_id in enumerate(item["lead_ids"]):
                link_params.append((doc_id, covered_id, position))
            created.append({
                "id": doc_id, "entry_id": entry_id, "lead_id": lead_id,
                "lead_ids": list(item["lead_ids"]),
                "property_addresses": list(item["property_addresses"]),
                "contract_key": item["contract_key"],
                "version": version, "is_current": 1, "filename": safe_name,
                "title": title, "source": "generated", "created_by": created_by,
                "created_at": now, "updated_at": now,
                "contract_options": dict(contract_options),
                "render_terms": dict(deal_terms),
                "purchase_price": cents_to_dollars(purchase_price_cents),
                "custom_html": item.get("custom_html"),
            })
            if first_key is None:
                first_key, first_name = key, safe_name

        if insert_params:
            await self.db.executemany(
                """
                INSERT INTO marketing_entry_documents (
                    id, entry_id, lead_id, contract_key, version, is_current,
                    pdf_storage_key, filename, title, source, created_by,
                    created_at, updated_at, contract_options_json,
                    render_terms_json, purchase_price_cents, custom_html
                ) VALUES ($1,$2,$3,$4,$5,1,$6,$7,$8,'generated',$9,$10,$10,
                          $11,$12,$13,$14)
                """,
                insert_params,
            )
        if link_params:
            await self.db.executemany(
                """
                INSERT INTO marketing_entry_document_leads (
                    document_id, lead_id, position
                ) VALUES ($1,$2,$3)
                ON CONFLICT DO NOTHING
                """,
                link_params,
            )

        # Keep the entry's legacy document pointer in sync so `has_document`
        # stays true and the pre-generation upload/download surface still works.
        if first_key:
            await self.db.execute(
                """
                UPDATE marketing_entries
                SET document_storage_key = $1, document_filename = $2, updated_at = $3
                WHERE id = $4 AND deleted_at IS NULL
                """,
                first_key, first_name, now, entry_id,
            )

        return await self.list_entry_documents(entry_id, organization_id=organization_id)

    async def _render_listing_pdf(
        self, entry: dict, item: dict, terms: dict, organization_id: Optional[str]
    ) -> tuple[bytes, str]:
        """
        Render one draft (token-free) contract PDF for a listing using the
        shared offer render pipeline (OfferService.preview_offer, preview_mode
        'draft'). Isolated so tests can stub the WeasyPrint render.
        """
        from documenso.schemas import PreviewOfferRequest
        from documenso.service import OfferError, OfferService

        req = PreviewOfferRequest(
            prospect_or_lead_id=item.get("lead_id") or None,
            dialer_source="agents",
            purchase_price=item.get("purchase_price"),
            property_address=item.get("property_address"),
            property_addresses=(
                item.get("property_addresses")
                if len(item.get("property_addresses") or []) > 1
                else None
            ),
            custom_html=item.get("custom_html"),
            agent_name=entry.get("agent_name"),
            agent_email=entry.get("agent_email"),
            preview_mode="draft",
            # Marketing drafts never print a Seller: the listing is agent-owned,
            # so the lead owner_name is the agent and must not fill that slot.
            blank_seller=True,
            **terms,
        )
        try:
            result = await OfferService(self.db).preview_offer(
                req, organization_id=organization_id
            )
        except OfferError as exc:
            raise MarketingValidationError(exc.detail)
        return result["pdf_bytes"], result["filename"]

    async def get_entry_document_bytes(
        self, entry_id: str, document_id: str, organization_id: Optional[str] = None
    ) -> Optional[tuple[bytes, str]]:
        """
        (pdf_bytes, filename) for one generated document, or None when it does
        not exist for the entry (or the entry is out of scope).
        """
        entry = await self.get_entry(entry_id, organization_id=organization_id)
        if entry is None:
            return None
        row = await self.db.fetchrow(
            """
            SELECT id, filename, pdf_storage_key
            FROM marketing_entry_documents
            WHERE id = $1 AND entry_id = $2 AND deleted_at IS NULL
            """,
            document_id, entry_id,
        )
        if row is None:
            return None
        from core.storage import get_storage

        data = await get_storage().get_object(row["pdf_storage_key"])
        return data, (row.get("filename") or "contract.pdf")

    async def set_current_entry_document(
        self, entry_id: str, document_id: str, organization_id: Optional[str] = None
    ) -> Optional[list[dict]]:
        """
        Revert a listing to a previous version: mark the chosen document current
        and demote its siblings in the same (entry, listing) group. Returns the
        updated document list, or None when the entry/document does not exist.
        """
        entry = await self.get_entry(entry_id, organization_id=organization_id)
        if entry is None:
            return None
        target = await self.db.fetchrow(
            """
            SELECT id, lead_id, contract_key, pdf_storage_key, filename
            FROM marketing_entry_documents
            WHERE id = $1 AND entry_id = $2 AND deleted_at IS NULL
            """,
            document_id, entry_id,
        )
        if target is None:
            return None
        now = _now()
        await self.db.execute(
            """
            UPDATE marketing_entry_documents
            SET is_current = 0, updated_at = $1
            WHERE entry_id = $2 AND contract_key = $3
              AND is_current = 1 AND deleted_at IS NULL
            """,
            now, entry_id, target["contract_key"],
        )
        await self.db.execute(
            """
            UPDATE marketing_entry_documents
            SET is_current = 1, updated_at = $1
            WHERE id = $2 AND entry_id = $3 AND deleted_at IS NULL
            """,
            now, document_id, entry_id,
        )
        # Re-point the entry's legacy document pointer at the reverted file.
        await self.db.execute(
            """
            UPDATE marketing_entries
            SET document_storage_key = $1, document_filename = $2, updated_at = $3
            WHERE id = $4 AND deleted_at IS NULL
            """,
            target["pdf_storage_key"], target.get("filename"), now, entry_id,
        )
        return await self.list_entry_documents(entry_id, organization_id=organization_id)

    async def send_entry_document_envelope(
        self,
        entry_id: str,
        document_id: str,
        payload: Any,
        organization_id: Optional[str] = None,
        operator_id: Optional[str] = None,
    ) -> Optional[dict]:
        """
        Dispatch an official Documenso envelope for one generated agent-offer
        contract, reusing the exact price, deal terms and contract-language
        modifiers that produced the draft.

        The marketing draft PDF is token-free and therefore cannot be promoted
        to a signature envelope; the same render inputs are replayed through
        OfferService.send_offer, which renders the token-bearing contract and
        dispatches the envelope. The caller supplies the seller identity (the
        marketing draft intentionally leaves the Seller line blank for
        agent-owned listings) and whether the listing agent must sign.

        Returns None when the entry/document does not exist so the router can
        404; raises MarketingValidationError for a non-current version, a
        legacy document without a stored price/options, or a render failure.
        """
        entry = await self.get_entry(entry_id, organization_id=organization_id)
        if entry is None:
            return None
        if entry.get("kind") != "agent_offer":
            raise MarketingValidationError(
                "Official envelopes can only be sent for agent-offer contracts."
            )

        docs = await self.list_entry_documents(
            entry_id, organization_id=organization_id
        )
        document = next((d for d in (docs or []) if d["id"] == document_id), None)
        if document is None:
            return None
        if not document.get("is_current"):
            raise MarketingValidationError(
                "Only the current contract version can be sent. Revert to this "
                "version first if it is the one the agent received."
            )
        cents = document.get("purchase_price_cents")
        if cents is None:
            raise MarketingValidationError(
                "This contract predates stored contract options. Regenerate it "
                "before sending an official envelope."
            )

        addresses = [a for a in (document.get("property_addresses") or []) if a]
        terms = _parse_deal_terms(document.get("render_terms_json"))
        options = _parse_contract_options(document.get("contract_options_json"))

        from documenso.schemas import SendOfferRequest
        from documenso.service import OfferError, OfferService

        try:
            send_req = SendOfferRequest(
                prospect_or_lead_id=document.get("lead_id"),
                dialer_source="agents",
                purchase_price=cents_to_dollars(cents),
                seller_name=payload.seller_name,
                seller_email=payload.seller_email,
                agent_name=entry.get("agent_name"),
                agent_email=entry.get("agent_email"),
                require_agent_signature=payload.require_agent_signature,
                property_address=addresses[0] if addresses else None,
                property_addresses=addresses if len(addresses) > 1 else None,
                custom_html=document.get("custom_html"),
                **terms,
                **options,
            )
        except ValidationError:
            raise MarketingValidationError(
                "The stored contract terms are incomplete. Regenerate this "
                "contract before sending an official envelope."
            ) from None

        try:
            result = await OfferService(self.db).send_offer(
                send_req,
                organization_id=organization_id,
                operator_id=operator_id,
            )
        except OfferError as exc:
            raise MarketingValidationError(exc.detail)

        return {
            "status": result.get("status", "success"),
            "entry_id": entry_id,
            "marketing_document_id": document_id,
            "document_id": result.get("document_id", ""),
            "mock": bool(result.get("mock")),
            "contract_type": result.get("contract_type"),
        }

    async def _resolve_send_documents(
        self,
        entry_id: str,
        document_ids: Optional[list[str]],
        organization_id: Optional[str],
    ) -> Optional[list[str]]:
        """
        Validate and normalize the operator's contract selection.

        `None` means "all current contracts" (legacy behavior). An explicit list
        must be non-empty and contain only this entry's current, non-deleted
        versions; otherwise the send would silently omit a contract or attach a
        superseded draft. Returned ids follow the document list's current order.
        """
        if document_ids is None:
            return None
        selected = {str(doc_id) for doc_id in document_ids if doc_id}
        if not selected:
            raise MarketingValidationError("Select at least one contract to send.")
        docs = await self.list_entry_documents(entry_id, organization_id=organization_id) or []
        current = [doc for doc in docs if doc.get("is_current")]
        current_ids = {doc["id"] for doc in current}
        if selected - current_ids:
            raise MarketingValidationError(
                "One or more selected contracts are no longer current. Refresh and choose again."
            )
        return [doc["id"] for doc in current if doc["id"] in selected]

    async def _build_send_attachments(
        self, entry: dict, document_ids: Optional[list[str]] = None
    ) -> Optional[list[dict]]:
        """
        Build the Resend attachments list for one entry's send.

        When the entry has generated contract documents, the selected current
        versions are attached (all current versions when `document_ids` is
        omitted), stopping before the combined raw size crosses Resend's 25 MB
        ceiling (files that would overflow are logged and skipped). Otherwise
        the legacy single uploaded PDF is attached when present. Returns None
        when there is nothing to attach.

        Buyer broadcasts (kind='buyer_broadcast') NEVER attach generated
        marketing_entry_documents (agent contracts/purchase agreements): a
        general buyer blast only carries the explicitly uploaded buyer-facing
        flier (`document_storage_key`). This keeps original/contract documents
        restricted by default in the Marketing distribution path as well.
        """
        from core.storage import get_storage
        from resend.service import ResendService

        if entry.get("kind") == "buyer_broadcast":
            if entry.get("document_storage_key"):
                try:
                    pdf_bytes = await get_storage().get_object(entry["document_storage_key"])
                except Exception as exc:  # pragma: no cover - storage failure path
                    logger.error(
                        "Marketing entry %s: buyer flier fetch failed: %s",
                        entry["id"], type(exc).__name__,
                    )
                    return None
                if not pdf_bytes:
                    return None
                return [
                    ResendService.attachment(
                        entry.get("document_filename") or "document.pdf", pdf_bytes
                    )
                ]
            return None

        rows = await self.db.fetch(
            """
            SELECT id, lead_id, pdf_storage_key, filename
            FROM marketing_entry_documents
            WHERE entry_id = $1 AND is_current = 1 AND deleted_at IS NULL
            ORDER BY lead_id NULLS FIRST, created_at ASC
            """,
            entry["id"],
        )
        if document_ids is not None:
            selected = set(document_ids)
            rows = [row for row in rows if row["id"] in selected]
        attachments: list[dict] = []
        total = 0
        if rows or document_ids is not None:
            for row in rows:
                try:
                    data = await get_storage().get_object(row["pdf_storage_key"])
                except Exception as exc:  # pragma: no cover - storage failure path
                    logger.error(
                        "Marketing entry %s: contract fetch failed for %s: %s",
                        entry["id"], row["id"], exc,
                    )
                    continue
                if total + len(data) > RESEND_MAX_ATTACHMENT_BYTES:
                    logger.warning(
                        "Marketing entry %s: skipping %s — attachments would exceed "
                        "the %d-byte Resend limit",
                        entry["id"], row.get("filename"), RESEND_MAX_ATTACHMENT_BYTES,
                    )
                    continue
                total += len(data)
                attachments.append(
                    ResendService.attachment(row.get("filename") or "contract.pdf", data)
                )
            return attachments or None

        if entry.get("document_storage_key"):
            try:
                pdf_bytes = await get_storage().get_object(entry["document_storage_key"])
            except Exception as exc:  # pragma: no cover - storage failure path
                logger.error("Marketing entry %s: PDF fetch failed: %s", entry["id"], exc)
                return None
            if not pdf_bytes:
                return None
            return [
                ResendService.attachment(
                    entry.get("document_filename") or "document.pdf", pdf_bytes
                )
            ]
        return None

    # ==========================================================================
    # MARKET MATCHING + COVERAGE
    # ==========================================================================

    async def match_buyers_for_market(
        self,
        city: Optional[str],
        state: Optional[str],
        organization_id: Optional[str] = None,
    ) -> list[dict]:
        """
        Return every sendable buyer that covers a (city, state) market.

        Mirrors BuyerService.match_buyers_for_lead but keyed on an explicit
        market (the entry's stored market, which may not be in the catalog):
        - nationwide buyers always match
        - a whole-state entry market (city NULL) reaches every buyer in the
          state (city-specific and whole-state buyers alike)
        - a city-specific entry market reaches that city's buyers plus
          whole-state buyers
        - buyers with an email, not do_not_contact, not unsubscribed
        """
        if not state:
            return []
        from markets.geography import (
            buyer_market_match_condition,
            buyer_sendable_condition,
            normalize_city,
            normalize_state,
        )

        normalized_state = normalize_state(state)
        if not normalized_state:
            return []
        normalized_city = normalize_city(city)
        market_condition = buyer_market_match_condition(
            buyer_alias="b",
            market_alias="bm",
            state_param="$1",
            city_param="$2",
            allow_statewide_trigger=True,
        )
        rows = await self.db.fetch(
            f"""
            SELECT DISTINCT b.id, b.full_name, b.email, b.buyer_type,
                   b.is_nationwide, b.organization_id
            FROM buyers b
            LEFT JOIN buyer_markets bm ON bm.buyer_id = b.id
            WHERE {buyer_sendable_condition("b")}
              AND {market_condition}
              AND ($3::TEXT IS NULL OR b.organization_id IS NULL OR b.organization_id = $3)
            ORDER BY b.full_name ASC
            """,
            normalized_state, normalized_city, organization_id,
        )
        return [dict(row) for row in rows]

    async def markets_to_source(
        self, organization_id: Optional[str] = None
    ) -> list[dict]:
        """
        The de-duplicated list of markets targeted by active buyer broadcasts,
        each with the number of buyers already covering it. This is the "which
        markets do I need to farm on Facebook?" view.
        """
        org_clause = ""
        params: list = []
        if organization_id:
            org_clause = " AND (organization_id IS NULL OR organization_id = $1)"
            params.append(organization_id)
        rows = await self.db.fetch(
            f"""
            SELECT market_city, market_state
            FROM marketing_entries
            WHERE kind = 'buyer_broadcast'
              AND status = 'active'
              AND deleted_at IS NULL
              AND market_state IS NOT NULL{org_clause}
            """,
            *params,
        )

        grouped: dict[tuple, int] = {}
        for row in rows:
            key = (row.get("market_city"), row.get("market_state"))
            grouped[key] = grouped.get(key, 0) + 1

        items: list[dict] = []
        for (city, state), count in grouped.items():
            buyers = await self.match_buyers_for_market(
                city, state, organization_id=organization_id
            )
            items.append({
                "market_city": city,
                "market_state": state,
                "entry_count": count,
                "buyer_count": len(buyers),
            })
        items.sort(key=lambda i: (i["market_state"] or "", i["market_city"] or ""))
        return items

    async def list_recipients(
        self,
        entry_id: str,
        organization_id: Optional[str] = None,
    ) -> Optional[list[dict]]:
        """
        Candidate recipients for a buyer broadcast: the matched buyers annotated
        with the last time this entry emailed them (for at-a-glance coverage).
        """
        entry = await self.get_entry(entry_id, organization_id=organization_id)
        if entry is None:
            return None
        if entry.get("kind") != "buyer_broadcast":
            raise MarketingValidationError("This entry is not a buyer broadcast.")

        buyers = await self.match_buyers_for_market(
            entry.get("market_city"), entry.get("market_state"),
            organization_id=organization_id,
        )
        sent = await self.db.fetch(
            """
            SELECT buyer_id, MAX(sent_at) AS last_sent_at
            FROM marketing_sends
            WHERE entry_id = $1 AND buyer_id IS NOT NULL
            GROUP BY buyer_id
            """,
            entry_id,
        )
        last: dict[str, str] = {
            row["buyer_id"]: row.get("last_sent_at") for row in sent if row.get("buyer_id")
        }
        for buyer in buyers:
            buyer["last_sent_at"] = last.get(buyer["id"])
        return buyers

    # ==========================================================================
    # SEND QUEUE
    # ==========================================================================

    async def queue_send(
        self,
        entry_id: str,
        audience: str,
        buyer_ids: Optional[list[str]] = None,
        organization_id: Optional[str] = None,
        background_tasks: Optional[BackgroundTasks] = None,
        document_ids: Optional[list[str]] = None,
    ) -> dict:
        """
        Queue (and dispatch) an entry's send.

        Buyer broadcasts may target specific `buyer_ids` or, when omitted, every
        market-matched buyer (bulk). Agent offers target the entry's agent and
        may attach a subset of the entry's current contract versions via
        `document_ids` (omitted = every current version, preserving the old
        behavior). Rows are written to marketing_sends and the actual dispatch
        runs as a background task. Raises MarketingValidationError when the
        entry lacks an uploaded PDF, the audience does not match its kind, or a
        requested contract is no longer current.
        """
        entry = await self.get_entry(entry_id, organization_id=organization_id)
        if entry is None:
            raise MarketingNotFoundError("Marketing entry not found.")
        if not entry.get("document_storage_key"):
            raise MarketingValidationError("Upload a PDF before sending.")
        if marketing_test_settings()["test_mode"]:
            raise MarketingValidationError(
                "Marketing test mode is enabled — real sends are disabled. Use Send test."
            )

        selected_document_ids: Optional[list[str]] = None
        if audience == "agent":
            selected_document_ids = await self._resolve_send_documents(
                entry_id, document_ids, organization_id
            )
        selected_document_ids_json = (
            json.dumps(selected_document_ids) if selected_document_ids is not None else None
        )

        now = _now()
        entry_org = entry.get("organization_id") or organization_id
        skipped: list[dict[str, str]] = []
        rows_to_insert: list[tuple] = []
        eligibility = CommunicationEligibilityService(self.db)
        campaign_ctx = {
            "status": entry.get("status"),
            "deleted_at": entry.get("deleted_at"),
            "organization_id": entry.get("organization_id"),
        }

        if audience == "buyer":
            if entry.get("kind") != "buyer_broadcast":
                raise MarketingValidationError("This entry is not a buyer broadcast.")
            if buyer_ids:
                buyers = await self._load_buyers_by_ids(buyer_ids, organization_id)
                found = {b["id"] for b in buyers}
                for missing in [b for b in buyer_ids if b not in found]:
                    skipped.append({"email": missing, "reason": "not_found"})
            else:
                buyers = await self.match_buyers_for_market(
                    entry.get("market_city"), entry.get("market_state"),
                    organization_id=organization_id,
                )

            candidates: list[tuple[dict, str]] = []
            for buyer in buyers:
                email = (buyer.get("email") or "").strip()
                if not email:
                    skipped.append({"email": buyer.get("full_name") or buyer["id"], "reason": "no_email"})
                    continue
                if buyer.get("do_not_contact"):
                    skipped.append({"email": email, "reason": "do_not_contact"})
                    continue
                candidates.append((buyer, email))

            # §5 O-3: resolve unsubscribes for the whole batch in ONE query
            # instead of a lookup per recipient, then executemany the inserts.
            unsubscribed = await self._unsubscribed_emails([e for _, e in candidates])
            for buyer, email in candidates:
                if buyer.get("email_subscribed") == 0 or email.lower() in unsubscribed:
                    skipped.append({"email": email, "reason": "unsubscribed"})
                    continue
                decision = await eligibility.evaluate(
                    channel=CHANNEL_EMAIL,
                    purpose=PURPOSE_PROMOTIONAL,
                    organization_id=entry_org,
                    entity_type="buyer",
                    entity_id=buyer["id"],
                    email=email,
                    entity=buyer,
                    campaign=campaign_ctx,
                )
                if not decision.eligible:
                    skipped.append({
                        "email": email,
                        "reason": self._eligibility_skip_reason(decision.reason),
                    })
                    continue
                rows_to_insert.append((
                    str(uuid.uuid4()), entry_id, entry_org, "buyer",
                    buyer["id"], None, email, buyer.get("full_name"),
                    build_unsubscribe_token(email), now, None,
                ))
        elif audience == "agent":
            if entry.get("kind") != "agent_offer":
                raise MarketingValidationError("This entry is not an agent offer.")
            agent = await self._load_agent(entry.get("agent_id"), organization_id)
            if agent is None:
                skipped.append({"email": entry.get("agent_id") or "", "reason": "not_found"})
            else:
                email = (agent.get("email") or "").strip()
                if not email:
                    skipped.append({"email": agent.get("full_name") or agent["id"], "reason": "no_email"})
                elif is_synthetic_placeholder_email(email):
                    skipped.append({"email": email, "reason": "invalid_email"})
                elif agent.get("do_not_contact"):
                    skipped.append({"email": email, "reason": "do_not_contact"})
                elif email.lower() in await self._unsubscribed_emails([email]):
                    skipped.append({"email": email, "reason": "unsubscribed"})
                else:
                    decision = await eligibility.evaluate(
                        channel=CHANNEL_EMAIL,
                        purpose=PURPOSE_PROMOTIONAL,
                        organization_id=entry_org,
                        entity_type="agent",
                        entity_id=agent["id"],
                        email=email,
                        entity=agent,
                        campaign=campaign_ctx,
                    )
                    if not decision.eligible:
                        skipped.append({
                            "email": email,
                            "reason": self._eligibility_skip_reason(decision.reason),
                        })
                    else:
                        rows_to_insert.append((
                            str(uuid.uuid4()), entry_id, entry_org, "agent",
                            None, agent["id"], email, agent.get("full_name"),
                            build_unsubscribe_token(email), now, selected_document_ids_json,
                        ))
        else:
            raise MarketingValidationError("Unknown send audience.")

        if rows_to_insert:
            # asyncpg pipelines the whole batch in one round-trip (§5 O-3).
            await self.db.executemany(
                """
                INSERT INTO marketing_sends (
                    id, entry_id, organization_id, audience, buyer_id, agent_id,
                    recipient_email, recipient_name, unsubscribe_token, created_at,
                    document_ids
                ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)
                """,
                rows_to_insert,
            )

        if rows_to_insert:
            bg = background_tasks or self.background_tasks
            if bg is not None:
                bg.add_task(process_marketing_sends, entry_id)

        return {
            "entry_id": entry_id,
            "audience": audience,
            "queued_count": len(rows_to_insert),
            "skipped_count": len(skipped),
            "suppressed_count": sum(
                1 for item in skipped
                if item.get("reason") in (
                    "do_not_contact", "unsubscribed", "suppressed", "campaign_restricted",
                )
            ),
            "skipped": skipped,
        }

    @staticmethod
    def _eligibility_skip_reason(reason: str) -> str:
        """Map central eligibility reasons onto the marketing skip vocabulary."""
        if reason == REASON_DO_NOT_CONTACT:
            return "do_not_contact"
        if reason in (REASON_UNSUBSCRIBED, REASON_CONSENT_REVOKED):
            return "unsubscribed"
        if reason == REASON_SYNTHETIC_EMAIL:
            return "invalid_email"
        if reason == REASON_BOUNCED:
            return "bounced"
        if reason == "campaign_restricted":
            return "campaign_restricted"
        return "suppressed"

    async def queue_test_send(
        self,
        entry_id: str,
        recipient_email: Optional[str] = None,
        organization_id: Optional[str] = None,
        background_tasks: Optional[BackgroundTasks] = None,
    ) -> dict:
        """
        Send an entry's email to ONE chosen test recipient (the operator's own
        test buyer/agent).

        This is the only dispatcher allowed while test mode is on, and it never
        touches real recipients: a single marketing_sends row flagged is_test is
        written and dispatched. Suppression (do-not-contact / unsubscribe) is
        intentionally bypassed so the operator can always re-test their own
        address.

        Recipient resolution: an explicit `recipient_email` wins; otherwise the
        entry's agent (for offers) or the configured test buyer email is used.
        """
        entry = await self.get_entry(entry_id, organization_id=organization_id)
        if entry is None:
            raise MarketingNotFoundError("Marketing entry not found.")
        if not entry.get("document_storage_key"):
            raise MarketingValidationError("Upload a PDF before sending.")

        is_offer = entry.get("kind") == "agent_offer"
        audience = "agent" if is_offer else "buyer"
        settings = marketing_test_settings()

        recipient = (recipient_email or "").strip()
        if not recipient:
            if is_offer:
                recipient = (entry.get("agent_email") or settings["test_agent_email"] or "").strip()
            else:
                recipient = (settings["test_buyer_email"] or "").strip()
        if not _looks_like_email(recipient):
            raise MarketingValidationError(
                "Enter a valid test recipient email — a test send only emails that one address."
            )
        if is_synthetic_placeholder_email(recipient):
            raise MarketingValidationError(
                "Generated placeholder email addresses cannot receive email — enter a real test recipient."
            )

        name = await self._name_for_email(audience, recipient)
        now = _now()
        await self.db.execute(
            """
            INSERT INTO marketing_sends (
                id, entry_id, organization_id, audience, buyer_id, agent_id,
                recipient_email, recipient_name, unsubscribe_token, is_test, created_at
            ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, 1, $10)
            """,
            str(uuid.uuid4()), entry_id,
            entry.get("organization_id") or organization_id,
            audience, None, None, recipient, name or "Test recipient",
            build_unsubscribe_token(recipient), now,
        )

        bg = background_tasks or self.background_tasks
        if bg is not None:
            bg.add_task(process_marketing_sends, entry_id)

        return {
            "entry_id": entry_id,
            "audience": audience,
            "queued_count": 1,
            "skipped_count": 0,
            "skipped": [],
        }

    async def _name_for_email(self, audience: str, email: str) -> Optional[str]:
        """Look up a buyer/agent display name by email (for the test greeting)."""
        if audience == "agent":
            row = await self.db.fetchrow(
                "SELECT full_name FROM agents WHERE LOWER(email) = LOWER($1) AND deleted_at IS NULL",
                email,
            )
        else:
            row = await self.db.fetchrow(
                "SELECT full_name FROM buyers WHERE LOWER(email) = LOWER($1) AND deleted_at IS NULL",
                email,
            )
        return row.get("full_name") if row else None

    async def _load_buyers_by_ids(
        self, buyer_ids: list[str], organization_id: Optional[str] = None
    ) -> list[dict]:
        if not buyer_ids:
            return []
        org_clause = ""
        params: list = [buyer_ids]
        if organization_id:
            org_clause = " AND (organization_id IS NULL OR organization_id = $2)"
            params.append(organization_id)
        rows = await self.db.fetch(
            f"""
            SELECT id, full_name, email, buyer_type, is_nationwide,
                   COALESCE(do_not_contact, 0) AS do_not_contact,
                   COALESCE(email_subscribed, 1) AS email_subscribed, organization_id
            FROM buyers
            WHERE id = ANY($1::TEXT[]) AND deleted_at IS NULL{org_clause}
            """,
            *params,
        )
        return [dict(row) for row in rows]

    async def _load_agent(
        self, agent_id: Optional[str], organization_id: Optional[str] = None
    ) -> Optional[dict]:
        if not agent_id:
            return None
        org_clause = ""
        params: list = [agent_id]
        if organization_id:
            org_clause = " AND (organization_id IS NULL OR organization_id = $2)"
            params.append(organization_id)
        row = await self.db.fetchrow(
            f"""
            SELECT id, full_name, email, email_status,
                   COALESCE(do_not_contact, 0) AS do_not_contact, organization_id
            FROM agents
            WHERE id = $1 AND deleted_at IS NULL{org_clause}
            """,
            *params,
        )
        return dict(row) if row else None

    async def _is_unsubscribed(self, email: str) -> bool:
        row = await self.db.fetchval(
            "SELECT 1 FROM email_unsubscribes WHERE LOWER(email) = LOWER($1)",
            email,
        )
        return bool(row)

    async def _unsubscribed_emails(self, emails: list[str]) -> set[str]:
        """Lowercased subset of `emails` on the suppression list — ONE query."""
        wanted = [(e or "").strip().lower() for e in emails if e]
        if not wanted:
            return set()
        rows = await self.db.fetch(
            "SELECT LOWER(email) AS email FROM email_unsubscribes "
            "WHERE LOWER(email) = ANY($1::text[])",
            wanted,
        )
        return {r["email"] for r in rows}

    async def record_unsubscribe(self, email: str, reason: Optional[str] = None) -> bool:
        """
        Opt an email out: add it to the CAN-SPAM suppression list AND flip the
        matching buyer's email_subscribed flag to 0 (mirrors the SMS consent
        model — the buyer's data shows Unsubscribed and they are excluded from
        every future email). Idempotent.
        """
        normalized = (email or "").strip().lower()
        if not normalized:
            return False
        now = _now()
        # Compliance unit of work: the suppression row and the buyer's
        # email_subscribed flip must land together (a crash between them would
        # leave a buyer marked subscribed while suppressed from every send).
        async with transaction(self.db) as conn:
            await conn.execute(
                """
                INSERT INTO email_unsubscribes (id, email, reason, created_at)
                VALUES ($1, $2, $3, $4)
                ON CONFLICT (email) DO NOTHING
                """,
                str(uuid.uuid4()), normalized, reason, now,
            )
            await conn.execute(
                """
                UPDATE buyers
                SET email_subscribed = 0, email_status_changed_at = $1, updated_at = $1
                WHERE LOWER(email) = LOWER($2)
                """,
                now, normalized,
            )
        # Central suppression record (global CAN-SPAM scope, marketing-only) so
        # the opt-out survives duplicate buyer records, reimports, and alternate
        # campaign lists. Reason/source/timestamp are retained for audit.
        await CommunicationEligibilityService(self.db).record_suppression(
            channel=CHANNEL_EMAIL,
            address=normalized,
            reason=reason or "email_unsubscribe",
            source="email_unsubscribe",
            scope=SCOPE_MARKETING,
            organization_id=None,
            created_by="public_unsubscribe",
        )
        return True

    async def record_resubscribe(self, email: str) -> bool:
        """
        Re-opt-in an email: drop it from the suppression list AND flip the
        matching buyer's email_subscribed flag back to 1 so they can be emailed
        again. Idempotent.
        """
        normalized = (email or "").strip().lower()
        if not normalized:
            return False
        now = _now()
        await self.db.execute(
            "DELETE FROM email_unsubscribes WHERE LOWER(email) = LOWER($1)",
            normalized,
        )
        await self.db.execute(
            """
            UPDATE buyers
            SET email_subscribed = 1, email_status_changed_at = $1, updated_at = $1
            WHERE LOWER(email) = LOWER($2)
            """,
            now, normalized,
        )
        # Explicit resubscribe is a consent event: revoke active email
        # suppressions (rows preserved for audit) and record the new consent
        # evidence separately from the contact record.
        eligibility = CommunicationEligibilityService(self.db)
        await eligibility.revoke_suppression_by_address(
            address=normalized,
            channels=(CHANNEL_EMAIL,),
            organization_id=None,
            revoked_by="resubscribe",
        )
        await eligibility.record_consent(
            channel=CHANNEL_EMAIL,
            address=normalized,
            status="granted",
            source="resubscribe_link",
            evidence="Public unsubscribe page resubscribe",
            organization_id=None,
            created_by="public_resubscribe",
        )
        return True

    async def get_subscription_status(self, email: str) -> dict:
        """
        Public subscription context for the CRM /unsubscribe page: the email's
        current status, whether it maps to a buyer, the buyer's name, and the
        markets they cover (for the "what you're missing" content).
        """
        normalized = (email or "").strip()
        blank = {
            "email": normalized.lower(),
            "status": "subscribed",
            "is_buyer": False,
            "name": None,
            "markets": [],
        }
        if not normalized:
            return blank
        row = await self.db.fetchrow(
            """
            SELECT id, full_name, COALESCE(email_subscribed, 1) AS email_subscribed
            FROM buyers
            WHERE LOWER(email) = LOWER($1) AND deleted_at IS NULL
            """,
            normalized,
        )
        if row is None:
            unsub = await self._is_unsubscribed(normalized)
            return {**blank, "status": "unsubscribed" if unsub else "subscribed"}
        markets = await self.db.fetch(
            """
            SELECT city, state FROM buyer_markets
            WHERE buyer_id = $1 ORDER BY state ASC, city ASC
            """,
            row["id"],
        )
        return {
            "email": normalized.lower(),
            "status": "subscribed" if row.get("email_subscribed") else "unsubscribed",
            "is_buyer": True,
            "name": row.get("full_name"),
            "markets": [
                {"city": m.get("city"), "state": m.get("state")} for m in markets
            ],
        }

    # ==========================================================================
    # DISPATCH (called by marketing/tasks.py from a fresh connection)
    # ==========================================================================

    async def process_entry_sends(self, entry_id: str) -> dict:
        """
        Send every queued marketing_sends row for an entry.

        Claimed per-row (status queued -> sent/failed) so retries never
        double-send. Email bodies + subjects are built per audience from the
        entry; the entry PDF is fetched once and attached to every send. A
        short inter-send delay provides the bulk rate limit.
        """
        import asyncio

        from resend.service import ResendService

        entry = await self.db.fetchrow(
            "SELECT * FROM marketing_entries WHERE id = $1", entry_id
        )
        if entry is None:
            return {"sent": 0, "failed": 0, "suppressed": 0}
        entry = dict(entry)

        sends = await self.db.fetch(
            """
            SELECT id, audience, recipient_email, recipient_name, unsubscribe_token,
                   document_ids, buyer_id, agent_id, organization_id, is_test
            FROM marketing_sends
            WHERE entry_id = $1 AND status = 'queued'
            ORDER BY created_at ASC
            """,
            entry_id,
        )
        if not sends:
            return {"sent": 0, "failed": 0, "suppressed": 0}

        def selection_key(raw: Optional[str]) -> Optional[tuple[str, ...]]:
            """Parse a send row's JSON selection; None means all current docs."""
            if not raw:
                return None
            try:
                ids = json.loads(raw)
            except (TypeError, ValueError):
                return None
            if not isinstance(ids, list) or not ids:
                return None
            return tuple(str(doc_id) for doc_id in ids)

        # Attachments/subject/lead transitions are per selected contract subset,
        # so build them once per distinct selection and reuse across rows.
        attachment_cache: dict[Optional[tuple[str, ...]], Optional[list[dict]]] = {}
        subject_cache: dict[Optional[tuple[str, ...]], tuple[list[str], int, int]] = {}
        draft_leads_cache: dict[Optional[tuple[str, ...]], list[str]] = {}

        resend = ResendService()
        eligibility = CommunicationEligibilityService(self.db)
        sent = 0
        failed = 0
        suppressed = 0
        now = _now()
        # A claim older than this window is presumed crashed and reclaimable,
        # so a worker that dies mid-dispatch does not strand the row forever.
        stale_cutoff = (datetime.now(timezone.utc) - timedelta(minutes=15)).isoformat()
        for candidate in sends:
            # Atomic claim BEFORE dispatch: the UPDATE is the single point that
            # grants ownership, so two concurrent dispatchers (or a retry after
            # a crash between send and write) can never double-email a row.
            # A status/claim mismatch returns no row -> another worker owns it.
            claimed_row = await self.db.fetchrow(
                """
                UPDATE marketing_sends
                   SET claimed_at = $2
                 WHERE id = $1
                   AND status = 'queued'
                   AND (claimed_at IS NULL OR claimed_at < $3)
                RETURNING id, audience, recipient_email, recipient_name,
                          unsubscribe_token, document_ids, buyer_id, agent_id,
                          organization_id, is_test
                """,
                candidate["id"], now, stale_cutoff,
            )
            if claimed_row is None:
                # Lost the race, or the row already sent/failed.
                continue
            send = dict(claimed_row)
            email = send["recipient_email"]
            audience = send["audience"]
            # Re-evaluate eligibility immediately before dispatch: opt-outs or
            # suppressions recorded after queueing (or even after approval)
            # must take effect before the provider call. Test sends are
            # internal and intentionally bypass marketing suppression.
            is_test = bool(send.get("is_test"))
            entity_id = send.get("buyer_id") if audience == "buyer" else send.get("agent_id")
            decision = await eligibility.evaluate(
                channel=CHANNEL_EMAIL,
                purpose=PURPOSE_INTERNAL if is_test else PURPOSE_PROMOTIONAL,
                organization_id=send.get("organization_id") or entry.get("organization_id"),
                entity_type=audience if audience in ("buyer", "agent") else None,
                entity_id=entity_id,
                email=email,
                campaign=None if is_test else {
                    "status": entry.get("status"),
                    "deleted_at": entry.get("deleted_at"),
                    "organization_id": entry.get("organization_id"),
                },
                is_test=is_test,
            )
            if not decision.eligible:
                suppressed += 1
                await self.db.execute(
                    """
                    UPDATE marketing_sends
                       SET status = 'skipped', error = $2,
                           suppressed_at = $3, suppressed_reason = $4
                     WHERE id = $1
                    """,
                    send["id"],
                    decision.reason,
                    _now(),
                    decision.suppression_reason or decision.reason,
                )
                continue
            key = selection_key(send.get("document_ids"))
            selected_ids = list(key) if key is not None else None
            if key not in subject_cache:
                subject_cache[key] = await self._contract_subject_data(entry, selected_ids)
                attachment_cache[key] = await self._build_send_attachments(entry, selected_ids)
                draft_leads_cache[key] = (
                    await self._current_document_lead_ids(entry["id"], selected_ids)
                    if entry.get("kind") == "agent_offer" else []
                )
            streets, property_count, contract_count = subject_cache[key]
            attachments = attachment_cache[key]
            draft_lead_ids = draft_leads_cache[key]
            subject, html_body = self._build_email(
                entry, audience, send, email, streets, property_count, contract_count
            )
            headers = {
                "List-Unsubscribe": f"<{build_unsubscribe_url(email)}>",
                "List-Unsubscribe-Post": "List-Unsubscribe=One-Click",
            }
            from_email = BUYER_FROM_EMAIL if audience == "buyer" else AGENT_FROM_EMAIL
            from_name = "Driven By Assets" if audience == "buyer" else "Driven By Assets Acquisitions"
            try:
                result = await resend.send_html(
                    to_email=email,
                    subject=subject,
                    html_body=html_body,
                    from_email=from_email,
                    from_name=from_name,
                    reply_to=from_email,
                    attachments=attachments,
                    headers=headers,
                )
                # Preserve provider sandbox/mock hints (is_mock) on the row error
                # column so the UI can badge simulated sends in dev.
                hint = "mock" if result.get("mock") else None
                await self.db.execute(
                    "UPDATE marketing_sends SET status = 'sent', sent_at = $2, error = $3 WHERE id = $1",
                    send["id"], _now(), hint,
                )
                sent += 1
                # A dispatched agent draft is pipeline progress for its listings.
                if audience == "agent" and draft_lead_ids:
                    await self._mark_leads_draft_sent(entry, draft_lead_ids)
            except Exception as exc:
                failed += 1
                await self.db.execute(
                    "UPDATE marketing_sends SET status = 'failed', error = $2 WHERE id = $1",
                    send["id"], str(exc)[:500],
                )
            # Bulk rate limit: throttle between sends.
            await asyncio.sleep(0.2)

        return {"sent": sent, "failed": failed, "suppressed": suppressed}

    async def _current_document_lead_ids(
        self, entry_id: str, document_ids: Optional[list[str]] = None
    ) -> list[str]:
        """
        Distinct listing (lead) ids covered by the entry's current contract
        versions, in creation order. A joint contract contributes every listing
        in its group, not just the primary. Manual-entry items (no lead_id) are
        skipped. When `document_ids` is provided, only the sent subset counts.
        """
        rows = await self.db.fetch(
            """
            SELECT d.id, d.lead_id, dl.lead_id AS covered_lead_id, dl.position
            FROM marketing_entry_documents d
            LEFT JOIN marketing_entry_document_leads dl ON dl.document_id = d.id
            WHERE d.entry_id = $1 AND d.is_current = 1 AND d.deleted_at IS NULL
            ORDER BY d.created_at ASC, dl.position ASC NULLS FIRST
            """,
            entry_id,
        )
        if document_ids is not None:
            selected = set(document_ids)
            rows = [row for row in rows if row["id"] in selected]
        lead_ids: list[str] = []
        for row in rows:
            lead_id = row.get("covered_lead_id") or row.get("lead_id")
            if lead_id and lead_id not in lead_ids:
                lead_ids.append(lead_id)
        return lead_ids

    async def _mark_leads_draft_sent(self, entry: dict, lead_ids: list[str]) -> None:
        """
        Advance each covered listing to 'Draft Sent' after an agent send.

        Cross-domain work goes through LeadService (this module never issues
        leads SQL directly). Best-effort: the send row has already dispatched, so
        a failure here is logged for operators rather than failing the send.
        """
        from leads.service import LeadService

        svc = LeadService(self.db)
        for lead_id in lead_ids:
            try:
                await svc.mark_draft_sent(
                    lead_id,
                    operator_id=entry.get("created_by"),
                    organization_id=entry.get("organization_id"),
                )
            except Exception:
                logger.exception(
                    "Marketing entry %s: failed to mark lead %s draft-sent",
                    entry.get("id"), lead_id,
                )

    async def _contract_subject_data(
        self, entry: dict, document_ids: Optional[list[str]] = None
    ) -> tuple[list[str], int, int]:
        """
        Return (streets, property_count, contract_count) for an agent offer.

        - streets: street portions of every covered property, de-duplicated, in
          contract creation order.
        - property_count: distinct full addresses covered by the selected
          current contracts (a joint contract contributes all of its homes).
        - contract_count: number of selected current contract PDFs being
          attached.

        `document_ids` restricts the counts to the subset the operator chose to
        send; omitted means every current contract. Falls back to the entry's
        own address for legacy single-upload entries (no generated documents) or
        manual-entry items with no linked listing.
        """
        rows = await self.db.fetch(
            """
            SELECT d.id, d.lead_id, l.address AS lead_address
            FROM marketing_entry_documents d
            LEFT JOIN leads l ON l.id = d.lead_id
            WHERE d.entry_id = $1 AND d.is_current = 1 AND d.deleted_at IS NULL
            ORDER BY d.created_at ASC
            """,
            entry["id"],
        )
        if document_ids is not None:
            selected = set(document_ids)
            rows = [row for row in rows if row["id"] in selected]
        links = await self.db.fetch(
            """
            SELECT dl.document_id, dl.lead_id, dl.position, l.address
            FROM marketing_entry_document_leads dl
            JOIN marketing_entry_documents d ON d.id = dl.document_id
            LEFT JOIN leads l ON l.id = dl.lead_id
            WHERE d.entry_id = $1 AND d.is_current = 1 AND d.deleted_at IS NULL
            ORDER BY dl.document_id, dl.position
            """,
            entry["id"],
        )
        covered: dict[str, list[str]] = {}
        for link in links:
            if link.get("address"):
                covered.setdefault(link["document_id"], []).append(link["address"])

        fallback = _street_of(entry.get("title") or entry.get("lead_address") or "")
        streets: list[str] = []
        seen_properties: set[str] = set()
        property_count = 0
        for row in rows:
            addresses = covered.get(row["id"]) or []
            if not addresses:
                legacy_address = row.get("lead_address") if row.get("lead_id") else None
                addresses = [legacy_address or entry.get("title") or ""]
            for address in addresses:
                token = (address or "").strip()
                if not token:
                    continue
                normalized = token.lower()
                if normalized in seen_properties:
                    continue
                seen_properties.add(normalized)
                property_count += 1
                street = _street_of(token) or fallback
                if street and street not in streets:
                    streets.append(street)

        if not streets and fallback:
            streets = [fallback]
            property_count = 1
        return streets, property_count, len(rows)

    async def _contract_street_addresses(self, entry: dict) -> list[str]:
        """Street list used by the subject line (compatibility wrapper)."""
        streets, _, _ = await self._contract_subject_data(entry)
        return streets

    def _build_email(
        self,
        entry: dict,
        audience: str,
        send: dict,
        email: str,
        streets: Optional[list[str]] = None,
        property_count: Optional[int] = None,
        contract_count: Optional[int] = None,
    ) -> tuple[str, str]:
        """
        Build (subject, html_body) for one marketing send.

        Agent offers: up to three properties are listed by street; more than
        three collapses the subject to the contract count ("Offers: 8
        contracts"). The body says "offer"/"offers" based on the number of
        contract PDFs attached, so a joint contract is still one offer. Buyer
        broadcasts keep the constant subject and reference the single broadcast
        property.
        """
        import html as html_lib

        recipient = html_lib.escape(send.get("recipient_name") or "there")
        unsubscribe_url = html_lib.escape(build_unsubscribe_page_url(email), quote=True)
        postal = (
            f'<p style="margin:8px 0 0;">{html_lib.escape(POSTAL_ADDRESS)}</p>'
            if POSTAL_ADDRESS else ""
        )
        footer = (
            '<p style="margin:0;">You are receiving this because you joined our buyer list. '
            f'<a href="{unsubscribe_url}" style="color:#6b7280;">Unsubscribe</a>.</p>'
            f"{postal}"
        )

        if audience == "buyer":
            subject = "Buyer/Developer Opportunity"
            address = html_lib.escape(
                entry.get("title") or entry.get("lead_address") or "a new opportunity"
            )
            inner = (
                f'<p style="margin:0 0 14px;">Hi {recipient},</p>'
                f'<p style="margin:0 0 14px;">We have a new opportunity available: '
                f"<strong>{address}</strong>.</p>"
                '<p style="margin:0 0 14px;">Please see the attached flier for full property '
                "details.</p>"
                '<p style="margin:0 0 14px;">Let us know if you have any questions.</p>'
                '<p style="margin:0;color:#6b7280;">— Driven By Assets</p>'
            )
            return subject, _render_email_html(inner, footer)

        resolved = streets if streets is not None else (
            [_street_of(entry.get("title") or entry.get("lead_address") or "")] if entry.get("title") else []
        )
        resolved = [s for s in resolved if s]
        offers = contract_count if contract_count is not None else len(resolved)
        plural = "s" if offers > 1 else ""
        inner = (
            f'<p style="margin:0 0 14px;">Hi {recipient},</p>'
            f'<p style="margin:0 0 14px;">Please find our offer{plural} attached.</p>'
            '<p style="margin:0 0 14px;">Let us know if you have any questions.</p>'
            '<p style="margin:0;color:#6b7280;">— Driven By Assets Acquisitions</p>'
        )
        return (
            _offer_subject(resolved, property_count, contract_count),
            _render_email_html(inner, footer),
        )

    # ==========================================================================
    # SEND LOG
    # ==========================================================================

    async def list_sends(
        self,
        page: int = 1,
        per_page: int = 50,
        organization_id: Optional[str] = None,
        entry_id: Optional[str] = None,
    ) -> tuple[list[dict], int]:
        """Paginated send log, newest first, optionally scoped to one entry."""
        per_page = min(max(1, per_page), 100)
        offset = (page - 1) * per_page

        where_clauses = ["1 = 1"]
        params: list = []
        param_idx = 1
        if organization_id:
            where_clauses.append(
                f"(${param_idx}::TEXT IS NULL OR organization_id IS NULL OR organization_id = ${param_idx})"
            )
            params.append(organization_id)
            param_idx += 1
        if entry_id:
            where_clauses.append(f"entry_id = ${param_idx}")
            params.append(entry_id)
            param_idx += 1

        where_sql = " AND ".join(where_clauses)
        total = await self.db.fetchval(
            f"SELECT COUNT(*) FROM marketing_sends WHERE {where_sql}", *params
        )
        page_params = list(params) + [per_page, offset]
        rows = await self.db.fetch(
            f"""
            SELECT id, entry_id, audience, recipient_email, recipient_name,
                   status, error, is_test, created_at, sent_at,
                   suppressed_at, suppressed_reason
            FROM marketing_sends
            WHERE {where_sql}
            ORDER BY created_at DESC
            LIMIT ${param_idx} OFFSET ${param_idx + 1}
            """,
            *page_params,
        )
        return [dict(row) for row in rows], total or 0
