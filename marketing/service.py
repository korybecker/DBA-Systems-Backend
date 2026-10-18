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

from auth.service import SECRET_KEY
from core.address import street_of
from core.db import transaction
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


def _offer_subject(streets: list[str]) -> str:
    """
    Subject for an agent-offer email, listing the subject streets:

      - one:    "Offer: 123 Test"
      - two:    "Offer: 123 Test & 246 Test W"
      - three+: "Offer: 123 Test, 246 Test W, & 369 Test E"
    """
    cleaned = [s for s in (streets or []) if s]
    if not cleaned:
        return "Offer: Property"
    if len(cleaned) == 1:
        return f"Offer: {cleaned[0]}"
    if len(cleaned) == 2:
        return f"Offer: {cleaned[0]} & {cleaned[1]}"
    return f"Offer: {', '.join(cleaned[:-1])}, & {cleaned[-1]}"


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
            SELECT d.id, d.entry_id, d.lead_id, d.version, d.is_current,
                   d.filename, d.title, d.source, d.created_by,
                   d.created_at, d.updated_at, l.address AS lead_address
            FROM marketing_entry_documents d
            LEFT JOIN leads l ON l.id = d.lead_id
            WHERE d.entry_id = $1 AND d.deleted_at IS NULL
            ORDER BY d.lead_id NULLS FIRST, d.version DESC
            """,
            entry_id,
        )
        return [dict(r) for r in rows]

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
        entry_org = entry.get("organization_id") or organization_id
        now = _now()
        created: list[dict] = []
        first_key: Optional[str] = None
        first_name: Optional[str] = None

        # §5 O-4: one grouped version lookup + one batched demote UPDATE +
        # executemany inserts, instead of a MAX()/demote/INSERT round-trip per
        # item. `lead_id IS NULL` (manual listings) needs its own grouped probe
        # because `= ANY()` never matches NULL.
        lead_keys = [item.get("lead_id") or None for item in items]
        non_null_keys = [k for k in lead_keys if k]
        includes_null = any(k is None for k in lead_keys)

        max_rows = await self.db.fetch(
            """
            SELECT lead_id, MAX(version) AS max_version
            FROM marketing_entry_documents
            WHERE entry_id = $1 AND deleted_at IS NULL
              AND lead_id = ANY($2::text[])
            GROUP BY lead_id
            """,
            entry_id, non_null_keys,
        ) if non_null_keys else []
        version_ceiling: dict[Optional[str], int] = {
            r["lead_id"]: int(r["max_version"] or 0) for r in max_rows
        }
        if includes_null:
            null_row = await self.db.fetchrow(
                """
                SELECT MAX(version) AS max_version
                FROM marketing_entry_documents
                WHERE entry_id = $1 AND lead_id IS NULL AND deleted_at IS NULL
                """,
                entry_id,
            )
            version_ceiling[None] = int((null_row or {}).get("max_version") or 0)

        # Demote every affected listing's current version in ONE UPDATE so the
        # partial unique index (one current per entry+listing) holds when the
        # new rows land.
        demote_match = "lead_id = ANY($3::text[])"
        if includes_null:
            demote_match = f"({demote_match} OR lead_id IS NULL)"
        await self.db.execute(
            f"""
            UPDATE marketing_entry_documents
            SET is_current = 0, updated_at = $1
            WHERE entry_id = $2 AND deleted_at IS NULL AND is_current = 1
              AND {demote_match}
            """,
            now, entry_id, non_null_keys,
        )

        from core.storage import get_storage

        insert_params: list[tuple] = []
        for item in items:
            lead_id = item.get("lead_id") or None
            pdf_bytes, filename = await self._render_listing_pdf(
                entry, item, terms, organization_id
            )
            # Monotonic per-listing version: existing ceiling + 1, bumped again
            # if the same listing appears twice in one request.
            version = version_ceiling.get(lead_id, 0) + 1
            version_ceiling[lead_id] = version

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
            insert_params.append((
                doc_id, entry_id, lead_id, version, key, safe_name, title,
                created_by, now,
            ))
            created.append({
                "id": doc_id, "entry_id": entry_id, "lead_id": lead_id,
                "version": version, "is_current": 1, "filename": safe_name,
                "title": title, "source": "generated", "created_by": created_by,
                "created_at": now, "updated_at": now,
            })
            if first_key is None:
                first_key, first_name = key, safe_name

        if insert_params:
            await self.db.executemany(
                """
                INSERT INTO marketing_entry_documents (
                    id, entry_id, lead_id, version, is_current, pdf_storage_key,
                    filename, title, source, created_by, created_at, updated_at
                ) VALUES ($1,$2,$3,$4,1,$5,$6,$7,'generated',$8,$9,$9)
                """,
                insert_params,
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
            SELECT id, lead_id, pdf_storage_key, filename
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
            WHERE entry_id = $2 AND lead_id IS NOT DISTINCT FROM $3
              AND is_current = 1 AND deleted_at IS NULL
            """,
            now, entry_id, target.get("lead_id"),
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

    async def _build_send_attachments(self, entry: dict) -> Optional[list[dict]]:
        """
        Build the Resend attachments list for one entry's send.

        When the entry has generated contract documents, every listing's current
        version is attached, stopping before the combined raw size crosses
        Resend's 25 MB ceiling (files that would overflow are logged and
        skipped). Otherwise the legacy single uploaded PDF is attached when
        present. Returns None when there is nothing to attach.
        """
        from core.storage import get_storage
        from resend.service import ResendService

        rows = await self.db.fetch(
            """
            SELECT id, lead_id, pdf_storage_key, filename
            FROM marketing_entry_documents
            WHERE entry_id = $1 AND is_current = 1 AND deleted_at IS NULL
            ORDER BY lead_id NULLS FIRST, created_at ASC
            """,
            entry["id"],
        )
        attachments: list[dict] = []
        total = 0
        if rows:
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
        rows = await self.db.fetch(
            """
            SELECT DISTINCT b.id, b.full_name, b.email, b.buyer_type,
                   b.is_nationwide, b.organization_id
            FROM buyers b
            LEFT JOIN buyer_markets bm ON bm.buyer_id = b.id
            WHERE b.deleted_at IS NULL
              AND b.email IS NOT NULL AND b.email <> ''
              AND COALESCE(b.do_not_contact, 0) = 0
              AND COALESCE(b.email_subscribed, 1) = 1
              AND LOWER(b.email) NOT IN (
                  SELECT LOWER(email) FROM email_unsubscribes
              )
              AND (
                    b.is_nationwide = 1
                    OR (
                      bm.state = $1
                      AND ($2::TEXT IS NULL OR bm.city IS NULL OR LOWER(bm.city) = LOWER($2::TEXT))
                    )
                  )
              AND ($3::TEXT IS NULL OR b.organization_id IS NULL OR b.organization_id = $3)
            ORDER BY b.full_name ASC
            """,
            state, city, organization_id,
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
    ) -> dict:
        """
        Queue (and dispatch) an entry's send.

        Buyer broadcasts may target specific `buyer_ids` or, when omitted, every
        market-matched buyer (bulk). Agent offers target the entry's agent.
        Rows are written to marketing_sends and the actual dispatch runs as a
        background task. Raises MarketingValidationError when the entry lacks an
        uploaded PDF or the audience does not match its kind.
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

        now = _now()
        entry_org = entry.get("organization_id") or organization_id
        skipped: list[dict[str, str]] = []
        rows_to_insert: list[tuple] = []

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
                rows_to_insert.append((
                    str(uuid.uuid4()), entry_id, entry_org, "buyer",
                    buyer["id"], None, email, buyer.get("full_name"),
                    build_unsubscribe_token(email), now,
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
                elif agent.get("do_not_contact"):
                    skipped.append({"email": email, "reason": "do_not_contact"})
                elif email.lower() in await self._unsubscribed_emails([email]):
                    skipped.append({"email": email, "reason": "unsubscribed"})
                else:
                    rows_to_insert.append((
                        str(uuid.uuid4()), entry_id, entry_org, "agent",
                        None, agent["id"], email, agent.get("full_name"),
                        build_unsubscribe_token(email), now,
                    ))
        else:
            raise MarketingValidationError("Unknown send audience.")

        if rows_to_insert:
            # asyncpg pipelines the whole batch in one round-trip (§5 O-3).
            await self.db.executemany(
                """
                INSERT INTO marketing_sends (
                    id, entry_id, organization_id, audience, buyer_id, agent_id,
                    recipient_email, recipient_name, unsubscribe_token, created_at
                ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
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
            "skipped": skipped,
        }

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
            SELECT id, full_name, email,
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
            return {"sent": 0, "failed": 0}
        entry = dict(entry)

        sends = await self.db.fetch(
            """
            SELECT id, audience, recipient_email, recipient_name, unsubscribe_token
            FROM marketing_sends
            WHERE entry_id = $1 AND status = 'queued'
            ORDER BY created_at ASC
            """,
            entry_id,
        )
        if not sends:
            return {"sent": 0, "failed": 0}

        # Attach every current generated contract (or the legacy single upload,
        # for pre-generation entries). Built once and shared across recipients.
        attachments = await self._build_send_attachments(entry)
        # Subject/body streets (agent offers list every covered property).
        streets = await self._contract_street_addresses(entry)

        # Agent offers: the email carried a draft contract per covered listing,
        # so those leads advance to 'Draft Sent' once the send is confirmed.
        # Empty for buyer broadcasts and for manual (unlinked) items.
        draft_lead_ids = (
            await self._current_document_lead_ids(entry["id"])
            if entry.get("kind") == "agent_offer" else []
        )

        resend = ResendService()
        sent = 0
        failed = 0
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
                RETURNING id, audience, recipient_email, recipient_name, unsubscribe_token
                """,
                candidate["id"], now, stale_cutoff,
            )
            if claimed_row is None:
                # Lost the race, or the row already sent/failed.
                continue
            send = dict(claimed_row)
            email = send["recipient_email"]
            audience = send["audience"]
            subject, html_body = self._build_email(entry, audience, send, email, streets)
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

        return {"sent": sent, "failed": failed}

    async def _current_document_lead_ids(self, entry_id: str) -> list[str]:
        """
        Distinct listing (lead) ids covered by the entry's current contract
        versions, in creation order. Manual-entry items (no lead_id) are skipped.
        """
        rows = await self.db.fetch(
            """
            SELECT id, lead_id FROM marketing_entry_documents
            WHERE entry_id = $1 AND is_current = 1 AND deleted_at IS NULL
            ORDER BY created_at ASC
            """,
            entry_id,
        )
        lead_ids: list[str] = []
        for row in rows:
            lead_id = row.get("lead_id")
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

    async def _contract_street_addresses(self, entry: dict) -> list[str]:
        """
        Street addresses (city/state/zip stripped) of the entry's current
        contract documents, in creation order and de-duplicated.

        Falls back to the entry's own address for legacy single-upload entries
        (no generated documents) or manual-entry items with no linked listing.
        """
        rows = await self.db.fetch(
            """
            SELECT d.lead_id, l.address AS lead_address
            FROM marketing_entry_documents d
            LEFT JOIN leads l ON l.id = d.lead_id
            WHERE d.entry_id = $1 AND d.is_current = 1 AND d.deleted_at IS NULL
            ORDER BY d.created_at ASC
            """,
            entry["id"],
        )
        fallback = _street_of(entry.get("title") or entry.get("lead_address") or "")
        streets: list[str] = []
        for row in rows:
            source = row.get("lead_address") if row.get("lead_id") else entry.get("title")
            street = _street_of(source) or fallback
            if street and street not in streets:
                streets.append(street)
        if not streets and fallback:
            streets = [fallback]
        return streets

    def _build_email(
        self,
        entry: dict,
        audience: str,
        send: dict,
        email: str,
        streets: Optional[list[str]] = None,
    ) -> tuple[str, str]:
        """
        Build (subject, html_body) for one marketing send.

        Agent offers: the subject lists every listed property's street and the
        body says "offer"/"offers" to match the count. Buyer broadcasts keep the
        constant subject and reference the single broadcast property.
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
        plural = "s" if len(resolved) > 1 else ""
        inner = (
            f'<p style="margin:0 0 14px;">Hi {recipient},</p>'
            f'<p style="margin:0 0 14px;">Please find our offer{plural} attached.</p>'
            '<p style="margin:0 0 14px;">Let us know if you have any questions.</p>'
            '<p style="margin:0;color:#6b7280;">— Driven By Assets Acquisitions</p>'
        )
        return _offer_subject(resolved), _render_email_html(inner, footer)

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
                   status, error, is_test, created_at, sent_at
            FROM marketing_sends
            WHERE {where_sql}
            ORDER BY created_at DESC
            LIMIT ${param_idx} OFFSET ${param_idx + 1}
            """,
            *page_params,
        )
        return [dict(row) for row in rows], total or 0
