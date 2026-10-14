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
from datetime import datetime, timezone
from typing import Any, Optional

import asyncpg
from fastapi import BackgroundTasks

from auth.service import SECRET_KEY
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

            for buyer in buyers:
                email = (buyer.get("email") or "").strip()
                if not email:
                    skipped.append({"email": buyer.get("full_name") or buyer["id"], "reason": "no_email"})
                    continue
                if buyer.get("do_not_contact"):
                    skipped.append({"email": email, "reason": "do_not_contact"})
                    continue
                if buyer.get("email_subscribed") == 0 or await self._is_unsubscribed(email):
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
                elif await self._is_unsubscribed(email):
                    skipped.append({"email": email, "reason": "unsubscribed"})
                else:
                    rows_to_insert.append((
                        str(uuid.uuid4()), entry_id, entry_org, "agent",
                        None, agent["id"], email, agent.get("full_name"),
                        build_unsubscribe_token(email), now,
                    ))
        else:
            raise MarketingValidationError("Unknown send audience.")

        for row in rows_to_insert:
            await self.db.execute(
                """
                INSERT INTO marketing_sends (
                    id, entry_id, organization_id, audience, buyer_id, agent_id,
                    recipient_email, recipient_name, unsubscribe_token, created_at
                ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
                """,
                *row,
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
        await self.db.execute(
            """
            INSERT INTO email_unsubscribes (id, email, reason, created_at)
            VALUES ($1, $2, $3, $4)
            ON CONFLICT (email) DO NOTHING
            """,
            str(uuid.uuid4()), normalized, reason, now,
        )
        await self.db.execute(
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

        # Fetch the uploaded PDF once (shared attachment for every recipient).
        pdf_bytes: Optional[bytes] = None
        if entry.get("document_storage_key"):
            try:
                from core.storage import get_storage

                pdf_bytes = await get_storage().get_object(entry["document_storage_key"])
            except Exception as exc:  # pragma: no cover - storage failure path
                logger.error("Marketing entry %s: PDF fetch failed: %s", entry_id, exc)

        attachments = None
        filename = entry.get("document_filename") or "document.pdf"
        if pdf_bytes:
            import base64

            attachments = [{
                "filename": filename,
                "content": base64.b64encode(pdf_bytes).decode("ascii"),
            }]

        resend = ResendService()
        sent = 0
        failed = 0
        for send in sends:
            email = send["recipient_email"]
            audience = send["audience"]
            subject, html_body = self._build_email(entry, audience, send, email)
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
            except Exception as exc:
                failed += 1
                await self.db.execute(
                    "UPDATE marketing_sends SET status = 'failed', error = $2 WHERE id = $1",
                    send["id"], str(exc)[:500],
                )
            # Bulk rate limit: throttle between sends.
            await asyncio.sleep(0.2)

        return {"sent": sent, "failed": failed}

    def _build_email(
        self, entry: dict, audience: str, send: dict, email: str
    ) -> tuple[str, str]:
        """Build (subject, html_body) for one marketing send."""
        import html as html_lib

        address = entry.get("title") or "the property"
        unsubscribe_url = build_unsubscribe_page_url(email)
        postal = f"<p style=\"font-size:12px;color:#888;\">{html_lib.escape(POSTAL_ADDRESS)}</p>" if POSTAL_ADDRESS else ""
        footer = (
            f'<hr style="border:none;border-top:1px solid #eee;margin:24px 0;" />'
            f'<p style="font-size:12px;color:#888;">You are receiving this because you joined our '
            f'buyer list. <a href="{unsubscribe_url}">Unsubscribe</a>.</p>'
            f"{postal}"
        )

        if audience == "buyer":
            subject = "Buyer/Developer Opportunity"
            body = (
                f"<p>Hi {html_lib.escape(send.get('recipient_name') or 'there')},</p>"
                f"<p>We have a new opportunity available: <strong>{html_lib.escape(address)}</strong>.</p>"
                f"<p>Please see the attached flier for full property details. If it fits your "
                f"buy box, reply to this email and we will get you the numbers.</p>"
                f"<p>— Driven By Assets</p>{footer}"
            )
            return subject, body

        subject = f"Offer: {self._street_address(entry)}"
        body = (
            f"<p>Hi {html_lib.escape(send.get('recipient_name') or 'there')},</p>"
            f"<p>Please find our offer for <strong>{html_lib.escape(address)}</strong> attached.</p>"
            f"<p>Let us know if you have any questions.</p>"
            f"<p>— Driven By Assets Acquisitions</p>{footer}"
        )
        return subject, body

    @staticmethod
    def _street_address(entry: dict) -> str:
        address = (entry.get("title") or "").strip()
        if not address:
            return "Property"
        return address.split(",")[0].strip() or address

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
