"""
backend/facebook_leads/service.py

FacebookLeadService: Graph API retrieval, defensive form-answer mapping, and
the idempotent ingestion of Meta Lead Ads into the CRM.

Contract: .kilo/tasks/A3-facebook-leadgen-webhook-ingress.md §3.2 (and the A0
overview's locked decisions). Raw asyncpg SQL only; the router is thin HTTP.

Ingestion invariants:
- Replay guard: a `leads.facebook_lead_id` hit absorbs Meta's noisy retries
  with no writes and no notification (the partial unique index from migration
  031 is what makes the id unique).
- Tenant scope: Meta's webhook carries no CRM identity, so the owning
  organization is resolved server-side (FACEBOOK_ORGANIZATION_ID -> default
  org) and threaded through the dedupe lookup, the create, and the
  notification. A same-phone lead in another organization is never merged.
- Fast ACK: process_notification swallows per-lead failures so one bad Graph
  response can never block the batch or the webhook acknowledgement.
- PII: payload bodies and form answers are never logged; only leadgen ids.
"""

from __future__ import annotations

import hashlib
import hmac
import json
import logging
import os
import re
from contextlib import asynccontextmanager
from datetime import date, datetime, timezone
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP
from typing import Any, AsyncIterator, Callable, Optional

import httpx

from core.models import DEFAULT_ORG_ID, resolve_inbound_organization_id
from facebook_leads.alerts import format_field_data, send_facebook_lead_sms
from facebook_leads.schemas import (
    ADDRESS_FALLBACK,
    FACEBOOK_LIST_ID,
    FACEBOOK_SOURCE,
    GRAPH_API_VERSION,
    MappedLeadFields,
)
from leads.service import LeadService
from notifications.service import NotificationService

logger = logging.getLogger(__name__)

WEBHOOK_EVENT_TYPE = "lead.facebook_ingested"

# Free-form operator notes appended on a duplicate submission (A0 locked
# decision 2: never overwrite contact fields; append to leads.notes).
_DUPLICATE_NOTE_TEMPLATE = "Duplicate Meta Ad submission on {date} from form {form_id}"

_NORMALIZE_RE = re.compile(r"[^a-z0-9]")


def resolve_organization_id() -> str:
    """
    The organization that owns inbound Meta leads.

    Thin, backward-compatible alias for
    `core.models.resolve_inbound_organization_id` (shared with the website
    cash-offer signup so both halves of a two-step submission resolve the same
    tenant). Meta cannot carry a CRM tenant id, so the owner is configured once
    server-side; `FACEBOOK_ORGANIZATION_ID` exists for multi-page / multi-tenant
    deployments and defaults to the default organization. The router resolves
    this once and threads it through the whole ingestion path.
    """
    return resolve_inbound_organization_id()


class FacebookLeadError(Exception):
    """Domain error mapped onto an RFC 7807 response by the router."""

    def __init__(self, status_code: int, detail: str):
        super().__init__(detail)
        self.status_code = status_code
        self.detail = detail


def _normalize_name(name: str) -> str:
    """Lowercase and strip non-alphanumerics so form slugs compare stably."""
    return _NORMALIZE_RE.sub("", (name or "").lower())


def _build_instant_form_sms(mapped: MappedLeadFields, form_id: Optional[str]) -> str:
    """
    Compose the first alert body: the Meta Instant Form answers as submitted.

    Falls back to the mapped identity fields when the retained raw answers are
    empty (mock/dev), so the text is never just a bare header.
    """
    lines = ["New Facebook Lead"]
    answer_lines = format_field_data(mapped.field_data)
    if answer_lines:
        lines.extend(answer_lines)
    else:
        if mapped.owner_name:
            lines.append(f"Name: {mapped.owner_name}")
        if mapped.owner_phone:
            lines.append(f"Phone: {mapped.owner_phone}")
        if mapped.owner_email:
            lines.append(f"Email: {mapped.owner_email}")
    if form_id:
        lines.append(f"Form: {form_id}")
    return "\n".join(lines)


class FacebookLeadService:
    """Ingest Meta Lead Ads webhook entries into the CRM."""

    def __init__(self, db, fetcher: Optional[Callable[[str], Any]] = None):
        # `db` may be the app-state pool or a connection; both expose
        # execute/fetch/fetchrow/fetchval. `fetcher` is injectable for tests
        # (async def fetcher(leadgen_id) -> dict | None).
        self.db = db
        self._fetcher = fetcher or self.fetch_graph_lead

    # ══════════════════════════════════════════════════════════════════════
    # WEBHOOK AUTHENTICITY
    # ══════════════════════════════════════════════════════════════════════

    def verify_signature(self, raw_body: bytes, header: str) -> None:
        """
        Verify Meta's X-Hub-Signature-256 HMAC over the raw request body.

        When FACEBOOK_APP_SECRET is unset the check is skipped with a warning
        (mock/dev precedent, mirrors documenso/router.py). Production MUST set
        it. Never log the body (PII) — a mismatch is all we report.
        """
        secret = os.getenv("FACEBOOK_APP_SECRET")
        if not secret:
            logger.warning(
                "FACEBOOK_APP_SECRET not set — accepting Facebook lead webhook "
                "without signature verification (mock/dev mode)."
            )
            return

        provided = (header or "").strip()
        if provided.startswith("sha256="):
            provided = provided[len("sha256="):]

        expected = hmac.new(
            secret.encode("utf-8"), raw_body, hashlib.sha256
        ).hexdigest()

        if not provided or not hmac.compare_digest(provided, expected):
            raise FacebookLeadError(403, "Invalid Facebook webhook signature.")

    # ══════════════════════════════════════════════════════════════════════
    # PAYLOAD WALKING
    # ══════════════════════════════════════════════════════════════════════

    def iter_leadgen_entries(self, payload: Any) -> list[dict]:
        """
        Extract every `leadgen` change value from a Meta webhook payload.

        Defensive: only `object == "page"` payloads are considered, malformed
        nodes are skipped (and counted), and when FACEBOOK_PAGE_ID is set only
        entries for that Page are accepted — a mis-subscribed app on another
        Page can never inject leads.
        """
        entries: list[dict] = []
        if not isinstance(payload, dict) or payload.get("object") != "page":
            return entries

        page_filter = os.getenv("FACEBOOK_PAGE_ID")
        skipped = 0
        for entry in payload.get("entry") or []:
            if not isinstance(entry, dict):
                skipped += 1
                continue
            for change in entry.get("changes") or []:
                if not isinstance(change, dict) or change.get("field") != "leadgen":
                    continue
                value = change.get("value")
                if not isinstance(value, dict):
                    skipped += 1
                    continue
                if page_filter and str(value.get("page_id") or "") != page_filter:
                    skipped += 1
                    continue
                entries.append(value)

        if skipped:
            logger.info(
                "Facebook webhook: skipped %d malformed/foreign leadgen node(s).",
                skipped,
            )
        return entries

    # ══════════════════════════════════════════════════════════════════════
    # GRAPH API
    # ══════════════════════════════════════════════════════════════════════

    async def fetch_graph_lead(self, leadgen_id: str) -> Optional[dict]:
        """
        Fetch one lead's form answers from the Graph API.

        Zero-cost dev/tests: without FACEBOOK_ACCESS_TOKEN this logs the mock
        line and returns None, so no network call and no DB write happen.
        Every HTTP failure is swallowed (logged, None) — one bad lead must
        never fail the webhook ACK.
        """
        token = os.getenv("FACEBOOK_ACCESS_TOKEN")
        if not token:
            logger.info("[MOCK FACEBOOK] would fetch %s", leadgen_id)
            return None

        url = f"https://graph.facebook.com/{GRAPH_API_VERSION}/{leadgen_id}"
        try:
            async with httpx.AsyncClient(timeout=30.0) as client:
                response = await client.get(
                    url,
                    params={
                        "access_token": token,
                        # Attribution for the Ad Creative feature: the ad set
                        # identity resolves the R2 asset, ad_name labels it.
                        "fields": (
                            "id,created_time,ad_id,ad_name,adset_id,adset_name,"
                            "form_id,field_data"
                        ),
                    },
                )
                response.raise_for_status()
                data = response.json()
                return data if isinstance(data, dict) else None
        except (httpx.HTTPError, ValueError):
            # PII: the Graph response body may contain form answers — never log it.
            logger.exception("Facebook Graph fetch failed for leadgen_id %s", leadgen_id)
            return None

    # ══════════════════════════════════════════════════════════════════════
    # FIELD MAPPING
    # ══════════════════════════════════════════════════════════════════════

    def map_field_data(self, field_data: Any) -> MappedLeadFields:
        """
        Map Meta's form-generated question slugs onto lead columns.

        Matching is substring-based on normalized (lowercased,
        alphanumeric-only) names because a form question's `name` is
        form-defined and varies per campaign. The first answer for a target
        wins; unmatched answers are retained in the raw field_data that the
        service persists, so a renamed/added question is never silently lost.
        """
        mapped = MappedLeadFields()
        raw: list[dict] = []

        for item in field_data or []:
            if isinstance(item, dict):
                name = str(item.get("name") or "")
                values = item.get("values") or []
            else:
                continue

            if not isinstance(values, list):
                values = [values]
            raw.append({"name": name, "values": values})

            if not values or values[0] in (None, ""):
                continue
            value = str(values[0])
            norm = _normalize_name(name)

            if (
                mapped.address is None
                and "address" in norm
                and any(s in norm for s in ("physical", "street", "property"))
            ):
                mapped.address = value
            if mapped.condition is None and "condition" in norm:
                mapped.condition = value
            if mapped.timeline is None and any(
                k in norm or k in name.lower()
                for k in ("close", "timeline", "selling", "looking_to_sell", "timeframe")
            ):
                mapped.timeline = value
            if mapped.occupancy is None and any(
                s in norm for s in ("occupan", "occupied", "tenant")
            ):
                mapped.occupancy = value
            if mapped.owner_name is None and (
                norm == "name" or ("full" in norm and "name" in norm)
            ):
                mapped.owner_name = value
            if mapped.owner_phone is None and ("phone" in norm or "mobile" in norm):
                mapped.owner_phone = value
            if mapped.owner_email is None and "email" in norm:
                mapped.owner_email = value

        mapped.field_data = raw
        return mapped

    # ══════════════════════════════════════════════════════════════════════
    # INGESTION
    # ══════════════════════════════════════════════════════════════════════

    async def ingest_entry(
        self, value: dict, organization_id: Optional[str] = None
    ) -> Optional[str]:
        """
        Ingest one `leadgen` change value. Returns the lead id (new or
        merged), or None when the lead could not be retrieved.

        Order is load-bearing (A3 §3.2e): replay guard -> Graph fetch ->
        map -> duplicate re-engagement -> create. The replay guard runs
        before the network call so retried webhooks cost nothing.
        """
        if not isinstance(value, dict):
            return None

        leadgen_id = value.get("leadgen_id")
        if not leadgen_id:
            return None
        leadgen_id = str(leadgen_id)

        # Tenant scope is resolved once, here, so every downstream query uses
        # the same organization and can never cross tenants.
        org_id = organization_id or DEFAULT_ORG_ID

        # ── Replay guard: absorbs Meta retries without writes/notification ──
        existing = await self.db.fetchrow(
            "SELECT id FROM leads WHERE facebook_lead_id = $1", leadgen_id
        )
        if existing is not None:
            logger.info(
                "Facebook webhook replay ignored for leadgen_id %s", leadgen_id
            )
            return str(existing["id"])

        raw = await self._fetcher(leadgen_id)
        if raw is None:
            return None

        mapped = self.map_field_data(raw.get("field_data"))
        form_id = raw.get("form_id") or value.get("form_id")
        ad_id = raw.get("ad_id") or value.get("ad_id")
        # Ad attribution for the Ad Creative feature. The webhook carries the
        # ad set id as `adgroup_id`; the richer names come from the Graph lead.
        adset_id = raw.get("adset_id") or value.get("adgroup_id")
        adset_name = raw.get("adset_name")
        ad_name = raw.get("ad_name")
        field_data_json = json.dumps(mapped.field_data)

        # ── Duplicate seller re-engagement (locked decision 2) ──────────────
        if mapped.owner_phone:
            lead_service = LeadService(self.db)
            match = await lead_service.get_lead_by_phone(
                mapped.owner_phone, organization_id=org_id
            )
            if match is not None:
                return await self._reengage(
                    match, leadgen_id, form_id, ad_id, adset_id, adset_name,
                    ad_name, org_id,
                )

        # ── New lead ────────────────────────────────────────────────────────
        return await self._create_new_lead(
            mapped, leadgen_id, form_id, ad_id, adset_id, adset_name, ad_name,
            field_data_json, org_id,
        )

    async def _create_new_lead(
        self,
        mapped: MappedLeadFields,
        leadgen_id: str,
        form_id: Optional[str],
        ad_id: Optional[str],
        adset_id: Optional[str],
        adset_name: Optional[str],
        ad_name: Optional[str],
        field_data_json: str,
        org_id: str,
    ) -> str:
        """Create the lead and stamp the Facebook provenance atomically."""
        address = mapped.address or ADDRESS_FALLBACK

        note_lines = []
        if mapped.condition:
            note_lines.append(f"Condition: {mapped.condition}")
        if mapped.timeline:
            note_lines.append(f"Timeline: {mapped.timeline}")
        if mapped.occupancy:
            note_lines.append(f"Occupancy: {mapped.occupancy}")
        notes = "\n".join(note_lines) or None

        lead_data = {
            "address": address,
            "owner_name": mapped.owner_name,
            "owner_phone": mapped.owner_phone,
            "owner_email": mapped.owner_email,
            "lead_source": FACEBOOK_SOURCE,
            "kanban_stage": "Ingested",
            "list_id": FACEBOOK_LIST_ID,
        }
        now = datetime.now(timezone.utc).isoformat()
        update_sql = """
            UPDATE leads
            SET notes = $1,
                facebook_lead_id = $2,
                facebook_form_id = $3,
                facebook_ad_id = $4,
                facebook_adset_id = $5,
                facebook_adset_name = $6,
                facebook_ad_name = $7,
                facebook_field_data = $8,
                list_id = $9,
                owner_email = COALESCE($10, owner_email),
                updated_at = $11
            WHERE id = $12
        """

        async with self._transaction() as conn:
            lead_id = await LeadService(conn).create_lead(
                lead_data, organization_id=org_id
            )
            await conn.execute(
                update_sql,
                notes,
                leadgen_id,
                form_id,
                ad_id,
                adset_id,
                adset_name,
                ad_name,
                field_data_json,
                FACEBOOK_LIST_ID,
                mapped.owner_email,
                now,
                lead_id,
            )

        await self._emit(
            org_id=org_id,
            title="New Facebook lead",
            body=f"{address} came in from a Facebook ad form ({form_id}).",
            entity_id=lead_id,
            lead_id=lead_id,
        )

        # SMS alert (Settings -> Organization -> Facebook Lead SMS Alerts):
        # text the org's configured numbers the Instant Form answers. The
        # website cash-offer completion sends the follow-up address text.
        await send_facebook_lead_sms(
            self.db,
            organization_id=org_id,
            body=_build_instant_form_sms(mapped, form_id),
        )
        return lead_id

    async def _reengage(
        self,
        match: dict,
        leadgen_id: str,
        form_id: Optional[str],
        ad_id: Optional[str],
        adset_id: Optional[str],
        adset_name: Optional[str],
        ad_name: Optional[str],
        org_id: str,
    ) -> str:
        """
        Merge a duplicate submission onto the existing lead: append a notes
        line, refresh the Facebook provenance (so replays of the newest
        leadgen id dedupe), and move the lead back to the speed-to-lead list —
        the list move is what clears `prospect-no-answer-list`.

        Contact/property fields are deliberately NOT overwritten.
        """
        lead_id = str(match["id"])
        submission_date = datetime.now(timezone.utc).date().isoformat()
        line = _DUPLICATE_NOTE_TEMPLATE.format(date=submission_date, form_id=form_id)
        existing_notes = match.get("notes")
        notes = f"{existing_notes}\n{line}" if existing_notes else line
        now = datetime.now(timezone.utc).isoformat()

        await self.db.execute(
            """
            UPDATE leads
            SET notes = $1,
                facebook_lead_id = $2,
                facebook_form_id = COALESCE(facebook_form_id, $3),
                facebook_ad_id = COALESCE(facebook_ad_id, $4),
                facebook_adset_id = COALESCE(facebook_adset_id, $5),
                facebook_adset_name = COALESCE(facebook_adset_name, $6),
                facebook_ad_name = COALESCE(facebook_ad_name, $7),
                list_id = $8,
                updated_at = $9
            WHERE id = $10
            """,
            notes,
            leadgen_id,
            form_id,
            ad_id,
            adset_id,
            adset_name,
            ad_name,
            FACEBOOK_LIST_ID,
            now,
            lead_id,
        )

        address = match.get("address") or ADDRESS_FALLBACK
        # entity_id embeds the new leadgen id: a genuinely new duplicate
        # submission still alerts, while a replay of the same leadgen id
        # produces the same dedupe key and is suppressed by the notification
        # unique index.
        await self._emit(
            org_id=org_id,
            title="Facebook seller re-engaged",
            body=(
                f"{address} submitted another Facebook form ({form_id}) on "
                f"{submission_date} and was merged into the existing lead."
            ),
            entity_id=f"{lead_id}:reengage:{leadgen_id}",
            lead_id=lead_id,
        )
        return lead_id

    # ══════════════════════════════════════════════════════════════════════
    # NOTIFICATION + BATCH DRIVER
    # ══════════════════════════════════════════════════════════════════════

    async def _emit(
        self, *, org_id: str, title: str, body: str, entity_id: str, lead_id: str
    ) -> None:
        """Best-effort mandatory-tier alert (A2 emit contract)."""
        try:
            await NotificationService(self.db).emit(
                event_type=WEBHOOK_EVENT_TYPE,
                organization_id=org_id,
                title=title,
                body=body,
                entity_type="lead",
                entity_id=entity_id,
                link=f"/leads/{lead_id}",
            )
        except Exception:
            logger.exception(
                "Facebook lead notification emit failed (best-effort)."
            )

    async def process_notification(
        self, payload: Any, organization_id: Optional[str] = None
    ) -> None:
        """
        Process every leadgen entry in a webhook payload after the ACK.

        Per-entry try/except (mirrors the Documenso webhook swallow pattern):
        one bad lead never blocks the rest of the batch, and never reaches the
        HTTP layer.
        """
        org_id = organization_id or resolve_organization_id()
        for value in self.iter_leadgen_entries(payload):
            try:
                await self.ingest_entry(value, org_id)
            except Exception:
                # PII: never log the entry (it contains form answers).
                logger.exception(
                    "Facebook lead ingest failed for one webhook entry."
                )

    # ══════════════════════════════════════════════════════════════════════
    # TRANSACTION HELPER
    # ══════════════════════════════════════════════════════════════════════

    @asynccontextmanager
    async def _transaction(self) -> AsyncIterator[Any]:
        """
        Yield a connection whose lead create + provenance UPDATE are atomic.

        Trap (A3 §3.2e): when `self.db` is the pool, the INSERT and the
        UPDATE MUST share one acquired connection inside a transaction —
        otherwise a failure between them leaves a half-created Facebook lead.
        In-memory test doubles have no acquire/transaction and use themselves.
        """
        if hasattr(self.db, "acquire"):
            async with self.db.acquire() as conn:
                if hasattr(conn, "transaction"):
                    async with conn.transaction():
                        yield conn
                else:
                    yield conn
        else:
            yield self.db


# ══════════════════════════════════════════════════════════════════════════
# META ADS — account-level daily spend (Marketing API Insights)
# ══════════════════════════════════════════════════════════════════════════

class MetaAdsError(Exception):
    """Raised when the Meta Marketing API Insights call fails."""


class MetaAdsNotConfiguredError(Exception):
    """Raised when a sync is requested but Meta ad credentials are unset."""


class MetaAdsAPIError(MetaAdsError):
    """
    A structured Meta Graph API error response (HTTP 4xx/5xx).

    Carries Meta's own error envelope (code / error_subcode / message /
    fbtrace_id) so the billing layer can log an actionable reason without the
    token ever leaking (the access token is redacted from the message). The
    message is logged server-side only — it is never placed in a client-facing
    RFC 7807 detail (backend/AGENTS.md error-surface rule, ASVS V7.4.1).
    """

    def __init__(self, status_code: int, code: Any, error_subcode: Any,
                 message: Optional[str], fbtrace_id: Any):
        self.status_code = status_code
        self.code = code
        self.error_subcode = error_subcode
        self.message = message
        self.fbtrace_id = fbtrace_id
        super().__init__(str(self))

    def __str__(self) -> str:
        parts = [f"HTTP {self.status_code}"]
        if self.code is not None:
            parts.append(f"code {self.code}")
        if self.error_subcode is not None:
            parts.append(f"subcode {self.error_subcode}")
        parts.append(self.message or "unknown error")
        if self.fbtrace_id:
            parts.append(f"fbtrace {self.fbtrace_id}")
        return "Meta API error: " + "; ".join(str(part) for part in parts)


class MetaAdsService:
    """
    Read-only client for Meta Marketing API account-level ad spend.

    Used by the Billing module (billing/service.py) exactly like
    TwilioService: cross-domain calls go through this service, never raw
    httpx from billing. Zero-cost dev/tests: without FACEBOOK_ACCESS_TOKEN +
    META_AD_ACCOUNT_ID the service reports not-configured and never makes a
    network call, so the billing page degrades to "not configured" like the
    Twilio section does.

    Credentials:
    - FACEBOOK_ACCESS_TOKEN: a token with the `ads_read` permission (may be
      the same token used for lead retrieval if it also carries that scope).
    - META_AD_ACCOUNT_ID: the ad account id, with or without the `act_`
      prefix (normalized to `act_<id>`).
    """

    def __init__(self):
        self.access_token = os.getenv("FACEBOOK_ACCESS_TOKEN")
        self.ad_account_id = os.getenv("META_AD_ACCOUNT_ID")

    def is_configured(self) -> bool:
        """True when both the token and the ad account id exist."""
        return bool(self.access_token and self.ad_account_id)

    def account_path(self) -> str:
        """Normalize the ad account id to the `act_<id>` Graph path segment."""
        raw = (self.ad_account_id or "").strip()
        return raw if raw.startswith("act_") else f"act_{raw}"

    async def fetch_daily_spend(self, start_date: str, end_date: str) -> list[dict]:
        """
        Daily account-level spend for the inclusive [start_date, end_date]
        window (YYYY-MM-DD).

        GET /{version}/act_<id>/insights?fields=spend,account_currency
            &level=account&time_increment=1&time_range={"since":..,"until":..}

        Returns one normalized dict per day: {usage_date, spend_cents,
        currency}. `spend` is a decimal string with sub-cent precision; it is
        converted with Decimal and rounded half-up to integer cents (money
        rule, mirrors Twilio's price normalization). Meta spend is estimated
        and the current day is partial until it closes; re-syncs correct it via
        upsert. Raises MetaAdsNotConfiguredError when credentials are missing
        and httpx.HTTPError on transport/API failure — the caller maps both.
        """
        if not self.is_configured():
            raise MetaAdsNotConfiguredError()

        url = (
            f"https://graph.facebook.com/{GRAPH_API_VERSION}/"
            f"{self.account_path()}/insights"
        )
        params = {
            "fields": "spend,account_currency",
            "level": "account",
            "time_increment": "1",
            "time_range": json.dumps({"since": start_date, "until": end_date}),
            "access_token": self.access_token,
        }

        records: list[dict] = []
        # §6: account-insights rows are one per day inside the requested
        # window, so the result is bounded by the window itself. Stop paging
        # once we have that many rows so a misbehaving/looping `paging.next`
        # can never grow this list without bound.
        try:
            _start = date.fromisoformat(start_date)
            _end = date.fromisoformat(end_date)
            max_rows = max(0, (_end - _start).days + 1)
        except (ValueError, TypeError):
            max_rows = 0

        async with httpx.AsyncClient(timeout=30.0) as client:
            while url:
                resp = await client.get(url, params=params)
                # Surface Meta's structured error envelope instead of a bare
                # 4xx: the billing layer logs code/message/fbtrace_id so a
                # misconfigured token/ad account is diagnosable (the token is
                # redacted before the message leaves this method).
                if resp.status_code >= 400:
                    raise self._api_error(resp)

                try:
                    payload = resp.json()
                except ValueError as exc:
                    raise MetaAdsError(
                        "Meta returned a malformed (non-JSON) insights response."
                    ) from exc

                for row in payload.get("data", []):
                    normalized = self._normalize_spend_record(row)
                    if normalized is not None:
                        records.append(normalized)

                if max_rows and len(records) >= max_rows:
                    break

                # paging.next is an absolute URL with params baked in.
                url = (payload.get("paging") or {}).get("next")
                params = None

        return records

    def _redact(self, text: Optional[str]) -> Optional[str]:
        """Remove the access token from any Meta-supplied text before logging."""
        if not text:
            return text
        token = self.access_token
        if token and token in text:
            return text.replace(token, "***")
        return text

    def _api_error(self, response: "httpx.Response") -> MetaAdsAPIError:
        """Parse a non-2xx Graph response into a structured, redacted error."""
        code = error_subcode = fbtrace_id = None
        message: Optional[str] = None

        try:
            body = response.json()
        except ValueError:
            body = None

        if isinstance(body, dict):
            error = body.get("error")
            if isinstance(error, dict):
                message = error.get("message")
                code = error.get("code")
                error_subcode = error.get("error_subcode")
                fbtrace_id = error.get("fbtrace_id")

        if not message:
            # Fall back to the raw body (truncated) so there is always a clue.
            message = (response.text or "")[:300] or "Unknown Meta API error"

        return MetaAdsAPIError(
            status_code=response.status_code,
            code=code,
            error_subcode=error_subcode,
            message=self._redact(message),
            fbtrace_id=fbtrace_id,
        )

    @staticmethod
    def _normalize_spend_record(record: Any) -> Optional[dict]:
        """Map one raw insights row to the snapshot row shape (or None)."""
        if not isinstance(record, dict):
            return None

        usage_date = record.get("date_start") or record.get("date_stop")
        if not usage_date:
            return None

        raw_spend = record.get("spend") or "0"
        try:
            spend_cents = int(
                (Decimal(str(raw_spend)) * 100).quantize(
                    Decimal("1"), rounding=ROUND_HALF_UP
                )
            )
        except (InvalidOperation, ValueError):
            return None
        if spend_cents < 0:
            # Defensive: never persist a negative cost.
            return None

        return {
            "usage_date": str(usage_date),
            "spend_cents": spend_cents,
            "currency": record.get("account_currency") or "USD",
        }


# Shared MetaAdsService singleton (mirrors the TwilioService singleton above):
# instantiated lazily so importing this module has no side effects.
_meta_ads_singleton: Optional[MetaAdsService] = None


def get_meta_ads_service() -> MetaAdsService:
    """Return the shared MetaAdsService, constructing it on first use."""
    global _meta_ads_singleton
    if _meta_ads_singleton is None:
        _meta_ads_singleton = MetaAdsService()
    return _meta_ads_singleton
