"""
backend/twilio_integration/service.py

Telephony orchestration: TwilioService (API/token singleton) and CallService
(DB operations behind the Twilio webhooks and dialer endpoints).

All timestamps are written as ISO-8601 UTC TEXT via
datetime.now(timezone.utc).isoformat(). NOW()::text renders with a space
separator in the session TimeZone, which silently fails the lexicographic
window filters used by the analytics/dashboard queries.
"""

from __future__ import annotations

import asyncio
import logging
import os
import threading
import time
import uuid
from datetime import datetime, timedelta, timezone
from decimal import Decimal, ROUND_HALF_UP
from xml.sax.saxutils import escape as _xml_escape

from urllib.parse import urlencode

import asyncpg
import httpx
import jwt
from twilio.rest import Client
from twilio.jwt.access_token import AccessToken
from twilio.jwt.access_token.grants import VoiceGrant

from core.acquisition import (
    ACQUISITION_INBOUND,
    record_original_acquisition,
)
from core.db import transaction
from core.contact_guard import ContactGuard
from core.deps import ROLE_ADMIN, ROLE_MANAGER
from core.demo import DEMO_ORG_ID
from core.models import DEFAULT_VOICEMAIL_TTS_MESSAGE
from core.phone import phone_key
from core.time import parse_iso_utc
from db.seed import DEFAULT_ORG_ID
from db.system_lists import BUYER_CALLBACKS_LIST_ID, BUYER_NO_ANSWER_LIST_ID
from auth.service import SECRET_KEY, ALGORITHM
from communications.eligibility import (
    CHANNEL_CALL,
    PURPOSE_PROMOTIONAL,
    REASON_CAMPAIGN_RESTRICTED,
    REASON_CONSENT_REQUIRED,
    REASON_CONSENT_REVOKED,
    REASON_DELETED,
    REASON_DO_NOT_CONTACT,
    REASON_INACTIVE,
    REASON_NOT_FOUND,
    REASON_ORG_MISMATCH,
    REASON_SUPPRESSED,
    REASON_UNSUBSCRIBED,
    CommunicationEligibilityService,
    CommunicationSuppressed,
)
from communications.identity import CommunicationOrganizationService, PhoneIdentityService
from callbacks.service import CallbackService, callback_workflow_enabled, get_ring_config
from callbacks.reservations import ReservationService
from communications.obligations import ObligationConflict
from core.lead_events import record_initial_stage

logger = logging.getLogger(__name__)


# System no-answer queue slugs — a vocabulary copy that must stay in sync with
# db/seed.py, facebook_leads/schemas.py, and frontend api/client.ts. A dialed
# Facebook lead that hits voicemail keeps a DIALABLE redial queue (A-series
# decision 1, Option B), so AMD routes it there; every other prospect keeps
# the generic (batch-text-only) No Answer list.
FACEBOOK_LIST_ID = "prospect-facebook-list"
FACEBOOK_NO_ANSWER_LIST_ID = "prospect-facebook-no-answer-list"
PROSPECT_NO_ANSWER_LIST_ID = "prospect-no-answer-list"

# Known-prospect callbacks vs. the queue for missed inbound calls from numbers
# with no CRM match (not an agent, lead, or any other contact). Unknown callers
# are kept on their own list so operators can work them without mixing them
# into the callbacks of known prospects.
PROSPECT_CALLBACKS_LIST_ID = "prospect-callbacks-list"
PROSPECT_CALLBACKS_UNKNOWN_LIST_ID = "prospect-callbacks-unknown-list"

# Offline overflow. When no operator in the organization currently has a live
# WebRTC device, an inbound call is forwarded to the org's configured
# offline_forward_number (e.g. a partner's personal cell) instead of ringing
# browser clients that will never answer. The forwarded leg presents the
# Twilio number the caller dialed as its caller ID so the receiving cell
# recognises the business line.
#
# A presence row counts as "online" only while its heartbeat is this recent.
# The frontend heartbeats while its SDK device is registered; the TTL bounds
# how long a closed/crashed tab keeps counting as online when the clean
# "offline" beacon never arrives.
OFFLINE_FORWARD_TIMEOUT_SECONDS = 20
PRESENCE_TTL_SECONDS = 90


def _xml_attr(value: object) -> str:
    """
    Escape a value interpolated into TwiML (P2-5). xml.sax.saxutils.escape
    also converts '&' to '&amp;', which makes multi-param callback URLs in
    XML attributes well-formed; Twilio decodes them back on fetch.
    """
    return _xml_escape(str(value))


def _parse_iso(value: str | None) -> datetime | None:
    """Parse an ISO-8601 TEXT timestamp (with or without a trailing Z).

    Delegates to the canonical core.time.parse_iso_utc (audit PR 4 §3).
    """
    return parse_iso_utc(value)


def _display_name(row: dict) -> str:
    """Operator display name: 'First Last', falling back to the username."""
    full = f"{row.get('first_name') or ''} {row.get('last_name') or ''}".strip()
    return full or row.get("username") or "Unknown"


# ── Dispatch exception classification (Phase 2C uncertain outcomes) ──────────
# ONLY positively established pre-dispatch failures (handled by call-phase
# checks before the provider request) or definitive provider rejections with a
# structured HTTP status (4xx other than timeout/conflict/rate-limit) may mark
# a dispatch retryable. Exception class names and message text are NOT proof:
# JSON decode errors (ValueError), TypeError/KeyError, timeouts, connection
# errors, and arbitrary provider/parsing exceptions after the request was sent
# are always ambiguous and must be reconciled conservatively.
_AMBIGUOUS_HTTP_STATUSES = (408, 409, 425, 429)


def _extract_provider_http_status(exc: BaseException) -> int | None:
    for attr in ("status", "status_code", "http_status"):
        value = getattr(exc, attr, None)
        if value is not None:
            try:
                return int(value)
            except (TypeError, ValueError):
                pass
    response = getattr(exc, "response", None)
    if response is not None:
        for attr in ("status_code", "status"):
            value = getattr(response, attr, None)
            if value is not None:
                try:
                    return int(value)
                except (TypeError, ValueError):
                    pass
    return None


def _classify_provider_dispatch_exception(exc: BaseException) -> tuple[str, str]:
    """Return ``(outcome, reason)`` for an exception from participant create.

    Called only AFTER the durable ``dispatching`` marker means the provider
    request may have reached Twilio. ``"failed"`` is returned solely for a
    definitive structured provider rejection (HTTP 4xx excluding ambiguous
    statuses); every other exception is ``"uncertain"``.
    """
    status_code = _extract_provider_http_status(exc)
    if status_code is not None:
        if 400 <= status_code < 500 and status_code not in _AMBIGUOUS_HTTP_STATUSES:
            return "failed", f"provider_rejected_http_{status_code}"
        return "uncertain", f"provider_ambiguous_http_{status_code}"
    return "uncertain", "provider_outcome_unknown"


# Self-healing ceiling for the live-calls list. A session is flipped to
# 'ended' only by the Twilio conference-end webhook, and that webhook is
# best-effort: a signature mismatch from the TLS-terminating proxy
# (security.py reconstructs the external URL), transient backend downtime,
# or a Twilio delivery hiccup can silently drop it and strand the row as
# 'active' forever — the dashboard then shows ghost calls that ended long
# ago. 4h matches Twilio's own maximum call duration, so a session older
# than this is definitionally a ghost; list_active_calls auto-closes it so
# the live list reflects reality.
MAX_ACTIVE_CALL_DURATION = timedelta(hours=4)

# Minimum spacing between ghost-session sweeps. list_active_calls is polled by
# the live dashboard, and running the sweep UPDATE on every poll is pure write
# amplification; a 60s interval self-heals within a minute while collapsing a
# burst of polls into one UPDATE. Idempotent, so a rare race just sweeps twice.
ACTIVE_CALL_SWEEP_MIN_INTERVAL_SECONDS = 60
# None = never swept. A 0.0 sentinel misbehaves on freshly-booted hosts where
# time.monotonic() can still be under 60 seconds, silently skipping the first
# sweep (and leaving ghost sessions visible).
_last_active_call_sweep_at: float | None = None

# Voice Access Token lifetime. Twilio rejects tokens outside [60s, 24h] (the
# JWTTokenExpirationTooLong signaling error), and the frontend refreshes
# proactively via the SDK's `tokenWillExpire` event before `exp`, so 1h is the
# sweet spot: short enough to bound the blast radius of a leaked token, long
# enough that the refresh fetch (30s SDK margin) never races expiry.
VOICE_TOKEN_TTL_DEFAULT = 3600
VOICE_TOKEN_TTL_MIN = 60
VOICE_TOKEN_TTL_MAX = 86400


def get_voice_token_ttl_seconds() -> int:
    """
    Lifetime (seconds) for generated Voice tokens, from TWILIO_TOKEN_TTL.

    Clamped to Twilio's allowed [VOICE_TOKEN_TTL_MIN, VOICE_TOKEN_TTL_MAX]
    range; a malformed value silently falls back to the default (defensive
    normalization at the config boundary). The router surfaces the same value
    as `expires_in` so the frontend knows the exact validity window without
    decoding the JWT.
    """
    raw = os.getenv("TWILIO_TOKEN_TTL")
    if raw:
        try:
            ttl = int(raw)
        except ValueError:
            ttl = VOICE_TOKEN_TTL_DEFAULT
    else:
        ttl = VOICE_TOKEN_TTL_DEFAULT
    return max(VOICE_TOKEN_TTL_MIN, min(VOICE_TOKEN_TTL_MAX, ttl))


class CampaignDispatchSkipped(Exception):
    """A prefetched campaign/adhoc contact became ineligible before provider dispatch."""

    def __init__(self, reason: str, detail: str):
        super().__init__(detail)
        self.reason = reason
        self.detail = detail


class TwilioService:
    def __init__(self):
        # Base credentials
        self.account_sid = os.getenv("TWILIO_ACCOUNT_SID")
        self.auth_token = os.getenv("TWILIO_AUTH_TOKEN")
        
        # API Keys for generating WebRTC Voice tokens securely
        self.api_key = os.getenv("TWILIO_API_KEY")
        self.api_secret = os.getenv("TWILIO_API_SECRET")
        
        # TwiML App (handles webhook routing for browser calls)
        self.twiml_app_sid = os.getenv("TWILIO_TWIML_APP_SID")
        
        # Messaging Service (Rule 3: Number Pool for A2P 10DLC)
        self.messaging_service_sid = os.getenv("TWILIO_MESSAGING_SERVICE_SID")
        
        self.client = Client(self.account_sid, self.auth_token)

        # State tracker for round-robin rotation
        self._caller_id_index = 0

    def get_active_caller_ids(self) -> list[str]:
        """Returns the list of currently configured Twilio caller IDs."""
        raw_ids = os.getenv("TWILIO_CALLER_IDS") or os.getenv("TWILIO_CALLER_ID", "")
        return [num.strip() for num in raw_ids.split(",") if num.strip()]

    def get_next_caller_id(self) -> str:
        """Rotates through available TWILIO_CALLER_IDS in round-robin sequence."""
        raw_ids = os.getenv("TWILIO_CALLER_IDS") or os.getenv("TWILIO_CALLER_ID", "")
        numbers = [num.strip() for num in raw_ids.split(",") if num.strip()]
        
        if not numbers:
            raise ValueError("No TWILIO_CALLER_IDS or TWILIO_CALLER_ID configured in environment.")

        selected_number = numbers[self._caller_id_index % len(numbers)]
        self._caller_id_index = (self._caller_id_index + 1) % len(numbers)
        return selected_number

    def generate_voice_token(self, identity: str, ttl: int | None = None) -> str:
        """
        Generates a token for the Preact frontend JS SDK to make/receive
        browser calls. `ttl` overrides the TWILIO_TOKEN_TTL default (used by
        the token endpoint to echo `expires_in` to the client).

        When Twilio credentials are unset (local dev), returns a mock JWT
        signed with the app's own SECRET_KEY instead of raising — the
        frontend voice context switches into its simulated-call mode.
        """
        if not self.is_configured():
            return self._generate_mock_token(
                identity, ttl if ttl is not None else get_voice_token_ttl_seconds()
            )

        token = AccessToken(
            self.account_sid,
            self.api_key,
            self.api_secret,
            identity=identity,
            ttl=ttl if ttl is not None else get_voice_token_ttl_seconds(),
        )

        voice_grant = VoiceGrant(
            outgoing_application_sid=self.twiml_app_sid,
            incoming_allow=True
        )
        token.add_grant(voice_grant)
        return token.to_jwt()

    def _generate_mock_token(self, identity: str, ttl: int) -> str:
        """
        Mock voice token for dev environments without Twilio credentials.
        Signed with the app's own SECRET_KEY/ALGORITHM so it is a valid
        JWT; the token endpoint's JSON `mock` flag (not the payload) is
        what switches the frontend into simulated-call mode.
        """
        now = datetime.now(timezone.utc)
        payload = {
            "sub": identity,
            "mock": True,
            "iat": now,
            "exp": now + timedelta(seconds=ttl),
            "jti": str(uuid.uuid4()),
        }
        return jwt.encode(payload, SECRET_KEY, algorithm=ALGORITHM)

    async def send_sms_async(
        self,
        to: str,
        body: str = "",
        *,
        media_urls: list[str] | None = None,
        client: "httpx.AsyncClient | None" = None,
        from_number: str | None = None,
    ) -> str:
        """
        Send one message through the Messaging Service pool via async httpx
        (never blocking — the backend is async end-to-end).

        `media_urls` turns the message into an MMS: each URL is sent as a
        repeated `MediaUrl` form field (Twilio fetches each URL itself, so the
        caller passes publicly fetchable URLs — an R2 presigned GET URL).
        `body` is optional when media is present (image-only messages). Twilio
        accepts up to 10 media URLs per message; the caller caps at that.

        Status callbacks: when a Messaging Service SID is present the
        delivery updates come from the single console-level Messaging Service
        Delivery Status Callback — the per-message StatusCallback is
        deliberately OMITTED so Twilio never posts the same transition twice
        (the duplicate-callback storm). Only a deployment without a Messaging
        Service falls back to a per-message StatusCallback.

        `client` lets a batch run share ONE httpx.AsyncClient across every
        send instead of opening a connection pool per message. When omitted a
        short-lived client is created and closed here.

        Mock mode when credentials are absent (dev / tests): logs a
        [MOCK TWILIO] line with the number redacted (PII) and returns a fake
        sid so the conversation rows are written at zero cost.
        """
        self.last_message_from: str | None = None
        self.last_message_provider_status: str | None = None
        if not self.is_configured():
            # P2-7: phone numbers are PII — the log line never carries the To.
            logger.info("[MOCK TWILIO] SMS to <redacted>")
            # Mock provider accepts immediately; Phase 2E local QA should show
            # a completed "Sent" state (real Twilio callbacks drive delivery).
            self.last_message_provider_status = "sent"
            return f"mock_{uuid.uuid4()}"

        url = (
            f"https://api.twilio.com/2010-04-01/Accounts/"
            f"{self.account_sid}/Messages.json"
        )
        # A list of pairs (not a dict) so MediaUrl can repeat — a dict can only
        # carry one value per key and Twilio needs one field per attachment.
        data: list[tuple[str, str]] = [("To", to)]
        use_explicit_from = bool(from_number and self.is_configured())
        if use_explicit_from:
            # Continuity: reply from the company number that received the
            # latest inbound exchange when available. Twilio cannot combine
            # From + MessagingServiceSid, so an explicit From registers the
            # per-message status callback below.
            data.append(("From", str(from_number)))
        elif self.messaging_service_sid:
            data.append(("MessagingServiceSid", self.messaging_service_sid))
        if body:
            data.append(("Body", body))
        for media_url in (media_urls or []):
            data.append(("MediaUrl", media_url))
        if not self.messaging_service_sid or use_explicit_from:
            # Bare-number/explicit-From deployment: no Messaging Service
            # callback applies, so register the per-message StatusCallback.
            base_url = os.getenv(
                "BACKEND_URL", "https://dba-systems-backend.onrender.com"
            ).rstrip("/")
            data.append(("StatusCallback", f"{base_url}/api/twilio/webhooks/sms-status"))

        owns_client = client is None
        active_client = client or httpx.AsyncClient(timeout=30.0)
        try:
            # Encode the form body ourselves: httpx 0.28 rejects a list-of-tuples
            # `data=` on AsyncClient ("Attempted to send an sync request...") and
            # a dict cannot repeat MediaUrl, so urlencode the pairs and post the
            # raw body with the explicit form content type.
            resp = await active_client.post(
                url,
                content=urlencode(data),
                headers={"Content-Type": "application/x-www-form-urlencoded"},
                auth=(self.account_sid, self.auth_token),
            )
            resp.raise_for_status()
            payload = resp.json()
            self.last_message_from = payload.get("from") or None
            self.last_message_provider_status = payload.get("status") or None
            return payload["sid"]
        finally:
            if owns_client:
                await active_client.aclose()

    async def fetch_media(self, media_url: str) -> tuple[str, bytes] | None:
        """
        Download one inbound MMS attachment from its Twilio API URL.

        Twilio enforces HTTP Basic Auth on the initial request, then redirects
        (307) to an S3/CDN URL carrying its own presigned query credentials. We
        send the account credentials on the INITIAL request only and let httpx
        follow the redirect: httpx strips the Authorization header on a
        cross-origin redirect by design, so the presigned S3 leg authenticates
        with its query string instead of (wrongly) re-presenting Basic auth
        (which S3 would reject with SignatureDoesNotMatch). `follow_redirects`
        must therefore stay True and no request hook may re-inject Authorization.

        Returns (content_type, bytes), or None in mock mode (no credentials).
        """
        if not self.is_configured():
            return None
        async with httpx.AsyncClient(timeout=60.0, follow_redirects=True) as client:
            resp = await client.get(
                media_url, auth=(self.account_sid, self.auth_token)
            )
            resp.raise_for_status()
            content_type = resp.headers.get("content-type") or "application/octet-stream"
            return content_type, resp.content

    async def delete_media(self, message_sid: str, media_sid: str) -> bool:
        """
        Delete one stored MMS attachment from Twilio after it is safely in R2.

        Keeps Twilio media storage at zero: the bytes live in our own bucket
        once ingested, so the Twilio copy is purged immediately. Best-effort —
        a 404 (already gone) counts as success; transport failures return False
        (the caller logs and moves on).
        """
        if not self.is_configured():
            return False
        url = (
            f"https://api.twilio.com/2010-04-01/Accounts/{self.account_sid}"
            f"/Messages/{message_sid}/Media/{media_sid}.json"
        )
        try:
            async with httpx.AsyncClient(timeout=30.0) as client:
                resp = await client.delete(
                    url, auth=(self.account_sid, self.auth_token)
                )
                return resp.status_code in (200, 204, 404)
        except Exception:
            logger.warning("[WARNING] Failed to delete Twilio media (best-effort)")
            return False

    def delete_recording(self, recording_sid: str) -> bool:
        """Deletes a recording file from Twilio storage to prevent unnecessary storage costs."""
        try:
            self.client.recordings(recording_sid).delete()
            # No emoji: the wastebasket + variation selector's UTF-8 bytes
            # break cp1252-locale tooling (see main.py [WARNING] note).
            logger.info("Twilio recording %s successfully deleted.", recording_sid)
            return True
        except Exception:
            # [WARNING] tag is ASCII-only (see main.py note on emoji bytes
            # breaking cp1252-locale tooling).
            logger.exception("[WARNING] Failed to delete Twilio recording %s", recording_sid)
            return False

    async def fetch_recording_audio(self, recording_sid: str, range_header: str | None = None) -> tuple[int, bytes]:
        """
        Fetch a recording MP3 from the Twilio API with Account SID / Auth Token
        authentication. Forwards a Range header when the browser is seeking.
        Returns (status_code, content).
        """
        url = f"https://api.twilio.com/2010-04-01/Accounts/{self.account_sid}/Recordings/{recording_sid}.mp3"

        headers = {}
        if range_header:
            headers["Range"] = range_header

        async with httpx.AsyncClient() as client:
            resp = await client.get(url, auth=(self.account_sid, self.auth_token), headers=headers)
            return resp.status_code, resp.content

    def is_configured(self) -> bool:
        """True when the base REST credentials exist (mock mode otherwise)."""
        return bool(self.account_sid and self.auth_token)

    async def fetch_usage_records(
        self,
        category: str,
        start_date: str,
        end_date: str,
    ) -> list[dict]:
        """
        Fetch daily usage records for one category from the Twilio Usage
        Records API (GET /2010-04-01/Accounts/{sid}/Usage/Records/Daily.json)
        for the inclusive [start_date, end_date] window (YYYY-MM-DD, GMT).

        Used by the Billing module (billing/service.py) — cross-domain calls
        go through this service, never raw httpx from another domain. Async
        httpx is used instead of the synchronous twilio.rest.Client to keep
        the backend async end-to-end.

        Returns one normalized dict per day:
            category, usage_date, usage_quantity (decimal string, exactly as
            Twilio returns it), usage_unit, usage_count (int | None),
            price_cents (int), description.

        Twilio's `price` is a USD decimal string with sub-cent precision
        (e.g. "1.23456"); it is converted with Decimal and rounded half-up
        to integer cents — never float math (money rule). Usage data lags
        (minutes to hours) and the current day is partial until the day
        closes; re-syncs correct it via upsert.

        Raises RuntimeError when credentials are missing, httpx.HTTPError on
        transport/API failure — the caller maps both to RFC 7807 responses.
        """
        if not self.is_configured():
            raise RuntimeError("Twilio credentials not configured (TWILIO_ACCOUNT_SID / TWILIO_AUTH_TOKEN).")

        url = f"https://api.twilio.com/2010-04-01/Accounts/{self.account_sid}/Usage/Records/Daily.json"
        params = {
            "Category": category,
            "StartDate": start_date,
            "EndDate": end_date,
            "PageSize": 1000,
        }

        records: list[dict] = []
        async with httpx.AsyncClient(timeout=30.0) as client:
            while url:
                resp = await client.get(
                    url,
                    params=params,
                    auth=(self.account_sid, self.auth_token),
                )
                resp.raise_for_status()
                payload = resp.json()

                for record in payload.get("usage_records", []):
                    records.append(self._normalize_usage_record(record))

                # Paginate: next_page_uri is a path relative to the API host.
                next_page_uri = payload.get("next_page_uri")
                url = f"https://api.twilio.com{next_page_uri}" if next_page_uri else None
                params = None  # query params are baked into next_page_uri

        return records

    @staticmethod
    def _normalize_usage_record(record: dict) -> dict:
        """Map one raw Twilio usage record to the snapshot row shape."""
        raw_price = record.get("price") or "0"
        price_cents = int(
            (Decimal(str(raw_price)) * 100).quantize(Decimal("1"), rounding=ROUND_HALF_UP)
        )

        raw_count = record.get("count")
        try:
            usage_count = int(raw_count) if raw_count is not None else None
        except (TypeError, ValueError):
            usage_count = None

        return {
            "category": record.get("category", ""),
            # Daily records span a single day: start_date == end_date.
            "usage_date": record.get("start_date", ""),
            "usage_quantity": record.get("usage"),
            "usage_unit": record.get("usage_unit"),
            "usage_count": usage_count,
            "price_cents": price_cents,
            "description": record.get("description"),
        }


# Shared TwilioService singleton. Instantiated lazily so importing this module
# has no side effects; reusing one instance preserves the round-robin caller
# ID rotation state across requests. main.py's lifespan eagerly constructs it
# at startup so concurrent first requests cannot race construction; the lock
# here keeps a direct (test/script) first use from racing too.
_twilio_singleton: TwilioService | None = None
_twilio_singleton_lock = threading.Lock()


def get_twilio_service() -> TwilioService:
    """Return the shared TwilioService, creating it on first use."""
    global _twilio_singleton
    if _twilio_singleton is None:
        with _twilio_singleton_lock:
            if _twilio_singleton is None:
                _twilio_singleton = TwilioService()
    return _twilio_singleton


# TwiML returned when an inbound call goes unanswered: voicemail greeting.
VOICEMAIL_TWIML = """<?xml version="1.0" encoding="UTF-8"?>
<Response>
    <Say>Thank you for calling Driven By Assets. Please leave a message after the tone.</Say>
    <Record maxLength="120" action="/api/twilio/webhooks/voicemail" />
</Response>"""

# Same greeting without the <Record> verb: returned when the org has disabled
# call recording. Twilio bills recording minutes when <Record> executes even
# if the callback is never consumed, so the verb must be omitted entirely.
VOICEMAIL_TWIML_NO_RECORD = """<?xml version="1.0" encoding="UTF-8"?>
<Response>
    <Say>Thank you for calling Driven By Assets. Please leave a message after the tone.</Say>
</Response>"""

EMPTY_TWIML = "<Response></Response>"

# Returned when the dial-time scope backstop rejects an out-of-scope call:
# the WebRTC caller hears the message instead of being bridged to the PSTN.
SCOPE_REJECT_TWIML = (
    '<?xml version="1.0" encoding="UTF-8"?>'
    "<Response><Say>Your account is not permitted to dial this record.</Say><Hangup/></Response>"
)

# Returned when the resolved dial target has opted out (SMS do_not_contact):
# the same fail-closed backstop as SCOPE_REJECT_TWIML, so a contact that
# replied STOP cannot be called until they reply START/YES to re-enable.
DNC_BLOCKED_TWIML = (
    '<?xml version="1.0" encoding="UTF-8"?>'
    "<Response><Say>This number has opted out and cannot be called. "
    "Reply START to re-enable messaging and calls.</Say><Hangup/></Response>"
)


class CallService:
    """
    Telephony orchestration service.

    Owns every database operation behind the Twilio webhooks and dialer
    endpoints (sticky caller IDs, call_logs, list moves, caller lookup,
    dispositions) plus TwiML construction; the router only parses form
    payloads and wraps the results in XML Responses.
    """

    def __init__(self, db: asyncpg.Connection, twilio: TwilioService | None = None):
        self.db = db
        self.twilio = twilio or get_twilio_service()

    async def _recordings_enabled(self, organization_id: str | None) -> bool:
        """
        Whether Twilio call recording is enabled for the calling organization.

        A NULL/unknown org (seeded org-less operators, inbound calls from
        unknown numbers) resolves to the default org's row; a missing org row
        counts as enabled — the pre-toggle default (migration 016 DEFAULT 1),
        so enabling the feature never changes existing recording behavior.
        """
        row = await self.db.fetchrow(
            "SELECT call_recordings_enabled FROM organizations WHERE id = $1",
            organization_id or DEFAULT_ORG_ID,
        )
        return bool(row["call_recordings_enabled"]) if row else True

    async def _voicemail_drop_settings(
        self, organization_id: str | None
    ) -> tuple[bool, str]:
        """
        (auto_tts_enabled, tts_message) for the calling organization's
        voicemail drop.

        A NULL/unknown org resolves to the default org's row; a missing org
        row (or blank script) falls back to the pre-toggle defaults —
        auto-TTS on with DEFAULT_VOICEMAIL_TTS_MESSAGE (migration 032 DEFAULTs
        preserve the previously hard-coded behavior).
        """
        row = await self.db.fetchrow(
            """
            SELECT auto_tts_voicemail_enabled, voicemail_tts_message
            FROM organizations WHERE id = $1
            """,
            organization_id or DEFAULT_ORG_ID,
        )
        if not row:
            return True, DEFAULT_VOICEMAIL_TTS_MESSAGE
        enabled = bool(row["auto_tts_voicemail_enabled"])
        message = (row["voicemail_tts_message"] or "").strip() or DEFAULT_VOICEMAIL_TTS_MESSAGE
        return enabled, message

    # ══════════════════════════════════════════════════════════════════════════
    # WebRTC presence + offline-call forwarding
    # ══════════════════════════════════════════════════════════════════════════

    async def set_presence(
        self, operator_id: str | None, organization_id: str | None, online: bool
    ) -> None:
        """
        Upsert one operator's WebRTC device presence heartbeat.

        Called by the frontend while its Voice SDK device is registered and
        when it unregisters/unloads. A row is interpreted as "online" only
        while is_online = 1 AND last_seen_at is within PRESENCE_TTL_SECONDS, so
        an unclean disconnect stops counting as online on its own.
        """
        if not operator_id:
            return
        await self.db.execute(
            """
            INSERT INTO operator_presence (
                operator_id, organization_id, is_online, last_seen_at
            )
            VALUES ($1, $2, $3, $4)
            ON CONFLICT (operator_id) DO UPDATE SET
                organization_id = EXCLUDED.organization_id,
                is_online = EXCLUDED.is_online,
                last_seen_at = EXCLUDED.last_seen_at
            """,
            str(operator_id),
            organization_id,
            1 if online else 0,
            datetime.now(timezone.utc).isoformat(),
        )

    async def has_online_operator(self, organization_id: str | None) -> bool:
        """
        True when any INBOUND-CALL-ELIGIBLE operator in the organization has a
        fresh "online" presence.

        Only operators with operators.receives_inbound_calls = 1 count — an
        app/ops admin who has opted out never blocks offline forwarding, so a
        call still reaches the configured forward cell while they are online.
        A NULL/unknown org resolves to the default org, mirroring
        _recordings_enabled / _voicemail_drop_settings so unknown-caller calls
        use the same tenant's overflow settings.
        """
        cutoff = (
            datetime.now(timezone.utc) - timedelta(seconds=PRESENCE_TTL_SECONDS)
        ).isoformat()
        row = await self.db.fetchval(
            """
            SELECT 1
            FROM operator_presence p
            JOIN operators o ON o.id = p.operator_id
            WHERE p.organization_id = $1
              AND p.is_online = 1
              AND p.last_seen_at > $2
              AND o.deleted_at IS NULL
              AND COALESCE(o.is_active, 1) = 1
              AND COALESCE(o.receives_inbound_calls, 1) = 1
            LIMIT 1
            """,
            organization_id or DEFAULT_ORG_ID,
            cutoff,
        )
        return row is not None

    async def _offline_forward_number(self, organization_id: str | None) -> str | None:
        """
        The org's configured offline-forward number, or None when unset.

        A blank/NULL stored value (or a missing org row) means the overflow is
        disabled and the inbound call follows the normal client-ring path.
        """
        row = await self.db.fetchrow(
            "SELECT offline_forward_number FROM organizations WHERE id = $1",
            organization_id or DEFAULT_ORG_ID,
        )
        if not row:
            return None
        return (row["offline_forward_number"] or "").strip() or None

    @staticmethod
    def _offline_forward_twiml(
        to_number: str | None, forward_number: str, *, stage: str | None = None
    ) -> str:
        """
        TwiML that dials the offline-forward number (a PSTN cell) directly.

        callerId is the Twilio number the caller dialed (the inbound request's
        `To`) — a valid caller ID by Twilio's rules and exactly what the
        receiving cell recognises as the business line. The `action` points at
        the standard fallback so an unanswered forward still plays voicemail
        and lands the caller on the Callbacks list.
        """
        caller_id_attr = f' callerId="{_xml_attr(to_number)}"' if to_number else ""
        action = "/api/twilio/webhooks/voice/fallback"
        if stage:
            action += f"?stage={_xml_attr(stage)}"
        return f"""<?xml version="1.0" encoding="UTF-8"?>
<Response>
    <Dial{caller_id_attr} timeout="{OFFLINE_FORWARD_TIMEOUT_SECONDS}" action="{action}">
        <Number>{_xml_attr(forward_number)}</Number>
    </Dial>
</Response>"""

    # ══════════════════════════════════════════════════════════════════════════
    # Phase 2C staged inbound routing / availability
    # ══════════════════════════════════════════════════════════════════════════

    async def _resolve_receiving_organization(self, to_number: str | None) -> str | None:
        return await CommunicationOrganizationService(self.db).resolve_inbound(to_number)

    async def _record_unmapped_intake(
        self, *, call_sid: str | None, from_number: str | None, to_number: str | None
    ) -> None:
        """Persist a restricted intake exception and alert platform admins."""
        try:
            await CommunicationOrganizationService(self.db).record_intake_exception(
                channel="call",
                reason="unmapped_or_ambiguous_receiving_number",
                provider_sid=call_sid,
                from_phone=from_number,
                to_phone=to_number,
            )
        except Exception:
            logger.exception("Failed to record unmapped receiving-number intake exception")
        try:
            from notifications.service import NotificationService
            from db.seed import DEFAULT_ORG_ID

            admin_rows = await self.db.fetch(
                """
                SELECT id FROM operators
                WHERE deleted_at IS NULL AND is_active = 1
                  AND LOWER(role) = 'admin'
                """
            )
            recipients = [str(r["id"]) for r in admin_rows or []]
            if recipients:
                await NotificationService(self.db).emit(
                    event_type="communication.intake_exception",
                    organization_id=DEFAULT_ORG_ID,
                    title="Unmapped inbound phone number",
                    body=(
                        "An inbound call reached a receiving number without a verified "
                        "organization mapping and was not routed. Review the intake exception."
                    ),
                    entity_type="call",
                    entity_id=call_sid or str(uuid.uuid4()),
                    link="/calls?tab=restricted",
                    recipient_operator_ids=recipients,
                )
        except Exception:
            logger.exception("Failed to emit unmapped intake alert")

    async def _available_inbound_operators(
        self, organization_id: str | None, contact_type: str | None = None
    ) -> list[dict]:
        """Inbound-enabled, online, idle operators with fresh presence, filtered
        by applicable communication access scopes for known contacts.

        Unknown callers (contact_type None) preserve authorized general inbound
        handling: active account + inbound enabled + available browser + idle.
        Known agent/buyer/seller contacts additionally require the matching
        agent/buyer/prospect dialer access scope (admins bypass domain flags).
        Availability includes fresh browser presence and not already on a call
        (active outbound session or inbound/return occupancy lock).
        """
        if not organization_id:
            return []
        now = datetime.now(timezone.utc)
        cutoff = (now - timedelta(seconds=PRESENCE_TTL_SECONDS)).isoformat()
        now_iso = now.isoformat()
        await self.db.execute(
            """
            DELETE FROM operator_call_occupancy
            WHERE expires_at IS NOT NULL AND expires_at <= $1
            """,
            now_iso,
        )
        rows = await self.db.fetch(
            """
            SELECT o.id, o.username, o.first_name, o.last_name, o.role,
                   o.prospect_dialer_access, o.agent_dialer_access,
                   o.buyer_dialer_access, o.receives_inbound_calls
            FROM operators o
            JOIN operator_presence p ON p.operator_id = o.id
            WHERE o.organization_id = $1
              AND o.deleted_at IS NULL
              AND COALESCE(o.is_active, 1) = 1
              AND COALESCE(o.receives_inbound_calls, 1) = 1
              AND p.organization_id = $1
              AND p.is_online = 1
              AND p.last_seen_at > $2
              AND NOT EXISTS (
                  SELECT 1 FROM active_call_sessions s
                  WHERE s.operator_id = o.id
                    AND s.status = 'active'
                    AND s.deleted_at IS NULL
              )
              AND NOT EXISTS (
                  SELECT 1 FROM operator_call_occupancy oc
                  WHERE oc.operator_id = o.id
                    AND oc.expires_at > $3
              )
            ORDER BY o.username ASC
            """,
            organization_id, cutoff, now_iso,
        )
        available: list[dict] = []
        for raw in rows or []:
            row = dict(raw)
            role = str(row.get("role") or "").lower()
            if role == ROLE_ADMIN:
                available.append(row)
                continue
            if contact_type == "agent":
                allowed = bool(row.get("agent_dialer_access"))
            elif contact_type == "buyer":
                allowed = bool(row.get("buyer_dialer_access"))
            elif contact_type == "lead":
                allowed = bool(row.get("prospect_dialer_access"))
            else:
                allowed = True  # general inbound handling for unknown callers
            if allowed:
                available.append(row)
        return available

    async def _open_callback_assignee_for_inbound(
        self,
        *,
        organization_id: str | None,
        phone: str | None,
        contact_type: str | None,
        contact_id: str | None,
        allow_unknown_context: bool = False,
    ) -> str | None:
        if not organization_id or not phone:
            return None
        pk = phone_key(phone)
        context_key = f"{contact_type}:{contact_id}" if contact_type and contact_id else ""
        if not context_key and not allow_unknown_context:
            return None
        row = await self.db.fetchrow(
            """
            SELECT assigned_operator_id
            FROM communication_obligations
            WHERE organization_id = $1 AND phone_key = $2 AND context_key = $3
              AND kind = 'callback'
              AND state IN ('needs_callback', 'scheduled')
              AND assigned_operator_id IS NOT NULL
            ORDER BY CASE WHEN state = 'scheduled' THEN 0 ELSE 1 END, created_at ASC
            LIMIT 1
            """,
            organization_id, pk, context_key,
        )
        return row.get("assigned_operator_id") if row else None

    async def _preferred_inbound_username(
        self,
        *,
        organization_id: str | None,
        phone: str | None,
        contact_type: str | None,
        contact_id: str | None,
        relationship_owner_id: str | None,
        available: list[dict],
        allow_unknown_context: bool = False,
    ) -> str | None:
        """First available preferred individual (callback assignee -> owner)."""
        if not available:
            return None
        available_by_id = {str(r["id"]): r for r in available}
        assignee = await self._open_callback_assignee_for_inbound(
            organization_id=organization_id, phone=phone,
            contact_type=contact_type, contact_id=contact_id,
            allow_unknown_context=allow_unknown_context,
        )
        if assignee and assignee in available_by_id:
            return available_by_id[assignee]["username"]
        if relationship_owner_id and relationship_owner_id in available_by_id:
            return available_by_id[relationship_owner_id]["username"]
        return None

    async def _stage_dial_twiml(
        self,
        usernames: list[str],
        *,
        timeout_seconds: int,
        stage: str,
        to_number: str | None,
        record_calls: bool,
        recording_callback: str,
    ) -> str:
        action = f"/api/twilio/webhooks/voice/fallback?stage={_xml_attr(stage)}"
        record_attr = ""
        if record_calls:
            record_attr = (
                f' record="record-from-answer"'
                f' recordingStatusCallback="{_xml_attr(recording_callback)}"'
            )
        clients = "\n".join(
            f'        <Client>{_xml_attr(username)}</Client>'
            for username in usernames if username
        )
        return f"""<?xml version="1.0" encoding="UTF-8"?>
<Response>
    <Dial timeout="{int(timeout_seconds)}" action="{action}"{record_attr}>
{clients}
    </Dial>
</Response>"""

    @staticmethod
    def _empty_twiml() -> str:
        return '<?xml version="1.0" encoding="UTF-8"?><Response></Response>'

    @staticmethod
    def _unavailable_twiml() -> str:
        return (
            '<?xml version="1.0" encoding="UTF-8"?>'
            '<Response><Say>This number is not configured to receive calls.</Say><Hangup/></Response>'
        )

    def _recording_callback_url(
        self, lead_id: str | None, agent_id: str | None, buyer_id: str | None
    ) -> str:
        params = []
        if lead_id:
            params.append(f"lead_id={lead_id}")
        if agent_id:
            params.append(f"agent_id={agent_id}")
        if buyer_id:
            params.append(f"buyer_id={buyer_id}")
        query_str = f"?{'&'.join(params)}" if params else ""
        base_url = os.getenv("BACKEND_URL", "https://dba-systems-backend.onrender.com").rstrip("/")
        return f"{base_url}/api/twilio/webhooks/recording{query_str}"

    async def opt_out_by_phone(self, from_number: str) -> None:
        """Permanently flag a lead as do-not-contact (Rule 4)."""
        await self.db.execute(
            "UPDATE leads SET do_not_contact = 1 WHERE owner_phone = $1",
            from_number
        )
        # Persist canonical phone suppression so duplicate records and
        # reimports stay suppressed even if no lead row matched.
        eligibility = CommunicationEligibilityService(self.db)
        for channel in (CHANNEL_CALL, "sms"):
            await eligibility.record_suppression(
                channel=channel,
                address=from_number,
                reason="sms_opt_out",
                source="twilio_inbound",
                scope="all",
                organization_id=None,
                created_by="twilio_inbound",
            )
        # P2-7: phone numbers are PII — log the event without the number.
        logger.info("Opt-out processed for inbound SMS sender")

    async def _dnc_by_phone(self, to_number: str | None):
        """
        Resolve a dial target by phone (leads -> agents -> buyers) and return
        its do_not_contact flag row. Delegates to the shared ContactGuard
        (audit PR 4 §4) so the resolve-by-phone + flag check lives in one place.
        """
        return await ContactGuard(self.db).resolve(to_number)

    async def _operator_uuid(
        self, db, operator_ref: str | None, organization_id: str | None = None
    ) -> str | None:
        """Resolve a username-or-UUID operator reference to its stable UUID."""
        if not operator_ref:
            return None
        row = await db.fetchrow(
            """
            SELECT id FROM operators
            WHERE (id = $1 OR LOWER(username) = LOWER($1))
              AND deleted_at IS NULL
              AND ($2::TEXT IS NULL OR organization_id = $2)
            LIMIT 1
            """,
            str(operator_ref),
            organization_id,
        )
        return row.get("id") if row else None

    async def _entity_snapshot(
        self,
        db,
        *,
        lead_id: str | None = None,
        agent_id: str | None = None,
        buyer_id: str | None = None,
    ) -> dict:
        """Fetch available factual call snapshot fields for a linked entity."""
        if agent_id:
            row = await db.fetchrow(
                """
                SELECT organization_id, owner_operator_id AS relationship_owner_operator_id,
                       phone AS contact_phone, full_name AS contact_name
                FROM agents WHERE id = $1
                """,
                str(agent_id),
            )
            return dict(row) if row else {}
        if buyer_id:
            row = await db.fetchrow(
                """
                SELECT organization_id,
                       assigned_representative_id AS relationship_owner_operator_id,
                       phone AS contact_phone, full_name AS contact_name
                FROM buyers WHERE id = $1
                """,
                str(buyer_id),
            )
            return dict(row) if row else {}
        if lead_id:
            row = await db.fetchrow(
                """
                SELECT l.organization_id,
                       COALESCE(
                           NULLIF(l.assigned_representative_id, ''),
                           la.owner_operator_id
                       ) AS relationship_owner_operator_id,
                       l.owner_phone AS contact_phone,
                       COALESCE(NULLIF(l.owner_name, ''), l.address) AS contact_name
                FROM leads l
                LEFT JOIN agents la ON la.id = l.agent_id
                WHERE l.id = $1
                """,
                str(lead_id),
            )
            return dict(row) if row else {}
        return {}

    async def _duplicate_outbound_twiml(self, call_sid: str | None) -> str:
        """Idempotent TwiML for a replayed outbound request.

        A previously processed agent CallSid must never create a second
        customer leg. If the original session is still live the browser joins
        the existing conference; otherwise empty TwiML is returned.
        """
        if call_sid:
            existing_session = await self.db.fetchrow(
                """
                SELECT id FROM active_call_sessions
                WHERE agent_call_sid = $1 AND status = 'active' AND deleted_at IS NULL
                ORDER BY started_at DESC LIMIT 1
                """,
                call_sid,
            )
            if existing_session:
                conf_name = f"conf_{existing_session['id']}"
                return f"""<?xml version="1.0" encoding="UTF-8"?>
<Response>
    <Dial>
        <Conference startConferenceOnEnter="true" endConferenceOnExit="true" waitUrl="" beep="false">
            {conf_name}
        </Conference>
    </Dial>
</Response>"""
        return self._empty_twiml()

    @staticmethod
    def _execute_rowcount(status: object) -> int:
        try:
            return int(str(status).split()[-1])
        except (ValueError, IndexError):
            return 0

    async def _fail_outbound_dispatch(
        self, call_sid: str | None, reservation_id: str | None, reason: str
    ) -> None:
        """Mark a confirmed pre-dispatch/rejected claim as failed (retryable)."""
        if not call_sid:
            return
        await self.db.execute(
            """
            UPDATE call_logs
            SET outbound_dispatch_state = 'failed',
                outbound_dispatch_failed_at = $3,
                outbound_dispatch_failure_reason = $4
            WHERE call_sid = $1
              AND outbound_dispatch_state IN ('initiating', 'dispatching')
              AND outbound_dispatch_reservation_id IS NOT DISTINCT FROM $2
            """,
            call_sid, reservation_id,
            datetime.now(timezone.utc).isoformat(), reason,
        )

    async def _mark_outbound_dispatching(
        self, db, call_sid: str, reservation_id: str | None
    ) -> bool:
        """Durably record that the provider request is about to be sent.

        This commit MUST happen before the provider network call so a crash
        after the provider accepted the participant leaves a non-retryable
        ``dispatching`` marker instead of the pre-dispatch ``initiating`` state.
        """
        now = datetime.now(timezone.utc).isoformat()
        result = await db.execute(
            """
            UPDATE call_logs
            SET outbound_dispatch_state = 'dispatching',
                outbound_dispatch_requested_at = $3
            WHERE call_sid = $1
              AND outbound_dispatch_state = 'initiating'
              AND outbound_dispatch_reservation_id IS NOT DISTINCT FROM $2
            """,
            call_sid, reservation_id, now,
        )
        return self._execute_rowcount(result) > 0

    async def _mark_dispatch_initiated_from_evidence(
        self, agent_call_sid: str | None, source: str
    ) -> None:
        """Resolve a pending/uncertain dispatch when webhook evidence proves a leg."""
        if not agent_call_sid:
            return
        now = datetime.now(timezone.utc).isoformat()
        await self.db.execute(
            """
            UPDATE call_logs
            SET outbound_dispatch_state = 'initiated',
                outbound_dispatch_initiated_at = COALESCE(outbound_dispatch_initiated_at, $2),
                outbound_dispatch_failed_at = NULL,
                outbound_dispatch_failure_reason = NULL,
                outbound_dispatch_reconciled_at = $2,
                outbound_dispatch_reconciliation_source = $3
            WHERE call_sid = $1
              AND outbound_dispatch_state IN (
                  'initiating', 'dispatching', 'uncertain', 'interrupted'
              )
            """,
            agent_call_sid, now, source,
        )

    async def _end_sessions_for_agent_call_sid(
        self, agent_call_sid: str | None, now: str
    ) -> None:
        if not agent_call_sid:
            return
        await self.db.execute(
            """
            UPDATE active_call_sessions
            SET status = 'ended', ended_at = COALESCE(ended_at, $2)
            WHERE agent_call_sid = $1 AND status = 'active' AND deleted_at IS NULL
            """,
            agent_call_sid, now,
        )

    @staticmethod
    def _participant_field(participant: object, name: str):
        if isinstance(participant, dict):
            return participant.get(name)
        value = getattr(participant, name, None)
        if value is None and name == "to":
            value = getattr(participant, "to", None)
        return value

    async def _provider_participant_evidence(
        self, log: dict, session: dict | None
    ) -> tuple[str, str, str | None, str, str]:
        """Gather provider evidence; absence is never proof of dispatch failure.

        Twilio's Participants API only exposes current participants and retains
        no historical participation records. An empty participant list or the
        absence of a matching participant is therefore ``inconclusive``; only a
        present customer participant or recorded customer-leg/completed-call
        evidence establishes ``leg_exists``. The fifth tuple item is ``active``
        or ``terminal`` for an existing leg (``unknown`` otherwise); callers
        treat unknown activity as active to retain reservation protection.
        """
        provider_status = (log.get("provider_status") or "").lower()
        if provider_status == "completed":
            return (
                "leg_exists", "call_log_provider_status", None,
                "call log completed", "terminal",
            )
        if provider_status in {
            "queued", "ringing", "in-progress", "in_progress", "answered",
        }:
            return (
                "leg_exists", "call_log_provider_status", None,
                f"call log provider_status={provider_status}", "active",
            )
        if provider_status in {
            "busy", "failed", "no-answer", "no_answer", "canceled", "cancelled",
        }:
            return (
                "leg_exists", "call_log_provider_status", None,
                f"call log provider_status={provider_status}", "terminal",
            )

        db_customer_sid = session.get("customer_call_sid") if session else None
        session_leg_state = "active"
        if session and str(session.get("status") or "").lower() in {
            "ended", "completed", "closed",
        }:
            session_leg_state = "terminal"

        if session:
            conference_ref = session.get("conference_sid") or f"conf_{session['id']}"
            try:
                participants_api = self.twilio.client.conferences(conference_ref).participants
                list_fn = getattr(participants_api, "list", None)
                if not callable(list_fn):
                    if db_customer_sid:
                        return (
                            "leg_exists", "call_session_customer_call_sid",
                            db_customer_sid, "customer leg SID recorded",
                            session_leg_state,
                        )
                    return (
                        "inconclusive", "provider_list_unavailable", None,
                        "Provider participants list API unavailable", "unknown",
                    )
                items = await asyncio.to_thread(lambda: list(list_fn()))
            except Exception as exc:
                if db_customer_sid:
                    return (
                        "leg_exists", "call_session_customer_call_sid",
                        db_customer_sid, "customer leg SID recorded",
                        session_leg_state,
                    )
                return (
                    "inconclusive", "provider_list_failed", None,
                    f"{type(exc).__name__}: {exc}"[:200], "unknown",
                )

            target_key = log.get("to_phone_key") or log.get("contact_phone_key")
            agent_sid = session.get("agent_call_sid")
            for item in items:
                call_sid_val = self._participant_field(item, "call_sid")
                if call_sid_val and agent_sid and call_sid_val == agent_sid:
                    continue
                to_val = self._participant_field(item, "to")
                to_key = phone_key(str(to_val)) if to_val else None
                if target_key and to_key and to_key != target_key:
                    continue
                status = str(self._participant_field(item, "status") or "").lower()
                terminal = status in {
                    "completed", "busy", "failed", "no-answer", "no_answer",
                    "canceled", "cancelled", "ended",
                }
                return (
                    "leg_exists", "provider_participants", call_sid_val,
                    f"participant present (status={status or 'unknown'})",
                    "terminal" if terminal else "active",
                )
            if db_customer_sid:
                return (
                    "leg_exists", "call_session_customer_call_sid",
                    db_customer_sid, "customer leg SID recorded",
                    session_leg_state,
                )
            if not items:
                return (
                    "inconclusive", "provider_participants_empty", None,
                    "Participants list is empty (current-only API; absence is not proof)",
                    "unknown",
                )
            return (
                "inconclusive", "provider_participants_no_match", None,
                f"{len(items)} participant(s), no matching customer participant "
                "(current-only API; absence is not proof)",
                "unknown",
            )

        if db_customer_sid:
            return (
                "leg_exists", "call_session_customer_call_sid",
                db_customer_sid, "customer leg SID recorded", session_leg_state,
            )
        return (
            "inconclusive", "no_session", None,
            "No call session available for provider evidence lookup", "unknown",
        )

    async def reconcile_outbound_dispatch(
        self, call_sid: str, *, reason: str = "reconcile"
    ) -> dict:
        """Reconcile an uncertain/interrupted dispatch using provider evidence.

        - Confirmed leg existence -> ``initiated`` (same CallSid never redials).
          While provider evidence reports an ACTIVE customer call, an existing
          expired/unconfirmed reservation is retained and renewed via
          ``confirm_started`` so new-SID dialing is blocked until terminal
          evidence or audited recovery. Terminal provider evidence releases the
          reservation/session safely.
        - Authoritative evidence of no leg -> ``failed`` + release; the same
          CallSid may be legitimately retried. Empty/missing participant lists
          are NOT authoritative and stay inconclusive.
        - Inconclusive -> stays ``uncertain``/``interrupted``; reservation stays
          protected and no redispatch is authorized. Management audited release
          is the explicit recovery mechanism for this case.
        """
        row = await self.db.fetchrow(
            "SELECT * FROM call_logs WHERE call_sid = $1", call_sid
        )
        if not row:
            return {"status": "not_found", "state": None, "call_sid": call_sid}
        log = dict(row)
        state = log.get("outbound_dispatch_state")
        now = datetime.now(timezone.utc).isoformat()
        if state in (None, "failed", "initiated"):
            return {
                "status": state or "none", "state": state,
                "call_sid": call_sid, "reason": reason,
            }

        reservation = None
        reservation_id = log.get("outbound_dispatch_reservation_id")
        if reservation_id:
            res_row = await self.db.fetchrow(
                "SELECT * FROM contact_reservations WHERE id = $1", reservation_id
            )
            reservation = dict(res_row) if res_row else None

        if state == "initiating":
            res_active = bool(reservation and reservation.get("status") == "active")
            res_unexpired = bool(
                res_active
                and reservation.get("expires_at")
                and reservation["expires_at"] > now
            )
            if res_unexpired:
                return {
                    "status": "in_progress", "state": state, "call_sid": call_sid,
                    "reason": reason,
                }
            await self.db.execute(
                """
                UPDATE call_logs
                SET outbound_dispatch_state = 'failed',
                    outbound_dispatch_failed_at = $2,
                    outbound_dispatch_failure_reason = 'abandoned_before_dispatch',
                    outbound_dispatch_reconciled_at = $2,
                    outbound_dispatch_reconciliation_source = 'pre_dispatch_expiry'
                WHERE call_sid = $1
                  AND outbound_dispatch_state = 'initiating'
                """,
                call_sid, now,
            )
            if res_active and reservation_id:
                await ReservationService(self.db).release_unused_by_id(
                    reservation_id,
                    reason="abandoned_before_dispatch",
                    clear_dispatch=False,
                )
            return {
                "status": "reconciled_no_leg", "state": "failed",
                "call_sid": call_sid, "reason": reason,
            }

        if state not in ("dispatching", "uncertain", "interrupted"):
            return {
                "status": "noop", "state": state,
                "call_sid": call_sid, "reason": reason,
            }

        session = await self.db.fetchrow(
            """
            SELECT * FROM active_call_sessions
            WHERE agent_call_sid = $1 AND deleted_at IS NULL
            ORDER BY started_at DESC LIMIT 1
            """,
            call_sid,
        )
        session_row = dict(session) if session else None

        if (
            state == "dispatching"
            and reservation
            and reservation.get("status") == "active"
            and reservation.get("expires_at")
            and reservation["expires_at"] > now
        ):
            return {
                "status": "in_progress", "state": state,
                "call_sid": call_sid, "reason": reason,
            }

        outcome, source, customer_sid, detail, leg_state = (
            await self._provider_participant_evidence(log, session_row)
        )
        if outcome == "leg_exists":
            await self.db.execute(
                """
                UPDATE call_logs
                SET outbound_dispatch_state = 'initiated',
                    outbound_dispatch_initiated_at = COALESCE(outbound_dispatch_initiated_at, $2),
                    outbound_dispatch_failed_at = NULL,
                    outbound_dispatch_failure_reason = NULL,
                    outbound_dispatch_reconciled_at = $2,
                    outbound_dispatch_reconciliation_source = $3
                WHERE call_sid = $1
                  AND outbound_dispatch_state IN (
                      'dispatching', 'uncertain', 'interrupted'
                  )
                """,
                call_sid, now, source,
            )
            if session_row and customer_sid:
                await self.set_customer_call_sid(session_row["id"], customer_sid)
            if leg_state == "terminal":
                # Provider reports the customer call is over: safe to release
                # the reservation/session and allow a new SID later.
                await ReservationService(self.db).release_for_call_sid(
                    call_sid, reason="provider_evidence_terminal"
                )
                await self._end_sessions_for_agent_call_sid(call_sid, now)
            elif (
                reservation
                and reservation.get("status") == "active"
                and reservation_id
            ):
                # Provider reports an ACTIVE customer call: retain/renew phone
                # and entity reservation protection (including an expired
                # stale hold and its ghost session) so no new SID can dial
                # until terminal evidence or verified safe recovery.
                await ReservationService(self.db).confirm_started(
                    call_sid=call_sid, reservation_id=reservation_id
                )
            return {
                "status": "reconciled_existing_leg", "state": "initiated",
                "source": source, "customer_call_sid": customer_sid,
                "leg_state": leg_state,
                "detail": detail, "call_sid": call_sid, "reason": reason,
            }

        if outcome == "no_leg":
            await self.db.execute(
                """
                UPDATE call_logs
                SET outbound_dispatch_state = 'failed',
                    outbound_dispatch_failed_at = $2,
                    outbound_dispatch_failure_reason = 'provider_evidence_no_leg',
                    outbound_dispatch_reconciled_at = $2,
                    outbound_dispatch_reconciliation_source = $3
                WHERE call_sid = $1
                  AND outbound_dispatch_state IN (
                      'dispatching', 'uncertain', 'interrupted'
                  )
                """,
                call_sid, now, source,
            )
            if (
                reservation
                and reservation.get("status") == "active"
                and not reservation.get("confirmed_at")
                and reservation_id
            ):
                await ReservationService(self.db).release_unused_by_id(
                    reservation_id,
                    reason="provider_evidence_no_leg",
                    clear_dispatch=False,
                )
            if session_row and session_row.get("status") == "active":
                await self.close_active_call(session_row["id"])
            return {
                "status": "reconciled_no_leg", "state": "failed",
                "source": source, "detail": detail,
                "call_sid": call_sid, "reason": reason,
            }

        # Inconclusive: never rewrite to failed and never release the
        # reservation because the provider request may have succeeded.
        new_state = state
        if state == "dispatching":
            await self.db.execute(
                """
                UPDATE call_logs
                SET outbound_dispatch_state = 'interrupted',
                    outbound_dispatch_interrupted_at = COALESCE(outbound_dispatch_interrupted_at, $2),
                    outbound_dispatch_failure_reason = 'interrupted_dispatch'
                WHERE call_sid = $1
                  AND outbound_dispatch_state = 'dispatching'
                """,
                call_sid, now,
            )
            new_state = "interrupted"
        return {
            "status": "inconclusive", "state": new_state,
            "source": source, "detail": detail,
            "call_sid": call_sid, "reason": reason,
        }

    async def _precheck_outbound_dispatch_guard(self, call_sid: str) -> str:
        """Consult the durable dispatch record before reservation/eligibility.

        Returns ``proceed`` only when no potentially-successful provider request
        exists for this CallSid, or reconciliation has proven no leg was created.
        """
        row = await self.db.fetchrow(
            "SELECT * FROM call_logs WHERE call_sid = $1", call_sid
        )
        if not row:
            return "proceed"
        data = dict(row)
        state = data.get("outbound_dispatch_state")
        if not state or state in ("failed", "initiating"):
            return "proceed"
        if state == "initiated":
            return "duplicate"
        if state in ("dispatching", "uncertain", "interrupted"):
            reservation = None
            reservation_id = data.get("outbound_dispatch_reservation_id")
            if reservation_id:
                res_row = await self.db.fetchrow(
                    "SELECT * FROM contact_reservations WHERE id = $1", reservation_id
                )
                reservation = dict(res_row) if res_row else None
            now = datetime.now(timezone.utc).isoformat()
            in_flight = bool(
                state == "dispatching"
                and reservation
                and reservation.get("status") == "active"
                and reservation.get("expires_at")
                and reservation["expires_at"] > now
            )
            if in_flight:
                return "duplicate"
            result = await self.reconcile_outbound_dispatch(
                call_sid, reason="retry_precheck"
            )
            if result.get("state") == "failed":
                return "proceed"
            return "duplicate"
        return "duplicate"

    async def prepare_outbound_call(
        self,
        lead_id: str | None,
        agent_id: str | None,
        to_number: str | None,
        operator_id: str | None,
        call_sid: str | None,
        buyer_id: str | None = None,
        dial_mode: str = "queue",
        callback_obligation_id: str | None = None,
        queue_mode: str | None = None,
        queue_owner_operator_id: str | None = None,
        queue_list_id: str | None = None,
    ) -> str:
        """
        Resolve (or assign) the Sticky Caller ID for an outbound WebRTC call,
        create the initial call_logs record, and return the bridging TwiML.
        """
        db = self.db
        # Durable dispatch guard: consult any existing record for this agent
        # CallSid before touching eligibility or reservations. Both confirmed
        # successes and unresolved possibly-successful dispatches are blocked
        # here; only provider evidence proving no leg (or an audited management
        # override recorded on the dispatch row) can turn a pending claim into
        # a retryable `failed` state.
        if call_sid:
            guard_action = await self._precheck_outbound_dispatch_guard(call_sid)
            if guard_action == "duplicate":
                return await self._duplicate_outbound_twiml(call_sid)
        callback_obligation_ready = False
        callback_phone: str | None = None
        callback_operator_uuid: str | None = None

        async def _release_cb_reservation(reason: str, release_prefetch: bool = False) -> None:
            if callback_obligation_ready and callback_obligation_id and callback_operator_uuid:
                try:
                    await CallbackService(db).release_reservation_for_operator(
                        callback_obligation_id,
                        operator_id=callback_operator_uuid,
                        reason=reason,
                    )
                except Exception:
                    logger.exception("Failed to release callback reservation after %s", reason)
            if release_prefetch and dial_mode in ("queue", "adhoc") and not callback_obligation_id:
                from dialer.queue_eligibility import release_unused_prefetch_reservation

                try:
                    await release_unused_prefetch_reservation(
                        db,
                        operator_id=(scope_row or {}).get("id") if "scope_row" in locals() else operator_id,
                        entity_type=(
                            "lead" if lead_id else ("agent" if agent_id else ("buyer" if buyer_id else None))
                        ),
                        entity_id=lead_id or agent_id or buyer_id,
                        phone=dial_phone if "dial_phone" in locals() else to_number,
                        reason=f"campaign_{reason}",
                    )
                except Exception:
                    logger.exception("Failed to release unused campaign prefetch after %s", reason)

        async def _record_callback_attempt() -> None:
            if callback_obligation_ready and callback_obligation_id and call_sid:
                call_row = await db.fetchrow(
                    "SELECT id, organization_id FROM call_logs WHERE call_sid = $1",
                    call_sid,
                )
                if call_row:
                    await CallbackService(db).record_callback_attempt(
                        obligation_id=callback_obligation_id,
                        call_log_id=str(call_row["id"]),
                        call_sid=call_sid,
                        actor_operator_id=callback_operator_uuid,
                        organization_id=call_row.get("organization_id")
                        or (scope_row or {}).get("organization_id"),
                    )
        active_numbers = self.twilio.get_active_caller_ids()
        caller_id = None

        # 1. Resolve Lead Sticky Caller ID
        if lead_id:
            row = await db.fetchrow("SELECT assigned_caller_id FROM leads WHERE id = $1", str(lead_id))
            if row and row["assigned_caller_id"] in active_numbers:
                caller_id = row["assigned_caller_id"]
            else:
                caller_id = self.twilio.get_next_caller_id()
                await db.execute("UPDATE leads SET assigned_caller_id = $1 WHERE id = $2", caller_id, str(lead_id))

        # 2. Resolve Agent Sticky Caller ID
        elif agent_id:
            row = await db.fetchrow("SELECT assigned_caller_id FROM agents WHERE id = $1", str(agent_id))
            if row and row["assigned_caller_id"] in active_numbers:
                caller_id = row["assigned_caller_id"]
            else:
                caller_id = self.twilio.get_next_caller_id()
                await db.execute("UPDATE agents SET assigned_caller_id = $1 WHERE id = $2", caller_id, str(agent_id))

        # 2b. Resolve Buyer Sticky Caller ID
        elif buyer_id:
            row = await db.fetchrow("SELECT assigned_caller_id FROM buyers WHERE id = $1", str(buyer_id))
            if row and row["assigned_caller_id"] in active_numbers:
                caller_id = row["assigned_caller_id"]
            else:
                caller_id = self.twilio.get_next_caller_id()
                await db.execute("UPDATE buyers SET assigned_caller_id = $1 WHERE id = $2", caller_id, str(buyer_id))

        # 3. Fallback: Lookup entity by phone number if metadata IDs weren't passed
        elif to_number:
            lead_row = await db.fetchrow("SELECT id, assigned_caller_id FROM leads WHERE owner_phone = $1", to_number)
            if lead_row:
                lead_id = lead_row["id"]
                if lead_row["assigned_caller_id"] in active_numbers:
                    caller_id = lead_row["assigned_caller_id"]
                else:
                    caller_id = self.twilio.get_next_caller_id()
                    await db.execute("UPDATE leads SET assigned_caller_id = $1 WHERE id = $2", caller_id, lead_row["id"])
            else:
                agent_row = await db.fetchrow("SELECT id, assigned_caller_id FROM agents WHERE phone = $1", to_number)
                if agent_row:
                    agent_id = agent_row["id"]
                    if agent_row["assigned_caller_id"] in active_numbers:
                        caller_id = agent_row["assigned_caller_id"]
                    else:
                        caller_id = self.twilio.get_next_caller_id()
                        await db.execute("UPDATE agents SET assigned_caller_id = $1 WHERE id = $2", caller_id, agent_row["id"])
                else:
                    key = phone_key(to_number) if to_number else None
                    buyer_row = (
                        await db.fetchrow(
                            "SELECT id, assigned_caller_id FROM buyers "
                            "WHERE phone_key = $1 AND deleted_at IS NULL",
                            key,
                        )
                        if key else None
                    )
                    if buyer_row:
                        buyer_id = buyer_row["id"]
                        if buyer_row["assigned_caller_id"] in active_numbers:
                            caller_id = buyer_row["assigned_caller_id"]
                        else:
                            caller_id = self.twilio.get_next_caller_id()
                            await db.execute(
                                "UPDATE buyers SET assigned_caller_id = $1 WHERE id = $2",
                                caller_id, buyer_row["id"],
                            )

        # 3b. Central outbound eligibility (SMS opt-out also blocks CALLING).
        # Re-evaluated at dial time against fresh suppression/consent state and
        # keyed on the dialed number, not the rotating outbound caller ID, so
        # caller-ID rotation can never bypass a suppression. Missing entities
        # with no dialable number fall through (legacy unlinked bridge).
        sender_org = None
        scope_row = None
        if operator_id and (lead_id or agent_id or buyer_id or to_number):
            scope_row = await db.fetchrow(
                """
                SELECT id, username, role, prospect_dialer_access, agent_dialer_access,
                       buyer_dialer_access, receives_inbound_calls, organization_id,
                       is_active, deleted_at, first_name, last_name
                FROM operators
                WHERE (id = $1 OR LOWER(username) = LOWER($1))
                  AND deleted_at IS NULL
                """,
                str(operator_id),
            )

        # Phase 2C callback return: atomically claim (if needed), validate
        # restrictions/eligibility, and acquire the phone/contact reservation.
        if callback_obligation_id:
            if not scope_row or not scope_row.get("is_active"):
                logger.warning(
                    "[BLOCKED] Callback return rejected: inactive or unknown operator (CallSid: %s)",
                    call_sid,
                )
                return SCOPE_REJECT_TWIML
            cb_user = {
                "operator_id": scope_row["id"],
                "username": scope_row.get("username"),
                "sub": scope_row.get("username"),
                "role": scope_row.get("role"),
                "organization_id": scope_row.get("organization_id"),
                "prospect_dialer_access": bool(scope_row.get("prospect_dialer_access")),
                "agent_dialer_access": bool(scope_row.get("agent_dialer_access")),
                "buyer_dialer_access": bool(scope_row.get("buyer_dialer_access")),
                "receives_inbound_calls": bool(scope_row.get("receives_inbound_calls")),
            }
            try:
                prepared_cb = await CallbackService(db).prepare_return_call(
                    callback_obligation_id, cb_user
                )
            except Exception:
                logger.warning(
                    "[BLOCKED] Callback return rejected by state/authorization/reservation (CallSid: %s)",
                    call_sid,
                )
                return SCOPE_REJECT_TWIML
            ob_data = prepared_cb.get("obligation") or {}
            expected_key = ob_data.get("phone_key")
            supplied_key = phone_key(to_number) if to_number else None
            if not supplied_key:
                to_number = prepared_cb.get("phone")
                supplied_key = phone_key(to_number) if to_number else None
            if not supplied_key or (expected_key and supplied_key != expected_key):
                await CallbackService(db).release_reservation_for_operator(
                    callback_obligation_id,
                    operator_id=scope_row["id"], reason="phone_mismatch",
                )
                logger.warning(
                    "[BLOCKED] Callback return rejected: dialed number does not match obligation (CallSid: %s)",
                    call_sid,
                )
                return SCOPE_REJECT_TWIML
            callback_obligation_ready = True
            callback_phone = prepared_cb.get("phone")
            callback_operator_uuid = scope_row["id"]
            contact_type = ob_data.get("contact_type")
            contact_id = ob_data.get("contact_id")
            if contact_type == "lead" and contact_id and not lead_id:
                lead_id = contact_id
            elif contact_type == "agent" and contact_id and not agent_id:
                agent_id = contact_id
            elif contact_type == "buyer" and contact_id and not buyer_id:
                buyer_id = contact_id

        entity_kind = None
        entity_id = None
        entity_row = None
        if lead_id:
            entity_kind, entity_id = "prospect", str(lead_id)
        elif agent_id:
            entity_kind, entity_id = "agent", str(agent_id)
        elif buyer_id:
            entity_kind, entity_id = "buyer", str(buyer_id)

        eligibility = CommunicationEligibilityService(db)
        if entity_kind and entity_id:
            entity_row = await eligibility.load_entity(entity_kind, entity_id)
        dial_phone = to_number or (entity_row or {}).get("phone")
        if (entity_row is not None and dial_phone) or (entity_row is None and to_number):
            if scope_row:
                sender_org = scope_row.get("organization_id")
            decision = await eligibility.evaluate(
                channel=CHANNEL_CALL,
                purpose=PURPOSE_PROMOTIONAL,
                organization_id=sender_org,
                entity_type=entity_kind,
                entity_id=entity_id,
                phone=dial_phone,
                entity=entity_row,
                sender_identity=operator_id,
            )
            if not decision.eligible:
                if decision.reason == REASON_ORG_MISMATCH:
                    logger.warning(
                        "[BLOCKED] Outbound call rejected: organization mismatch (CallSid: %s)",
                        call_sid,
                    )
                    await _release_cb_reservation("eligibility_org_mismatch", release_prefetch=True)
                    return SCOPE_REJECT_TWIML
                if entity_row is None and not to_number:
                    pass  # legacy unlinked fall-through
                elif decision.reason == REASON_NOT_FOUND and entity_kind is None:
                    pass  # unknown caller number: unlinked bridge remains allowed
                elif decision.reason in (
                    REASON_DO_NOT_CONTACT,
                    REASON_SUPPRESSED,
                    REASON_UNSUBSCRIBED,
                    REASON_CONSENT_REVOKED,
                    REASON_CONSENT_REQUIRED,
                    REASON_INACTIVE,
                    REASON_DELETED,
                    REASON_CAMPAIGN_RESTRICTED,
                ):
                    logger.info("[BLOCKED] DNC/suppressed (CallSid: %s)", call_sid)
                    await _release_cb_reservation("eligibility_blocked", release_prefetch=True)
                    return DNC_BLOCKED_TWIML
                elif decision.reason != REASON_NOT_FOUND:
                    logger.info("[BLOCKED] Ineligible call target (CallSid: %s)", call_sid)
                    await _release_cb_reservation("eligibility_ineligible", release_prefetch=True)
                    return DNC_BLOCKED_TWIML
        elif entity_row is not None:
            # No dialable number on the resolved row: still honor hard flags.
            if entity_row.get("deleted_at"):
                logger.info("[BLOCKED] Deleted call target (CallSid: %s)", call_sid)
                await _release_cb_reservation("entity_deleted", release_prefetch=True)
                return DNC_BLOCKED_TWIML
            if entity_row.get("do_not_contact"):
                logger.info("[BLOCKED] DNC (CallSid: %s)", call_sid)
                await _release_cb_reservation("dnc_blocked", release_prefetch=True)
                return DNC_BLOCKED_TWIML

        # Domain-scope backstop at dial time: list claiming and the dialer
        # queue fetches are scope-gated upstream, but a crafted WebRTC request
        # could pass an arbitrary leadId/agentId — re-verify the operator's
        # dialer scope against the resolved entity's domain before bridging.
        # `operator_id` carries the WebRTC identity (the token's username), so
        # accept username or id. Unresolvable/absent identities fall through
        # (legacy behavior) — scoping applies only when the operator resolves.
        if operator_id and (lead_id or agent_id or buyer_id):
            # Task 0.8 §10: a deactivated operator must not keep dialing with
            # a still-valid WebRTC token — fail closed when the supplied
            # identity does not resolve to an active operator.
            if scope_row is None or not scope_row.get("is_active", 0):
                logger.warning(
                    "[BLOCKED] Outbound call rejected: inactive or unknown operator (CallSid: %s)",
                    call_sid,
                )
                await _release_cb_reservation("operator_inactive")
                return SCOPE_REJECT_TWIML
            if scope_row["role"] != ROLE_ADMIN:
                if agent_id:
                    has_scope = bool(scope_row.get("agent_dialer_access"))
                elif buyer_id:
                    has_scope = bool(scope_row.get("buyer_dialer_access"))
                else:
                    has_scope = bool(scope_row.get("prospect_dialer_access"))
                if not has_scope:
                    domain = "agent" if agent_id else ("buyer" if buyer_id else "prospect")
                    # P2-7: no entity ids or phone numbers in logs (PII).
                    # [BLOCKED] tag is ASCII-only: emoji bytes are undecodable
                    # under the Windows cp1252 locale and break Semgrep MCP.
                    logger.warning(
                        "[BLOCKED] Outbound call rejected: operator lacks %s dialer scope (CallSid: %s)",
                        domain, call_sid,
                    )
                    await _release_cb_reservation("domain_scope")
                    return SCOPE_REJECT_TWIML

        # 3c. Universal outbound dialing reservation: enforce phone-level and
        # applicable entity-level protection BEFORE initiating any customer leg
        # (campaign, direct/manual, callback return, or unlinked/legacy bridge).
        reservation_id: str | None = None
        reservation_init_status = "none"
        reservation_service = ReservationService(db)
        if dial_phone:
            res_operator = (
                scope_row.get("id")
                if scope_row and scope_row.get("id")
                else (str(operator_id) if operator_id else "system")
            )
            res_org = (
                (scope_row or {}).get("organization_id")
                or sender_org
                or (entity_row or {}).get("organization_id")
            )
            res_entity_type = (
                "lead" if lead_id else ("agent" if agent_id else ("buyer" if buyer_id else None))
            )
            res_entity_id = lead_id or agent_id or buyer_id
            res_purpose = (
                "callback" if callback_obligation_id
                else ("campaign" if dial_mode in ("queue", "adhoc") else "direct")
            )
            initiation_sid = call_sid or f"preinit-{uuid.uuid4()}"
            try:
                begin_result = await reservation_service.begin_outbound_initiation(
                    organization_id=res_org,
                    operator_id=res_operator,
                    phone=dial_phone,
                    call_sid=initiation_sid,
                    entity_type=res_entity_type,
                    entity_id=str(res_entity_id) if res_entity_id else None,
                    purpose=res_purpose,
                    obligation_id=callback_obligation_id,
                )
                reservation = begin_result["reservation"]
                reservation_id = reservation["id"]
                reservation_init_status = begin_result["status"]
            except ObligationConflict:
                logger.warning(
                    "[BLOCKED] Outbound call rejected: active dialing reservation conflict (CallSid: %s)",
                    call_sid,
                )
                await _release_cb_reservation("reservation_conflict")
                return SCOPE_REJECT_TWIML
            except Exception:
                logger.exception(
                    "[BLOCKED] Outbound call rejected: unable to acquire dialing reservation (CallSid: %s)",
                    call_sid,
                )
                await _release_cb_reservation("reservation_error")
                return SCOPE_REJECT_TWIML

            if reservation_init_status in ("duplicate_in_progress", "already_confirmed"):
                # Idempotent duplicate provider/browser request for the same
                # call SID: never dial a second customer leg. Join the existing
                # conference when the original request already created it.
                return await self._duplicate_outbound_twiml(call_sid)

            # Phase 2E correction: queue prefetch may be minutes old. Revalidate
            # ordinary campaign/adhoc eligibility immediately before creating a
            # call log or customer leg (SMS/callback holds, DNC/suppression,
            # ownership reassignment, disqualification, other active holds).
            # Deliberate direct calls and explicit callback returns are exempt
            # from campaign queue holds (still governed by DNC/reservations).
            if dial_mode in ("queue", "adhoc") and not callback_obligation_id:
                from dialer.queue_eligibility import revalidate_campaign_dispatch

                check_entity_type = (
                    "lead" if lead_id else ("agent" if agent_id else ("buyer" if buyer_id else None))
                )
                check_entity_id = lead_id or agent_id or buyer_id
                check = await revalidate_campaign_dispatch(
                    db,
                    entity_type=check_entity_type,
                    entity_id=str(check_entity_id) if check_entity_id else None,
                    phone=dial_phone,
                    organization_id=res_org,
                    operator_id=res_operator,
                    operator_role=(scope_row or {}).get("role"),
                    queue_mode=queue_mode,
                    queue_owner_operator_id=queue_owner_operator_id,
                    queue_list_id=queue_list_id,
                    exclude_reservation_id=reservation_id,
                )
                if not check.get("allowed"):
                    reason = str(check.get("reason") or "ineligible")
                    detail = str(check.get("detail") or "This contact is no longer eligible for this queue.")
                    logger.info(
                        "[SKIPPED] Campaign dispatch blocked (%s, CallSid: %s)",
                        reason, call_sid,
                    )
                    try:
                        await reservation_service.release_unused_by_id(
                            reservation_id, reason=f"campaign_ineligible:{reason}",
                        )
                    except Exception:
                        logger.exception("Failed to release unused reservation after campaign skip")
                    from xml.sax.saxutils import escape
                    return (
                        '<?xml version="1.0" encoding="UTF-8"?>'
                        f"<Response><Say>{escape(detail)}</Say><Hangup/></Response>"
                    )

        # 4. Final Fallback if unlinked call
        if not caller_id:
            caller_id = self.twilio.get_next_caller_id()

        # P2-7: no phone numbers in logs (PII) — CallSid correlates the call.
        logger.info("Bridging outbound WebRTC call (CallSid: %s)", call_sid)

        # Construct dynamic query string so Twilio echoes the IDs back in webhooks
        query_params = []
        if lead_id:
            query_params.append(f"lead_id={lead_id}")
        if agent_id:
            query_params.append(f"agent_id={agent_id}")
        if buyer_id:
            query_params.append(f"buyer_id={buyer_id}")
        # Only ad-hoc calls need the marker. The AMD handler defaults to normal
        # queue semantics when it is absent, so list-queue callbacks stay
        # byte-identical to the pre-ad-hoc behavior.
        if dial_mode == "adhoc":
            query_params.append("dial_mode=adhoc")

        query_str = f"?{'&'.join(query_params)}" if query_params else ""
        recording_callback = f"/api/twilio/webhooks/recording{query_str}"
        amd_callback = f"/api/twilio/webhooks/amd{query_str}"

        # Live-coaching session: every outbound call executes inside a Twilio
        # Conference room (conf_{call_id}) so managers can listen / whisper /
        # barge. The browser (agent) leg joins the conference first; the
        # customer <Number> is dialed into the same conference. The session is
        # tracked so the active-calls endpoint and coaching join can resolve it
        # (only when the calling operator resolves — legacy/untracked calls
        # still bridge, just without coaching).
        # waitUrl="" suppresses Twilio's default hold music so the operator
        # hears a normal ring path instead of elevator music while the
        # customer leg connects (startConferenceOnEnter=true starts the room
        # immediately; endConferenceOnExit=true tears it down when the agent
        # hangs up).
        # Create the initial call_logs record on call initiation.
        if call_sid:
            log_id = str(uuid.uuid4())
            now = datetime.now(timezone.utc).isoformat()
            snapshot = await self._entity_snapshot(
                db, lead_id=lead_id, agent_id=agent_id, buyer_id=buyer_id
            )
            contact_phone = (
                snapshot.get("contact_phone")
                or dial_phone
                or (entity_row or {}).get("phone")
                or (entity_row or {}).get("owner_phone")
            )
            contact_phone_key = phone_key(contact_phone) if contact_phone else None
            contact_name_snapshot = (
                snapshot.get("contact_name")
                or (entity_row or {}).get("full_name")
                or (entity_row or {}).get("owner_name")
                or (entity_row or {}).get("address")
            )
            effective_org = (
                snapshot.get("organization_id")
                or (entity_row or {}).get("organization_id")
                or sender_org
            )
            initiated_by = (
                scope_row.get("id") if scope_row else await self._operator_uuid(
                    db, operator_id, sender_org
                )
            )
            owner_at_call = snapshot.get("relationship_owner_operator_id")
            # Durable dispatch guard: a previously initiated call SID must never
            # dial a second customer leg, even after its reservation is released
            # and its conference ended. The claim is atomic on the unique
            # call_logs.call_sid row; only confirmed pre-dispatch/provider
            # rejection failures become retryable `failed`; potentially-sent or
            # ambiguous attempts are never reclaimed by elapsed time alone.
            duplicate_dispatch = False
            # Call-log upsert and the agent's last-contacted stamp are one unit
            # of work (a crash between them leaves "Last Contacted" stale on an
            # attempt that did connect).
            # Phase 2D call context: queue/adhoc/direct/callback. Only queue
            # calls may execute automatic No Answer/Voicemail queue mechanics.
            call_context = (
                "callback"
                if callback_obligation_id
                else "adhoc"
                if dial_mode == "adhoc"
                else "direct"
                if dial_mode == "direct"
                else "queue"
            )
            async with transaction(db) as conn:
                claimed_row = await conn.fetchrow("""
                    INSERT INTO call_logs (
                        id, call_sid, lead_id, agent_id, buyer_id, direction,
                        operator_id, created_at, organization_id,
                        contact_phone, contact_phone_key, contact_name_snapshot,
                        from_phone_key, to_phone_key, provider_status,
                        initiated_by_operator_id, relationship_owner_operator_id_at_call,
                        outbound_dispatch_state, outbound_dispatch_reservation_id,
                        outbound_dispatch_claimed_at,
                        call_context, outcome_state
                    )
                    VALUES ($1, $2, $3, $4, $5, 'outbound', $6, $7, $8, $9, $10, $11,
                            $12, $13, 'initiated', $14, $15,
                            'initiating', $16, $7, $17, 'required')
                    ON CONFLICT (call_sid) DO UPDATE
                    SET lead_id = EXCLUDED.lead_id, agent_id = EXCLUDED.agent_id,
                        buyer_id = EXCLUDED.buyer_id,
                        operator_id = COALESCE(EXCLUDED.operator_id, call_logs.operator_id),
                        organization_id = COALESCE(EXCLUDED.organization_id, call_logs.organization_id),
                        contact_phone = COALESCE(EXCLUDED.contact_phone, call_logs.contact_phone),
                        contact_phone_key = COALESCE(EXCLUDED.contact_phone_key, call_logs.contact_phone_key),
                        contact_name_snapshot = COALESCE(EXCLUDED.contact_name_snapshot, call_logs.contact_name_snapshot),
                        from_phone_key = COALESCE(EXCLUDED.from_phone_key, call_logs.from_phone_key),
                        to_phone_key = COALESCE(EXCLUDED.to_phone_key, call_logs.to_phone_key),
                        initiated_by_operator_id = COALESCE(call_logs.initiated_by_operator_id, EXCLUDED.initiated_by_operator_id),
                        relationship_owner_operator_id_at_call = COALESCE(
                            call_logs.relationship_owner_operator_id_at_call,
                            EXCLUDED.relationship_owner_operator_id_at_call
                        ),
                        outbound_dispatch_state = 'initiating',
                        outbound_dispatch_reservation_id = EXCLUDED.outbound_dispatch_reservation_id,
                        outbound_dispatch_claimed_at = EXCLUDED.outbound_dispatch_claimed_at,
                        outbound_dispatch_requested_at = NULL,
                        outbound_dispatch_uncertain_at = NULL,
                        outbound_dispatch_interrupted_at = NULL,
                        outbound_dispatch_initiated_at = NULL,
                        outbound_dispatch_failed_at = NULL,
                        outbound_dispatch_failure_reason = NULL,
                        outbound_dispatch_reconciled_at = NULL,
                        outbound_dispatch_reconciliation_source = NULL,
                        outbound_dispatch_resolved_by_operator_id = NULL,
                        outbound_dispatch_resolution_notes = NULL
                    WHERE call_logs.outbound_dispatch_state IS NULL
                       OR call_logs.outbound_dispatch_state = 'failed'
                       OR (
                           call_logs.outbound_dispatch_state = 'initiating'
                           AND (
                               call_logs.outbound_dispatch_reservation_id IS NULL
                               OR NOT EXISTS (
                                   SELECT 1 FROM contact_reservations cr
                                   WHERE cr.id = call_logs.outbound_dispatch_reservation_id
                                     AND cr.status = 'active'
                               )
                           )
                       )
                    RETURNING id
                """, log_id, call_sid, str(lead_id) if lead_id else None, str(agent_id) if agent_id else None, str(buyer_id) if buyer_id else None, operator_id, now, effective_org, contact_phone, contact_phone_key, contact_name_snapshot, phone_key(caller_id) if caller_id else None, phone_key(to_number) if to_number else None, initiated_by, owner_at_call, reservation_id, call_context)

                if claimed_row is None:
                    duplicate_dispatch = True
                else:
                    # Stamp the agent's "Last Contacted" on every outbound attempt —
                    # the agents list and details modal surface this timestamp.
                    if agent_id:
                        await conn.execute(
                            "UPDATE agents SET last_contacted_at = $2, updated_at = $2 WHERE id = $1",
                            agent_id, now
                        )
                    elif buyer_id:
                        await conn.execute(
                            "UPDATE buyers SET last_contacted_at = $2, updated_at = $2 WHERE id = $1",
                            buyer_id, now
                        )

            if duplicate_dispatch:
                # This request acquired a fresh reservation only to reach the
                # durable check; undo only that reservation without touching the
                # existing dispatch state.
                if reservation_id:
                    await reservation_service.release_unused_by_id(
                        reservation_id,
                        reason="duplicate_call_sid",
                        clear_dispatch=False,
                    )
                return await self._duplicate_outbound_twiml(call_sid)

        # 2. Start tracking the conference for the browser leg
        call_id = str(uuid.uuid4())
        conference_name = f"conf_{call_id}"

        # Twilio requires an absolute URL for the REST-API conference status
        # callback (participants.create), so resolve the public base URL here
        # and reuse it for both the REST dial and the TwiML statusCallback.
        base_url = os.getenv("BACKEND_URL", "https://dba-systems-backend.onrender.com").rstrip("/")
        conference_callback = f"{base_url}/api/twilio/webhooks/conference?call_id={call_id}"

        operator_row = None
        if operator_id:
            operator_row = await db.fetchrow(
                "SELECT id, organization_id, first_name, last_name, username FROM operators WHERE (id = $1 OR LOWER(username) = LOWER($1)) AND deleted_at IS NULL",
                str(operator_id),
            )

        if operator_row:
            await db.execute(
                """
                INSERT INTO active_call_sessions (
                    id, operator_id, organization_id, agent_call_sid,
                    lead_id, agent_id, buyer_id, lead_type, status, started_at, deleted_at
                )
                VALUES ($1, $2, $3, $4, $5, $6, $7, $8, 'active', $9, NULL)
                """,
                call_id, operator_row["id"], operator_row["organization_id"],
                call_sid, str(lead_id) if lead_id else None, str(agent_id) if agent_id else None,
                str(buyer_id) if buyer_id else None,
                "agent" if agent_id else ("buyer" if buyer_id else "prospect"), datetime.now(timezone.utc).isoformat(),
            )

            # In-app notification (best-effort): managers/admins learn a team
            # member is on a live call, so the Live Call Monitor never depends
            # on the caller being on the dashboard. The caller is excluded,
            # and the per-recipient dedupe key (call id) keeps retries silent.
            caller_display = (
                f"{operator_row.get('first_name') or ''} "
                f"{operator_row.get('last_name') or ''}".strip()
                or operator_row.get("username") or "A team member"
            )
            try:
                from notifications.service import NotificationService

                await NotificationService(db).emit(
                    event_type="team.call_started",
                    organization_id=operator_row["organization_id"],
                    title=f"{caller_display} is on a live call",
                    body=(
                        f"{caller_display} started a live "
                        f"{'agent' if agent_id else ('buyer' if buyer_id else 'prospect')} call."
                    ),
                    entity_type="call",
                    entity_id=call_id,
                    link="/dashboard",
                    recipient_roles=[ROLE_MANAGER, ROLE_ADMIN],
                    exclude_operator_ids=[operator_row["id"]],
                )
            except Exception:
                logger.exception(
                    "team.call_started notification emit failed for call %s (best-effort)",
                    call_id,
                )

        # 3. Dial the outbound customer into the conference via Twilio REST API.
        # record=True + the recording callback are only passed while the org has
        # call recording enabled — omitting `record` keeps the call itself
        # untouched and simply leaves Twilio's default (do-not-record) in place.
        record_calls = await self._recordings_enabled(
            operator_row["organization_id"] if operator_row else None
        )
        provider_attempted = bool(to_number and self.twilio.is_configured())
        customer_leg_initiated = False
        dispatch_requested = False
        if provider_attempted:
            try:
                # AMD + the voicemail drop are armed only for PROSPECT calls in
                # an org that has the auto-TTS voicemail drop enabled. Two gates:
                #   * Org toggle off -> the customer leg is dialed like a normal
                #     call (no machine detection), so the operator stays on the
                #     line after the beep and leaves the voicemail themselves.
                #   * agent_id present -> agent/brokerage lists. These are
                #     IVR-heavy lines (brokerage main lines, team CRMs, showing
                #     desks): a "press 1 for..." menu ends its greeting and then
                #     waits silently, which DetectMessageEnd reports as
                #     machine_end_silence and would hijack the live call with a
                #     TTS drop + <Hangup/> exactly as the caller moves to press a
                #     key. Never arm AMD there — leave the caller bridged to
                #     navigate the menu with the in-call DTMF keypad.
                auto_tts_voicemail, _vm_message = await self._voicemail_drop_settings(
                    operator_row["organization_id"] if operator_row else None
                )
                arm_amd = auto_tts_voicemail and not agent_id
                # Resolve absolute URL for Twilio REST API callbacks
                participant_params = dict(
                    from_=caller_id,
                    to=to_number,
                    early_media=True,
                    # With the auto-TTS drop armed, the customer must be able to
                    # leave the conference to play the voicemail without ending
                    # it: end_conference_on_exit=True tears the room (and the
                    # still-playing <Say>) down the instant AMD fires — the
                    # "hangs up at the beep with no voicemail" bug. The customer
                    # leg's completed status callback releases the operator
                    # instead. Without an armed drop (org toggle off, or an
                    # agent/brokerage call) a customer leaving should end the
                    # call, so keep the original behavior.
                    end_conference_on_exit=not arm_amd,
                )
                if arm_amd:
                    # DetectMessageEnd waits for the beep (rather than guessing
                    # at the start of a greeting) before the AMD callback runs.
                    participant_params["machine_detection"] = "DetectMessageEnd"
                    participant_params["amd_status_callback"] = f"{base_url}{amd_callback}"
                # Fires when the customer leg completes (a human hangup, or the
                # voicemail drop's <Hangup/> after the <Say>). Armed
                # UNCONDITIONALLY — independent of MI/auto-TTS/recording —
                # because this callback is the only place the real talk time
                # (Twilio's CallDuration) is captured for an outbound call:
                # without it call_logs.duration stays at its DEFAULT 0 and every
                # talk-time / conversation metric reads 0. With the auto-TTS
                # drop on it also ends the conference to release the operator;
                # with it off the conference already ends via
                # end_conference_on_exit, so the handler's end is a no-op.
                participant_params["status_callback"] = (
                    f"{base_url}/api/twilio/webhooks/call-status?call_id={call_id}"
                )
                participant_params["status_callback_method"] = "POST"
                participant_params["status_callback_event"] = ["completed"]
                # The customer leg is the FIRST participant to join the
                # conference (the REST dial runs before the browser leg's
                # TwiML is returned). Twilio only honors the
                # conference_status_callback set by the first participant —
                # the browser leg's statusCallback is silently ignored once a
                # conference already exists. Without this, the conference-end
                # webhook never fires and sessions strand as 'active' forever
                # (the 4h stale-sweep is only a backstop). See Twilio docs:
                #   ConferenceStatusCallback: "Only the value set by the first
                #   participant to join the conference is used."
                participant_params["conference_status_callback"] = conference_callback
                participant_params["conference_status_callback_event"] = [
                    "start", "end", "join", "leave",
                ]
                if record_calls:
                    participant_params["record"] = True
                    participant_params["recording_status_callback"] = f"{base_url}{recording_callback}"

                # Durable in-flight marker MUST commit BEFORE the provider
                # network call. A crash after the provider accepted the leg then
                # leaves `dispatching` (potentially successful), never the
                # pre-dispatch `initiating` state.
                if call_sid:
                    marked = await self._mark_outbound_dispatching(
                        db, call_sid, reservation_id
                    )
                    if not marked:
                        if reservation_id:
                            await reservation_service.release_unused_by_id(
                                reservation_id,
                                reason="dispatch_claim_lost",
                                clear_dispatch=False,
                            )
                        return await self._duplicate_outbound_twiml(call_sid)
                dispatch_requested = True

                # The Twilio REST SDK is synchronous — run the participant
                # dial in a worker thread so the event loop is never blocked on
                # the network round-trip (AGENTS.md async rule).
                await asyncio.to_thread(
                    lambda: self.twilio.client.conferences(conference_name)
                    .participants.create(**participant_params)
                )
                # Durable success marker MUST commit immediately after the
                # provider customer leg exists, before any bookkeeping below.
                customer_leg_initiated = True
                if call_sid:
                    await db.execute(
                        """
                        UPDATE call_logs
                        SET outbound_dispatch_state = 'initiated',
                            outbound_dispatch_initiated_at = $2,
                            outbound_dispatch_failed_at = NULL,
                            outbound_dispatch_failure_reason = NULL
                        WHERE call_sid = $1
                          AND outbound_dispatch_state IN ('initiating', 'dispatching')
                        """,
                        call_sid, datetime.now(timezone.utc).isoformat(),
                    )
                if reservation_id and call_sid:
                    await reservation_service.confirm_started(
                        call_sid=call_sid,
                        reservation_id=reservation_id,
                    )
                await _record_callback_attempt()
            except Exception as exc:
                logger.exception(
                    "[ERROR] Failed to dial customer participant into conference (CallSid: %s)",
                    call_sid,
                )
                if not dispatch_requested or not call_sid:
                    # Failure happened before the provider request was sent (or
                    # legacy no-CallSid path): confirmed pre-dispatch failure.
                    await self.close_active_call(call_id)
                    if reservation_id:
                        await reservation_service.release_unused_by_id(
                            reservation_id, reason="provider_dial_failed"
                        )
                    elif call_sid:
                        await self._fail_outbound_dispatch(
                            call_sid, reservation_id, "provider_dial_failed"
                        )
                    await _release_cb_reservation("provider_dial_failed")
                elif customer_leg_initiated:
                    # Provider leg exists and its success marker is durable;
                    # post-initiation bookkeeping failed. Never release the
                    # reservation/dispatch guard for a live customer leg.
                    await self.close_active_call(call_id)
                    await _release_cb_reservation("provider_post_initiation_failed")
                else:
                    outcome, reason = _classify_provider_dispatch_exception(exc)
                    if outcome == "failed":
                        # Confirmed provider rejection/request-shape failure: no
                        # customer leg was created, safe to retry same CallSid.
                        await self.close_active_call(call_id)
                        if reservation_id:
                            await reservation_service.release_unused_by_id(
                                reservation_id, reason=reason
                            )
                        else:
                            await self._fail_outbound_dispatch(
                                call_sid, reservation_id, reason
                            )
                        await _release_cb_reservation(reason)
                    else:
                        # Ambiguous provider response (timeout/network/5xx):
                        # the request may have succeeded. Persist `uncertain`,
                        # keep the reservation protected, and reconcile against
                        # provider evidence before any retry is allowed.
                        now_iso = datetime.now(timezone.utc).isoformat()
                        await db.execute(
                            """
                            UPDATE call_logs
                            SET outbound_dispatch_state = 'uncertain',
                                outbound_dispatch_uncertain_at = $2,
                                outbound_dispatch_failure_reason = $3
                            WHERE call_sid = $1
                              AND outbound_dispatch_state IN ('initiating', 'dispatching')
                              AND outbound_dispatch_reservation_id IS NOT DISTINCT FROM $4
                            """,
                            call_sid, now_iso, reason, reservation_id,
                        )
                        reconciled = await self.reconcile_outbound_dispatch(
                            call_sid, reason="provider_exception"
                        )
                        if reconciled.get("state") == "initiated":
                            # Provider evidence confirmed the customer leg exists:
                            # complete success bookkeeping, never redial.
                            customer_leg_initiated = True
                            try:
                                if reservation_id:
                                    await reservation_service.confirm_started(
                                        call_sid=call_sid,
                                        reservation_id=reservation_id,
                                    )
                                await _record_callback_attempt()
                            except Exception:
                                logger.exception(
                                    "Post-reconciliation bookkeeping failed for CallSid %s",
                                    call_sid,
                                )
                        elif reconciled.get("state") == "failed":
                            # Provider evidence proved no leg exists (already
                            # released by reconciliation); clean local state.
                            await self.close_active_call(call_id)
                            await _release_cb_reservation(reason)
                        else:
                            logger.warning(
                                "[DISPATCH UNCERTAIN] CallSid %s outcome unresolved (%s); "
                                "reservation retained and redispatch blocked",
                                call_sid, reconciled.get("status"),
                            )

        if not provider_attempted:
            if reservation_id:
                await self.close_active_call(call_id)
                await reservation_service.release_unused_by_id(
                    reservation_id, reason="provider_not_configured"
                )
            elif call_sid:
                await self._fail_outbound_dispatch(
                    call_sid, reservation_id, "provider_not_configured"
                )
        # 4. Return the browser TwiML: operator enters the conference silently and hears the early_media ringing
        return f"""<?xml version="1.0" encoding="UTF-8"?>
<Response>
    <Dial>
        <Conference startConferenceOnEnter="true" endConferenceOnExit="true" waitUrl="" beep="false" statusCallbackEvent="start end join leave" statusCallback="{_xml_attr(conference_callback)}">
            {_xml_attr(conference_name)}
        </Conference>
    </Dial>
</Response>"""

    async def handle_inbound_voice(
        self,
        from_number: str | None,
        to_number: str | None,
        call_sid: str | None,
    ) -> str:
        """
        Resolve the calling entity, lock the Sticky Caller ID, log the call,
        and return the TwiML bridging the call to the WebRTC browser client.
        """
        if callback_workflow_enabled():
            return await self._handle_inbound_voice_phase2c(
                from_number=from_number, to_number=to_number, call_sid=call_sid
            )
        db = self.db
        lead_id = None
        agent_id = None
        buyer_id = None

        # Resolve entity by phone number
        if from_number:
            agent = await db.fetchrow("SELECT id FROM agents WHERE phone = $1 AND deleted_at IS NULL", from_number)
            if agent:
                agent_id = agent["id"]
            else:
                # Buyers are checked before prospects: a known buyer must never
                # be attributed to the seller pipeline (migration 073).
                key = phone_key(from_number)
                buyer = (
                    await db.fetchrow(
                        "SELECT id FROM buyers WHERE phone_key = $1 AND deleted_at IS NULL",
                        key,
                    )
                    if key else None
                )
                if buyer:
                    buyer_id = buyer["id"]
                else:
                    lead = await db.fetchrow("SELECT id FROM leads WHERE owner_phone = $1 AND deleted_at IS NULL", from_number)
                    if lead:
                        lead_id = lead["id"]

        # 1. Lock Sticky Caller ID on inbound match if not already set
        if from_number and to_number:
            active_numbers = self.twilio.get_active_caller_ids()
            if to_number in active_numbers:
                if lead_id:
                    row = await db.fetchrow("SELECT assigned_caller_id FROM leads WHERE id = $1", lead_id)
                    if row and not row["assigned_caller_id"]:
                        await db.execute("UPDATE leads SET assigned_caller_id = $1 WHERE id = $2", to_number, lead_id)
                elif agent_id:
                    row = await db.fetchrow("SELECT assigned_caller_id FROM agents WHERE id = $1", agent_id)
                    if row and not row["assigned_caller_id"]:
                        await db.execute("UPDATE agents SET assigned_caller_id = $1 WHERE id = $2", to_number, agent_id)
                elif buyer_id:
                    row = await db.fetchrow("SELECT assigned_caller_id FROM buyers WHERE id = $1", buyer_id)
                    if row and not row["assigned_caller_id"]:
                        await db.execute("UPDATE buyers SET assigned_caller_id = $1 WHERE id = $2", to_number, buyer_id)

        # Resolve tenant for inbound ring targets (never cross-org).
        organization_id = None
        if lead_id:
            org_row = await db.fetchrow(
                "SELECT organization_id FROM leads WHERE id = $1", lead_id
            )
            if org_row:
                organization_id = org_row["organization_id"]
        elif agent_id:
            org_row = await db.fetchrow(
                "SELECT organization_id FROM agents WHERE id = $1", agent_id
            )
            if org_row:
                organization_id = org_row["organization_id"]
        elif buyer_id:
            org_row = await db.fetchrow(
                "SELECT organization_id FROM buyers WHERE id = $1", buyer_id
            )
            if org_row:
                organization_id = org_row["organization_id"]

        # 2. Log initial call entry in call_logs
        if call_sid:
            log_id = str(uuid.uuid4())
            now = datetime.now(timezone.utc).isoformat()
            snapshot = await self._entity_snapshot(
                db, lead_id=lead_id, agent_id=agent_id, buyer_id=buyer_id
            )
            if not organization_id:
                organization_id = snapshot.get("organization_id")
            contact_phone = from_number or snapshot.get("contact_phone")
            contact_phone_key = phone_key(contact_phone) if contact_phone else None
            await db.execute("""
                INSERT INTO call_logs (
                    id, call_sid, lead_id, agent_id, buyer_id, direction, created_at,
                    organization_id, contact_phone, contact_phone_key,
                    contact_name_snapshot, from_phone_key, to_phone_key,
                    provider_status, relationship_owner_operator_id_at_call,
                    call_context, outcome_state
                )
                VALUES ($1, $2, $3, $4, $5, 'inbound', $6, $7, $8, $9, $10, $11, $12,
                        'ringing', $13, 'inbound', 'not_required')
                ON CONFLICT (call_sid) DO NOTHING
            """, log_id, call_sid, lead_id, agent_id, buyer_id, now, organization_id,
                contact_phone, contact_phone_key, snapshot.get("contact_name"),
                phone_key(from_number) if from_number else None,
                phone_key(to_number) if to_number else None,
                snapshot.get("relationship_owner_operator_id"))

        # 2b. Offline overflow: when no inbound-call-eligible operator in the
        # caller's org has a live WebRTC device, ring the configured
        # offline-forward number (e.g. the owner's cell) instead of the browser
        # clients that will never answer. An app/ops admin who does not answer
        # calls is opted out via receives_inbound_calls and never blocks this.
        # The forwarded leg's caller ID is the number the caller dialed, so the
        # receiving cell recognises the business line; an unanswered forward
        # still falls through to the standard voicemail/fallback handler.
        forward_number = await self._offline_forward_number(organization_id)
        if forward_number and not await self.has_online_operator(organization_id):
            # P2-7: no phone numbers in logs (PII) — CallSid correlates the call.
            logger.info(
                "[OFFLINE FORWARD] Routing inbound call to offline forward number (CallSid: %s)",
                call_sid,
            )
            return self._offline_forward_twiml(to_number, forward_number)

        # 3. Construct recording callback URL with query parameters.
        # Twilio requires an ABSOLUTE callback URL: a relative path is rejected,
        # so the recording (and its duration) never lands and inbound talk time
        # stays 0.
        query_params = []
        if lead_id:
            query_params.append(f"lead_id={lead_id}")
        if agent_id:
            query_params.append(f"agent_id={agent_id}")
        if buyer_id:
            query_params.append(f"buyer_id={buyer_id}")

        query_str = f"?{'&'.join(query_params)}" if query_params else ""
        base_url = os.getenv("BACKEND_URL", "https://dba-systems-backend.onrender.com").rstrip("/")
        recording_callback = f"{base_url}/api/twilio/webhooks/recording{query_str}"

        # 4. Ring org-scoped WebRTC identities for 15s (multi-user, tenant-safe).
        # Token identity is JWT sub (= username). Unknown callers use default only.
        # P2-5: callback URL and client identities are request/DB-derived — XML-escape.
        # Recording is opt-out per org: while disabled, the record attribute and
        # its callback are omitted entirely (Twilio's <Dial> default is
        # do-not-record), so the call still bridges — only the recording is off.
        record_calls = await self._recordings_enabled(organization_id)
        dial_attrs = (
            ' timeout="15" action="/api/twilio/webhooks/voice/fallback"'
            if not record_calls
            else f' timeout="15" record="record-from-answer" recordingStatusCallback="{_xml_attr(recording_callback)}" action="/api/twilio/webhooks/voice/fallback"'
        )
        client_twiml = await self._inbound_client_dial_targets(
            organization_id,
            preferred_username=await self._relationship_owner_username(
                lead_id=lead_id, agent_id=agent_id, buyer_id=buyer_id
            ),
        )
        return f"""<?xml version="1.0" encoding="UTF-8"?>
<Response>
    <Dial{dial_attrs}>
{client_twiml}
    </Dial>
</Response>"""

    async def _handle_inbound_voice_phase2c(
        self,
        *,
        from_number: str | None,
        to_number: str | None,
        call_sid: str | None,
    ) -> str:
        """Phase 2C inbound routing: receiving-number org → canonical caller
        identity → staged availability ring → forwarding/voicemail.
        """
        db = self.db
        organization_id = await self._resolve_receiving_organization(to_number)
        now = datetime.now(timezone.utc).isoformat()

        if not organization_id:
            if call_sid:
                await db.execute(
                    """
                    INSERT INTO call_logs (
                        id, call_sid, direction, created_at, provider_status,
                        from_phone_key, to_phone_key
                    ) VALUES ($1,$2,'inbound',$3,'failed',$4,$5)
                    ON CONFLICT (call_sid) DO NOTHING
                    """,
                    str(uuid.uuid4()), call_sid, now,
                    phone_key(from_number) if from_number else None,
                    phone_key(to_number) if to_number else None,
                )
            await self._record_unmapped_intake(
                call_sid=call_sid, from_number=from_number, to_number=to_number
            )
            return self._unavailable_twiml()

        lead_id = None
        agent_id = None
        buyer_id = None
        relationship_owner_id = None
        identity_ambiguous = False
        if from_number:
            resolved = await PhoneIdentityService(db).resolve(
                from_number, organization_id=organization_id
            )
            selected = resolved.get("selected") if resolved.get("unambiguous") else None
            if not selected and (resolved.get("matches") or []):
                identity_ambiguous = True
            if selected:
                if selected.get("entity_type") == "lead":
                    lead_id = selected.get("entity_id")
                elif selected.get("entity_type") == "agent":
                    agent_id = selected.get("entity_id")
                elif selected.get("entity_type") == "buyer":
                    buyer_id = selected.get("entity_id")
                relationship_owner_id = selected.get("owner_operator_id")

        # Sticky Caller ID is preserved for matched entities.
        if from_number and to_number and (lead_id or agent_id or buyer_id):
            if to_number in self.twilio.get_active_caller_ids():
                table = "leads" if lead_id else "agents" if agent_id else "buyers"
                entity_id = lead_id or agent_id or buyer_id
                row = await db.fetchrow(
                    f"SELECT assigned_caller_id FROM {table} WHERE id = $1", entity_id
                )
                if row and not row.get("assigned_caller_id"):
                    await db.execute(
                        f"UPDATE {table} SET assigned_caller_id = $1 WHERE id = $2",
                        to_number, entity_id,
                    )

        snapshot = await self._entity_snapshot(
            db, lead_id=lead_id, agent_id=agent_id, buyer_id=buyer_id
        )
        if snapshot.get("relationship_owner_operator_id"):
            relationship_owner_id = snapshot["relationship_owner_operator_id"]
        contact_phone = from_number or snapshot.get("contact_phone")

        if call_sid:
            await db.execute(
                """
                INSERT INTO call_logs (
                    id, call_sid, lead_id, agent_id, buyer_id, direction, created_at,
                    organization_id, contact_phone, contact_phone_key,
                    contact_name_snapshot, from_phone_key, to_phone_key,
                    provider_status, relationship_owner_operator_id_at_call
                ) VALUES ($1,$2,$3,$4,$5,'inbound',$6,$7,$8,$9,$10,$11,$12,'ringing',$13)
                ON CONFLICT (call_sid) DO NOTHING
                """,
                str(uuid.uuid4()), call_sid, lead_id, agent_id, buyer_id, now,
                organization_id, contact_phone,
                phone_key(contact_phone) if contact_phone else None,
                snapshot.get("contact_name"),
                phone_key(from_number) if from_number else None,
                phone_key(to_number) if to_number else None,
                relationship_owner_id,
            )

        contact_type = "lead" if lead_id else "agent" if agent_id else "buyer" if buyer_id else None
        contact_id = lead_id or agent_id or buyer_id
        available = await self._available_inbound_operators(organization_id, contact_type)
        preferred_username = await self._preferred_inbound_username(
            organization_id=organization_id,
            phone=from_number,
            contact_type=contact_type,
            contact_id=contact_id,
            relationship_owner_id=relationship_owner_id,
            available=available,
            allow_unknown_context=not identity_ambiguous,
        )
        record_calls = await self._recordings_enabled(organization_id)
        recording_callback = self._recording_callback_url(lead_id, agent_id, buyer_id)
        ring_cfg = get_ring_config()

        if preferred_username:
            if call_sid:
                await db.execute(
                    """
                    UPDATE call_logs
                    SET inbound_primary_username = $2, runtime_routing_stage = 'priority'
                    WHERE call_sid = $1
                    """,
                    call_sid, preferred_username,
                )
            return await self._stage_dial_twiml(
                [preferred_username],
                timeout_seconds=ring_cfg["priority_seconds"],
                stage="priority",
                to_number=to_number,
                record_calls=record_calls,
                recording_callback=recording_callback,
            )

        pool = [r["username"] for r in available if r.get("username")]
        if pool:
            if call_sid:
                await db.execute(
                    "UPDATE call_logs SET runtime_routing_stage = 'pool' WHERE call_sid = $1",
                    call_sid,
                )
            return await self._stage_dial_twiml(
                pool,
                timeout_seconds=ring_cfg["pool_seconds"],
                stage="pool",
                to_number=to_number,
                record_calls=record_calls,
                recording_callback=recording_callback,
            )

        # No available browser representative: forward if configured, otherwise
        # voicemail now. A call that reaches voicemail without an answer is
        # genuinely missed and creates callback work immediately (no <Dial>
        # action callback will fire when no Dial verb was returned).
        forward_number = await self._offline_forward_number(organization_id)
        if forward_number:
            if call_sid:
                await db.execute(
                    "UPDATE call_logs SET runtime_routing_stage = 'forward' WHERE call_sid = $1",
                    call_sid,
                )
            logger.info(
                "[OFFLINE FORWARD] Routing inbound call directly to offline forward number (CallSid: %s)",
                call_sid,
            )
            return self._offline_forward_twiml(to_number, forward_number, stage="forward")

        if call_sid:
            await self._finalize_missed_inbound_phase2c(
                call_sid=call_sid,
                status="no-answer",
                stage="voicemail",
                from_number=from_number,
                to_number=to_number,
            )
        return VOICEMAIL_TWIML if record_calls else VOICEMAIL_TWIML_NO_RECORD

    async def _relationship_owner_username(
        self,
        *,
        lead_id: str | None = None,
        agent_id: str | None = None,
        buyer_id: str | None = None,
    ) -> str | None:
        """
        Resolve the relationship owner's username for preferential inbound
        routing. Buyers reuse assigned_representative_id; leads inherit the
        owner of their linked agent when present. Best-effort: any lookup
        failure falls back to the existing org-wide ring.
        """
        try:
            if agent_id:
                row = await self.db.fetchrow(
                    """
                    SELECT o.username
                    FROM agents a
                    JOIN operators o ON o.id = a.owner_operator_id
                    WHERE a.id = $1 AND a.deleted_at IS NULL
                      AND o.deleted_at IS NULL AND COALESCE(o.is_active, 1) = 1
                      AND COALESCE(o.receives_inbound_calls, 1) = 1
                    """,
                    agent_id,
                )
            elif buyer_id:
                row = await self.db.fetchrow(
                    """
                    SELECT o.username
                    FROM buyers b
                    JOIN operators o ON o.id = b.assigned_representative_id
                    WHERE b.id = $1 AND b.deleted_at IS NULL
                      AND o.deleted_at IS NULL AND COALESCE(o.is_active, 1) = 1
                      AND COALESCE(o.receives_inbound_calls, 1) = 1
                    """,
                    buyer_id,
                )
            elif lead_id:
                row = await self.db.fetchrow(
                    """
                    SELECT o.username
                    FROM leads l
                    JOIN agents a ON a.id = l.agent_id AND a.deleted_at IS NULL
                    JOIN operators o ON o.id = a.owner_operator_id
                    WHERE l.id = $1 AND l.deleted_at IS NULL
                      AND o.deleted_at IS NULL AND COALESCE(o.is_active, 1) = 1
                      AND COALESCE(o.receives_inbound_calls, 1) = 1
                    """,
                    lead_id,
                )
            else:
                row = None
            return row["username"] if row else None
        except Exception:
            return None

    async def _relationship_owner_id(
        self,
        *,
        lead_id: str | None = None,
        agent_id: str | None = None,
        buyer_id: str | None = None,
    ) -> str | None:
        """Operator id of the relationship owner (for missed-call routing)."""
        try:
            if agent_id:
                row = await self.db.fetchrow(
                    """
                    SELECT o.id
                    FROM agents a
                    JOIN operators o ON o.id = a.owner_operator_id
                    WHERE a.id = $1 AND a.deleted_at IS NULL
                      AND o.deleted_at IS NULL AND COALESCE(o.is_active, 1) = 1
                    """,
                    agent_id,
                )
            elif buyer_id:
                row = await self.db.fetchrow(
                    """
                    SELECT o.id
                    FROM buyers b
                    JOIN operators o ON o.id = b.assigned_representative_id
                    WHERE b.id = $1 AND b.deleted_at IS NULL
                      AND o.deleted_at IS NULL AND COALESCE(o.is_active, 1) = 1
                    """,
                    buyer_id,
                )
            elif lead_id:
                row = await self.db.fetchrow(
                    """
                    SELECT o.id
                    FROM leads l
                    JOIN agents a ON a.id = l.agent_id AND a.deleted_at IS NULL
                    JOIN operators o ON o.id = a.owner_operator_id
                    WHERE l.id = $1 AND l.deleted_at IS NULL
                      AND o.deleted_at IS NULL AND COALESCE(o.is_active, 1) = 1
                    """,
                    lead_id,
                )
            else:
                row = None
            return row["id"] if row else None
        except Exception:
            return None

    async def _inbound_client_dial_targets(
        self, organization_id: str | None, preferred_username: str | None = None
    ) -> str:
        """
        Build <Client> elements for inbound-call-eligible operators in the
        caller's organization.

        Never rings every operator in the DB (cross-tenant leak). Only
        operators with receives_inbound_calls = 1 are rung, so an app/ops admin
        who does not answer calls is not disturbed (and does not need to be, as
        they are also excluded from has_online_operator). Unknown callers (no
        org) dial only TWILIO_DEFAULT_CLIENT_IDENTITY or the legacy "admin"
        seed identity so busy soft-reject disposition stays meaningful.

        When the caller is a known contact whose relationship has an owner,
        that owner is ordered first; every other eligible representative still
        rings as fallback so coverage is preserved when the owner is
        unavailable.
        """
        identities: list[str] = []
        seen: set[str] = set()

        def _add(name: str | None) -> None:
            cleaned = (name or "").strip()
            if not cleaned:
                return
            key = cleaned.lower()
            if key in seen:
                return
            seen.add(key)
            identities.append(cleaned)

        if organization_id:
            rows = await self.db.fetch(
                """
                SELECT username FROM operators
                WHERE deleted_at IS NULL
                  AND COALESCE(is_active, 1) = 1
                  AND COALESCE(receives_inbound_calls, 1) = 1
                  AND organization_id = $1
                ORDER BY username
                """,
                organization_id,
            )
            usernames = [row["username"] for row in rows if row.get("username")]
            preferred = (preferred_username or "").strip()
            if preferred:
                matched = next(
                    (u for u in usernames if u.lower() == preferred.lower()), None
                )
                if matched:
                    _add(matched)
            for username in usernames:
                _add(username)

        if not identities:
            default_identity = (
                os.getenv("TWILIO_DEFAULT_CLIENT_IDENTITY") or "admin"
            ).strip() or "admin"
            _add(default_identity)

        return "\n".join(
            f'        <Client>{_xml_attr(identity)}</Client>' for identity in identities
        )

    async def handle_voice_fallback(
        self,
        from_number: str | None,
        to_number: str | None,
        call_sid: str | None,
        dial_status: str,
        dial_duration: int = 0,
        stage: str | None = None,
    ) -> str:
        """
        Handle an unanswered/busy/rejected inbound call: move the caller to the
        Callbacks list (creating a Prospect so zero calls are lost), record
        missed or busy disposition, and return the voicemail TwiML. An answered
        call also reports its DialCallDuration here, which is persisted as the
        inbound talk time.

        DialCallStatus from Twilio after <Dial>: completed | busy | no-answer |
        failed | canceled. When every Client rejects (Option A soft-reject or
        single default identity busy), status is busy â†’ disposition "busy";
        mixed offline/timeout remains "missed".
        """
        if callback_workflow_enabled():
            return await self._handle_voice_fallback_phase2c(
                from_number=from_number,
                to_number=to_number,
                call_sid=call_sid,
                dial_status=dial_status,
                dial_duration=dial_duration,
                stage=stage,
            )
        db = self.db
        lead_id = None
        agent_id = None
        buyer_id = None

        # Normalize Twilio DialCallStatus → canonical disposition
        status_norm = (dial_status or "").strip().lower()
        # Answered leg already finished — do not play voicemail or rewrite
        # lists, but DO capture the real talk time (DialCallDuration): this
        # action callback is the only place an answered inbound call's duration
        # is reported, so without it inbound talk time stays 0. The
        # COALESCE guard only ever raises a stored duration.
        if status_norm == "completed":
            duration = int(dial_duration or 0)
            if call_sid and duration > 0:
                await db.execute(
                    """
                    UPDATE call_logs
                    SET duration = $1,
                        provider_status = 'completed',
                        answered_at = COALESCE(answered_at, $3),
                        ended_at = COALESCE(ended_at, $3)
                    WHERE call_sid = $2 AND COALESCE(duration, 0) < $1
                    """,
                    duration, call_sid, datetime.now(timezone.utc).isoformat(),
                )
            return EMPTY_TWIML

        if status_norm == "busy":
            disposition = "busy"
        else:
            disposition = "missed"

        # Human-readable destination for the notification body; narrowed to the
        # Callbacks Unknown list while handling an unmatched caller below.
        destination_label = "the callbacks list"

        # One unit of work: the caller's list move (or the new unknown-caller
        # Prospect) and the call_log disposition write commit together, so a
        # crash can never leave a missed call with no queue placement (or a
        # placed caller with no disposition). Twilio retries the action callback
        # on failure, so the whole block is safely re-runnable.
        async with transaction(db) as conn:
            if from_number:
                # Check Agent
                agent = await conn.fetchrow("SELECT id, full_name, list_id FROM agents WHERE phone = $1 AND deleted_at IS NULL", from_number)
                if agent:
                    agent_id = agent["id"]
                    display_name = agent.get("full_name") or "an agent"
                    display_detail = "agent"
                    now = datetime.now(timezone.utc).isoformat()
                    await conn.execute(
                        "UPDATE agents SET list_id = 'agent-callbacks-list', last_contacted_at = $2, updated_at = $2 WHERE id = $1",
                        agent_id, now
                    )
                    # Lazy import: agents.service imports this module at module
                    # load (the Twilio singleton), so a top-level import would
                    # be circular. Missed inbound calls are another dial-out
                    # path that can empty a market list.
                    from agents.service import prune_empty_auto_list

                    await prune_empty_auto_list(conn, agent.get("list_id"))
                else:
                    # Check Buyer before creating/attributing a Prospect: buyer
                    # callers must never leak into the seller pipeline.
                    key = phone_key(from_number)
                    buyer = (
                        await conn.fetchrow(
                            "SELECT id, full_name FROM buyers "
                            "WHERE phone_key = $1 AND deleted_at IS NULL",
                            key,
                        )
                        if key else None
                    )
                    if buyer:
                        buyer_id = buyer["id"]
                        display_name = buyer.get("full_name") or "a buyer"
                        display_detail = "buyer"
                        destination_label = "the buyer callbacks list"
                        await conn.execute(
                            "UPDATE buyers SET list_id = $2, updated_at = $3 WHERE id = $1",
                            buyer_id,
                            BUYER_CALLBACKS_LIST_ID,
                            datetime.now(timezone.utc).isoformat(),
                        )
                    else:
                        # Check Lead
                        lead = await conn.fetchrow(
                            "SELECT id, owner_name, address, list_id FROM leads WHERE owner_phone = $1 AND deleted_at IS NULL",
                            from_number,
                        )
                        if lead:
                            lead_id = lead["id"]
                            display_name = lead.get("owner_name") or "a prospect"
                            display_detail = lead.get("address") or None
                            # A lead the system auto-created for an unknown caller
                            # stays on the Callbacks Unknown queue across repeat calls;
                            # a genuine prospect/lead moves to the standard Callbacks
                            # list.
                            callback_list_id = (
                                PROSPECT_CALLBACKS_UNKNOWN_LIST_ID
                                if lead.get("list_id") == PROSPECT_CALLBACKS_UNKNOWN_LIST_ID
                                else PROSPECT_CALLBACKS_LIST_ID
                            )
                            destination_label = (
                                "the Callbacks Unknown list"
                                if callback_list_id == PROSPECT_CALLBACKS_UNKNOWN_LIST_ID
                                else "the callbacks list"
                            )
                            await conn.execute(
                                "UPDATE leads SET list_id = $2, updated_at = $3 WHERE id = $1",
                                lead_id, callback_list_id, datetime.now(timezone.utc).isoformat()
                            )
                        else:
                            # Fallback: create a new Prospect on the Callbacks Unknown
                            # queue so zero calls are lost. organization_id MUST be set
                            # or tenant-scoped reads (GET /api/leads/{id}) hide the row
                            # — the old INSERT omitted it, which is why the lead never
                            # appeared in any callbacks list and the notification link
                            # 404'd.
                            lead_id = str(uuid.uuid4())
                            now = datetime.now(timezone.utc).isoformat()
                            await conn.execute("""
                                INSERT INTO leads (
                                    id, address, owner_phone, lead_source, kanban_stage, list_id,
                                    assigned_caller_id, organization_id, created_at, updated_at
                                )
                                VALUES ($1, $2, $3, 'Other', 'Prospect', $4, $5, $6, $7, $7)
                            """, lead_id, f"Inbound Call ({from_number})", from_number,
                                PROSPECT_CALLBACKS_UNKNOWN_LIST_ID, to_number,
                                DEFAULT_ORG_ID, now)
                            # Inbound callers enter the direct lane; seed the entry
                            # stage so they are not invisible to Stage-to-Stage.
                            await record_initial_stage(conn, lead_id, "Prospect", now)
                            # Durable acquisition attribution: a missed inbound
                            # call is an Inbound acquisition from the Phone.
                            await record_original_acquisition(
                                conn,
                                entity_type="lead",
                                entity_id=lead_id,
                                organization_id=DEFAULT_ORG_ID,
                                method=ACQUISITION_INBOUND,
                                source="Phone",
                                acquired_at=now,
                                evidence_key=f"inbound-call:{from_number}",
                            )
                            display_name = from_number
                            display_detail = "unknown caller"
                            destination_label = "the Callbacks Unknown list"

                # Persist the missed/busy call result and available factual
                # snapshots for every caller type. Historically only the
                # no-from-number branch wrote this disposition, leaving known
                # missed calls without a result and hiding them from history.
                if call_sid:
                    snapshot = await self._entity_snapshot(
                        conn, lead_id=lead_id, agent_id=agent_id, buyer_id=buyer_id
                    )
                    contact_phone = snapshot.get("contact_phone") or from_number
                    contact_name = snapshot.get("contact_name") or display_name
                    now_iso = datetime.now(timezone.utc).isoformat()
                    updated = await conn.execute(
                        """
                        UPDATE call_logs
                        SET disposition = $1,
                            provider_status = $2,
                            lead_id = COALESCE(lead_id, $3),
                            agent_id = COALESCE(agent_id, $4),
                            buyer_id = COALESCE(buyer_id, $5),
                            organization_id = COALESCE(organization_id, $6),
                            contact_phone = COALESCE(contact_phone, $7),
                            contact_phone_key = COALESCE(contact_phone_key, $8),
                            contact_name_snapshot = COALESCE(contact_name_snapshot, $9),
                            from_phone_key = COALESCE(from_phone_key, $10),
                            to_phone_key = COALESCE(to_phone_key, $11),
                            relationship_owner_operator_id_at_call = COALESCE(
                                relationship_owner_operator_id_at_call, $12
                            ),
                            ended_at = COALESCE(ended_at, $13)
                        WHERE call_sid = $14
                        """,
                        disposition,
                        disposition,
                        lead_id,
                        agent_id,
                        buyer_id,
                        snapshot.get("organization_id"),
                        contact_phone,
                        phone_key(contact_phone) if contact_phone else None,
                        contact_name,
                        phone_key(from_number) if from_number else None,
                        phone_key(to_number) if to_number else None,
                        snapshot.get("relationship_owner_operator_id"),
                        now_iso,
                        call_sid,
                    )
                    if int(str(updated).split()[-1]) == 0:
                        log_id = str(uuid.uuid4())
                        await conn.execute(
                            """
                            INSERT INTO call_logs (
                                id, call_sid, lead_id, agent_id, buyer_id, direction,
                                disposition, created_at, organization_id, contact_phone,
                                contact_phone_key, contact_name_snapshot,
                                from_phone_key, to_phone_key, provider_status,
                                relationship_owner_operator_id_at_call, ended_at
                            )
                            VALUES ($1,$2,$3,$4,$5,'inbound',$6,$7,$8,$9,$10,$11,$12,$13,$6,$14,$7)
                            ON CONFLICT (call_sid) DO UPDATE
                            SET disposition = EXCLUDED.disposition,
                                provider_status = EXCLUDED.provider_status
                            """,
                            log_id,
                            call_sid,
                            lead_id,
                            agent_id,
                            buyer_id,
                            disposition,
                            now_iso,
                            snapshot.get("organization_id"),
                            contact_phone,
                            phone_key(contact_phone) if contact_phone else None,
                            contact_name,
                            phone_key(from_number) if from_number else None,
                            phone_key(to_number) if to_number else None,
                            snapshot.get("relationship_owner_operator_id"),
                        )
            else:
                display_name = None
                display_detail = None

                # Prefer UPDATE of the row created on ring; INSERT if missing
                if call_sid:
                    updated = await conn.execute(
                        """
                        UPDATE call_logs
                        SET disposition = $1,
                            lead_id = COALESCE(lead_id, $2),
                            agent_id = COALESCE(agent_id, $3)
                        WHERE call_sid = $4
                        """,
                        disposition,
                        lead_id,
                        agent_id,
                        call_sid,
                    )
                    if int(str(updated).split()[-1]) == 0:
                        log_id = str(uuid.uuid4())
                        now = datetime.now(timezone.utc).isoformat()
                        await conn.execute("""
                            INSERT INTO call_logs (id, call_sid, lead_id, agent_id, direction, disposition, created_at)
                            VALUES ($1, $2, $3, $4, 'inbound', $5, $6)
                            ON CONFLICT (call_sid) DO UPDATE SET disposition = EXCLUDED.disposition
                        """, log_id, call_sid, lead_id, agent_id, disposition, now)

        # TwiML Voicemail Greeting with recording callback. When the caller's
        # org has disabled recording, return the greeting WITHOUT the <Record>
        # verb so no recording minutes are billed (the verb's absence is the
        # only change — the caller still hears the message and the call still
        # lands on the Callbacks list above).
        organization_id = None
        if lead_id:
            org_row = await db.fetchrow(
                "SELECT organization_id FROM leads WHERE id = $1", lead_id
            )
            if org_row:
                organization_id = org_row["organization_id"]
        elif agent_id:
            org_row = await db.fetchrow(
                "SELECT organization_id FROM agents WHERE id = $1", agent_id
            )
            if org_row:
                organization_id = org_row["organization_id"]
        elif buyer_id:
            org_row = await db.fetchrow(
                "SELECT organization_id FROM buyers WHERE id = $1", buyer_id
            )
            if org_row:
                organization_id = org_row["organization_id"]

        # In-app notification (best-effort): the relationship owner receives
        # the missed-call alert when the contact has one; otherwise every
        # active operator in the org shares the callback. Keyed on the call
        # itself (dedupe per call_sid), so repeat callers notify again on every
        # missed attempt. Emit failures never break the TwiML response.
        if display_name is not None:
            try:
                from notifications.service import NotificationService

                owner_operator_id = await self._relationship_owner_id(
                    lead_id=lead_id, agent_id=agent_id, buyer_id=buyer_id
                )
                await NotificationService(db).emit(
                    event_type="call.missed",
                    organization_id=organization_id,
                    title=f"Missed call from {display_name}",
                    body=(
                        f"Inbound call from {display_name} "
                        f"({display_detail or 'unknown caller'}) was "
                        f"{'busy' if disposition == 'busy' else 'missed'}"
                        f" and routed to {destination_label}."
                    ),
                    entity_type="call",
                    entity_id=call_sid or str(uuid.uuid4()),
                    link=f"/leads/{lead_id}" if lead_id else None,
                    recipient_operator_ids=(
                        [owner_operator_id] if owner_operator_id else None
                    ),
                )
            except Exception:
                logger.exception(
                    "call.missed notification emit failed for call %s (best-effort)",
                    call_sid,
                )

        if await self._recordings_enabled(organization_id):
            return VOICEMAIL_TWIML
        return VOICEMAIL_TWIML_NO_RECORD

    async def _get_or_create_inbound_call_for_fallback(
        self,
        *,
        call_sid: str,
        from_number: str | None,
        to_number: str | None,
    ) -> dict | None:
        if not call_sid:
            return None
        row = await self.db.fetchrow("SELECT * FROM call_logs WHERE call_sid = $1", call_sid)
        if row:
            return dict(row)
        organization_id = await self._resolve_receiving_organization(to_number)
        now = datetime.now(timezone.utc).isoformat()
        call_id = str(uuid.uuid4())
        await self.db.execute(
            """
            INSERT INTO call_logs (
                id, call_sid, direction, created_at, organization_id, contact_phone,
                contact_phone_key, from_phone_key, to_phone_key, provider_status
            ) VALUES ($1,$2,'inbound',$3,$4,$5,$6,$7,$8,'ringing')
            ON CONFLICT (call_sid) DO NOTHING
            """,
            call_id, call_sid, now, organization_id, from_number,
            phone_key(from_number) if from_number else None,
            phone_key(from_number) if from_number else None,
            phone_key(to_number) if to_number else None,
        )
        row = await self.db.fetchrow("SELECT * FROM call_logs WHERE call_sid = $1", call_sid)
        return dict(row) if row else None

    @staticmethod
    def _call_is_confirmed_answered(call: dict) -> bool:
        if call.get("answered_at") or call.get("answered_by_operator_id"):
            return True
        if str(call.get("provider_status") or "").lower() in ("completed", "in_progress"):
            return True
        return call.get("inbound_handling") in (
            "answered_employee", "forwarded_unconfirmed", "forwarded_confirmed"
        )

    async def _handle_voice_fallback_phase2c(
        self,
        *,
        from_number: str | None,
        to_number: str | None,
        call_sid: str | None,
        dial_status: str,
        dial_duration: int,
        stage: str | None,
    ) -> str:
        """Idempotent Phase 2C fallback: staged ringing, forwarding, voicemail,
        missed-call obligation creation, and terminal-state precedence."""
        db = self.db
        status_norm = (dial_status or "").strip().lower()
        stage_norm = (stage or "").strip().lower() or None
        call = await self._get_or_create_inbound_call_for_fallback(
            call_sid=call_sid or "", from_number=from_number, to_number=to_number
        )
        if call is None:
            return self._empty_twiml()
        call_id = str(call["id"])
        effective_stage = stage_norm or call.get("runtime_routing_stage")

        if status_norm == "completed":
            duration = max(0, int(dial_duration or 0))
            now_iso = datetime.now(timezone.utc).isoformat()
            if effective_stage == "forward":
                # Provider-completed forwarded call: preserve provider result,
                # mark handling unconfirmed, never attribute/resolve.
                await db.execute(
                    """
                    UPDATE call_logs
                    SET provider_status = 'completed',
                        duration = CASE
                            WHEN duration IS NULL OR duration < $2 THEN $2
                            ELSE duration END,
                        ended_at = COALESCE(ended_at, $3),
                        runtime_routing_stage = 'forward',
                        inbound_handling = CASE
                            WHEN inbound_handling = 'forwarded_confirmed'
                            THEN inbound_handling
                            ELSE 'forwarded_unconfirmed' END
                    WHERE id = $1
                    """,
                    call_id, duration, now_iso,
                )
                await CallbackService(db).release_active_call_reservation(
                    call_sid or "", reason="forwarded_completed"
                )
                return self._empty_twiml()

            # Confirmed browser/employee answer. Delayed duplicate fallback
            # events must never downgrade this terminal answer to missed.
            await db.execute(
                """
                UPDATE call_logs
                SET provider_status = 'completed',
                    duration = CASE
                        WHEN duration IS NULL OR duration < $2 THEN $2
                        ELSE duration END,
                    answered_at = COALESCE(answered_at, $3),
                    ended_at = COALESCE(ended_at, $3),
                    inbound_handling = CASE
                        WHEN inbound_handling = 'forwarded_confirmed'
                             OR inbound_handling = 'forwarded_unconfirmed'
                        THEN inbound_handling
                        ELSE 'answered_employee' END
                WHERE id = $1
                """,
                call_id, duration, now_iso,
            )
            await CallbackService(db).release_active_call_reservation(
                call_sid or "", reason="call_ended"
            )
            return self._empty_twiml()

        # Never let a delayed non-answer callback downgrade a confirmed answer.
        if self._call_is_confirmed_answered(call):
            await CallbackService(db).release_active_call_reservation(
                call_sid or "", reason="stale_fallback_ignored"
            )
            return self._empty_twiml()

        if status_norm == "canceled":
            # Caller abandoned before any answer: genuinely missed, no voicemail.
            if call.get("organization_id"):
                await self._finalize_missed_inbound_phase2c(
                    call_sid=call_sid or call.get("call_sid"),
                    status="canceled",
                    stage=effective_stage or "abandoned",
                    from_number=from_number,
                    to_number=to_number,
                )
            return self._empty_twiml()

        ring_cfg = get_ring_config()
        record_calls = await self._recordings_enabled(call.get("organization_id"))
        recording_callback = self._recording_callback_url(
            call.get("lead_id"), call.get("agent_id"), call.get("buyer_id")
        )

        if stage_norm == "priority":
            fallback_contact_type = (
                "lead" if call.get("lead_id")
                else ("agent" if call.get("agent_id")
                      else ("buyer" if call.get("buyer_id") else None))
            )
            available = await self._available_inbound_operators(
                call.get("organization_id"), fallback_contact_type
            )
            primary_username = call.get("inbound_primary_username")
            remaining = [
                r["username"] for r in available
                if r.get("username")
                and str(r.get("username") or "").lower() != str(primary_username or "").lower()
            ]
            if remaining:
                await db.execute(
                    "UPDATE call_logs SET runtime_routing_stage = 'pool' WHERE id = $1",
                    call_id,
                )
                return await self._stage_dial_twiml(
                    remaining,
                    timeout_seconds=ring_cfg["pool_seconds"],
                    stage="pool",
                    to_number=to_number,
                    record_calls=record_calls,
                    recording_callback=recording_callback,
                )
            # No remaining pool → stage 3 (forward or voicemail).
        elif stage_norm == "pool":
            # Pool exhausted/rejected → stage 3.
            pass
        elif stage_norm == "forward":
            # Forward leg did not complete → voicemail + missed work.
            if call.get("organization_id"):
                await self._finalize_missed_inbound_phase2c(
                    call_sid=call_sid or call.get("call_sid"),
                    status=status_norm or "no-answer",
                    stage="forward",
                    from_number=from_number,
                    to_number=to_number,
                )
            return VOICEMAIL_TWIML if record_calls else VOICEMAIL_TWIML_NO_RECORD
        elif stage_norm is None:
            # Legacy in-flight Dial started before activation: terminate in
            # voicemail and create callback work; never jump backward to forward.
            if call.get("organization_id"):
                await self._finalize_missed_inbound_phase2c(
                    call_sid=call_sid or call.get("call_sid"),
                    status=status_norm or "no-answer",
                    stage="legacy_final",
                    from_number=from_number,
                    to_number=to_number,
                )
            return VOICEMAIL_TWIML if record_calls else VOICEMAIL_TWIML_NO_RECORD

        # Stage 3: existing forwarding configuration, else voicemail.
        forward_number = await self._offline_forward_number(call.get("organization_id"))
        if forward_number and effective_stage != "forward":
            await db.execute(
                "UPDATE call_logs SET runtime_routing_stage = 'forward' WHERE id = $1",
                call_id,
            )
            logger.info(
                "[OFFLINE FORWARD] Routing unanswered inbound call to forward number (CallSid: %s)",
                call_sid,
            )
            return self._offline_forward_twiml(
                to_number or (call.get("to_phone_key") or None),
                forward_number,
                stage="forward",
            )

        if call.get("organization_id"):
            await self._finalize_missed_inbound_phase2c(
                call_sid=call_sid or call.get("call_sid"),
                status=status_norm or "no-answer",
                stage=effective_stage or "voicemail",
                from_number=from_number,
                to_number=to_number,
            )
        return VOICEMAIL_TWIML if record_calls else VOICEMAIL_TWIML_NO_RECORD

    async def _finalize_missed_inbound_phase2c(
        self,
        *,
        call_sid: str | None,
        status: str,
        stage: str,
        from_number: str | None = None,
        to_number: str | None = None,
    ) -> None:
        """Finalize a genuinely missed inbound call and create/merge callback work."""
        if not call_sid:
            return
        disposition = "busy" if (status or "").lower() == "busy" else "missed"
        now = datetime.now(timezone.utc).isoformat()
        async with transaction(self.db) as conn:
            row = await conn.fetchrow(
                "SELECT * FROM call_logs WHERE call_sid = $1 FOR UPDATE", call_sid
            )
            if row is None:
                return
            call = dict(row)
            if self._call_is_confirmed_answered(call):
                return
            already_final = (
                call.get("inbound_handling") in ("missed", "voicemail")
                and str(call.get("provider_status") or "").lower() in ("missed", "busy")
            )
            if not already_final:
                await conn.execute(
                    """
                    UPDATE call_logs
                    SET provider_status = $2,
                        disposition = $2,
                        inbound_handling = 'missed',
                        runtime_routing_stage = COALESCE($3, runtime_routing_stage),
                        ended_at = COALESCE(ended_at, $4),
                        from_phone_key = COALESCE(from_phone_key, $5),
                        to_phone_key = COALESCE(to_phone_key, $6)
                    WHERE id = $1
                    """,
                    call["id"], disposition, stage, now,
                    phone_key(from_number) if from_number else None,
                    phone_key(to_number) if to_number else None,
                )
                call["provider_status"] = disposition
                call["disposition"] = disposition
                call["inbound_handling"] = "missed"

            caller_phone = (
                from_number
                or call.get("contact_phone")
                or call.get("from_phone_key")
            )
            if call.get("organization_id") and caller_phone:
                await CallbackService(conn).handle_missed_inbound_call(
                    call_log_id=str(call["id"]),
                    organization_id=call.get("organization_id"),
                    from_number=caller_phone,
                    occurred_at=call.get("created_at") or now,
                    source_role="missed_call",
                    origin="missed_call",
                    metadata={
                        "call_sid": call_sid,
                        "dial_status": status,
                        "stage": stage,
                    },
                )
        await CallbackService(self.db).release_active_call_reservation(
            call_sid, reason="inbound_missed"
        )

    async def caller_lookup(
        self, phone: str, organization_id: str | None = None
    ) -> dict:
        """
        Fast lookup for incoming WebRTC calls.
        Returns entity type, display name, and property/status details.

        [PR 4 / FLAGGED behavior fix] The caller number is reduced to its
        last-10-digits key and matched against the persisted *_phone_key
        columns, so an inbound call from '(314) 555-1234' now resolves a lead
        stored as '+13145551234'. Previously this used exact `phone = $1`
        equality (with only .strip()), so those two never matched. This is the
        one intentional behavior change in PR 4 and is isolated in its own
        commit (see test_phone_key_lookup.py).

        organization_id scopes the lookup to the caller's tenant so the
        read-only demo account (and every real org) cannot resolve another
        organization's contacts by probing phone numbers.
        """
        clean_phone = phone.strip()
        key = phone_key(phone)

        # 1. Check Agents
        agent = None
        if key is not None:
            agent = await self.db.fetchrow(
                "SELECT id, full_name, connection_status FROM agents "
                "WHERE phone_key = $1 AND deleted_at IS NULL "
                "AND ($2::TEXT IS NULL OR organization_id = $2)",
                key,
                organization_id,
            )
        if agent:
            return {
                "type": "agent",
                "name": agent["full_name"],
                "detail": f"Agent ({agent['connection_status']})",
                "id": agent["id"]
            }

        # 2. Check Leads / Prospects
        lead = None
        if key is not None:
            lead = await self.db.fetchrow(
                "SELECT id, address, owner_name, kanban_stage FROM leads "
                "WHERE owner_phone_key = $1 AND deleted_at IS NULL "
                "AND ($2::TEXT IS NULL OR organization_id = $2)",
                key,
                organization_id,
            )
        if lead:
            return {
                "type": "prospect",
                "name": lead["owner_name"] or "Unknown Owner",
                "detail": lead["address"],
                "id": lead["id"]
            }

        # 3. Unknown Caller Fallback
        return {
            "type": "unknown",
            "name": "Unknown Caller",
            "detail": clean_phone,
            "id": None
        }

    async def handle_recording(
        self,
        call_sid: str | None,
        recording_sid: str | None,
        recording_url: str | None,
        duration: int,
        lead_id: str | None,
        agent_id: str | None,
        buyer_id: str | None = None,
    ) -> None:
        """Persist an outbound call recording onto its call_logs entry."""
        if call_sid and recording_url:
            mp3_url = f"{recording_url}.mp3"

            # Recording is enabled on the CUSTOMER conference participant, so
            # its status callback carries that leg's CallSid. call_logs.call_sid
            # holds the BROWSER leg, so resolve it through the live session the
            # same way handle_amd does. Without this the UPDATE misses and the
            # fallback INSERT creates an unattributed duplicate that scoped
            # call history (employees/managers) never returns.
            target_sid = call_sid
            operator_username = None
            session_row = await self.db.fetchrow(
                """
                SELECT s.agent_call_sid, o.username AS operator_username
                FROM active_call_sessions s
                LEFT JOIN operators o ON o.id = s.operator_id
                WHERE s.customer_call_sid = $1 AND s.deleted_at IS NULL
                ORDER BY s.started_at DESC LIMIT 1
                """,
                call_sid,
            )
            if session_row:
                target_sid = session_row.get("agent_call_sid") or call_sid
                operator_username = session_row.get("operator_username")

            # 1. Direct UPDATE for existing outbound call records.
            # Duration guard: a missing/zero RecordingDuration must never
            # clobber a previously stored duration (conversation threshold
            # in analytics is duration > 30s).
            updated_row = await self.db.execute("""
                UPDATE call_logs
                SET recording_sid = $1,
                    recording_url = $2,
                    duration = CASE WHEN $3 > 0 THEN $3 ELSE COALESCE(call_logs.duration, 0) END,
                    lead_id = COALESCE(call_logs.lead_id, $4),
                    agent_id = COALESCE(call_logs.agent_id, $5),
                    buyer_id = COALESCE(call_logs.buyer_id, $6)
                WHERE call_sid = $7
            """, recording_sid, mp3_url, duration, lead_id, agent_id, buyer_id, target_sid)

            # 2. Fallback: If no call log row existed yet for the browser leg,
            # insert one. Carry the operator attribution from the live session
            # so the row is visible to the caller's scoped call history.
            if updated_row == "UPDATE 0":
                log_id = str(uuid.uuid4())
                now = datetime.now(timezone.utc).isoformat()
                await self.db.execute("""
                    INSERT INTO call_logs (id, call_sid, recording_sid, lead_id, agent_id, buyer_id, direction, duration, recording_url, operator_id, created_at)
                    VALUES ($1, $2, $3, $4, $5, $6, 'outbound', $7, $8, $9, $10)
                    ON CONFLICT (call_sid) DO UPDATE
                    SET recording_sid = EXCLUDED.recording_sid,
                        recording_url = EXCLUDED.recording_url,
                        duration = CASE WHEN EXCLUDED.duration > 0 THEN EXCLUDED.duration
                                        ELSE COALESCE(call_logs.duration, 0) END,
                        lead_id = COALESCE(call_logs.lead_id, EXCLUDED.lead_id),
                        agent_id = COALESCE(call_logs.agent_id, EXCLUDED.agent_id),
                        buyer_id = COALESCE(call_logs.buyer_id, EXCLUDED.buyer_id),
                        operator_id = COALESCE(call_logs.operator_id, EXCLUDED.operator_id)
                """, log_id, target_sid, recording_sid, lead_id, agent_id, buyer_id, duration, mp3_url, operator_username, now)

    async def handle_voicemail(
        self,
        call_sid: str | None,
        recording_sid: str | None,
        recording_url: str | None,
        duration: int,
    ) -> None:
        """Attach an inbound voicemail recording to its call_logs entry.

        Phase 2C correction: recording duration is stored separately from live
        conversation duration. Positive recording length must never convert a
        missed/voicemail call into an answered call.
        """
        if call_sid and recording_url:
            mp3_url = f"{recording_url}.mp3"
            await self.db.execute("""
                UPDATE call_logs
                SET recording_sid = $1,
                    recording_url = $2,
                    recording_duration = $3,
                    duration = COALESCE(duration, 0),
                    inbound_handling = CASE
                        WHEN inbound_handling IN ('forwarded_confirmed', 'forwarded_unconfirmed')
                        THEN inbound_handling
                        ELSE 'voicemail' END
                WHERE call_sid = $4
            """, recording_sid, mp3_url, max(0, int(duration or 0)), call_sid)

    async def get_call_logs(
        self,
        lead_id: str | None,
        agent_id: str | None,
        buyer_id: str | None = None,
        operator_ids: list[str] | None = None,
        organization_id: str | None = None,
        operator_username: str | None = None,
    ) -> list[dict]:
        """
        Fetch call logs for a specific Lead, Agent, or Buyer (newest first).

        operator_ids (operators.id list from get_scoped_operator_ids, None
        for admins) restricts the returned rows to calls made by allowed
        operators. call_logs.operator_id stores the JWT `sub` (username), so
        the filter maps ids -> usernames via a subquery. Rows with no
        operator attribution (e.g. inbound calls from unknown numbers) are
        only visible to unrestricted (admin) callers.

        organization_id keeps tenant boundaries intact: the referenced
        lead/agent/buyer must belong to the caller's organization (or be a
        shared NULL-org buyer/lead), otherwise no rows are returned.
        """
        where: list[str] = []
        params: list = []
        param_idx = 1
        entity_table: str | None = None
        if lead_id:
            where.append(f"lead_id = ${param_idx}")
            params.append(str(lead_id))
            entity_table = "leads"
            param_idx += 1
        elif agent_id:
            where.append(f"agent_id = ${param_idx}")
            params.append(str(agent_id))
            entity_table = "agents"
            param_idx += 1
        elif buyer_id:
            where.append(f"buyer_id = ${param_idx}")
            params.append(str(buyer_id))
            entity_table = "buyers"
            param_idx += 1
        else:
            return []
        if organization_id and entity_table:
            where.append(
                f"EXISTS (SELECT 1 FROM {entity_table} e WHERE e.id = $1 "
                f"AND (e.organization_id = ${param_idx} "
                f"OR (e.organization_id IS NULL AND ${param_idx} <> '{DEMO_ORG_ID}')))"
            )
            params.append(organization_id)
            param_idx += 1
        if operator_ids:
            where.append(
                "operator_id IN (SELECT username FROM operators "
                f"WHERE id = ANY(${param_idx}))"
            )
            params.append(list(operator_ids))
            param_idx += 1
        if operator_username:
            where.append(f"operator_id = ${param_idx}")
            params.append(operator_username)
            param_idx += 1

        rows = await self.db.fetch(
            f"""
            SELECT call_logs.*,
                   (
                       SELECT TRIM(COALESCE(o.first_name, '') || ' ' || COALESCE(o.last_name, ''))
                       FROM operators o
                       WHERE o.username = call_logs.operator_id AND o.deleted_at IS NULL
                       LIMIT 1
                   ) AS operator_name
            FROM call_logs WHERE {' AND '.join(where)} ORDER BY created_at DESC
            """,
            *params,
        )
        return [dict(row) for row in rows]

    # ==========================================================================
    # Active call sessions (live-coaching tracking)
    # ==========================================================================

    async def get_active_call(self, call_id: str) -> dict | None:
        """Fetch a currently-active call session by its internal call_id."""
        row = await self.db.fetchrow(
            """
            SELECT * FROM active_call_sessions
            WHERE id = $1 AND status = 'active' AND deleted_at IS NULL
            """,
            str(call_id),
        )
        return dict(row) if row else None

    async def set_conference_sid(self, call_id: str, conference_sid: str) -> None:
        """Record the real ConferenceSid once the conference starts."""
        await self.db.execute(
            "UPDATE active_call_sessions SET conference_sid = $1 WHERE id = $2",
            conference_sid, str(call_id),
        )

    async def set_customer_call_sid(self, call_id: str, customer_sid: str) -> None:
        """
        Record the PSTN leg's CallSid. Guarded with `customer_call_sid IS NULL`
        so a manager who later joins (barge) never overwrites the customer leg.
        """
        await self.db.execute(
            """
            UPDATE active_call_sessions SET customer_call_sid = $1
            WHERE id = $2 AND customer_call_sid IS NULL
            """,
            customer_sid, str(call_id),
        )

    async def close_active_call(self, call_id: str) -> None:
        """Close the session when the conference ends (agent hangs up)."""
        await self.db.execute(
            """
            UPDATE active_call_sessions SET status = 'ended', ended_at = $1
            WHERE id = $2 AND status = 'active'
            """,
            datetime.now(timezone.utc).isoformat(), str(call_id),
        )

    async def handle_conference_event(
        self,
        call_id: str,
        event: str | None,
        call_sid: str | None,
        conference_sid: str | None,
    ) -> None:
        """
        Twilio conference-status webhook handler: keeps the active session's
        conference_sid / customer_call_sid current and closes the session when
        the conference ends (the agent's endConferenceOnExit=true leg).
        """
        row = await self.db.fetchrow(
            "SELECT * FROM active_call_sessions WHERE id = $1 AND deleted_at IS NULL",
            str(call_id),
        )
        if not row:
            return
        session = dict(row)
        if event == "conference-start" and conference_sid:
            await self.set_conference_sid(call_id, conference_sid)
        elif event == "participant-join" and call_sid and call_sid != session.get("agent_call_sid"):
            await self.set_customer_call_sid(call_id, call_sid)
            await self._mark_dispatch_initiated_from_evidence(
                session.get("agent_call_sid"), "conference_participant_join"
            )
        elif event == "conference-end":
            await self.close_active_call(call_id)
            try:
                from dialer.service import DialerQueueService

                await DialerQueueService(self.db).release_for_call_sid(
                    session.get("agent_call_sid"), reason="call_ended"
                )
            except Exception:
                logger.exception(
                    "Failed to release dialer reservation for ended conference %s (best-effort)",
                    call_id,
                )

    async def handle_customer_call_status(
        self,
        call_id: str | None,
        call_sid: str | None,
        call_status: str | None,
        call_duration: int | None = None,
    ) -> None:
        """
        Twilio status callback for the dialed customer leg.

        Only 'completed' matters: the customer hung up, or — with the auto-TTS
        voicemail drop armed — the drop's <Hangup/> fired after the message.
        That is the safe point to end the conference and release the operator,
        because the customer call is already done, so ending the conference
        cannot cut the voicemail <Say> short. This is why the participant is
        dialed with end_conference_on_exit=false while the drop is enabled.

        It is also the ONLY source of real outbound talk time: Twilio reports
        the customer leg's CallDuration here, which is persisted onto the
        call_logs row so analytics talk-time and the duration>30s conversation
        filter work regardless of whether call recording is enabled.

        Idempotent: a non-completed event, a missing session, or a session
        without a conference yet is a no-op.
        """
        raw_status = (call_status or "").lower()
        if not call_id or raw_status not in (
            "completed", "no-answer", "busy", "failed", "canceled"
        ):
            return
        row = await self.db.fetchrow(
            "SELECT * FROM active_call_sessions WHERE id = $1 AND deleted_at IS NULL",
            str(call_id),
        )
        if not row:
            return
        session = dict(row)
        # Capture the PSTN leg even when it never joined the conference (a
        # machine that was dropped before its early media bridged).
        if call_sid and not session.get("customer_call_sid"):
            await self.set_customer_call_sid(str(call_id), call_sid)
        # A terminal customer-leg status callback is provider evidence that a
        # customer leg existed; resolve any pending/uncertain dispatch marker
        # to initiated so that CallSid can never redial.
        await self._mark_dispatch_initiated_from_evidence(
            session.get("agent_call_sid"), f"customer_call_status_{raw_status.replace('-', '_')}"
        )

        # Talk time: the completed customer leg carries CallDuration. The
        # call_logs row is keyed by the BROWSER leg's CallSid (agent_call_sid),
        # so update that row. The `COALESCE(duration,0) < $1` guard only ever
        # raises a stored duration — a recording callback may have already
        # written one, and CallDuration of 0 (declined/missed) never clobbers.
        agent_call_sid = session.get("agent_call_sid")
        duration = int(call_duration or 0)
        if raw_status == "completed" and agent_call_sid and duration > 0:
            await self.db.execute(
                """
                UPDATE call_logs SET duration = $1,
                    provider_status = 'completed',
                    ended_at = COALESCE(ended_at, $3)
                WHERE call_sid = $2 AND COALESCE(duration, 0) < $1
                """,
                duration, agent_call_sid, datetime.now(timezone.utc).isoformat(),
            )
        elif raw_status != "completed" and agent_call_sid:
            # Reliable provider failure signals map to technical business
            # outcomes exactly once. Employee-confirmed outcomes are never
            # overwritten, and non-queue calls skip list/counter mechanics.
            mapped_outcome = {
                "no-answer": "no_answer",
                "busy": "busy",
                "failed": "failed",
                "canceled": "failed",
            }[raw_status]
            try:
                await self.db.execute(
                    """
                    UPDATE call_logs
                    SET provider_status = $2,
                        ended_at = COALESCE(ended_at, $3)
                    WHERE call_sid = $1
                    """,
                    agent_call_sid, raw_status.replace("-", "_"),
                    datetime.now(timezone.utc).isoformat(),
                )
                from post_call.service import PostCallService

                await PostCallService(self.db).record_automatic_technical_outcome(
                    agent_call_sid,
                    mapped_outcome,
                    source="provider",
                    apply_queue_mechanics=True,
                )
            except Exception:
                logger.exception(
                    "Failed to record automatic technical outcome for CallSid %s",
                    agent_call_sid,
                )

        # The customer leg is done; release the contact reservation. The
        # session stays active until the conference-end webhook (or the stale
        # sweep), and allocation also checks active_call_sessions, so a second
        # representative still cannot call a contact whose call is live.
        try:
            from dialer.service import DialerQueueService

            await DialerQueueService(self.db).release_for_call_sid(
                agent_call_sid, reason="call_completed"
            )
        except Exception:
            logger.exception(
                "Failed to release dialer reservation for completed call %s (best-effort)",
                call_id,
            )

        conference_sid = session.get("conference_sid")
        if not conference_sid:
            return
        try:
            # Sync Twilio SDK — off the event loop.
            await asyncio.to_thread(
                lambda: self.twilio.client.conferences(conference_sid)
                .update(status="completed")
            )
        except Exception:
            logger.exception("[WARNING] Failed to end conference %s", conference_sid)

    async def _sweep_stale_active_calls(self) -> None:
        """
        Self-heal ghost sessions: close any 'active' row whose started_at is
        older than MAX_ACTIVE_CALL_DURATION. The conference-end webhook is the
        only normal path to 'ended', and it is best-effort — a single dropped
        webhook (proxy signature mismatch, downtime, Twilio hiccup) would
        otherwise strand the row as 'active' forever. Idempotent and guarded
        so it only ever touches rows still marked 'active'.

        Throttled: list_active_calls is polled, so the sweep runs at most once
        per ACTIVE_CALL_SWEEP_MIN_INTERVAL_SECONDS (module-level, process-wide).
        """
        global _last_active_call_sweep_at
        now_monotonic = time.monotonic()
        if (
            _last_active_call_sweep_at is not None
            and now_monotonic - _last_active_call_sweep_at < ACTIVE_CALL_SWEEP_MIN_INTERVAL_SECONDS
        ):
            return
        _last_active_call_sweep_at = now_monotonic

        now = datetime.now(timezone.utc)
        cutoff = (now - MAX_ACTIVE_CALL_DURATION).isoformat()
        await self.db.execute(
            """
            UPDATE active_call_sessions SET status = 'ended', ended_at = $1
            WHERE status = 'active' AND deleted_at IS NULL
              AND started_at IS NOT NULL AND started_at < $2
            """,
            now.isoformat(), cutoff,
        )

    async def list_active_calls(
        self,
        operator_ids: list[str] | None,
        organization_id: str | None,
    ) -> list[dict]:
        """
        Active sessions for the given scoped operator ids (None = admin,
        unrestricted within the organization). Each row carries the resolved
        operator name and the dialed entity's display name/phone.
        """
        # Self-heal before reading: a missed conference-end webhook would
        # otherwise strand a row as 'active' forever and surface a ghost call
        # whose Twilio conference actually ended long ago.
        await self._sweep_stale_active_calls()

        where = ["a.status = 'active'", "a.deleted_at IS NULL"]
        params: list = []
        param_idx = 1
        if operator_ids is not None:
            where.append(f"a.operator_id = ANY(${param_idx})")
            params.append(list(operator_ids))
            param_idx += 1
        if organization_id:
            where.append(f"a.organization_id = ${param_idx}")
            params.append(organization_id)
            param_idx += 1

        rows = await self.db.fetch(
            f"""
            SELECT
                a.id AS call_id, a.operator_id, a.lead_id, a.agent_id, a.buyer_id,
                a.lead_type,
                a.agent_call_sid, a.customer_call_sid, a.conference_sid, a.started_at,
                o.username, o.first_name, o.last_name,
                CASE
                    WHEN a.lead_type = 'agent' THEN ag.full_name
                    WHEN a.lead_type = 'buyer' THEN b.full_name
                    ELSE l.owner_name
                END AS lead_name,
                CASE
                    WHEN a.lead_type = 'agent' THEN ag.phone
                    WHEN a.lead_type = 'buyer' THEN b.phone
                    ELSE l.owner_phone
                END AS lead_phone
            FROM active_call_sessions a
            LEFT JOIN operators o ON o.id = a.operator_id
            LEFT JOIN leads l ON l.id = a.lead_id
            LEFT JOIN agents ag ON ag.id = a.agent_id
            LEFT JOIN buyers b ON b.id = a.buyer_id
            WHERE {" AND ".join(where)}
            ORDER BY a.started_at DESC
            """,
            *params,
        )

        now = datetime.now(timezone.utc)
        calls = []
        for r in rows:
            started = _parse_iso(r["started_at"])
            calls.append({
                "call_id": r["call_id"],
                "operator_id": r["operator_id"],
                "lead_id": r.get("lead_id"),
                "agent_id": r.get("agent_id"),
                "buyer_id": r.get("buyer_id"),
                "operator_name": _display_name(r),
                "lead_name": r.get("lead_name"),
                "lead_phone": r.get("lead_phone"),
                "lead_type": r.get("lead_type") or "prospect",
                "duration_seconds": (
                    max(0, int((now - started).total_seconds())) if started else 0
                ),
            })
        return calls

    def build_coaching_twiml(
        self,
        mode: str,
        conference: str,
        coach_call_sid: str | None,
    ) -> str:
        """
        Conference-join TwiML for the manager's browser leg. The same TwiML
        App route (/voice/outbound) serves both the agent dial and the
        coaching join — the coaching params branch here.

        Mode semantics (Twilio Conference coaching):
        - listen:  coach + muted -> hears everyone, is heard by no one
        - whisper: coach + unmuted -> hears everyone, only the coached agent
                   hears the manager
        - barge:   no coach, unmuted -> full 3-way conversation

        Coach legs never end the conference on exit (agent owns the room) and
        use waitUrl="" so a late join does not play hold music.
        """
        # Shared flags for every coach leg: join quietly, leave without
        # tearing down the agent↔customer conference.
        base = (
            'startConferenceOnEnter="false" endConferenceOnExit="false" '
            'waitUrl="" beep="false"'
        )
        if mode == "listen":
            attrs = f'{base} muted="true" coach="{_xml_attr(coach_call_sid or "")}"'
        elif mode == "whisper":
            attrs = f'{base} muted="false" coach="{_xml_attr(coach_call_sid or "")}"'
        elif mode == "barge":
            attrs = f'{base} muted="false"'
        else:
            # Unknown mode on a public webhook — fail safe, no PII surfaced.
            return EMPTY_TWIML

        return f"""<?xml version="1.0" encoding="UTF-8"?>
<Response>
    <Dial>
        <Conference {attrs}>
            {_xml_attr(conference)}
        </Conference>
    </Dial>
</Response>"""

    async def initiate_mock_call(
        self,
        lead_id: str | None = None,
        agent_id: str | None = None,
        buyer_id: str | None = None,
        operator_id: str | None = None,
        callback_obligation_id: str | None = None,
        to_number: str | None = None,
        dial_mode: str = "queue",
        queue_mode: str | None = None,
        queue_owner_operator_id: str | None = None,
        queue_list_id: str | None = None,
    ) -> dict:
        """
        Simulated outbound call bootstrap for dev environments (no Twilio).
        Creates a real call_log row so the full disposition/history flow
        works end-to-end without a live call: the frontend mock-call mode
        POSTs here, tags dispositions against the returned call_sid, and
        the lead/agent detail pages render the row like any real call.

        operator_id (the calling operator's username) is stored like the real
        Twilio bridge stores it, so the analytics leaderboard credits the
        operator for dev calls too â€” without it every mock call is invisible
        to the operator leaderboard.
        """
        call_id = str(uuid.uuid4())
        call_sid = f"mock_{call_id}"
        now = datetime.now(timezone.utc).isoformat()
        callback_user = None
        callback_phone_value = None
        if callback_obligation_id:
            operator_row = await self.db.fetchrow(
                """
                SELECT id, username, role, organization_id, is_active, deleted_at,
                       prospect_dialer_access, agent_dialer_access,
                       buyer_dialer_access, receives_inbound_calls
                FROM operators
                WHERE (id = $1 OR LOWER(username) = LOWER($1)) AND deleted_at IS NULL
                """,
                str(operator_id or ""),
            )
            if not operator_row or not operator_row.get("is_active"):
                raise ObligationForbidden("Your account is not active")
            callback_user = {
                "operator_id": operator_row["id"],
                "username": operator_row["username"],
                "sub": operator_row["username"],
                "role": operator_row["role"],
                "organization_id": operator_row["organization_id"],
                "prospect_dialer_access": bool(operator_row["prospect_dialer_access"]),
                "agent_dialer_access": bool(operator_row["agent_dialer_access"]),
                "buyer_dialer_access": bool(operator_row["buyer_dialer_access"]),
                "receives_inbound_calls": bool(operator_row["receives_inbound_calls"]),
            }
            prepared = await CallbackService(self.db).prepare_return_call(
                callback_obligation_id, callback_user
            )
            ob = prepared["obligation"]
            callback_phone_value = prepared.get("phone")
            if not lead_id and ob.get("contact_type") == "lead":
                lead_id = ob.get("contact_id")
            if not agent_id and ob.get("contact_type") == "agent":
                agent_id = ob.get("contact_id")
            if not buyer_id and ob.get("contact_type") == "buyer":
                buyer_id = ob.get("contact_id")
        # Simulated calls are still outbound dispatch: apply the same central
        # eligibility gate when the entity row resolves. Unknown/mock-only
        # fixtures without a stored entity keep the legacy dev behavior.
        entity_kind = "prospect" if lead_id else ("agent" if agent_id else ("buyer" if buyer_id else None))
        entity_id = str(lead_id or agent_id or buyer_id) if entity_kind else None
        entity_row = None
        if entity_kind and entity_id:
            eligibility = CommunicationEligibilityService(self.db)
            entity_row = await eligibility.load_entity(entity_kind, entity_id)
            if entity_row is not None:
                decision = await eligibility.evaluate(
                    channel=CHANNEL_CALL,
                    purpose=PURPOSE_PROMOTIONAL,
                    entity_type=entity_kind,
                    entity_id=entity_id,
                    phone=callback_phone_value or entity_row.get("phone"),
                    entity=entity_row,
                    sender_identity=operator_id,
                )
                if not decision.eligible:
                    if callback_obligation_id and callback_user:
                        await CallbackService(self.db).release_reservation_for_operator(
                            callback_obligation_id,
                            operator_id=callback_user["operator_id"],
                            reason="mock_eligibility_blocked",
                        )
                    elif dial_mode in ("queue", "adhoc"):
                        from dialer.queue_eligibility import release_unused_prefetch_reservation

                        await release_unused_prefetch_reservation(
                            self.db,
                            operator_id=operator_id,
                            entity_type=entity_kind,
                            entity_id=entity_id,
                            phone=callback_phone_value or entity_row.get("phone") or to_number,
                            reason="campaign_mock_eligibility_blocked",
                        )
                    raise CommunicationSuppressed(
                        decision.reason,
                        decision.detail,
                        source=decision.source,
                        suppression_reason=decision.suppression_reason,
                    )
        snapshot = await self._entity_snapshot(
            self.db, lead_id=lead_id, agent_id=agent_id, buyer_id=buyer_id
        )
        contact_phone = (
            to_number
            or snapshot.get("contact_phone")
            or (entity_row or {}).get("phone")
            or (entity_row or {}).get("owner_phone")
            or callback_phone_value
        )
        contact_phone_key = phone_key(contact_phone) if contact_phone else None
        contact_name = (
            snapshot.get("contact_name")
            or (entity_row or {}).get("full_name")
            or (entity_row or {}).get("owner_name")
            or (entity_row or {}).get("address")
        )
        organization_id = (
            snapshot.get("organization_id") or (entity_row or {}).get("organization_id")
        )
        operator_uuid = await self._operator_uuid(
            self.db, operator_id, organization_id
        )
        reservation_service = ReservationService(self.db)
        mock_reservation = None
        try:
            if contact_phone or lead_id or agent_id or buyer_id or callback_obligation_id:
                begin_mock = await reservation_service.begin_outbound_initiation(
                    organization_id=organization_id,
                    operator_id=str(operator_uuid or operator_id or "system"),
                    phone=contact_phone,
                    call_sid=call_sid,
                    entity_type=("lead" if lead_id else ("agent" if agent_id else ("buyer" if buyer_id else None))),
                    entity_id=str(lead_id or agent_id or buyer_id) if (lead_id or agent_id or buyer_id) else None,
                    purpose=(
                        "callback" if callback_obligation_id
                        else ("campaign" if dial_mode in ("queue", "adhoc") else "direct")
                    ),
                    obligation_id=callback_obligation_id,
                )
                if begin_mock["status"] not in ("initiated", "already_confirmed"):
                    raise ObligationConflict("This number is already being dialed by another request")
                mock_reservation = begin_mock["reservation"]
        except Exception:
            if callback_obligation_id and callback_user:
                await CallbackService(self.db).release_reservation_for_operator(
                    callback_obligation_id,
                    operator_id=callback_user["operator_id"],
                    reason="mock_reservation_conflict",
                )
            raise

        # Phase 2E correction: revalidate campaign/adhoc holds after the prefetch
        # reservation transition and immediately before creating any call log /
        # mock participant. Direct and callback-return calls are exempt from
        # campaign queue holds. Legacy mock-only fixtures with no stored entity
        # keep their dev behavior.
        if (
            dial_mode in ("queue", "adhoc")
            and not callback_obligation_id
            and entity_row is not None
        ):
            from dialer.queue_eligibility import revalidate_campaign_dispatch

            op_row = await self.db.fetchrow(
                """
                SELECT id, role, organization_id FROM operators
                WHERE (id = $1 OR LOWER(username) = LOWER($2)) AND deleted_at IS NULL
                LIMIT 1
                """,
                str(operator_uuid or operator_id or ""), str(operator_id or ""),
            )
            check_entity_type = "lead" if lead_id else ("agent" if agent_id else "buyer")
            check = await revalidate_campaign_dispatch(
                self.db,
                entity_type=check_entity_type,
                entity_id=str(lead_id or agent_id or buyer_id),
                phone=contact_phone,
                organization_id=organization_id,
                operator_id=str((op_row or {}).get("id") or operator_uuid or operator_id or ""),
                operator_role=(op_row or {}).get("role"),
                queue_mode=queue_mode,
                queue_owner_operator_id=queue_owner_operator_id,
                queue_list_id=queue_list_id,
                exclude_reservation_id=(mock_reservation or {}).get("id"),
            )
            if not check.get("allowed"):
                reason = str(check.get("reason") or "ineligible")
                detail = str(check.get("detail") or "This contact is no longer eligible for this queue.")
                if mock_reservation:
                    try:
                        await reservation_service.release_unused_by_id(
                            mock_reservation["id"], reason=f"campaign_ineligible:{reason}",
                        )
                    except Exception:
                        pass
                logger.info("[SKIPPED] Mock campaign dispatch blocked (%s, CallSid: %s)", reason, call_sid)
                raise CampaignDispatchSkipped(reason, detail)
        call_context = (
            "callback"
            if callback_obligation_id
            else "adhoc"
            if dial_mode == "adhoc"
            else "direct"
            if dial_mode == "direct"
            else "queue"
        )
        await self.db.execute(
            """
            INSERT INTO call_logs (
                id, call_sid, lead_id, agent_id, buyer_id, direction,
                operator_id, duration, created_at, organization_id,
                contact_phone, contact_phone_key, contact_name_snapshot,
                to_phone_key, provider_status, initiated_by_operator_id,
                relationship_owner_operator_id_at_call, call_context, outcome_state
            )
            VALUES ($1, $2, $3, $4, $5, 'outbound', $6, 0, $7, $8, $9, $10, $11,
                    $12, 'initiated', $13, $14, $15, 'required')
            """,
            call_id, call_sid, lead_id, agent_id, buyer_id, operator_id, now,
            organization_id, contact_phone, contact_phone_key, contact_name,
            contact_phone_key, operator_uuid,
            snapshot.get("relationship_owner_operator_id"), call_context,
        )
        if mock_reservation:
            await reservation_service.confirm_started(
                call_sid=call_sid,
                reservation_id=mock_reservation["id"],
            )
        if callback_obligation_id and callback_user:
            await CallbackService(self.db).record_callback_attempt(
                obligation_id=callback_obligation_id,
                call_log_id=call_id,
                call_sid=call_sid,
                actor_operator_id=callback_user["operator_id"],
                organization_id=organization_id or callback_user.get("organization_id"),
            )
        return {
            "call_sid": call_sid,
            "id": call_id,
            "created_at": now,
            "callback_obligation_id": callback_obligation_id,
            "reservation_id": mock_reservation["id"] if mock_reservation else None,
        }

    async def end_mock_call(
        self, call_sid: str, simulated_result: str | None = None
    ) -> dict:
        """Complete a simulated call and release its confirmed reservation via the
        provider call-end path (never via a frontend unused-release request).

        Phase 2D dev hook: `simulated_result` in no_answer/voicemail/busy/failed
        records a reliable technical outcome through the shared automatic-outcome
        path so the Power Dialer auto-advance QA flow can be exercised without a
        live provider status callback.
        """
        if not call_sid or not call_sid.startswith("mock_"):
            raise ObligationNotFound("Mock call not found")
        row = await self.db.fetchrow(
            "SELECT id, direction FROM call_logs WHERE call_sid = $1", call_sid
        )
        if row is None:
            raise ObligationNotFound("Mock call not found")
        now = datetime.now(timezone.utc).isoformat()
        technical = (
            simulated_result
            if simulated_result in ("no_answer", "voicemail", "busy", "failed")
            else None
        )
        if technical:
            provider_status = {
                "no_answer": "no_answer",
                "voicemail": "completed",
                "busy": "busy",
                "failed": "failed",
            }[technical]
            await self.db.execute(
                """
                UPDATE call_logs
                SET provider_status = $2,
                    duration = 0,
                    ended_at = COALESCE(ended_at, $3)
                WHERE call_sid = $1
                """,
                call_sid, provider_status, now,
            )
            outcome_result = None
            try:
                from post_call.service import PostCallService

                outcome_result = await PostCallService(
                    self.db
                ).record_automatic_technical_outcome(
                    call_sid, technical, source="provider", apply_queue_mechanics=True
                )
            except Exception:
                logger.exception(
                    "Failed to record automatic mock technical outcome for CallSid %s",
                    call_sid,
                )
        else:
            await self.db.execute(
                """
                UPDATE call_logs
                SET provider_status = 'completed',
                    duration = GREATEST(COALESCE(duration, 0), 1),
                    answered_at = COALESCE(answered_at, $2),
                    ended_at = COALESCE(ended_at, $2),
                    outcome_state = CASE
                        WHEN outcome_state = 'not_required' THEN 'required'
                        ELSE outcome_state
                    END
                WHERE call_sid = $1
                """,
                call_sid, now,
            )
            outcome_result = None
        await ReservationService(self.db).release_for_call_sid(
            call_sid, reason="mock_call_ended"
        )
        return {
            "status": "completed",
            "call_sid": call_sid,
            "call_id": row["id"],
            "ended_at": now,
            "outcome": outcome_result,
        }

    async def apply_disposition(self, call_sid: str, disposition: str) -> dict:
        """
        Tag a call with its disposition. For No Answer, purge the
        audio from Twilio storage to keep costs at zero.
        """
        row = await self.db.fetchrow("SELECT recording_sid FROM call_logs WHERE call_sid = $1", call_sid)

        # Update disposition tag
        await self.db.execute("UPDATE call_logs SET disposition = $1 WHERE call_sid = $2", disposition, call_sid)

        if disposition == "No Answer" and row and row["recording_sid"]:
            # Delete audio file from Twilio. The REST SDK is synchronous, so
            # the blocking delete runs in a worker thread — the request path
            # must never stall on the network round-trip (AGENTS.md async rule).
            await asyncio.to_thread(
                self.twilio.delete_recording, row["recording_sid"]
            )
            # Clear URL from database record
            await self.db.execute("UPDATE call_logs SET recording_url = NULL, recording_sid = NULL WHERE call_sid = $1", call_sid)
            return {"status": "purged"}

        return {"status": "retained"}

    async def attribute_inbound_call(
        self,
        call_sid: str,
        operator_id: str,
        organization_id: str | None,
        operator_uuid: str | None = None,
    ) -> dict | None:
        """
        Attribute an answered inbound call to the operator who accepted it.

        Inbound calls are inserted without an operator (the webhook cannot
        know who will answer), so the accepting operator's browser tags the
        call right after accept via POST /api/twilio/calls/attribute. Without
        this, answered inbound calls are invisible to the operator leaderboard
        (call_logs.operator_id is NULL forever).

        Idempotent: an already-attributed call is left untouched (the first
        acceptor wins — Twilio rings all idle clients, only one accepts).

        Returns:
          - None: call_sid unknown (router maps to 404)
          - {"status": "attributed", "operator_id": ...}
          - {"status": "already_attributed", "operator_id": ...}
          - {"status": "not_inbound", "operator_id": ...} (router maps to 400)
          - {"status": "org_mismatch", "operator_id": ...} (router maps to 403)
        """
        row = await self.db.fetchrow(
            "SELECT id, direction, operator_id, lead_id, agent_id, buyer_id, organization_id "
            "FROM call_logs WHERE call_sid = $1",
            call_sid,
        )
        if not row:
            return None
        if row["direction"] != "inbound":
            return {"status": "not_inbound", "operator_id": row.get("operator_id")}
        if row["operator_id"]:
            return {"status": "already_attributed", "operator_id": row["operator_id"]}

        # Tenant guard: the accepting operator must belong to the call's
        # organization and the contact organization when one is linked.
        if organization_id and row.get("organization_id") and row["organization_id"] != organization_id:
            return {"status": "org_mismatch", "operator_id": None}
        if organization_id and (row.get("lead_id") or row.get("agent_id") or row.get("buyer_id")):
            table = (
                "leads" if row.get("lead_id") else
                "agents" if row.get("agent_id") else "buyers"
            )
            entity_id = row.get("lead_id") or row.get("agent_id") or row.get("buyer_id")
            org_row = await self.db.fetchrow(
                f"SELECT organization_id FROM {table} WHERE id = $1",
                entity_id,
            )
            if org_row and org_row["organization_id"] and org_row["organization_id"] != organization_id:
                return {"status": "org_mismatch", "operator_id": None}

        resolved_uuid = operator_uuid or await self._operator_uuid(
            self.db, operator_id, organization_id
        )
        now = datetime.now(timezone.utc).isoformat()
        await self.db.execute(
            """
            UPDATE call_logs
            SET operator_id = $1,
                answered_by_operator_id = COALESCE(answered_by_operator_id, $3),
                answered_at = COALESCE(answered_at, $4),
                call_context = 'inbound',
                outcome_state = CASE
                    WHEN business_outcome IS NOT NULL THEN outcome_state
                    ELSE 'required'
                END,
                provider_status = CASE
                    WHEN provider_status IN ('initiated', 'ringing') OR provider_status IS NULL
                    THEN 'in_progress'
                    ELSE provider_status
                END,
                inbound_handling = CASE
                    WHEN inbound_handling IN ('forwarded_unconfirmed', 'forwarded_confirmed')
                    THEN inbound_handling
                    ELSE 'answered_employee'
                END
            WHERE call_sid = $2
            """,
            operator_id, call_sid, resolved_uuid, now,
        )
        callback_obligation = None
        if callback_workflow_enabled():
            try:
                fresh = await self.db.fetchrow(
                    "SELECT * FROM call_logs WHERE call_sid = $1", call_sid
                )
                if fresh:
                    callback_obligation = await CallbackService(self.db).on_inbound_call_answered(
                        call_sid=call_sid,
                        call_row=dict(fresh),
                        operator_id=resolved_uuid,
                        now=now,
                    )
            except Exception:
                logger.exception("Inbound callback association failed for CallSid %s", call_sid)
        response = {"status": "attributed", "operator_id": operator_id}
        if callback_obligation:
            response["callback_obligation"] = callback_obligation
        return response

    async def handle_amd(
        self,
        answered_by: str,
        call_sid: str | None,
        lead_id: str | None,
        agent_id: str | None,
        buyer_id: str | None = None,
        dial_mode: str | None = None,
    ) -> None:
        """
        Answering Machine Detection callback.

        When the organization has the auto-TTS voicemail drop enabled, a
        machine result moves the contact to the No Answer list and redirects
        the live call to a scripted TTS drop, then hangs up. With it disabled,
        AMD is not armed at dial time; a stale callback is left alone so the
        operator stays bridged and leaves the voicemail themselves.

        Ad-hoc power-dial sessions pass dial_mode='adhoc': the voicemail drop
        and disposition still happen, but list membership (and the buyer
        no-answer counter) is left untouched — those contacts were dialed from
        a filtered global view, not from a queue.
        """
        # 'machine_start' is deliberately excluded: it fires during the
        # greeting and produces false positives on fast human answers. Only
        # the end-of-greeting results (which DetectMessageEnd emits) count.
        if answered_by not in ("machine_end_beep", "machine_end_silence", "machine_end_other"):
            return

        # Resolve the owning org for its voicemail-drop settings. The callback
        # carries only entity ids, so the org comes from the lead/agent row
        # (NULL org -> default org, matching the dial-time resolution).
        organization_id = None
        previous_list_id = None
        if lead_id:
            scope_row = await self.db.fetchrow(
                "SELECT organization_id FROM leads WHERE id = $1", lead_id
            )
            organization_id = scope_row["organization_id"] if scope_row else None
        elif agent_id:
            scope_row = await self.db.fetchrow(
                "SELECT organization_id, list_id FROM agents WHERE id = $1", agent_id
            )
            organization_id = scope_row["organization_id"] if scope_row else None
            previous_list_id = scope_row["list_id"] if scope_row else None
        elif buyer_id:
            scope_row = await self.db.fetchrow(
                "SELECT organization_id FROM buyers WHERE id = $1", buyer_id
            )
            organization_id = scope_row["organization_id"] if scope_row else None

        auto_tts_voicemail, vm_message = await self._voicemail_drop_settings(organization_id)
        if not auto_tts_voicemail:
            # Auto-TTS off: keep the live call bridged so the operator can
            # leave the voicemail by hand. The list move and disposition are
            # skipped too — the operator's manual disposition is the source of
            # truth for a voicemail they recorded themselves.
            logger.info(
                "Answering machine detected on CallSid %s (%s). Auto-TTS off; operator leaves the voicemail.",
                call_sid, answered_by,
            )
            return

        logger.info(
            "Answering machine detected on CallSid %s (%s). Executing VM drop...",
            call_sid, answered_by,
        )

        # Resolve the browser-leg call_logs row for this customer-leg AMD
        # callback. call_logs.call_sid holds the BROWSER leg; executing queue
        # mechanics and the automatic voicemail outcome once happens inside
        # PostCallService (employee outcomes are never overwritten).
        target_sid = call_sid
        if call_sid:
            session_row = await self.db.fetchrow(
                """
                SELECT agent_call_sid FROM active_call_sessions
                WHERE customer_call_sid = $1 AND deleted_at IS NULL
                ORDER BY started_at DESC LIMIT 1
                """,
                call_sid,
            )
            if session_row and session_row.get("agent_call_sid"):
                target_sid = session_row["agent_call_sid"]
        if target_sid:
            try:
                from post_call.service import PostCallService

                await PostCallService(self.db).record_automatic_technical_outcome(
                    target_sid,
                    "voicemail",
                    source="provider",
                    apply_queue_mechanics=True,
                )
            except Exception:
                logger.exception(
                    "Failed to record automatic voicemail outcome for CallSid %s",
                    target_sid,
                )

        # 2. Redirect live call via Twilio REST API to speak the configured
        # TTS message and hang up. The script is org-configurable, so escape
        # it before it flows into the TwiML text node (P2-5).
        try:
            tts_twiml = f"""<?xml version="1.0" encoding="UTF-8"?>
<Response>
    <Say voice="Polly.Matthew-Neural">{_xml_attr(vm_message)}</Say>
    <Hangup/>
</Response>"""

            # Execute live call update to trigger immediate WebRTC disconnect.
            # Sync SDK — off the event loop.
            await asyncio.to_thread(
                lambda: self.twilio.client.calls(call_sid).update(twiml=tts_twiml)
            )

        except Exception:
            logger.exception("[WARNING] Failed to execute VM drop on CallSid %s", call_sid)
