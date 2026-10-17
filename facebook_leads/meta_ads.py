"""
backend/facebook_leads/meta_ads.py

Meta Marketing API client (account-level daily ad spend). Extracted from
facebook_leads/service.py in audit PR 4 §6 — the ad-spend API is unrelated to
lead ingestion and is consumed by the Billing module.

Read-only client for Meta Marketing API account-level ad spend, used by
billing/service.py exactly like TwilioService: cross-domain calls go through
this service, never raw httpx from billing. Zero-cost dev/tests: without
FACEBOOK_ACCESS_TOKEN + META_AD_ACCOUNT_ID the service reports not-configured
and never makes a network call.

service.py re-exports these names so existing importers keep working.
"""

from __future__ import annotations

import json
import os
from datetime import date
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP
from typing import Any, Optional

import httpx

from facebook_leads.schemas import GRAPH_API_VERSION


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


# Shared MetaAdsService singleton (mirrors the TwilioService singleton):
# instantiated lazily so importing this module has no side effects.
_meta_ads_singleton: Optional[MetaAdsService] = None


def get_meta_ads_service() -> MetaAdsService:
    """Return the shared MetaAdsService, constructing it on first use."""
    global _meta_ads_singleton
    if _meta_ads_singleton is None:
        _meta_ads_singleton = MetaAdsService()
    return _meta_ads_singleton
