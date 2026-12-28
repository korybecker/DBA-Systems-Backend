"""
backend/dialer/eligibility_policy.py

Centralized Phase 3 dialer eligibility policy.

Why this module exists:
- Queue acquisition, eligibility summaries, pre-dispatch validation and
  inventory allocation previously duplicated retry-window and communication
  hold rules. Two confirmed Phase 2E defects (30 vs 240 minute retry default
  and phone-only pre-dispatch holds) were symptoms of that drift.
- Every caller now asks this module for the same cutoff and the same
  contact-OR-phone hold predicate so a contact cannot be eligible in one path
  and ineligible in another.

The retry default is 240 minutes (DIALER_RETRY_INTERVAL_MINUTES overrides it
process-wide). Validation fails loudly on malformed/out-of-range values rather
than silently changing queue behaviour.
"""

from __future__ import annotations

import os
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Optional

from core.phone import phone_key

DEFAULT_RETRY_INTERVAL_MINUTES = 240
MIN_RETRY_INTERVAL_MINUTES = 1
MAX_RETRY_INTERVAL_MINUTES = 24 * 60
RETRY_INTERVAL_ENV_VAR = "DIALER_RETRY_INTERVAL_MINUTES"

# Agents, buyers and seller prospects share one policy. Call Again lists are
# manually requested redials and are exempt from the automatic retry window,
# but never from DNC, reservations or communication holds.
RETRY_EXEMPT_LIST_IDS = frozenset({
    "prospect-call-again-list",
    "buyer-call-again-list",
    "agent-call-again-list",
})

# Recent dispositions/outcomes that must not block a legitimate redial.
RETRY_EXEMPT_DISPOSITIONS = ("Answered", "Call Again", "Nurture", "Active Deals", "Active")
RETRY_EXEMPT_OUTCOMES = (
    "brief_contact",
    "productive_conversation",
    "requested_callback",
    "not_interested",
    "do_not_contact",
    "wrong_number",
    # Provider/technical failures must not start or extend the retry window;
    # they are retried from the ready Work Queue.
    "failed",
)

RETRY_EXEMPT_DISPOSITIONS_SQL = ", ".join(f"'{v}'" for v in RETRY_EXEMPT_DISPOSITIONS)
RETRY_EXEMPT_OUTCOMES_SQL = ", ".join(f"'{v}'" for v in RETRY_EXEMPT_OUTCOMES)

_FACEBOOK_DIAL_LISTS = frozenset({
    "prospect-facebook-list",
    "prospect-facebook-no-answer-list",
})


class RetryPolicyConfigurationError(ValueError):
    """Raised when DIALER_RETRY_INTERVAL_MINUTES cannot be used safely."""


@dataclass(frozen=True)
class RetryPolicy:
    minutes: int
    max_minutes: int = MAX_RETRY_INTERVAL_MINUTES

    def cutoff(self, now: Optional[datetime] = None) -> datetime:
        reference = now or datetime.now(timezone.utc)
        return reference - timedelta(minutes=self.minutes)

    def cutoff_iso(self, now: Optional[datetime] = None) -> str:
        return self.cutoff(now).isoformat()


def get_retry_policy() -> RetryPolicy:
    raw = os.getenv(RETRY_INTERVAL_ENV_VAR)
    if raw is None or not str(raw).strip():
        return RetryPolicy(minutes=DEFAULT_RETRY_INTERVAL_MINUTES)
    try:
        minutes = int(str(raw).strip())
    except (TypeError, ValueError) as exc:
        raise RetryPolicyConfigurationError(
            f"{RETRY_INTERVAL_ENV_VAR} must be an integer number of minutes."
        ) from exc
    if minutes < MIN_RETRY_INTERVAL_MINUTES or minutes > MAX_RETRY_INTERVAL_MINUTES:
        raise RetryPolicyConfigurationError(
            f"{RETRY_INTERVAL_ENV_VAR} must be between "
            f"{MIN_RETRY_INTERVAL_MINUTES} and {MAX_RETRY_INTERVAL_MINUTES} minutes."
        )
    return RetryPolicy(minutes=minutes)


def get_retry_interval_minutes() -> int:
    return get_retry_policy().minutes


def get_retry_cutoff_iso(now: Optional[datetime] = None) -> str:
    return get_retry_policy().cutoff_iso(now)


def is_retry_exempt_list(list_id: Optional[str]) -> bool:
    if not list_id:
        return False
    if list_id in RETRY_EXEMPT_LIST_IDS:
        return True
    # Phase 3 synthetic work queues: only Call Again is retry-exempt. Queue
    # keys may encode a filter payload after a second colon.
    from urllib.parse import unquote

    raw = unquote(str(list_id)).strip().lower()
    return raw.startswith("work:call_again") or raw.startswith("work:call-again")


def retry_restriction_sql(
    *,
    contact_alias: str,
    fk_column: str,
    cutoff_placeholder: str,
) -> str:
    """SQL expression: no non-exempt outbound call inside the retry window."""
    return f"""
        NOT EXISTS (
            SELECT 1 FROM call_logs cl
            WHERE cl.{fk_column} = {contact_alias}.id
              AND cl.direction = 'outbound'
              AND cl.created_at >= {cutoff_placeholder}
              AND COALESCE(cl.disposition, '') NOT IN ({RETRY_EXEMPT_DISPOSITIONS_SQL})
              AND COALESCE(cl.business_outcome, '') NOT IN ({RETRY_EXEMPT_OUTCOMES_SQL})
        )
    """


def callback_hold_clause(alias: str, entity_type: str, phone_expr: str) -> str:
    """Exclude contacts/phones with open callback obligations (Phase 2C)."""
    return f"""
        NOT EXISTS (
            SELECT 1 FROM communication_obligations co
            WHERE co.kind = 'callback'
              AND co.state IN ('needs_callback', 'scheduled')
              AND (
                    co.organization_id IS NULL
                    OR {alias}.organization_id IS NULL
                    OR co.organization_id = {alias}.organization_id
              )
              AND (
                    (co.contact_type = '{entity_type}' AND co.contact_id = {alias}.id)
                    OR (
                        co.phone_key IS NOT NULL AND co.phone_key <> ''
                        AND co.phone_key = {phone_expr}
                    )
              )
        )
    """


def message_response_hold_clause(alias: str, entity_type: str, phone_expr: str) -> str:
    """Exclude ordinary campaign dialing while a Needs Response text is open.

    Only `needs_response` holds; Awaiting Customer does not block calling.
    The clause is inert unless the coordinated response workflow is enabled.
    """
    try:
        from sms.workflow import response_workflow_enabled

        if not response_workflow_enabled():
            return "TRUE"
    except Exception:
        return "TRUE"
    return f"""
        NOT EXISTS (
            SELECT 1 FROM communication_obligations co_msg
            WHERE co_msg.kind = 'message_response'
              AND co_msg.state = 'needs_response'
              AND (
                    co_msg.organization_id IS NULL
                    OR {alias}.organization_id IS NULL
                    OR co_msg.organization_id = {alias}.organization_id
              )
              AND (
                    (co_msg.contact_type = '{entity_type}' AND co_msg.contact_id = {alias}.id)
                    OR (
                        co_msg.phone_key IS NOT NULL AND co_msg.phone_key <> ''
                        AND co_msg.phone_key = {phone_expr}
                    )
              )
        )
    """


async def contact_hold_reason(
    conn,
    *,
    entity_type: str,
    entity_id: str,
    phone: Optional[str],
    organization_id: Optional[str],
) -> Optional[dict]:
    """Return the same contact-OR-phone hold decision used by queue selection.

    Priority mirrors pre-dispatch (SMS first, then callback) so diagnostics and
    dispatch agree when both holds exist.
    """
    from sms.workflow import response_workflow_enabled

    pk = phone_key(phone) if phone else None
    if response_workflow_enabled():
        row = await conn.fetchrow(
            """
            SELECT id FROM communication_obligations
            WHERE kind = 'message_response' AND state = 'needs_response'
              AND (
                    ($3::TEXT IS NOT NULL AND contact_type = $1 AND contact_id = $2)
                    OR ($4::TEXT IS NOT NULL AND phone_key = $4)
              )
              AND ($5::TEXT IS NULL OR organization_id = $5 OR organization_id IS NULL)
            LIMIT 1
            """,
            entity_type, str(entity_id), str(entity_id), pk, organization_id,
        )
        if row:
            return {
                "reason": "sms_hold",
                "detail": "An inbound text created a Needs Response obligation after this contact was queued.",
                "obligation_id": row["id"],
            }

    row = await conn.fetchrow(
        """
        SELECT id FROM communication_obligations
        WHERE kind = 'callback' AND state IN ('needs_callback', 'scheduled')
          AND (
                ($3::TEXT IS NOT NULL AND contact_type = $1 AND contact_id = $2)
                OR ($4::TEXT IS NOT NULL AND phone_key = $4)
          )
          AND ($5::TEXT IS NULL OR organization_id = $5 OR organization_id IS NULL)
        LIMIT 1
        """,
        entity_type, str(entity_id), str(entity_id), pk, organization_id,
    )
    if row:
        return {
            "reason": "callback_hold",
            "detail": "A callback hold was created after this contact was queued.",
            "obligation_id": row["id"],
        }
    return None
