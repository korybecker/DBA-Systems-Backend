"""
backend/reports/tasks.py

Report dispatch logic: content builders + fan-out sender for the email
report system. Invoked by scripts/run_report.py (cron) — the direct
successor of scripts/daily_briefing.py.

One content builder per REPORT_CATALOG entry (reports/schemas.py):
- daily_briefing:          today's scheduled follow-ups and agent meetings
                           (ported verbatim from scripts/daily_briefing.py,
                           including the best-effort followup.due in-app
                           notification emission).
- monthly_financial_summary: previous calendar month's infrastructure costs
                           (BillingService), canonical deal activity and actual
                           disposition financials (PerformanceAnalyticsService),
                           all org-scoped.
- weekly_team_performance: per-employee canonical activity/results over the
                           trailing 7 days (PerformanceAnalyticsService).

Organization isolation (Phase 5F.1B.4):
- Report content builders require an explicit, non-empty organization id and
  constrain every linked lead/agent/buyer/operator to that organization.
- Live organization eligibility and current explicit subscription settings are
  revalidated before generation and immediately before delivery.
- Dry-run performs no provider sends, notifications, delivery timestamp
  updates or snapshot refreshes.

Delivery is unified on ResendService (mock/log-only mode without an API
key). Every recipient of an org's subscription gets one email; delivery
failures are logged and never abort the other recipients or orgs.

Refs: AGENTS.md reporting design; system-wide conventions (async-only,
best-effort notification emission, HTML-escaped interpolations — ASVS V5).
"""

from __future__ import annotations

import html
import logging
from datetime import datetime, timezone
from typing import Awaitable, Callable, Optional

import asyncpg

from analytics.performance import PerformanceAnalyticsService
from analytics.settings import get_analytics_settings
from billing.service import BillingService
from core.authorization import require_organization_id
from notifications.service import NotificationService
from resend.service import ResendService
from reports.schedule import delivery_already_recorded, resolve_report_period
from reports.service import ReportsService

logger = logging.getLogger(__name__)

# ── Shared email envelope ─────────────────────────────────────────────────────

_REPORT_FROM_EMAIL = "acquisitions@drivenbyassets.com"


def _fmt_dollars(cents: int | None) -> str:
    """Display dollars from integer cents (money is never a float)."""
    if cents is None:
        return "N/A"
    return f"${cents / 100:,.2f}"


async def _get_org_name(db: asyncpg.Connection, org_id: str) -> str:
    row = await db.fetchrow("SELECT name FROM organizations WHERE id = $1", org_id)
    return (row["name"] if row and row.get("name") else None) or "Driven By Assets"


def _followup_event_subject_and_link(event: dict) -> tuple[str, str]:
    if event.get("buyer_id"):
        subject = event.get("buyer_name") or "a buyer"
        link = f"/buyers?buyer={event.get('buyer_id')}"
    elif event.get("lead_id"):
        subject = event.get("lead_address") or event.get("lead_owner") or "a lead"
        link = "/calendar"
    else:
        subject = event.get("agent_name") or "an agent"
        link = "/calendar"
    return subject, link


def _followup_notification_payload(org_id: str, event: dict, recipient_id: str) -> dict:
    subject, link = _followup_event_subject_and_link(event)
    return {
        "event_type": "followup.due",
        "organization_id": org_id,
        "title": "Follow-up due today",
        "body": (
            f"A scheduled follow-up with {subject} is due at "
            f"{str(event.get('event_time') or '')[:16].replace('T', ' ')}."
        ),
        "entity_type": "event",
        "entity_id": event["id"],
        "recipient_operator_ids": [recipient_id],
        "link": link,
    }


async def _emit_followup_notification(
    db: asyncpg.Connection, org_id: str, event: dict, recipient_id: str
) -> None:
    try:
        await NotificationService(db).emit(
            **_followup_notification_payload(org_id, event, recipient_id)
        )
    except Exception as exc:
        logger.warning(
            "followup.due emit failed for event %s: %s", event["id"], exc
        )


# ══════════════════════════════════════════════════════════════════════════════
# CONTENT BUILDERS — each returns (subject, html_body)
# ══════════════════════════════════════════════════════════════════════════════

async def _build_daily_briefing(
    db: asyncpg.Connection,
    org_id: str,
    org_name: str,
    *,
    now: Optional[datetime] = None,
    dry_run: bool = False,
    pending_notifications: Optional[list[dict]] = None,
) -> tuple[str, str]:
    """Today's events table for one organization in its business timezone."""
    scoped_org_id = require_organization_id(org_id, context="daily briefing")
    settings = await get_analytics_settings(db, scoped_org_id)
    period = resolve_report_period(
        "daily_briefing", settings.get("timezone"), now=now
    )

    events = await db.fetch(
        """
        SELECT
            e.id,
            e.event_time,
            e.outcome_notes AS notes,
            e.status,
            e.lead_id,
            e.agent_id,
            e.buyer_id,
            e.operator_id,
            e.assigned_operator_id,
            -- events.operator_id stores the creator's USERNAME; the
            -- notifications feed keys on operators.id. Resolve the pk so
            -- followup.due actually delivers, constrained to live eligible
            -- operators in the same organization.
            op.id AS operator_pk,
            ao.id AS assignee_pk,
            l.address AS lead_address,
            l.owner_name AS lead_owner,
            l.owner_phone AS lead_phone,
            a.full_name AS agent_name,
            a.phone AS agent_phone,
            b.full_name AS buyer_name,
            b.phone AS buyer_phone,
            b.email AS buyer_email
        FROM events e
        LEFT JOIN leads l ON e.lead_id = l.id AND l.organization_id = $1
        LEFT JOIN agents a ON e.agent_id = a.id AND a.organization_id = $1
        LEFT JOIN buyers b ON e.buyer_id = b.id AND b.organization_id = $1
        LEFT JOIN operators op ON op.username = e.operator_id
            AND op.deleted_at IS NULL
            AND op.organization_id = $1
            AND op.is_active = 1
            AND (
                op.role = 'admin'
                OR COALESCE(op.training_required, 0) = 0
                OR (
                    op.training_qualified_at IS NOT NULL
                    AND btrim(op.training_qualified_at) <> ''
                    AND COALESCE(op.training_requalification_required, 0) = 0
                )
            )
        LEFT JOIN operators ao ON ao.id = e.assigned_operator_id
            AND ao.deleted_at IS NULL
            AND ao.organization_id = $1
            AND ao.is_active = 1
            AND (
                ao.role = 'admin'
                OR COALESCE(ao.training_required, 0) = 0
                OR (
                    ao.training_qualified_at IS NOT NULL
                    AND btrim(ao.training_qualified_at) <> ''
                    AND COALESCE(ao.training_requalification_required, 0) = 0
                )
            )
        WHERE e.organization_id = $1
          AND e.deleted_at IS NULL
          AND CAST(e.event_time AS TIMESTAMPTZ) >= CAST($2 AS TIMESTAMPTZ)
          AND CAST(e.event_time AS TIMESTAMPTZ) < CAST($3 AS TIMESTAMPTZ)
          -- Cross-organization / corrupted entity references are omitted so
          -- no mismatched linked record can leak into this organization's mail.
          AND (e.lead_id IS NULL OR l.id IS NOT NULL)
          AND (e.agent_id IS NULL OR a.id IS NOT NULL)
          -- Soft-deleted buyers are unavailable: their follow-ups stay stored
          -- but are hidden from reminders until the buyer is restored.
          AND (e.buyer_id IS NULL OR (b.id IS NOT NULL AND b.deleted_at IS NULL))
        ORDER BY e.event_time ASC
        """,
        scoped_org_id,
        datetime.fromisoformat(period.start_utc),
        datetime.fromisoformat(period.end_utc),
    )

    # In-app notifications for live-eligible same-organization recipients.
    for event in events:
        recipient_id = event.get("assignee_pk") or event.get("operator_pk")
        if not recipient_id or event.get("status") == "Canceled":
            continue
        if dry_run:
            continue
        if pending_notifications is not None:
            pending_notifications.append(
                _followup_notification_payload(scoped_org_id, event, recipient_id)
            )
        else:
            await _emit_followup_notification(db, scoped_org_id, event, recipient_id)

    if events:
        rows_html = ""
        for event in events:
            event_time_raw = str(event.get("event_time", ""))
            time_str = "N/A"
            if "T" in event_time_raw:
                time_str = event_time_raw.split("T")[1][:5]
            elif " " in event_time_raw:
                time_str = event_time_raw.split(" ")[1][:5]

            if event.get("buyer_id"):
                event_type = "Buyer Follow-up"
                contact_name = event.get("buyer_name") or "N/A"
                contact_phone = event.get("buyer_phone") or "N/A"
                detail = "Buyer Relationship"
            elif event.get("lead_id"):
                event_type = "Lead Follow-up"
                contact_name = event.get("lead_owner") or "N/A"
                contact_phone = event.get("lead_phone") or "N/A"
                detail = event.get("lead_address") or "N/A"
            else:
                event_type = "Agent Meeting"
                contact_name = event.get("agent_name") or "N/A"
                contact_phone = event.get("agent_phone") or "N/A"
                detail = "Agent Contact"

            notes = event.get("notes") or "No notes provided"

            rows_html += (
                f"<tr>"
                f"<td style='padding:8px;'><strong>{html.escape(event_type)}</strong></td>"
                f"<td style='padding:8px;'>{html.escape(time_str)}</td>"
                f"<td style='padding:8px;'>{html.escape(contact_name)}<br>"
                f"<small>{html.escape(contact_phone)}</small></td>"
                f"<td style='padding:8px;'>{html.escape(detail)}</td>"
                f"<td style='padding:8px;'>{html.escape(notes)}</td>"
                f"</tr>\n"
            )

        content_html = f"""
        <table border="1" cellpadding="8" cellspacing="0" style="border-collapse:collapse; border: 1px solid #ddd; width: 100%;">
        <thead>
        <tr style="background-color: #f4f4f4;">
        <th>Type</th><th>Time</th><th>Contact</th><th>Property / Target</th><th>Notes</th>
        </tr>
        </thead>
        <tbody>
        {rows_html}
        </tbody>
        </table>
        """
    else:
        content_html = """
        <div style="padding: 20px; background-color: #f9f9f9; border: 1px solid #e0e0e0; border-radius: 6px; text-align: center; color: #555;">
            <p style="margin: 0; font-size: 16px; font-weight: bold;">🎉 All caught up!</p>
            <p style="margin: 6px 0 0 0; font-size: 14px;">Your organization has no follow-ups or meetings scheduled for today.</p>
        </div>
        """

    briefing_date = datetime.fromisoformat(period.start_date).date()
    subject = f"{org_name} Follow-up Briefings: Schedule for {briefing_date.strftime('%b %d, %Y')}"
    html_body = f"""\
<html>
<head><meta charset="utf-8"></head>
<body style="font-family: Arial, sans-serif; color: #333; line-height: 1.5;">
<h2>{html.escape(org_name)} — Follow-up Briefings</h2>
<p>Here is your organization's schedule for today ({briefing_date.strftime('%A, %B %d, %Y')}):</p>
{content_html}
</body>
</html>"""
    return subject, html_body


async def _build_monthly_financial_summary(
    db: asyncpg.Connection,
    org_id: str,
    org_name: str,
    *,
    now: Optional[datetime] = None,
    dry_run: bool = False,
) -> tuple[str, str]:
    """
    Previous-calendar-month financial summary: static + (primary organization
    only) platform Twilio/Meta infrastructure costs (BillingService), plus
    canonical acquisition/assignment activity and actual disposition
    financials for the organization. Purchase price is reported as
    acquisition contract value, never as revenue; unknown financial values stay
    unknown. ROI/ROAS is deferred until authoritative campaign costs exist.
    """
    scoped_org_id = require_organization_id(org_id, context="monthly financial summary")
    settings = await get_analytics_settings(db, scoped_org_id)
    period = resolve_report_period(
        "monthly_financial_summary", settings.get("timezone"), now=now
    )

    billing = await BillingService(db).get_summary(
        scoped_org_id,
        period_start=period.start_date,
        period_end=period.end_date,
        refresh_snapshots=not dry_run,
    )
    perf = await PerformanceAnalyticsService(db).get_performance(
        organization_id=scoped_org_id,
        visible_operator_ids=None,
        selected_operator_id=None,
        is_admin=True,
        is_manager=False,
        period="custom",
        start_date=period.start_date,
        end_date=period.end_date,
        view="company",
        sections={"scorecards"},
    )
    raw = perf["aggregate"]["raw_counts"]

    def money(cents_key: str, known_key: str, unknown_key: str) -> str:
        value = int(raw.get(cents_key) or 0)
        known_raw = raw.get(known_key)
        unknown_raw = int(raw.get(unknown_key) or 0)
        if known_raw is None:
            # Compatibility with simple test doubles that only provide sums.
            has_data = value > 0
        else:
            has_data = int(known_raw or 0) > 0
        if not has_data:
            if unknown_raw > 0 or known_raw is not None:
                return "Unknown"
            return _fmt_dollars(0)
        return _fmt_dollars(value)

    offers_monthly = int(raw.get("offers_submitted") or 0)
    contracts_monthly = int(raw.get("contracts_signed") or 0)
    acq_value_cents = int(raw.get("acquisition_contract_value_cents") or 0)
    assignments_monthly = int(raw.get("assignments_secured") or 0)
    closed_monthly = int(raw.get("deals_closed") or 0)

    def provider_state(prefix: str) -> str:
        status = billing.get(f"{prefix}_coverage_status")
        if status:
            return str(status)
        configured = bool(billing.get(f"{prefix}_configured", False))
        if not configured:
            return "unconfigured"
        if not bool(billing.get(f"{prefix}_complete", True)):
            return "missing"
        if bool(billing.get(f"{prefix}_stale", False)):
            return "stale"
        return "complete"

    def platform_cost_display(prefix: str, amount_cents: int) -> str:
        status = provider_state(prefix)
        if status == "complete":
            return _fmt_dollars(amount_cents)
        if status == "verified_zero":
            return f"{_fmt_dollars(amount_cents)} (verified zero activity)"
        if status == "stale":
            return f"{_fmt_dollars(amount_cents)} (stale - refresh failed)"
        if status == "missing":
            return "Unavailable (missing verified coverage)"
        if status == "unconfigured":
            if amount_cents != 0:
                return (
                    f"{_fmt_dollars(amount_cents)} "
                    "(unverified cached cost - provider not configured)"
                )
            return "Not configured"
        if status == "not_applicable":
            return "Not included for this organization"
        return "Unavailable (missing verified coverage)"

    cost_issues: list[str] = []
    for prefix, label in (("twilio", "Twilio"), ("meta", "Meta")):
        status = provider_state(prefix)
        amount = int(billing.get(f"mtd_{prefix}") or 0)
        if status in ("complete", "verified_zero", "not_applicable"):
            continue
        if status == "stale":
            cost_issues.append(f"{label} stale")
        elif status == "missing":
            cost_issues.append(f"{label} unavailable/missing verified coverage")
        elif status == "unconfigured":
            if amount != 0:
                cost_issues.append(
                    f"{label} unverified cached cost (provider not configured)"
                )
        else:
            cost_issues.append(f"{label} unavailable")
    total_display = _fmt_dollars(billing["mtd_total"])
    if cost_issues:
        total_display = f"{total_display} ({'; '.join(cost_issues)})"

    rows_html = f"""
    <tr style="background: #f5f5f5;"><td><strong>Monthly run rate (projected)</strong></td><td style="text-align:right;">{html.escape(_fmt_dollars(billing['monthly_run_rate']))}</td></tr>
    <tr><td><strong>Previous month static costs</strong></td><td style="text-align:right;">{html.escape(_fmt_dollars(billing['mtd_static']))}</td></tr>
    <tr style="background: #f5f5f5;"><td><strong>Previous month Twilio usage</strong></td><td style="text-align:right;">{html.escape(platform_cost_display('twilio', billing['mtd_twilio']))}</td></tr>
    <tr><td><strong>Previous month Meta ad spend</strong></td><td style="text-align:right;">{html.escape(platform_cost_display('meta', billing['mtd_meta']))}</td></tr>
    <tr style="background: #f5f5f5;"><td><strong>Previous month total costs</strong></td><td style="text-align:right; font-weight:bold;">{html.escape(total_display)}</td></tr>
    <tr><td><strong>Active expense items</strong></td><td style="text-align:right;">{billing['active_expense_count']}</td></tr>
    <tr style="background: #f5f5f5;"><td><strong>Offers submitted last month</strong></td><td style="text-align:right;">{offers_monthly}</td></tr>
    <tr><td><strong>Acquisition contracts secured last month</strong></td><td style="text-align:right;">{contracts_monthly}</td></tr>
    <tr style="background: #f5f5f5;"><td><strong>Acquisition contract value (purchase price)</strong></td><td style="text-align:right;">{html.escape(_fmt_dollars(acq_value_cents))}</td></tr>
    <tr><td><strong>Assignment agreements secured</strong></td><td style="text-align:right;">{assignments_monthly}</td></tr>
    <tr style="background: #f5f5f5;"><td><strong>Deals closed</strong></td><td style="text-align:right;">{closed_monthly}</td></tr>
    <tr><td><strong>Actual assignment fees recorded</strong></td><td style="text-align:right;">{html.escape(money("actual_assignment_fee_cents", "actual_fee_known_count", "actual_fee_unknown_count"))}</td></tr>
    <tr style="background: #f5f5f5;"><td><strong>Funds received</strong></td><td style="text-align:right;">{html.escape(money("funds_received_cents", "funds_received_known_count", "funds_receipts_unknown_deals"))}</td></tr>
    <tr><td><strong>Outstanding assignment fees</strong></td><td style="text-align:right;">{html.escape(money("outstanding_receivables_cents", "outstanding_known_count", "outstanding_unknown_count"))}</td></tr>
    <tr style="background: #f5f5f5;"><td><strong>Gross profit (when actual revenue and costs known)</strong></td><td style="text-align:right;">{html.escape(money("deal_gross_profit_cents", "gross_profit_known_count", "gross_profit_unknown_count"))}</td></tr>
    """

    month_label = period.label
    subject = f"{org_name} Financial Summary: {month_label}"
    html_body = f"""\
<html>
<head><meta charset="utf-8"></head>
<body style="font-family: Arial, sans-serif; color: #333; line-height: 1.6;">
<h2>{html.escape(org_name)} — Financial Summary</h2>
<p>Your organization's activity and costs for <strong>{html.escape(month_label)}</strong> (previous calendar month):</p>
<table cellpadding="8" style="border-collapse: collapse; border: 1px solid #ddd; width: 100%; max-width: 600px;">
<tbody>
{rows_html}
</tbody>
</table>
<p style="color: #888; font-size: 12px; margin-top: 16px;">
Acquisition contract value is purchase price, not revenue. Actual assignment fees, funds received, outstanding fees and gross profit are shown only where recorded; unknown values are not coerced to zero. ROI/ROAS is not calculated until authoritative campaign-level costs are available. Twilio and Meta figures are synchronized for the complete previous calendar month and appear only in the primary Driven By Assets organization's report; verified zero activity, missing coverage, stale refresh failures and unconfigured cached costs are labeled explicitly and totals containing unverified, incomplete or stale provider components are not authoritative for those components.
</p>
</body>
</html>"""
    return subject, html_body


async def _build_weekly_team_performance(
    db: asyncpg.Connection,
    org_id: str,
    org_name: str,
    *,
    now: Optional[datetime] = None,
    dry_run: bool = False,
) -> tuple[str, str]:
    """Per-employee canonical activity/results over the trailing 7 days.

    Uses the same PerformanceAnalyticsService and metric registry as
    Analytics/Dashboard so equivalent filters reconcile. Employees with
    historical activity remain visible even when inactive.
    """
    scoped_org_id = require_organization_id(org_id, context="weekly team performance")
    settings = await get_analytics_settings(db, scoped_org_id)
    period = resolve_report_period(
        "weekly_team_performance", settings.get("timezone"), now=now
    )
    perf = await PerformanceAnalyticsService(db).get_performance(
        organization_id=scoped_org_id,
        visible_operator_ids=None,
        selected_operator_id=None,
        is_admin=True,
        is_manager=False,
        period="custom",
        start_date=period.start_date,
        end_date=period.end_date,
        view="team",
        sections={"scorecards"},
    )
    operators = []
    for person in perf.get("people", []):
        metrics = person["metrics"]
        activity = metrics["activity"]
        results = metrics["results"]
        def val(group: dict, key: str) -> int:
            return int((group.get(key) or {}).get("value") or 0)
        if (
            val(activity, "valid_attempts") == 0
            and val(activity, "inbound_calls_answered") == 0
            and not person.get("is_active")
        ):
            continue
        if not person.get("is_active") and val(activity, "valid_attempts") == 0 and val(results, "contracts_signed") == 0:
            continue
        operators.append({
            "name": person["name"],
            "is_active": person.get("is_active", True),
            "valid_attempts": val(activity, "valid_attempts"),
            "human_contacts": val(activity, "human_contacts"),
            "meaningful_conversations": val(activity, "meaningful_conversations"),
            "appointments_booked": val(activity, "appointments_booked"),
            "contracts_signed": val(results, "contracts_signed"),
            "talk_seconds": val(activity, "talk_time_seconds"),
        })

    if operators:
        rows_html = ""
        for op in operators:
            talk_seconds = int(op.get("talk_seconds") or 0)
            talk_display = f"{talk_seconds // 60}:{talk_seconds % 60:02d}"
            name = op.get("name") or "Unknown employee"
            if not op.get("is_active"):
                name += " (inactive)"
            rows_html += (
                f"<tr>"
                f"<td style='padding:8px;'><strong>{html.escape(name)}</strong></td>"
                f"<td style='padding:8px; text-align:center;'>{op.get('valid_attempts') or 0}</td>"
                f"<td style='padding:8px; text-align:center;'>{op.get('human_contacts') or 0}</td>"
                f"<td style='padding:8px; text-align:center;'>{op.get('meaningful_conversations') or 0}</td>"
                f"<td style='padding:8px; text-align:center;'>{op.get('appointments_booked') or 0}</td>"
                f"<td style='padding:8px; text-align:center;'>{op.get('contracts_signed') or 0}</td>"
                f"<td style='padding:8px; text-align:center;'>{talk_display}</td>"
                f"</tr>\n"
            )
        content_html = f"""
        <table border="1" cellpadding="8" cellspacing="10" style="border-collapse:collapse; border: 1px solid #ddd; width: 100%;">
        <thead>
        <tr style="background-color: #f4f4f4;">
        <th>Employee</th><th>Valid Attempts</th><th>Live Contacts</th><th>Meaningful</th><th>Appointments Booked</th><th>Contracts Secured</th><th>Talk Time</th>
        </tr>
        </thead>
        <tbody>
        {rows_html}
        </tbody>
        </table>
        """
    else:
        content_html = """
        <div style="padding: 20px; background-color: #f9f9f9; border: 1px solid #e0e0e0; border-radius: 6px; text-align: center; color: #555;">
            <p style="margin: 0; font-size: 16px; font-weight: bold;">No activity</p>
            <p style="margin: 6px 0 0 0; font-size: 14px;">No employee activity was recorded in the last 7 days.</p>
        </div>
        """

    display_period = perf.get("period") or {
        "start_date": period.start_date,
        "end_date": period.end_date,
    }
    subject = f"{org_name} Team Performance: {display_period['start_date']} – {display_period['end_date']}"
    html_body = f"""\
<html>
<head><meta charset="utf-8"></head>
<body style="font-family: Arial, sans-serif; color: #333; line-height: 1.5;">
<h2>{html.escape(org_name)} — Team Performance</h2>
<p>Per-employee activity for the last 7 days ({html.escape(display_period['start_date'])} to {html.escape(display_period['end_date'])}, {html.escape(settings.get('timezone', 'America/New_York'))}):</p>
{content_html}
<p style="color: #888; font-size: 12px; margin-top: 12px;">Definitions match the canonical Performance metric registry; technical failures and uncertain dispatches are excluded from valid attempts.</p>
</body>
</html>"""
    return subject, html_body


_CONTENT_BUILDERS: dict[str, Callable[..., Awaitable[tuple[str, str]]]] = {
    "daily_briefing": _build_daily_briefing,
    "monthly_financial_summary": _build_monthly_financial_summary,
    "weekly_team_performance": _build_weekly_team_performance,
}


# ══════════════════════════════════════════════════════════════════════════════
# DISPATCH
# ══════════════════════════════════════════════════════════════════════════════

async def dispatch_report(
    report_type: str,
    db: asyncpg.Connection,
    *,
    organization_id: Optional[str] = None,
    dry_run: bool = False,
    now: Optional[datetime] = None,
) -> dict:
    """
    Fan out one report type to enabled explicit organization subscriptions.

    Runs inside a caller-provided connection (scripts/run_report.py opens it
    via get_db_context). `organization_id=None` is the scheduled system-wide
    fan-out across all eligible organizations; an explicit organization_id
    targets one organization (manual runner requirement). Per org: revalidate
    live eligibility and current subscription before generation, suppress an
    already-delivered reporting period, build content, revalidate again
    immediately before delivery, send one email per recipient, then stamp
    last_sent_at when at least one send succeeded. Dry-run performs no sends,
    notifications, timestamp updates or snapshot refreshes.

    Returns a per-run summary dict for logging.
    """
    summary = {
        "report_type": report_type,
        "orgs_processed": 0,
        "orgs_skipped": 0,
        "emails_sent": 0,
        "emails_would_send": 0,
        "emails_skipped_unauthorized": 0,
        "notifications_skipped_unauthorized": 0,
        "failures": [],
        "dry_run": dry_run,
    }
    builder = _CONTENT_BUILDERS.get(report_type)
    if builder is None:
        logger.warning("dispatch_report: unregistered report_type %r", report_type)
        return summary

    if organization_id is not None:
        organization_id = require_organization_id(
            organization_id, context="manual report execution"
        )

    service = ReportsService(db)
    subscribers = await service.get_subscribers(
        report_type, organization_id=organization_id
    )
    resend = None

    for sub in subscribers:
        org_id = require_organization_id(
            sub.get("organization_id"), context="report delivery"
        )
        try:
            # Revalidate live eligibility and current explicit subscription
            # before generation.
            initial = await service.resolve_delivery(org_id, report_type)
            if initial is None:
                summary["orgs_skipped"] += 1
                continue

            settings = await get_analytics_settings(db, org_id)
            if delivery_already_recorded(
                initial.get("last_sent_at"),
                report_type,
                settings.get("timezone"),
                now=now,
            ):
                summary["orgs_skipped"] += 1
                continue

            org_name = await _get_org_name(db, org_id)
            pending_notifications: Optional[list[dict]] = [] if report_type == "daily_briefing" else None
            if report_type == "daily_briefing":
                subject, html_body = await builder(
                    db, org_id, org_name,
                    now=now, dry_run=dry_run,
                    pending_notifications=pending_notifications,
                )
            else:
                subject, html_body = await builder(
                    db, org_id, org_name, now=now, dry_run=dry_run
                )
        except Exception as exc:
            logger.exception("Report %s: content build failed for org %s", report_type, org_id)
            summary["failures"].append({"organization_id": org_id, "error": str(exc)})
            continue

        # Revalidate organization eligibility and current subscription
        # immediately before delivery; delivery uses the fresh recipient list.
        delivery = await service.resolve_delivery(org_id, report_type)
        if delivery is None:
            summary["orgs_skipped"] += 1
            continue
        if delivery_already_recorded(
            delivery.get("last_sent_at"),
            report_type,
            settings.get("timezone"),
            now=now,
        ):
            summary["orgs_skipped"] += 1
            continue

        recipients = delivery["recipients"]

        if dry_run:
            summary["emails_would_send"] += len(recipients)
            summary["orgs_processed"] += 1
            continue

        if pending_notifications:
            for payload in pending_notifications:
                live_subscription = await service.resolve_delivery(org_id, report_type)
                if live_subscription is None or set(live_subscription.get("recipients") or []) != set(recipients):
                    summary["notifications_skipped_unauthorized"] += 1
                    break
                payload_org = payload.get("organization_id")
                if payload_org != org_id:
                    summary["notifications_skipped_unauthorized"] += 1
                    continue
                eligible_ids = []
                for recipient_id in payload.get("recipient_operator_ids") or []:
                    if await service.is_live_eligible_notification_recipient(
                        org_id, recipient_id
                    ):
                        eligible_ids.append(recipient_id)
                if not eligible_ids:
                    summary["notifications_skipped_unauthorized"] += 1
                    continue
                validated_payload = {
                    **payload,
                    "recipient_operator_ids": eligible_ids,
                }
                try:
                    await NotificationService(db).emit(**validated_payload)
                except Exception as exc:
                    logger.warning(
                        "followup.due emit failed for event %s: %s",
                        payload.get("entity_id"), exc,
                    )

        if resend is None:
            resend = ResendService()

        sent = 0
        planned_recipients = list(recipients)
        planned_set = set(planned_recipients)
        for email in planned_recipients:
            # Revalidate live organization eligibility and current
            # subscription/recipient membership immediately before each send.
            fresh_delivery = await service.resolve_delivery(org_id, report_type)
            if fresh_delivery is None:
                summary["emails_skipped_unauthorized"] += 1
                break
            fresh_recipients = fresh_delivery.get("recipients") or []
            if set(fresh_recipients) != planned_set or email not in fresh_recipients:
                summary["emails_skipped_unauthorized"] += 1
                break
            # Internal report mail: validate the internal address only; it is
            # not marketing outreach to a lead/buyer and is not subject to
            # recipient marketing suppression.
            from communications.eligibility import (
                CHANNEL_EMAIL,
                PURPOSE_INTERNAL,
                CommunicationEligibilityService,
            )

            decision = await CommunicationEligibilityService(db).evaluate(
                channel=CHANNEL_EMAIL,
                purpose=PURPOSE_INTERNAL,
                organization_id=org_id,
                email=email,
            )
            if not decision.eligible:
                summary["failures"].append({
                    "organization_id": org_id,
                    "email": email,
                    "error": decision.detail,
                })
                continue
            # Revalidate one last time immediately before the provider call
            # (eligibility evaluation may itself yield).
            final_delivery = await service.resolve_delivery(org_id, report_type)
            if (
                final_delivery is None
                or set(final_delivery.get("recipients") or []) != planned_set
                or email not in (final_delivery.get("recipients") or [])
            ):
                summary["emails_skipped_unauthorized"] += 1
                break
            try:
                await resend.send_html(
                    to_email=email,
                    subject=subject,
                    html_body=html_body,
                    from_email=_REPORT_FROM_EMAIL,
                    reply_to=_REPORT_FROM_EMAIL,
                )
                sent += 1
            except Exception as exc:
                logger.exception("Report %s: send failed for %s", report_type, email)
                summary["failures"].append({"organization_id": org_id, "email": email, "error": str(exc)})

        if sent > 0:
            try:
                recorded_at = (now or datetime.now(timezone.utc)).isoformat()
                await service.record_sent(org_id, report_type, sent_at=recorded_at)
            except Exception as exc:
                logger.exception("Report %s: record_sent failed for org %s", report_type, org_id)

        summary["orgs_processed"] += 1
        summary["emails_sent"] += sent

    return summary
