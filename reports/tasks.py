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
- monthly_financial_summary: month-to-date infrastructure costs (BillingService),
                           deal activity (DashboardService + contract revenue
                           proxy), all org-scoped.
- weekly_team_performance: per-operator dials/talk time/claims/conversions
                           (AnalyticsService.get_team_last_days).

Delivery is unified on ResendService (mock/log-only mode without an API
key). Every recipient of an org's subscription gets one email; delivery
failures are logged and never abort the other recipients or orgs.

Refs: AGENTS.md reporting design; system-wide conventions (async-only,
best-effort notification emission, HTML-escaped interpolations — ASVS V5).
"""

from __future__ import annotations

import html
import logging
from datetime import date, datetime, timezone
from typing import Awaitable, Callable

import asyncpg

from billing.service import BillingService
from dashboard.service import DashboardService
from analytics.service import AnalyticsService
from notifications.service import NotificationService
from resend.service import ResendService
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


# ══════════════════════════════════════════════════════════════════════════════
# CONTENT BUILDERS — each returns (subject, html_body)
# ══════════════════════════════════════════════════════════════════════════════

async def _build_daily_briefing(
    db: asyncpg.Connection, org_id: str, org_name: str
) -> tuple[str, str]:
    """Today's events table — content-identical to the legacy briefing script."""
    # UTC "today": persisted event_time is ISO-8601 UTC, so a server-local
    # date.today() selects the wrong day near the UTC boundary.
    today_str = datetime.now(timezone.utc).date().isoformat()
    # Params-list idiom (dashboard/service.py precedent): the semgrep
    # asyncpg-sqli audit rule taints any method-call-derived value passed as
    # a bare argument, so the LIKE bound (trusted local date, never user
    # input) rides inside *params like every other scan-clean query here.
    params = [today_str + "%", org_id]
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
            -- followup.due actually delivers — a username in
            -- recipient_operator_id matched no operator and the notification
            -- was silently written to nobody.
            op.id AS operator_pk,
            -- Assignee pk (migration 086): notifications go to the operator
            -- the appointment is for; creator pk above is the legacy fallback.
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
        LEFT JOIN leads l ON e.lead_id = l.id
        LEFT JOIN agents a ON e.agent_id = a.id
        LEFT JOIN buyers b ON e.buyer_id = b.id
        LEFT JOIN operators op ON op.username = e.operator_id AND op.deleted_at IS NULL
        LEFT JOIN operators ao ON ao.id = e.assigned_operator_id AND ao.deleted_at IS NULL
        WHERE e.event_time LIKE $1
          AND e.deleted_at IS NULL
          -- Soft-deleted buyers are unavailable: their follow-ups stay stored
          -- but are hidden from reminders until the buyer is restored.
          AND (e.buyer_id IS NULL OR b.deleted_at IS NULL)
          -- Scoped directly on events.organization_id (the canonical column —
          -- events/service.py filters it the same way).
          AND (e.organization_id = $2 OR $2 IS NULL)
        ORDER BY e.event_time ASC
        """,
        *params,
    )

    # In-app notifications (best-effort — NotificationService.emit never
    # raises): each operator with a follow-up or meeting scheduled today gets
    # a followup.due feed row; per-event dedupe keys keep repeated cron runs
    # from double-notifying.
    notifier = NotificationService(db)
    for event in events:
        # recipient must be operators.id, never the stored username in
        # e.operator_id. The appointment assignee gets the notification; legacy
        # unassigned rows (or a deleted assignee) fall back to the creator.
        recipient_id = event.get("assignee_pk") or event.get("operator_pk")
        if not recipient_id or event.get("status") == "Canceled":
            continue
        if event.get("buyer_id"):
            subject = event.get("buyer_name") or "a buyer"
            link = f"/buyers?buyer={event.get('buyer_id')}"
        elif event.get("lead_id"):
            subject = event.get("lead_address") or event.get("lead_owner") or "a lead"
            link = "/calendar"
        else:
            subject = event.get("agent_name") or "an agent"
            link = "/calendar"
        try:
            await notifier.emit(
                event_type="followup.due",
                organization_id=org_id,
                title="Follow-up due today",
                body=(
                    f"A scheduled follow-up with {subject} is due at "
                    f"{str(event.get('event_time') or '')[:16].replace('T', ' ')}."
                ),
                entity_type="event",
                entity_id=event["id"],
                recipient_operator_ids=[recipient_id],
                link=link,
            )
        except Exception as exc:
            logger.warning(
                "followup.due emit failed for event %s: %s", event["id"], exc
            )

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

    briefing_date = datetime.now(timezone.utc).date()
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
    db: asyncpg.Connection, org_id: str, org_name: str
) -> tuple[str, str]:
    """
    Month-to-date financial summary: static + Twilio infrastructure costs
    (BillingService.get_summary), offer/contract activity (DashboardService),
    and a contract-revenue proxy (signed offers in the month, integer cents).
    """
    billing = await BillingService(db).get_summary(org_id)
    dashboard = await DashboardService(db).get_metrics(org_id)

    now_utc = datetime.now(timezone.utc)
    month_start = now_utc.replace(day=1, hour=0, minute=0, second=0, microsecond=0)
    revenue_cents = await db.fetchval(
        """
        SELECT COALESCE(SUM(offer_price), 0)
        FROM leads
        WHERE contract_signed_at >= $1
          AND contract_signed_at < $2
          AND deleted_at IS NULL
          AND organization_id = $3
        """,
        # Full ISO-8601 UTC bounds: contract_signed_at is a UTC timestamp
        # string, so a date-only upper bound ('YYYY-MM-DD') compares
        # lexicographically and excludes everything signed today.
        month_start.strftime("%Y-%m-%dT%H:%M:%SZ"),
        now_utc.strftime("%Y-%m-%dT%H:%M:%SZ"),
        org_id,
    )

    offers_monthly = dashboard["offers"]["monthly"]["count"]
    contracts_monthly = dashboard["contracts"]["monthly"]["count"]

    rows_html = f"""
    <tr style="background: #f5f5f5;"><td><strong>Monthly run rate (projected)</strong></td><td style="text-align:right;">{html.escape(_fmt_dollars(billing['monthly_run_rate']))}</td></tr>
    <tr><td><strong>Month-to-date static costs</strong></td><td style="text-align:right;">{html.escape(_fmt_dollars(billing['mtd_static']))}</td></tr>
    <tr style="background: #f5f5f5;"><td><strong>Month-to-date Twilio usage</strong></td><td style="text-align:right;">{html.escape(_fmt_dollars(billing['mtd_twilio']))}</td></tr>
    <tr><td><strong>Month-to-date Meta ad spend</strong></td><td style="text-align:right;">{html.escape(_fmt_dollars(billing['mtd_meta']))}</td></tr>
    <tr style="background: #f5f5f5;"><td><strong>Month-to-date total costs</strong></td><td style="text-align:right; font-weight:bold;">{html.escape(_fmt_dollars(billing['mtd_total']))}</td></tr>
    <tr><td><strong>Active expense items</strong></td><td style="text-align:right;">{billing['active_expense_count']}</td></tr>
    <tr style="background: #f5f5f5;"><td><strong>Offers submitted this month</strong></td><td style="text-align:right;">{offers_monthly}</td></tr>
    <tr><td><strong>Contracts signed this month</strong></td><td style="text-align:right;">{contracts_monthly}</td></tr>
    <tr style="background: #f5f5f5;"><td><strong>Contract revenue proxy (signed offers)</strong></td><td style="text-align:right; font-weight:bold; color: #1a6d1a;">{html.escape(_fmt_dollars(revenue_cents))}</td></tr>
    """

    month_label = now_utc.strftime("%B %Y")
    subject = f"{org_name} Financial Summary: {month_label}"
    html_body = f"""\
<html>
<head><meta charset="utf-8"></head>
<body style="font-family: Arial, sans-serif; color: #333; line-height: 1.6;">
<h2>{html.escape(org_name)} — Financial Summary</h2>
<p>Your organization's activity and costs for <strong>{month_label}</strong>:</p>
<table cellpadding="8" style="border-collapse: collapse; border: 1px solid #ddd; width: 100%; max-width: 520px;">
<tbody>
{rows_html}
</tbody>
</table>
<p style="color: #888; font-size: 12px; margin-top: 16px;">
Revenue proxy = sum of offer prices on leads with a contract signed this month.
Twilio and Meta figures come from the last synced usage snapshot.
</p>
</body>
</html>"""
    return subject, html_body


async def _build_weekly_team_performance(
    db: asyncpg.Connection, org_id: str, org_name: str
) -> tuple[str, str]:
    """Per-operator leaderboard over the trailing 7 days (org-wide scope)."""
    team = await AnalyticsService(db).get_team_last_days(7, organization_id=org_id)
    operators = team.get("operators") or []

    if operators:
        rows_html = ""
        for op in operators:
            talk_seconds = int(op.get("talk_time_seconds") or 0)
            talk_display = f"{talk_seconds // 60}:{talk_seconds % 60:02d}"
            rows_html += (
                f"<tr>"
                f"<td style='padding:8px;'><strong>{html.escape(op.get('operator_name') or 'Unknown')}</strong></td>"
                f"<td style='padding:8px; text-align:center;'>{op.get('dials_count') or 0}</td>"
                f"<td style='padding:8px; text-align:center;'>{op.get('buyer_dials_count') or 0}</td>"
                f"<td style='padding:8px; text-align:center;'>{talk_display}</td>"
                f"<td style='padding:8px; text-align:center;'>{op.get('leads_claimed') or 0}</td>"
                f"<td style='padding:8px; text-align:center;'>{op.get('leads_converted') or 0}</td>"
                f"</tr>\n"
            )
        content_html = f"""
        <table border="1" cellpadding="8" cellspacing="0" style="border-collapse:collapse; border: 1px solid #ddd; width: 100%;">
        <thead>
        <tr style="background-color: #f4f4f4;">
        <th>Operator</th><th>Dials</th><th>Buyer Dials</th><th>Talk Time</th><th>Leads Claimed</th><th>Converted</th>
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
            <p style="margin: 6px 0 0 0; font-size: 14px;">No operator activity was recorded in the last 7 days.</p>
        </div>
        """

    week_end = datetime.now(timezone.utc).date()
    week_start = date.fromisoformat(team["period_start"][:10])
    subject = f"{org_name} Team Performance: {week_start.strftime('%b %d')} – {week_end.strftime('%b %d, %Y')}"
    html_body = f"""\
<html>
<head><meta charset="utf-8"></head>
<body style="font-family: Arial, sans-serif; color: #333; line-height: 1.5;">
<h2>{html.escape(org_name)} — Team Performance</h2>
<p>Per-operator activity for the last 7 days:</p>
{content_html}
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

async def dispatch_report(report_type: str, db: asyncpg.Connection) -> dict:
    """
    Fan out one report type to every enabled subscription.

    Runs inside a caller-provided connection (scripts/run_report.py opens it
    via get_db_context). Per org: build content once, send one email per
    recipient via ResendService, then stamp last_sent_at when at least one
    send succeeded. Failures are logged and never abort other recipients or
    orgs — the cron must be resilient to individual delivery errors.

    Returns a per-run summary dict for logging.
    """
    builder = _CONTENT_BUILDERS.get(report_type)
    if builder is None:
        logger.warning("dispatch_report: unregistered report_type %r", report_type)
        return {"report_type": report_type, "orgs_processed": 0, "emails_sent": 0, "failures": []}

    service = ReportsService(db)
    subscribers = await service.get_subscribers(report_type)

    summary = {
        "report_type": report_type,
        "orgs_processed": 0,
        "emails_sent": 0,
        "failures": [],
    }
    resend = ResendService()

    for sub in subscribers:
        org_id = sub["organization_id"]
        try:
            org_name = await _get_org_name(db, org_id)
            subject, html_body = await builder(db, org_id, org_name)
        except Exception as exc:
            logger.exception("Report %s: content build failed for org %s", report_type, org_id)
            summary["failures"].append({"organization_id": org_id, "error": str(exc)})
            continue

        sent = 0
        for email in sub["recipients"]:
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
                await service.record_sent(org_id, report_type)
            except Exception as exc:
                logger.exception("Report %s: record_sent failed for org %s", report_type, org_id)

        summary["orgs_processed"] += 1
        summary["emails_sent"] += sent

    return summary
