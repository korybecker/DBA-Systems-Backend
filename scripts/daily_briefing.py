"""
backend/scripts/daily_briefing.py

Daily briefing email script for Driven By Assets CRM.
Queries organizations for their configured daily briefing email recipients,
fetches today's events for that organization, and dispatches the HTML summary via SMTP.
"""

from __future__ import annotations

import asyncio
import os
import smtplib
from datetime import date
from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText
from typing import Optional

import asyncpg
from dotenv import load_dotenv


async def get_organizations_with_briefings(database_url: str) -> list[dict]:
    """
    Query active organizations that have configured daily briefing emails.
    """
    query = """
        SELECT id, name, daily_briefing_emails 
        FROM organizations 
        WHERE is_approved = 1 
          AND daily_briefing_emails IS NOT NULL 
          AND daily_briefing_emails != '';
    """
    conn = await asyncpg.connect(database_url, statement_cache_size=0)
    try:
        rows = await conn.fetch(query)
        return [dict(row) for row in rows]
    finally:
        await conn.close()


async def get_todays_events_for_org(database_url: str, organization_id: str) -> list[dict]:
    """
    Query the events table for records scheduled for today (YYYY-MM-DD)
    associated with operators or leads belonging to the specified organization.
    """
    today_str = date.today().isoformat()

    query = """
        SELECT 
            e.id,
            e.event_time,
            e.outcome_notes AS notes,
            e.status,
            e.lead_id,
            e.agent_id,
            e.operator_id,
            l.address AS lead_address,
            l.owner_name AS lead_owner,
            l.owner_phone AS lead_phone,
            a.full_name AS agent_name,
            a.phone AS agent_phone
        FROM events e
        LEFT JOIN leads l ON e.lead_id = l.id
        LEFT JOIN agents a ON e.agent_id = a.id
        LEFT JOIN operators op ON e.operator_id = op.id
        WHERE e.event_time LIKE $1
          AND e.deleted_at IS NULL
          AND (op.organization_id = $2 OR $2 IS NULL)
        ORDER BY e.event_time ASC;
    """

    conn = await asyncpg.connect(database_url, statement_cache_size=0)
    try:
        rows = await conn.fetch(query, f"{today_str}%", organization_id)
        return [dict(row) for row in rows]
    finally:
        await conn.close()


def send_email(
    smtp_host: str,
    smtp_port: int,
    sender: str,
    recipients: list[str],
    html_body: str,
    org_name: str,
    username: Optional[str] = None,
    password: Optional[str] = None,
) -> None:
    """Send an HTML email via Google Workspace SMTP."""
    msg = MIMEMultipart("alternative")
    msg["Subject"] = f"{org_name} Daily Briefing: Schedule for {date.today().strftime('%b %d, %Y')}"
    msg["From"] = f"Driven By Assets CRM <{sender}>"
    msg["To"] = ", ".join(recipients)

    part = MIMEText(html_body, "html")
    msg.attach(part)

    with smtplib.SMTP(smtp_host, smtp_port) as server:
        server.starttls()
        if username and password:
            server.login(username, password)
        server.sendmail(sender, recipients, msg.as_string())


async def main() -> None:
    load_dotenv()

    database_url = os.environ["DATABASE_URL"]
    
    smtp_host = os.environ.get("SMTP_HOST", "smtp.gmail.com")
    smtp_port = int(os.environ.get("SMTP_PORT", 587))
    smtp_username = os.environ["SMTP_USERNAME"]  # acquisitions@drivenbyassets.com
    smtp_password = os.environ["SMTP_PASSWORD"]  # App Password
    sender_email = os.environ.get("SENDER_EMAIL", smtp_username)

    # 1. Fetch all organizations with configured briefing emails
    organizations = await get_organizations_with_briefings(database_url)
    
    if not organizations:
        print("No organizations found with configured daily briefing emails.")
        return

    # 2. Iterate through each organization and dispatch its custom briefing
    for org in organizations:
        org_id = org["id"]
        org_name = org.get("name") or "Driven By Assets"
        raw_emails = org.get("daily_briefing_emails", "")
        
        recipients = [e.strip() for e in raw_emails.split(",") if e.strip()]
        if not recipients:
            continue

        events = await get_todays_events_for_org(database_url, org_id)

        # In-app notifications (best-effort): each operator with a follow-up
        # or meeting scheduled today gets a followup.due feed row. Per-event
        # dedupe keys keep repeated cron runs from double-notifying. Emit
        # failures are logged and swallowed — the email briefing below still
        # dispatches regardless.
        conn = await asyncpg.connect(database_url, statement_cache_size=0)
        try:
            from notifications.service import NotificationService

            notifier = NotificationService(conn)
            for event in events:
                operator_id = event.get("operator_id")
                if not operator_id or event.get("status") == "Canceled":
                    continue
                if event.get("lead_id"):
                    subject = event.get("lead_address") or event.get("lead_owner") or "a lead"
                else:
                    subject = event.get("agent_name") or "an agent"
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
                        recipient_operator_ids=[operator_id],
                        link="/calendar",
                    )
                except Exception as exc:
                    print(f"⚠️ followup.due emit failed for event {event['id']}: {exc}")
        finally:
            await conn.close()

        if events:
            rows_html = ""
            for event in events:
                event_time_raw = str(event.get("event_time", ""))
                
                time_str = "N/A"
                if "T" in event_time_raw:
                    time_str = event_time_raw.split("T")[1][:5]
                elif " " in event_time_raw:
                    time_str = event_time_raw.split(" ")[1][:5]

                if event.get("lead_id"):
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
                    f"<td style='padding:8px;'><strong>{event_type}</strong></td>"
                    f"<td style='padding:8px;'>{time_str}</td>"
                    f"<td style='padding:8px;'>{contact_name}<br><small>{contact_phone}</small></td>"
                    f"<td style='padding:8px;'>{detail}</td>"
                    f"<td style='padding:8px;'>{notes}</td>"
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

        html_body = f"""\
<html>
<head><meta charset="utf-8"></head>
<body style="font-family: Arial, sans-serif; color: #333; line-height: 1.5;">
<h2>{org_name} — Daily Briefing</h2>
<p>Here is your organization's schedule for today ({date.today().strftime('%A, %B %d, %Y')}):</p>
{content_html}
</body>
</html>"""

        try:
            send_email(
                smtp_host=smtp_host,
                smtp_port=smtp_port,
                sender=sender_email,
                recipients=recipients,
                html_body=html_body,
                org_name=org_name,
                username=smtp_username,
                password=smtp_password,
            )
            print(f"✅ Daily briefing email sent successfully for {org_name} to {len(recipients)} recipient(s).")
        except Exception as e:
            print(f"❌ Failed to send briefing for {org_name}: {e}")


if __name__ == "__main__":
    asyncio.run(main())