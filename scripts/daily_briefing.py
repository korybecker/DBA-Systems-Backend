"""
backend/scripts/daily_briefing.py

Daily briefing email script for Driven By Assets CRM.
Queries the polymorphic events table for today's scheduled follow-ups
(linked to leads or agents) and dispatches an HTML summary via Google Workspace SMTP.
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


async def get_todays_events(database_url: str) -> list[dict]:
    """
    Query the events table for records where event_time matches today's date (YYYY-MM-DD)
    and deleted_at IS NULL. Joins leads and agents to pull full context.
    """
    today_str = date.today().isoformat()  # e.g. "2026-08-06"

    query = """
        SELECT 
            e.id,
            e.event_time,
            e.outcome_notes AS notes,
            e.status,
            e.lead_id,
            e.agent_id,
            l.address AS lead_address,
            l.owner_name AS lead_owner,
            l.owner_phone AS lead_phone,
            a.full_name AS agent_name,
            a.phone AS agent_phone
        FROM events e
        LEFT JOIN leads l ON e.lead_id = l.id
        LEFT JOIN agents a ON e.agent_id = a.id
        WHERE e.event_time LIKE $1
          AND e.deleted_at IS NULL
        ORDER BY e.event_time ASC;
    """

    conn = await asyncpg.connect(database_url, statement_cache_size=0)
    try:
        rows = await conn.fetch(query, f"{today_str}%")
        return [dict(row) for row in rows]
    finally:
        await conn.close()


def send_email(
    smtp_host: str,
    smtp_port: int,
    sender: str,
    recipients: list[str],
    html_body: str,
    username: Optional[str] = None,
    password: Optional[str] = None,
) -> None:
    """Send an HTML email via Google Workspace SMTP."""
    msg = MIMEMultipart("alternative")
    msg["Subject"] = f"Daily Briefing: Schedule for {date.today().strftime('%b %d, %Y')}"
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
    smtp_password = os.environ["SMTP_PASSWORD"]  # 16-char App Password
    sender_email = os.environ.get("SENDER_EMAIL", smtp_username)
    recipient_emails_raw = os.environ["RECIPIENT_EMAILS"]

    events = await get_todays_events(database_url)

    if events:
        rows_html = ""
        for event in events:
            event_time_raw = str(event.get("event_time", ""))
            
            # Format time
            time_str = "N/A"
            if "T" in event_time_raw:
                time_str = event_time_raw.split("T")[1][:5]
            elif " " in event_time_raw:
                time_str = event_time_raw.split(" ")[1][:5]

            # Determine event target (Lead vs Agent)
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
                f"<td style='padding:8px;'>{time_str} UTC</td>"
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
            <p style="margin: 6px 0 0 0; font-size: 14px;">You have no follow-ups or meetings scheduled in the events table for today.</p>
        </div>
        """

    html_body = f"""\
<html>
<head><meta charset="utf-8"></head>
<body style="font-family: Arial, sans-serif; color: #333; line-height: 1.5;">
<h2>Driven By Assets — Daily Briefing</h2>
<p>Here is your schedule for today ({date.today().strftime('%A, %B %d, %Y')}):</p>
{content_html}
</body>
</html>"""

    recipients = [r.strip() for r in recipient_emails_raw.split(",") if r.strip()]

    send_email(
        smtp_host=smtp_host,
        smtp_port=smtp_port,
        sender=sender_email,
        recipients=recipients,
        html_body=html_body,
        username=smtp_username,
        password=smtp_password,
    )
    print(f"Daily briefing email sent successfully to {len(recipients)} recipient(s).")


if __name__ == "__main__":
    asyncio.run(main())