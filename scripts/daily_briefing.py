"""
backend/scripts/daily_briefing.py

Standalone daily briefing email script (Phase 11d, FR-035).

Queries the leads table for records where next_follow_up_at matches
today's UTC date, builds an HTML summary email, and sends it via
the configured local SMTP relay using smtplib.
"""

from __future__ import annotations

import os
import sqlite3
import smtplib
from datetime import date, timezone
from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText
from typing import Optional


def get_todays_leads(db_path: str) -> list[dict]:
    """
    Query the leads table for records where next_follow_up_at matches
    today's UTC date (YYYY-MM-DD) and deleted_at IS NULL.

    Args:
        db_path: Path to the SQLite database file.

    Returns:
        List of lead dicts scheduled for today.
    """
    today_str = date.today().isoformat()  # YYYY-MM-DD

    conn = sqlite3.connect(db_path)
    conn.row_factory = sqlite3.Row
    try:
        cursor = conn.execute(
            """
            SELECT *
            FROM leads
            WHERE next_follow_up_at LIKE ?
              AND deleted_at IS NULL
            ORDER BY next_follow_up_at ASC
            """,
            (f"{today_str}%",),
        )
        rows = cursor.fetchall()
        return [dict(row) for row in rows]
    finally:
        conn.close()


def send_email(
    smtp_host: str,
    smtp_port: int,
    sender: str,
    recipients: list[str],
    html_body: str,
    username: Optional[str] = None,
    password: Optional[str] = None,
) -> None:
    """
    Send an HTML email via smtplib.SMTP.

    Constructs a MIMEMultipart message with an HTML payload, connects to
    the SMTP relay, optionally performs STARTTLS and login, then calls
    sendmail.

    Args:
        smtp_host: SMTP server hostname.
        smtp_port: SMTP server port.
        sender: From address.
        recipients: List of recipient email addresses.
        html_body: HTML body of the email.
        username: Optional SMTP auth username.
        password: Optional SMTP auth password.
    """
    msg = MIMEMultipart("alternative")
    msg["Subject"] = "Daily Briefing: Today's Follow-ups"
    msg["From"] = sender
    msg["To"] = ", ".join(recipients)

    part = MIMEText(html_body, "html")
    msg.attach(part)

    with smtplib.SMTP(smtp_host, smtp_port) as server:
        if username and password:
            server.starttls()
            server.login(username, password)
        server.sendmail(sender, recipients, msg.as_string())


def main() -> None:
    """
    Entry point for the daily briefing script.

    Reads config from environment variables:
        DB_PATH            — Path to the SQLite database
        SMTP_HOST          — SMTP server hostname
        SMTP_PORT          — SMTP server port
        SMTP_USERNAME      — Optional SMTP auth username
        SMTP_PASSWORD      — Optional SMTP auth password
        SENDER_EMAIL       — From email address
        RECIPIENT_EMAILS   — Comma-separated recipient list

    Logic:
        1. Query leads with follow-ups scheduled for today.
        2. If none found, exit gracefully without sending.
        3. Build an HTML table with lead details.
        4. Send via SMTP relay.
    """
    db_path = os.environ["DB_PATH"]
    smtp_host = os.environ["SMTP_HOST"]
    smtp_port = int(os.environ["SMTP_PORT"])
    smtp_username = os.environ.get("SMTP_USERNAME")
    smtp_password = os.environ.get("SMTP_PASSWORD")
    sender_email = os.environ["SENDER_EMAIL"]
    recipient_emails_raw = os.environ["RECIPIENT_EMAILS"]

    leads = get_todays_leads(db_path)

    # Graceful exit if no leads match today
    if not leads:
        return

    # Build HTML body
    rows_html = ""
    for lead in leads:
        address = lead.get("address", "N/A")
        next_at = lead.get("next_follow_up_at", "")
        phone = lead.get("owner_phone", "N/A")

        # Extract time from ISO 8601 string (format: YYYY-MM-DDTHH:MM:SSZ)
        time_str = "N/A"
        if next_at and "T" in next_at:
            time_part = next_at.split("T")[1]  # e.g. "09:00:00Z"
            time_str = time_part[:5]  # "09:00"

        rows_html += (
            f"<tr>"
            f"<td>{address}</td>"
            f"<td>{time_str}</td>"
            f"<td>{phone}</td>"
            f"</tr>\n"
        )

    html_body = f"""\
<html>
<head><meta charset="utf-8"></head>
<body>
<h2>Daily Briefing: Today's Follow-ups</h2>
<table border="1" cellpadding="6" cellspacing="0" style="border-collapse:collapse;">
<thead>
<tr><th>Address</th><th>Scheduled Time</th><th>Phone</th></tr>
</thead>
<tbody>
{rows_html}
</tbody>
</table>
</body>
</html>"""

    # Build recipient list (comma-separated)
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


if __name__ == "__main__":
    main()
