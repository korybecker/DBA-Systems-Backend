"""
backend/buyers/tasks.py

In-app background task for the buyer blaster (FastAPI BackgroundTasks —
was previously a Celery task; no broker infrastructure required).

process_buyer_blast(blast_id):
- claims the blast row (pending -> in_progress, atomic conditional UPDATE so
  concurrent runs never double-send)
- loads the snapshot recipients, sends each a blast email via ResendService
- records per-recipient outcomes (sent/failed) and the final blast status

The task is async: BackgroundTasks executes async callables in the request
event loop after the response is sent. DB connections are opened per task
with statement_cache_size=0 (PgBouncer).
"""

from __future__ import annotations

import html
import os
from datetime import datetime, timezone

import asyncpg

from resend.service import ResendService


def _resend() -> ResendService:
    return ResendService()


def _build_blast_email(lead: dict) -> tuple[str, str]:
    """
    Build the (subject, html_body) buyer-blast email for an Under Contract
    lead. Every interpolated value is HTML-escaped — addresses are free-text
    external input (ASVS V5).
    """
    address = lead.get("address") or "Property"
    city, state = "", ""
    if address:
        parts = [p.strip() for p in address.split(",")]
        if len(parts) >= 2:
            city = parts[-2]
            state = parts[-1].split(" ")[0].upper()

    market = f"{city}, {state}" if city and state else "your market"
    offer_type = lead.get("offer_type") or "cash purchase"

    subject = f"New Deal Under Contract in {market}"

    html_body = f"""\
<html>
<head><meta charset="utf-8"></head>
<body style="font-family: Arial, sans-serif; color: #333; line-height: 1.5;">
  <h2>New Deal Under Contract</h2>
  <p>A new property has just gone under contract in <strong>{html.escape(market)}</strong>.</p>
  <table cellpadding="6" style="border-collapse: collapse; border: 1px solid #ddd;">
    <tr><td><strong>Address</strong></td><td>{html.escape(address)}</td></tr>
    <tr><td><strong>Market</strong></td><td>{html.escape(market)}</td></tr>
    <tr><td><strong>Terms</strong></td><td>{html.escape(offer_type)}</td></tr>
  </table>
  <p style="margin-top: 16px;">Reply to this email to get full deal details before it goes to market.</p>
  <p style="color: #888; font-size: 12px;">Driven By Assets Acquisitions</p>
</body>
</html>"""
    return subject, html_body


async def _process(blast_id: str, database_url: str) -> None:
    """Async body of the task: claim, load, send, record."""
    conn = await asyncpg.connect(database_url, statement_cache_size=0)
    now = datetime.now(timezone.utc).isoformat()
    try:
        # Atomic claim: only one worker may take a pending blast.
        claimed = await conn.execute(
            """
            UPDATE blast_queue
            SET status = 'in_progress', started_at = $2
            WHERE id = $1 AND status = 'pending'
            """,
            blast_id, now,
        )
        if int(claimed.split()[-1]) == 0:
            return

        blast = await conn.fetchrow(
            "SELECT id, lead_id FROM blast_queue WHERE id = $1", blast_id
        )
        if blast is None:
            return

        lead = await conn.fetchrow(
            "SELECT id, address, offer_type FROM leads WHERE id = $1", blast["lead_id"]
        )
        lead_row = dict(lead) if lead else {"address": None, "offer_type": None}

        recipients = await conn.fetch(
            """
            SELECT r.id, r.buyer_id, r.email
            FROM blast_recipients r
            JOIN buyers b ON b.id = r.buyer_id
            WHERE r.blast_id = $1 AND b.deleted_at IS NULL
            """,
            blast_id,
        )

        subject, html_body = _build_blast_email(lead_row)
        resend = _resend()

        sent_count = 0
        for recipient in recipients:
            try:
                await resend.send_html(
                    to_email=recipient["email"],
                    subject=subject,
                    html_body=html_body,
                    reply_to="acquisitions@drivenbyassets.com",
                )
                sent_count += 1
                await conn.execute(
                    "UPDATE blast_recipients SET status = 'sent', sent_at = $2 WHERE id = $1",
                    recipient["id"], now,
                )
            except Exception as e:
                print(f"Buyer blast {blast_id}: failed to send to {recipient['email']}: {str(e)}")
                await conn.execute(
                    "UPDATE blast_recipients SET status = 'failed', error = $2 WHERE id = $1",
                    recipient["id"], str(e)[:500],
                )

        if sent_count > 0:
            # Pipeline automation: the contract was actually emailed to the
            # buyers in the lead's market, so advance the lead from 'Under
            # Contract' to 'Sent to Buyers'. Lazy import — buyers.service
            # imports process_buyer_blast from this module, so a top-level
            # import would be circular. Best-effort: a stage-update failure
            # never fails the blast status write (mirrors the enqueue side).
            try:
                from buyers.service import BuyerService
                await BuyerService(conn).advance_lead_after_blast(
                    blast["lead_id"], now
                )
            except Exception as e:
                print(f"Buyer blast {blast_id}: failed to advance lead stage: {str(e)}")

        final_status = "completed" if sent_count > 0 else "failed"
        await conn.execute(
            """
            UPDATE blast_queue
            SET status = $2, sent_count = $3, completed_at = $4
            WHERE id = $1
            """,
            blast_id, final_status, sent_count, datetime.now(timezone.utc).isoformat(),
        )
        print(f"Buyer blast {blast_id}: {final_status} ({sent_count}/{len(recipients)} sent)")
    finally:
        await conn.close()


async def process_buyer_blast(blast_id: str):
    """
    Send the buyer blast emails for a queued blast.

    Runs as a FastAPI BackgroundTask after the response is sent. Async so
    BackgroundTasks executes it in the request event loop (no asyncio.run
    wrapper needed). Self-contained: opens its own DB connection.
    """
    database_url = os.getenv("DATABASE_URL")
    if not database_url:
        print(f"Buyer blast {blast_id}: DATABASE_URL not set — cannot process.")
        return
    await _process(blast_id, database_url)
