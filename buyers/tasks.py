"""
backend/buyers/tasks.py

In-app background task for the buyer blaster (FastAPI BackgroundTasks —
was previously a Celery task; no broker infrastructure required).

process_buyer_blast(blast_id):
- claims the blast row (pending -> in_progress, atomic conditional UPDATE so
  concurrent runs never double-send)
- loads the snapshot recipients, sends each a blast email via ResendService
  with the signed contract PDF attached (fetched from R2 storage via the
  lead's archived document)
- records per-recipient outcomes (sent/failed) and the final blast status

The task is async: BackgroundTasks executes async callables in the request
event loop after the response is sent. DB connections are opened per task
with statement_cache_size=0 (PgBouncer).
"""

from __future__ import annotations

import base64
import html
import json
import logging
import os
from datetime import datetime, timezone

import asyncpg

from core.storage import R2Storage, KeyNotFoundError
from resend.service import ResendService

logger = logging.getLogger(__name__)


def _resend() -> ResendService:
    return ResendService()


def _build_blast_email(lead: dict, contract_payload: dict | None = None) -> tuple[str, str]:
    """
    Build the (subject, html_body) buyer-blast email for an Under Contract
    lead. Every interpolated value is HTML-escaped — addresses are free-text
    external input (ASVS V5).

    The email includes all relevant deal terms so buyers can make an informed
    decision without extra steps: address, market, purchase price, offer type,
    and the full signed contract PDF is attached to every email.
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

    offer_price_cents = lead.get("offer_price")
    if offer_price_cents is not None and offer_price_cents > 0:
        price_display = f"${offer_price_cents / 100:,.0f}"
    elif contract_payload and contract_payload.get("purchase_price"):
        price_display = f"${contract_payload['purchase_price']:,.0f}"
    else:
        price_display = "TBD"

    earnest_money = None
    closing_days = None
    if contract_payload:
        if contract_payload.get("earnest_money"):
            earnest_money = f"${contract_payload['earnest_money']:,.0f}"
        if contract_payload.get("closing_days"):
            closing_days = str(contract_payload["closing_days"])

    subject = f"New Deal Under Contract in {market} — {price_display}"

    html_body = f"""\
<html>
<head><meta charset="utf-8"></head>
<body style="font-family: Arial, sans-serif; color: #333; line-height: 1.6;">
  <h2 style="color: #1a6d1a;">New Deal Under Contract</h2>
  <p>A property in <strong>{html.escape(market)}</strong> has just gone under contract.
     The signed Purchase and Sale Agreement is attached to this email.</p>

  <table cellpadding="8" style="border-collapse: collapse; border: 1px solid #ddd; width: 100%; max-width: 500px;">
    <tr style="background: #f5f5f5;"><td><strong>Address</strong></td><td>{html.escape(address)}</td></tr>
    <tr><td><strong>Market</strong></td><td>{html.escape(market)}</td></tr>
    <tr style="background: #f5f5f5;"><td><strong>Purchase Price</strong></td><td style="font-weight: bold; color: #1a6d1a;">{html.escape(price_display)}</td></tr>
    <tr><td><strong>Terms</strong></td><td>{html.escape(offer_type)}</td></tr>"""

    if earnest_money:
        html_body += f'\n    <tr style="background: #f5f5f5;"><td><strong>Earnest Money</strong></td><td>{html.escape(earnest_money)}</td></tr>'
    if closing_days:
        html_body += f'\n    <tr><td><strong>Closing</strong></td><td>{html.escape(closing_days)} days from execution</td></tr>'

    html_body += f"""
  </table>

  <p style="margin-top: 16px;">The signed Purchase and Sale Agreement is attached as a PDF.
     If you're interested in this deal, please reach out as soon as possible — opportunities like this move quickly.</p>
  <p style="color: #888; font-size: 12px; margin-top: 24px;">Driven By Assets Acquisitions</p>
</body>
</html>"""
    return subject, html_body


async def _process(blast_id: str, database_url: str) -> None:
    """Async body of the task: claim, load, fetch signed contract PDF, send, record."""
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
            """
            SELECT id, address, offer_type, offer_price, organization_id
            FROM leads WHERE id = $1
            """,
            blast["lead_id"],
        )
        lead_row = dict(lead) if lead else {
            "address": None, "offer_type": None, "offer_price": None,
            "organization_id": None,
        }

        # ── Fetch the signed contract PDF from R2 ──────────────────────────
        pdf_bytes: bytes | None = None
        pdf_filename: str = "Purchase_Agreement.pdf"
        contract_payload: dict | None = None

        if lead and lead.get("organization_id"):
            doc_row = await conn.fetchrow(
                """
                SELECT pdf_storage_key, title, payload_json, template_key
                FROM documents
                WHERE lead_id = $1
                  AND status = 'completed'
                  AND kind = 'envelope'
                  AND pdf_storage_key IS NOT NULL
                  AND deleted_at IS NULL
                ORDER BY completed_at DESC NULLS LAST
                LIMIT 1
                """,
                blast["lead_id"],
            )
            if doc_row and doc_row["pdf_storage_key"]:
                try:
                    storage = R2Storage()
                    pdf_bytes = await storage.get_object(doc_row["pdf_storage_key"])
                    if doc_row["title"]:
                        safe_title = doc_row["title"].replace("/", "_").replace("\\", "_")
                        pdf_filename = f"{safe_title}.pdf"
                    if doc_row["payload_json"]:
                        try:
                            contract_payload = json.loads(doc_row["payload_json"])
                        except Exception:
                            pass
                except KeyNotFoundError:
                    logger.warning(
                        "Buyer blast %s: archived PDF not found for lead %s at key %s",
                        blast_id, blast["lead_id"], doc_row["pdf_storage_key"],
                    )
                except Exception as exc:
                    logger.error(
                        "Buyer blast %s: failed to fetch PDF for lead %s: %s",
                        blast_id, blast["lead_id"], exc,
                    )

        recipients = await conn.fetch(
            """
            SELECT r.id, r.buyer_id, r.email
            FROM blast_recipients r
            JOIN buyers b ON b.id = r.buyer_id
            WHERE r.blast_id = $1 AND b.deleted_at IS NULL
            """,
            blast_id,
        )

        subject, html_body = _build_blast_email(lead_row, contract_payload)
        resend = _resend()

        attachments: list[dict] | None = None
        if pdf_bytes:
            attachments = [{
                "filename": pdf_filename,
                "content": base64.b64encode(pdf_bytes).decode("ascii"),
            }]

        sent_count = 0
        for idx, recipient in enumerate(recipients):
            try:
                await resend.send_html(
                    to_email=recipient["email"],
                    subject=subject,
                    html_body=html_body,
                    from_email="deals@drivenbyassets.com",
                    reply_to="deals@drivenbyassets.com",
                    attachments=attachments,
                )
                sent_count += 1
                await conn.execute(
                    "UPDATE blast_recipients SET status = 'sent', sent_at = $2 WHERE id = $1",
                    recipient["id"], now,
                )
            except Exception as e:
                # PII: never log the recipient email — blast id + index suffice.
                logger.warning(
                    "Buyer blast %s: send failed for recipient #%d: %s",
                    blast_id, idx, type(e).__name__,
                )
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
            except Exception:
                logger.exception(
                    "Buyer blast %s: failed to advance lead stage (best-effort)",
                    blast_id,
                )

        final_status = "completed" if sent_count > 0 else "failed"
        await conn.execute(
            """
            UPDATE blast_queue
            SET status = $2, sent_count = $3, completed_at = $4
            WHERE id = $1
            """,
            blast_id, final_status, sent_count, datetime.now(timezone.utc).isoformat(),
        )
        logger.info(
            "Buyer blast %s: %s (%d/%d sent)",
            blast_id, final_status, sent_count, len(recipients),
        )

        # In-app notifications (best-effort — NotificationService.emit never
        # raises, so a notification failure can never fail the task):
        # - completed: optional tier, buyers were actually emailed.
        # - failed with queued recipients: mandatory tier, the sends failed.
        # - failed with zero recipients: already alerted at enqueue time
        #   (blast.zero_recipients), so no duplicate here.
        address = lead_row.get("address") or "the property"
        try:
            from notifications.service import NotificationService

            notifier = NotificationService(conn)
            if final_status == "completed":
                await notifier.emit(
                    event_type="blast.completed",
                    organization_id=lead_row.get("organization_id"),
                    title=f"Buyer blast sent ({sent_count} buyers)",
                    body=f"The contract for {address} was emailed to {sent_count} buyer(s).",
                    entity_type="lead",
                    entity_id=blast["lead_id"],
                    link="/admin/buyers",
                )
            elif len(recipients) > 0:
                await notifier.emit(
                    event_type="blast.failed",
                    organization_id=lead_row.get("organization_id"),
                    title="Buyer blast failed",
                    body=f"The buyer blast emails for {address} could not be delivered.",
                    entity_type="lead",
                    entity_id=blast["lead_id"],
                    link="/admin/buyers",
                )
        except Exception:
            logger.exception(
                "Blast outcome notification emit failed for blast %s (best-effort)",
                blast_id,
            )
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
        logger.warning(
            "Buyer blast %s: DATABASE_URL not set — cannot process.", blast_id
        )
        return
    await _process(blast_id, database_url)
