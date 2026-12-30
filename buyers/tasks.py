"""
backend/buyers/tasks.py

In-app background task for the buyer blaster (FastAPI BackgroundTasks —
was previously a Celery task; no broker infrastructure required).

process_buyer_blast(blast_id):
- claims the blast row (pending -> in_progress, atomic conditional UPDATE so
  concurrent runs never double-send)
- refuses to send without an approved buyer-facing snapshot (legacy queued
  blasts are moved back to awaiting_approval for review)
- loads the snapshot recipients and dispatches the EXACT subject/body and
  approved attachments captured at approval time
- records per-recipient outcomes (sent/failed) and the final blast status

Buyer-facing content is deliberately separate from the acquisition contract:
the worker never reads the acquisition offer price and never auto-attaches the
original signed purchase agreement. Only attachments explicitly selected on the
approved buyer-facing distribution are fetched from R2 and emailed.

The task is async: BackgroundTasks executes async callables in the request
event loop after the response is sent. DB connections are opened per task
with statement_cache_size=0 (PgBouncer).
"""

from __future__ import annotations

import hashlib
import html
import json
import logging
import os
from datetime import datetime, timezone
from typing import Optional

import asyncpg

from buyers.schemas import (
    SALE_BASIS_ASSIGNABLE_CONTRACT,
    SALE_BASIS_OWNED_PROPERTY,
    effective_sale_disclosure,
)
from communications.eligibility import (
    CHANNEL_EMAIL,
    PURPOSE_PROMOTIONAL,
    CommunicationEligibilityService,
)
from core.address import parse_address_parts
from core.storage import R2Storage, KeyNotFoundError
from resend.service import ResendService

logger = logging.getLogger(__name__)


def _resend() -> ResendService:
    return ResendService()


def _storage() -> R2Storage:
    return R2Storage()


def format_cents_display(cents: Optional[int]) -> Optional[str]:
    """Format integer cents as a human dollar string (``$160,000``)."""
    if cents is None:
        return None
    if cents % 100 == 0:
        return f"${cents // 100:,.0f}"
    return f"${cents / 100:,.2f}"


def build_distribution_snapshot(
    distribution: Optional[dict],
    addresses: list[str],
    approved_documents: Optional[list[dict]] = None,
    distribution_version: Optional[int] = None,
) -> dict:
    """
    Capture the immutable buyer-facing terms that drive an email preview,
    approval hash, and dispatched content.

    Monetary values stay in integer cents. Missing values stay NULL — the
    acquisition offer price is NEVER copied in as a fallback.
    """
    dist = distribution or {}
    sale_basis = dist.get("sale_basis") or SALE_BASIS_ASSIGNABLE_CONTRACT
    if sale_basis not in (SALE_BASIS_ASSIGNABLE_CONTRACT, SALE_BASIS_OWNED_PROPERTY):
        sale_basis = SALE_BASIS_ASSIGNABLE_CONTRACT
    disclosure_text = dist.get("disclosure_text")
    snapshot = {
        "distribution_id": dist.get("id"),
        "distribution_version": int(
            distribution_version
            if distribution_version is not None
            else (dist.get("version") or 1)
        ),
        "contract_document_id": dist.get("contract_document_id"),
        "contract_key": dist.get("contract_key"),
        "lead_ids": list(dist.get("lead_ids") or []),
        "addresses": [addr for addr in addresses if addr],
        "buyer_asking_price_cents": dist.get("buyer_asking_price_cents"),
        "property_description": dist.get("property_description"),
        "estimated_arv_cents": dist.get("estimated_arv_cents"),
        "estimated_renovation_cents": dist.get("estimated_renovation_cents"),
        "buyer_earnest_money_cents": dist.get("buyer_earnest_money_cents"),
        "closing_deadline": dist.get("closing_deadline"),
        "property_information": dist.get("property_information"),
        "additional_terms": dist.get("additional_terms"),
        "sale_basis": sale_basis,
        "disclosure_text": disclosure_text,
        "effective_disclosure": effective_sale_disclosure(sale_basis, disclosure_text),
        "attachments": [
            {
                "document_id": doc.get("document_id"),
                "title": doc.get("title"),
                "filename": doc.get("filename") or "document.pdf",
                "storage_key": doc.get("storage_key"),
                "is_sensitive": bool(doc.get("is_sensitive")),
            }
            for doc in (approved_documents or [])
            if doc.get("storage_key")
        ],
    }
    return snapshot


def _as_dollar_row(label: str, cents: Optional[int]) -> str:
    """Render one optional money row; skip when unset."""
    display = format_cents_display(cents)
    if not display:
        return ""
    return (
        f'<tr style="background: #f5f5f5;"><td><strong>{html.escape(label)}</strong></td>'
        f'<td>{html.escape(display)}</td></tr>'
    )


def _as_text_row(label: str, value: Optional[str], shade: bool = False) -> str:
    """Render one optional text row (multi-line preserved); skip when blank."""
    if value is None:
        return ""
    cleaned = str(value).strip()
    if not cleaned:
        return ""
    bg = ' style="background: #f5f5f5;"' if shade else ""
    safe = html.escape(cleaned).replace("\n", "<br>")
    return f'<tr{bg}><td><strong>{html.escape(label)}</strong></td><td>{safe}</td></tr>'


def render_blast_email(snapshot: dict) -> tuple[str, str]:
    """
    Build the (subject, html_body) buyer-blast email from an approved
    distribution snapshot.

    Every interpolated value is HTML-escaped — addresses/descriptions are
    external input (ASVS V5). The asking price is the explicitly approved
    buyer-facing price; acquisition price and signed-contract references are
    intentionally absent. Joint-property distributions list every covered
    address once under the single combined asking price.
    """
    addresses = [str(a).strip() for a in (snapshot.get("addresses") or []) if str(a).strip()]
    primary_address = addresses[0] if addresses else "Property"
    _street, city, state, _zip = parse_address_parts(primary_address)
    market = f"{city}, {state}" if city and state else "your market"

    price_cents = snapshot.get("buyer_asking_price_cents")
    price_display = format_cents_display(price_cents) or "Asking price not set"
    subject = f"New Deal Under Contract in {market} — {price_display}"

    if len(addresses) > 1:
        address_html = "<br>".join(html.escape(a) for a in addresses)
    else:
        address_html = html.escape(addresses[0]) if addresses else "Property"

    rows = [
        f'<tr style="background: #f5f5f5;"><td><strong>{"Addresses" if len(addresses) > 1 else "Address"}</strong></td><td>{address_html}</td></tr>',
        f'<tr><td><strong>Market</strong></td><td>{html.escape(market)}</td></tr>',
        f'<tr style="background: #f5f5f5;"><td><strong>Buyer-Facing Asking Price</strong></td>'
        f'<td style="font-weight: bold; color: #1a6d1a;">{html.escape(price_display)}</td></tr>',
    ]
    optional_rows = [
        _as_text_row("Property Description", snapshot.get("property_description")),
        _as_dollar_row("Estimated After-Repair Value", snapshot.get("estimated_arv_cents")),
        _as_dollar_row("Estimated Renovation Cost", snapshot.get("estimated_renovation_cents")),
        _as_dollar_row("Buyer Earnest Money", snapshot.get("buyer_earnest_money_cents")),
        _as_text_row("Closing Deadline", snapshot.get("closing_deadline"), shade=True),
        _as_text_row("Property Information", snapshot.get("property_information")),
        _as_text_row("Additional Buyer-Facing Terms", snapshot.get("additional_terms"), shade=True),
    ]
    rows.extend(row for row in optional_rows if row)

    disclosure = snapshot.get("effective_disclosure") or effective_sale_disclosure(
        snapshot.get("sale_basis"), snapshot.get("disclosure_text")
    )
    attachments = snapshot.get("attachments") or []
    attachment_note = (
        "<p>Additional buyer-facing documents approved for this opportunity are attached.</p>"
        if attachments else ""
    )

    html_body = f"""\
<html>
<head><meta charset="utf-8"></head>
<body style="font-family: Arial, sans-serif; color: #333; line-height: 1.6;">
  <h2 style="color: #1a6d1a;">New Deal Under Contract</h2>
  <p>A property in <strong>{html.escape(market)}</strong> has just gone under contract.</p>

  <table cellpadding="8" style="border-collapse: collapse; border: 1px solid #ddd; width: 100%; max-width: 560px;">
    {''.join(rows)}
  </table>

  <p style="margin-top: 16px; font-size: 12px; color: #666;">{html.escape(disclosure)}</p>
  {attachment_note}
  <p style="margin-top: 16px;">If you're interested in this opportunity, please reach out as soon as possible — opportunities like this move quickly.</p>
  <p style="color: #888; font-size: 12px; margin-top: 24px;">Driven By Assets Acquisitions</p>
</body>
</html>"""
    return subject, html_body


def compute_preview_hash(subject: str, html_body: str, snapshot: dict) -> str:
    """Deterministic hash of the approved content (terms + rendered email)."""
    payload = {
        "subject": subject,
        "html_body": html_body,
        "snapshot": snapshot,
    }
    canonical = json.dumps(payload, sort_keys=True, separators=(",", ":"), default=str)
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


async def _process(blast_id: str, database_url: Optional[str] = None, conn=None) -> None:
    """
    Async body of the task: claim, validate approved snapshot, fetch only
    explicitly approved attachments, send snapshot content, record outcome.

    `conn` is an optional connection injection for tests; production callers
    omit it and the function opens its own PgBouncer-safe connection.
    """
    owns_conn = conn is None
    if conn is None:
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
            """
            SELECT id, lead_id, organization_id, subject, html_body,
                   snapshot_json, attachments_json, buyer_asking_price_cents,
                   approved_by, approved_at
            FROM blast_queue WHERE id = $1
            """,
            blast_id,
        )
        if blast is None:
            return

        snapshot_raw = blast.get("snapshot_json") if isinstance(blast, dict) else blast["snapshot_json"]
        subject = blast.get("subject") if isinstance(blast, dict) else blast["subject"]
        html_body = blast.get("html_body") if isinstance(blast, dict) else blast["html_body"]

        # Legacy / unapproved blasts must never fall back to acquisition terms
        # or the signed contract PDF: send them back for explicit review.
        if not snapshot_raw or not subject or not html_body:
            await conn.execute(
                """
                UPDATE blast_queue
                SET status = 'awaiting_approval', started_at = NULL,
                    error = 'Buyer-facing terms must be reviewed and approved before sending'
                WHERE id = $1
                """,
                blast_id,
            )
            logger.warning(
                "Buyer blast %s: missing approved snapshot — returned to review",
                blast_id,
            )
            return

        try:
            snapshot = json.loads(snapshot_raw)
        except Exception:
            snapshot = {}

        lead = await conn.fetchrow(
            "SELECT id, address, organization_id FROM leads WHERE id = $1",
            blast["lead_id"],
        )
        lead_row = dict(lead) if lead else {
            "address": None, "organization_id": blast.get("organization_id") if isinstance(blast, dict) else blast["organization_id"],
        }

        recipients = await conn.fetch(
            """
            SELECT r.id, r.buyer_id, r.email,
                   b.full_name AS buyer_full_name,
                   b.organization_id AS buyer_organization_id,
                   b.do_not_contact AS buyer_do_not_contact,
                   COALESCE(b.email_subscribed, 1) AS buyer_email_subscribed,
                   b.deleted_at AS buyer_deleted_at
            FROM blast_recipients r
            LEFT JOIN buyers b ON b.id = r.buyer_id
            WHERE r.blast_id = $1
            """,
            blast_id,
        )
        blast_org = blast.get("organization_id") if isinstance(blast, dict) else blast["organization_id"]

        # ── Phase 5D.3 dispatch integrity revalidation ─────────────────────
        # Revalidate readiness, approval context, and live approval authority
        # immediately before any external dispatch. Material changes since
        # approval block dispatch and return the blast for explicit review.
        from core.feature_flags import phase5d_enabled
        if phase5d_enabled():
            from core.training import is_training_restricted
            from deal_workflow.readiness import (
                approval_context_hash,
                evaluate_marketing_readiness,
            )
            readiness = await evaluate_marketing_readiness(
                conn,
                blast_org,
                blast["lead_id"],
                recipient_count=len(recipients),
            )
            recipient_emails = [
                r.get("email") for r in recipients if r.get("email")
            ]
            stored_ctx = snapshot.get("approval_context")
            invalid_reason: Optional[str] = None
            if not readiness.get("ready"):
                invalid_reason = "; ".join(
                    b.get("message") or b.get("code")
                    for b in readiness.get("blockers", [])
                ) or "Phase 5D buyer-marketing readiness is no longer satisfied."
            elif not isinstance(stored_ctx, dict) or not stored_ctx.get("hash"):
                invalid_reason = "Approval predates current Phase 5D validation; review before sending."
            else:
                current_hash = approval_context_hash(readiness, recipient_emails)
                if current_hash != stored_ctx.get("hash"):
                    invalid_reason = (
                        "Material deal, pricing, document, recipient, or authorization "
                        "changes invalidated the approved marketing snapshot."
                    )
            if invalid_reason is None:
                approver_id = stored_ctx.get("approved_by") or (
                    blast.get("approved_by") if isinstance(blast, dict) else blast["approved_by"]
                )
                approver = await conn.fetchrow(
                    """
                    SELECT id, role, organization_id, is_active,
                           can_approve_buyer_marketing,
                           training_required, training_qualified_at,
                           training_requalification_required
                    FROM operators WHERE id = $1
                    """,
                    approver_id,
                ) if approver_id else None
                if approver is None or not approver.get("is_active"):
                    invalid_reason = "The approving operator is no longer active."
                elif approver.get("role") != "admin":
                    # Canonical deal-scoped revalidation immediately before
                    # provider work: org, active, training, live capability,
                    # current dispositions ownership/collaboration/manager scope.
                    from deal_workflow.marketing_access import (
                        MarketingAccessError,
                        resolve_marketing_access,
                    )
                    approver_user = {
                        "role": approver.get("role"),
                        "operator_id": approver.get("id"),
                        "organization_id": approver.get("organization_id"),
                    }
                    try:
                        access = await resolve_marketing_access(
                            conn,
                            lead_id=blast["lead_id"],
                            organization_id=blast_org,
                            current_user=approver_user,
                        )
                    except MarketingAccessError as exc:
                        invalid_reason = str(exc)
                    else:
                        if not access.get("can_approve"):
                            invalid_reason = "Buyer marketing approval authority for this deal was revoked."
            if invalid_reason:
                await conn.execute(
                    """
                    UPDATE blast_queue
                    SET status = 'awaiting_approval', subject = NULL, html_body = NULL,
                        snapshot_json = NULL, attachments_json = NULL,
                        buyer_asking_price_cents = NULL, preview_hash = NULL,
                        approved_by = NULL, approved_at = NULL, started_at = NULL,
                        error = $2
                    WHERE id = $1
                    """,
                    blast_id,
                    f"Approval invalidated before dispatch — {invalid_reason}",
                )
                logger.warning(
                    "Buyer blast %s: blocked stale dispatch — %s",
                    blast_id, invalid_reason,
                )
                return

        # ── Fetch ONLY explicitly approved buyer-facing attachments ────────
        # The approved content must dispatch exactly: if any approved
        # attachment cannot be loaded, fail the blast before sending rather
        # than silently delivering an email without an approved document.
        attachments: list[dict] | None = None
        attachment_refs = snapshot.get("attachments") or []
        if attachment_refs:
            storage = _storage()
            built: list[dict] = []
            attachment_error: Optional[str] = None
            for ref in attachment_refs:
                storage_key = (ref or {}).get("storage_key")
                filename = (ref or {}).get("filename") or "document.pdf"
                if not storage_key:
                    attachment_error = f"Approved attachment reference is incomplete: {filename}"
                    break
                try:
                    data = await storage.get_object(storage_key)
                    built.append(ResendService.attachment(filename, data))
                except KeyNotFoundError:
                    attachment_error = f"Approved attachment is unavailable: {filename}"
                    break
                except Exception as exc:
                    logger.error(
                        "Buyer blast %s: failed to fetch approved attachment: %s",
                        blast_id, type(exc).__name__,
                    )
                    attachment_error = f"Approved attachment could not be loaded: {filename}"
                    break
            if attachment_error:
                await conn.execute(
                    """
                    UPDATE blast_queue
                    SET status = 'failed', completed_at = $2, error = $3
                    WHERE id = $1
                    """,
                    blast_id, datetime.now(timezone.utc).isoformat(), attachment_error,
                )
                logger.error("Buyer blast %s: %s", blast_id, attachment_error)
                return
            if built:
                attachments = built

        resend = _resend()
        eligibility = CommunicationEligibilityService(conn)
        sent_count = 0
        failed_count = 0
        suppressed_count = 0
        for idx, recipient in enumerate(recipients):
            buyer_id = recipient.get("buyer_id")
            entity = {
                "id": buyer_id,
                "organization_id": recipient.get("buyer_organization_id"),
                "do_not_contact": recipient.get("buyer_do_not_contact"),
                "email_subscribed": recipient.get("buyer_email_subscribed"),
                "deleted_at": recipient.get("buyer_deleted_at") or (
                    "deleted" if not buyer_id else None
                ),
                "email": recipient.get("email"),
            }
            # Re-evaluate eligibility immediately before dispatch: a buyer who
            # unsubscribed or was suppressed after queueing/approval must be
            # excluded from the actual send and reported as suppressed rather
            # than a successful delivery or provider failure.
            decision = await eligibility.evaluate(
                channel=CHANNEL_EMAIL,
                purpose=PURPOSE_PROMOTIONAL,
                organization_id=blast_org,
                entity_type="buyer",
                entity_id=buyer_id,
                email=recipient.get("email"),
                entity=entity,
                campaign={
                    "organization_id": blast_org,
                    "allowed_entity_types": ["buyer"],
                },
            )
            if not decision.eligible:
                suppressed_count += 1
                await conn.execute(
                    """
                    UPDATE blast_recipients
                       SET status = 'suppressed', suppressed_at = $2,
                           suppressed_reason = $3, suppressed_source = $4,
                           error = $5
                     WHERE id = $1
                    """,
                    recipient["id"],
                    now,
                    decision.suppression_reason or decision.reason,
                    decision.source,
                    decision.reason,
                )
                continue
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
                failed_count += 1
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

        if sent_count > 0 or (suppressed_count > 0 and failed_count == 0):
            final_status = "completed"
        else:
            final_status = "failed"
        await conn.execute(
            """
            UPDATE blast_queue
            SET status = $2, sent_count = $3, failed_count = $4,
                suppressed_count = $5, completed_at = $6
            WHERE id = $1
            """,
            blast_id, final_status, sent_count, failed_count, suppressed_count,
            datetime.now(timezone.utc).isoformat(),
        )
        logger.info(
            "Buyer blast %s: %s (%d/%d sent, %d suppressed)",
            blast_id, final_status, sent_count, len(recipients), suppressed_count,
        )

        # In-app notifications (best-effort — NotificationService.emit never
        # raises, so a notification failure can never fail the task):
        # - completed: optional tier, buyers were actually emailed.
        # - failed with queued recipients: mandatory tier, the sends failed.
        # - failed with zero recipients: already alerted at enqueue time
        #   (blast.zero_recipients), so no duplicate here.
        address = lead_row.get("address") or (
            (snapshot.get("addresses") or [None])[0]
        ) or "the property"
        try:
            from notifications.service import NotificationService

            notifier = NotificationService(conn)
            if final_status == "completed":
                if sent_count > 0:
                    title = f"Buyer blast sent ({sent_count} buyers)"
                    body = (
                        f"The buyer-facing deal for {address} was emailed to "
                        f"{sent_count} buyer(s)."
                    )
                    if suppressed_count:
                        body += f" {suppressed_count} recipient(s) were suppressed."
                else:
                    title = "Buyer blast completed — all recipients suppressed"
                    body = (
                        f"No eligible buyers remained for {address}; "
                        f"{suppressed_count} recipient(s) were suppressed before dispatch."
                    )
                await notifier.emit(
                    event_type="blast.completed",
                    organization_id=lead_row.get("organization_id"),
                    title=title,
                    body=body,
                    entity_type="lead",
                    entity_id=blast["lead_id"],
                    link="/buyers",
                )
            elif len(recipients) > 0:
                await notifier.emit(
                    event_type="blast.failed",
                    organization_id=lead_row.get("organization_id"),
                    title="Buyer blast failed",
                    body=f"The buyer blast emails for {address} could not be delivered.",
                    entity_type="lead",
                    entity_id=blast["lead_id"],
                    link="/buyers",
                )
        except Exception:
            logger.exception(
                "Blast outcome notification emit failed for blast %s (best-effort)",
                blast_id,
            )
    finally:
        if owns_conn:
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
