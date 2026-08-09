# backend/documenso/router.py

from datetime import datetime, timezone
from html import escape
import re
import uuid
from typing import Optional, Tuple
from fastapi import APIRouter, Depends, HTTPException, Request
from pydantic import BaseModel, model_validator
import asyncpg

from db.connection import get_db
from loi.generator import LOIGenerator
from resend.service import ResendService
from .service import DocumensoService

router = APIRouter(prefix="/api/documenso", tags=["documenso"])
documenso_svc = DocumensoService()
resend_svc = ResendService()

# Documenso placeholder token grammar ({{signature, r1}}, {{date, r2}}, ...).
# Used by the draft route as a defensive assertion: a draft render must be
# structurally incapable of leaking signature tokens into an agent's inbox (P4).
TOKEN_GRAMMAR_RE = re.compile(r"\{\{\s*(?:signature|date|text)\s*,\s*r\d+\s*\}\}")


class DraftOfferRequest(BaseModel):
    """Draft path payload — flat PDF compiled in RAM and emailed to the
    listing agent via Resend. Never touches Documenso."""
    prospect_or_lead_id: str
    dialer_source: Optional[str] = "prospects"  # "prospects" vs "agents"
    purchase_price: float
    earnest_money: float = 1000.0
    closing_days: int = 30
    # Isolated party fields (manual operator input is authoritative, P3)
    seller_name: Optional[str] = None
    seller_email: Optional[str] = None   # upserted onto the lead when present
    agent_name: Optional[str] = None
    agent_email: str                     # Resend delivery target (required)


class SendOfferRequest(BaseModel):
    """Official path payload — Documenso e-signature envelope for Buyer (r1),
    Seller (r2), and conditionally the Listing Agent (r3)."""
    prospect_or_lead_id: str
    dialer_source: Optional[str] = "prospects"  # parity with the draft model (D1)
    purchase_price: float
    earnest_money: float = 1000.0
    closing_days: int = 30
    # Isolated party fields
    seller_name: str
    seller_email: str
    agent_name: Optional[str] = None
    agent_email: Optional[str] = None
    require_agent_signature: bool = False

    @model_validator(mode="after")
    def _agent_fields_required_when_signature_requested(self):
        """Fail fast (HTTP 422) before any PDF or Documenso work occurs when
        the operator requires an agent signature but omitted agent identity."""
        if self.require_agent_signature:
            if not self.agent_name or not self.agent_name.strip():
                raise ValueError("agent_name is required when require_agent_signature is true")
            if not self.agent_email or not self.agent_email.strip():
                raise ValueError("agent_email is required when require_agent_signature is true")
        return self


async def _resolve_lead_and_parties(
    prospect_or_lead_id: str,
    dialer_source: Optional[str],
    seller_email: Optional[str],
    db: asyncpg.Connection,
) -> Tuple[str, dict, str]:
    """
    Shared lead-resolution block for both offer paths (P2: fork at the edge,
    share only the core). Semantics preserved from the original /draft-offer:

    - agents dialer: accept a lead id directly, or fall back to an agent id
      (reusing an existing lead match or creating an 'Offer Generated' lead).
    - prospects dialer: the id must be an existing lead.
    - `seller_email` is upserted onto the lead when provided.

    Returns (lead_id, lead_data, contract_type). When an agent record is
    involved, its name/email are stashed on lead_data as agent_name /
    agent_email fallbacks for the template context (manual input still wins).
    """
    entity_id = prospect_or_lead_id
    contract_type = "agent" if dialer_source == "agents" else "dts"
    lead_id = entity_id
    now_iso = datetime.now(timezone.utc).isoformat()
    agent = None

    # 1. AGENTS DIALER FLOW
    if dialer_source == "agents":
        # Check if entity_id is already a lead (passed via selectedPropertyId from the UI)
        lead = await db.fetchrow("SELECT * FROM leads WHERE id = $1", entity_id)
        if lead:
            lead_id = str(lead['id'])
            lead_data = dict(lead)
            agent = await db.fetchrow("SELECT * FROM agents WHERE id = $1", lead['agent_id'])
            if seller_email and not lead.get('owner_email'):
                await db.execute("UPDATE leads SET owner_email = $1 WHERE id = $2", seller_email, lead_id)
                lead_data['owner_email'] = seller_email
        else:
            # Fallback if entity_id was an agent ID directly
            agent = await db.fetchrow("SELECT * FROM agents WHERE id = $1", entity_id)
            if not agent:
                raise HTTPException(status_code=404, detail="Agent or lead record not found")

            existing_lead = await db.fetchrow(
                "SELECT * FROM leads WHERE owner_email = $1 OR owner_name = $2",
                seller_email, agent['full_name']
            )
            if existing_lead:
                lead_id = str(existing_lead['id'])
                lead_data = dict(existing_lead)
            else:
                new_lead_id = str(uuid.uuid4())
                inserted_lead = await db.fetchrow("""
                    INSERT INTO leads (id, owner_name, owner_phone, owner_email, address, kanban_stage, agent_id, created_at, updated_at)
                    VALUES ($1, $2, $3, $4, $5, 'Offer Generated', $6, $7, $7)
                    RETURNING id
                """, new_lead_id, agent['full_name'], agent['phone'], seller_email, agent.get('office_address') or 'On-Market Listing', entity_id, now_iso)

                lead_id = str(inserted_lead['id'])
                lead_data = dict(agent)
                lead_data['address'] = agent.get('office_address') or 'On-Market Listing'
                lead_data['owner_name'] = agent['full_name']

    # 2. PROSPECTS DIALER FLOW (DTS)
    else:
        lead = await db.fetchrow("SELECT * FROM leads WHERE id = $1", entity_id)
        if not lead:
            raise HTTPException(status_code=404, detail="Lead record not found")

        # Ensure seller_email is stored on the lead
        if seller_email:
            await db.execute("UPDATE leads SET owner_email = $1 WHERE id = $2", seller_email, entity_id)
            lead = await db.fetchrow("SELECT * FROM leads WHERE id = $1", entity_id)

        lead_data = dict(lead)

    # Agent-record fallbacks for the template context (manual input outranks
    # these at the generator layer, P3).
    if agent:
        lead_data.setdefault('agent_name', agent.get('full_name'))
        lead_data.setdefault('agent_email', agent.get('email'))

    return lead_id, lead_data, contract_type


@router.post("/draft-offer")
async def draft_offer(req: DraftOfferRequest, request: Request, db: asyncpg.Connection = Depends(get_db)):
    """
    Review-and-Trigger draft path: compile the Jinja HTML, render a flat PDF
    in RAM via WeasyPrint, and email it as a Resend attachment directly to the
    listing agent. This route never calls Documenso, never extracts placeholder
    positions, and never writes `documenso_document_id`.
    """
    generator = LOIGenerator()

    lead_id, lead_data, contract_type = await _resolve_lead_and_parties(
        req.prospect_or_lead_id, req.dialer_source, req.seller_email, db
    )

    # Draft render: token-free by construction (P4). require_agent_signature is
    # forced False regardless of any UI state — the draft never carries an r3.
    html_content = generator.generate_cash_loi(
        lead_id=lead_id,
        address=lead_data.get('address', 'Property Address'),
        purchase_price=req.purchase_price,
        earnest_money_deposit=req.earnest_money,
        closing_date=f"{req.closing_days} Days from Execution",
        due_diligence_days=10 if contract_type == "agent" else 30,
        lead_data=lead_data,
        contract_type=contract_type,
        seller_name=req.seller_name,
        agent_name=req.agent_name,
        require_agent_signature=False,
        is_draft=True,
    )

    # Defensive assertion: a draft render must contain zero placeholder tokens
    # before WeasyPrint ever sees it.
    leaked = TOKEN_GRAMMAR_RE.search(html_content)
    if leaked:
        raise HTTPException(
            status_code=500,
            detail=f"Draft render leaked signature placeholder token: {leaked.group(0)}"
        )

    # Convert HTML directly to PDF bytes in RAM (no disk storage)
    pdf_bytes = generator.generate_pdf_bytes(html_content)

    # Dispatch the raw PDF as a Resend email attachment to the agent only.
    now = datetime.now(timezone.utc)
    address = lead_data.get('address') or 'the subject property'
    address_slug = re.sub(r"[^A-Za-z0-9_-]+", "_", address).strip("_")[:60] or "Property"
    filename = f"Draft_Purchase_Agreement_{address_slug}_{now.strftime('%Y%m%d')}.pdf"
    agent_display = req.agent_name or lead_data.get('agent_name') or "Listing Agent"

    subject = f"DRAFT for Review: Purchase Agreement — {address} (${req.purchase_price:,.0f})"
    html_body = f"""
        <p>Hi {escape(agent_display)},</p>
        <p>Attached is a <b>DRAFT</b> Purchase and Sale Agreement for
        <b>{escape(address)}</b> at an offer price of
        <b>${req.purchase_price:,.0f}</b>.</p>
        <p><b>This draft is for your review only and is not for signature.</b>
        Please reply to this email with any corrections or questions. Once the
        terms are confirmed, we will dispatch the official e-signature envelope
        to all parties via Documenso.</p>
        <p>— Driven By Assets Acquisitions</p>
    """

    try:
        email_res = await resend_svc.send_draft_pdf(
            to_email=req.agent_email,
            subject=subject,
            html_body=html_body,
            pdf_bytes=pdf_bytes,
            filename=filename,
        )
    except RuntimeError as e:
        # 502-style surface: the upstream email provider failed. No Documenso
        # side effects exist on this path by construction.
        raise HTTPException(status_code=502, detail=str(e))

    # Persist a draft audit marker only — the kanban stage does not move and no
    # envelope state is written on this path.
    await db.execute("""
        UPDATE leads
        SET draft_sent_at = $1,
            updated_at = $1
        WHERE id = $2
    """, now.isoformat(), lead_id)

    return {
        "status": "success",
        "lead_id": lead_id,
        "draft_sent_to": req.agent_email,
        # True when the server has no Resend API key configured — the "send"
        # was log-only and no real email left the building. The UI must say so.
        "mock": bool(email_res.get("mock")),
        "contract_type": contract_type
    }


@router.post("/send-offer")
async def send_offer(req: SendOfferRequest, request: Request, db: asyncpg.Connection = Depends(get_db)):
    """
    Official signature path: render the token-bearing contract, extract
    placeholder positions, and dispatch the Documenso envelope with a dynamic
    recipient array (Buyer r1 + Seller r2, plus Agent r3 iff
    require_agent_signature). The model validator has already guaranteed agent
    identity is present when the flag is set.
    """
    generator = LOIGenerator()
    now_iso = datetime.now(timezone.utc).isoformat()

    lead_id, lead_data, contract_type = await _resolve_lead_and_parties(
        req.prospect_or_lead_id, req.dialer_source, req.seller_email, db
    )

    # Official render: tokens present; the r3 acknowledgement block renders iff
    # require_agent_signature is true (P1 — the flag passes through verbatim).
    html_content = generator.generate_cash_loi(
        lead_id=lead_id,
        address=lead_data.get('address', 'Property Address'),
        purchase_price=req.purchase_price,
        earnest_money_deposit=req.earnest_money,
        closing_date=f"{req.closing_days} Days from Execution",
        due_diligence_days=10 if contract_type == "agent" else 30,
        lead_data=lead_data,
        contract_type=contract_type,
        seller_name=req.seller_name,
        agent_name=req.agent_name,
        require_agent_signature=req.require_agent_signature,
        is_draft=False,
    )

    # Convert HTML directly to PDF bytes in RAM
    pdf_bytes = generator.generate_pdf_bytes(html_content)

    # Locate the placeholder tokens in the rendered PDF so Documenso fields
    # are placed exactly over them (the tokens are hidden in the document but
    # remain extractable from the PDF text layer).
    placeholder_positions = generator.extract_placeholder_positions(pdf_bytes)

    # Map the separated party variables explicitly — no overloaded recipient_*.
    # Agent data reaches Documenso only when the flag is set.
    documenso_res = await documenso_svc.send_contract_for_signature(
        pdf_bytes=pdf_bytes,
        lead_id=lead_id,
        seller_name=req.seller_name,
        seller_email=req.seller_email,
        agent_name=req.agent_name if req.require_agent_signature else None,
        agent_email=req.agent_email if req.require_agent_signature else None,
        require_agent_signature=req.require_agent_signature,
        placeholder_positions=placeholder_positions
    )
    document_id = documenso_res["document_id"]

    # Commit state, document tracking, and offer economics to database
    await db.execute("""
        UPDATE leads
        SET kanban_stage = 'Offer Generated',
            updated_at = $1,
            documenso_document_id = $2,
            offer_price = $3,
            offer_sent_at = $1
        WHERE id = $4
    """, now_iso, document_id, int(round(req.purchase_price * 100)), lead_id)

    return {
        "status": "success",
        "lead_id": lead_id,
        "document_id": document_id,
        # True when the server has no real Documenso API key — the envelope was
        # log-only and no real signature request email was dispatched.
        "mock": bool(documenso_res.get("mock")),
        "contract_type": contract_type
    }


@router.post("/webhook")
async def documenso_webhook(request: Request, db: asyncpg.Connection = Depends(get_db)):
    """
    Receives webhook events from Documenso (such as document completion)
    and updates the lead's kanban stage to 'Under Contract'.
    """
    try:
        body = await request.json()
    except Exception:
        return {"status": "ignored", "reason": "invalid json"}

    # Extract event type and data payload structure from Documenso webhook
    event_type = body.get("event") or body.get("type", "")
    payload = body.get("data") or body.get("payload") or body

    # Intercept document completion events
    if "completed" in str(event_type).lower() or payload.get("status") == "COMPLETED":
        doc_id = payload.get("id") or payload.get("documentId")

        if doc_id:
            now_iso = datetime.now(timezone.utc).isoformat()

            # Capture the current stage before transition for the audit trail
            lead_row = await db.fetchrow(
                "SELECT id, kanban_stage FROM leads WHERE documenso_document_id = $1",
                doc_id
            )

            # Update the lead kanban stage and contract signed timestamp
            await db.execute("""
                UPDATE leads
                SET kanban_stage = 'Under Contract',
                    contract_signed_at = $1,
                    updated_at = $1
                WHERE documenso_document_id = $2
            """, now_iso, doc_id)

            # Funnel audit trail (system-driven transition, no operator)
            if lead_row and lead_row["kanban_stage"] != "Under Contract":
                await db.execute("""
                    INSERT INTO lead_stage_history (id, lead_id, from_stage, to_stage, operator_id, changed_at)
                    VALUES ($1, $2, $3, 'Under Contract', NULL, $4)
                """, str(uuid.uuid4()), lead_row["id"], lead_row["kanban_stage"], now_iso)

    # Immediately acknowledge receipt with 200 OK to prevent timeout retries
    return {"status": "success"}
