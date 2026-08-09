# backend/documenso/router.py

from datetime import datetime, timezone
import uuid
from typing import Optional
from fastapi import APIRouter, Depends, HTTPException, Request, Response
from pydantic import BaseModel
import asyncpg

from db.connection import get_db
from loi.generator import LOIGenerator
from .service import DocumensoService

router = APIRouter(prefix="/api/documenso", tags=["documenso"])
documenso_svc = DocumensoService()

class DraftOfferRequest(BaseModel):
    prospect_or_lead_id: str
    dialer_source: Optional[str] = "prospects"  # "prospects" vs "agents"
    purchase_price: float
    recipient_email: str
    earnest_money: float = 1000.0
    closing_days: int = 30

class SendOfferRequest(BaseModel):
    lead_id: str
    recipient_email: str
    recipient_name: Optional[str] = "Property Owner"

@router.post("/draft-offer")
async def draft_offer(req: DraftOfferRequest, request: Request, db: asyncpg.Connection = Depends(get_db)):
    generator = LOIGenerator()
    entity_id = req.prospect_or_lead_id
    contract_type = "agent" if req.dialer_source == "agents" else "dts"
    lead_id = entity_id
    now_iso = datetime.now(timezone.utc).isoformat()

    # 1. AGENTS DIALER FLOW
    if req.dialer_source == "agents":
        # Check if entity_id is already a lead (passed via selectedPropertyId from the UI)
        lead = await db.fetchrow("SELECT * FROM leads WHERE id = $1", entity_id)
        if lead:
            lead_id = str(lead['id'])
            lead_data = dict(lead)
            agent = await db.fetchrow("SELECT * FROM agents WHERE id = $1", lead['agent_id'])
            if req.recipient_email and not lead.get('owner_email'):
                await db.execute("UPDATE leads SET owner_email = $1 WHERE id = $2", req.recipient_email, lead_id)
                lead_data['owner_email'] = req.recipient_email
        else:
            # Fallback if entity_id was an agent ID directly
            agent = await db.fetchrow("SELECT * FROM agents WHERE id = $1", entity_id)
            if not agent:
                raise HTTPException(status_code=404, detail="Agent or lead record not found")
            
            existing_lead = await db.fetchrow(
                "SELECT * FROM leads WHERE owner_email = $1 OR owner_name = $2", 
                req.recipient_email, agent['full_name']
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
                """, new_lead_id, agent['full_name'], agent['phone'], req.recipient_email, agent.get('office_address') or 'On-Market Listing', entity_id, now_iso)
                
                lead_id = str(inserted_lead['id'])
                lead_data = dict(agent)
                lead_data['address'] = agent.get('office_address') or 'On-Market Listing'
                lead_data['owner_name'] = agent['full_name']

    # 2. PROSPECTS DIALER FLOW (DTS)
    else:
        lead = await db.fetchrow("SELECT * FROM leads WHERE id = $1", entity_id)
        if not lead:
            raise HTTPException(status_code=404, detail="Lead record not found")
        
        # Ensure recipient_email is stored on the lead
        if req.recipient_email:
            await db.execute("UPDATE leads SET owner_email = $1 WHERE id = $2", req.recipient_email, entity_id)
            lead = await db.fetchrow("SELECT * FROM leads WHERE id = $1", entity_id)

        lead_data = dict(lead)

    # Generate in-memory HTML
    html_content = generator.generate_cash_loi(
        lead_id=lead_id,
        address=lead_data.get('address', 'Property Address'),
        purchase_price=req.purchase_price,
        earnest_money_deposit=req.earnest_money,
        closing_date="30 Days from Execution",
        due_diligence_days=10 if contract_type == "agent" else 30,
        lead_data=lead_data,
        contract_type=contract_type
    )

    # Convert HTML directly to PDF bytes in RAM
    pdf_bytes = generator.generate_pdf_bytes(html_content)

    # Locate the placeholder tokens in the rendered PDF so Documenso fields
    # are placed exactly over them (the tokens are hidden in the document but
    # remain extractable from the PDF text layer).
    placeholder_positions = generator.extract_placeholder_positions(pdf_bytes)

    # Dispatch to Documenso
    owner_name = lead_data.get('owner_name') or lead_data.get('full_name') or "Property Owner"
    documenso_res = await documenso_svc.send_contract_for_signature(
        pdf_bytes=pdf_bytes,
        recipient_email=req.recipient_email,
        recipient_name=owner_name,
        lead_id=lead_id,
        placeholder_positions=placeholder_positions
    )
    document_id = documenso_res["document_id"]

    # Commit state & document tracking to database
    await db.execute("""
        UPDATE leads 
        SET kanban_stage = 'Offer Generated', 
            updated_at = $1,
            documenso_document_id = $2
        WHERE id = $3
    """, now_iso, document_id, lead_id)

    # Return success without bloating network response with raw HTML
    return {
        "status": "success",
        "lead_id": lead_id,
        "document_id": document_id,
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
            
            # Update the lead kanban stage and contract signed timestamp
            await db.execute("""
                UPDATE leads 
                SET kanban_stage = 'Under Contract',
                    contract_signed_at = $1,
                    updated_at = $1
                WHERE documenso_document_id = $2
            """, now_iso, doc_id)

    # Immediately acknowledge receipt with 200 OK to prevent timeout retries
    return {"status": "success"}