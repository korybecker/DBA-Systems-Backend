# backend/documenso/router.py

from fastapi import APIRouter, Depends, HTTPException, Request, Response, status
from pydantic import BaseModel
import asyncpg
from typing import Optional

from db.connection import get_db
from loi.generator import LOIGenerator
from .service import DocumensoService

router = APIRouter(prefix="/api/documenso", tags=["documenso"])
documenso_svc = DocumensoService()

class DraftOfferRequest(BaseModel):
    prospect_or_lead_id: str
    is_prospect: bool = False
    purchase_price: float
    recipient_email: str
    earnest_money: float = 1000.0
    closing_days: int = 30

class SendOfferRequest(BaseModel):
    lead_id: str
    recipient_email: str
    recipient_name: Optional[str] = "Property Owner"

# 1. GENERATE DRAFT CONTRACT (Upgrade Prospect -> Lead: Offer Generated)
@router.post("/draft-offer")
async def draft_offer(req: DraftOfferRequest, request: Request, db: asyncpg.Connection = Depends(get_db)):
    generator = LOIGenerator(output_dir=request.app.state.outputs_dir)
    lead_id = req.prospect_or_lead_id

    # If triggered on a Prospect, promote to Lead first
    if req.is_prospect:
        prospect = await db.fetchrow("SELECT * FROM prospects WHERE id = $1", lead_id)
        if not prospect:
            raise HTTPException(status_code=404, detail="Prospect not found")
        
        # Insert into leads table
        inserted_lead = await db.fetchrow("""
            INSERT INTO leads (owner_name, owner_phone, owner_email, address, status)
            VALUES ($1, $2, $3, $4, 'Offer Generated')
            RETURNING id
        """, prospect['owner_name'], prospect['phone'], req.recipient_email, prospect['address'])
        
        lead_id = str(inserted_lead['id'])
        # Clean up prospect record
        await db.execute("DELETE FROM prospects WHERE id = $1", req.prospect_or_lead_id)

    # Fetch lead details
    lead = await db.fetchrow("SELECT * FROM leads WHERE id = $1", lead_id)
    if not lead:
        raise HTTPException(status_code=404, detail="Lead not found")

    # Generate contract HTML/PDF locally
    contract_path = generator.generate_cash_loi(
        lead_id=lead_id,
        address=lead['address'],
        purchase_price=req.purchase_price,
        earnest_money_deposit=req.earnest_money,
        closing_date="30 Days from Mutual Execution",
        due_diligence_days=10,
        lead_data=dict(lead)
    )

    # Save generated path and ensure status is 'Offer Generated'
    await db.execute("""
        UPDATE leads 
        SET loi_pdf_path = $1, status = 'Offer Generated', updated_at = NOW()
        WHERE id = $2
    """, contract_path, lead_id)

    return {
        "status": "success",
        "lead_id": lead_id,
        "contract_path": contract_path,
        "lead_status": "Offer Generated"
    }

# 2. SEND OFFER (Upgrade Lead: Offer Submitted)
@router.post("/send-offer")
async def send_offer(req: SendOfferRequest, db: asyncpg.Connection = Depends(get_db)):
    lead = await db.fetchrow("SELECT * FROM leads WHERE id = $1", req.lead_id)
    if not lead or not lead['loi_pdf_path']:
        raise HTTPException(status_code=400, detail="Contract must be generated before sending.")

    # Send through Documenso API (or mock)
    result = await documenso_svc.send_contract_for_signature(
        file_path=lead['loi_pdf_path'],
        recipient_email=req.recipient_email,
        recipient_name=req.recipient_name or lead['owner_name'] or "Property Owner",
        lead_id=req.lead_id
    )

    # Upgrade status to 'Offer Submitted'
    await db.execute("""
        UPDATE leads 
        SET status = 'Offer Submitted', 
            documenso_document_id = $1, 
            updated_at = NOW()
        WHERE id = $2
    """, result['document_id'], req.lead_id)

    return {
        "status": "success",
        "lead_status": "Offer Submitted",
        "documenso_id": result['document_id']
    }

# 3. WEBHOOK FROM DOCUMENSO (Upgrade Lead: Under Contract)
@router.post("/webhook")
async def documenso_webhook(request: Request, db: asyncpg.Connection = Depends(get_db)):
    payload = await request.json()
    event_type = payload.get("event")  # e.g., "DOCUMENT_SIGNED" or "DOCUMENT_COMPLETED"
    doc_id = payload.get("data", {}).get("id") or payload.get("documentId")

    if event_type in ["DOCUMENT_SIGNED", "DOCUMENT_COMPLETED"] and doc_id:
        # Upgrade lead status to 'Under Contract'
        updated = await db.execute("""
            UPDATE leads 
            SET status = 'Under Contract', updated_at = NOW()
            WHERE documenso_document_id = $1
        """, doc_id)
        
        print(f"🎉 Webhook received! Lead with Documenso ID {doc_id} upgraded to Under Contract.")

    return Response(status_code=200)