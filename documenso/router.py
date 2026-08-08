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
    dialer_source: Optional[str] = "prospects" # "prospects" vs "agents"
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
    outputs_dir = getattr(request.app.state, 'outputs_dir', None)
    generator = LOIGenerator(output_dir=outputs_dir)
    entity_id = req.prospect_or_lead_id
    contract_type = "agent" if req.dialer_source == "agents" else "dts"
    lead_id = entity_id

    # 1. AGENTS DIALER FLOW
    if req.dialer_source == "agents":
        agent = await db.fetchrow("SELECT * FROM agents WHERE id = $1", entity_id)
        if not agent:
            raise HTTPException(status_code=404, detail="Agent record not found")
        
        # Check if lead exists for agent property, else promote agent entry to leads
        existing_lead = await db.fetchrow("SELECT * FROM leads WHERE agent_id = $1 OR owner_email = $2", entity_id, req.recipient_email)
        if existing_lead:
            lead_id = str(existing_lead['id'])
            lead_data = dict(existing_lead)
        else:
            inserted_lead = await db.fetchrow("""
                INSERT INTO leads (owner_name, owner_phone, owner_email, address, status, agent_id)
                VALUES ($1, $2, $3, $4, 'Offer Generated', $5)
                RETURNING id
            """, agent['full_name'], agent['phone'], req.recipient_email, agent.get('office_address', 'On-Market Listing'), entity_id)
            lead_id = str(inserted_lead['id'])
            lead_data = dict(agent)
            lead_data['address'] = agent.get('office_address', 'On-Market Listing')
            lead_data['owner_name'] = agent['full_name']

    # 2. PROSPECTS DIALER FLOW (DTS)
    else:
        prospect = await db.fetchrow("SELECT * FROM prospects WHERE id = $1", entity_id)
        if prospect:
            inserted_lead = await db.fetchrow("""
                INSERT INTO leads (owner_name, owner_phone, owner_email, address, status)
                VALUES ($1, $2, $3, $4, 'Offer Generated')
                RETURNING id
            """, prospect['owner_name'], prospect['phone'], req.recipient_email, prospect['address'])
            
            lead_id = str(inserted_lead['id'])
            await db.execute("DELETE FROM prospects WHERE id = $1", entity_id)
            lead = await db.fetchrow("SELECT * FROM leads WHERE id = $1", lead_id)
            lead_data = dict(lead)
        else:
            lead = await db.fetchrow("SELECT * FROM leads WHERE id = $1", lead_id)
            if not lead:
                raise HTTPException(status_code=404, detail="Record not found")
            lead_data = dict(lead)

    # Render contract
    contract_path = generator.generate_cash_loi(
        lead_id=lead_id,
        address=lead_data.get('address', 'Property Address'),
        purchase_price=req.purchase_price,
        earnest_money_deposit=req.earnest_money,
        closing_date="30 Days from Execution",
        due_diligence_days=10 if contract_type == "agent" else 30,
        lead_data=lead_data,
        contract_type=contract_type
    )

    await db.execute("""
        UPDATE leads 
        SET loi_pdf_path = $1, status = 'Offer Generated', updated_at = NOW()
        WHERE id = $2
    """, contract_path, lead_id)

    return {
        "status": "success",
        "lead_id": lead_id,
        "contract_path": contract_path,
        "contract_type": contract_type
    }

@router.post("/send-offer")
async def send_offer(req: SendOfferRequest, db: asyncpg.Connection = Depends(get_db)):
    lead = await db.fetchrow("SELECT * FROM leads WHERE id = $1", req.lead_id)
    if not lead or not lead['loi_pdf_path']:
        raise HTTPException(status_code=400, detail="Contract must be generated before sending.")

    result = await documenso_svc.send_contract_for_signature(
        file_path=lead['loi_pdf_path'],
        recipient_email=req.recipient_email,
        recipient_name=req.recipient_name or lead['owner_name'] or "Property Owner",
        lead_id=req.lead_id
    )

    await db.execute("""
        UPDATE leads 
        SET status = 'Offer Submitted', documenso_document_id = $1, updated_at = NOW()
        WHERE id = $2
    """, result['document_id'], req.lead_id)

    return {"status": "success", "lead_status": "Offer Submitted", "documenso_id": result['document_id']}