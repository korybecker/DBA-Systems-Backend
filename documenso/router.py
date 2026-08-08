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
        agent = await db.fetchrow("SELECT * FROM agents WHERE id = $1", entity_id)
        if not agent:
            raise HTTPException(status_code=404, detail="Agent record not found")
        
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
        prospect = await db.fetchrow("SELECT * FROM prospects WHERE id = $1", entity_id)
        if prospect:
            new_lead_id = str(uuid.uuid4())
            inserted_lead = await db.fetchrow("""
                INSERT INTO leads (id, owner_name, owner_phone, owner_email, address, kanban_stage, created_at, updated_at)
                VALUES ($1, $2, $3, $4, $5, 'Offer Generated', $6, $6)
                RETURNING id
            """, new_lead_id, prospect['owner_name'], prospect['phone'], req.recipient_email, prospect['address'], now_iso)
            
            lead_id = str(inserted_lead['id'])
            await db.execute("DELETE FROM prospects WHERE id = $1", entity_id)
            lead = await db.fetchrow("SELECT * FROM leads WHERE id = $1", lead_id)
            lead_data = dict(lead)
        else:
            lead = await db.fetchrow("SELECT * FROM leads WHERE id = $1", lead_id)
            if not lead:
                raise HTTPException(status_code=404, detail="Record not found")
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

    await db.execute("""
        UPDATE leads 
        SET kanban_stage = 'Offer Generated', updated_at = $1
        WHERE id = $2
    """, now_iso, lead_id)

    return {
        "status": "success",
        "lead_id": lead_id,
        "html_content": html_content,
        "contract_type": contract_type
    }