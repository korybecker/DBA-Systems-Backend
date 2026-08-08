# backend/twilio/router.py

import os
from fastapi import APIRouter, Depends, HTTPException, Request, Response
from pydantic import BaseModel
from .service import TwilioService
from .tasks import process_sms_batch
from leads.router import get_current_user
from db.connection import get_db
import asyncpg

router = APIRouter(prefix="/api/twilio", tags=["twilio"])
twilio_svc = TwilioService()

class SMSBatchRequest(BaseModel):
    template: str
    leads: list[dict] # Contains lead_id, phone, first_name

@router.get("/token")
async def get_voice_token(current_user: dict = Depends(get_current_user)):
    """Provides the WebRTC token for the Preact frontend."""
    try:
        # Fallback to username/sub if 'id' key is not in current_user dict
        identity = str(
            current_user.get("sub") or 
            current_user.get("username") or 
            current_user.get("id") or 
            "admin"
        )
        
        token = twilio_svc.generate_voice_token(identity=identity)
        return {"token": token}
    except Exception as e:
        print(f"Twilio Token Generation Error: {str(e)}")
        raise HTTPException(
            status_code=500, 
            detail=f"Failed to generate Twilio token: {str(e)}"
        )

@router.post("/sms/batch")
async def queue_sms_batch(req: SMSBatchRequest, current_user: dict = Depends(get_current_user)):
    """Queues a bulk SMS payload to Celery without blocking the HTTP response."""
    # Dispatch to Celery background worker
    process_sms_batch.delay(req.leads, req.template)
    return {"status": "queued", "count": len(req.leads)}

@router.post("/webhooks/sms")
async def inbound_sms_webhook(request: Request, db: asyncpg.Connection = Depends(get_db)):
    """
    Twilio posts here when a lead texts back.
    Automatically handles Opt-Outs (Rule 4).
    """
    form_data = await request.form()
    from_number = form_data.get("From")
    body = form_data.get("Body", "").strip().upper()
    
    opt_out_keywords = {"STOP", "UNSUBSCRIBE", "CANCEL", "END", "QUIT"}
    
    if body in opt_out_keywords:
        # Update the database to permanently flag this lead
        await db.execute(
            "UPDATE leads SET do_not_contact = 1 WHERE owner_phone = $1",
            from_number
        )
        print(f"Opt-out processed for {from_number}")
    
    # Return empty TwiML response so Twilio knows we received it
    return Response(content="<Response></Response>", media_type="application/xml")

@router.post("/voice/outbound")
async def outbound_voice_webhook(request: Request, db: asyncpg.Connection = Depends(get_db)):
    """
    Twilio posts here when a WebRTC call is initiated from the browser.
    Resolves or assigns a Sticky Caller ID and returns TwiML XML.
    """
    form_data = await request.form()
    print("📞 Twilio Outbound Webhook Received Payload:", dict(form_data))

    to_number = form_data.get("phoneNumber") or form_data.get("phone")
    if not to_number and form_data.get("To") and not form_data.get("To").startswith("AP"):
        to_number = form_data.get("To")

    lead_id = form_data.get("leadId") or form_data.get("lead_id")
    agent_id = form_data.get("agentId") or form_data.get("agent_id")

    active_numbers = twilio_svc.get_active_caller_ids()
    caller_id = None

    # 1. Resolve Lead Sticky Caller ID
    if lead_id:
        row = await db.fetchrow("SELECT assigned_caller_id FROM leads WHERE id = $1", str(lead_id))
        if row and row["assigned_caller_id"] in active_numbers:
            caller_id = row["assigned_caller_id"]
        else:
            caller_id = twilio_svc.get_next_caller_id()
            await db.execute("UPDATE leads SET assigned_caller_id = $1 WHERE id = $2", caller_id, str(lead_id))

    # 2. Resolve Agent Sticky Caller ID
    elif agent_id:
        row = await db.fetchrow("SELECT assigned_caller_id FROM agents WHERE id = $1", str(agent_id))
        if row and row["assigned_caller_id"] in active_numbers:
            caller_id = row["assigned_caller_id"]
        else:
            caller_id = twilio_svc.get_next_caller_id()
            await db.execute("UPDATE agents SET assigned_caller_id = $1 WHERE id = $2", caller_id, str(agent_id))

    # 3. Fallback: Lookup entity by phone number if metadata IDs weren't passed
    elif to_number:
        lead_row = await db.fetchrow("SELECT id, assigned_caller_id FROM leads WHERE owner_phone = $1", to_number)
        if lead_row:
            if lead_row["assigned_caller_id"] in active_numbers:
                caller_id = lead_row["assigned_caller_id"]
            else:
                caller_id = twilio_svc.get_next_caller_id()
                await db.execute("UPDATE leads SET assigned_caller_id = $1 WHERE id = $2", caller_id, lead_row["id"])
        else:
            agent_row = await db.fetchrow("SELECT id, assigned_caller_id FROM agents WHERE phone = $1", to_number)
            if agent_row:
                if agent_row["assigned_caller_id"] in active_numbers:
                    caller_id = agent_row["assigned_caller_id"]
                else:
                    caller_id = twilio_svc.get_next_caller_id()
                    await db.execute("UPDATE agents SET assigned_caller_id = $1 WHERE id = $2", caller_id, agent_row["id"])

    # 4. Final Fallback if unlinked call
    if not caller_id:
        caller_id = twilio_svc.get_next_caller_id()

    print(f"🔗 Bridging WebRTC call from (Sticky ID: {caller_id}) to destination {to_number}")

    xml_response = f"""<?xml version="1.0" encoding="UTF-8"?>
<Response>
    <Dial callerId="{caller_id}">
        <Number>{to_number}</Number>
    </Dial>
</Response>"""

    return Response(content=xml_response, media_type="application/xml")