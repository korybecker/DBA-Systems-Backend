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

import uuid

@router.post("/webhooks/voice/inbound")
async def inbound_voice_webhook(request: Request, db: asyncpg.Connection = Depends(get_db)):
    """
    Twilio posts here when someone calls any of your Twilio numbers.
    Locks Sticky Caller ID and attempts to bridge to browser WebRTC for 15 seconds.
    """
    form_data = await request.form()
    print("📥 Inbound Voice Call Received:", dict(form_data))

    from_number = form_data.get("From")
    to_number = form_data.get("To")

    # 1. Lock Sticky Caller ID on inbound match if not already set
    if from_number and to_number:
        active_numbers = twilio_svc.get_active_caller_ids()
        if to_number in active_numbers:
            lead = await db.fetchrow("SELECT id, assigned_caller_id FROM leads WHERE owner_phone = $1", from_number)
            if lead and not lead["assigned_caller_id"]:
                await db.execute("UPDATE leads SET assigned_caller_id = $1 WHERE id = $2", to_number, lead["id"])
            else:
                agent = await db.fetchrow("SELECT id, assigned_caller_id FROM agents WHERE phone = $1", from_number)
                if agent and not agent["assigned_caller_id"]:
                    await db.execute("UPDATE agents SET assigned_caller_id = $1 WHERE id = $2", to_number, agent["id"])

    # 2. Ring active WebRTC browser sessions for 15s; fallback to missed handler if unanswered
    xml_response = f"""<?xml version="1.0" encoding="UTF-8"?>
<Response>
    <Dial timeout="15" action="/api/twilio/webhooks/voice/fallback">
        <Client>admin</Client>
    </Dial>
</Response>"""

    return Response(content=xml_response, media_type="application/xml")


@router.post("/webhooks/voice/fallback")
async def voice_fallback_webhook(request: Request, db: asyncpg.Connection = Depends(get_db)):
    """
    Triggered when an inbound call goes unanswered or times out.
    Moves the caller to the appropriate Callbacks list and plays voicemail greeting.
    """
    form_data = await request.form()
    print("⚠️ Call Fallback Triggered:", dict(form_data))

    from_number = form_data.get("From")
    dial_status = form_data.get("DialCallStatus", "")

    # If the call was NOT answered live by WebRTC
    if dial_status != "completed" and from_number:
        # Check Agent
        agent = await db.fetchrow("SELECT id FROM agents WHERE phone = $1 AND deleted_at IS NULL", from_number)
        if agent:
            await db.execute(
                "UPDATE agents SET list_id = 'agent-callbacks-list', updated_at = NOW()::text WHERE id = $1",
                agent["id"]
            )
        else:
            # Check Lead
            lead = await db.fetchrow("SELECT id FROM leads WHERE owner_phone = $1 AND deleted_at IS NULL", from_number)
            if lead:
                await db.execute(
                    "UPDATE leads SET list_id = 'prospect-callbacks-list', updated_at = NOW()::text WHERE id = $1",
                    lead["id"]
                )
            else:
                # Fallback: Create new Prospect so zero calls are lost
                new_id = str(uuid.uuid4())
                to_number = form_data.get("To")
                await db.execute("""
                    INSERT INTO leads (id, address, owner_phone, kanban_stage, list_id, assigned_caller_id, created_at, updated_at)
                    VALUES ($1, $2, $3, 'Prospect', 'prospect-callbacks-list', $4, NOW()::text, NOW()::text)
                """, new_id, f"Inbound Call ({from_number})", from_number, to_number)

    # TwiML Voicemail Greeting
    xml_response = """<?xml version="1.0" encoding="UTF-8"?>
<Response>
    <Say>Thank you for calling Driven By Assets. Please leave a message after the tone.</Say>
    <Record maxLength="120" />
</Response>"""

    return Response(content=xml_response, media_type="application/xml")

@router.get("/caller-lookup")
async def caller_lookup(phone: str, db: asyncpg.Connection = Depends(get_db)):
    """
    Fast lookup for incoming WebRTC calls.
    Returns entity type, display name, and property/status details.
    """
    clean_phone = phone.strip()

    # 1. Check Agents
    agent = await db.fetchrow(
        "SELECT id, full_name, connection_status FROM agents WHERE phone = $1 AND deleted_at IS NULL", 
        clean_phone
    )
    if agent:
        return {
            "type": "agent",
            "name": agent["full_name"],
            "detail": f"Agent ({agent['connection_status']})",
            "id": agent["id"]
        }

    # 2. Check Leads / Prospects
    lead = await db.fetchrow(
        "SELECT id, address, owner_name, kanban_stage FROM leads WHERE owner_phone = $1 AND deleted_at IS NULL", 
        clean_phone
    )
    if lead:
        return {
            "type": "prospect",
            "name": lead["owner_name"] or "Unknown Owner",
            "detail": lead["address"],
            "id": lead["id"]
        }

    # 3. Unknown Caller Fallback
    return {
        "type": "unknown",
        "name": "Unknown Caller",
        "detail": clean_phone,
        "id": None
    }