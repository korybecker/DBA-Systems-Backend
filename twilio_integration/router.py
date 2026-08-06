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
async def outbound_voice_webhook(request: Request):
    """
    Twilio posts here when a WebRTC call is initiated from the browser.
    Returns TwiML XML telling Twilio to bridge the call to the target phone number.
    """
    form_data = await request.form()
    print("📞 Twilio Outbound Webhook Received Payload:", dict(form_data))

    # Check phoneNumber and phone FIRST because Twilio sets 'To' to the TwiML App SID (APxxx)
    to_number = form_data.get("phoneNumber") or form_data.get("phone")
    
    # Fallback if 'To' is passed and isn't an Application SID (AP...)
    if not to_number and form_data.get("To") and not form_data.get("To").startswith("AP"):
        to_number = form_data.get("To")

    caller_id = os.getenv("TWILIO_CALLER_ID")

    print(f"🔗 Bridging WebRTC call from {caller_id} to destination {to_number}")

    xml_response = f"""<?xml version="1.0" encoding="UTF-8"?>
<Response>
    <Dial callerId="{caller_id}">
        <Number>{to_number}</Number>
    </Dial>
</Response>"""

    return Response(content=xml_response, media_type="application/xml")