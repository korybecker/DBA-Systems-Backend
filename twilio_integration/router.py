# backend/twilio/router.py

import os
import uuid
import httpx
from fastapi import APIRouter, Depends, HTTPException, Request, Response, Query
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
    # Operator attribution for analytics (passed from the WebRTC frontend)
    operator_id = form_data.get("operator") or form_data.get("operator_id")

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
            lead_id = lead_row["id"]
            if lead_row["assigned_caller_id"] in active_numbers:
                caller_id = lead_row["assigned_caller_id"]
            else:
                caller_id = twilio_svc.get_next_caller_id()
                await db.execute("UPDATE leads SET assigned_caller_id = $1 WHERE id = $2", caller_id, lead_row["id"])
        else:
            agent_row = await db.fetchrow("SELECT id, assigned_caller_id FROM agents WHERE phone = $1", to_number)
            if agent_row:
                agent_id = agent_row["id"]
                if agent_row["assigned_caller_id"] in active_numbers:
                    caller_id = agent_row["assigned_caller_id"]
                else:
                    caller_id = twilio_svc.get_next_caller_id()
                    await db.execute("UPDATE agents SET assigned_caller_id = $1 WHERE id = $2", caller_id, agent_row["id"])

    # 4. Final Fallback if unlinked call
    if not caller_id:
        caller_id = twilio_svc.get_next_caller_id()

    print(f"🔗 Bridging WebRTC call from (Sticky ID: {caller_id}) to destination {to_number}")

    # Construct dynamic query string so Twilio echoes the IDs back in webhooks
    query_params = []
    if lead_id:
        query_params.append(f"lead_id={lead_id}")
    if agent_id:
        query_params.append(f"agent_id={agent_id}")
    
    query_str = f"?{'&'.join(query_params)}" if query_params else ""
    recording_callback = f"/api/twilio/webhooks/recording{query_str}"
    amd_callback = f"/api/twilio/webhooks/amd{query_str}"

    # Create initial call record on call initiation
    call_sid = form_data.get("CallSid")
    if call_sid:
        log_id = str(uuid.uuid4())
        await db.execute("""
            INSERT INTO call_logs (id, call_sid, lead_id, agent_id, direction, operator_id, created_at)
            VALUES ($1, $2, $3, $4, 'outbound', $5, NOW()::text)
            ON CONFLICT (call_sid) DO UPDATE
            SET lead_id = EXCLUDED.lead_id, agent_id = EXCLUDED.agent_id,
                operator_id = COALESCE(EXCLUDED.operator_id, call_logs.operator_id)
        """, log_id, call_sid, str(lead_id) if lead_id else None, str(agent_id) if agent_id else None, operator_id)

    xml_response = f"""<?xml version="1.0" encoding="UTF-8"?>
<Response>
    <Dial callerId="{caller_id}" record="record-from-answer" recordingStatusCallback="{recording_callback}" machineDetection="Enable" amdStatusCallback="{amd_callback}">
        <Number>
            {to_number}
        </Number>
    </Dial>
</Response>"""

    return Response(content=xml_response, media_type="application/xml")

@router.post("/webhooks/voice/inbound")
async def inbound_voice_webhook(request: Request, db: asyncpg.Connection = Depends(get_db)):
    """
    Twilio posts here when someone calls any of your Twilio numbers.
    Locks Sticky Caller ID, logs the call record, records the audio, and bridges to WebRTC.
    """
    form_data = await request.form()
    print("📥 Inbound Voice Call Received:", dict(form_data))

    from_number = form_data.get("From")
    to_number = form_data.get("To")
    call_sid = form_data.get("CallSid")

    lead_id = None
    agent_id = None

    # Resolve entity by phone number
    if from_number:
        agent = await db.fetchrow("SELECT id FROM agents WHERE phone = $1 AND deleted_at IS NULL", from_number)
        if agent:
            agent_id = agent["id"]
        else:
            lead = await db.fetchrow("SELECT id FROM leads WHERE owner_phone = $1 AND deleted_at IS NULL", from_number)
            if lead:
                lead_id = lead["id"]

    # 1. Lock Sticky Caller ID on inbound match if not already set
    if from_number and to_number:
        active_numbers = twilio_svc.get_active_caller_ids()
        if to_number in active_numbers:
            if lead_id:
                row = await db.fetchrow("SELECT assigned_caller_id FROM leads WHERE id = $1", lead_id)
                if row and not row["assigned_caller_id"]:
                    await db.execute("UPDATE leads SET assigned_caller_id = $1 WHERE id = $2", to_number, lead_id)
            elif agent_id:
                row = await db.fetchrow("SELECT assigned_caller_id FROM agents WHERE id = $1", agent_id)
                if row and not row["assigned_caller_id"]:
                    await db.execute("UPDATE agents SET assigned_caller_id = $1 WHERE id = $2", to_number, agent_id)

    # 2. Log initial call entry in call_logs
    if call_sid:
        log_id = str(uuid.uuid4())
        await db.execute("""
            INSERT INTO call_logs (id, call_sid, lead_id, agent_id, direction, created_at)
            VALUES ($1, $2, $3, $4, 'inbound', NOW()::text)
            ON CONFLICT (call_sid) DO NOTHING
        """, log_id, call_sid, lead_id, agent_id)

    # 3. Construct recording callback URL with query parameters
    query_params = []
    if lead_id:
        query_params.append(f"lead_id={lead_id}")
    if agent_id:
        query_params.append(f"agent_id={agent_id}")
    
    query_str = f"?{'&'.join(query_params)}" if query_params else ""
    recording_callback = f"/api/twilio/webhooks/recording{query_str}"

    # 4. Ring active WebRTC browser sessions for 15s with call recording enabled
    xml_response = f"""<?xml version="1.0" encoding="UTF-8"?>
<Response>
    <Dial timeout="15" record="record-from-answer" recordingStatusCallback="{recording_callback}" action="/api/twilio/webhooks/voice/fallback">
        <Client>admin</Client>
    </Dial>
</Response>"""

    return Response(content=xml_response, media_type="application/xml")

@router.post("/webhooks/voice/fallback")
async def voice_fallback_webhook(request: Request, db: asyncpg.Connection = Depends(get_db)):
    """
    Triggered when an inbound call goes unanswered or times out.
    Moves caller to Callbacks list, records voicemail, and creates a call_logs entry.
    """
    form_data = await request.form()
    print("⚠️ Call Fallback Triggered:", dict(form_data))

    from_number = form_data.get("From")
    call_sid = form_data.get("CallSid")
    dial_status = form_data.get("DialCallStatus", "")

    lead_id = None
    agent_id = None

    if dial_status != "completed" and from_number:
        # Check Agent
        agent = await db.fetchrow("SELECT id FROM agents WHERE phone = $1 AND deleted_at IS NULL", from_number)
        if agent:
            agent_id = agent["id"]
            await db.execute(
                "UPDATE agents SET list_id = 'agent-callbacks-list', updated_at = NOW()::text WHERE id = $1",
                agent_id
            )
        else:
            # Check Lead
            lead = await db.fetchrow("SELECT id FROM leads WHERE owner_phone = $1 AND deleted_at IS NULL", from_number)
            if lead:
                lead_id = lead["id"]
                await db.execute(
                    "UPDATE leads SET list_id = 'prospect-callbacks-list', updated_at = NOW()::text WHERE id = $1",
                    lead_id
                )
            else:
                # Fallback: Create new Prospect so zero calls are lost
                lead_id = str(uuid.uuid4())
                to_number = form_data.get("To")
                await db.execute("""
                    INSERT INTO leads (id, address, owner_phone, kanban_stage, list_id, assigned_caller_id, created_at, updated_at)
                    VALUES ($1, $2, $3, 'Prospect', 'prospect-callbacks-list', $4, NOW()::text, NOW()::text)
                """, lead_id, f"Inbound Call ({from_number})", from_number, to_number)

        # Log inbound missed call to call_logs with timestamp
        if call_sid:
            log_id = str(uuid.uuid4())
            await db.execute("""
                INSERT INTO call_logs (id, call_sid, lead_id, agent_id, direction, disposition, created_at)
                VALUES ($1, $2, $3, $4, 'inbound', 'missed', NOW()::text)
                ON CONFLICT (call_sid) DO NOTHING
            """, log_id, call_sid, lead_id, agent_id)

    # TwiML Voicemail Greeting with recording callback
    xml_response = """<?xml version="1.0" encoding="UTF-8"?>
<Response>
    <Say>Thank you for calling Driven By Assets. Please leave a message after the tone.</Say>
    <Record maxLength="120" action="/api/twilio/webhooks/voicemail" />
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

@router.post("/webhooks/recording")
async def recording_webhook(request: Request, db: asyncpg.Connection = Depends(get_db)):
    """
    Twilio posts here when an outbound call recording MP3 is ready.
    Saves recording details into call_logs.
    """
    form_data = await request.form()
    print("🎙️ Recording Callback Received:", dict(form_data))

    call_sid = form_data.get("CallSid")
    recording_sid = form_data.get("RecordingSid")
    recording_url = form_data.get("RecordingUrl")
    duration = int(form_data.get("RecordingDuration", 0))

    # Read fallback query parameters passed back from TwiML callback URL
    lead_id = request.query_params.get("lead_id")
    agent_id = request.query_params.get("agent_id")

    # Sanitize stringified nulls
    if lead_id in ("", "None", "undefined", "null"):
        lead_id = None
    if agent_id in ("", "None", "undefined", "null"):
        agent_id = None

    if call_sid and recording_url:
        mp3_url = f"{recording_url}.mp3"

        # 1. Direct UPDATE for existing outbound call records
        updated_row = await db.execute("""
            UPDATE call_logs 
            SET recording_sid = $1,
                recording_url = $2,
                duration = $3,
                lead_id = COALESCE(call_logs.lead_id, $4),
                agent_id = COALESCE(call_logs.agent_id, $5)
            WHERE call_sid = $6
        """, recording_sid, mp3_url, duration, lead_id, agent_id, call_sid)

        # 2. Fallback: If no call log row existed yet for this CallSid, insert a new record
        if updated_row == "UPDATE 0":
            log_id = str(uuid.uuid4())
            await db.execute("""
                INSERT INTO call_logs (id, call_sid, recording_sid, lead_id, agent_id, direction, duration, recording_url, created_at)
                VALUES ($1, $2, $3, $4, $5, 'outbound', $6, $7, NOW()::text)
                ON CONFLICT (call_sid) DO UPDATE 
                SET recording_sid = EXCLUDED.recording_sid,
                    recording_url = EXCLUDED.recording_url,
                    duration = EXCLUDED.duration,
                    lead_id = COALESCE(call_logs.lead_id, EXCLUDED.lead_id),
                    agent_id = COALESCE(call_logs.agent_id, EXCLUDED.agent_id)
            """, log_id, call_sid, recording_sid, lead_id, agent_id, duration, mp3_url)

    return Response(content="<Response></Response>", media_type="application/xml")


@router.post("/webhooks/voicemail")
async def voicemail_webhook(request: Request, db: asyncpg.Connection = Depends(get_db)):
    """
    Twilio posts here when an inbound voicemail recording is ready.
    Attaches the audio URL to the recent inbound call_logs entry.
    """
    form_data = await request.form()
    print("📟 Voicemail Callback Received:", dict(form_data))

    call_sid = form_data.get("CallSid")
    recording_sid = form_data.get("RecordingSid")
    recording_url = form_data.get("RecordingUrl")
    duration = int(form_data.get("RecordingDuration", 0))

    if call_sid and recording_url:
        mp3_url = f"{recording_url}.mp3"
        await db.execute("""
            UPDATE call_logs 
            SET recording_sid = $1, recording_url = $2, duration = $3 
            WHERE call_sid = $4
        """, recording_sid, mp3_url, duration, call_sid)

    return Response(content="<Response></Response>", media_type="application/xml")


@router.get("/call-logs")
async def get_call_logs(
    lead_id: str = None, 
    agent_id: str = None, 
    db: asyncpg.Connection = Depends(get_db)
):
    """Fetches call logs for a specific Lead or Agent."""
    if lead_id:
        rows = await db.fetch(
            "SELECT * FROM call_logs WHERE lead_id = $1 ORDER BY created_at DESC", 
            str(lead_id)
        )
    elif agent_id:
        rows = await db.fetch(
            "SELECT * FROM call_logs WHERE agent_id = $1 ORDER BY created_at DESC", 
            str(agent_id)
        )
    else:
        return []

    return [dict(row) for row in rows]

# Canonical disposition values — constrained at write time so analytics
# (contact rate, conversation counts) can rely on them.
VALID_DISPOSITIONS = frozenset([
    "Answered", "No Answer", "No Answer (VM Drop)", "Dead", "Follow-up", "missed",
])

class DispositionCleanupRequest(BaseModel):
    call_sid: str
    disposition: str

@router.post("/disposition-cleanup")
async def disposition_cleanup(req: DispositionCleanupRequest, db: asyncpg.Connection = Depends(get_db)):
    """
    Called after dispositioning. If disposition is Dead or No Answer,
    purges audio from Twilio storage to keep costs at zero.
    """
    if req.disposition not in VALID_DISPOSITIONS:
        raise HTTPException(
            status_code=400,
            detail=f"Invalid disposition '{req.disposition}'. Valid: {sorted(VALID_DISPOSITIONS)}",
        )

    row = await db.fetchrow("SELECT recording_sid FROM call_logs WHERE call_sid = $1", req.call_sid)

    # Update disposition tag
    await db.execute("UPDATE call_logs SET disposition = $1 WHERE call_sid = $2", req.disposition, req.call_sid)

    if req.disposition in ("Dead", "No Answer") and row and row["recording_sid"]:
        # Delete audio file from Twilio
        twilio_svc.delete_recording(row["recording_sid"])
        # Clear URL from database record
        await db.execute("UPDATE call_logs SET recording_url = NULL, recording_sid = NULL WHERE call_sid = $1", req.call_sid)
        return {"status": "purged"}

    return {"status": "retained"}

@router.get("/recordings/{recording_sid}/audio")
async def get_recording_audio(
    recording_sid: str,
    request: Request,
    token: str = Query(None),
):
    """
    Proxies Twilio MP3 recordings through FastAPI with Account SID / Auth Token authentication.
    Supports token via query parameter so native HTML5 audio tags can stream media.
    """
    # 1. Validate presence of token from query param or Authorization header
    auth_token = token
    if not auth_token:
        auth_header = request.headers.get("Authorization")
        if auth_header and auth_header.startswith("Bearer "):
            auth_token = auth_header.split(" ")[1]

    if not auth_token:
        raise HTTPException(status_code=401, detail="Missing or invalid Authorization token.")

    account_sid = os.getenv("TWILIO_ACCOUNT_SID")
    twilio_auth_token = os.getenv("TWILIO_AUTH_TOKEN")

    url = f"https://api.twilio.com/2010-04-01/Accounts/{account_sid}/Recordings/{recording_sid}.mp3"

    # Forward Range headers if browser is seeking through the audio
    headers = {}
    if "range" in request.headers:
        headers["Range"] = request.headers["range"]

    async with httpx.AsyncClient() as client:
        resp = await client.get(url, auth=(account_sid, twilio_auth_token), headers=headers)
        if resp.status_code not in (200, 206):
            raise HTTPException(status_code=resp.status_code, detail="Failed to fetch recording from Twilio.")

        return Response(
            content=resp.content,
            status_code=resp.status_code,
            media_type="audio/mpeg",
            headers={"Accept-Ranges": "bytes"}
        )

@router.post("/webhooks/amd")
async def amd_webhook(request: Request, db: asyncpg.Connection = Depends(get_db)):
    """
    Twilio posts here asynchronously when Answering Machine Detection determines
    if a human or machine answered the call.
    """
    form_data = await request.form()
    print("🤖 AMD Callback Received:", dict(form_data))

    answered_by = form_data.get("AnsweredBy", "")
    call_sid = form_data.get("CallSid")

    lead_id = request.query_params.get("lead_id")
    agent_id = request.query_params.get("agent_id")

    # If an answering machine was detected
    if answered_by in ("machine_start", "machine_end_beep", "machine_end_silence", "machine_end_other"):
        print(f"📠 Answering machine detected on CallSid {call_sid} ({answered_by}). Executing VM drop...")

        # 1. Update contact list in DB to 'No Answer'
        if lead_id:
            await db.execute(
                "UPDATE leads SET list_id = 'prospect-no-answer-list', updated_at = NOW()::text WHERE id = $1",
                lead_id
            )
        elif agent_id:
            await db.execute(
                "UPDATE agents SET list_id = 'agent-no-answer-list', updated_at = NOW()::text WHERE id = $1",
                agent_id
            )

        # 2. Redirect live call via Twilio REST API to speak TTS message and hang up
        try:
            tts_twiml = """<?xml version="1.0" encoding="UTF-8"?>
<Response>
    <Say voice="Polly.Matthew-Neural">
        Hey there, this is Driven By Assets reaching out regarding your property. Please give us a call back at this number when you get a chance. Thanks!
    </Say>
    <Hangup/>
</Response>"""
            
            # Execute live call update to trigger immediate WebRTC disconnect
            twilio_svc.client.calls(call_sid).update(twiml=tts_twiml)

            # Update call log disposition
            if call_sid:
                await db.execute(
                    "UPDATE call_logs SET disposition = 'No Answer (VM Drop)' WHERE call_sid = $1",
                    call_sid
                )

        except Exception as e:
            print(f"⚠️ Failed to execute VM drop on CallSid {call_sid}: {e}")

    return Response(content="<Response></Response>", media_type="application/xml")