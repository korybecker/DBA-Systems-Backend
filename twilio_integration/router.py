# backend/twilio/router.py
"""
FastAPI router for the Twilio integration (WebRTC dialer, SMS, webhooks).

Thin HTTP layer: parses form payloads/query params and wraps service
results in Responses. All SQL, Twilio API calls, and TwiML construction
live in twilio_integration/service.py (CallService / TwilioService).
"""

import logging
from typing import Optional

from fastapi import APIRouter, BackgroundTasks, Depends, HTTPException, Request, Response, Query, status

from auth.service import (
    AuthService,
    OrganizationPendingError,
    OrganizationRequiredError,
    load_eligible_operator_organization,
)
from core.authorization import ORG_PENDING_ERROR_TYPE, ORG_REQUIRED_ERROR_TYPE
from core.demo import DEMO_ORG_ID
from core.deps import (
    ROLE_ADMIN,
    get_db,
    get_current_user,
    get_scoped_operator_ids,
    has_agent_access,
    has_buyer_access,
    has_prospect_access,
    require_not_demo,
)
from core.errors import problem as create_problem_detail, not_found
from core.training import is_training_org, is_training_restricted
from .schemas import (
    MockCallRequest,
    DispositionCleanupRequest,
    AttributeCallRequest,
    PresenceRequest,
    VALID_DISPOSITIONS,
)
from .security import verify_twilio_signature
from .service import CallService, CampaignDispatchSkipped, get_twilio_service, get_voice_token_ttl_seconds
from communications.eligibility import CommunicationSuppressed
from communications.obligations import (
    ObligationConflict,
    ObligationForbidden,
    ObligationInvalid,
    ObligationNotFound,
)

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/api/twilio", tags=["twilio"])


def _require_call_domain_scope(
    request: Request,
    user: dict,
    lead_id: str | None = None,
    agent_id: str | None = None,
    buyer_id: str | None = None,
) -> None:
    """Domain-scope gate for outbound call surfaces (admins bypass).

    Lead calls need prospect access, agent calls need agent access and buyer
    calls need buyer access (Task 0.8). Raises RFC 7807 403 when the caller
    lacks the matching scope.
    """
    if user.get("role") == ROLE_ADMIN:
        return
    checks = (
        ("prospect", lead_id, user.get("prospect_dialer_access", False)),
        ("agent", agent_id, user.get("agent_dialer_access", False)),
        ("buyer", buyer_id, user.get("buyer_dialer_access", False)),
    )
    for domain, entity_id, allowed in checks:
        if entity_id and not allowed:
            raise HTTPException(
                status_code=status.HTTP_403_FORBIDDEN,
                detail=create_problem_detail(
                    status_code=status.HTTP_403_FORBIDDEN,
                    error_type="https://dba-system.example.com/errors/forbidden",
                    title="Forbidden",
                    detail=(
                        f"You do not have {domain} dialer access. "
                        "Contact your administrator."
                    ),
                    instance=request.url.path,
                ),
            )


@router.get("/token")
async def get_voice_token(current_user: dict = Depends(require_not_demo)):
    """
    Provides the WebRTC token for the Preact frontend.

    `expires_in` mirrors the token's TTL so the client can schedule the
    SDK refresh window without decoding the JWT; the token itself is minted
    with the same TTL (TWILIO_TOKEN_TTL, default 3600s).
    """
    try:
        # Fallback to username/sub if 'id' key is not in current_user dict
        identity = str(
            current_user.get("sub") or
            current_user.get("username") or
            current_user.get("id") or
            "admin"
        )

        ttl = get_voice_token_ttl_seconds()
        twilio = get_twilio_service()
        token = twilio.generate_voice_token(identity=identity, ttl=ttl)
        resp = {"token": token, "expires_in": ttl}
        if not twilio.is_configured():
            resp["mock"] = True
        return resp
    except Exception:
        # P2-1: the exception detail stays in server logs; clients receive a
        # generic message (ASVS V7.4.1 — no internal detail leakage).
        logger.exception("Twilio token generation failed")
        raise HTTPException(
            status_code=500,
            detail=create_problem_detail(
                status_code=500,
                error_type="https://dba-system.example.com/errors/internal",
                title="Internal Server Error",
                detail="Failed to generate Twilio token.",
                instance="/api/twilio/token",
            ),
        )


@router.post(
    "/presence",
    status_code=204,
    summary="Report this operator's WebRTC device presence",
    responses={401: {"description": "Authentication Failed"}},
)
async def report_presence(
    req: PresenceRequest,
    request: Request,
    current_user: dict = Depends(get_current_user),
):
    """
    Presence heartbeat for the WebRTC dialer.

    The frontend reports online while its Voice SDK device is registered and
    offline when it unregisters/unloads. Inbound calls are forwarded to the
    org's offline-forward number while NO operator is online (see
    CallService.handle_inbound_voice), so the heartbeat must be sent regularly
    and cleared promptly. Protected: keyed to the authenticated operator.
    """
    service = CallService(get_db(request))
    await service.set_presence(
        operator_id=current_user.get("operator_id") or current_user.get("username"),
        organization_id=current_user.get("organization_id"),
        online=req.online,
    )
    return Response(status_code=204)


@router.post("/webhooks/sms")
async def inbound_sms_webhook(
    request: Request,
    background_tasks: BackgroundTasks,
    _verified: None = Depends(verify_twilio_signature),
):
    """
    Twilio posts here when an SMS or MMS arrives on a Messaging Service number.

    The route REGISTERED in the Twilio Messaging Service Request URL
    (https://dba-systems-backend.onrender.com/api/twilio/webhooks/sms) must
    stay — this handler delegates to SmsService.handle_inbound_sms which owns
    the consent-keyword logic (STOP/STOPALL/UNSUBSCRIBE/CANCEL/END/QUIT,
    START/YES/UNSTOP, HELP), inbound storage, and sms.received notifications.

    MMS attachments (NumMedia / MediaUrl{i} / MediaContentType{i}) are parsed
    here and handed to the service, which stores the message row synchronously
    and downloads/stores the media in a BackgroundTask — the ACK is never held
    open while attachments are fetched from Twilio.
    PUBLIC (Twilio-originated): X-Twilio-Signature verified (P1-1).

    P2-7: never log From/Body (PII) — MessageSid only.
    """
    form_data = await request.form()
    # P2-7: no payload logging (PII) — MessageSid is a pseudonymous reference.
    logger.info(f"Inbound SMS webhook received (MessageSid: {form_data.get('MessageSid')})")

    # Twilio sends NumMedia and one MediaUrl{i}/MediaContentType{i} pair per
    # attachment (zero-based). Parse defensively — a malformed NumMedia must
    # never break the ACK for the text portion of the message.
    media: list[dict] = []
    try:
        num_media = int(form_data.get("NumMedia") or 0)
    except (TypeError, ValueError):
        num_media = 0
    for i in range(max(0, num_media)):
        media_url = form_data.get(f"MediaUrl{i}")
        if not media_url:
            continue
        media.append({
            "ordinal": i,
            "url": media_url,
            "content_type": form_data.get(f"MediaContentType{i}"),
        })

    from sms.service import SmsService

    service = SmsService(get_db(request))
    await service.handle_inbound_sms(
        from_number=form_data.get("From"),
        body=form_data.get("Body"),
        message_sid=form_data.get("MessageSid"),
        media=media or None,
        background_tasks=background_tasks,
        to_number=form_data.get("To"),
        messaging_service_sid=form_data.get("MessagingServiceSid"),
        opt_out_type=form_data.get("OptOutType"),
    )

    # Empty TwiML ACK so Twilio knows we received it.
    return Response(content="<Response></Response>", media_type="application/xml")


@router.post("/webhooks/sms-status")
async def sms_status_webhook(
    request: Request,
    background_tasks: BackgroundTasks,
    _verified: None = Depends(verify_twilio_signature),
):
    """
    Twilio posts here with delivery updates for sent messages (the Messaging
    Service Status Callback URL). MessageStatus maps queued/sent -> sent,
    delivered -> delivered, failed/undelivered -> failed; failed sends emit
    sms.failed to the sending operator.

    The HTTP response is an INSTANT bare 200: the DB update + notification
    are deferred to a BackgroundTask so DB contention can never delay the
    ACK past Twilio's read timeout (a slow/failed ACK is what triggers the
    status-callback retry storm). update_message_status is idempotent, so
    Twilio re-deliveries are harmless.
    PUBLIC (Twilio-originated): X-Twilio-Signature verified (P1-1).
    """
    form_data = await request.form()
    # P2-7: no payload logging (PII) — MessageSid only.
    logger.info(f"SMS status callback received (MessageSid: {form_data.get('MessageSid')})")

    from sms.service import SmsService

    service = SmsService(get_db(request))
    background_tasks.add_task(
        service.update_message_status,
        message_sid=form_data.get("MessageSid"),
        status=form_data.get("MessageStatus", ""),
        error_code=form_data.get("ErrorCode"),
    )

    return Response(status_code=200)

@router.post("/voice/outbound")
async def outbound_voice_webhook(
    request: Request,
    _verified: None = Depends(verify_twilio_signature),
):
    """
    Twilio posts here when a WebRTC call is initiated from the browser.
    Two flows share this TwiML App route:
    - Agent dial: resolves/assigns a Sticky Caller ID and returns the
      conference-bridging TwiML (agent joins conf_{call_id}, customer is
      dialed into the same conference).
    - Manager coaching join: when the `coaching` param is present, returns
      the conference-join TwiML for the manager's mode (listen/whisper/barge).
    PUBLIC (Twilio-originated): X-Twilio-Signature verified (P1-1).
    """
    form_data = await request.form()
    # P2-7: never log the full form payload — it contains phone numbers (PII).
    # CallSid is a pseudonymous reference and safe to log for traceability.
    logger.info(f"Outbound voice webhook received (CallSid: {form_data.get('CallSid')})")

    service = CallService(get_db(request))

    # Coaching join branch (manager's browser leg). The gated coaching/join
    # endpoint issued the token; this route just returns the join TwiML for
    # the requested mode against the live conference.
    coaching_mode = form_data.get("coaching")
    conference = form_data.get("conference")
    if coaching_mode and conference:
        coach_sid = form_data.get("coachCallSid") or form_data.get("coach_call_sid")
        xml_response = service.build_coaching_twiml(coaching_mode, conference, coach_sid)
        return Response(content=xml_response, media_type="application/xml")

    to_number = form_data.get("phoneNumber") or form_data.get("phone")
    if not to_number and form_data.get("To") and not form_data.get("To").startswith("AP"):
        to_number = form_data.get("To")

    lead_id = form_data.get("leadId") or form_data.get("lead_id")
    agent_id = form_data.get("agentId") or form_data.get("agent_id")
    buyer_id = form_data.get("buyerId") or form_data.get("buyer_id")
    # Operator attribution for analytics (passed from the WebRTC frontend)
    operator_id = form_data.get("operator") or form_data.get("operator_id")
    call_sid = form_data.get("CallSid")
    # Ad-hoc queue context. Only the AMD callback consumes it: ad-hoc calls
    # must still perform the voicemail drop but must not rewrite list
    # membership. Untrusted form value -> whitelist, default to normal queues.
    dial_mode = form_data.get("dial_mode") or form_data.get("dialMode")
    if dial_mode not in ("queue", "adhoc", "direct"):
        dial_mode = "queue"
    callback_obligation_id = (
        form_data.get("callback_obligation_id")
        or form_data.get("callbackObligationId")
    )
    queue_mode = (
        form_data.get("queue_mode") or form_data.get("queueMode") or ""
    ).strip().lower() or None
    if queue_mode not in ("shared", "mine", "owner"):
        queue_mode = None
    queue_owner_operator_id = (
        form_data.get("queue_owner_operator_id") or form_data.get("queueOwnerOperatorId") or None
    )
    queue_list_id = (
        form_data.get("queue_list_id") or form_data.get("queueListId") or None
    )

    xml_response = await service.prepare_outbound_call(
        lead_id=lead_id,
        agent_id=agent_id,
        buyer_id=buyer_id,
        to_number=to_number,
        operator_id=operator_id,
        call_sid=call_sid,
        dial_mode=dial_mode,
        callback_obligation_id=callback_obligation_id,
        queue_mode=queue_mode,
        queue_owner_operator_id=queue_owner_operator_id,
        queue_list_id=queue_list_id,
    )

    return Response(content=xml_response, media_type="application/xml")


@router.post("/webhooks/conference")
async def conference_webhook(
    request: Request,
    _verified: None = Depends(verify_twilio_signature),
):
    """
    Twilio conference-status callback for conf_{call_id} sessions: keeps the
    active-call tracking row's conference_sid / customer_call_sid current and
    closes the session when the conference ends.
    PUBLIC (Twilio-originated): X-Twilio-Signature verified (P1-1).
    """
    form_data = await request.form()
    # P2-7: no payload logging (PII) — CallSid only.
    logger.info(f"Conference status callback (CallSid: {form_data.get('CallSid')})")

    call_id = request.query_params.get("call_id")
    service = CallService(get_db(request))
    await service.handle_conference_event(
        call_id=call_id,
        event=form_data.get("StatusCallbackEvent"),
        call_sid=form_data.get("CallSid"),
        conference_sid=form_data.get("ConferenceSid"),
    )

    return Response(content="<Response></Response>", media_type="application/xml")


@router.post("/webhooks/voice/inbound")
async def inbound_voice_webhook(
    request: Request,
    _verified: None = Depends(verify_twilio_signature),
):
    """
    Twilio posts here when someone calls any of your Twilio numbers.
    Locks Sticky Caller ID, logs the call record, records the audio, and bridges to WebRTC.
    PUBLIC (Twilio-originated): X-Twilio-Signature verified (P1-1).
    """
    form_data = await request.form()
    # P2-7: no payload logging (PII) — CallSid only.
    logger.info(f"Inbound voice call received (CallSid: {form_data.get('CallSid')})")

    service = CallService(get_db(request))
    xml_response = await service.handle_inbound_voice(
        from_number=form_data.get("From"),
        to_number=form_data.get("To"),
        call_sid=form_data.get("CallSid"),
    )

    return Response(content=xml_response, media_type="application/xml")

@router.post("/webhooks/voice/fallback")
async def voice_fallback_webhook(
    request: Request,
    _verified: None = Depends(verify_twilio_signature),
):
    """
    Triggered when an inbound <Dial> ends without completion (no-answer, busy,
    failed, canceled). Moves caller to Callbacks, tags call_logs as missed/busy,
    and returns voicemail TwiML. Frontend Option A soft-reject yields busy.
    PUBLIC (Twilio-originated): X-Twilio-Signature verified (P1-1).
    """
    form_data = await request.form()
    # P2-7: no payload logging (PII) — CallSid only.
    # [FALLBACK] tag is ASCII-only: the former warning emoji's VS16 byte
    # (0x8F) is undecodable under the Windows cp1252 locale (Semgrep MCP).
    logger.info(f"[FALLBACK] Call fallback triggered (CallSid: {form_data.get('CallSid')})")

    service = CallService(get_db(request))
    xml_response = await service.handle_voice_fallback(
        from_number=form_data.get("From"),
        to_number=form_data.get("To"),
        call_sid=form_data.get("CallSid"),
        dial_status=form_data.get("DialCallStatus", ""),
        # Real talk time for an answered inbound call (seconds); 0 when absent.
        dial_duration=int(form_data.get("DialCallDuration", 0) or 0),
        stage=request.query_params.get("stage"),
    )

    return Response(content=xml_response, media_type="application/xml")

@router.get("/caller-lookup")
async def caller_lookup(
    request: Request,
    phone: str,
    current_user: dict = Depends(get_current_user),
):
    """
    Fast lookup for incoming WebRTC calls.
    Returns entity type, display name, and property/status details.
    Protected: returns CRM PII, so a valid operator JWT is required (P0-2).
    """
    service = CallService(get_db(request))
    return await service.caller_lookup(
        phone, organization_id=current_user.get("organization_id")
    )

@router.post("/webhooks/recording")
async def recording_webhook(
    request: Request,
    _verified: None = Depends(verify_twilio_signature),
):
    """
    Twilio posts here when an outbound call recording MP3 is ready.
    Saves recording details into call_logs.
    PUBLIC (Twilio-originated): X-Twilio-Signature verified (P1-1).
    """
    form_data = await request.form()
    # P2-7: no payload logging (PII) — CallSid only.
    # [RECORDING] tag is ASCII-only: the former microphone emoji's VS16 byte
    # (0x8F) is undecodable under the Windows cp1252 locale (Semgrep MCP).
    logger.info(f"[RECORDING] Recording callback received (CallSid: {form_data.get('CallSid')})")

    call_sid = form_data.get("CallSid")
    recording_sid = form_data.get("RecordingSid")
    recording_url = form_data.get("RecordingUrl")
    duration = int(form_data.get("RecordingDuration", 0))

    # Read fallback query parameters passed back from TwiML callback URL
    lead_id = request.query_params.get("lead_id")
    agent_id = request.query_params.get("agent_id")
    buyer_id = request.query_params.get("buyer_id")

    # Sanitize stringified nulls
    if lead_id in ("", "None", "undefined", "null"):
        lead_id = None
    if agent_id in ("", "None", "undefined", "null"):
        agent_id = None
    if buyer_id in ("", "None", "undefined", "null"):
        buyer_id = None

    service = CallService(get_db(request))
    await service.handle_recording(
        call_sid=call_sid,
        recording_sid=recording_sid,
        recording_url=recording_url,
        duration=duration,
        lead_id=lead_id,
        agent_id=agent_id,
        buyer_id=buyer_id,
    )

    return Response(content="<Response></Response>", media_type="application/xml")


@router.post("/webhooks/voicemail")
async def voicemail_webhook(
    request: Request,
    _verified: None = Depends(verify_twilio_signature),
):
    """
    Twilio posts here when an inbound voicemail recording is ready.
    Attaches the audio URL to the recent inbound call_logs entry.
    PUBLIC (Twilio-originated): X-Twilio-Signature verified (P1-1).
    """
    form_data = await request.form()
    # P2-7: no payload logging (PII) — CallSid only.
    logger.info(f"Voicemail callback received (CallSid: {form_data.get('CallSid')})")

    call_sid = form_data.get("CallSid")
    recording_sid = form_data.get("RecordingSid")
    recording_url = form_data.get("RecordingUrl")
    duration = int(form_data.get("RecordingDuration", 0))

    service = CallService(get_db(request))
    await service.handle_voicemail(
        call_sid=call_sid,
        recording_sid=recording_sid,
        recording_url=recording_url,
        duration=duration,
    )

    return Response(content="<Response></Response>", media_type="application/xml")


@router.get("/call-logs")
async def get_call_logs(
    request: Request,
    lead_id: str = None,
    agent_id: str = None,
    buyer_id: str = None,
    operator_id: str = None,
    current_user: dict = Depends(get_current_user),
):
    """
    Fetches call logs for a specific Lead, Agent, or Buyer.
    Protected: logs carry recording SIDs/URLs and dispositions (P0-2).
    Domain scope: lead logs need prospect access, agent logs need agent
    access, buyer logs need buyer access (admins bypass) — the scope gate
    matches the record's domain.
    Data scope: non-admins only see calls made by operators in their
    allowed ID list (self for employees, self + direct reports for
    managers) — get_scoped_operator_ids. Results are also constrained to
    the caller's organization.
    """
    _require_call_domain_scope(
        request, current_user, lead_id=lead_id, agent_id=agent_id, buyer_id=buyer_id
    )

    db = get_db(request)
    operator_ids = await get_scoped_operator_ids(current_user, db)
    operator_username = None
    if operator_id:
        if operator_ids is not None and operator_id not in operator_ids:
            raise HTTPException(
                status_code=status.HTTP_403_FORBIDDEN,
                detail=create_problem_detail(
                    403,
                    "https://dba-system.example.com/errors/forbidden",
                    "Forbidden",
                    "You cannot filter activity by a representative outside your scope.",
                    request.url.path,
                ),
            )
        row = await db.fetchrow(
            "SELECT username FROM operators WHERE id = $1 AND deleted_at IS NULL",
            operator_id,
        )
        if row:
            operator_username = row["username"]
    service = CallService(db)
    return await service.get_call_logs(
        lead_id=lead_id, agent_id=agent_id, buyer_id=buyer_id,
        operator_ids=operator_ids,
        organization_id=current_user.get("organization_id"),
        operator_username=operator_username,
    )


@router.post("/mock-call")
async def initiate_mock_call(
    req: MockCallRequest,
    request: Request,
    current_user: dict = Depends(require_not_demo),
):
    """
    Simulated outbound call for dev / zero-cost environments.
    Creates a real call_log row (mock call_sid) so the full disposition
    and call-history flow works when Twilio is not available.
    Protected: a valid operator JWT is required (P0-4).
    """
    _require_call_domain_scope(
        request, current_user, lead_id=req.lead_id, agent_id=req.agent_id, buyer_id=req.buyer_id
    )
    db = get_db(request)
    organization_id = current_user.get("organization_id")
    if organization_id:
        table = (
            "leads" if req.lead_id else
            "agents" if req.agent_id else
            "buyers" if req.buyer_id else None
        )
        entity_id = req.lead_id or req.agent_id or req.buyer_id
        if table and entity_id:
            entity_row = await db.fetchrow(
                f"SELECT organization_id FROM {table} WHERE id = $1 AND deleted_at IS NULL",
                entity_id,
            )
            entity_org = dict(entity_row).get("organization_id") if entity_row else None
            if entity_row is not None and entity_org is not None and entity_org != organization_id:
                raise not_found(
                    detail="Contact not found.",
                    instance=request.url.path,
                )
    service = CallService(db)
    try:
        return await service.initiate_mock_call(
            lead_id=req.lead_id,
            agent_id=req.agent_id,
            buyer_id=req.buyer_id,
            # The mock row must credit the calling operator (JWT sub = username)
            # just like the real Twilio bridge does, or dev calls never appear
            # on the analytics operator leaderboard.
            operator_id=current_user.get("username"),
            callback_obligation_id=req.callback_obligation_id,
            to_number=req.to_number,
            dial_mode=req.dial_mode if req.dial_mode in ("queue", "adhoc", "direct") else "queue",
            queue_mode=req.queue_mode,
            queue_owner_operator_id=req.queue_owner_operator_id,
            queue_list_id=req.queue_list_id,
        )
    except CampaignDispatchSkipped as exc:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=create_problem_detail(
                409,
                "https://dba-system.example.com/errors/campaign-contact-ineligible",
                "Contact Skipped",
                exc.detail,
                request.url.path,
            ),
        )
    except CommunicationSuppressed as exc:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail=create_problem_detail(
                403,
                "https://dba-system.example.com/errors/communication-suppressed",
                "Communication Suppressed",
                exc.detail,
                request.url.path,
            ),
        )
    except ObligationForbidden as exc:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail=create_problem_detail(
                403, "https://dba-system.example.com/errors/forbidden",
                "Forbidden", str(exc), request.url.path,
            ),
        )
    except ObligationNotFound as exc:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=create_problem_detail(
                404, "https://dba-system.example.com/errors/not-found",
                "Resource Not Found", str(exc), request.url.path,
            ),
        )
    except ObligationConflict as exc:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=create_problem_detail(
                409, "https://dba-system.example.com/errors/callback-conflict",
                "Callback Conflict", str(exc), request.url.path,
            ),
        )
    except ObligationInvalid as exc:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail=create_problem_detail(
                422, "https://dba-system.example.com/errors/validation-error",
                "Validation Error", str(exc), request.url.path,
            ),
        )


@router.post("/mock-call/{call_sid}/end")
async def end_mock_call(
    call_sid: str,
    request: Request,
    simulated_result: Optional[str] = Query(None),
    current_user: dict = Depends(require_not_demo),
):
    """Simulated provider call-end for dev mock calls; releases confirmed reservations."""
    service = CallService(get_db(request))
    try:
        return await service.end_mock_call(call_sid, simulated_result=simulated_result)
    except ObligationNotFound as exc:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=create_problem_detail(
                404, "https://dba-system.example.com/errors/not-found",
                "Resource Not Found", "Mock call not found.", request.url.path,
            ),
        )

@router.post("/calls/attribute")
async def attribute_inbound_call(
    req: AttributeCallRequest,
    request: Request,
    current_user: dict = Depends(get_current_user),
):
    """
    Attribute an answered inbound call to the operator who accepted it.

    Inbound call_logs rows are created without an operator (the webhook
    cannot know who answers), so the accepting operator's browser calls this
    right after accept. Idempotent: the first acceptor wins; already-
    attributed calls are returned as-is.
    Protected: a valid operator JWT is required (P0-4).
    """
    service = CallService(get_db(request))
    result = await service.attribute_inbound_call(
        call_sid=req.call_sid,
        operator_id=current_user.get("username"),
        organization_id=current_user.get("organization_id"),
        operator_uuid=current_user.get("operator_id"),
    )
    if result is None:
        raise not_found("Call log entry not found.", instance=request.url.path)
    if result["status"] == "not_inbound":
        raise HTTPException(
            status_code=400,
            detail=create_problem_detail(
                status_code=400,
                error_type="https://dba-system.example.com/errors/invalid-call-direction",
                title="Invalid Call Direction",
                detail="Only inbound calls can be attributed to the answering operator.",
                instance=request.url.path,
            ),
        )
    if result["status"] == "org_mismatch":
        raise HTTPException(
            status_code=403,
            detail=create_problem_detail(
                status_code=403,
                error_type="https://dba-system.example.com/errors/call-org-mismatch",
                title="Organization Mismatch",
                detail="This inbound call belongs to another organization.",
                instance=request.url.path,
            ),
        )
    return result


@router.post("/disposition-cleanup")
async def disposition_cleanup(
    req: DispositionCleanupRequest,
    request: Request,
    current_user: dict = Depends(require_not_demo),
):
    """
    Called after dispositioning. If disposition is No Answer,
    purges audio from Twilio storage to keep costs at zero.
    Protected: this is a destructive purge, so a valid operator JWT is
    required (P0-4).
    """
    if req.disposition not in VALID_DISPOSITIONS:
        raise HTTPException(
            status_code=400,
            detail=f"Invalid disposition '{req.disposition}'. Valid: {sorted(VALID_DISPOSITIONS)}",
        )

    service = CallService(get_db(request))
    return await service.apply_disposition(req.call_sid, req.disposition)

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
    # 1. Resolve the operator JWT from the query param (HTML5 audio tag)
    #    or the Authorization header.
    auth_token = token
    if not auth_token:
        auth_header = request.headers.get("Authorization")
        if auth_header and auth_header.startswith("Bearer "):
            auth_token = auth_header.split(" ")[1]

    # 2. Validate the JWT signature/expiry — token presence alone is not
    #    authentication (P0-3). Expired or forged tokens are rejected.
    if not auth_token:
        raise HTTPException(
            status_code=401,
            detail=create_problem_detail(
                status_code=401,
                error_type="https://dba-system.example.com/errors/auth-failed",
                title="Authentication Failed",
                detail="Missing or invalid Authorization token.",
                instance=f"/api/twilio/recordings/{recording_sid}/audio",
            ),
        )

    is_valid, _, _ = AuthService.verify_token(auth_token)
    if not is_valid:
        raise HTTPException(
            status_code=401,
            detail=create_problem_detail(
                status_code=401,
                error_type="https://dba-system.example.com/errors/auth-failed",
                title="Authentication Failed",
                detail="Missing or invalid Authorization token.",
                instance=f"/api/twilio/recordings/{recording_sid}/audio",
            ),
        )
    try:
        payload = AuthService.decode_token(auth_token)
    except Exception:
        payload = {}

    # 2b. Live operator reload (Task 0.8 §10): a deactivated/deleted account
    #     must not keep streaming recordings with an existing session token.
    db = get_db(request)
    token_sub = payload.get("sub") if isinstance(payload, dict) else None
    operator_row = await db.fetchrow(
        """
        SELECT id, username, role, organization_id, is_active,
               prospect_dialer_access, agent_dialer_access, buyer_dialer_access,
               training_required, training_qualified_at,
               training_requalification_required
        FROM operators
        WHERE LOWER(username) = LOWER($1) AND deleted_at IS NULL
        """,
        str(token_sub or ""),
    )
    if operator_row is None or not bool(operator_row.get("is_active")):
        raise HTTPException(
            status_code=401,
            detail=create_problem_detail(
                status_code=401,
                error_type="https://dba-system.example.com/errors/auth-failed",
                title="Authentication Failed",
                detail="Account is inactive or no longer exists.",
                instance=f"/api/twilio/recordings/{recording_sid}/audio",
            ),
        )
    recording_instance = f"/api/twilio/recordings/{recording_sid}/audio"
    if not AuthService.token_operator_id_matches(payload, operator_row["id"]):
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail=create_problem_detail(
                status_code=401,
                error_type="https://dba-system.example.com/errors/auth-failed",
                title="Authentication Failed",
                detail="Token identity does not match the active account.",
                instance=recording_instance,
            ),
        )
    # Phase 5F.1A: this alternate token entry point must enforce the same
    # fail-closed live organization boundary as core.deps.get_current_user.
    try:
        organization = await load_eligible_operator_organization(
            db, operator_row.get("organization_id")
        )
    except OrganizationRequiredError:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail=create_problem_detail(
                status_code=403,
                error_type=ORG_REQUIRED_ERROR_TYPE,
                title="Organization Assignment Required",
                detail="This account is not assigned to an active organization.",
                instance=recording_instance,
            ),
        )
    except OrganizationPendingError as exc:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail=create_problem_detail(
                status_code=403,
                error_type=ORG_PENDING_ERROR_TYPE,
                title="Organization Pending Activation",
                detail="Organization pending activation",
                instance=recording_instance,
            ) | {"organization_name": exc.organization_name},
        )
    identity = {
        "operator_id": operator_row["id"],
        "username": operator_row.get("username") or token_sub,
        "role": operator_row.get("role"),
        "organization_id": operator_row.get("organization_id"),
        "prospect_dialer_access": bool(operator_row.get("prospect_dialer_access", 0)),
        "agent_dialer_access": bool(operator_row.get("agent_dialer_access", 0)),
        "buyer_dialer_access": bool(operator_row.get("buyer_dialer_access", 0)),
    }

    # Live DBA Academy eligibility: mirror core.deps.get_current_user. This
    # recording proxy path is not on the training allowlist, so a restricted
    # operator is denied before any provider retrieval.
    training_required = bool(operator_row.get("training_required", 0))
    training_qualified_at = operator_row.get("training_qualified_at")
    training_requalification_required = bool(
        operator_row.get("training_requalification_required", 0)
    )
    if is_training_restricted(
        operator_row.get("role"),
        training_required,
        training_qualified_at,
        training_requalification_required,
    ):
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail=create_problem_detail(
                status_code=403,
                error_type="https://dba-system.example.com/errors/training-required",
                title="Training Required",
                detail=(
                    "Complete your required DBA Academy training before "
                    "accessing production features."
                ),
                instance=recording_instance,
            ),
        )
    if is_training_org(identity.get("organization_id")):
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail=create_problem_detail(
                status_code=403,
                error_type="https://dba-system.example.com/errors/training-restricted",
                title="Training Mode Restricted",
                detail="This action is unavailable in training mode.",
                instance=recording_instance,
            ),
        )

    # Demo accounts are read-only: never proxy Twilio recordings (which would
    # also expose shared-pool recordings via the NULL-org fallback below).
    # Use the live organization eligibility row so a flagged demo organization
    # is covered even if its id is not the canonical seeded demo org id.
    if (
        bool(organization.get("is_demo", 0))
        or organization.get("id") == DEMO_ORG_ID
        or identity.get("organization_id") == DEMO_ORG_ID
    ):
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail=create_problem_detail(
                status_code=403,
                error_type="https://dba-system.example.com/errors/demo-restricted",
                title="Demo Account Restricted",
                detail="This action is disabled for the read-only demo account.",
                instance=recording_instance,
            ),
        )

    # Forward Range header if browser is seeking through the audio
    range_header = request.headers.get("range") if "range" in request.headers else None

    if not get_twilio_service().is_configured():
        raise not_found(
            detail="Recording not available (Twilio not configured).",
            instance=f"/api/twilio/recordings/{recording_sid}/audio",
        )

    # 2c. Recording visibility (Task 0.8 §11): mirror the call-log visibility
    #     rules — organization boundary, domain scope (prospect/agent/buyer)
    #     and employee/manager/admin call-ownership scoping.
    log_row = await db.fetchrow(
        "SELECT lead_id, agent_id, buyer_id, operator_id, organization_id, "
        "initiated_by_operator_id, answered_by_operator_id "
        "FROM call_logs WHERE recording_sid = $1",
        recording_sid,
    )
    if log_row is None:
        raise not_found(
            detail="Recording not found or not available.",
            instance=f"/api/twilio/recordings/{recording_sid}/audio",
        )
    log = dict(log_row)
    is_unlinked = not any(log.get(k) for k in ("lead_id", "agent_id", "buyer_id"))
    if is_unlinked and identity.get("role") != ROLE_ADMIN:
        # Communication assignment or a historical operator tag does not grant
        # access to unknown/unlinked recordings; they require admin review.
        raise not_found(
            detail="Recording not found or not available.",
            instance=f"/api/twilio/recordings/{recording_sid}/audio",
        )
    if log.get("buyer_id") and not has_buyer_access(identity):
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail=create_problem_detail(
                status_code=403,
                error_type="https://dba-system.example.com/errors/forbidden",
                title="Forbidden",
                detail="You do not have buyer dialer access. Contact your administrator.",
                instance=f"/api/twilio/recordings/{recording_sid}/audio",
            ),
        )
    if log.get("lead_id") and not has_prospect_access(identity):
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail=create_problem_detail(
                status_code=403,
                error_type="https://dba-system.example.com/errors/forbidden",
                title="Forbidden",
                detail="You do not have prospect dialer access. Contact your administrator.",
                instance=f"/api/twilio/recordings/{recording_sid}/audio",
            ),
        )
    if log.get("agent_id") and not has_agent_access(identity):
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail=create_problem_detail(
                status_code=403,
                error_type="https://dba-system.example.com/errors/forbidden",
                title="Forbidden",
                detail="You do not have agent dialer access. Contact your administrator.",
                instance=f"/api/twilio/recordings/{recording_sid}/audio",
            ),
        )
    caller_org = identity.get("organization_id")
    if caller_org:
        log_org = log.get("organization_id")
        if log_org and log_org != caller_org:
            raise not_found(
                detail="Recording not found or not available.",
                instance=f"/api/twilio/recordings/{recording_sid}/audio",
            )
        entity_table = (
            "leads" if log.get("lead_id") else
            "agents" if log.get("agent_id") else
            "buyers" if log.get("buyer_id") else None
        )
        entity_id = log.get("lead_id") or log.get("agent_id") or log.get("buyer_id")
        if entity_table and entity_id:
            entity_row = await db.fetchrow(
                f"SELECT organization_id FROM {entity_table} WHERE id = $1",
                entity_id,
            )
            entity_org = dict(entity_row).get("organization_id") if entity_row else None
            if entity_row is not None and entity_org is not None and entity_org != caller_org:
                raise not_found(
                    detail="Recording not found or not available.",
                    instance=f"/api/twilio/recordings/{recording_sid}/audio",
                )
        elif identity.get("role") == ROLE_ADMIN:
            # Unknown/unlinked admin review requires a verifiable tenant match;
            # org admins must not fall through to cross-org unlinked audio.
            if not log_org:
                raise not_found(
                    detail="Recording not found or not available.",
                    instance=f"/api/twilio/recordings/{recording_sid}/audio",
                )
    if identity["role"] != ROLE_ADMIN:
        allowed_ids = await get_scoped_operator_ids(identity, db)
        if allowed_ids is not None:
            allowed_usernames: set[str] = set()
            if allowed_ids:
                username_rows = await db.fetch(
                    "SELECT username FROM operators WHERE id = ANY($1)",
                    allowed_ids,
                )
                allowed_usernames = {
                    dict(r).get("username") for r in username_rows if r.get("username")
                }
            uuid_allowed = (
                log.get("initiated_by_operator_id") in set(allowed_ids)
                or log.get("answered_by_operator_id") in set(allowed_ids)
            )
            if not uuid_allowed and log.get("operator_id") not in allowed_usernames:
                raise not_found(
                    detail="Recording not found or not available.",
                    instance=f"/api/twilio/recordings/{recording_sid}/audio",
                )

    status_code, content = await get_twilio_service().fetch_recording_audio(
        recording_sid, range_header=range_header
    )
    if status_code not in (200, 206):
        raise HTTPException(
            status_code=status_code,
            detail=create_problem_detail(
                status_code=status_code,
                error_type="https://dba-system.example.com/errors/internal",
                title="Upstream Error",
                detail="Failed to fetch recording from Twilio.",
                instance=f"/api/twilio/recordings/{recording_sid}/audio",
            ),
        )

    return Response(
        content=content,
        status_code=status_code,
        media_type="audio/mpeg",
        headers={"Accept-Ranges": "bytes"}
    )

@router.post("/webhooks/amd")
async def amd_webhook(
    request: Request,
    _verified: None = Depends(verify_twilio_signature),
):
    """
    Twilio posts here asynchronously when Answering Machine Detection determines
    if a human or machine answered the call.
    PUBLIC (Twilio-originated): X-Twilio-Signature verified (P1-1).
    """
    form_data = await request.form()
    # P2-7: no payload logging (PII) — CallSid only.
    logger.info(f"AMD callback received (CallSid: {form_data.get('CallSid')})")

    answered_by = form_data.get("AnsweredBy", "")
    call_sid = form_data.get("CallSid")

    lead_id = request.query_params.get("lead_id")
    agent_id = request.query_params.get("agent_id")
    buyer_id = request.query_params.get("buyer_id")
    dial_mode = request.query_params.get("dial_mode")

    service = CallService(get_db(request))
    await service.handle_amd(
        answered_by=answered_by,
        call_sid=call_sid,
        lead_id=lead_id,
        agent_id=agent_id,
        buyer_id=buyer_id,
        dial_mode=dial_mode,
    )

    return Response(content="<Response></Response>", media_type="application/xml")


@router.post("/webhooks/call-status")
async def call_status_webhook(
    request: Request,
    _verified: None = Depends(verify_twilio_signature),
):
    """
    Twilio call-status callback for the dialed customer leg.

    When the auto-TTS voicemail drop is enabled the customer participant is
    created with end_conference_on_exit=false so the drop cannot tear the
    conference (and the playing <Say>) down mid-message. This callback ends
    the conference once the customer leg completes (human hangup, or the
    drop's <Hangup/>), releasing the operator. See handle_customer_call_status.
    PUBLIC (Twilio-originated): X-Twilio-Signature verified (P1-1).
    """
    form_data = await request.form()
    # P2-7: no payload logging (PII) — CallSid only.
    logger.info(f"Call-status callback received (CallSid: {form_data.get('CallSid')})")

    service = CallService(get_db(request))
    await service.handle_customer_call_status(
        call_id=request.query_params.get("call_id"),
        call_sid=form_data.get("CallSid"),
        call_status=form_data.get("CallStatus"),
        # Real talk time for the outbound leg (seconds); 0 when absent.
        call_duration=int(form_data.get("CallDuration", 0) or 0),
    )

    return Response(content="<Response></Response>", media_type="application/xml")
