# backend/documenso/router.py
"""
FastAPI router for the Documenso offer endpoints.

Thin HTTP layer: request parsing and OfferError -> HTTPException mapping
only. All lead/party resolution, rendering, dispatch, and webhook
processing live in documenso/service.py (OfferService).
"""

from fastapi import APIRouter, Depends, HTTPException, Request

from core.deps import get_db, get_current_user
from .schemas import DraftOfferRequest, SendOfferRequest
from .service import OfferService, OfferError

router = APIRouter(prefix="/api/documenso", tags=["documenso"])


@router.post("/draft-offer")
async def draft_offer(
    req: DraftOfferRequest,
    request: Request,
    current_user: dict = Depends(get_current_user),
):
    """
    Review-and-Trigger draft path: compile the Jinja HTML, render a flat PDF
    in RAM via WeasyPrint, and email it as a Resend attachment directly to the
    listing agent. This route never calls Documenso, never extracts placeholder
    positions, and never writes `documenso_document_id`.
    Protected: dispatches real email from the company domain (P0-1).
    """
    service = OfferService(get_db(request))
    try:
        return await service.send_draft_offer(req)
    except OfferError as e:
        raise HTTPException(status_code=e.status_code, detail=e.detail)


@router.post("/send-offer")
async def send_offer(
    req: SendOfferRequest,
    request: Request,
    current_user: dict = Depends(get_current_user),
):
    """
    Official signature path: render the token-bearing contract, extract
    placeholder positions, and dispatch the Documenso envelope with a dynamic
    recipient array (Buyer r1 + Seller r2, plus Agent r3 iff
    require_agent_signature). The model validator has already guaranteed agent
    identity is present when the flag is set.
    Protected: dispatches legally-binding e-signature envelopes (P0-1).
    """
    service = OfferService(get_db(request))
    try:
        return await service.send_offer(req)
    except OfferError as e:
        raise HTTPException(status_code=e.status_code, detail=e.detail)


@router.post("/webhook")
async def documenso_webhook(request: Request):
    """
    Receives webhook events from Documenso (such as document completion)
    and updates the lead's kanban stage to 'Under Contract'.
    """
    try:
        body = await request.json()
    except Exception:
        return {"status": "ignored", "reason": "invalid json"}

    service = OfferService(get_db(request))
    await service.handle_webhook(body)

    # Immediately acknowledge receipt with 200 OK to prevent timeout retries
    return {"status": "success"}
