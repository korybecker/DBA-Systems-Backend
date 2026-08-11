"""
backend/communications/router.py

FastAPI router for Outbound Communications.
Implements RFC 7807 Problem Details for error responses.

Based on SYSTEM_DESIGN.md Section 3.7:
- GET /api/leads/{id}/communications (Protected)

Thin HTTP layer: all SQL and template-context assembly live in
communications/service.py.
"""

from __future__ import annotations

from fastapi import APIRouter, Depends, HTTPException, status, Request

from core.deps import get_db, get_current_user
from communications.schemas import CommunicationsResponse
from communications.service import CommunicationService


router = APIRouter(prefix="/api", tags=["communications"])


async def _get_lead_or_404(
    service: CommunicationService,
    lead_id: str,
    organization_id: str | None = None,
) -> dict:
    lead = await service.get_lead(lead_id, organization_id=organization_id)

    if lead is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail={
                "type": "https://dba-system.example.com/errors/not-found",
                "title": "Resource Not Found",
                "status": 404,
                "detail": f"Lead with id '{lead_id}' not found.",
                "instance": f"/api/leads/{lead_id}",
            },
        )

    return lead


# ==============================================================================
# GET /api/leads/{id}/communications
# ==============================================================================

@router.get(
    "/leads/{lead_id}/communications",
    response_model=CommunicationsResponse,
    responses={
        401: {"description": "Authentication required"},
        404: {"description": "Lead not found"},
    },
)
async def get_communications(
    lead_id: str,
    request: Request,
    current_user: dict = Depends(get_current_user),
) -> CommunicationsResponse:
    """
    Get outbound communication links (mailto: and sms:) for a lead.

    Returns email_links and sms_links arrays with pre-built URLs.
    - mailto: subject and body are URL-encoded
    - sms: body is URL-encoded and truncated to 160 characters maximum
    """
    service = CommunicationService(get_db(request))
    lead = await _get_lead_or_404(service, lead_id, current_user.get("organization_id"))

    links = service.build_communication_links(
        lead, username=current_user.get("username", "Agent")
    )

    return CommunicationsResponse(
        lead_id=lead_id,
        email_links=links["email_links"],
        sms_links=links["sms_links"],
    )
