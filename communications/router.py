"""
backend/communications/router.py

FastAPI router for Outbound Communications.
Implements RFC 7807 Problem Details for error responses.

Based on SYSTEM_DESIGN.md Section 3.7:
- GET /api/leads/{id}/communications (Protected)
- POST /api/communications/eligibility (Protected)
- GET/POST /api/communications/suppressions (Admin)
- POST /api/communications/suppressions/{id}/revoke (Admin, org-scoped)
- POST /api/communications/consents (Admin)
- GET /api/communications/policy (Protected)

Thin HTTP layer: all SQL and template-context assembly live in
communications/service.py.
"""

from __future__ import annotations

from fastapi import APIRouter, Depends, HTTPException, status, Request

from core.deps import get_db, get_current_user, require_admin, require_prospect_access
from communications.schemas import (
    CommunicationPolicyResponse,
    CommunicationsResponse,
    ConsentCreateRequest,
    ConsentResponse,
    EligibilityCheckRequest,
    EligibilityCheckResponse,
    SuppressionCreateRequest,
    SuppressionItem,
    SuppressionListResponse,
    SuppressionRevokeRequest,
    SuppressionRevokeResponse,
)
from communications.service import (
    CommunicationGovernanceError,
    CommunicationService,
)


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
    current_user: dict = Depends(require_prospect_access),
) -> CommunicationsResponse:
    """
    Get outbound communication links (mailto: and sms:) for a lead.

    Prospect-scoped (admins bypass): seller/lead contact links are not exposed
    to agent-only or buyer-only employees (Task 0.8 §11).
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

# ── Communication eligibility / suppression / consent (task 0.2) ───────────


def _raise_governance_error(exc: Exception, instance: str) -> None:
    from core.errors import problem as _problem

    raise HTTPException(
        status_code=exc.status_code,
        detail=_problem(
            exc.status_code,
            exc.error_type,
            exc.title,
            exc.detail,
            instance,
        ),
    )


@router.post(
    "/communications/eligibility",
    response_model=EligibilityCheckResponse,
    summary="Evaluate outbound communication eligibility for a recipient",
)
async def check_communication_eligibility(
    payload: EligibilityCheckRequest,
    request: Request,
    current_user: dict = Depends(get_current_user),
) -> EligibilityCheckResponse:
    """Return a safe eligibility decision (reason + message, no PII)."""
    service = CommunicationService(get_db(request))
    result = await service.evaluate_for_user(
        current_user,
        channel=payload.channel,
        purpose=payload.purpose,
        entity_type=payload.entity_type,
        entity_id=payload.entity_id,
        email=payload.email,
        phone=payload.phone,
        is_test=payload.is_test,
    )
    return EligibilityCheckResponse(**result)


@router.get(
    "/communications/suppressions",
    response_model=SuppressionListResponse,
    summary="List active communication suppressions (admin)",
)
async def list_communication_suppressions(
    request: Request,
    current_user: dict = Depends(require_admin),
) -> SuppressionListResponse:
    service = CommunicationService(get_db(request))
    items = await service.list_suppressions(current_user.get("organization_id"))
    return SuppressionListResponse(items=items, total=len(items))


@router.post(
    "/communications/suppressions",
    response_model=SuppressionItem,
    status_code=status.HTTP_201_CREATED,
    summary="Record a communication suppression (admin)",
)
async def create_communication_suppression(
    payload: SuppressionCreateRequest,
    request: Request,
    current_user: dict = Depends(require_admin),
) -> SuppressionItem:
    service = CommunicationService(get_db(request))
    try:
        created = await service.create_suppression(current_user, payload.model_dump())
    except CommunicationGovernanceError as exc:
        _raise_governance_error(exc, request.url.path)
    return SuppressionItem(**created)


@router.post(
    "/communications/suppressions/{suppression_id}/revoke",
    response_model=SuppressionRevokeResponse,
    summary="Revoke a communication suppression (org admin or explicit global authority)",
)
async def revoke_communication_suppression(
    suppression_id: str,
    payload: SuppressionRevokeRequest,
    request: Request,
    current_user: dict = Depends(get_current_user),
) -> SuppressionRevokeResponse:
    service = CommunicationService(get_db(request))
    try:
        result = await service.revoke_suppression(
            current_user,
            suppression_id,
            reason=payload.reason,
            scope=payload.scope,
        )
    except CommunicationGovernanceError as exc:
        _raise_governance_error(exc, request.url.path)
    return SuppressionRevokeResponse(**result)


@router.post(
    "/communications/consents",
    response_model=ConsentResponse,
    status_code=status.HTTP_201_CREATED,
    summary="Record explicit consent evidence (admin)",
)
async def record_communication_consent(
    payload: ConsentCreateRequest,
    request: Request,
    current_user: dict = Depends(require_admin),
) -> ConsentResponse:
    service = CommunicationService(get_db(request))
    try:
        created = await service.record_consent(current_user, payload.model_dump())
    except CommunicationGovernanceError as exc:
        _raise_governance_error(exc, request.url.path)
    return ConsentResponse(**created)


@router.get(
    "/communications/policy",
    response_model=CommunicationPolicyResponse,
    summary="Configurable communication policy flags and outstanding decisions",
)
async def get_communication_policy(
    current_user: dict = Depends(get_current_user),
) -> CommunicationPolicyResponse:
    info = CommunicationService.policy_info()
    return CommunicationPolicyResponse(**info)
