"""
backend/communications/router.py

FastAPI router for Outbound Communications & Drip Scheduling.
Implements RFC 7807 Problem Details for error responses.

Based on SYSTEM_DESIGN.md Section 3.7:
- GET /api/leads/{id}/communications (Protected)
- POST /api/leads/{id}/drip (Protected)
- GET /api/drip/{lead_id} (Protected)
"""

from __future__ import annotations

import uuid
from datetime import datetime, timezone
from fastapi import APIRouter, Depends, HTTPException, status, Request
import asyncpg

from auth.service import AuthService
from communications.schemas import (
    CommunicationsResponse,
    DripScheduleRequest,
    DripScheduleResponse,
    DripTimelineResponse,
    DripActionResponse,
)
from communications.templates import get_email_links, get_sms_links


router = APIRouter(prefix="/api", tags=["communications"])


def get_db(request: Request) -> asyncpg.Connection:
    """Get database connection from app state."""
    return request.app.state.db


def get_current_user(request: Request) -> dict:
    """
    Dependency that validates JWT token and returns the current user.
    Raises 401 if token is missing, invalid, or expired.
    """
    auth_header = request.headers.get("Authorization")
    
    if not auth_header or not auth_header.startswith("Bearer "):
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail={
                "type": "https://dba-system.example.com/errors/auth-failed",
                "title": "Authentication Failed",
                "status": 401,
                "detail": "Missing or invalid Authorization header.",
                "instance": request.url.path,
            },
            headers={"WWW-Authenticate": "Bearer"},
        )
    
    token = auth_header.replace("Bearer ", "")
    
    is_valid, error_type, error_detail = AuthService.verify_token(token)
    
    if not is_valid:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail={
                "type": error_type,
                "title": "Authentication Failed",
                "status": 401,
                "detail": error_detail,
                "instance": request.url.path,
            },
            headers={"WWW-Authenticate": "Bearer"},
        )
    
    payload = AuthService.decode_token(token)
    return {"username": payload.get("sub", "unknown")}


async def _get_lead_or_404(db: asyncpg.Connection, lead_id: str) -> dict:
    # PostgreSQL Conversion: Use fetchrow and $1
    row = await db.fetchrow(
        "SELECT * FROM leads WHERE id = $1 AND deleted_at IS NULL",
        lead_id
    )
    
    if row is None:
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
    
    return dict(row)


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
    db: asyncpg.Connection = Depends(get_db),
    current_user: dict = Depends(get_current_user),
) -> CommunicationsResponse:
    """
    Get outbound communication links (mailto: and sms:) for a lead.
    
    Returns email_links and sms_links arrays with pre-built URLs.
    - mailto: subject and body are URL-encoded
    - sms: body is URL-encoded and truncated to 160 characters maximum
    """
    # Fetch lead to build template data
    lead = await _get_lead_or_404(db, lead_id)
    
    # Build lead data for template interpolation
    lead_data = {
        "address": lead.get("address", ""),
        "listed_price": lead.get("listed_price", 0),
        "seller_name": "Seller",  # Could be extended to store seller name
        "seller_email": "seller@example.com",  # Could be extended
        "seller_phone": "+15551234567",  # Could be extended
        "agent_name": current_user.get("username", "Agent"),
        "agent_phone": "555-123-4567",
        "city": "New York",  # Could be extracted from address
        "offer_amount": f"${lead.get('listed_price', 0):,}",
    }
    
    email_links = get_email_links(lead_data)
    sms_links = get_sms_links(lead_data)
    
    return CommunicationsResponse(
        lead_id=lead_id,
        email_links=email_links,
        sms_links=sms_links,
    )


# ==============================================================================
# POST /api/leads/{id}/drip
# ==============================================================================

@router.post(
    "/leads/{lead_id}/drip",
    response_model=DripScheduleResponse,
    status_code=status.HTTP_201_CREATED,
    responses={
        401: {"description": "Authentication required"},
        404: {"description": "Lead not found"},
        422: {"description": "Validation error"},
    },
)
async def schedule_drip(
    lead_id: str,
    schedule_request: DripScheduleRequest,
    request: Request,
    db: asyncpg.Connection = Depends(get_db),
    current_user: dict = Depends(get_current_user),
) -> DripScheduleResponse:
    
    await _get_lead_or_404(db, lead_id)
    
    drip_ids: list[str] = []
    now = datetime.now(timezone.utc).isoformat()
    
    for action in schedule_request.actions:
        action_id = str(uuid.uuid4())
        
        # PostgreSQL Conversion: ? to $1..$6, removed tuple, removed db.commit()
        await db.execute(
            """
            INSERT INTO drip_actions (id, lead_id, action_type, template_key, scheduled_at, created_at)
            VALUES ($1, $2, $3, $4, $5, $6)
            """,
            action_id, lead_id, action.type, action.template_key, action.scheduled_at, now
        )
        
        drip_ids.append(action_id)
    
    return DripScheduleResponse(drip_ids=drip_ids)


# ==============================================================================
# GET /api/drip/{lead_id}
# ==============================================================================

@router.get(
    "/drip/{lead_id}",
    response_model=DripTimelineResponse,
    responses={
        401: {"description": "Authentication required"},
    },
)
async def get_drip_timeline(
    lead_id: str,
    request: Request,
    db: asyncpg.Connection = Depends(get_db),
    current_user: dict = Depends(get_current_user),
) -> DripTimelineResponse:
    
    # PostgreSQL Conversion: Use fetch() and $1
    rows = await db.fetch(
        """
        SELECT id, action_type, template_key, scheduled_at, executed_at
        FROM drip_actions
        WHERE lead_id = $1
        ORDER BY scheduled_at ASC
        """,
        lead_id
    )
    
    now = datetime.now(timezone.utc)
    actions: list[DripActionResponse] = []
    
    for row in rows:
        scheduled_at = datetime.fromisoformat(row["scheduled_at"].replace("Z", "+00:00"))
        is_past_due = scheduled_at < now and row["executed_at"] is None
        
        actions.append(DripActionResponse(
            id=row["id"], action_type=row["action_type"], template_key=row["template_key"],
            scheduled_at=row["scheduled_at"], executed_at=row["executed_at"], is_past_due=is_past_due,
        ))
    
    return DripTimelineResponse(lead_id=lead_id, actions=actions)