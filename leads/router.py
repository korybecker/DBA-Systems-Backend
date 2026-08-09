"""
backend/leads/router.py

FastAPI router for leads endpoints.
Implements RFC 7807 Problem Details for error responses.

Based on SYSTEM_DESIGN.md contracts:
- POST /api/webhook/ingest (Public)
- POST /api/leads/import (Protected, bulk CSV import)
- GET /api/leads (Protected)
- GET /api/leads/{id} (Protected)
- PATCH /api/leads/{id}/stage (Protected)
- PATCH /api/leads/{id} (Protected)
- PATCH /api/leads/{id}/submit (Protected)
- GET /api/leads/export (Protected)

Updated for Off-Market & Campaign List architecture.
"""

from __future__ import annotations

import csv
import io
import json
import math
import uuid
from datetime import datetime, timezone
from typing import Optional
from pydantic import BaseModel

from fastapi import APIRouter, Depends, HTTPException, status, Request, Query
from fastapi.responses import JSONResponse, Response, StreamingResponse
import asyncpg

from auth.service import AuthService
from leads.schemas import (
    WebhookIngestRequest,
    WebhookIngestResponse,
    LeadResponse,
    LeadListResponse,
    LeadStageUpdateRequest,
    LeadUpdateRequest,
    LeadSubmitResponse,
    LeadCreateRequest,
    BulkImportRequest,
    BulkImportResponse,
    VALID_KANBAN_STAGES,
)
from leads.service import LeadService
from agents.service import AgentService


router = APIRouter(prefix="/api", tags=["leads"])

class BulkActionRequest(BaseModel):
    ids: list[str]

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

    # Return the decoded payload so downstream handlers can attribute
    # activity to the operator (JWT `sub` = username) for analytics.
    payload = AuthService.decode_token(token)
    return {"authenticated": True, "sub": payload.get("sub")}


def create_error_response(
    status_code: int,
    error_type: str,
    title: str,
    detail: str,
    instance: str
) -> JSONResponse:
    """Create an RFC 7807 Problem Details error response."""
    return JSONResponse(
        status_code=status_code,
        content={
            "type": error_type,
            "title": title,
            "status": status_code,
            "detail": detail,
            "instance": instance,
        }
    )


# ==============================================================================
# PUBLIC WEBHOOK ENDPOINT
# ==============================================================================

@router.post(
    "/webhook/ingest",
    response_model=WebhookIngestResponse,
    status_code=status.HTTP_201_CREATED,
    summary="Ingest a new lead from bookmarklet",
    description="Public endpoint for operator-executed bookmarklet to submit listing data."
)
async def ingest_lead(
    request: Request,
    data: WebhookIngestRequest
):
    """
    POST /api/webhook/ingest

    Public endpoint (no auth required) that ingests a new lead.
    The lead is placed in 'Ingested' stage by default.

    Per SYSTEM_DESIGN.md Section 3.2:
    - Request: WebhookIngestRequest with source_url (nullable), address, listed_price (nullable), etc.
    - Response 201 Created with lead_id
    - Response 422 for validation errors
    """
    db = get_db(request)
    service = LeadService(db)

    # Convert Pydantic model to dict for service
    # Note: listed_price is already converted to cents (or None) by Pydantic validator
    # price_cuts needs to be converted to JSON string of cents
    lead_data = {
        "source_url": data.source_url,
        "address": data.address,
        "listed_price": data.listed_price,  # Already in cents (or None)
        "beds": data.beds,
        "baths": data.baths,
        "sqft": data.sqft,
        "year_built": data.year_built,
        "dom": data.dom,
        "price_cuts": json.dumps([int(round(p * 100)) for p in data.price_cuts]) if data.price_cuts else None,
        "raw_description": data.raw_description,
        "owner_name": data.owner_name,
        "owner_phone": data.owner_phone,
        "lead_source": data.lead_source,
        "agent_id": data.agent_id,
        # Only pass kanban_stage if explicitly set to "Agent Listing";
        # otherwise let create_lead default to "Ingested"
        "kanban_stage": data.kanban_stage if data.kanban_stage == "Agent Listing" else "Ingested",
    }

    # Resolve agent: if the payload contains agent details (name/email/phone)
    # but no explicit agent_id, look up or create the agent.
    #
    # Conflict resolution chain (first match wins) — guarantees the same
    # Zillow agent is never duplicated in the agents table, so every
    # scraped listing links to ONE agent record and all of them show up
    # together in agent details and the agent power dialer:
    #   1. Exact email match (bookmarklet emails are deterministic per agent)
    #   2. Normalized phone match (catches legacy/variant placeholder emails)
    #   3. Name match scoped to scraped agents (when no usable phone)
    if data.agent_id is None and data.agent_name and data.agent_email and data.agent_phone:
        agent_service = AgentService(db)

        # 1. Email identity. Include soft-deleted rows: the email column is
        #    UNIQUE across ALL rows, so a trashed agent re-scraped from a new
        #    listing must be restored and linked — never duplicated or crashed on.
        existing_agent = await agent_service.get_agent_by_email(data.agent_email, include_deleted=True)

        if existing_agent and existing_agent.get("deleted_at"):
            restored = await agent_service.restore_agent(existing_agent["id"])
            existing_agent = restored or existing_agent

        # 2. Phone identity (digit-normalized) for scrapes whose placeholder
        #    email differs from the stored one (e.g. legacy zpid-suffixed rows).
        if existing_agent is None:
            existing_agent = await agent_service.get_agent_by_phone(data.agent_phone)

        # 3. Name identity, scoped to scraped agents, when the scrape carries
        #    no usable phone ('N/A').
        if existing_agent is None:
            existing_agent = await agent_service.get_scraped_agent_by_name(data.agent_name)

        if existing_agent:
            # STRICT 1-TO-1 RELATIONSHIP:
            # If the agent already exists, we do nothing to their list assignment.
            lead_data["agent_id"] = existing_agent["id"]
        else:
            # 1. Parse City and State from the address (e.g., "123 Main St, Saint Louis, MO 63111")
            list_name = "Agent List - Unknown Market"
            if data.address and data.address != 'Address not available':
                parts = [p.strip() for p in data.address.split(',')]
                if len(parts) >= 3:
                    city = parts[-2].strip().title()
                    state_zip = parts[-1].strip()
                    state = state_zip.split(' ')[0].upper()
                    list_name = f"{city}, {state}"

            # 2. Check if this Agent Campaign List already exists
            list_id = await db.fetchval(
                "SELECT id FROM campaign_lists WHERE name = $1 AND list_type = 'AGENT'",
                list_name
            )

            # 3. If it doesn't exist, create it
            if not list_id:
                list_id = str(uuid.uuid4())
                now = datetime.now(timezone.utc).isoformat()
                await db.execute(
                    """
                    INSERT INTO campaign_lists (id, name, list_type, created_at)
                    VALUES ($1, $2, 'AGENT', $3)
                    """,
                    list_id, list_name, now
                )

            # 4. Create the new agent and assign them to this list
            new_agent_id = await agent_service.create_agent({
                "full_name": data.agent_name,
                "email": data.agent_email,
                "phone": data.agent_phone,
                "connection_status": "Cold",
                "list_id": list_id  # <--- Link the agent to the new market list!
            })
            lead_data["agent_id"] = new_agent_id

    lead_id = await service.create_lead(lead_data)

    return WebhookIngestResponse(lead_id=lead_id)


# ==============================================================================
# BULK CSV IMPORT ENDPOINT
# ==============================================================================

@router.post(
    "/leads/import",
    response_model=BulkImportResponse,
    status_code=status.HTTP_201_CREATED,
    summary="Bulk-import leads from CSV data",
    description=(
        "Creates a campaign list and bulk-inserts leads as 'Prospect' in "
        "a single transaction. Rolls back entirely if any lead fails validation."
    )
)
async def bulk_import_leads(
    request: Request,
    data: BulkImportRequest,
    current_user: dict = Depends(get_current_user),
):
    # --- SURGICAL LOGGING (Remove later) ---
    raw_body = await request.body()
    print("====== [ROUTE ENTRY] RAW REQUEST BODY ======")
    print(raw_body.decode('utf-8')[:1000]) # Print first 1000 chars just in case it's huge
    print("============================================")
    # ---------------------------------------
    """
    POST /api/leads/import

    Protected endpoint requiring JWT authentication.

    Per SYSTEM_DESIGN.md Section 3.3:
    - Creates a campaign_lists record with the supplied list_name
    - Bulk-inserts all leads in a single transaction
    - Each lead enters 'Prospect' Kanban stage
    - If any lead fails validation, the entire batch is rolled back
    - Returns 201 Created with list_id, list_name, imported_count, lead_ids
    """
    db = get_db(request)
    service = LeadService(db)

    # Convert Pydantic models to dicts for the service layer
    leads_data = []
    for item in data.leads:
        lead_dict = {
            "source_url": item.source_url,
            "address": item.address,
            "listed_price": item.listed_price,  # Already in cents (or None)
            "owner_name": item.owner_name,
            "owner_phone": item.owner_phone,
            "lead_source": item.lead_source,
            "agent_id": item.agent_id,
            "beds": item.beds,
            "baths": item.baths,
            "sqft": item.sqft,
            "year_built": item.year_built,
            "dom": item.dom,
            "raw_description": item.raw_description,
        }
        leads_data.append(lead_dict)

    result = await service.bulk_import(data.list_name, leads_data)

    if result is None:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail={
                "type": "https://dba-system.example.com/errors/validation",
                "title": "Input Validation Failed",
                "status": 422,
                "detail": "Bulk import failed. The transaction has been rolled back. No leads were created.",
                "instance": "/api/leads/import",
            },
        )

    return BulkImportResponse(**result)


# ==============================================================================
# PROTECTED LEAD ENDPOINTS
# ==============================================================================

@router.get(
    "/leads",
    response_model=LeadListResponse,
    summary="List leads with optional stage filter and pagination",
)
async def list_leads(
    request: Request,
    current_user: dict = Depends(get_current_user),
    stage: Optional[str] = None,
    list_id: Optional[str] = None,
    agent_id: Optional[str] = None,
    page: int = 1,
    per_page: int = 50,
):
    """
    GET /api/leads

    Protected endpoint requiring JWT authentication.

    Per SYSTEM_DESIGN.md Section 3.4:
    - Query params: stage (filter), list_id (filter), page (default 1), per_page (default 50, max 100)
    - Response 200 OK with paginated list
    """
    db = get_db(request)
    service = LeadService(db)

    # Validate pagination params
    page = max(1, page)
    per_page = min(max(1, per_page), 100)

    leads, total = await service.get_leads(stage=stage, list_id=list_id, agent_id=agent_id, page=page, per_page=per_page)

    # Calculate pages
    pages = math.ceil(total / per_page) if total > 0 else 0

    # Convert to response models
    items = [LeadResponse(**lead) for lead in leads]

    return LeadListResponse(
        items=items,
        total=total,
        page=page,
        per_page=per_page,
        pages=pages,
    )


@router.get("/leads/export")
async def export_leads(
    request: Request,
    current_user: dict = Depends(get_current_user),
):
    """
    GET /api/leads/export

    Protected endpoint requiring JWT authentication.

    Per SYSTEM_DESIGN.md Section 3.4:
    - Response 200 OK with Content-Type: text/csv
    - CSV contains: address, listed_price, arv_override, kanban_stage,
      offer_submitted_at, contract_signed_at, estimated_repairs, motivation_level
    - Excludes leads where deleted_at IS NOT NULL
    """
    db = get_db(request)

    # Query all non-deleted leads
    cursor = await db.execute(
        """
        SELECT address, listed_price, arv_override, kanban_stage,
               offer_submitted_at, contract_signed_at, estimated_repairs, motivation_level
        FROM leads
        WHERE deleted_at IS NULL
        ORDER BY created_at DESC
        """
    )
    rows = await cursor.fetchall()

    # Create CSV output
    output = io.StringIO()
    writer = csv.writer(output)

    # Write header
    writer.writerow([
        "address", "listed_price", "arv_override", "kanban_stage",
        "offer_submitted_at", "contract_signed_at", "estimated_repairs", "motivation_level"
    ])

    # Write data rows (convert cents to dollars for price fields)
    for row in rows:
        writer.writerow([
            row["address"],
            row["listed_price"] / 100.0 if row["listed_price"] else "",
            row["arv_override"] / 100.0 if row["arv_override"] else "",
            row["kanban_stage"] or "",
            row["offer_submitted_at"] or "",
            row["contract_signed_at"] or "",
            row["estimated_repairs"] / 100.0 if row["estimated_repairs"] else "",
            row["motivation_level"] or ""
        ])

    # Generate filename with current date
    today = datetime.now(timezone.utc).strftime("%Y%m%d")
    filename = f"leads_export_{today}.csv"

    output.seek(0)
    return StreamingResponse(
        iter([output.getvalue()]),
        media_type="text/csv",
        headers={"Content-Disposition": f"attachment; filename={filename}"}
    )


@router.post(
    "/leads",
    response_model=LeadResponse,
    status_code=status.HTTP_201_CREATED,
    summary="Create a lead manually",
    description="Protected endpoint to manually create a lead from the UI."
)
async def create_lead(
    request: Request,
    data: LeadCreateRequest,
    current_user: dict = Depends(get_current_user),
):
    """
    POST /api/leads

    Protected endpoint requiring JWT authentication.
    Creates a new lead in the 'Ingested' kanban stage.
    """
    db = get_db(request)
    service = LeadService(db)

    lead_data = {
        "address": data.address,
        "listed_price": data.listed_price,
        "owner_name": data.owner_name,
        "owner_phone": data.owner_phone,
        "lead_source": data.lead_source,
        "agent_id": data.agent_id,
        "beds": data.beds,
        "baths": data.baths,
        "sqft": data.sqft,
        "year_built": data.year_built,
        "dom": data.dom,
        "raw_description": data.raw_description,
        "kanban_stage": "Ingested",
    }

    lead_id = await service.create_lead(lead_data)
    lead = await service.get_lead_by_id(lead_id)

    return LeadResponse(**lead)


@router.get(
    "/leads/trash",
    response_model=LeadListResponse,
    summary="List soft-deleted leads and prospects",
)
async def list_trashed_leads(
    request: Request,
    is_prospect: bool = Query(False, description="Filter for prospects vs leads"),
    page: int = Query(1, ge=1),
    per_page: int = Query(50, ge=1, le=100),
    current_user: dict = Depends(get_current_user),
):
    """
    GET /api/leads/trash
    List soft-deleted leads with pagination and database-level stage filtering.
    """
    db = get_db(request)
    service = LeadService(db)

    leads, total = await service.get_trashed_leads(is_prospect=is_prospect, page=page, per_page=per_page)
    pages = math.ceil(total / per_page) if total > 0 else 0
    items = [LeadResponse(**lead) for lead in leads]

    return LeadListResponse(
        items=items,
        total=total,
        page=page,
        per_page=per_page,
        pages=pages,
    )

@router.post("/leads/trash/bulk-restore", summary="Bulk restore trashed leads")
async def bulk_restore_leads(
    request: Request,
    data: BulkActionRequest,
    current_user: dict = Depends(get_current_user),
):
    db = get_db(request)
    service = LeadService(db)
    count = await service.bulk_restore(data.ids)
    return {"restored_count": count}

@router.post("/leads/trash/bulk-permanent-delete", summary="Bulk permanent delete leads")
async def bulk_permanent_delete_leads(
    request: Request,
    data: BulkActionRequest,
    current_user: dict = Depends(get_current_user),
):
    db = get_db(request)
    service = LeadService(db)
    count = await service.bulk_permanent_delete(data.ids)
    return {"deleted_count": count}

@router.post("/leads/trash/empty", summary="Empty the trash for leads or prospects")
async def empty_leads_trash(
    request: Request,
    is_prospect: bool = Query(False, description="Empty prospects or leads"),
    current_user: dict = Depends(get_current_user),
):
    db = get_db(request)
    service = LeadService(db)
    count = await service.empty_trash(is_prospect=is_prospect)
    return {"deleted_count": count}


@router.get(
    "/leads/{lead_id}",
    response_model=LeadResponse,
    summary="Get a single lead by ID",
)
async def get_lead(
    request: Request,
    lead_id: str,
    current_user: dict = Depends(get_current_user),
):
    """
    GET /api/leads/{id}

    Protected endpoint requiring JWT authentication.

    Per SYSTEM_DESIGN.md Section 3.4:
    - Response 200 OK with lead object
    - Response 404 Not Found (RFC 7807) if lead doesn't exist
    """
    db = get_db(request)
    service = LeadService(db)

    lead = await service.get_lead_by_id(lead_id)

    if lead is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail={
                "type": "https://dba-system.example.com/errors/not-found",
                "title": "Resource Not Found",
                "status": 404,
                "detail": f"Lead with id '{lead_id}' does not exist.",
                "instance": f"/api/leads/{lead_id}",
            },
        )

    return LeadResponse(**lead)


@router.patch(
    "/leads/{lead_id}",
    response_model=LeadResponse,
    summary="Update a lead (ARV override, owner fields, agent)",
)
async def update_lead(
    request: Request,
    lead_id: str,
    data: LeadUpdateRequest,
    current_user: dict = Depends(get_current_user),
):
    """
    PATCH /api/leads/{id}

    Protected endpoint requiring JWT authentication.

    Per SYSTEM_DESIGN.md Section 3.4:
    - Request: { arv_override, owner_name, owner_phone, lead_source, agent_id, next_follow_up_at }
    - Response 200 OK with updated lead
    - Response 404 Not Found if lead doesn't exist
    """
    db = get_db(request)
    service = LeadService(db)

    # Check lead exists
    existing = await service.get_lead_by_id(lead_id)
    if existing is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail={
                "type": "https://dba-system.example.com/errors/not-found",
                "title": "Resource Not Found",
                "status": 404,
                "detail": f"Lead with id '{lead_id}' does not exist.",
                "instance": f"/api/leads/{lead_id}",
            },
        )

    # Build update fields dict (all fields from the request)
    # Note: arv_override is already converted to cents by Pydantic
    fields_to_update = {}
    
    # Explicitly check for None for arv_override to allow clearing
    if data.arv_override is not None:
        fields_to_update["arv_override"] = data.arv_override
    elif "arv_override" in data.model_dump() and data.model_dump().get("arv_override") is None:
        # User explicitly set arv_override to null — clear it
        fields_to_update["arv_override"] = None
    
    if data.owner_name is not None:
        fields_to_update["owner_name"] = data.owner_name
    if data.owner_phone is not None:
        fields_to_update["owner_phone"] = data.owner_phone
    if data.lead_source is not None:
        fields_to_update["lead_source"] = data.lead_source
    if data.agent_id is not None:
        fields_to_update["agent_id"] = data.agent_id
    
    # next_follow_up_at: only include when explicitly sent in the request body
    explicit_fields = data.model_dump(exclude_unset=True)
    if "next_follow_up_at" in explicit_fields:
        fields_to_update["next_follow_up_at"] = data.next_follow_up_at

    # list_id: only include when explicitly sent (supports reassignment and clearing)
    if "list_id" in explicit_fields:
        fields_to_update["list_id"] = data.list_id

    if fields_to_update:
        lead = await service.update_lead_fields(lead_id, fields_to_update)
        if lead is None:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail={
                    "type": "https://dba-system.example.com/errors/not-found",
                    "title": "Resource Not Found",
                    "status": 404,
                    "detail": f"Lead with id '{lead_id}' does not exist.",
                    "instance": f"/api/leads/{lead_id}",
                },
            )
    else:
        lead = existing

    return LeadResponse(**lead)


@router.patch(
    "/leads/{lead_id}/stage",
    response_model=LeadResponse,
    summary="Update a lead's kanban stage",
)
async def update_lead_stage(
    request: Request,
    lead_id: str,
    data: LeadStageUpdateRequest,
    current_user: dict = Depends(get_current_user),
):
    """
    PATCH /api/leads/{id}/stage

    Protected endpoint requiring JWT authentication.

    Per SYSTEM_DESIGN.md Section 3.4:
    - Request: { kanban_stage: string }
    - Response 200 OK with updated lead
    - Response 400 Bad Request (RFC 7807) for invalid stage
    - Response 404 Not Found if lead doesn't exist

    Manages Milestone Timestamps (offer_submitted_at, contract_signed_at)
    as a side-effect using a one-way ratchet system:
    - Stamps offer_submitted_at when progressing to 'Offer Submitted'
    - Stamps contract_signed_at when progressing to 'Under Contract'
    - Nullifies timestamps when moving backwards in the pipeline
    """
    db = get_db(request)
    service = LeadService(db)

    # Manually validate stage since we removed Pydantic validator
    stage = data.kanban_stage
    if stage not in VALID_KANBAN_STAGES:
        valid_stages = ", ".join(sorted(VALID_KANBAN_STAGES))
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail={
                "type": "https://dba-system.example.com/errors/invalid-stage",
                "title": "Invalid Kanban Stage",
                "status": 400,
                "detail": f"Stage '{stage}' is not a valid Kanban stage. Valid stages are: {valid_stages}",
                "instance": f"/api/leads/{lead_id}/stage",
            },
        )

    # Update the stage with one-way ratchet timestamp management
    lead = await service.update_lead_stage(lead_id, stage, operator_id=current_user.get("sub"))

    if lead is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail={
                "type": "https://dba-system.example.com/errors/not-found",
                "title": "Resource Not Found",
                "status": 404,
                "detail": f"Lead with id '{lead_id}' does not exist.",
                "instance": f"/api/leads/{lead_id}/stage",
            },
        )

    return LeadResponse(**lead)


@router.delete(
    "/leads/{lead_id}",
    status_code=status.HTTP_204_NO_CONTENT,
    summary="Soft-delete a lead",
)
async def delete_lead(
    request: Request,
    lead_id: str,
    current_user: dict = Depends(get_current_user),
):
    """
    DELETE /api/leads/{id}

    Protected endpoint requiring JWT authentication.
    Soft-deletes a lead by setting deleted_at.
    """
    db = get_db(request)
    service = LeadService(db)

    deleted = await service.soft_delete_lead(lead_id)

    if not deleted:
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

    return Response(status_code=status.HTTP_204_NO_CONTENT)


@router.patch("/leads/{lead_id}/submit")
async def submit_lead(
    lead_id: str,
    request: Request,
    current_user: dict = Depends(get_current_user),
):
    """
    PATCH /api/leads/{id}/submit

    Protected endpoint requiring JWT authentication.

    Per SYSTEM_DESIGN.md Section 3.4:
    - Request: Empty body (no payload required)
    - Response 200 OK with { id, kanban_stage: "Offer Submitted", offer_submitted_at }
    - Response 400 Bad Request (RFC 7807) if lead already submitted
    - Response 404 Not Found if lead doesn't exist
    """
    db = get_db(request)
    service = LeadService(db)

    # Check if lead exists
    lead = await service.get_lead_by_id(lead_id)
    if lead is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail={
                "type": "https://dba-system.example.com/errors/not-found",
                "title": "Resource Not Found",
                "status": 404,
                "detail": f"Lead with id '{lead_id}' does not exist.",
                "instance": f"/api/leads/{lead_id}/submit",
            },
        )

    # Check if already submitted
    if lead.get("kanban_stage") == "Offer Submitted" and lead.get("offer_submitted_at"):
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail={
                "type": "https://dba-system.example.com/errors/already-submitted",
                "title": "Lead Already Submitted",
                "status": 400,
                "detail": f"Lead with id '{lead_id}' has already been submitted.",
                "instance": f"/api/leads/{lead_id}/submit",
            },
        )

    # Update to Offer Submitted with current UTC timestamp
    now_utc = datetime.now(timezone.utc)
    offer_submitted_at = now_utc.strftime("%Y-%m-%dT%H:%M:%SZ")

    await db.execute(
        """
        UPDATE leads
        SET kanban_stage = 'Offer Submitted',
            offer_submitted_at = $1,
            updated_at = $1
        WHERE id = $2
        """,
        offer_submitted_at, lead_id
    )

    # Funnel audit trail
    await db.execute(
        """
        INSERT INTO lead_stage_history (id, lead_id, from_stage, to_stage, operator_id, changed_at)
        VALUES ($1, $2, $3, 'Offer Submitted', $4, $5)
        """,
        str(uuid.uuid4()), lead_id, lead.get("kanban_stage"),
        current_user.get("sub"), offer_submitted_at
    )

    return LeadSubmitResponse(
        id=lead_id,
        kanban_stage="Offer Submitted",
        offer_submitted_at=offer_submitted_at
    )


@router.post(
    "/leads/{lead_id}/restore",
    response_model=LeadResponse,
    summary="Restore a soft-deleted lead",
)
async def restore_lead(
    request: Request,
    lead_id: str,
    current_user: dict = Depends(get_current_user),
):
    """
    POST /api/leads/{id}/restore
    Restore a soft-deleted lead from trash.
    """
    db = get_db(request)
    service = LeadService(db)

    lead = await service.restore_lead(lead_id)

    if lead is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail={
                "type": "https://dba-system.example.com/errors/not-found",
                "title": "Resource Not Found",
                "status": 404,
                "detail": f"Lead with id '{lead_id}' not found in trash.",
                "instance": f"/api/leads/{lead_id}/restore",
            },
        )

    return LeadResponse(**lead)


@router.delete(
    "/leads/{lead_id}/permanent",
    status_code=status.HTTP_204_NO_CONTENT,
    summary="Permanently delete a lead",
)
async def permanent_delete_lead(
    request: Request,
    lead_id: str,
    current_user: dict = Depends(get_current_user),
):
    """
    DELETE /api/leads/{id}/permanent
    Permanently delete a soft-deleted lead from trash.
    """
    db = get_db(request)
    service = LeadService(db)

    deleted = await service.permanent_delete_lead(lead_id)

    if not deleted:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail={
                "type": "https://dba-system.example.com/errors/not-found",
                "title": "Resource Not Found",
                "status": 404,
                "detail": f"Lead with id '{lead_id}' not found in trash.",
                "instance": f"/api/leads/{lead_id}/permanent",
            },
        )

    return Response(status_code=status.HTTP_204_NO_CONTENT)
