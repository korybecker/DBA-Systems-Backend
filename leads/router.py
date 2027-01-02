"""
backend/leads/router.py

FastAPI router for leads endpoints.
Implements RFC 7807 Problem Details for error responses.

Thin HTTP layer: receives requests, delegates to LeadService, returns
responses. All SQL, external API calls, and data transformations live in
leads/service.py. Shared dependencies come from core/.

Based on SYSTEM_DESIGN.md contracts:
- POST /api/webhook/ingest (API-key authenticated, required)
- POST /api/leads/import (Protected, bulk CSV import)
- GET /api/leads (Protected)
- GET /api/leads/{id} (Protected)
- GET /api/leads/{id}/ad-creative (Protected, Meta ad-creative stream)
- PATCH /api/leads/{id}/stage (Protected)
- PATCH /api/leads/{id} (Protected)
- PATCH /api/leads/{id}/submit (Protected)
- POST /api/leads/{id}/verbal-offer (Protected, idempotent)
- GET /api/leads/export (Protected)

Updated for Off-Market & Campaign List architecture.
"""

from __future__ import annotations

import logging
import math
from typing import Optional

from fastapi import APIRouter, BackgroundTasks, Depends, HTTPException, status, Request, Query
from fastapi.responses import Response, StreamingResponse

from apikeys.service import ApiKeysService, KEY_PREFIX
from core.deps import (
    get_db,
    get_current_user,
    get_scoped_operator_ids,
    require_prospect_access,
)
from core.errors import problem as create_problem_detail
from core.models import BulkActionRequest, resolve_inbound_organization_id
from core.ratelimit import rate_limit
from core.storage import KeyNotFoundError, get_ad_storage
from facebook_leads.ad_creatives import resolve_ad_creative
from facebook_leads.schemas import FACEBOOK_SOURCE
from leads.constants import ACQUISITION_TRACK_AGENT
from leads.schemas import (
    WebhookIngestRequest,
    WebhookIngestResponse,
    DirectoryAgentsIngestRequest,
    DirectoryAgentsIngestResponse,
    LeadSignupRequest,
    LeadSignupResponse,
    LeadResponse,
    LeadListResponse,
    LeadBoardResponse,
    BoardLeadCard,
    LeadStageUpdateRequest,
    LeadUpdateRequest,
    LeadSubmitResponse,
    LeadCreateRequest,
    BulkImportRequest,
    BulkImportResponse,
    ImportStatusResponse,
    VALID_KANBAN_STAGES,
)
from leads.service import (
    IngestAgentReferenceError,
    IngestExistingDomainError,
    LeadService,
    ingest_track_authorized,
    ingest_webhook_acquisition_track,
)
from agents.schemas import (
    BulkOwnershipUpdateRequest as LeadBulkAssignmentRequest,
    BulkOwnershipUpdateResponse,
    OwnershipHistoryEntry,
    OwnershipUpdateRequest as LeadAssignmentUpdateRequest,
)
from core.ownership import (
    OwnershipForbiddenError,
    OwnershipReasonRequiredError,
    OwnershipTargetInvalidError,
)


router = APIRouter(prefix="/api", tags=["leads"])

logger = logging.getLogger(__name__)

# Note: get_current_user is imported from core.deps and remains accessible as
# leads.router.get_current_user for any legacy consumers.
#
# Domain scope: every protected route below requires prospect-domain access
# (require_prospect_access — admins bypass, other roles need
# prospect_dialer_access). This also gates the prospect trash endpoints, so
# operators only see/restore soft-deleted leads inside their allowed domain.
# The public ingest webhook keeps its own API-key gate (ingest_identity).


def _ingest_auth_failed(request: Request) -> HTTPException:
    """Single generic 401 for every ingest authentication failure (no oracle)."""
    return HTTPException(
        status_code=status.HTTP_401_UNAUTHORIZED,
        detail=create_problem_detail(
            status_code=401,
            error_type="https://dba-system.example.com/errors/auth-failed",
            title="Authentication Failed",
            detail="Invalid, revoked, or expired API key.",
            instance=request.url.path,
        ),
        headers={"WWW-Authenticate": "Bearer"},
    )


async def ingest_identity(request: Request) -> dict:
    """
    Authentication gate for the ingest webhook (Phase 5F.1B.2).

    Requires a per-operator API key in `Authorization: Bearer dba_...`
    (created in Settings → API Keys). The key authenticates the operator and
    scopes the request to ingest only; the returned identity supplies the
    server-side organization and operator attribution.

    Legacy unauthenticated and X-Ingest-Secret shared-secret requests are
    retired: missing, malformed, invalid, revoked, deactivated, wrong-scope,
    demo, or training-restricted credentials all fail closed with the same
    generic 401 before any database mutation.
    """
    auth_header = request.headers.get("Authorization", "") or ""
    scheme, _, raw_key = auth_header.partition(" ")
    raw_key = raw_key.strip()
    if scheme.lower() != "bearer" or not raw_key.startswith(KEY_PREFIX):
        raise _ingest_auth_failed(request)

    service = ApiKeysService(get_db(request))
    identity = await service.authenticate_ingest_key(raw_key)
    if identity is None:
        raise _ingest_auth_failed(request)
    return identity


def _require_ingest_identity(request: Request, identity: object) -> tuple[str, Optional[str]]:
    """
    Resolve server-side organization/operator attribution for an ingest
    request. Direct handler calls that bypass FastAPI DI receive the
    `Depends` sentinel instead of an identity dict; reject those rather than
    falling back to a default organization.
    """
    if not isinstance(identity, dict):
        raise _ingest_auth_failed(request)
    organization_id = str(identity.get("organization_id") or "").strip()
    if not organization_id:
        raise _ingest_auth_failed(request)
    return organization_id, identity.get("operator_id")


def _raise_ingest_domain_forbidden(
    request: Request, acquisition_track: str
) -> None:
    scope_label = (
        "agent" if acquisition_track == ACQUISITION_TRACK_AGENT else "prospect"
    )
    raise HTTPException(
        status_code=status.HTTP_403_FORBIDDEN,
        detail=create_problem_detail(
            status_code=403,
            error_type="https://dba-system.example.com/errors/forbidden",
            title="Forbidden",
            detail=(
                f"You do not have {scope_label} dialer access. "
                "Contact your administrator."
            ),
            instance=request.url.path,
        ),
    )


def _require_ingest_domain(
    request: Request, identity: dict, acquisition_track: str
) -> None:
    """Enforce live departmental authorization for the payload's acquisition track.

    Bookmarklet listing ingestion is agent-domain; seller-domain payloads
    require live prospect-domain access so an agent-only credential cannot
    create seller records. Runs before any service/business-data mutation.
    """
    if not ingest_track_authorized(identity, acquisition_track):
        _raise_ingest_domain_forbidden(request, acquisition_track)


# ==============================================================================
# PUBLIC WEBHOOK ENDPOINT
# ==============================================================================

@router.post(
    "/webhook/ingest",
    response_model=WebhookIngestResponse,
    status_code=status.HTTP_201_CREATED,
    summary="Ingest a new lead from bookmarklet",
    description="API-key authenticated endpoint for the operator-executed bookmarklet to submit listing data."
)
async def ingest_lead(
    request: Request,
    data: WebhookIngestRequest,
    # Operator API key (canonical, required) + P1-7 flood throttle.
    identity: dict = Depends(ingest_identity),
    _limited: None = Depends(rate_limit("webhook-ingest", 30, 60)),
):
    """
    POST /api/webhook/ingest

    Ingests a new lead from the listing-scraper bookmarklet (Zillow,
    Realtor.com, Homes.com, Trulia). Authenticated only by a per-operator
    API key (`Authorization: Bearer dba_...`); the legacy X-Ingest-Secret
    shared-secret and unauthenticated paths are retired. The lead is
    placed in 'Ingested' stage by default; scraped listings arrive as
    'Agent Listing'.

    Per SYSTEM_DESIGN.md Section 3.2:
    - Request: WebhookIngestRequest with source_url (nullable), address, listed_price (nullable), etc.
    - Response 201 Created with lead_id + agent/lead status flags
    - Response 401 for missing, malformed, invalid, revoked, or insufficiently scoped API keys
    - Response 422 for validation errors
    - Response 429 when the per-IP rate limit is exceeded
    """
    organization_id, actor_operator_id = _require_ingest_identity(request, identity)
    _require_ingest_domain(
        request, identity, ingest_webhook_acquisition_track(data)
    )

    service = LeadService(get_db(request))
    try:
        result = await service.ingest_webhook_lead(
            data,
            organization_id=organization_id,
            actor_operator_id=actor_operator_id,
            ingest_identity=identity,
        )
    except IngestExistingDomainError as exc:
        _raise_ingest_domain_forbidden(request, exc.acquisition_track)
    except IngestAgentReferenceError:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=create_problem_detail(
                status_code=400,
                error_type="https://dba-system.example.com/errors/invalid-agent-reference",
                title="Invalid Agent Reference",
                detail="The referenced agent is not available in this organization.",
                instance=request.url.path,
            ),
        )
    return WebhookIngestResponse(**result)


@router.post(
    "/webhook/ingest/directory-agents",
    response_model=DirectoryAgentsIngestResponse,
    status_code=status.HTTP_201_CREATED,
    summary="Ingest a page of Homes.com directory agents",
    description=(
        "API-key authenticated batch ingest for the Homes.com agent directory "
        "bookmarklet. Agents land in a dedicated Directory campaign list and "
        "are power-dialable like any other AGENT list."
    ),
)
async def ingest_directory_agents(
    request: Request,
    data: DirectoryAgentsIngestRequest,
    identity: dict = Depends(ingest_identity),
    _limited: None = Depends(rate_limit("directory-agent-ingest", 20, 60)),
):
    organization_id, actor_operator_id = _require_ingest_identity(request, identity)
    service = LeadService(get_db(request))
    result = await service.ingest_directory_agents(
        data,
        organization_id=organization_id,
        actor_operator_id=actor_operator_id,
    )
    return DirectoryAgentsIngestResponse(**result)


# ==============================================================================
# PUBLIC WEBSITE CASH-OFFER SIGNUP (two-step Meta funnel completion)
# ==============================================================================

@router.post(
    "/leads/signup",
    response_model=LeadSignupResponse,
    status_code=status.HTTP_201_CREATED,
    summary="Public seller self-registration (main website cash-offer form)",
    description=(
        "Second half of the two-step Meta ad funnel. The Instant Form (housing "
        "special ad category) captures name + phone but no street address; the "
        "seller then completes the property details on the website, which posts "
        "here. The submission is matched onto the existing lead by phone and "
        "fills the missing property fields; no match creates a new 'Ingested' "
        "website lead. No auth; rate-limited per IP."
    ),
)
async def signup_lead(
    request: Request,
    data: LeadSignupRequest,
    _limited: None = Depends(rate_limit("lead-signup", 5, 60)),
):
    """
    POST /api/leads/signup

    Public endpoint (no auth) used by the drivenbyassets.com cash-offer form.
    Responds 201 with the merged-or-created lead summary. The owning
    organization is resolved server-side to the same inbound org the Meta
    webhook uses, so the two halves of a submission always land together.
    """
    service = LeadService(get_db(request))
    result = await service.signup_lead(
        full_name=data.full_name,
        phone=data.phone,
        email=data.email,
        address=data.address,
        notes=data.notes,
        organization_id=resolve_inbound_organization_id(),
    )
    return LeadSignupResponse(**result)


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
        "a single transaction. Rolls back entirely on an unexpected database "
        "failure. An optional client request_id makes retries idempotent."
    )
)
async def bulk_import_leads(
    request: Request,
    data: BulkImportRequest,
    current_user: dict = Depends(require_prospect_access),
):
    """
    POST /api/leads/import

    Protected endpoint requiring JWT authentication.

    Per SYSTEM_DESIGN.md Section 3.3:
    - Creates a campaign_lists record with the supplied list_name
    - Bulk-inserts all leads in a single transaction
    - Each lead enters 'Prospect' Kanban stage
    - Returns 201 Created with list_id, list_name, imported_count, lead_ids
    - Replaying the same client request_id returns the original list/count
      instead of inserting a duplicate list
    """
    service = LeadService(get_db(request))
    try:
        result = await service.bulk_import(
            data.list_name, data.leads,
            organization_id=current_user.get("organization_id"),
            is_buyer_list=data.is_buyer_list,
            request_id=data.request_id,
            investment_markets=[m.model_dump() for m in data.investment_markets],
            market_city=data.market_city,
            market_state=data.market_state,
            actor_operator_id=current_user.get("operator_id"),
            target_campaign_list_id=data.campaign_list_id,
        )
    except Exception:
        # Log the real cause server-side; never leak str(e) to the client
        # (ASVS V7.4.1). The old service-level `return None` produced an
        # opaque 422 for every failure and hid production diagnoses.
        logger.exception("Bulk import failed for list '%s'", data.list_name)
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=create_problem_detail(
                status_code=500,
                error_type="https://dba-system.example.com/errors/internal",
                title="Bulk Import Failed",
                detail=(
                    "Bulk import failed. The transaction was rolled back and no "
                    "records were created. Please try again."
                ),
                instance="/api/leads/import",
            ),
        )

    return BulkImportResponse(**result)


@router.get(
    "/leads/import/status",
    response_model=ImportStatusResponse,
    summary="Check whether a bulk import with a given request_id committed",
    description=(
        "Reconciles an ambiguous client-side failure (gateway timeout / network "
        "abort) against the server. 'completed' returns the created list and "
        "imported count; 'pending' means no list exists for that request_id yet."
    ),
)
async def bulk_import_status(
    request: Request,
    request_id: str = Query(..., min_length=1, max_length=64),
    current_user: dict = Depends(require_prospect_access),
):
    """GET /api/leads/import/status?request_id=... (prospect-scope)."""
    service = LeadService(get_db(request))
    result = await service.get_import_status(
        request_id,
        organization_id=current_user.get("organization_id"),
    )
    if result.get("status") == "completed":
        return ImportStatusResponse(**result)
    return ImportStatusResponse(status="pending", request_id=request_id.strip())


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
    current_user: dict = Depends(require_prospect_access),
    stage: Optional[str] = None,
    list_id: Optional[str] = None,
    agent_id: Optional[str] = None,
    search: Optional[str] = None,
    lead_source: Optional[str] = None,
    market: Optional[str] = Query(
        None,
        description="Market filter as 'City, ST' matched against persisted lead city/state.",
    ),
    pipeline_only: bool = Query(
        False,
        description="Restrict to active pipeline stages (BOARD_KANBAN_STAGES) — the Leads list view.",
    ),
    buyer_intent: Optional[bool] = Query(
        None,
        description="Filter by durable buyer-intent flag (seller surfaces pass false).",
    ),
    sort_by: Optional[str] = Query(
        None, description="Sort column: address|listed_price|lead_source|kanban_stage|created_at."
    ),
    sort_dir: Optional[str] = Query(None, description="Sort direction: asc|desc (default desc)."),
    operator_id: Optional[str] = Query(None, description="Filter to leads assigned to this operator (leads in lists they have claimed)."),
    assigned_representative: Optional[str] = Query(
        None,
        description=(
            "Assigned Representative filter: all (default), mine, unassigned, "
            "inactive, or an operator id in the caller's permitted scope."
        ),
    ),
    acquisition_method: Optional[str] = Query(
        None,
        description="Acquisition attribution filter (listing_scrape, directory_scrape, csv_import, ...).",
    ),
    opportunity_owner: Optional[str] = Query(
        None,
        description="Opportunity responsibility filter: mine, unassigned, or an operator id in the caller's permitted scope.",
    ),
    personal_seller: bool = Query(
        False,
        description=(
            "Personal seller-activity projection used by Operational Home and "
            "the Direct-to-Seller workspace track: seller-intent leads with no "
            "agent association where the caller is the canonical acquisition "
            "opportunity owner (including direct-to-seller responsibility "
            "fallback and excluding management-reassigned rows; excludes "
            "buyer-intent rows). Does not change the global Leads view unless "
            "explicitly requested."
        ),
    ),
    page: int = 1,
    per_page: int = 50,
):
    """
    GET /api/leads

    Protected endpoint requiring JWT authentication.

    Per SYSTEM_DESIGN.md Section 3.4:
    - Query params: stage (filter), list_id (filter), agent_id (filter),
      search (free-text across address/owner identity fields), lead_source
      (filter), market ('City, ST' persisted lead market), pipeline_only
      (active pipeline stages only), sort_by/sort_dir
      (whitelisted column sort), operator_id (assigned operator filter),
      page (default 1), per_page (default 50, max 100)
    - Response 200 OK with paginated list

    Data scoping: non-admins may only filter by operators inside their
    scoped ID list (self for employees, self + direct reports for managers)
    — requesting any other operator_id returns 403.
    """
    service = LeadService(get_db(request))

    # Validate pagination params
    page = max(1, page)
    per_page = min(max(1, per_page), 100)

    # Operator-filter scoping: an out-of-scope operator_id is rejected rather
    # than silently ignored, so a manager can never probe another team's book.
    if operator_id:
        scoped_ids = await get_scoped_operator_ids(current_user, get_db(request))
        if scoped_ids is not None and operator_id not in scoped_ids:
            raise HTTPException(
                status_code=status.HTTP_403_FORBIDDEN,
                detail=create_problem_detail(
                    status_code=403,
                    error_type="https://dba-system.example.com/errors/forbidden",
                    title="Forbidden",
                    detail="You can only query leads assigned to operators in your team.",
                    instance=request.url.path,
                ),
            )

    assigned_rep_filter = None
    if isinstance(assigned_representative, str) and assigned_representative:
        rep_value = assigned_representative.strip()
        if rep_value in ("mine", "me"):
            assigned_rep_filter = current_user.get("operator_id")
        elif rep_value == "unassigned":
            assigned_rep_filter = "__unassigned__"
        elif rep_value == "inactive":
            assigned_rep_filter = "__inactive__"
        else:
            scoped_ids = await get_scoped_operator_ids(current_user, get_db(request))
            if scoped_ids is not None and rep_value not in scoped_ids:
                raise HTTPException(
                    status_code=status.HTTP_403_FORBIDDEN,
                    detail=create_problem_detail(
                        status_code=403,
                        error_type="https://dba-system.example.com/errors/forbidden",
                        title="Forbidden",
                        detail="You can only filter prospects assigned to representatives in your team.",
                        instance=request.url.path,
                    ),
                )
            assigned_rep_filter = rep_value

    opportunity_owner_filter = None
    needs_reassignment_scope_ids = None
    if isinstance(opportunity_owner, str) and opportunity_owner:
        owner_value = opportunity_owner.strip()
        if owner_value in ("mine", "me"):
            opportunity_owner_filter = current_user.get("operator_id")
        elif owner_value == "unassigned":
            opportunity_owner_filter = "__unassigned__"
        elif owner_value in ("needs_reassignment", "reassignment_required"):
            if current_user.get("role") not in ("admin", "manager"):
                raise HTTPException(
                    status_code=status.HTTP_403_FORBIDDEN,
                    detail=create_problem_detail(
                        status_code=403,
                        error_type="https://dba-system.example.com/errors/forbidden",
                        title="Forbidden",
                        detail="Only managers and administrators can filter opportunities requiring management reassignment.",
                        instance=request.url.path,
                    ),
                )
            opportunity_owner_filter = "__needs_reassignment__"
            scoped_ids = await get_scoped_operator_ids(current_user, get_db(request))
            needs_reassignment_scope_ids = scoped_ids
        else:
            scoped_ids = await get_scoped_operator_ids(current_user, get_db(request))
            if scoped_ids is not None and owner_value not in scoped_ids:
                raise HTTPException(
                    status_code=status.HTTP_403_FORBIDDEN,
                    detail=create_problem_detail(
                        status_code=403,
                        error_type="https://dba-system.example.com/errors/forbidden",
                        title="Forbidden",
                        detail="You can only filter opportunities owned by representatives in your team.",
                        instance=request.url.path,
                    ),
                )
            opportunity_owner_filter = owner_value

    leads, total = await service.get_leads(
        stage=stage, list_id=list_id, agent_id=agent_id, search=search,
        lead_source=lead_source, market=market, pipeline_only=pipeline_only,
        buyer_intent=buyer_intent,
        sort_by=sort_by, sort_dir=sort_dir,
        page=page, per_page=per_page,
        organization_id=current_user.get("organization_id"),
        assigned_operator_id=operator_id,
        assigned_representative_id=assigned_rep_filter,
        acquisition_method=acquisition_method if isinstance(acquisition_method, str) else None,
        opportunity_owner_operator_id=opportunity_owner_filter,
        needs_reassignment_scope_ids=needs_reassignment_scope_ids,
        personal_seller_operator_id=(
            current_user.get("operator_id") if personal_seller else None
        ),
    )

    # Calculate pages
    pages = math.ceil(total / per_page) if total > 0 else 0

    return LeadListResponse(
        items=[LeadResponse(**lead) for lead in leads],
        total=total,
        page=page,
        per_page=per_page,
        pages=pages,
    )


def _opportunity_progression_forbidden(request: Request, lead_id: str) -> HTTPException:
    return HTTPException(
        status_code=status.HTTP_403_FORBIDDEN,
        detail=create_problem_detail(
            status_code=403,
            error_type="https://dba-system.example.com/errors/forbidden",
            title="Forbidden",
            detail=(
                "Only the responsible acquisitions representative, an authorized "
                "manager in scope, or an administrator may progress this opportunity."
            ),
            instance=request.url.path,
        ),
    )


async def _require_opportunity_progression_access(
    request: Request,
    service: LeadService,
    lead_id: str,
    current_user: dict,
    lead: Optional[dict] = None,
) -> None:
    """Phase 5C: designated opportunity owner progresses manual pipeline moves.

    Read/collaboration visibility stays organization/domain-wide. This guard
    applies only when an explicit responsible employee is established; legacy
    unassigned opportunities preserve existing collaboration behavior.
    """
    if lead is None:
        lead = await service.get_lead_by_id(
            lead_id, organization_id=current_user.get("organization_id")
        )
    if not lead:
        return
    role = current_user.get("role")
    if role == "admin":
        return
    scoped = await get_scoped_operator_ids(current_user, get_db(request))
    if int(lead.get("opportunity_reassignment_required") or 0) == 1:
        # Durable management-reassignment state: never ordinary unassigned.
        # Employees (including the prior owner) are blocked; scoped managers
        # may progress/manage the record until management resolves ownership.
        if role != "manager" or scoped is None:
            raise _opportunity_progression_forbidden(request, lead_id)
        anchor = lead.get("assigned_representative_id")
        if not anchor and lead.get("agent_id"):
            agent_row = await get_db(request).fetchrow(
                "SELECT owner_operator_id FROM agents WHERE id = $1 AND organization_id = $2 AND deleted_at IS NULL",
                lead["agent_id"], current_user.get("organization_id"),
            )
            anchor = agent_row["owner_operator_id"] if agent_row else None
        if anchor and anchor in scoped:
            return
        raise _opportunity_progression_forbidden(request, lead_id)
    owner = lead.get("opportunity_owner_operator_id")
    if not owner:
        return
    if scoped is None or owner in scoped:
        return
    raise _opportunity_progression_forbidden(request, lead_id)


@router.get("/leads/export")
async def export_leads(
    request: Request,
    current_user: dict = Depends(require_prospect_access),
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
    service = LeadService(get_db(request))
    filename = service.leads_export_filename()

    # §6: stream the CSV page-by-page so peak memory stays O(chunk).
    return StreamingResponse(
        service.stream_leads_csv(
            organization_id=current_user.get("organization_id")
        ),
        media_type="text/csv",
        headers={"Content-Disposition": f"attachment; filename={filename}"}
    )


@router.get(
    "/leads/board",
    response_model=LeadBoardResponse,
    summary="List active-pipeline leads for the kanban board",
)
async def get_leads_board(
    request: Request,
    current_user: dict = Depends(require_prospect_access),
):
    """
    GET /api/leads/board

    Protected endpoint requiring JWT authentication.

    Purpose-built read for the Leads kanban board. The board renders all five
    active-pipeline columns at once, which previously forced the client to walk
    every page of /api/leads (13+ sequential round-trips) and then discard
    Prospect/Agent Listing rows in the browser. This returns the whole board in
    a single slim query scoped server-side to BOARD_KANBAN_STAGES, with no
    pagination and no call_logs join.

    Declared BEFORE the parameterized /leads/{lead_id} route so 'board' is not
    captured as a lead id.
    """
    service = LeadService(get_db(request))
    rows = await service.get_board_leads(
        organization_id=current_user.get("organization_id")
    )
    return LeadBoardResponse(
        items=[BoardLeadCard(**row) for row in rows],
        total=len(rows),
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
    current_user: dict = Depends(require_prospect_access),
):
    """
    POST /api/leads

    Protected endpoint requiring JWT authentication.
    Creates a new lead in the 'Ingested' kanban stage, unless the caller passes
    kanban_stage='Agent Listing' (the pocket-listing flows) — only that override
    is honored, mirroring the webhook-ingest contract.
    """
    service = LeadService(get_db(request))

    lead_id, _ = await service.create_lead(
        data.to_lead_data(),
        organization_id=current_user.get("organization_id"),
        acquisition_method="manual_entry",
        acquisition_source=data.source if hasattr(data, "source") else None,
        acquired_by_operator_id=current_user.get("operator_id"),
    )
    lead = await service.get_lead_detail(
        lead_id, organization_id=current_user.get("organization_id")
    )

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
    current_user: dict = Depends(require_prospect_access),
):
    """
    GET /api/leads/trash
    List soft-deleted leads with pagination and database-level stage filtering.
    """
    service = LeadService(get_db(request))

    leads, total = await service.get_trashed_leads(
        is_prospect=is_prospect, page=page, per_page=per_page,
        organization_id=current_user.get("organization_id"),
    )
    pages = math.ceil(total / per_page) if total > 0 else 0

    return LeadListResponse(
        items=[LeadResponse(**lead) for lead in leads],
        total=total,
        page=page,
        per_page=per_page,
        pages=pages,
    )

@router.post("/leads/trash/bulk-restore", summary="Bulk restore trashed leads")
async def bulk_restore_leads(
    request: Request,
    data: BulkActionRequest,
    current_user: dict = Depends(require_prospect_access),
):
    service = LeadService(get_db(request))
    count = await service.bulk_restore(data.ids, organization_id=current_user.get("organization_id"))
    return {"restored_count": count}

@router.post("/leads/trash/bulk-permanent-delete", summary="Bulk permanent delete leads")
async def bulk_permanent_delete_leads(
    request: Request,
    data: BulkActionRequest,
    background_tasks: BackgroundTasks,
    current_user: dict = Depends(require_prospect_access),
):
    service = LeadService(get_db(request))
    count = await service.bulk_permanent_delete(
        data.ids,
        organization_id=current_user.get("organization_id"),
        background_tasks=background_tasks,
    )
    return {"deleted_count": count}

@router.post("/leads/trash/empty", summary="Empty the trash for leads or prospects")
async def empty_leads_trash(
    request: Request,
    background_tasks: BackgroundTasks,
    is_prospect: bool = Query(False, description="Empty prospects or leads"),
    current_user: dict = Depends(require_prospect_access),
):
    service = LeadService(get_db(request))
    count = await service.empty_trash(
        is_prospect=is_prospect,
        organization_id=current_user.get("organization_id"),
        background_tasks=background_tasks,
    )
    return {"deleted_count": count}


@router.post(
    "/leads/bulk-assignment",
    response_model=BulkOwnershipUpdateResponse,
    summary="Bulk assign/reassign/remove seller-prospect assigned representatives",
)
async def bulk_update_lead_assignment(
    request: Request,
    data: LeadBulkAssignmentRequest,
    current_user: dict = Depends(require_prospect_access),
):
    ids = list(dict.fromkeys(data.agent_ids or data.buyer_ids or []))
    if not ids:
        return BulkOwnershipUpdateResponse(updated=0, entity_ids=[])
    service = LeadService(get_db(request))
    scoped = await get_scoped_operator_ids(current_user, get_db(request))
    try:
        result = await service.bulk_update_lead_assignment(
            ids,
            data.owner_operator_id,
            actor_operator_id=current_user.get("operator_id"),
            actor_role=current_user.get("role"),
            organization_id=current_user.get("organization_id"),
            scoped_operator_ids=scoped,
            reason=data.reason,
        )
    except OwnershipForbiddenError as exc:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail=create_problem_detail(
                status_code=403,
                error_type="https://dba-system.example.com/errors/forbidden",
                title="Forbidden",
                detail=str(exc),
                instance=request.url.path,
            ),
        )
    except (OwnershipReasonRequiredError, OwnershipTargetInvalidError) as exc:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail=create_problem_detail(
                status_code=422,
                error_type="https://dba-system.example.com/errors/validation",
                title="Validation Error",
                detail=str(exc),
                instance=request.url.path,
            ),
        )
    return BulkOwnershipUpdateResponse(**result)


@router.put(
    "/leads/{lead_id}/assigned-representative",
    response_model=LeadResponse,
    summary="Assign, reassign, or remove a lead's assigned representative",
)
async def update_lead_assignment(
    request: Request,
    lead_id: str,
    data: LeadAssignmentUpdateRequest,
    current_user: dict = Depends(require_prospect_access),
):
    service = LeadService(get_db(request))
    scoped = await get_scoped_operator_ids(current_user, get_db(request))
    try:
        lead = await service.update_lead_assignment(
            lead_id,
            data.owner_operator_id,
            actor_operator_id=current_user.get("operator_id"),
            actor_role=current_user.get("role"),
            organization_id=current_user.get("organization_id"),
            scoped_operator_ids=scoped,
            reason=data.reason,
        )
    except OwnershipForbiddenError as exc:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail=create_problem_detail(
                status_code=403,
                error_type="https://dba-system.example.com/errors/forbidden",
                title="Forbidden",
                detail=str(exc),
                instance=request.url.path,
            ),
        )
    except (OwnershipReasonRequiredError, OwnershipTargetInvalidError) as exc:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail=create_problem_detail(
                status_code=422,
                error_type="https://dba-system.example.com/errors/validation",
                title="Validation Error",
                detail=str(exc),
                instance=request.url.path,
            ),
        )
    if lead is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=create_problem_detail(
                status_code=404,
                error_type="https://dba-system.example.com/errors/not-found",
                title="Resource Not Found",
                detail=f"Lead with id '{lead_id}' does not exist.",
                instance=request.url.path,
            ),
        )
    return LeadResponse(**lead)


@router.get(
    "/leads/{lead_id}/assignment-history",
    response_model=list[OwnershipHistoryEntry],
    summary="Audited assigned-representative history for a lead",
)
async def get_lead_assignment_history(
    request: Request,
    lead_id: str,
    current_user: dict = Depends(require_prospect_access),
):
    service = LeadService(get_db(request))
    history = await service.get_lead_ownership_history(
        lead_id, organization_id=current_user.get("organization_id")
    )
    if history is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=create_problem_detail(
                status_code=404,
                error_type="https://dba-system.example.com/errors/not-found",
                title="Resource Not Found",
                detail=f"Lead with id '{lead_id}' does not exist.",
                instance=request.url.path,
            ),
        )
    return [OwnershipHistoryEntry(**entry) for entry in history]


@router.get(
    "/leads/{lead_id}",
    response_model=LeadResponse,
    summary="Get a single lead by ID",
)
async def get_lead(
    request: Request,
    lead_id: str,
    current_user: dict = Depends(require_prospect_access),
):
    """
    GET /api/leads/{id}

    Protected endpoint requiring JWT authentication.

    Per SYSTEM_DESIGN.md Section 3.4:
    - Response 200 OK with lead object
    - Response 404 Not Found (RFC 7807) if lead doesn't exist
    """
    service = LeadService(get_db(request))

    lead = await service.get_lead_detail(lead_id, organization_id=current_user.get("organization_id"))

    if lead is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=create_problem_detail(
                status_code=404,
                error_type="https://dba-system.example.com/errors/not-found",
                title="Resource Not Found",
                detail=f"Lead with id '{lead_id}' does not exist.",
                instance=f"/api/leads/{lead_id}",
            ),
        )

    # Best-effort display enrichment for ownership + notes attribution. Never
    # fabricates legacy attribution (missing ids stay None) and never fails
    # the lead read if the lookup is unavailable.
    db = get_db(request)
    try:
        notes_operator_id = lead.get("notes_updated_by_operator_id")
        if notes_operator_id and not lead.get("notes_updated_by_name"):
            op_row = await db.fetchrow(
                """
                SELECT TRIM(COALESCE(first_name, '') || ' ' || COALESCE(last_name, '')) AS name
                FROM operators WHERE id = $1 AND deleted_at IS NULL
                """,
                notes_operator_id,
            )
            if op_row and op_row.get("name"):
                lead["notes_updated_by_name"] = op_row["name"]
        if lead.get("agent_id") and not lead.get("agent_owner_operator_id"):
            owner_row = await db.fetchrow(
                """
                SELECT a.owner_operator_id,
                       TRIM(COALESCE(o.first_name, '') || ' ' || COALESCE(o.last_name, '')) AS owner_name
                FROM agents a
                LEFT JOIN operators o ON o.id = a.owner_operator_id AND o.deleted_at IS NULL
                WHERE a.id = $1 AND a.deleted_at IS NULL
                """,
                lead["agent_id"],
            )
            if owner_row and owner_row.get("owner_operator_id"):
                lead["agent_owner_operator_id"] = owner_row["owner_operator_id"]
                lead["agent_owner_name"] = owner_row.get("owner_name") or None
    except Exception:
        pass

    return LeadResponse(**lead)


@router.get(
    "/leads/{lead_id}/ad-creative",
    summary="Stream the Meta ad creative a lead clicked",
)
async def get_lead_ad_creative(
    request: Request,
    lead_id: str,
    current_user: dict = Depends(require_prospect_access),
):
    """
    GET /api/leads/{id}/ad-creative

    Streams the ad-creative asset (image or video) that a Meta lead clicked,
    resolved from the lead's stored ad-set/ad-name attribution onto a root
    object in the R2_BUCKET_AD bucket. Authenticated and proxied on demand —
    the bucket is never exposed directly and no presigned URL is issued
    (mirrors the archived-contract PDF streaming contract).

    Returns RFC 7807 404 for a non-Facebook lead, an unattributable lead, or a
    missing asset, so the UI renders no media rather than a broken element.
    """
    service = LeadService(get_db(request))
    lead = await service.get_lead_by_id(
        lead_id, organization_id=current_user.get("organization_id")
    )

    def _no_creative(detail: str):
        return HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=create_problem_detail(
                status_code=404,
                error_type="https://dba-system.example.com/errors/not-found",
                title="Resource Not Found",
                detail=detail,
                instance=f"/api/leads/{lead_id}/ad-creative",
            ),
        )

    if lead is None or lead.get("lead_source") != FACEBOOK_SOURCE:
        raise _no_creative(f"Lead '{lead_id}' has no Meta ad attribution.")

    creative = resolve_ad_creative(
        adset_id=lead.get("facebook_adset_id"),
        adset_name=lead.get("facebook_adset_name"),
        ad_name=lead.get("facebook_ad_name"),
    )
    if creative is None:
        raise _no_creative(f"Lead '{lead_id}' has no Meta ad attribution.")

    try:
        body = await get_ad_storage().get_object(creative.r2_key)
    except KeyNotFoundError:
        raise _no_creative(f"Ad creative for lead '{lead_id}' is not available.")

    return Response(
        content=body,
        media_type=creative.content_type,
        headers={
            "Content-Disposition": f'inline; filename="{creative.r2_key}"',
            # Ad copy is static per ad set; let the browser cache it briefly.
            "Cache-Control": "private, max-age=3600",
        },
    )


@router.patch(
    "/leads/{lead_id}",
    response_model=LeadResponse,
    summary="Update a lead (ARV override, owner fields, agent)",
)
async def update_lead(
    request: Request,
    lead_id: str,
    data: LeadUpdateRequest,
    current_user: dict = Depends(require_prospect_access),
):
    """
    PATCH /api/leads/{id}

    Protected endpoint requiring JWT authentication.

    Per SYSTEM_DESIGN.md Section 3.4:
    - Request: { arv_override, owner_name, owner_phone, lead_source, agent_id,
      next_follow_up_at, address, listed_price, beds, baths, sqft, notes } — only
      explicitly-sent keys are applied (null clears, absence leaves untouched)
    - Response 200 OK with updated lead
    - Response 404 Not Found if lead doesn't exist
    """
    service = LeadService(get_db(request))

    # Check lead exists
    existing = await service.get_lead_by_id(lead_id, organization_id=current_user.get("organization_id"))
    if existing is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=create_problem_detail(
                status_code=404,
                error_type="https://dba-system.example.com/errors/not-found",
                title="Resource Not Found",
                detail=f"Lead with id '{lead_id}' does not exist.",
                instance=f"/api/leads/{lead_id}",
            ),
        )

    # Clear-vs-ignore PATCH semantics: a key present in the body is applied
    # verbatim (null clears, a value sets) while absent keys are left untouched.
    # arv_override and listed_price are already converted to cents by Pydantic
    # validators. The whitelist lives in LeadService (audit PR 4 §7).
    explicit_fields = data.model_dump(exclude_unset=True)
    fields_to_update = service.filter_patch_fields(explicit_fields)

    if fields_to_update:
        lead = await service.update_lead_fields(
            lead_id,
            fields_to_update,
            organization_id=current_user.get("organization_id"),
            actor_operator_id=current_user.get("operator_id"),
        )
        if lead is None:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail=create_problem_detail(
                    status_code=404,
                    error_type="https://dba-system.example.com/errors/not-found",
                    title="Resource Not Found",
                    detail=f"Lead with id '{lead_id}' does not exist.",
                    instance=f"/api/leads/{lead_id}",
                ),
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
    background_tasks: BackgroundTasks,
    current_user: dict = Depends(require_prospect_access),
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
    service = LeadService(get_db(request))
    # Validate vocabulary before any DB read so an invalid stage is a pure
    # 400 request-shape rejection (existing contract).
    if data.kanban_stage not in VALID_KANBAN_STAGES:
        valid_stages = ", ".join(sorted(VALID_KANBAN_STAGES))
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=create_problem_detail(
                status_code=400,
                error_type="https://dba-system.example.com/errors/invalid-stage",
                title="Invalid Kanban Stage",
                detail=f"Stage '{data.kanban_stage}' is not a valid Kanban stage. Valid stages are: {valid_stages}",
                instance=f"/api/leads/{lead_id}/stage",
            ),
        )
    await _require_opportunity_progression_access(request, service, lead_id, current_user)

    # Update the stage with one-way ratchet timestamp management. The service
    # validates the stage against STAGE_ORDER and raises ValueError for an
    # unknown value; translating it here keeps the 400 the authoritative
    # invalid-stage response (an unlisted value used to slip through the write
    # and then violate the DB CHECK constraint -> HTTP 500).
    stage = data.kanban_stage
    try:
        lead = await service.update_lead_stage(
            lead_id, stage,
            operator_id=current_user.get("sub"),
            organization_id=current_user.get("organization_id"),
            background_tasks=background_tasks,
            actor_operator_id=current_user.get("operator_id"),
        )
    except ValueError:
        valid_stages = ", ".join(sorted(VALID_KANBAN_STAGES))
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=create_problem_detail(
                status_code=400,
                error_type="https://dba-system.example.com/errors/invalid-stage",
                title="Invalid Kanban Stage",
                detail=f"Stage '{stage}' is not a valid Kanban stage. Valid stages are: {valid_stages}",
                instance=f"/api/leads/{lead_id}/stage",
            ),
        )

    if lead is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=create_problem_detail(
                status_code=404,
                error_type="https://dba-system.example.com/errors/not-found",
                title="Resource Not Found",
                detail=f"Lead with id '{lead_id}' does not exist.",
                instance=f"/api/leads/{lead_id}/stage",
            ),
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
    current_user: dict = Depends(require_prospect_access),
):
    """
    DELETE /api/leads/{id}

    Protected endpoint requiring JWT authentication.
    Soft-deletes a lead by setting deleted_at.
    """
    service = LeadService(get_db(request))

    deleted = await service.soft_delete_lead(lead_id, organization_id=current_user.get("organization_id"))

    if not deleted:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=create_problem_detail(
                status_code=404,
                error_type="https://dba-system.example.com/errors/not-found",
                title="Resource Not Found",
                detail=f"Lead with id '{lead_id}' not found.",
                instance=f"/api/leads/{lead_id}",
            ),
        )

    return Response(status_code=status.HTTP_204_NO_CONTENT)


@router.patch("/leads/{lead_id}/submit")
async def submit_lead(
    lead_id: str,
    request: Request,
    current_user: dict = Depends(require_prospect_access),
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
    service = LeadService(get_db(request))

    # Check if lead exists
    lead = await service.get_lead_by_id(lead_id, organization_id=current_user.get("organization_id"))
    if lead is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=create_problem_detail(
                status_code=404,
                error_type="https://dba-system.example.com/errors/not-found",
                title="Resource Not Found",
                detail=f"Lead with id '{lead_id}' does not exist.",
                instance=f"/api/leads/{lead_id}/submit",
            ),
        )
    await _require_opportunity_progression_access(
        request, service, lead_id, current_user, lead=lead
    )

    # Check if already submitted
    if lead.get("kanban_stage") == "Offer Submitted" and lead.get("offer_submitted_at"):
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=create_problem_detail(
                status_code=400,
                error_type="https://dba-system.example.com/errors/already-submitted",
                title="Lead Already Submitted",
                detail=f"Lead with id '{lead_id}' has already been submitted.",
                instance=f"/api/leads/{lead_id}/submit",
            ),
        )

    result = await service.submit_lead(
        lead_id,
        current_stage=lead.get("kanban_stage"),
        operator_id=current_user.get("sub"),
        organization_id=current_user.get("organization_id"),
    )

    return LeadSubmitResponse(**result)


@router.post(
    "/leads/{lead_id}/verbal-offer",
    response_model=LeadResponse,
    summary="Record a verbal offer for a lead",
    description=(
        "Idempotent: each lead can receive at most one verbal offer — a "
        "second call returns the lead with the original timestamp instead of "
        "creating another record. A verbal offer is a marker, not pipeline "
        "progress: it is recorded as a timestamp (rendered as a card badge) and "
        "never moves the lead's kanban stage (migration 054 retired the "
        "'Verbal Offer Submitted' stage)."
    ),
)
async def record_verbal_offer(
    request: Request,
    lead_id: str,
    current_user: dict = Depends(require_prospect_access),
):
    """
    POST /api/leads/{id}/verbal-offer

    Protected endpoint requiring JWT authentication.

    Per SYSTEM_DESIGN.md offer lifecycle: records that a verbal offer was
    made to the seller during a call. The lead's stage is never changed — the
    marker lives in verbal_offer_given_at and renders as a badge (migration
    054). No buyer-blast trigger.
    - Response 200 OK with the updated lead (offers the existing record on
      repeat calls — idempotent)
    - Response 404 Not Found if the lead doesn't exist
    """
    service = LeadService(get_db(request))
    await _require_opportunity_progression_access(request, service, lead_id, current_user)

    lead = await service.record_verbal_offer(
        lead_id,
        operator_id=current_user.get("sub"),
        organization_id=current_user.get("organization_id"),
    )

    if lead is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=create_problem_detail(
                status_code=404,
                error_type="https://dba-system.example.com/errors/not-found",
                title="Resource Not Found",
                detail=f"Lead with id '{lead_id}' does not exist.",
                instance=f"/api/leads/{lead_id}/verbal-offer",
            ),
        )

    return LeadResponse(**lead)


@router.post(
    "/leads/{lead_id}/restore",
    response_model=LeadResponse,
    summary="Restore a soft-deleted lead",
)
async def restore_lead(
    request: Request,
    lead_id: str,
    current_user: dict = Depends(require_prospect_access),
):
    """
    POST /api/leads/{id}/restore
    Restore a soft-deleted lead from trash.
    """
    service = LeadService(get_db(request))

    lead = await service.restore_lead(lead_id, organization_id=current_user.get("organization_id"))

    if lead is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=create_problem_detail(
                status_code=404,
                error_type="https://dba-system.example.com/errors/not-found",
                title="Resource Not Found",
                detail=f"Lead with id '{lead_id}' not found in trash.",
                instance=f"/api/leads/{lead_id}/restore",
            ),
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
    background_tasks: BackgroundTasks,
    current_user: dict = Depends(require_prospect_access),
):
    """
    DELETE /api/leads/{id}/permanent
    Permanently delete a soft-deleted lead from trash.
    """
    service = LeadService(get_db(request))

    deleted = await service.permanent_delete_lead(
        lead_id,
        organization_id=current_user.get("organization_id"),
        background_tasks=background_tasks,
    )

    if not deleted:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=create_problem_detail(
                status_code=404,
                error_type="https://dba-system.example.com/errors/not-found",
                title="Resource Not Found",
                detail=f"Lead with id '{lead_id}' not found in trash.",
                instance=f"/api/leads/{lead_id}/permanent",
            ),
        )

    return Response(status_code=status.HTTP_204_NO_CONTENT)
