"""
backend/buyers/router.py

FastAPI router for the buyer-blaster module.

Thin HTTP layer: parses request bodies, delegates to BuyerService, maps
domain exceptions to RFC 7807 Problem Details. All SQL and business rules
live in buyers/service.py; the background email task lives in buyers/tasks.py.

Endpoints:
- POST   /api/buyers/signup        PUBLIC (main-website form), rate-limited
- GET    /api/buyers              BUYER (buyer dialer queue)
- GET    /api/buyers/markets      BUYER (market filter options)
- GET    /api/buyers/{buyer_id}   BUYER (buyer details)
- POST   /api/buyers              ADMIN
- POST   /api/buyers/from-lead/{lead_id}  PROSPECT (power-dialer upgrade)
- POST   /api/buyers/{buyer_id}/list      BUYER (dialer list move)
- POST   /api/buyers/{buyer_id}/no-answer BUYER (attempt + queue move)
- PATCH  /api/buyers/{buyer_id}   BUYER relation fields (admin: full update)
- DELETE /api/buyers/{buyer_id}   ADMIN (soft-delete)
- GET    /api/buyers/trash        BUYER (soft-deleted buyers)
- POST   /api/buyers/trash/bulk-restore|bulk-permanent-delete|empty  BUYER
- POST   /api/buyers/blasts/{lead_id}   ADMIN -> 202 Accepted (approval queue)
- GET    /api/buyers/distributions/{lead_id}  ADMIN (buyer-facing terms)
- PUT    /api/buyers/distributions/{lead_id}  ADMIN (save buyer-facing terms)
- GET    /api/buyers/blasts/{blast_id}/preview  ADMIN (approval preview)
- POST   /api/buyers/blasts/{blast_id}/approve  ADMIN -> 202 (dispatch)
- POST   /api/buyers/blasts/{blast_id}/cancel   ADMIN (dismiss a queued blast)
- GET    /api/buyers/blasts       ADMIN (blast history)
- GET/POST /api/buyers/{buyer_id}/buy-boxes                 BUYER (list/create)
- GET/PATCH /api/buyers/{buyer_id}/buy-boxes/{box_id}       BUYER (read/edit)
- GET    /api/buyers/{buyer_id}/buy-boxes/history           BUYER (audit trail)
- GET    /api/buyers/{buyer_id}/buy-boxes/{box_id}/history  BUYER (box audit)
- POST   /api/buyers/{buyer_id}/buy-boxes/{box_id}/duplicate|deactivate|reactivate|archive
- GET    /api/buyers/{buyer_id}/market-attribution          BUYER (manual-box precedence)
"""

from __future__ import annotations

import math
from typing import Annotated, Optional

from fastapi import APIRouter, BackgroundTasks, Depends, HTTPException, Query, Request, status
from fastapi.responses import Response

from buyers.schemas import (
    BUYER_RELATIONSHIP_FIELDS,
    BlastApprovalPreview,
    BlastApproveRequest,
    BlastHistoryItem,
    BlastHistoryResponse,
    BlastResponse,
    BlastTriggerRequest,
    BuyerCreateRequest,
    BuyerBuyBoxCreateRequest,
    BuyerBuyBoxDuplicateRequest,
    BuyerBuyBoxHistoryEntry,
    BuyerBuyBoxListResponse,
    BuyerBuyBoxResponse,
    BuyerBuyBoxUpdateRequest,
    BuyerDistributionResponse,
    BuyerDistributionUpdateRequest,
    BuyerListMoveRequest,
    BuyerListResponse,
    BuyerMarketAttributionResponse,
    BuyerMarketOption,
    BuyerNoAnswerRequest,
    BuyerQualificationHistoryEntry,
    BuyerRepresentativeResponse,
    BuyerResponse,
    BuyerSignupRequest,
    BuyerTrashDeleteResponse,
    BuyerTrashRestoreResponse,
    BuyerUpdateRequest,
    BuyerVerificationRequest,
    LegacyMarketResolveRequest,
    LegacyMarketResolveResponse,
    LegacyMarketReviewItem,
    LegacyMarketReviewResponse,
)
from buyers.service import (
    BuyerBlastStateError,
    BuyerBuyBoxService,
    BuyerBuyBoxStateError,
    BuyerBuyBoxValidationError,
    BuyerDistributionValidationError,
    BuyerEmailTakenError,
    BuyerLeadIncompleteError,
    BuyerListInvalidError,
    BuyerProfileFieldInvalidError,
    BuyerRepresentativeInvalidError,
    BuyerService,
    BuyerVerificationRequiredError,
)
from core.deps import (
    ROLE_ADMIN,
    get_current_user,
    get_db,
    get_scoped_operator_ids,
    require_admin,
    require_buyer_access,
    require_not_demo,
    require_prospect_access,
)
from core.errors import problem as create_problem_detail
from core.models import BulkActionRequest
from core.ownership import (
    OwnershipForbiddenError,
    OwnershipReasonRequiredError,
    OwnershipTargetInvalidError,
)
from core.ratelimit import rate_limit
from agents.schemas import (
    AgentRelationshipUpdateRequest as BuyerRelationshipUpdateRequest,
    BulkOwnershipUpdateRequest as BuyerBulkOwnershipRequest,
    BulkOwnershipUpdateResponse,
    MeaningfulInteractionRequest as BuyerMeaningfulInteractionRequest,
    OwnershipHistoryEntry,
    OwnershipUpdateRequest,
    RelationshipHistoryEntry,
)

router = APIRouter(prefix="/api/buyers", tags=["buyers"])


async def _require_marketing_action(
    request: Request, lead_id: Optional[str], current_user: dict, action: str
):
    """Authorize Phase 5D deal-scoped buyer-marketing actions (admin fallback)."""
    from deal_workflow.marketing_access import (
        MarketingAccessError,
        require_marketing_action,
    )

    if not lead_id:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=create_problem_detail(
                status_code=404,
                error_type="https://dba-system.example.com/errors/not-found",
                title="Resource Not Found",
                detail="Blast has no associated lead.",
                instance=request.url.path,
            ),
        )
    try:
        return await require_marketing_action(
            get_db(request),
            lead_id=lead_id,
            organization_id=current_user.get("organization_id"),
            current_user=current_user,
            action=action,
        )
    except MarketingAccessError as exc:
        code = exc.status_code
        raise HTTPException(
            status_code=code,
            detail=create_problem_detail(
                status_code=code,
                error_type=(
                    "https://dba-system.example.com/errors/not-found"
                    if code == 404
                    else "https://dba-system.example.com/errors/forbidden"
                ),
                title="Resource Not Found" if code == 404 else "Forbidden",
                detail=str(exc),
                instance=request.url.path,
            ),
        )


async def _resolve_buyer_owner_filter(
    owner: Optional[str], current_user: dict, db
) -> Optional[str]:
    value = owner.strip() if isinstance(owner, str) else ""
    if not value or value == "all":
        return None
    if value == "mine":
        return current_user.get("operator_id")
    if value == "unassigned":
        return "__unassigned__"
    if value == "inactive":
        return "__inactive__"
    scoped = await get_scoped_operator_ids(current_user, db)
    if scoped is not None and value not in scoped:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail=create_problem_detail(
                status_code=403,
                error_type="https://dba-system.example.com/errors/forbidden",
                title="Forbidden",
                detail="You cannot filter by a representative outside your scope.",
                instance="/api/buyers",
            ),
        )
    return value


def _buyer_ownership_forbidden(request: Request, detail: str) -> HTTPException:
    return HTTPException(
        status_code=status.HTTP_403_FORBIDDEN,
        detail=create_problem_detail(
            status_code=403,
            error_type="https://dba-system.example.com/errors/forbidden",
            title="Forbidden",
            detail=detail,
            instance=request.url.path,
        ),
    )

# BUYER_RELATIONSHIP_FIELDS (approved relationship/qualification fields a
# buyer-scoped operator may edit; market matching configuration stays
# administrator-only) lives in buyers/schemas.py beside the field vocabulary.


@router.post(
    "/signup",
    response_model=BuyerResponse,
    status_code=status.HTTP_201_CREATED,
    summary="Public buyer self-registration (main website form)",
    description=(
        "Creates a buyer with their markets from the main website signup form. "
        "No auth required; rate-limited per IP. Shared-pool buyers (NULL org) "
        "receive blasts for every organization's leads. `buyer_type` is "
        "'buyer' or 'developer'; `is_nationwide` (with an empty markets list) "
        "makes the buyer match every market."
    ),
)
async def signup_buyer(
    request: Request,
    data: BuyerSignupRequest,
    # P1-7: enrollment spam throttle — same policy as org signup.
    _limited: None = Depends(rate_limit("buyer-signup", 5, 60)),
):
    """
    POST /api/buyers/signup

    Public endpoint (no auth) used by the drivenbyassets.com buyer form.
    Responds 201 with the created buyer, or 409 (RFC 7807) when the email is
    already registered (single generic message — no enumeration).
    """
    service = BuyerService(get_db(request))
    try:
        buyer = await service.create_buyer(
            full_name=data.full_name,
            phone=data.phone,
            email=data.email,
            markets=[m.model_dump() for m in data.markets],
            source="public_form",
            buyer_type=data.buyer_type,
            is_nationwide=data.is_nationwide,
            organization_id=None,
            mailing_address=data.mailing_address,
            mailing_city=data.mailing_city,
            mailing_state=data.mailing_state,
            mailing_zip=data.mailing_zip,
            acquisition_method="website_registration",
            acquisition_source="Driven By Assets",
            acquisition_evidence_key=f"buyer-signup:{data.email or data.phone}",
        )
    except BuyerEmailTakenError:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=create_problem_detail(
                status_code=409,
                error_type="https://dba-system.example.com/errors/duplicate-resource",
                title="Duplicate Resource",
                detail="A buyer with this email already exists.",
                instance=request.url.path,
            ),
        )

    return BuyerResponse(**buyer)


@router.get(
    "",
    response_model=BuyerListResponse,
    summary="List buyers (buyer scope)",
)
async def list_buyers(
    request: Request,
    page: int = Query(1, ge=1),
    per_page: int = Query(50, ge=1, le=100),
    search: Optional[str] = None,
    buyer_type: Optional[str] = None,
    source: Optional[str] = None,
    market: Optional[str] = None,
    list_id: Optional[str] = None,
    queue_order: bool = Query(
        False,
        description=(
            "Stable created_at/id order for paged dialer queues. Dialing "
            "mutates last_contacted_at, so the default order would reshuffle "
            "offset pages mid-session."
        ),
    ),
    min_transactions: Annotated[Optional[int], Query(ge=0)] = None,
    max_transactions: Annotated[Optional[int], Query(ge=0)] = None,
    min_properties_owned: Annotated[Optional[int], Query(ge=0)] = None,
    max_properties_owned: Annotated[Optional[int], Query(ge=0)] = None,
    min_avg_sale_price: Annotated[Optional[float], Query(ge=0)] = None,
    max_avg_sale_price: Annotated[Optional[float], Query(ge=0)] = None,
    sort_by: Annotated[Optional[str], Query(description=(
        "Investment intelligence sort whitelist: total_transactions, "
        "properties_owned, avg_sale_price."
    ))] = None,
    sort_dir: Annotated[Optional[str], Query(description=(
        "Sort direction for sort_by: asc or desc (default desc)."
    ))] = None,
    qualification_status: Optional[str] = None,
    purchasing_availability: Optional[str] = None,
    investment_strategy: Optional[str] = None,
    funding_method: Optional[str] = None,
    assigned_representative_id: Optional[str] = None,
    owner: Optional[str] = Query(
        None,
        description=(
            "Relationship-ownership filter: all (default), mine, unassigned, "
            "inactive, or an operator id in the caller's permitted scope."
        ),
    ),
    relationship_status: Optional[str] = Query(
        None,
        description="Relationship status filter: Cold, Nurture, Active, Dormant, Disqualified (legacy alias 'Active Deals' accepted).",
    ),
    acquisition_method: Optional[str] = Query(
        None,
        description="Acquisition attribution filter (csv_import, website_registration, directory_scrape, ...).",
    ),
    current_user: dict = Depends(require_buyer_access),
):
    """
    GET /api/buyers

    Buyer-scoped paginated list of active buyers, each with their markets,
    vendor intelligence and call stats. Optional filters: `search` (name/phone/
    email substring), `buyer_type`, `source`, `market` ('City, STATE'),
    `list_id` (buyer dialer queue), and investment intelligence numeric bounds
    (`min_transactions`, `max_transactions`, `min_properties_owned`,
    `max_properties_owned`, `min_avg_sale_price`, `max_avg_sale_price` in
    dollars). `sort_by` sorts by total_transactions, properties_owned or
    avg_sale_price with NULLS LAST. The buyer No-Answer queue applies the
    market-scoped min-count floor server-side.
    """
    service = BuyerService(get_db(request))
    owner_filter = await _resolve_buyer_owner_filter(
        owner, current_user, request.app.state.db
    )
    buyers, total = await service.list_buyers(
        page=page,
        per_page=per_page,
        organization_id=current_user.get("organization_id"),
        search=search,
        buyer_type=buyer_type,
        source=source,
        market=market,
        list_id=list_id,
        queue_order=queue_order,
        min_transactions=min_transactions,
        max_transactions=max_transactions,
        min_properties_owned=min_properties_owned,
        max_properties_owned=max_properties_owned,
        min_avg_sale_price=min_avg_sale_price,
        max_avg_sale_price=max_avg_sale_price,
        sort_by=sort_by,
        sort_dir=sort_dir,
        qualification_status=qualification_status,
        purchasing_availability=purchasing_availability,
        investment_strategy=investment_strategy,
        funding_method=funding_method,
        assigned_representative_id=assigned_representative_id,
        owner_filter=owner_filter,
        relationship_status=relationship_status if isinstance(relationship_status, str) else None,
        acquisition_method=acquisition_method if isinstance(acquisition_method, str) else None,
    )
    pages = math.ceil(total / per_page) if total > 0 else 0
    return BuyerListResponse(
        items=[BuyerResponse(**b) for b in buyers],
        total=total,
        page=page,
        per_page=per_page,
        pages=pages,
    )


@router.post(
    "",
    response_model=BuyerResponse,
    status_code=status.HTTP_201_CREATED,
    summary="Add a buyer manually (admin)",
)
async def create_buyer(
    request: Request,
    data: BuyerCreateRequest,
    current_user: dict = Depends(require_admin),
):
    """
    POST /api/buyers

    Admin-only manual buyer creation (source='manual', promoted to
    'facebook' when a Facebook profile URL is supplied).
    """
    service = BuyerService(get_db(request))
    try:
            buyer = await service.create_buyer(
                full_name=data.full_name,
                phone=data.phone,
                email=data.email,
                markets=[m.model_dump() for m in data.markets],
                source="manual",
                buyer_type=data.buyer_type,
                is_nationwide=data.is_nationwide,
                organization_id=current_user.get("organization_id"),
                facebook_url=data.facebook_url,
                mailing_address=data.mailing_address,
                mailing_city=data.mailing_city,
                mailing_state=data.mailing_state,
                mailing_zip=data.mailing_zip,
                acquired_by_operator_id=current_user.get("operator_id"),
            )
    except BuyerEmailTakenError:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=create_problem_detail(
                status_code=409,
                error_type="https://dba-system.example.com/errors/duplicate-resource",
                title="Duplicate Resource",
                detail="A buyer with this email already exists.",
                instance=request.url.path,
            ),
        )

    return BuyerResponse(**buyer)


@router.post(
    "/from-lead/{lead_id}",
    response_model=BuyerResponse,
    status_code=status.HTTP_201_CREATED,
    summary="Upgrade a prospect lead to a buyer (power dialer)",
    description=(
        "Creates a buyer from a prospect lead's contact info (name/phone, plus "
        "email when present), copies the lead address to the buyer's mailing "
        "address only (never inferred as an investment market), and "
        "soft-deletes the prospect lead. Email is optional, so a buyer-list "
        "prospect with only a name and phone can still be qualified. Scoped by "
        "prospect access so dialer operators can qualify a serious buyer (not "
        "just admins)."
    ),
)
async def create_buyer_from_lead(
    request: Request,
    lead_id: str,
    current_user: dict = Depends(require_prospect_access),
):
    """
    POST /api/buyers/from-lead/{lead_id}

    Prospect-scope endpoint backing the power dialer's "Qualify to Buyer"
    action. 404 when the lead is missing; 422 when the lead lacks a
    name/phone a buyer record requires (email is optional).
    """
    service = BuyerService(get_db(request))
    try:
        buyer = await service.create_buyer_from_lead(
            lead_id,
            organization_id=current_user.get("organization_id"),
            actor_operator_id=current_user.get("operator_id"),
        )
    except BuyerLeadIncompleteError as exc:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail=create_problem_detail(
                status_code=422,
                error_type="https://dba-system.example.com/errors/validation",
                title="Input Validation Failed",
                detail=(
                    "This prospect is missing the "
                    + ", ".join(exc.missing)
                    + " required to add them as a buyer."
                ),
                instance=request.url.path,
            ),
        )
    if buyer is None:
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
    return BuyerResponse(**buyer)


@router.get(
    "/marketing/{lead_id}/overview",
    response_model=dict,
    summary="Deal-scoped buyer marketing overview",
    description=(
        "Phase 5D.3: returns the buyer-facing distribution, latest blast, "
        "preview/readiness blockers, and the caller's marketing permissions "
        "for a lead the caller is authorized to work."
    ),
)
async def get_marketing_overview(
    request: Request,
    lead_id: str,
    current_user: dict = Depends(get_current_user),
):
    access = await _require_marketing_action(request, lead_id, current_user, "view")
    service = BuyerService(get_db(request))
    overview = await service.get_marketing_overview(
        lead_id, organization_id=current_user.get("organization_id")
    )
    if overview is None:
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
    overview["permissions"] = {
        "can_prepare": bool(access.get("can_prepare")),
        "can_approve": bool(access.get("can_approve")),
        "can_view": bool(access.get("can_view")),
        "is_disposition_owner": bool(access.get("is_disposition_owner")),
        "is_disposition_collaborator": bool(access.get("is_disposition_collaborator")),
        "is_manager_in_scope": bool(access.get("is_manager_in_scope")),
    }
    return overview


@router.post(
    "/blasts/{lead_id}",
    response_model=BlastResponse,
    status_code=status.HTTP_202_ACCEPTED,
    summary="Queue a buyer blast for a lead (admin)",
    description=(
        "Queues a buyer blast for admin approval and returns 202 Accepted — "
        "no email is sent until POST /api/buyers/blasts/{blast_id}/approve. "
        "Default idempotency: a lead with an active (awaiting/pending/"
        "in_progress) blast gets the existing blast back. force=true cancels "
        "the active blast and queues a fresh one for genuine resends."
    ),
)
async def trigger_blast(
    request: Request,
    lead_id: str,
    data: BlastTriggerRequest,
    current_user: dict = Depends(get_current_user),
    _live: dict = Depends(require_not_demo),
):
    """
    POST /api/buyers/blasts/{lead_id}

    Queues a manual buyer blast for approval. Phase 5D authorizes authorized
    disposition participants with marketing preparation capability (admins
    bypass); when Phase 5D is disabled, legacy admin-only behavior is retained.
    Returns 202 Accepted; nothing is sent until approval.
    """
    await _require_marketing_action(request, lead_id, current_user, "prepare")
    service = BuyerService(get_db(request))
    blast = await service.enqueue_blast(
        lead_id,
        organization_id=current_user.get("organization_id"),
        force=data.force,
        actor_id=current_user.get("operator_id") or current_user.get("sub"),
    )
    if blast is None:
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
    return BlastResponse(**blast)


@router.get(
    "/distributions/{lead_id}",
    response_model=Optional[BuyerDistributionResponse],
    summary="Get the buyer-facing distribution for a lead (admin)",
)
async def get_buyer_distribution(
    request: Request,
    lead_id: str,
    current_user: dict = Depends(get_current_user),
):
    """
    GET /api/buyers/distributions/{lead_id}

    Buyer-facing terms/distribution for a lead (or null when none has been
    saved yet). Phase 5D: deal-scoped disposition participants and scoped
    managers may read; legacy behavior is admin-only. Never falls back to
    acquisition terms.
    """
    await _require_marketing_action(request, lead_id, current_user, "view")
    service = BuyerService(get_db(request))
    distribution = await service.get_distribution_for_lead(
        lead_id, organization_id=current_user.get("organization_id")
    )
    if distribution is None:
        return None
    return BuyerDistributionResponse(**distribution)


@router.put(
    "/distributions/{lead_id}",
    response_model=BuyerDistributionResponse,
    summary="Save buyer-facing distribution terms (admin)",
    description=(
        "Creates or updates the explicit buyer-facing record (asking price, "
        "description, ARV, renovation cost, earnest money, closing deadline, "
        "property information, additional terms, disclosure basis, and "
        "explicitly approved documents). Monetary input is dollars; storage "
        "is integer cents. Material edits invalidate active blast approvals."
    ),
)
async def update_buyer_distribution(
    request: Request,
    lead_id: str,
    data: BuyerDistributionUpdateRequest,
    current_user: dict = Depends(get_current_user),
):
    """
    PUT /api/buyers/distributions/{lead_id}

    Save buyer-facing terms. Phase 5D: requires marketing preparation
    authority (disposition owner/collaborator or scoped manager with
    can_prepare_buyer_marketing; admins bypass). Returns the hydrated
    distribution.
    """
    await _require_marketing_action(request, lead_id, current_user, "prepare")
    service = BuyerService(get_db(request))
    fields = data.model_dump(exclude_unset=True)
    try:
        distribution = await service.update_distribution(
            lead_id,
            fields,
            organization_id=current_user.get("organization_id"),
            actor_id=current_user.get("operator_id") or current_user.get("sub"),
        )
    except BuyerDistributionValidationError as exc:
        raise HTTPException(
            status_code=422,
            detail=create_problem_detail(
                status_code=422,
                error_type="https://dba-system.example.com/errors/validation-error",
                title="Validation Error",
                detail=str(exc),
                instance=request.url.path,
            ),
        )
    if distribution is None:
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
    return BuyerDistributionResponse(**distribution)


@router.get(
    "/blasts/{blast_id}/preview",
    response_model=BlastApprovalPreview,
    summary="Preview exactly what a buyer blast will send (admin)",
    description=(
        "Returns the exact subject, rendered email body, approved buyer-facing "
        "price, recipient count, selected attachments, and any missing required "
        "information. For approved/pending blasts the stored approved snapshot "
        "is returned; for blasts awaiting approval the current saved terms are "
        "rendered with a preview_hash that must be supplied to approve."
    ),
)
async def preview_blast(
    request: Request,
    blast_id: str,
    current_user: dict = Depends(get_current_user),
):
    """
    GET /api/buyers/blasts/{blast_id}/preview

    Approval preview. The frontend shows this exact content before an
    authorized approver can confirm the send.
    """
    service = BuyerService(get_db(request))
    lead_id = await service.get_blast_lead_id(
        blast_id, organization_id=current_user.get("organization_id")
    )
    await _require_marketing_action(request, lead_id, current_user, "view")
    preview = await service.preview_blast(
        blast_id, organization_id=current_user.get("organization_id")
    )
    if preview is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=create_problem_detail(
                status_code=404,
                error_type="https://dba-system.example.com/errors/not-found",
                title="Resource Not Found",
                detail=f"Blast with id '{blast_id}' does not exist.",
                instance=request.url.path,
            ),
        )
    return BlastApprovalPreview(**preview)


@router.post(
    "/blasts/{blast_id}/approve",
    response_model=BlastResponse,
    status_code=status.HTTP_202_ACCEPTED,
    summary="Approve a queued buyer blast and send it (admin)",
    description=(
        "Moves a blast from awaiting_approval to pending and registers the "
        "email BackgroundTask. Requires a buyer-facing asking price and "
        "snapshots the approved terms/content/documents. Returns 409 when the "
        "blast is no longer awaiting approval, matched zero buyers, missing "
        "buyer-facing pricing, or the supplied preview_hash is stale."
    ),
)
async def approve_blast(
    request: Request,
    blast_id: str,
    background_tasks: BackgroundTasks,
    data: Optional[BlastApproveRequest] = None,
    current_user: dict = Depends(get_current_user),
    _live: dict = Depends(require_not_demo),
):
    """
    POST /api/buyers/blasts/{blast_id}/approve

    Explicit approval: the human checkpoint before buyer emails. Phase 5D
    requires the independently grantable approval capability and deal
    involvement (admins bypass; self-approval allowed when explicitly
    granted). Zero-recipient blasts stay queued but cannot be approved.
    """
    service = BuyerService(get_db(request))
    lead_id = await service.get_blast_lead_id(
        blast_id, organization_id=current_user.get("organization_id")
    )
    await _require_marketing_action(request, lead_id, current_user, "approve")
    try:
        blast = await service.approve_blast(
            blast_id,
            organization_id=current_user.get("organization_id"),
            background_tasks=background_tasks,
            actor_id=current_user.get("operator_id") or current_user.get("sub"),
            preview_hash=data.preview_hash if data else None,
        )
    except BuyerBlastStateError as exc:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=create_problem_detail(
                status_code=409,
                error_type="https://dba-system.example.com/errors/conflict",
                title="Conflict",
                detail=str(exc),
                instance=request.url.path,
            ),
        )
    if blast is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=create_problem_detail(
                status_code=404,
                error_type="https://dba-system.example.com/errors/not-found",
                title="Resource Not Found",
                detail=f"Blast with id '{blast_id}' does not exist.",
                instance=request.url.path,
            ),
        )
    return BlastResponse(**blast)


@router.post(
    "/blasts/{blast_id}/cancel",
    response_model=BlastResponse,
    summary="Cancel a buyer blast awaiting approval (admin)",
    description=(
        "Dismisses a queued blast without emailing anyone. Only "
        "awaiting_approval blasts can be cancelled; 409 otherwise."
    ),
)
async def cancel_blast(
    request: Request,
    blast_id: str,
    current_user: dict = Depends(get_current_user),
):
    """
    POST /api/buyers/blasts/{blast_id}/cancel

    Dismissal of a queued blast. Phase 5D: marketing preparation authority;
    legacy admin-only otherwise. Returns the cancelled blast row.
    """
    service = BuyerService(get_db(request))
    lead_id = await service.get_blast_lead_id(
        blast_id, organization_id=current_user.get("organization_id")
    )
    await _require_marketing_action(request, lead_id, current_user, "prepare")
    try:
        blast = await service.cancel_blast(
            blast_id,
            organization_id=current_user.get("organization_id"),
        )
    except BuyerBlastStateError as exc:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=create_problem_detail(
                status_code=409,
                error_type="https://dba-system.example.com/errors/conflict",
                title="Conflict",
                detail=str(exc),
                instance=request.url.path,
            ),
        )
    if blast is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=create_problem_detail(
                status_code=404,
                error_type="https://dba-system.example.com/errors/not-found",
                title="Resource Not Found",
                detail=f"Blast with id '{blast_id}' does not exist.",
                instance=request.url.path,
            ),
        )
    return BlastResponse(**blast)


@router.get(
    "/blasts",
    response_model=BlastHistoryResponse,
    summary="Buyer blast history (admin)",
)
async def list_blasts(
    request: Request,
    page: int = Query(1, ge=1),
    per_page: int = Query(50, ge=1, le=100),
    current_user: dict = Depends(get_current_user),
):
    """
    GET /api/buyers/blasts

    Paginated blast history (newest first) with the lead address joined,
    plus per-blast status and recipient/sent counts. Admins and licensed
    marketing operators may view; legacy flag-off remains admin-only.
    """
    from core.feature_flags import phase5d_enabled
    role = current_user.get("role")
    db = get_db(request)
    scope_operator_ids: Optional[list[str]] = None
    if role != "admin":
        allowed = False
        if phase5d_enabled() and role in ("manager", "employee"):
            # Live operator revalidation: cached session capabilities/training
            # must not retain legacy marketing history access.
            from core.deps import get_scoped_operator_ids
            from core.training import is_training_restricted
            live = await db.fetchrow(
                """
                SELECT id, role, organization_id, is_active,
                       can_prepare_buyer_marketing, can_approve_buyer_marketing,
                       training_required, training_qualified_at,
                       training_requalification_required
                FROM operators WHERE id = $1
                """,
                current_user.get("operator_id"),
            )
            if live and live.get("is_active"):
                same_org = bool(
                    live.get("organization_id") == current_user.get("organization_id")
                )
                has_cap = bool(
                    live.get("can_prepare_buyer_marketing")
                    or live.get("can_approve_buyer_marketing")
                )
                restricted = is_training_restricted(
                    role=live.get("role"),
                    training_required=bool(live.get("training_required", 0)),
                    training_qualified_at=live.get("training_qualified_at"),
                    training_requalification_required=bool(
                        live.get("training_requalification_required", 0)
                    ),
                )
                role_ok = live.get("role") in ("manager", "employee")
                allowed = bool(same_org and has_cap and not restricted and role_ok)
                if allowed:
                    live_user = {
                        "role": live.get("role"),
                        "operator_id": live.get("id"),
                        "organization_id": live.get("organization_id"),
                    }
                    scoped = await get_scoped_operator_ids(live_user, db) or []
                    if live.get("id") not in scoped:
                        scoped = [live.get("id")] + list(scoped)
                    scope_operator_ids = list(scoped)
        if not allowed:
            raise HTTPException(
                status_code=status.HTTP_403_FORBIDDEN,
                detail=create_problem_detail(
                    status_code=403,
                    error_type="https://dba-system.example.com/errors/forbidden",
                    title="Forbidden",
                    detail="Viewing buyer blast history requires marketing authorization.",
                    instance=request.url.path,
                ),
            )
    service = BuyerService(db)
    blasts, total = await service.list_blasts(
        page=page,
        per_page=per_page,
        organization_id=current_user.get("organization_id"),
        scope_operator_ids=scope_operator_ids,
    )
    pages = math.ceil(total / per_page) if total > 0 else 0
    return BlastHistoryResponse(
        items=[BlastHistoryItem(**b) for b in blasts],
        total=total,
        page=page,
        per_page=per_page,
        pages=pages,
    )


@router.get(
    "/markets",
    response_model=list[BuyerMarketOption],
    summary="Distinct buyer markets (buyer scope)",
)
async def list_buyer_markets(
    request: Request,
    current_user: dict = Depends(require_buyer_access),
):
    """GET /api/buyers/markets — options for the buyer market filter.

    Declared before /{buyer_id} so the static path is not captured as an id.
    """
    service = BuyerService(get_db(request))
    return await service.list_buyer_markets(
        organization_id=current_user.get("organization_id")
    )


@router.get(
    "/market-review",
    response_model=LegacyMarketReviewResponse,
    summary="Report legacy inferred buyer markets for review (admin)",
    description=(
        "Lists buyer_markets rows preserved from before migration 079 whose "
        "attribution cannot be reliably established (provenance="
        "'legacy_inference'). Admins can confirm or remove each row via "
        "POST /api/buyers/market-review/{market_id}."
    ),
)
async def list_legacy_market_review(
    request: Request,
    current_user: dict = Depends(require_admin),
):
    service = BuyerService(get_db(request))
    items = await service.list_legacy_market_review(
        organization_id=current_user.get("organization_id")
    )
    return LegacyMarketReviewResponse(
        items=[LegacyMarketReviewItem(**item) for item in items],
        total=len(items),
    )


@router.post(
    "/market-review/{market_id}",
    response_model=LegacyMarketResolveResponse,
    summary="Confirm or remove a legacy inferred buyer market (admin)",
)
async def resolve_legacy_market(
    request: Request,
    market_id: str,
    data: LegacyMarketResolveRequest,
    current_user: dict = Depends(require_admin),
):
    service = BuyerService(get_db(request))
    result = await service.resolve_legacy_market(
        market_id,
        data.action,
        organization_id=current_user.get("organization_id"),
    )
    if result is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=create_problem_detail(
                status_code=404,
                error_type="https://dba-system.example.com/errors/not-found",
                title="Resource Not Found",
                detail=f"Legacy market with id '{market_id}' does not exist.",
                instance=request.url.path,
            ),
        )
    return LegacyMarketResolveResponse(**result)


@router.get(
    "/representatives",
    response_model=list[BuyerRepresentativeResponse],
    summary="Relationship representative options (buyer scope)",
)
async def list_buyer_representatives(
    request: Request,
    current_user: dict = Depends(require_buyer_access),
):
    """GET /api/buyers/representatives — active operators for assignment/filter.

    Declared before /{buyer_id} so the static path is not captured as an id.
    """
    service = BuyerService(get_db(request))
    reps = await service.list_representatives(
        organization_id=current_user.get("organization_id")
    )
    return [BuyerRepresentativeResponse(**rep) for rep in reps]


@router.post(
    "/bulk-ownership",
    response_model=BulkOwnershipUpdateResponse,
    summary="Bulk assign, reassign, or remove buyer relationship ownership",
)
async def bulk_update_buyer_ownership(
    request: Request,
    data: BuyerBulkOwnershipRequest,
    current_user: dict = Depends(require_buyer_access),
):
    """POST /api/buyers/bulk-ownership — managers/admins and permitted self-assign."""
    service = BuyerService(get_db(request))
    ids = data.buyer_ids or []
    if not ids:
        return BulkOwnershipUpdateResponse(updated=0, entity_ids=[])
    scoped = await get_scoped_operator_ids(current_user, request.app.state.db)
    try:
        result = await service.bulk_update_buyer_ownership(
            ids,
            data.owner_operator_id,
            actor_operator_id=current_user.get("operator_id"),
            actor_role=current_user.get("role"),
            organization_id=current_user.get("organization_id"),
            scoped_operator_ids=scoped,
            reason=data.reason,
        )
    except OwnershipForbiddenError as exc:
        raise _buyer_ownership_forbidden(request, str(exc))
    except OwnershipReasonRequiredError as exc:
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
    except OwnershipTargetInvalidError as exc:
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


@router.get(
    "/{buyer_id}/ownership-history",
    response_model=list[OwnershipHistoryEntry],
    summary="Audited relationship-ownership history for a buyer",
)
async def get_buyer_ownership_history(
    request: Request,
    buyer_id: str,
    current_user: dict = Depends(require_buyer_access),
):
    service = BuyerService(get_db(request))
    history = await service.get_buyer_ownership_history(
        buyer_id, organization_id=current_user.get("organization_id")
    )
    if history is None:
        raise _buyer_not_found(request, buyer_id)
    return [OwnershipHistoryEntry(**entry) for entry in history]


@router.put(
    "/{buyer_id}/owner",
    response_model=BuyerResponse,
    summary="Assign, reassign, or remove a buyer's relationship owner",
)
async def update_buyer_owner(
    request: Request,
    buyer_id: str,
    data: OwnershipUpdateRequest,
    current_user: dict = Depends(require_buyer_access),
):
    """PUT /api/buyers/{buyer_id}/owner — writes the existing assigned_representative_id."""
    service = BuyerService(get_db(request))
    scoped = await get_scoped_operator_ids(current_user, request.app.state.db)
    try:
        buyer = await service.update_buyer_ownership(
            buyer_id,
            data.owner_operator_id,
            actor_operator_id=current_user.get("operator_id"),
            actor_role=current_user.get("role"),
            organization_id=current_user.get("organization_id"),
            scoped_operator_ids=scoped,
            reason=data.reason,
        )
    except OwnershipForbiddenError as exc:
        raise _buyer_ownership_forbidden(request, str(exc))
    except OwnershipReasonRequiredError as exc:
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
    except OwnershipTargetInvalidError as exc:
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
    if buyer is None:
        raise _buyer_not_found(request, buyer_id)
    return BuyerResponse(**buyer)


@router.patch(
    "/{buyer_id}/relationship",
    response_model=BuyerResponse,
    summary="Explicitly change a buyer's relationship status",
)
async def update_buyer_relationship(
    request: Request,
    buyer_id: str,
    data: BuyerRelationshipUpdateRequest,
    current_user: dict = Depends(require_buyer_access),
):
    """Explicit relationship action — independent of qualification and availability."""
    service = BuyerService(get_db(request))
    kwargs = {"reason": data.reason, "notes": data.notes}
    if "next_check_in_at" in data.model_fields_set:
        kwargs["next_check_in_at"] = data.next_check_in_at
    try:
        buyer = await service.update_buyer_relationship(
            buyer_id,
            data.status,
            organization_id=current_user.get("organization_id"),
            actor_operator_id=current_user.get("operator_id"),
            actor_username=current_user.get("sub"),
            actor_role=current_user.get("role"),
            **kwargs,
        )
    except ValueError as exc:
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
    if buyer is None:
        raise _buyer_not_found(request, buyer_id)
    return BuyerResponse(**buyer)


@router.get(
    "/{buyer_id}/relationship-history",
    response_model=list[RelationshipHistoryEntry],
    summary="Audited relationship status history for a buyer",
)
async def get_buyer_relationship_history(
    request: Request,
    buyer_id: str,
    current_user: dict = Depends(require_buyer_access),
):
    service = BuyerService(get_db(request))
    history = await service.get_buyer_relationship_history(
        buyer_id, organization_id=current_user.get("organization_id")
    )
    if history is None:
        raise _buyer_not_found(request, buyer_id)
    return [RelationshipHistoryEntry(**entry) for entry in history]


@router.post(
    "/{buyer_id}/meaningful-interaction",
    response_model=BuyerResponse,
    summary="Explicitly record a meaningful conversation with a buyer",
)
async def record_buyer_meaningful_interaction(
    request: Request,
    buyer_id: str,
    data: BuyerMeaningfulInteractionRequest,
    current_user: dict = Depends(require_buyer_access),
):
    service = BuyerService(get_db(request))
    buyer = await service.record_buyer_meaningful_interaction(
        buyer_id,
        notes=data.notes,
        call_sid=data.call_sid,
        sms_message_id=data.sms_message_id,
        source_type=data.source_type,
        source_id=data.source_id,
        occurred_at=data.occurred_at,
        organization_id=current_user.get("organization_id"),
        actor_operator_id=current_user.get("operator_id"),
    )
    if buyer is None:
        raise _buyer_not_found(request, buyer_id)
    return BuyerResponse(**buyer)


# ═══════════════════════════════════════════════════════════════════════════
# BUYER TRASH (buyer scope)
# ═══════════════════════════════════════════════════════════════════════════
# Static /trash paths are declared before /{buyer_id} so "trash" is never
# captured as a buyer id. Mirrors the agents/leads trash endpoints: list
# soft-deleted buyers, restore a selection, permanently delete a selection
# (cascade-safe), or empty the entire buyer trash.


@router.get(
    "/trash",
    response_model=BuyerListResponse,
    summary="List soft-deleted buyers (buyer scope)",
    responses={
        401: {"description": "Authentication Failed"},
        403: {"description": "Buyer dialer scope not granted"},
    },
)
async def list_trashed_buyers(
    request: Request,
    page: int = Query(1, ge=1),
    per_page: int = Query(50, ge=1, le=100),
    current_user: dict = Depends(require_buyer_access),
):
    """
    GET /api/buyers/trash

    Paginated soft-deleted buyers for the Trash page's Buyers section. Shared-
    pool buyers (organization_id NULL) are included for every organization,
    matching the active-buyer visibility rules.
    """
    page = max(1, page)
    per_page = min(max(1, per_page), 100)
    service = BuyerService(get_db(request))
    buyers, total = await service.get_trashed_buyers(
        page=page,
        per_page=per_page,
        organization_id=current_user.get("organization_id"),
    )
    pages = math.ceil(total / per_page) if total > 0 else 0
    return BuyerListResponse(
        items=[BuyerResponse(**b) for b in buyers],
        total=total,
        page=page,
        per_page=per_page,
        pages=pages,
    )


@router.post(
    "/trash/bulk-restore",
    response_model=BuyerTrashRestoreResponse,
    summary="Bulk restore trashed buyers (buyer scope)",
    responses={
        401: {"description": "Authentication Failed"},
        403: {"description": "Buyer dialer scope not granted"},
    },
)
async def bulk_restore_buyers(
    request: Request,
    data: BulkActionRequest,
    current_user: dict = Depends(require_buyer_access),
):
    """POST /api/buyers/trash/bulk-restore — restore selected soft-deleted buyers."""
    service = BuyerService(get_db(request))
    count = await service.bulk_restore(
        data.ids, organization_id=current_user.get("organization_id")
    )
    return BuyerTrashRestoreResponse(restored_count=count)


@router.post(
    "/trash/bulk-permanent-delete",
    response_model=BuyerTrashDeleteResponse,
    summary="Bulk permanently delete trashed buyers (buyer scope)",
    responses={
        401: {"description": "Authentication Failed"},
        403: {"description": "Buyer dialer scope not granted"},
    },
)
async def bulk_permanent_delete_buyers(
    request: Request,
    data: BulkActionRequest,
    background_tasks: BackgroundTasks,
    current_user: dict = Depends(require_buyer_access),
):
    """POST /api/buyers/trash/bulk-permanent-delete — hard-delete soft-deleted buyers."""
    service = BuyerService(get_db(request))
    count = await service.bulk_permanent_delete(
        data.ids,
        organization_id=current_user.get("organization_id"),
        background_tasks=background_tasks,
    )
    return BuyerTrashDeleteResponse(deleted_count=count)


@router.post(
    "/trash/empty",
    response_model=BuyerTrashDeleteResponse,
    summary="Permanently delete every trashed buyer in scope (buyer scope)",
    responses={
        401: {"description": "Authentication Failed"},
        403: {"description": "Buyer dialer scope not granted"},
    },
)
async def empty_buyers_trash(
    request: Request,
    background_tasks: BackgroundTasks,
    current_user: dict = Depends(require_buyer_access),
):
    """POST /api/buyers/trash/empty — empty the buyer trash for this organization."""
    service = BuyerService(get_db(request))
    count = await service.empty_trash(
        organization_id=current_user.get("organization_id"),
        background_tasks=background_tasks,
    )
    return BuyerTrashDeleteResponse(deleted_count=count)


@router.get(
    "/{buyer_id}",
    response_model=BuyerResponse,
    summary="Get a buyer (buyer scope)",
)
async def get_buyer(
    request: Request,
    buyer_id: str,
    current_user: dict = Depends(require_buyer_access),
):
    """GET /api/buyers/{buyer_id} — buyer details for the dialer drawer/modal."""
    service = BuyerService(get_db(request))
    buyer = await service.get_buyer_by_id(
        buyer_id, organization_id=current_user.get("organization_id")
    )
    if buyer is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=create_problem_detail(
                status_code=404,
                error_type="https://dba-system.example.com/errors/not-found",
                title="Resource Not Found",
                detail=f"Buyer with id '{buyer_id}' does not exist.",
                instance=request.url.path,
            ),
        )
    return BuyerResponse(**buyer)


@router.get(
    "/{buyer_id}/qualification-history",
    response_model=list[BuyerQualificationHistoryEntry],
    summary="Auditable qualification/profile change history (buyer scope)",
)
async def get_buyer_qualification_history(
    request: Request,
    buyer_id: str,
    current_user: dict = Depends(require_buyer_access),
):
    """GET /api/buyers/{buyer_id}/qualification-history — newest first."""
    service = BuyerService(get_db(request))
    history = await service.get_buyer_qualification_history(
        buyer_id, organization_id=current_user.get("organization_id")
    )
    if history is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=create_problem_detail(
                status_code=404,
                error_type="https://dba-system.example.com/errors/not-found",
                title="Resource Not Found",
                detail=f"Buyer with id '{buyer_id}' does not exist.",
                instance=request.url.path,
            ),
        )
    return [BuyerQualificationHistoryEntry(**entry) for entry in history]


@router.post(
    "/{buyer_id}/verify",
    response_model=BuyerResponse,
    summary="Explicitly verify an investor (buyer scope)",
    description=(
        "Authorized explicit verification action: marks qualification_status "
        "and proof_of_funds_status as 'verified', records the verification "
        "timestamp and appends the responsible operator to the qualification "
        "history. Vendor-imported data and generic PATCH updates can never "
        "establish verified status."
    ),
)
async def verify_buyer(
    request: Request,
    buyer_id: str,
    data: Optional[BuyerVerificationRequest] = None,
    current_user: dict = Depends(require_buyer_access),
):
    """POST /api/buyers/{buyer_id}/verify — explicit proof-of-funds verification."""
    service = BuyerService(get_db(request))
    buyer = await service.verify_buyer(
        buyer_id,
        organization_id=current_user.get("organization_id"),
        actor_operator_id=current_user.get("operator_id"),
        actor_username=current_user.get("username") or current_user.get("sub"),
        note=data.note if data else None,
    )
    if buyer is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=create_problem_detail(
                status_code=404,
                error_type="https://dba-system.example.com/errors/not-found",
                title="Resource Not Found",
                detail=f"Buyer with id '{buyer_id}' does not exist.",
                instance=request.url.path,
            ),
        )
    return BuyerResponse(**buyer)


@router.post(
    "/{buyer_id}/list",
    response_model=BuyerResponse,
    summary="Move a buyer to another buyer list (power dialer)",
)
async def move_buyer(
    request: Request,
    buyer_id: str,
    data: BuyerListMoveRequest,
    current_user: dict = Depends(require_buyer_access),
):
    """POST /api/buyers/{buyer_id}/list — Nurture / Call Again / custom list moves."""
    service = BuyerService(get_db(request))
    try:
        buyer = await service.move_buyer(
            buyer_id,
            data.list_id,
            organization_id=current_user.get("organization_id"),
            notes=data.notes,
            actor_operator_id=current_user.get("operator_id"),
        )
    except BuyerListInvalidError:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail=create_problem_detail(
                status_code=422,
                error_type="https://dba-system.example.com/errors/validation",
                title="Input Validation Failed",
                detail="The target list is not a buyer list.",
                instance=request.url.path,
            ),
        )
    if buyer is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=create_problem_detail(
                status_code=404,
                error_type="https://dba-system.example.com/errors/not-found",
                title="Resource Not Found",
                detail=f"Buyer with id '{buyer_id}' does not exist.",
                instance=request.url.path,
            ),
        )
    return BuyerResponse(**buyer)


@router.post(
    "/{buyer_id}/no-answer",
    response_model=BuyerResponse,
    summary="Record a buyer No Answer and park them in No Answer (power dialer)",
)
async def record_buyer_no_answer(
    request: Request,
    buyer_id: str,
    data: BuyerNoAnswerRequest,
    current_user: dict = Depends(require_buyer_access),
):
    """POST /api/buyers/{buyer_id}/no-answer — increments the attempt counter."""
    service = BuyerService(get_db(request))
    buyer = await service.record_no_answer(
        buyer_id,
        organization_id=current_user.get("organization_id"),
        notes=data.notes,
    )
    if buyer is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=create_problem_detail(
                status_code=404,
                error_type="https://dba-system.example.com/errors/not-found",
                title="Resource Not Found",
                detail=f"Buyer with id '{buyer_id}' does not exist.",
                instance=request.url.path,
            ),
        )
    return BuyerResponse(**buyer)


@router.patch(
    "/{buyer_id}",
    response_model=BuyerResponse,
    summary="Update a buyer (buyer scope: relationship fields; admin: full update)",
)
async def update_buyer(
    request: Request,
    buyer_id: str,
    data: BuyerUpdateRequest,
    current_user: dict = Depends(require_buyer_access),
):
    """
    PATCH /api/buyers/{buyer_id}

    Administrators may update any field including markets. Buyer-scoped
    operators may update approved buyer relationship fields (contact info,
    notes, buyer type/nationwide flag) but not market matching configuration.
    403 RFC 7807 for restricted fields; 404 when the buyer does not exist.
    """
    service = BuyerService(get_db(request))

    fields = data.model_dump(exclude_unset=True)
    if "markets" in fields:
        fields["markets"] = [m.model_dump() for m in data.markets]

    if current_user.get("role") != ROLE_ADMIN:
        restricted = sorted(set(fields) - BUYER_RELATIONSHIP_FIELDS)
        if restricted:
            raise HTTPException(
                status_code=status.HTTP_403_FORBIDDEN,
                detail=create_problem_detail(
                    status_code=403,
                    error_type="https://dba-system.example.com/errors/forbidden",
                    title="Forbidden",
                    detail=(
                        "Administrator role required to update buyer fields: "
                        + ", ".join(restricted)
                    ),
                    instance=request.url.path,
                ),
            )

    update_kwargs = dict(
        organization_id=current_user.get("organization_id"),
        actor_operator_id=current_user.get("operator_id"),
        actor_username=current_user.get("username") or current_user.get("sub"),
    )
    if "assigned_representative_id" in fields or "ownership_reason" in fields:
        update_kwargs["actor_role"] = current_user.get("role")
        update_kwargs["scoped_operator_ids"] = await get_scoped_operator_ids(
            current_user, request.app.state.db
        )
    try:
        buyer = await service.update_buyer(buyer_id, fields, **update_kwargs)
    except OwnershipForbiddenError as exc:
        raise _buyer_ownership_forbidden(request, str(exc))
    except OwnershipReasonRequiredError as exc:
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
    except BuyerEmailTakenError:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=create_problem_detail(
                status_code=409,
                error_type="https://dba-system.example.com/errors/duplicate-email",
                title="Duplicate Resource",
                detail="A buyer with this email already exists.",
                instance=request.url.path,
            ),
        )
    except BuyerVerificationRequiredError as exc:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail=create_problem_detail(
                status_code=422,
                error_type="https://dba-system.example.com/errors/validation",
                title="Input Validation Failed",
                detail=str(exc),
                instance=request.url.path,
            ),
        )
    except BuyerRepresentativeInvalidError:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail=create_problem_detail(
                status_code=422,
                error_type="https://dba-system.example.com/errors/validation",
                title="Input Validation Failed",
                detail="The selected relationship representative is not an active operator.",
                instance=request.url.path,
            ),
        )
    except BuyerProfileFieldInvalidError as exc:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail=create_problem_detail(
                status_code=422,
                error_type="https://dba-system.example.com/errors/validation",
                title="Input Validation Failed",
                detail=str(exc),
                instance=request.url.path,
            ),
        )
    if buyer is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=create_problem_detail(
                status_code=404,
                error_type="https://dba-system.example.com/errors/not-found",
                title="Resource Not Found",
                detail=f"Buyer with id '{buyer_id}' does not exist.",
                instance=request.url.path,
            ),
        )
    return BuyerResponse(**buyer)


@router.delete(
    "/{buyer_id}",
    status_code=status.HTTP_204_NO_CONTENT,
    summary="Soft-delete a buyer (admin)",
)
async def delete_buyer(
    request: Request,
    buyer_id: str,
    current_user: dict = Depends(require_admin),
):
    """
    DELETE /api/buyers/{buyer_id}

    Admin-only soft-delete (deleted_at stamp; the row and its markets remain
    for restore-on-resubscription). 404 RFC 7807 when missing.
    """
    service = BuyerService(get_db(request))
    deleted = await service.soft_delete_buyer(
        buyer_id, organization_id=current_user.get("organization_id")
    )
    if not deleted:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=create_problem_detail(
                status_code=404,
                error_type="https://dba-system.example.com/errors/not-found",
                title="Resource Not Found",
                detail=f"Buyer with id '{buyer_id}' does not exist.",
                instance=request.url.path,
            ),
        )
    return Response(status_code=status.HTTP_204_NO_CONTENT)


# ═══════════════════════════════════════════════════════════════════════════
# STRUCTURED INVESTMENT BUY BOXES (Task 1.2, migration 085)
# ═══════════════════════════════════════════════════════════════════════════
# Buy-box management is buyer-scoped: callers collect essential criteria during
# qualification calls and complete optional details later. Every route resolves
# the buyer with the caller's organization so cross-org buyers stay hidden.


def _buy_box_actor(current_user: dict) -> tuple[Optional[str], Optional[str]]:
    return (
        current_user.get("operator_id"),
        current_user.get("username") or current_user.get("sub"),
    )


def _buy_box_error(request: Request, exc: Exception) -> HTTPException:
    if isinstance(exc, BuyerBuyBoxStateError):
        return HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=create_problem_detail(
                status_code=409,
                error_type="https://dba-system.example.com/errors/conflict",
                title="Conflict",
                detail=str(exc),
                instance=request.url.path,
            ),
        )
    return HTTPException(
        status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
        detail=create_problem_detail(
            status_code=422,
            error_type="https://dba-system.example.com/errors/validation",
            title="Input Validation Failed",
            detail=str(exc),
            instance=request.url.path,
        ),
    )


def _buyer_not_found(request: Request, buyer_id: str) -> HTTPException:
    return HTTPException(
        status_code=status.HTTP_404_NOT_FOUND,
        detail=create_problem_detail(
            status_code=404,
            error_type="https://dba-system.example.com/errors/not-found",
            title="Resource Not Found",
            detail=f"Buyer with id '{buyer_id}' does not exist.",
            instance=request.url.path,
        ),
    )


def _buy_box_not_found(request: Request, box_id: str) -> HTTPException:
    return HTTPException(
        status_code=status.HTTP_404_NOT_FOUND,
        detail=create_problem_detail(
            status_code=404,
            error_type="https://dba-system.example.com/errors/not-found",
            title="Resource Not Found",
            detail=f"Buy box with id '{box_id}' does not exist.",
            instance=request.url.path,
        ),
    )


@router.get(
    "/{buyer_id}/buy-boxes",
    response_model=BuyerBuyBoxListResponse,
    summary="List a buyer's structured investment buy boxes",
    description=(
        "Returns every independent buy box for the buyer. Archived boxes are "
        "excluded by default (they remain historically accessible with "
        "include_archived=true) and are never part of active matching."
    ),
)
async def list_buyer_buy_boxes(
    request: Request,
    buyer_id: str,
    include_archived: bool = Query(
        False, description="Include archived buy boxes (historical access)"
    ),
    current_user: dict = Depends(require_buyer_access),
):
    """GET /api/buyers/{buyer_id}/buy-boxes"""
    service = BuyerBuyBoxService(get_db(request))
    boxes = await service.list_buy_boxes(
        buyer_id,
        organization_id=current_user.get("organization_id"),
        include_archived=include_archived,
    )
    if boxes is None:
        raise _buyer_not_found(request, buyer_id)
    return BuyerBuyBoxListResponse(
        items=[BuyerBuyBoxResponse(**box) for box in boxes],
        total=len(boxes),
    )


@router.post(
    "/{buyer_id}/buy-boxes",
    response_model=BuyerBuyBoxResponse,
    status_code=status.HTTP_201_CREATED,
    summary="Create a structured investment buy box",
    description=(
        "Only name is required; every other criterion is optional so callers "
        "can capture essential information quickly and complete details later."
    ),
)
async def create_buyer_buy_box(
    request: Request,
    buyer_id: str,
    data: BuyerBuyBoxCreateRequest,
    current_user: dict = Depends(require_buyer_access),
):
    """POST /api/buyers/{buyer_id}/buy-boxes"""
    service = BuyerBuyBoxService(get_db(request))
    actor_operator_id, actor_username = _buy_box_actor(current_user)
    try:
        box = await service.create_buy_box(
            buyer_id,
            data.model_dump(exclude_unset=True),
            organization_id=current_user.get("organization_id"),
            actor_operator_id=actor_operator_id,
            actor_username=actor_username,
        )
    except (BuyerBuyBoxValidationError, BuyerBuyBoxStateError) as exc:
        raise _buy_box_error(request, exc)
    if box is None:
        raise _buyer_not_found(request, buyer_id)
    return BuyerBuyBoxResponse(**box)


@router.get(
    "/{buyer_id}/buy-boxes/history",
    response_model=list[BuyerBuyBoxHistoryEntry],
    summary="Auditable buy-box change history for a buyer",
)
async def get_buyer_buy_box_history(
    request: Request,
    buyer_id: str,
    current_user: dict = Depends(require_buyer_access),
):
    """GET /api/buyers/{buyer_id}/buy-boxes/history — newest first."""
    service = BuyerBuyBoxService(get_db(request))
    history = await service.get_history(
        buyer_id, organization_id=current_user.get("organization_id")
    )
    if history is None:
        raise _buyer_not_found(request, buyer_id)
    return [BuyerBuyBoxHistoryEntry(**entry) for entry in history]


@router.get(
    "/{buyer_id}/buy-boxes/{box_id}",
    response_model=BuyerBuyBoxResponse,
    summary="Fetch one buy box (archived boxes remain accessible)",
)
async def get_buyer_buy_box(
    request: Request,
    buyer_id: str,
    box_id: str,
    current_user: dict = Depends(require_buyer_access),
):
    """GET /api/buyers/{buyer_id}/buy-boxes/{box_id}"""
    service = BuyerBuyBoxService(get_db(request))
    box = await service.get_buy_box(
        buyer_id, box_id, organization_id=current_user.get("organization_id")
    )
    if box is None:
        if await service.buyer_in_scope(buyer_id, current_user.get("organization_id")) is None:
            raise _buyer_not_found(request, buyer_id)
        raise _buy_box_not_found(request, box_id)
    return BuyerBuyBoxResponse(**box)


@router.patch(
    "/{buyer_id}/buy-boxes/{box_id}",
    response_model=BuyerBuyBoxResponse,
    summary="Edit a buy box (omitted fields unchanged; explicit null clears)",
)
async def update_buyer_buy_box(
    request: Request,
    buyer_id: str,
    box_id: str,
    data: BuyerBuyBoxUpdateRequest,
    current_user: dict = Depends(require_buyer_access),
):
    """PATCH /api/buyers/{buyer_id}/buy-boxes/{box_id}"""
    service = BuyerBuyBoxService(get_db(request))
    actor_operator_id, actor_username = _buy_box_actor(current_user)
    try:
        box = await service.update_buy_box(
            buyer_id,
            box_id,
            data.model_dump(exclude_unset=True),
            organization_id=current_user.get("organization_id"),
            actor_operator_id=actor_operator_id,
            actor_username=actor_username,
        )
    except (BuyerBuyBoxValidationError, BuyerBuyBoxStateError) as exc:
        raise _buy_box_error(request, exc)
    if box is None:
        if await service.buyer_in_scope(buyer_id, current_user.get("organization_id")) is None:
            raise _buyer_not_found(request, buyer_id)
        raise _buy_box_not_found(request, box_id)
    return BuyerBuyBoxResponse(**box)


@router.get(
    "/{buyer_id}/buy-boxes/{box_id}/history",
    response_model=list[BuyerBuyBoxHistoryEntry],
    summary="Auditable change history for one buy box",
)
async def get_buyer_buy_box_item_history(
    request: Request,
    buyer_id: str,
    box_id: str,
    current_user: dict = Depends(require_buyer_access),
):
    """GET /api/buyers/{buyer_id}/buy-boxes/{box_id}/history — newest first."""
    service = BuyerBuyBoxService(get_db(request))
    history = await service.get_history(
        buyer_id, box_id=box_id, organization_id=current_user.get("organization_id")
    )
    if history is None:
        if await service.buyer_in_scope(buyer_id, current_user.get("organization_id")) is None:
            raise _buyer_not_found(request, buyer_id)
        raise _buy_box_not_found(request, box_id)
    return [BuyerBuyBoxHistoryEntry(**entry) for entry in history]


@router.post(
    "/{buyer_id}/buy-boxes/{box_id}/duplicate",
    response_model=BuyerBuyBoxResponse,
    status_code=status.HTTP_201_CREATED,
    summary="Duplicate a buy box as a new inactive box",
    description=(
        "Clones all criteria into an independent inactive buy box (default "
        "name '<name> (copy)'). The copy clears last_confirmed_date until the "
        "investor confirms it; activate the copy when it is ready to match."
    ),
)
async def duplicate_buyer_buy_box(
    request: Request,
    buyer_id: str,
    box_id: str,
    data: Optional[BuyerBuyBoxDuplicateRequest] = None,
    current_user: dict = Depends(require_buyer_access),
):
    """POST /api/buyers/{buyer_id}/buy-boxes/{box_id}/duplicate"""
    service = BuyerBuyBoxService(get_db(request))
    actor_operator_id, actor_username = _buy_box_actor(current_user)
    box = await service.duplicate_buy_box(
        buyer_id,
        box_id,
        organization_id=current_user.get("organization_id"),
        name=data.name if data else None,
        actor_operator_id=actor_operator_id,
        actor_username=actor_username,
    )
    if box is None:
        if await service.buyer_in_scope(buyer_id, current_user.get("organization_id")) is None:
            raise _buyer_not_found(request, buyer_id)
        raise _buy_box_not_found(request, box_id)
    return BuyerBuyBoxResponse(**box)


@router.post(
    "/{buyer_id}/buy-boxes/{box_id}/deactivate",
    response_model=BuyerBuyBoxResponse,
    summary="Deactivate a buy box (kept, excluded from active matching)",
)
async def deactivate_buyer_buy_box(
    request: Request,
    buyer_id: str,
    box_id: str,
    current_user: dict = Depends(require_buyer_access),
):
    """POST /api/buyers/{buyer_id}/buy-boxes/{box_id}/deactivate"""
    service = BuyerBuyBoxService(get_db(request))
    actor_operator_id, actor_username = _buy_box_actor(current_user)
    try:
        box = await service.set_buy_box_active(
            buyer_id,
            box_id,
            False,
            organization_id=current_user.get("organization_id"),
            actor_operator_id=actor_operator_id,
            actor_username=actor_username,
        )
    except (BuyerBuyBoxValidationError, BuyerBuyBoxStateError) as exc:
        raise _buy_box_error(request, exc)
    if box is None:
        if await service.buyer_in_scope(buyer_id, current_user.get("organization_id")) is None:
            raise _buyer_not_found(request, buyer_id)
        raise _buy_box_not_found(request, box_id)
    return BuyerBuyBoxResponse(**box)


@router.post(
    "/{buyer_id}/buy-boxes/{box_id}/reactivate",
    response_model=BuyerBuyBoxResponse,
    summary="Reactivate an inactive buy box",
)
async def reactivate_buyer_buy_box(
    request: Request,
    buyer_id: str,
    box_id: str,
    current_user: dict = Depends(require_buyer_access),
):
    """POST /api/buyers/{buyer_id}/buy-boxes/{box_id}/reactivate"""
    service = BuyerBuyBoxService(get_db(request))
    actor_operator_id, actor_username = _buy_box_actor(current_user)
    try:
        box = await service.set_buy_box_active(
            buyer_id,
            box_id,
            True,
            organization_id=current_user.get("organization_id"),
            actor_operator_id=actor_operator_id,
            actor_username=actor_username,
        )
    except (BuyerBuyBoxValidationError, BuyerBuyBoxStateError) as exc:
        raise _buy_box_error(request, exc)
    if box is None:
        if await service.buyer_in_scope(buyer_id, current_user.get("organization_id")) is None:
            raise _buyer_not_found(request, buyer_id)
        raise _buy_box_not_found(request, box_id)
    return BuyerBuyBoxResponse(**box)


@router.post(
    "/{buyer_id}/buy-boxes/{box_id}/archive",
    response_model=BuyerBuyBoxResponse,
    summary="Archive a buy box (historical access only, excluded from matching)",
)
async def archive_buyer_buy_box(
    request: Request,
    buyer_id: str,
    box_id: str,
    current_user: dict = Depends(require_buyer_access),
):
    """POST /api/buyers/{buyer_id}/buy-boxes/{box_id}/archive"""
    service = BuyerBuyBoxService(get_db(request))
    actor_operator_id, actor_username = _buy_box_actor(current_user)
    try:
        box = await service.archive_buy_box(
            buyer_id,
            box_id,
            organization_id=current_user.get("organization_id"),
            actor_operator_id=actor_operator_id,
            actor_username=actor_username,
        )
    except (BuyerBuyBoxValidationError, BuyerBuyBoxStateError) as exc:
        raise _buy_box_error(request, exc)
    if box is None:
        if await service.buyer_in_scope(buyer_id, current_user.get("organization_id")) is None:
            raise _buyer_not_found(request, buyer_id)
        raise _buy_box_not_found(request, box_id)
    return BuyerBuyBoxResponse(**box)


@router.get(
    "/{buyer_id}/market-attribution",
    response_model=BuyerMarketAttributionResponse,
    summary="Effective market attribution with manual buy-box precedence",
    description=(
        "Manual buy box geography takes precedence over conflicting inferred "
        "buyer_markets rows (legacy_inference / historical_transaction) while "
        "preserving those rows untouched; any displaced inferred rows are "
        "reported in shadowed_inferred_markets."
    ),
)
async def get_buyer_market_attribution(
    request: Request,
    buyer_id: str,
    current_user: dict = Depends(require_buyer_access),
):
    """GET /api/buyers/{buyer_id}/market-attribution"""
    service = BuyerBuyBoxService(get_db(request))
    attribution = await service.get_market_attribution(
        buyer_id, organization_id=current_user.get("organization_id")
    )
    if attribution is None:
        raise _buyer_not_found(request, buyer_id)
    return BuyerMarketAttributionResponse(**attribution)
