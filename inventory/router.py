"""
backend/inventory/router.py

FastAPI router for Phase 3 shared inventory, allocation, personal work queues,
management, needs-review and attribution foundations.

SYSTEM_DESIGN.md §3 (Shared Inventory / Personal Work Queues).
"""

from __future__ import annotations

from typing import Literal, Optional

from fastapi import APIRouter, Depends, HTTPException, Query, Request

from core.deps import get_current_user, get_db, require_not_demo
from core.errors import problem as create_problem_detail
from core.feature_flags import phase3_flags
from inventory.schemas import (
    AllocationRequest,
    AllocationResponse,
    BalancedAllocationResponse,
    CampaignArchiveRequest,
    CampaignListResponse,
    CampaignSummary,
    InventoryConfigEnvelope,
    InventoryContactListResponse,
    ReassignRequest,
    ReturnForOperatorRequest,
    ReturnUntouchedRequest,
    ReturnUntouchedResponse,
    ReviewListResponse,
    ReviewResolveRequest,
    ReviewResolveResponse,
)
from inventory.service import InventoryError, InventoryService

router = APIRouter(prefix="/api/inventory", tags=["inventory"])


def _problem(exc: InventoryError, instance: str) -> HTTPException:
    status_code = exc.status_code
    title = {
        403: "Forbidden",
        404: "Resource Not Found",
        409: "Conflict",
        422: "Validation Error",
    }.get(status_code, "Inventory Error")
    return HTTPException(
        status_code=status_code,
        detail=create_problem_detail(
            status_code=status_code,
            error_type=f"https://dba-system.example.com/errors/{exc.slug}",
            title=title,
            detail=exc.detail,
            instance=instance,
        ),
    )


@router.get(
    "/config",
    response_model=InventoryConfigEnvelope,
    summary="Effective Phase 3 inventory, work queue and allocation configuration",
)
async def get_inventory_config(
    request: Request,
    current_user: dict = Depends(get_current_user),
):
    service = InventoryService(get_db(request))
    config = await service.get_config(
        organization_id=current_user.get("organization_id"),
        role=current_user.get("role"),
    )
    return {"flags": phase3_flags(), "config": config}


@router.get(
    "/representatives",
    summary="Representatives in the manager/admin assignment scope",
)
async def list_inventory_representatives(
    request: Request,
    current_user: dict = Depends(get_current_user),
):
    service = InventoryService(get_db(request))
    try:
        return await service.list_representatives(current_user=current_user)
    except InventoryError as exc:
        raise _problem(exc, "/api/inventory/representatives")


@router.get("/capacity", summary="Remaining personal active-unworked allocation capacity")
async def get_inventory_capacity(
    request: Request,
    domain: Literal["agent", "buyer", "lead"] = Query("agent"),
    current_user: dict = Depends(get_current_user),
):
    service = InventoryService(get_db(request))
    try:
        return await service.get_capacity(current_user=current_user, domain=domain)
    except InventoryError as exc:
        raise _problem(exc, "/api/inventory/capacity")


@router.get(
    "/campaigns",
    response_model=CampaignListResponse,
    summary="List shared inventory campaigns with depletion counts",
)
async def list_inventory_campaigns(
    request: Request,
    domain: Literal["agent", "buyer", "lead"] = Query("agent"),
    include_archived: bool = Query(False),
    include_legacy: bool = Query(False),
    current_user: dict = Depends(get_current_user),
):
    service = InventoryService(get_db(request))
    try:
        return await service.list_campaigns(
            domain=domain,
            organization_id=current_user.get("organization_id"),
            include_archived=include_archived,
            include_legacy=include_legacy,
            current_user=current_user,
        )
    except InventoryError as exc:
        raise _problem(exc, "/api/inventory/campaigns")


@router.get(
    "/campaigns/{campaign_id}",
    response_model=CampaignSummary,
    summary="Campaign inventory summary and counts",
)
async def get_inventory_campaign(
    campaign_id: str,
    request: Request,
    domain: Literal["agent", "buyer", "lead"] = Query("agent"),
    current_user: dict = Depends(get_current_user),
):
    service = InventoryService(get_db(request))
    try:
        return await service.get_campaign_summary(
            domain=domain,
            campaign_id=campaign_id,
            organization_id=current_user.get("organization_id"),
            current_user=current_user,
        )
    except InventoryError as exc:
        raise _problem(exc, f"/api/inventory/campaigns/{campaign_id}")


@router.get(
    "/campaigns/{campaign_id}/contacts",
    response_model=InventoryContactListResponse,
    summary="Campaign contacts by inventory/history view",
)
async def list_inventory_campaign_contacts(
    campaign_id: str,
    request: Request,
    domain: Literal["agent", "buyer", "lead"] = Query("agent"),
    view: str = Query("available"),
    page: int = Query(1, ge=1),
    per_page: int = Query(50, ge=1, le=100),
    market: Optional[str] = Query(None),
    source: Optional[str] = Query(None),
    current_user: dict = Depends(get_current_user),
):
    service = InventoryService(get_db(request))
    try:
        return await service.list_campaign_contacts(
            domain=domain,
            campaign_id=campaign_id,
            organization_id=current_user.get("organization_id"),
            current_user=current_user,
            view=view,
            page=page,
            per_page=per_page,
            market=market,
            source=source,
        )
    except InventoryError as exc:
        raise _problem(exc, f"/api/inventory/campaigns/{campaign_id}/contacts")


@router.post(
    "/allocations",
    summary="Allocate contacts from campaign inventory into a representative's work queue",
)
async def allocate_inventory(
    request: Request,
    data: AllocationRequest,
    current_user: dict = Depends(require_not_demo),
):
    service = InventoryService(get_db(request))
    try:
        if data.target_operator_ids:
            return await service.allocate_balanced(
                current_user=current_user,
                domain=data.domain,
                campaign_id=data.campaign_id,
                count=data.count,
                target_operator_ids=data.target_operator_ids,
                filters=data.filters,
                idempotency_key=data.idempotency_key,
                override_reason=data.override_reason,
            )
        return await service.allocate(
            current_user=current_user,
            domain=data.domain,
            campaign_id=data.campaign_id,
            count=data.count,
            entity_id=data.entity_id,
            entity_ids=data.entity_ids,
            target_operator_id=data.target_operator_id,
            filters=data.filters,
            idempotency_key=data.idempotency_key,
            cap_override=data.cap_override,
            override_reason=data.override_reason,
            method=(
                "continuous_pull" if data.continuous
                else "single_select" if data.entity_id
                else None
            ),
        )
    except InventoryError as exc:
        raise _problem(exc, "/api/inventory/allocations")


@router.post(
    "/allocations/reassign",
    summary="Reassign allocated contacts to another representative with audited commitment transfer",
)
async def reassign_inventory(
    request: Request,
    data: ReassignRequest,
    current_user: dict = Depends(require_not_demo),
):
    service = InventoryService(get_db(request))
    try:
        return await service.reassign_allocations(
            current_user=current_user,
            domain=data.domain,
            entity_ids=data.entity_ids,
            target_operator_id=data.target_operator_id,
            transfer_commitments=data.transfer_commitments,
            reason=data.reason,
        )
    except InventoryError as exc:
        raise _problem(exc, "/api/inventory/allocations/reassign")


@router.post(
    "/allocations/return-for-operator",
    summary="Return untouched active allocations for a representative (deactivation assistance)",
)
async def return_for_operator(
    request: Request,
    data: ReturnForOperatorRequest,
    current_user: dict = Depends(require_not_demo),
):
    service = InventoryService(get_db(request))
    try:
        return await service.return_untouched_for_operator(
            current_user=current_user,
            operator_id=data.operator_id,
            domain=data.domain,
            reason=data.reason,
        )
    except InventoryError as exc:
        raise _problem(exc, "/api/inventory/allocations/return-for-operator")


@router.get(
    "/workload",
    summary="Management workload distribution by representative",
)
async def get_inventory_workload(
    request: Request,
    domain: Literal["agent", "buyer", "lead"] = Query("agent"),
    include_inactive: bool = Query(True),
    current_user: dict = Depends(get_current_user),
):
    service = InventoryService(get_db(request))
    try:
        return await service.workload_summary(
            current_user=current_user, domain=domain, include_inactive=include_inactive,
        )
    except InventoryError as exc:
        raise _problem(exc, "/api/inventory/workload")


@router.get(
    "/attribution",
    summary="Phase 3 attribution foundations (import, allocation, outreach, relationships, sources)",
)
async def get_inventory_attribution(
    request: Request,
    domain: Literal["agent", "buyer", "lead"] = Query("agent"),
    current_user: dict = Depends(get_current_user),
):
    service = InventoryService(get_db(request))
    try:
        return await service.attribution_summary(current_user=current_user, domain=domain)
    except InventoryError as exc:
        raise _problem(exc, "/api/inventory/attribution")


@router.get(
    "/workload/contacts",
    summary="Manager drill-down of one representative's workload contacts",
)
async def get_inventory_workload_contacts(
    request: Request,
    operator_id: str = Query(...),
    domain: Literal["agent", "buyer", "lead"] = Query("agent"),
    bucket: Optional[str] = Query(None),
    search: Optional[str] = Query(None),
    current_user: dict = Depends(get_current_user),
):
    service = InventoryService(get_db(request))
    try:
        return await service.workload_contacts(
            current_user=current_user, domain=domain, operator_id=operator_id,
            bucket=bucket, search=search,
        )
    except InventoryError as exc:
        raise _problem(exc, "/api/inventory/workload/contacts")


@router.get(
    "/attention",
    summary="Owned contacts whose representative is inactive",
)
async def get_inventory_attention(
    request: Request,
    domain: Literal["agent", "buyer", "lead"] = Query("agent"),
    current_user: dict = Depends(get_current_user),
):
    service = InventoryService(get_db(request))
    try:
        return await service.list_needs_attention(current_user=current_user, domain=domain)
    except InventoryError as exc:
        raise _problem(exc, "/api/inventory/attention")


@router.post(
    "/allocations/return",
    response_model=ReturnUntouchedResponse,
    summary="Return genuinely untouched allocations to shared inventory",
)
async def return_untouched_allocations(
    request: Request,
    data: ReturnUntouchedRequest,
    current_user: dict = Depends(require_not_demo),
):
    service = InventoryService(get_db(request))
    try:
        return await service.return_untouched(
            current_user=current_user,
            domain=data.domain,
            entity_ids=data.entity_ids,
            reason=data.reason,
        )
    except InventoryError as exc:
        raise _problem(exc, "/api/inventory/allocations/return")


@router.post(
    "/campaigns/{campaign_id}/archive",
    response_model=CampaignSummary,
    summary="Archive a campaign without destroying acquisition or membership history",
)
async def archive_inventory_campaign(
    campaign_id: str,
    request: Request,
    data: Optional[CampaignArchiveRequest] = None,
    domain: Literal["agent", "buyer", "lead"] = Query("agent"),
    current_user: dict = Depends(require_not_demo),
):
    service = InventoryService(get_db(request))
    try:
        return await service.archive_campaign(
            current_user=current_user,
            campaign_id=campaign_id,
            domain=domain,
            reason=data.reason if data else None,
        )
    except InventoryError as exc:
        raise _problem(exc, f"/api/inventory/campaigns/{campaign_id}/archive")


@router.post(
    "/campaigns/{campaign_id}/restore",
    response_model=CampaignSummary,
    summary="Restore an archived campaign to active inventory",
)
async def restore_inventory_campaign(
    campaign_id: str,
    request: Request,
    domain: Literal["agent", "buyer", "lead"] = Query("agent"),
    current_user: dict = Depends(require_not_demo),
):
    service = InventoryService(get_db(request))
    try:
        return await service.restore_campaign(
            current_user=current_user,
            campaign_id=campaign_id,
            domain=domain,
        )
    except InventoryError as exc:
        raise _problem(exc, f"/api/inventory/campaigns/{campaign_id}/restore")


@router.get(
    "/review",
    response_model=ReviewListResponse,
    summary="Manager Needs Review queue for ambiguous legacy unowned contacts",
)
async def list_inventory_review(
    request: Request,
    domain: Literal["agent", "buyer", "lead"] = Query("agent"),
    page: int = Query(1, ge=1),
    per_page: int = Query(50, ge=1, le=100),
    current_user: dict = Depends(get_current_user),
):
    service = InventoryService(get_db(request))
    try:
        return await service.list_review(
            current_user=current_user,
            domain=domain,
            organization_id=current_user.get("organization_id"),
            page=page,
            per_page=per_page,
        )
    except InventoryError as exc:
        raise _problem(exc, "/api/inventory/review")


@router.post(
    "/review/resolve",
    response_model=ReviewResolveResponse,
    summary="Resolve Needs Review contacts by assigning or excluding from shared inventory",
)
async def resolve_inventory_review(
    request: Request,
    data: ReviewResolveRequest,
    current_user: dict = Depends(require_not_demo),
):
    service = InventoryService(get_db(request))
    try:
        return await service.resolve_review(
            current_user=current_user,
            domain=data.domain,
            entity_ids=data.entity_ids,
            action=data.action,
            target_operator_id=data.target_operator_id,
            reason=data.reason,
        )
    except InventoryError as exc:
        raise _problem(exc, "/api/inventory/review/resolve")
