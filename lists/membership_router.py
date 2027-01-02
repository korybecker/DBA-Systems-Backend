"""
backend/lists/membership_router.py

HTTP surface for durable contact-oriented campaign memberships:

- GET  /api/lists/durable-campaigns?entity_type=...
- GET  /api/campaign-memberships/{entity_type}/{entity_id}
- POST /api/campaign-memberships
- DELETE /api/campaign-memberships/{entity_type}/{entity_id}/{campaign_list_id}

Durable relationships (Nurture/Active/Dormant) and operational queues are
derived from relationship status / operational logic and are intentionally
NOT exposed as editable campaign memberships.
"""

from __future__ import annotations

from typing import Optional

from fastapi import APIRouter, Depends, HTTPException, Query, Request, status
from pydantic import BaseModel, Field

from core.deps import ROLE_ADMIN, get_current_user, get_db
from core.demo import shared_org_visibility_sql
from core.errors import problem as create_problem_detail
from lists.memberships import (
    ENTITY_TYPE_TO_LIST_TYPE,
    NON_MEMBERSHIP_SYSTEM_LISTS,
    add_membership,
    get_memberships_for_entity,
    membership_queue_condition,
    prune_empty_auto_list,
    remove_membership,
)

router = APIRouter(prefix="/api", tags=["campaign-memberships"])

_ENTITY_TABLES = {"lead": "leads", "agent": "agents", "buyer": "buyers"}
_ACCESS_FLAGS = {
    "lead": "prospect_dialer_access",
    "agent": "agent_dialer_access",
    "buyer": "buyer_dialer_access",
}


class AddMembershipRequest(BaseModel):
    entity_type: str = Field(..., pattern="^(lead|agent|buyer)$")
    entity_id: str = Field(..., min_length=1, max_length=200)
    campaign_list_id: str = Field(..., min_length=1, max_length=200)


def _forbidden(request: Request, detail: str) -> HTTPException:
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


def _not_found(request: Request, detail: str) -> HTTPException:
    return HTTPException(
        status_code=status.HTTP_404_NOT_FOUND,
        detail=create_problem_detail(
            status_code=404,
            error_type="https://dba-system.example.com/errors/not-found",
            title="Resource Not Found",
            detail=detail,
            instance=request.url.path,
        ),
    )


def _unprocessable(request: Request, detail: str) -> HTTPException:
    return HTTPException(
        status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
        detail=create_problem_detail(
            status_code=422,
            error_type="https://dba-system.example.com/errors/validation",
            title="Validation Error",
            detail=detail,
            instance=request.url.path,
        ),
    )


def _check_entity_access(current_user: dict, entity_type: str, request: Request) -> None:
    if current_user.get("role") == ROLE_ADMIN:
        return
    flag = _ACCESS_FLAGS.get(entity_type)
    if flag and not current_user.get(flag):
        raise _forbidden(
            request,
            f"You do not have access to manage {entity_type} campaign memberships.",
        )


async def _assert_entity_exists(
    db, entity_type: str, entity_id: str, organization_id: Optional[str], request: Request
) -> None:
    table = _ENTITY_TABLES.get(entity_type)
    if not table:
        raise _unprocessable(request, "Invalid entity_type.")
    row = await db.fetchrow(
        f"""
        SELECT id FROM {table}
        WHERE id = $1 AND deleted_at IS NULL
          AND ($2::TEXT IS NULL OR organization_id = $2)
        """,
        entity_id,
        organization_id,
    )
    if row is None:
        raise _not_found(request, f"{entity_type.title()} not found.")


@router.get(
    "/lists/durable-campaigns",
    summary="List durable campaigns available for membership editing",
)
async def list_durable_campaigns(
    request: Request,
    entity_type: str = Query(..., pattern="^(lead|agent|buyer)$"),
    current_user: dict = Depends(get_current_user),
):
    _check_entity_access(current_user, entity_type, request)
    db = get_db(request)
    list_type = ENTITY_TYPE_TO_LIST_TYPE[entity_type]
    excluded = list(NON_MEMBERSHIP_SYSTEM_LISTS.get(entity_type, frozenset()))
    rows = await db.fetch(
        f"""
        SELECT id, name, list_type, is_directory, auto_prune, organization_id,
               created_at
        FROM campaign_lists
        WHERE deleted_at IS NULL
          AND COALESCE(list_type, $1) = $1
          AND ($2::TEXT IS NULL OR {shared_org_visibility_sql('$2')})
          AND NOT (id = ANY($3::TEXT[]))
        ORDER BY created_at DESC, id DESC
        """,
        list_type,
        current_user.get("organization_id"),
        excluded,
    )
    return [dict(row) for row in rows]


@router.get(
    "/campaign-memberships/{entity_type}/{entity_id}",
    summary="List a contact's active durable campaign memberships",
)
async def list_contact_memberships(
    entity_type: str,
    entity_id: str,
    request: Request,
    current_user: dict = Depends(get_current_user),
):
    if entity_type not in _ENTITY_TABLES:
        raise _unprocessable(request, "Invalid entity_type.")
    _check_entity_access(current_user, entity_type, request)
    db = get_db(request)
    await _assert_entity_exists(
        db, entity_type, entity_id, current_user.get("organization_id"), request
    )
    return await get_memberships_for_entity(
        db, entity_type=entity_type, entity_id=entity_id
    )


@router.post(
    "/campaign-memberships",
    status_code=status.HTTP_201_CREATED,
    summary="Add a durable campaign membership to a contact",
)
async def add_contact_membership(
    data: AddMembershipRequest,
    request: Request,
    current_user: dict = Depends(get_current_user),
):
    _check_entity_access(current_user, data.entity_type, request)
    db = get_db(request)
    await _assert_entity_exists(
        db, data.entity_type, data.entity_id,
        current_user.get("organization_id"), request,
    )
    membership_id = await add_membership(
        db,
        entity_type=data.entity_type,
        entity_id=data.entity_id,
        campaign_list_id=data.campaign_list_id,
        organization_id=current_user.get("organization_id"),
        actor_operator_id=current_user.get("operator_id"),
        origin="manual",
    )
    if membership_id is None:
        raise _unprocessable(
            request,
            "That list is not an eligible durable campaign for this contact type "
            "(relationship lists and operational queues are managed elsewhere).",
        )
    return {
        "id": membership_id,
        "entity_type": data.entity_type,
        "entity_id": data.entity_id,
        "campaign_list_id": data.campaign_list_id,
    }


@router.delete(
    "/campaign-memberships/{entity_type}/{entity_id}/{campaign_list_id}",
    summary="Remove a contact from a durable campaign (preserves other memberships)",
)
async def remove_contact_membership(
    entity_type: str,
    entity_id: str,
    campaign_list_id: str,
    request: Request,
    reason: Optional[str] = Query(None, max_length=500),
    current_user: dict = Depends(get_current_user),
):
    if entity_type not in _ENTITY_TABLES:
        raise _unprocessable(request, "Invalid entity_type.")
    _check_entity_access(current_user, entity_type, request)
    db = get_db(request)
    await _assert_entity_exists(
        db, entity_type, entity_id, current_user.get("organization_id"), request
    )
    removed = await remove_membership(
        db,
        entity_type=entity_type,
        entity_id=entity_id,
        campaign_list_id=campaign_list_id,
        actor_operator_id=current_user.get("operator_id"),
        reason=reason or "removed_by_user",
    )
    # If the legacy operational pointer referenced this campaign, detach it so
    # the removal is visible there too; other memberships and the contact are
    # untouched.
    table = _ENTITY_TABLES[entity_type]
    await db.execute(
        f"""
        UPDATE {table}
        SET list_id = NULL, updated_at = $1
        WHERE id = $2 AND list_id = $3
        """,
        __import__("datetime").datetime.now(
            __import__("datetime").timezone.utc
        ).isoformat(),
        entity_id,
        campaign_list_id,
    )
    await prune_empty_auto_list(db, campaign_list_id)
    if not removed:
        return {"removed": False, "entity_id": entity_id, "campaign_list_id": campaign_list_id}
    return {"removed": True, "entity_id": entity_id, "campaign_list_id": campaign_list_id}
