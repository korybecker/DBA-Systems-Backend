"""
backend/lists/router.py

FastAPI router for the explicit List Claiming engine.
Thin HTTP layer: all database operations live in lists/service.py.
"""

from __future__ import annotations

from fastapi import APIRouter, Depends, HTTPException, Request, status

from core.deps import get_db, get_current_user, require_admin
from core.errors import problem as create_problem_detail
from lists.schemas import ClaimStateResponse, CreateListRequest, CreateListResponse, DeleteListResponse
from lists.service import (
    ListClaimService,
    ListNotFoundError,
    AlreadyClaimedError,
    ClaimLimitReachedError,
    ClaimRetiredError,
    ListArchiveBlockedError,
    ScopeForbiddenError,
    NotClaimOwnerError,
    SystemListProtectedError,
    DuplicateListNameError,
    InvalidListNameError,
    CLAIM_LIMIT_MESSAGE,
)


router = APIRouter(prefix="/api/lists", tags=["lists"])


@router.post(
    "",
    response_model=CreateListResponse,
    status_code=status.HTTP_201_CREATED,
    summary="Create a custom campaign list",
    responses={
        401: {"description": "Authentication Failed"},
        403: {"description": "Dialer scope not granted for this list type"},
        409: {"description": "A list with this name already exists"},
        422: {"description": "Invalid list name"},
    },
)
async def create_list(
    payload: CreateListRequest,
    request: Request,
    current_user: dict = Depends(get_current_user),
):
    """
    POST /api/lists

    Creates an operator-owned custom campaign list. Any caller with the dialer
    scope matching the list type may create one; admins bypass the scope gate.
    Names are unique per organization + list type (case-insensitive).
    """
    service = ListClaimService(get_db(request))

    try:
        result = await service.create_list(
            payload.name,
            payload.list_type,
            current_user,
        )
    except ScopeForbiddenError as e:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail=create_problem_detail(
                status_code=403,
                error_type="https://dba-system.example.com/errors/forbidden",
                title="Forbidden",
                detail=f"You do not have {e} dialer access. Contact your administrator.",
                instance="/api/lists",
            ),
        )
    except DuplicateListNameError as e:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=create_problem_detail(
                status_code=409,
                error_type="https://dba-system.example.com/errors/duplicate-resource",
                title="List Already Exists",
                detail=f'A campaign list named "{e.name}" already exists.',
                instance="/api/lists",
            ),
        )
    except InvalidListNameError:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail=create_problem_detail(
                status_code=422,
                error_type="https://dba-system.example.com/errors/validation",
                title="Validation Error",
                detail="List name must not be blank.",
                instance="/api/lists",
            ),
        )

    return CreateListResponse(**result)


@router.post(
    "/{list_id}/claim",
    response_model=ClaimStateResponse,
    summary="Claim a campaign list for the current caller",
    responses={
        401: {"description": "Authentication Failed"},
        403: {"description": "Dialer scope not granted for this list type"},
        404: {"description": "List not found"},
        409: {"description": "List already claimed, or claim limit reached"},
    },
)
async def claim_list(
    list_id: str,
    request: Request,
    current_user: dict = Depends(get_current_user),
):
    """
    POST /api/lists/{list_id}/claim

    Claims the list exclusively for the caller's power dialer. Cold callers
    are limited to 2 active claimed lists and to the list types covered by
    their access scopes.
    """
    service = ListClaimService(get_db(request))

    try:
        result = await service.claim_list(list_id, current_user)
    except ListNotFoundError:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=create_problem_detail(
                status_code=404,
                error_type="https://dba-system.example.com/errors/not-found",
                title="Resource Not Found",
                detail="Campaign list not found.",
                instance=f"/api/lists/{list_id}/claim",
            ),
        )
    except ScopeForbiddenError as e:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail=create_problem_detail(
                status_code=403,
                error_type="https://dba-system.example.com/errors/forbidden",
                title="Forbidden",
                detail=f"You do not have {e} dialer access. Contact your administrator.",
                instance=f"/api/lists/{list_id}/claim",
            ),
        )
    except ClaimLimitReachedError:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=create_problem_detail(
                status_code=409,
                error_type="https://dba-system.example.com/errors/claim-limit",
                title="Claim Limit Reached",
                detail=CLAIM_LIMIT_MESSAGE,
                instance=f"/api/lists/{list_id}/claim",
            ),
        )
    except AlreadyClaimedError as e:
        owner = f" by {e.claimed_by_name}" if e.claimed_by_name else ""
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=create_problem_detail(
                status_code=409,
                error_type="https://dba-system.example.com/errors/already-claimed",
                title="List Already Claimed",
                detail=f"This list is already claimed{owner}.",
                instance=f"/api/lists/{list_id}/claim",
            ),
        )
    except ClaimRetiredError as e:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=create_problem_detail(
                status_code=409,
                error_type="https://dba-system.example.com/errors/claim-retired",
                title="List Claiming Retired",
                detail=str(e),
                instance=f"/api/lists/{list_id}/claim",
            ),
        )

    return ClaimStateResponse(**result, message="List claimed.")


@router.post(
    "/{list_id}/unclaim",
    response_model=ClaimStateResponse,
    summary="Release a claimed list (owner unclaim or admin force release)",
    responses={
        401: {"description": "Authentication Failed"},
        403: {"description": "Only the claim owner or an admin may release"},
        404: {"description": "List not found"},
    },
)
async def unclaim_list(
    list_id: str,
    request: Request,
    current_user: dict = Depends(get_current_user),
):
    """
    POST /api/lists/{list_id}/unclaim

    The claim owner unclaims their list when finished dialing. ADMIN-role
    users may force-release any list ("Admin Release").
    """
    service = ListClaimService(get_db(request))

    try:
        result = await service.unclaim_list(list_id, current_user)
    except ListNotFoundError:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=create_problem_detail(
                status_code=404,
                error_type="https://dba-system.example.com/errors/not-found",
                title="Resource Not Found",
                detail="Campaign list not found.",
                instance=f"/api/lists/{list_id}/unclaim",
            ),
        )
    except NotClaimOwnerError:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail=create_problem_detail(
                status_code=403,
                error_type="https://dba-system.example.com/errors/forbidden",
                title="Forbidden",
                detail="Only the claiming caller or an administrator can release this list.",
                instance=f"/api/lists/{list_id}/unclaim",
            ),
        )
    except ClaimRetiredError as e:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=create_problem_detail(
                status_code=409,
                error_type="https://dba-system.example.com/errors/claim-retired",
                title="List Claiming Retired",
                detail=str(e),
                instance=f"/api/lists/{list_id}/unclaim",
            ),
        )

    return ClaimStateResponse(**result, message="List released.")


@router.delete(
    "/{list_id}",
    response_model=DeleteListResponse,
    summary="Delete a campaign list and trash every member prospect/agent (ADMIN only)",
    responses={
        401: {"description": "Authentication Failed"},
        403: {"description": "ADMIN role required, or the list is a protected system list"},
        404: {"description": "List not found"},
    },
)
async def delete_list(
    list_id: str,
    request: Request,
    current_user: dict = Depends(require_admin),
):
    """
    DELETE /api/lists/{list_id}

    Soft-deletes the campaign list and every prospect/agent assigned to it.
    Members land on their corresponding Trash page sections (Leads/Prospects
    for leads, Agents for agents) where they can be restored. Seeded system
    lists are never deletable.
    """
    service = ListClaimService(get_db(request))

    try:
        result = await service.delete_list(list_id, current_user)
    except ListNotFoundError:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=create_problem_detail(
                status_code=404,
                error_type="https://dba-system.example.com/errors/not-found",
                title="Resource Not Found",
                detail="Campaign list not found.",
                instance=f"/api/lists/{list_id}",
            ),
        )
    except SystemListProtectedError:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail=create_problem_detail(
                status_code=403,
                error_type="https://dba-system.example.com/errors/forbidden",
                title="Forbidden",
                detail="System lists are shared infrastructure and cannot be deleted.",
                instance=f"/api/lists/{list_id}",
            ),
        )
    except ListArchiveBlockedError as e:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=create_problem_detail(
                status_code=409,
                error_type="https://dba-system.example.com/errors/archive-blocked",
                title="Campaign Has Available Inventory",
                detail=str(e),
                instance=f"/api/lists/{list_id}",
            ),
        )

    return DeleteListResponse(**result)
