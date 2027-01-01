"""
backend/apikeys/router.py

FastAPI router for per-operator API key management
(Settings → API Keys in the SPA):

- GET    /api/api-keys           (list own keys — secrets never included)
- POST   /api/api-keys           (create; raw key returned exactly once;
                                  requires live agent acquisition access)
- DELETE /api/api-keys/{key_id}  (soft-revoke own key)

Thin HTTP layer: all SQL and key mechanics live in apikeys/service.py.
Every route requires a session JWT (get_current_user) — API keys are
managed via the SPA, and keys themselves can never manage keys. Creating
an ingest key is restricted to the agent acquisition domain (admins
bypass); operators without that permission can still list and revoke
their existing keys.
"""

from __future__ import annotations

from fastapi import APIRouter, Depends, HTTPException, status, Request

from apikeys.schemas import ApiKeyCreateRequest, ApiKeyCreateResponse, ApiKeySummary
from apikeys.service import ApiKeysService, KeyLimitExceededError, MAX_ACTIVE_KEYS
from core.deps import get_current_user, get_db, has_agent_access, require_not_demo
from core.errors import problem as create_problem_detail, not_found


router = APIRouter(prefix="/api/api-keys", tags=["api-keys"])


@router.get(
    "",
    response_model=list[ApiKeySummary],
    summary="List the current operator's API keys",
)
async def list_api_keys(
    request: Request,
    current_user: dict = Depends(get_current_user),
):
    """
    GET /api/api-keys

    Returns the operator's keys (newest first), active and revoked.
    The raw secret and its hash are never included — only the display
    prefix and lifecycle timestamps.
    """
    service = ApiKeysService(get_db(request))
    rows = await service.list_keys(current_user["operator_id"])
    return [ApiKeySummary(**row) for row in rows]


@router.post(
    "",
    response_model=ApiKeyCreateResponse,
    status_code=status.HTTP_201_CREATED,
    summary="Create a new API key",
    responses={422: {"description": "Active key limit reached"}},
)
async def create_api_key(
    request: Request,
    data: ApiKeyCreateRequest,
    current_user: dict = Depends(require_not_demo),
):
    """
    POST /api/api-keys

    Creates an ingest-scoped API key. The response is the ONLY payload
    that ever carries the raw key — the client must show it once and
    discard it. Requires live agent acquisition access (admins bypass)
    because both bookmarklet ingestion routes are agent-domain ingestion.
    Response 422 when the operator already has MAX_ACTIVE_KEYS active keys.
    """
    if not has_agent_access(current_user):
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail=create_problem_detail(
                status_code=403,
                error_type="https://dba-system.example.com/errors/forbidden",
                title="Forbidden",
                detail=(
                    "You do not have agent dialer access. "
                    "Contact your administrator."
                ),
                instance=request.url.path,
            ),
        )
    service = ApiKeysService(get_db(request))
    try:
        row = await service.create_key(current_user["operator_id"], data.name.strip())
    except KeyLimitExceededError:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail=create_problem_detail(
                status_code=422,
                error_type="https://dba-system.example.com/errors/validation",
                title="Key Limit Reached",
                detail=f"Maximum of {MAX_ACTIVE_KEYS} active API keys. Revoke an existing key first.",
                instance=request.url.path,
            ),
        )
    return ApiKeyCreateResponse(**row)


@router.delete(
    "/{key_id}",
    status_code=status.HTTP_204_NO_CONTENT,
    summary="Revoke an API key",
    responses={404: {"description": "Resource Not Found"}},
)
async def revoke_api_key(
    request: Request,
    key_id: str,
    current_user: dict = Depends(get_current_user),
):
    """
    DELETE /api/api-keys/{key_id}

    Soft-revokes the key (revoked_at set; row kept for audit). Only the
    owning operator can revoke a key. Response 404 for unknown ids,
    other operators' keys, and already-revoked keys alike — existence is
    not leaked across operators.
    """
    service = ApiKeysService(get_db(request))
    revoked = await service.revoke_key(key_id, current_user["operator_id"])
    if not revoked:
        raise not_found("API key not found.", request.url.path)
