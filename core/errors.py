"""
backend/core/errors.py

RFC 7807 Problem Details helpers shared by every router.

- problem(): build the problem-details dict (for HTTPException detail=...).
- problem_response(): build a JSONResponse carrying a problem-details body.
- not_found(): build a standard 404 HTTPException for a missing resource.
"""

from __future__ import annotations

from fastapi import HTTPException, status
from fastapi.responses import JSONResponse

ERROR_BASE = "https://dba-system.example.com/errors"


def problem(
    status_code: int,
    error_type: str,
    title: str,
    detail: str,
    instance: str,
    errors: list[dict[str, str]] | None = None,
) -> dict:
    """Create an RFC 7807 Problem Details response dict."""
    body = {
        "type": error_type,
        "title": title,
        "status": status_code,
        "detail": detail,
        "instance": instance,
    }
    if errors:
        body["errors"] = errors
    return body


def problem_response(
    status_code: int,
    error_type: str,
    title: str,
    detail: str,
    instance: str,
) -> JSONResponse:
    """Create an RFC 7807 Problem Details error as a JSONResponse."""
    return JSONResponse(
        status_code=status_code,
        content=problem(status_code, error_type, title, detail, instance),
    )


def not_found(detail: str, instance: str) -> HTTPException:
    """Standard 404 Resource Not Found HTTPException (RFC 7807 body)."""
    return HTTPException(
        status_code=status.HTTP_404_NOT_FOUND,
        detail=problem(
            status_code=404,
            error_type=f"{ERROR_BASE}/not-found",
            title="Resource Not Found",
            detail=detail,
            instance=instance,
        ),
    )
