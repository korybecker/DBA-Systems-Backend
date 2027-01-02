"""
backend/test_phase5f_org_cleanup.py

Phase 5F.1B.1 focused unit regressions for removal of public organization
signup.

- The main application no longer registers POST /api/organizations/signup; the
  route is absent from the OpenAPI schema and returns 404.
- No public replacement organization-creation route exists.
- Real PostgreSQL regressions for record-free rejection and preserved
  provisioning/eligibility live in test_phase5f_org_cleanup_db.py.
"""

from __future__ import annotations

import asyncio

import httpx

from main import app


SIGNUP_PAYLOAD = {
    "organization_name": "Public Attempt LLC",
    "first_name": "Public",
    "last_name": "Attempt",
    "email": "public-attempt@example.com",
    "password": "Password123!",
}


def _post_signup():
    async def run():
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(
            transport=transport, base_url="http://test"
        ) as client:
            return await client.post(
                "/api/organizations/signup", json=SIGNUP_PAYLOAD
            )

    return asyncio.run(run())


def test_public_organization_signup_endpoint_is_removed():
    response = _post_signup()
    assert response.status_code == 404, response.text


def test_organization_signup_route_is_absent_from_app_and_openapi():
    signup_paths = [
        route.path
        for route in app.router.routes
        if getattr(route, "path", "") == "/api/organizations/signup"
    ]
    assert signup_paths == []

    schema = app.openapi()
    assert "/api/organizations/signup" not in schema["paths"]

    # No replacement public organization-creation path is exposed.
    for path in schema["paths"]:
        assert not path.startswith("/api/organizations"), path
