"""Regression coverage for the full application OpenAPI schema.

The schema previously returned HTTP 500 because postponed annotations in
sms.schemas and deal_workflow.router referenced names that were never imported
(Optional, TaskCreateRequest, TaskUpdateRequest, ClosingExceptionRequest).
"""

from __future__ import annotations

import asyncio

import httpx

from main import app


def test_openapi_http_returns_schema_with_affected_request_models():
    async def _request():
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(
            transport=transport, base_url="http://test"
        ) as client:
            return await client.get("/openapi.json")

    response = asyncio.run(_request())
    assert response.status_code == 200, response.text[:500]

    schema = response.json()
    paths = schema["paths"]
    assert "/api/sms/conversations/{conversation_id}/assignment" in paths
    assert "/api/deal-workflow/deals/{deal_id}/tasks" in paths
    assert "/api/deal-workflow/deals/{deal_id}/tasks/{task_id}" in paths
    assert (
        "/api/deal-workflow/deals/{deal_id}/closing-responsibility-exception"
        in paths
    )

    components = schema["components"]["schemas"]
    for model_name in (
        "SmsConversationAssignmentRequest",
        "SmsConversationAssignmentResponse",
        "TaskCreateRequest",
        "TaskUpdateRequest",
        "ClosingExceptionRequest",
    ):
        assert model_name in components, f"missing OpenAPI schema {model_name}"


def test_openapi_schema_generates_without_unresolved_forward_refs():
    schema = app.openapi()
    assert "/api/sms/conversations/{conversation_id}/assignment" in schema["paths"]
    assert "/api/deal-workflow/deals/{deal_id}/tasks" in schema["paths"]
