"""Request-validation coverage for endpoints whose body annotations were
previously unresolved during OpenAPI generation.

These tests verify FastAPI returns 422 validation responses (not 500/NameError)
for invalid payloads and that the request models accept valid payloads.
"""

from __future__ import annotations

from fastapi import FastAPI
from fastapi.testclient import TestClient

from core.deps import get_current_user
from deal_workflow.router import router as deal_workflow_router
from deal_workflow.schemas import (
    ClosingExceptionRequest,
    TaskCreateRequest,
    TaskUpdateRequest,
)
from sms.router import router as sms_router
from sms.schemas import SmsConversationAssignmentRequest

_ADMIN = {
    "sub": "admin",
    "username": "admin",
    "operator_id": "op-admin",
    "role": "admin",
    "organization_id": "org-driven-by-assets",
    "is_demo": False,
    "training_restricted": False,
}


def _client() -> TestClient:
    app = FastAPI()
    app.state.db = object()
    app.include_router(sms_router)
    app.include_router(deal_workflow_router)
    app.dependency_overrides[get_current_user] = lambda: _ADMIN
    return TestClient(app)


def test_sms_assignment_request_validation(monkeypatch):
    monkeypatch.setenv("PHASE5D_ENABLED", "true")
    client = _client()

    invalid = client.put(
        "/api/sms/conversations/conv-1/assignment",
        json={"operator_id": ["not-a-string"]},
    )
    assert invalid.status_code == 422, invalid.text

    assert SmsConversationAssignmentRequest.model_validate(
        {"operator_id": None}
    ).operator_id is None
    assert SmsConversationAssignmentRequest.model_validate(
        {"operator_id": "op-1"}
    ).operator_id == "op-1"


def test_deal_workflow_task_and_closing_request_validation(monkeypatch):
    monkeypatch.setenv("PHASE5D_ENABLED", "true")
    client = _client()

    missing_fields = client.post("/api/deal-workflow/deals/deal-1/tasks", json={})
    assert missing_fields.status_code == 422, missing_fields.text

    blank_title = client.post(
        "/api/deal-workflow/deals/deal-1/tasks",
        json={"task_type": "contract", "title": "   "},
    )
    assert blank_title.status_code == 422, blank_title.text

    invalid_status = client.patch(
        "/api/deal-workflow/deals/deal-1/tasks/task-1",
        json={"status": "not-a-status"},
    )
    assert invalid_status.status_code == 422, invalid_status.text

    blank_reason = client.post(
        "/api/deal-workflow/deals/deal-1/closing-responsibility-exception",
        json={"reason": ""},
    )
    assert blank_reason.status_code == 422, blank_reason.text

    assert TaskCreateRequest.model_validate(
        {"task_type": "contract", "title": "Provide contract"}
    ).title == "Provide contract"
    assert TaskUpdateRequest.model_validate({"status": "completed"}).status == "completed"
    assert ClosingExceptionRequest.model_validate(
        {"reason": "TC unavailable"}
    ).reason == "TC unavailable"
