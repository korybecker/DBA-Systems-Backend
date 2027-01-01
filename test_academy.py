"""
backend/test_academy.py

Tests for DBA Academy: quiz grading, exercise/assessment state validation,
curriculum structure seeding metadata, training restriction enforcement
(frontend-agnostic backend dependency), sandbox isolation/side-effect guards,
and qualification rules (unpublished/empty curriculum never qualifies).
"""

from __future__ import annotations

import asyncio
import os
import sys
from types import SimpleNamespace

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import pytest
from fastapi import Depends, FastAPI
from fastapi.testclient import TestClient

from academy import service as academy_service_module
from academy.constants import (
    COMPLIANCE_STATUSES,
    QUALIFICATION_STATUSES,
    REQUIREMENT_TYPES,
    SUPPORTED_ACTIONS,
    SUPPORTED_OUTCOME_VALIDATORS,
)
from academy.evaluation import (
    evaluate_validation,
    grade_quiz,
    validate_assessment_config,
    validate_exercise_config,
)
from academy.schemas import LessonCreateRequest, ProgramUpdateRequest
from academy.service import (
    AcademyService,
    AcademyValidationError,
)
from auth.service import AuthService
from core.deps import get_current_user, require_not_demo
from core.training import (
    is_training_org,
    is_training_restricted,
    training_org_id,
)
from db import training_seed
from db.academy_seed import INITIAL_PROGRAMS, poc_exercise_config

# ── 1. Quiz grading ─────────────────────────────────────────────────────


def _quiz_questions():
    return [
        {
            "id": "q1",
            "question_type": "multiple_choice",
            "prompt": "Pick one",
            "explanation": "A is correct",
            "points": 2,
            "options": [
                {"id": "a", "label": "A", "is_correct": True},
                {"id": "b", "label": "B", "is_correct": False},
            ],
        },
        {
            "id": "q2",
            "question_type": "multiple_selection",
            "prompt": "Pick both",
            "explanation": "A and B",
            "points": 2,
            "options": [
                {"id": "c", "label": "A", "is_correct": True},
                {"id": "d", "label": "B", "is_correct": True},
                {"id": "e", "label": "C", "is_correct": False},
            ],
        },
    ]


def test_quiz_grading_passing_and_feedback():
    result = grade_quiz(
        _quiz_questions(),
        [
            {"question_id": "q1", "selected_option_ids": ["a"]},
            {"question_id": "q2", "selected_option_ids": ["c", "d"]},
        ],
        passing_score=80,
    )
    assert result["passed"] is True
    assert result["score_percent"] == 100
    assert result["feedback"][0]["correct"] is True
    assert result["feedback"][1]["correct_option_ids"] == ["c", "d"]


def test_quiz_grading_requires_exact_multiple_selection_and_fails_below_threshold():
    result = grade_quiz(
        _quiz_questions(),
        [
            {"question_id": "q1", "selected_option_ids": ["a"]},  # 2/4 correct
            {"question_id": "q2", "selected_option_ids": ["c"]},  # partial = wrong
        ],
        passing_score=80,
    )
    assert result["score_percent"] == 50
    assert result["passed"] is False
    assert result["feedback"][1]["correct"] is False


def test_quiz_grading_no_questions_never_passes():
    result = grade_quiz([], [], passing_score=0)
    assert result["score_percent"] == 0
    assert result["passed"] is False


# ── 2. Exercise / assessment validation helpers ─────────────────────────


def _validation_context():
    return {
        "action_log": [
            {
                "action_key": "select_agent_list",
                "payload": {"list_key": "agent_outreach"},
            },
            {
                "action_key": "save_agent_email",
                "payload": {"agent_key": "marcus_reed", "email": "marcus.reed@example.com"},
            },
        ],
        "state": {"selected_list_key": "agent_outreach", "selected_agent_key": "marcus_reed"},
        "agents": {
            "marcus_reed": {
                "id": "agent-1",
                "email": "marcus.reed@example.com",
                "notes": "Requested callback next Tuesday.",
                "list_id": "list-nurture",
            }
        },
        "lists": {
            "agent_outreach": {"id": "list-outreach"},
            "agent_nurture": {"id": "list-nurture"},
        },
        "events": [
            {
                "agent_id": "agent-1",
                "event_time": "2026-12-29T10:00:00+00:00",
                "notes": "Callback next Tuesday",
                "status": "Pending",
            }
        ],
    }


def test_evaluate_validation_supported_types_and_composites():
    ctx = _validation_context()
    assert evaluate_validation(
        {
            "type": "action_performed",
            "params": {
                "action_key": "select_agent_list",
                "payload_match": {"list_key": "agent_outreach"},
            },
        },
        ctx,
    )
    assert evaluate_validation(
        {"type": "state_equals", "params": {"state": {"selected_agent_key": "marcus_reed"}}},
        ctx,
    )
    assert evaluate_validation(
        {
            "type": "agent_email_equals",
            "params": {"agent_key": "marcus_reed", "email": "MARCUS.REED@example.com"},
        },
        ctx,
    )
    assert evaluate_validation(
        {
            "type": "agent_notes_contains",
            "params": {"agent_key": "marcus_reed", "text": "callback next tuesday"},
        },
        ctx,
    )
    assert evaluate_validation(
        {
            "type": "agent_followup_scheduled",
            "params": {"agent_key": "marcus_reed"},
        },
        ctx,
    )
    assert evaluate_validation(
        {
            "type": "agent_in_list",
            "params": {"agent_key": "marcus_reed", "list_key": "agent_nurture"},
        },
        ctx,
    )
    assert evaluate_validation(
        {
            "all_of": [
                {"type": "agent_in_list", "params": {"agent_key": "marcus_reed", "list_key": "agent_nurture"}},
                {"type": "state_equals", "params": {"state": {"selected_list_key": "agent_outreach"}}},
            ]
        },
        ctx,
    )
    assert evaluate_validation(
        {
            "any_of": [
                {"type": "agent_in_list", "params": {"agent_key": "marcus_reed", "list_key": "agent_nurture"}},
                {"type": "agent_in_list", "params": {"agent_key": "marcus_reed", "list_key": "agent_outreach"}},
            ]
        },
        ctx,
    )
    assert not evaluate_validation({"type": "unknown"}, ctx)
    assert not evaluate_validation(
        {"type": "agent_email_equals", "params": {"agent_key": "marcus_reed", "email": "wrong@example.com"}},
        ctx,
    )


def test_exercise_and_assessment_config_validation():
    assert validate_exercise_config(poc_exercise_config()) == []
    assert validate_exercise_config({"steps": []})
    assert validate_exercise_config(
        {"steps": [{"instruction": "Do something", "validation": {"type": "nope"}}]}
    )
    assert validate_assessment_config({"scenario": "", "required_outcomes": []})
    assert validate_assessment_config(
        {
            "scenario": "Handle the callback",
            "required_outcomes": [
                {"id": "o1", "description": "Email saved", "validation": {"type": "unknown"}}
            ],
        }
    )


# ── 3. Initial curriculum structure metadata ────────────────────────────


def test_initial_curriculum_structure_matches_requested_units():
    titles = [program["title"] for program in INITIAL_PROGRAMS]
    assert titles == [
        "Company Fundamentals",
        "Acquisitions Representative Training",
        "Dispositions Representative Training",
    ]
    by_title = {p["title"]: p["units"] for p in INITIAL_PROGRAMS}
    assert by_title["Company Fundamentals"] == [
        "Company Overview",
        "Mission, Vision and Core Values",
        "Organizational Structure",
        "Professional Conduct and Company Policies",
        "Real Estate Wholesaling Fundamentals",
        "Communication and Professional Development",
    ]
    assert by_title["Acquisitions Representative Training"] == [
        "Acquisitions Fundamentals",
        "Direct-to-Agent Acquisitions",
        "Direct-to-Seller Acquisitions",
        "Relationship Management",
        "Property Qualification and Underwriting",
        "Offers and Negotiation",
        "DBA Systems Fundamentals",
        "Agent Management",
        "Power Dialer Operations",
        "Messages and Follow-ups",
        "Opportunity Allocation",
        "Practical Qualification",
    ]
    assert by_title["Dispositions Representative Training"] == [
        "Dispositions Fundamentals",
        "Buyer Sourcing",
        "Buyer Qualification",
        "Investment Strategies and Buy Boxes",
        "Investor Relationship Management",
        "Property Marketing",
        "Buyer Negotiation",
        "DBA Systems Fundamentals",
        "Buyer Management",
        "Power Dialer Operations",
        "Opportunity Distribution",
        "Practical Qualification",
    ]


def test_poc_exercise_uses_supported_semantic_actions_and_validators():
    config = poc_exercise_config()
    assert len(config["steps"]) == 6
    for step in config["steps"]:
        for action in step.get("expected_actions") or []:
            assert action in SUPPORTED_ACTIONS
        # every validator leaf type is registered for admin authoring
        def leaves(spec):
            if "all_of" in spec:
                for c in spec["all_of"]:
                    yield from leaves(c)
            elif "any_of" in spec:
                for c in spec["any_of"]:
                    yield from leaves(c)
            else:
                yield spec
        for leaf in leaves(step["validation"]):
            assert leaf["type"] in SUPPORTED_OUTCOME_VALIDATORS


# ── 4. Training restriction dependency (backend enforcement) ────────────


def _operator_row(**overrides):
    row = {
        "id": "op-employee",
        "username": "new-employee",
        "role": "employee",
        "organization_id": "org-test",
        "is_active": 1,
        "first_name": "New",
        "last_name": "Employee",
        "email": "new@example.com",
        "prospect_dialer_access": 1,
        "agent_dialer_access": 1,
        "buyer_dialer_access": 0,
        "training_required": 1,
        "training_qualified_at": None,
        "training_requalification_required": 0,
    }
    row.update(overrides)
    return row


class _FakeDB:
    def __init__(self, row):
        self.row = row

    async def fetchrow(self, query, *params):
        if "COALESCE(is_demo, 0) AS is_demo FROM organizations WHERE id = $1" in " ".join(query.split()):
            return {
                "id": params[0] if params else self.row.get("organization_id"),
                "name": "Test Organization",
                "is_approved": 1,
                "is_demo": 0,
            }
        return self.row


def _training_app(db_row):
    app = FastAPI()
    app.state.db = _FakeDB(db_row)

    @app.get("/api/leads")
    async def leads(current_user: dict = Depends(get_current_user)):
        return {"org": current_user["organization_id"], "training": current_user["is_training_context"]}

    @app.get("/api/agents")
    async def agents(current_user: dict = Depends(get_current_user)):
        return {"org": current_user["organization_id"]}

    @app.get("/api/training/me")
    async def training_me(current_user: dict = Depends(get_current_user)):
        return {"ok": True}

    @app.post("/api/auth/logout")
    async def logout(current_user: dict = Depends(get_current_user)):
        return {"ok": True}

    @app.get("/api/twilio/token")
    async def twilio(current_user: dict = Depends(get_current_user)):
        return {"ok": True}

    @app.get("/api/outbound")
    async def outbound(current_user: dict = Depends(require_not_demo)):
        return {"ok": True}

    return app


def _auth_headers(username="new-employee"):
    token = AuthService.create_access_token(subject=username)
    return {"Authorization": f"Bearer {token}"}


def test_new_employee_is_blocked_from_production_but_can_access_training():
    client = TestClient(_training_app(_operator_row()))
    headers = _auth_headers()
    blocked = client.get("/api/leads", headers=headers)
    assert blocked.status_code == 403
    body = blocked.json()["detail"]
    assert body["type"] == "https://dba-system.example.com/errors/training-required"
    assert body["title"] == "Training Required"
    assert body["instance"] == "/api/leads"

    # Direct navigation to other production APIs cannot bypass restrictions.
    assert client.get("/api/twilio/token", headers=headers).status_code == 403
    assert client.get("/api/agents", headers=headers).status_code == 403

    # Academy material, logout, account/session endpoint remain reachable.
    assert client.get("/api/training/me", headers=headers).status_code == 200
    assert client.post("/api/auth/logout", headers=headers).status_code == 200


def test_existing_accounts_and_admins_are_not_restricted():
    existing = TestClient(
        _training_app(_operator_row(training_required=0, id="op-existing"))
    )
    assert existing.get("/api/leads", headers=_auth_headers("new-employee")).status_code == 200

    admin = TestClient(
        _training_app(
            _operator_row(
                id="op-admin",
                username="new-employee",
                role="admin",
                training_required=1,
                training_qualified_at=None,
            )
        )
    )
    assert admin.get("/api/leads", headers=_auth_headers()).status_code == 200

    qualified = TestClient(
        _training_app(
            _operator_row(
                id="op-qualified",
                training_qualified_at="2026-01-01T00:00:00+00:00",
            )
        )
    )
    assert qualified.get("/api/leads", headers=_auth_headers()).status_code == 200


def test_training_context_swaps_to_isolated_sandbox_and_blocks_unlisted_paths(monkeypatch):
    calls = []

    async def fake_ensure(db, operator_id, organization_id):
        calls.append((operator_id, organization_id))
        return {"sandbox_organization_id": training_org_id(operator_id), "state": {}}

    monkeypatch.setattr(training_seed, "ensure_training_environment", fake_ensure)

    client = TestClient(_training_app(_operator_row()))
    headers = {**_auth_headers(), "X-Training-Context": "1"}
    response = client.get("/api/leads", headers=headers)
    assert response.status_code == 200
    data = response.json()
    assert data["org"] == training_org_id("op-employee")
    assert data["training"] is True
    assert calls[0] == ("op-employee", "org-test")

    # Allowlisted CRM paths honor the sandbox, but outbound/admin/auth paths
    # are never exposed via the training-context header.
    assert client.get("/api/agents", headers=headers).status_code == 200
    assert client.get("/api/twilio/token", headers=headers).status_code == 403
    assert client.get("/api/outbound", headers=headers).status_code == 403


def test_require_not_demo_also_blocks_training_context():
    app = FastAPI()

    @app.get("/outbound")
    async def outbound(current_user: dict = Depends(require_not_demo)):
        return {"ok": True}

    app.dependency_overrides[get_current_user] = lambda: {
        "authenticated": True,
        "username": "trainee",
        "operator_id": "op-1",
        "role": "employee",
        "organization_id": training_org_id("op-1"),
        "is_demo": False,
        "is_training_context": True,
    }
    response = TestClient(app).get("/outbound")
    assert response.status_code == 403
    assert response.json()["detail"]["type"] == (
        "https://dba-system.example.com/errors/training-restricted"
    )


def test_training_helpers_and_sandbox_ids_are_per_employee():
    assert is_training_org(training_org_id("a")) is True
    assert is_training_org("org-driven-by-assets") is False
    assert is_training_restricted("employee", True, None, False) is True
    assert is_training_restricted("admin", True, None, False) is False
    assert is_training_restricted("employee", False, None, False) is False
    assert is_training_restricted("employee", True, "2026-01-01", True) is True
    assert is_training_restricted("employee", True, "2026-01-01", False) is False

    a_id = training_seed.sandbox_agent_id("operator-a", "marcus_reed")
    b_id = training_seed.sandbox_agent_id("operator-b", "marcus_reed")
    assert a_id != b_id


def test_notification_emit_skips_training_sandbox():
    from notifications.service import NotificationService

    class _NoQueryDB:
        async def fetchrow(self, *args, **kwargs):
            raise AssertionError("training sandbox must not query notifications")

        async def fetch(self, *args, **kwargs):
            raise AssertionError("training sandbox must not query notifications")

        async def execute(self, *args, **kwargs):
            raise AssertionError("training sandbox must not write notifications")

    service = NotificationService(_NoQueryDB())
    count = asyncio.run(
        service.emit(
            event_type="team.employee_created",
            organization_id=training_org_id("op-1"),
            title="Test",
            body="Test",
        )
    )
    assert count == 0


# ── 5. Qualification rules & lesson locking (pure service logic) ────────


def _curriculum_lesson(
    lesson_id,
    *,
    unit_id="u1",
    order=0,
    published=True,
    requirement_type="qualification",
    unit_published=True,
    requirement=None,
):
    return {
        "id": lesson_id,
        "program_id": "p1",
        "unit_id": unit_id,
        "title": f"Lesson {lesson_id}",
        "description": "",
        "display_order": order,
        "lesson_type": "text",
        "content": "body",
        "completion_requirement": "acknowledge",
        "passing_score": None,
        "prerequisite_lesson_id": None,
        "requirement_type": requirement or requirement_type,
        "is_published": 1 if published else 0,
        "is_archived": 0,
        "estimated_minutes": None,
        "unit_title": f"Unit {unit_id}",
        "unit_description": "",
        "unit_order": 0,
        "unit_published": 1 if unit_published else 0,
        "created_at": "2026-01-01T00:00:00+00:00",
    }


def test_unpublished_program_or_empty_curriculum_is_not_configured():
    svc = AcademyService(None)
    program = {
        "id": "p1",
        "title": "Program",
        "is_published": 0,
        "is_archived": 0,
        "is_ready_for_qualification": 1,
    }
    lesson = _curriculum_lesson("l1", published=True)
    built = svc._build_program_units(program, [lesson], {}, 1)
    assert built["units"] == []
    assert built["configured"] is False
    assert built["required_lessons"] == 0

    published_program = {**program, "is_published": 1}
    draft = _curriculum_lesson("l1", published=False)
    built_draft = svc._build_program_units(published_program, [draft], {}, 1)
    assert built_draft["units"] == []
    assert built_draft["configured"] is False

    # Published lessons alone are not enough: the program must be explicitly
    # declared ready for qualification.
    not_ready = {**published_program, "is_ready_for_qualification": 0}
    built_not_ready = svc._build_program_units(not_ready, [lesson], {}, 1)
    assert built_not_ready["configured"] is False
    assert built_not_ready["required_lessons"] == 1

    built_ready = svc._build_program_units(published_program, [lesson], {}, 1)
    assert built_ready["configured"] is True


def test_sequential_lesson_locking_and_completed_review():
    svc = AcademyService(None)
    program = {
        "id": "p1",
        "title": "Program",
        "is_published": 1,
        "is_archived": 0,
        "is_ready_for_qualification": 1,
    }
    lessons = [
        _curriculum_lesson("l1", order=0),
        _curriculum_lesson("l2", order=1),
        _curriculum_lesson("l3", order=2),
    ]
    built = svc._build_program_units(program, lessons, {}, 1)
    unit = built["units"][0]
    assert [l["is_available"] for l in unit["lessons"]] == [True, False, False]
    assert "Lesson l1" in unit["lessons"][1]["lock_reason"]
    assert built["progress_percent"] == 0

    progress = {
        ("l1", 1): {"lesson_id": "l1", "cycle": 1, "status": "completed"}
    }
    built2 = svc._build_program_units(program, lessons, progress, 1)
    unit2 = built2["units"][0]
    assert unit2["lessons"][0]["is_completed"] is True
    assert unit2["lessons"][1]["is_available"] is True
    assert unit2["lessons"][2]["is_locked"] is True
    assert built2["progress_percent"] == 33
    assert built2["resume_lesson_id"] == "l2"


def test_requirement_type_ordering_and_non_qualification_never_blocks_qualification():
    svc = AcademyService(None)
    program = {
        "id": "p1",
        "title": "Program",
        "is_published": 1,
        "is_archived": 0,
        "is_ready_for_qualification": 1,
    }
    optional_first = _curriculum_lesson(
        "opt", order=0, requirement_type="optional"
    )
    ce_lesson = _curriculum_lesson(
        "ce", order=1, requirement_type="continuing_education"
    )
    qualification = _curriculum_lesson(
        "q1", order=2, requirement_type="qualification"
    )
    built_no_progress = svc._build_program_units(
        program, [optional_first, ce_lesson, qualification], {}, 1
    )
    views = built_no_progress["units"][0]["lessons"]
    # Qualification renders first despite later display_order.
    assert [l["id"] for l in views] == ["q1", "ce", "opt"]
    # Optional and CE lessons do not lock the qualification lesson.
    assert views[0]["is_available"] is True
    # Optional/CE without assignment are not obligations and not overdue.
    assert views[1]["is_assigned"] is False
    assert views[1]["is_overdue"] is False
    assert built_no_progress["continuing_education_lessons"] == 0
    assert built_no_progress["optional_lessons"] == 1

    # A prerequisite that is optional must not block a qualification lesson.
    q_with_optional_prereq = {
        **qualification,
        "prerequisite_lesson_id": "opt",
    }
    built = svc._build_program_units(
        program, [optional_first, ce_lesson, q_with_optional_prereq], {}, 1
    )
    q_view = next(
        l
        for l in built["units"][0]["lessons"]
        if l["id"] == "q1"
    )
    assert q_view["is_locked"] is False
    assert q_view["is_available"] is True


def test_qualification_lesson_assigned_to_qualified_employee_becomes_ce():
    svc = AcademyService(None)
    program = {
        "id": "p1",
        "title": "Program",
        "is_published": 1,
        "is_archived": 0,
        "is_ready_for_qualification": 1,
    }
    lesson = _curriculum_lesson("l1", published=True)
    assignment = {
        "assignment_id": "a1",
        "lesson_id": "l1",
        "deadline_mode": "relative",
        "deadline_at": "2020-01-01T00:00:00+00:00",
    }
    built = svc._build_program_units(
        program,
        [lesson],
        {},
        1,
        context={
            "qualified_current": True,
            "assignments_by_lesson": {"l1": assignment},
        },
    )
    view = built["units"][0]["lessons"][0]
    assert view["requirement_type"] == "qualification"
    assert view["effective_requirement_type"] == "continuing_education"
    assert view["assignment_id"] == "a1"
    assert view["is_overdue"] is True
    assert view["training_state"] == "overdue"
    assert built["qualification_progress_percent"] == 100
    # Lesson remains accessible when overdue.
    assert view["is_available"] is True


def test_deadline_resolution_modes_and_future_fixed_rejection():
    svc = AcademyService(None)
    from datetime import datetime, timezone

    anchor = datetime(2026, 1, 10, 12, 0, 0, tzinfo=timezone.utc)
    assert svc._resolve_deadline("none", None, None) == ("none", None, None, None)
    mode, date, days, at = svc._resolve_deadline("relative", None, 14, base=anchor)
    assert (mode, date, days) == ("relative", None, 14)
    assert at == "2026-01-24T12:00:00+00:00"
    mode, date, days, at = svc._resolve_deadline("fixed", "2026-02-01", None)
    assert (mode, date, days) == ("fixed", "2026-02-01", None)
    assert at == "2026-02-01T23:59:59+00:00"
    with pytest.raises(AcademyValidationError):
        svc._resolve_deadline("fixed", None, None)
    with pytest.raises(AcademyValidationError):
        svc._resolve_deadline("relative", None, None)
    with pytest.raises(AcademyValidationError):
        svc._validate_future_deadline(True, "fixed")
    # Relative and no deadlines are valid for future enrollees.
    svc._validate_future_deadline(True, "relative")
    svc._validate_future_deadline(True, "none")


def test_ce_obligations_overdue_completion_and_optional_exclusion():
    svc = AcademyService(None)
    now = "2026-02-10T00:00:00+00:00"
    assignments = [
        {
            "assignment_id": "a1",
            "program_id": "p1",
            "lesson_id": "l1",
            "lesson_title": "Updated SOP",
            "lesson_type": "text",
            "lesson_requirement_type": "continuing_education",
            "lesson_published": 1,
            "lesson_archived": 0,
            "lesson_deleted_at": None,
            "unit_id": "u1",
            "unit_title": "Unit",
            "unit_published": 1,
            "unit_archived": 0,
            "unit_deleted_at": None,
            "program_title": "Program",
            "program_published": 1,
            "program_archived": 0,
            "program_deleted_at": None,
            "deadline_mode": "fixed",
            "deadline_at": "2026-02-01T23:59:59+00:00",
            "assigned_at": "2026-01-20T00:00:00+00:00",
            "source": "publishing",
        },
        {
            "assignment_id": "a2",
            "program_id": "p1",
            "lesson_id": "l2",
            "lesson_title": "Optional thing",
            "lesson_type": "text",
            "lesson_requirement_type": "optional",
            "lesson_published": 1,
            "lesson_archived": 0,
            "lesson_deleted_at": None,
            "unit_id": "u1",
            "unit_title": "Unit",
            "unit_published": 1,
            "unit_archived": 0,
            "unit_deleted_at": None,
            "program_title": "Program",
            "program_published": 1,
            "program_archived": 0,
            "program_deleted_at": None,
            "deadline_mode": "none",
            "deadline_at": None,
            "assigned_at": "2026-01-20T00:00:00+00:00",
            "source": "manual",
        },
        {
            "assignment_id": "a3",
            "program_id": "p1",
            "lesson_id": "l3",
            "lesson_title": "New qual lesson",
            "lesson_type": "text",
            "lesson_requirement_type": "qualification",
            "lesson_published": 1,
            "lesson_archived": 0,
            "lesson_deleted_at": None,
            "unit_id": "u1",
            "unit_title": "Unit",
            "unit_published": 1,
            "unit_archived": 0,
            "unit_deleted_at": None,
            "program_title": "Program",
            "program_published": 1,
            "program_archived": 0,
            "program_deleted_at": None,
            "deadline_mode": "none",
            "deadline_at": None,
            "assigned_at": "2026-01-20T00:00:00+00:00",
            "source": "publishing",
        },
    ]

    obligations = svc._build_ce_obligations(
        assignments, {"p1"}, {}, qualified=True, now=now
    )
    # Optional excluded; qualification-as-CE included for qualified employee.
    assert {o["assignment_id"] for o in obligations} == {"a1", "a3"}
    overdue = next(o for o in obligations if o["assignment_id"] == "a1")
    assert overdue["is_overdue"] is True
    assert overdue["training_state"] == "overdue"
    assert overdue["deadline_at"] == "2026-02-01T23:59:59+00:00"

    # While requalifying, the qualification lesson is an initial requirement,
    # not a CE obligation.
    requal = svc._build_ce_obligations(
        assignments, {"p1"}, {}, qualified=False, now=now
    )
    assert {o["assignment_id"] for o in requal} == {"a1"}

    # Completing the overdue lesson clears overdue but preserves deadline and
    # completion timestamp for administrative review.
    progress = {
        ("l1", 1): {
            "lesson_id": "l1",
            "cycle": 1,
            "status": "completed",
            "completed_at": "2026-02-12T10:00:00+00:00",
        }
    }
    completed = svc._build_ce_obligations(
        assignments, {"p1"}, progress, qualified=True, now=now
    )
    done = next(o for o in completed if o["assignment_id"] == "a1")
    assert done["is_completed"] is True
    assert done["is_overdue"] is False
    assert done["training_state"] == "completed"
    assert done["deadline_at"] == "2026-02-01T23:59:59+00:00"
    assert done["completed_at"] == "2026-02-12T10:00:00+00:00"


def _async_return(value):
    async def inner(*args, **kwargs):
        return value

    return inner


def _record_qualified_stub(calls):
    async def inner(operator, entries, now):
        calls.append((operator["id"], now))
        operator["training_qualified_at"] = now
        operator["training_requalification_required"] = 0

    return inner


def test_compute_status_qualification_rules():
    svc = AcademyService(None)
    qualified_calls = []
    svc._load_progress_map = _async_return({})
    svc._load_ce_assignments = _async_return([])
    svc._record_qualified = _record_qualified_stub(qualified_calls)

    enrollments = []
    svc._load_active_enrollments = _async_return(enrollments)
    svc._load_all_program_curricula = _async_return({})

    base_operator = {
        "id": "emp-1",
        "role": "employee",
        "organization_id": "org-1",
        "training_required": 1,
        "training_qualified_at": None,
        "training_requalification_required": 0,
    }

    state = asyncio.run(svc._compute_status(base_operator, persist=True))
    assert state["qualification_status"] == "awaiting_configuration"
    assert state["restricted"] is True
    assert state["awaiting_configuration"] is True
    assert state["qualification_progress_percent"] == 0

    existing = {**base_operator, "training_required": 0}
    state_existing = asyncio.run(svc._compute_status(existing))
    assert state_existing["qualification_status"] == "not_required"
    assert state_existing["restricted"] is False

    def _enrollment():
        return [
            {
                "enrollment_id": "e1",
                "program_id": "p1",
                "cycle": 1,
                "completed_at": None,
                "assigned_at": "2026-01-01",
                "title": "Program",
                "description": "",
                "display_order": 0,
                "is_published": 1,
                "is_archived": 0,
                "is_ready_for_qualification": 1,
                "program_created_at": "2026-01-01",
            }
        ]

    svc._load_active_enrollments = _async_return(_enrollment())
    # Not-ready program with published lessons must NOT qualify (readiness gap).
    svc._load_all_program_curricula = _async_return(
        {"p1": [_curriculum_lesson("l1", published=True)]}
    )
    not_ready_enrollment = {**_enrollment()[0], "is_ready_for_qualification": 0}
    svc._load_active_enrollments = _async_return([not_ready_enrollment])
    state_not_ready = asyncio.run(
        svc._compute_status(base_operator, persist=True)
    )
    assert state_not_ready["qualification_status"] == "awaiting_configuration"
    assert state_not_ready["restricted"] is True
    assert qualified_calls == []

    # Ready program + draft lessons only -> awaiting_configuration.
    svc._load_active_enrollments = _async_return(_enrollment())
    svc._load_all_program_curricula = _async_return(
        {"p1": [_curriculum_lesson("l1", published=False)]}
    )
    state_draft = asyncio.run(svc._compute_status(base_operator, persist=True))
    assert state_draft["qualification_status"] == "awaiting_configuration"
    assert state_draft["restricted"] is True
    assert qualified_calls == []

    # Ready program, published qualification lesson, no progress -> not_started.
    svc._load_all_program_curricula = _async_return(
        {"p1": [_curriculum_lesson("l1", published=True)]}
    )
    state_not_started = asyncio.run(
        svc._compute_status(base_operator, persist=True)
    )
    assert state_not_started["qualification_status"] == "not_started"
    assert state_not_started["restricted"] is True

    # Continuing education / optional lessons never block qualification.
    svc._load_all_program_curricula = _async_return(
        {
            "p1": [
                _curriculum_lesson("l1", published=True),
                _curriculum_lesson(
                    "ce1", published=True, requirement_type="continuing_education", order=1
                ),
                _curriculum_lesson(
                    "opt1", published=True, requirement_type="optional", order=2
                ),
            ]
        }
    )
    svc._load_progress_map = _async_return(
        {
            ("l1", 1): {
                "lesson_id": "l1",
                "cycle": 1,
                "status": "completed",
                "completed_at": "2026-01-02",
            }
        }
    )
    state_done = asyncio.run(svc._compute_status(base_operator, persist=True))
    assert state_done["qualification_status"] == "qualified"
    assert state_done["qualification_progress_percent"] == 100
    assert state_done["restricted"] is False
    assert len(qualified_calls) == 1

    # Already-qualified employee retains qualification when new lessons are
    # published (even uncompleted qualification lessons).
    svc._load_progress_map = _async_return(
        {
            ("l1", 1): {"lesson_id": "l1", "cycle": 1, "status": "completed"},
        }
    )
    svc._load_all_program_curricula = _async_return(
        {
            "p1": [
                _curriculum_lesson("l1", published=True, order=0),
                _curriculum_lesson("l2", published=True, order=1),
            ]
        }
    )
    qualified_operator = {
        **base_operator,
        "training_qualified_at": "2026-01-02T00:00:00+00:00",
    }
    state_grace = asyncio.run(
        svc._compute_status(qualified_operator, persist=True)
    )
    assert state_grace["qualification_status"] == "qualified"
    assert state_grace["restricted"] is False
    assert len(qualified_calls) == 1

    # Explicit requalification restricts until new-cycle completion.
    requal_operator = {
        **base_operator,
        "training_qualified_at": "2026-01-02T00:00:00+00:00",
        "training_requalification_required": 1,
    }
    state_requal = asyncio.run(
        svc._compute_status(requal_operator, persist=True)
    )
    assert state_requal["qualification_status"] == "requalification_required"
    assert state_requal["restricted"] is True


def test_compute_status_qualified_employee_can_be_overdue_on_ce():
    svc = AcademyService(None)
    svc._load_progress_map = _async_return(
        {
            ("l1", 1): {"lesson_id": "l1", "cycle": 1, "status": "completed"},
        }
    )
    svc._load_all_program_curricula = _async_return(
        {
            "p1": [
                _curriculum_lesson("l1", published=True),
                _curriculum_lesson(
                    "ce1", published=True, requirement_type="continuing_education", order=1
                ),
                _curriculum_lesson(
                    "ce2", published=True, requirement_type="continuing_education", order=2
                ),
            ]
        }
    )
    svc._load_active_enrollments = _async_return(
        [
            {
                "enrollment_id": "e1",
                "program_id": "p1",
                "cycle": 1,
                "completed_at": None,
                "assigned_at": "2026-01-01",
                "title": "Program",
                "description": "",
                "display_order": 0,
                "is_published": 1,
                "is_archived": 0,
                "is_ready_for_qualification": 1,
                "program_created_at": "2026-01-01",
            }
        ]
    )

    def _assignment(assignment_id, lesson_id, deadline_at):
        return {
            "assignment_id": assignment_id,
            "program_id": "p1",
            "lesson_id": lesson_id,
            "lesson_title": f"Lesson {lesson_id}",
            "lesson_type": "text",
            "lesson_requirement_type": "continuing_education",
            "lesson_published": 1,
            "lesson_archived": 0,
            "lesson_deleted_at": None,
            "unit_id": "u1",
            "unit_title": "Unit",
            "unit_published": 1,
            "unit_archived": 0,
            "unit_deleted_at": None,
            "program_title": "Program",
            "program_published": 1,
            "program_archived": 0,
            "program_deleted_at": None,
            "deadline_mode": "fixed",
            "deadline_at": deadline_at,
            "assigned_at": "2026-01-01T00:00:00+00:00",
            "source": "publishing",
        }

    svc._load_ce_assignments = _async_return(
        [
            _assignment("a1", "ce1", "2020-01-01T00:00:00+00:00"),
            _assignment("a2", "ce2", "2099-01-01T00:00:00+00:00"),
        ]
    )
    qualified = {
        "id": "emp-1",
        "role": "employee",
        "organization_id": "org-1",
        "training_required": 1,
        "training_qualified_at": "2026-01-02T00:00:00+00:00",
        "training_requalification_required": 0,
    }
    state = asyncio.run(svc._compute_status(qualified, persist=True))
    assert state["qualification_status"] == "qualified"
    assert state["restricted"] is False
    assert state["compliance_status"] == "overdue"
    assert state["ce_overdue_lessons"] == 1
    assert state["ce_outstanding_lessons"] == 2
    assert state["training_display_label"] == "Qualified — 1 Overdue Lesson"

    # Completing the overdue lesson updates compliance to outstanding.
    svc._load_progress_map = _async_return(
        {
            ("l1", 1): {"lesson_id": "l1", "cycle": 1, "status": "completed"},
            ("ce1", 1): {
                "lesson_id": "ce1",
                "cycle": 1,
                "status": "completed",
                "completed_at": "2026-02-01T00:00:00+00:00",
            },
        }
    )
    state2 = asyncio.run(svc._compute_status(qualified, persist=True))
    assert state2["compliance_status"] == "outstanding"
    assert state2["ce_overdue_lessons"] == 0
    assert state2["ce_outstanding_lessons"] == 1
    assert state2["training_display_label"] == "Qualified — 1 Outstanding Lesson"


def test_regression_enrollments_load_when_training_required_disabled():
    """Regression: assigned programs must be retrieved even when mandatory
    training is disabled (training_required=0)."""
    svc = AcademyService(None)
    calls = []

    async def load_enrollments(operator_id, organization_id):
        calls.append((operator_id, organization_id))
        return [
            {
                "enrollment_id": "e1",
                "program_id": "p1",
                "cycle": 1,
                "completed_at": None,
                "assigned_at": "2026-01-01",
                "title": "Optional Program",
                "description": "",
                "display_order": 0,
                "is_published": 1,
                "is_archived": 0,
                "is_ready_for_qualification": 0,
                "program_created_at": "2026-01-01",
            }
        ]

    svc._load_active_enrollments = load_enrollments
    svc._load_progress_map = _async_return({})
    svc._load_ce_assignments = _async_return([])
    svc._load_all_program_curricula = _async_return(
        {
            "p1": [
                _curriculum_lesson(
                    "l1", published=True, requirement_type="optional"
                )
            ]
        }
    )
    operator = {
        "id": "emp-1",
        "role": "admin",
        "organization_id": "org-1",
        "training_required": 0,
        "training_qualified_at": None,
        "training_requalification_required": 0,
    }
    state = asyncio.run(svc._compute_status(operator, persist=True))
    assert calls == [("emp-1", "org-1")]
    assert state["qualification_status"] == "not_required"
    assert [p["id"] for p in state["programs"]] == ["p1"]
    assert state["programs_active"] == 1


def test_admin_list_employees_passes_organization_id_to_status():
    """Regression: the employee table summary must scope Academy lookups to
    the operator's organization, otherwise CE assignments resolve empty and
    Team/Academy statuses diverge."""

    class FakeDb:
        async def fetch(self, sql, *params):
            return [
                {
                    "id": "emp-1",
                    "username": "emp",
                    "email": "emp@example.com",
                    "first_name": "Emp",
                    "last_name": "One",
                    "role": "employee",
                    "is_active": 1,
                    "training_required": 1,
                    "training_qualified_at": "2026-01-02T00:00:00+00:00",
                    "training_requalification_required": 0,
                }
            ]

    svc = AcademyService(FakeDb())
    captured = []

    async def compute_status(operator, persist=True):
        captured.append(operator)
        return {
            "training_required": True,
            "qualification_status": "qualified",
            "qualification_status_label": "Qualified",
            "qualification_progress_percent": 100,
            "qualification_lessons_total": 2,
            "qualification_lessons_completed": 2,
            "qualified_at": "2026-01-02T00:00:00+00:00",
            "requalification_required": False,
            "awaiting_configuration": False,
            "restricted": False,
            "compliance_status": "overdue",
            "compliance_status_label": "Overdue",
            "ce_outstanding_lessons": 1,
            "ce_overdue_lessons": 1,
            "training_display_label": "Qualified — 1 Overdue Lesson",
            "programs": [],
        }

    svc._compute_status = compute_status
    rows = asyncio.run(svc.admin_list_employees("org-1"))
    assert captured[0]["organization_id"] == "org-1"
    assert rows[0]["training_display_label"] == "Qualified — 1 Overdue Lesson"
    assert rows[0]["compliance_status"] == "overdue"


def test_program_readiness_requires_published_qualification_lesson():
    class FakeDb:
        def __init__(self):
            self.executed = False

        async def fetchrow(self, sql, *params):
            return {
                "id": "p1",
                "is_published": 1,
                "is_ready_for_qualification": 0,
            }

        async def execute(self, sql, *params):
            self.executed = True
            return "UPDATE 1"

    db = FakeDb()
    svc = AcademyService(db)
    payload = ProgramUpdateRequest(is_ready_for_qualification=True)

    async def none_published(org_id, program_id):
        return 0

    svc._program_published_qualification_lesson_count = none_published
    with pytest.raises(AcademyValidationError):
        asyncio.run(svc.admin_update_program("org-1", "p1", payload))
    assert db.executed is False

    async def one_published(org_id, program_id):
        return 1

    async def fetch_program(program_id, organization_id):
        return {"id": program_id, "is_ready_for_qualification": True}

    svc._program_published_qualification_lesson_count = one_published
    svc._admin_fetch_program = fetch_program
    result = asyncio.run(svc.admin_update_program("org-1", "p1", payload))
    assert db.executed is True
    assert result["is_ready_for_qualification"] is True


def test_team_display_label_representations():
    assert (
        AcademyService._team_display_label("qualified", 100, 0, 0)
        == "Qualified — Up to Date"
    )
    assert (
        AcademyService._team_display_label("qualified", 100, 2, 2)
        == "Qualified — 2 Overdue Lessons"
    )
    assert (
        AcademyService._team_display_label("qualified", 100, 0, 1)
        == "Qualified — 1 Outstanding Lesson"
    )
    assert (
        AcademyService._team_display_label("in_progress", 65, 0, 0)
        == "Initial Training — 65%"
    )
    assert (
        AcademyService._team_display_label("awaiting_configuration", 0, 0, 0)
        == "Awaiting Configuration"
    )
    assert (
        AcademyService._team_display_label("requalification_required", 0, 0, 0)
        == "Requalification Required"
    )
    assert (
        AcademyService._team_display_label("not_required", 0, 0, 0)
        == "Not Required"
    )


# ── 6. Admin content normalization / exercise config rejection ──────────


def test_admin_lesson_content_normalization_and_validation():
    svc = AcademyService(None)
    assert svc._normalize_lesson_content("text", "## Heading\n\nBody") == "## Heading\n\nBody"
    video = svc._normalize_lesson_content(
        "video", {"video_url": "https://example.com/v", "supporting_text": "Hi"}
    )
    assert svc._expose_lesson_content("video", video)["video_url"] == "https://example.com/v"

    # Invalid practical exercise configuration is rejected on admin save.
    with pytest.raises(AcademyValidationError):
        svc._validate_structured_content(
            "exercise",
            {"steps": [{"instruction": "", "validation": {"type": "unknown"}}]},
        )
    # Draft assessment with no configured outcomes is allowed.
    svc._validate_structured_content("assessment", {"scenario": "", "required_outcomes": []})

    # Lesson create schema rejects invalid lesson types.
    with pytest.raises(Exception):
        LessonCreateRequest(unit_id="u1", title="Bad", lesson_type="hologram")


def test_training_status_vocabulary():
    assert set(QUALIFICATION_STATUSES) == {
        "not_required",
        "awaiting_configuration",
        "not_started",
        "in_progress",
        "qualified",
        "requalification_required",
    }
    assert set(COMPLIANCE_STATUSES) == {
        "not_applicable",
        "up_to_date",
        "outstanding",
        "overdue",
    }
    assert set(REQUIREMENT_TYPES) == {
        "qualification",
        "continuing_education",
        "optional",
    }

# ── 7. Phase 2: flexible lesson content + home resume context ───────────


def test_instructional_content_composition_and_legacy_compat():
    svc = AcademyService(None)

    # Legacy plain-markdown text lesson.
    legacy = svc._extract_instructional("text", "## Heading\n\nBody")
    assert legacy == {"markdown": "## Heading\n\nBody", "videos": [], "documents": []}

    # Composed text lesson: Markdown + video + external documentation reference.
    envelope = svc._normalize_lesson_content(
        "text",
        {
            "markdown": "Read the reference then acknowledge.",
            "videos": [
                {"title": "Intro video", "url": "https://example.com/video"},
                {"title": "Unsafe", "url": "javascript:alert(1)"},
            ],
            "documents": [
                {
                    "title": "Placeholder reading",
                    "url": "https://example.com/reading",
                    "instruction": "Read section 1.",
                },
                {"title": "Bad", "url": "data:text/html,hi"},
            ],
        },
    )
    assert isinstance(envelope, str)
    exposed = svc._expose_lesson_content("text", envelope)
    assert exposed["markdown"] == "Read the reference then acknowledge."
    composed = svc._extract_instructional("text", envelope)
    assert [v["url"] for v in composed["videos"]] == ["https://example.com/video"]
    assert [d["url"] for d in composed["documents"]] == ["https://example.com/reading"]
    assert composed["documents"][0]["instruction"] == "Read section 1."

    # Legacy video lesson stays backwards compatible while exposing instructional.
    video = svc._normalize_lesson_content(
        "video", {"video_url": "https://example.com/v", "title": "Old", "supporting_text": "Notes"}
    )
    assert svc._expose_lesson_content("video", video)["video_url"] == "https://example.com/v"
    video_instructional = svc._extract_instructional("video", video)
    assert video_instructional["videos"] == [{"title": "Old", "url": "https://example.com/v"}]
    assert video_instructional["markdown"] == "Notes"

    # Legacy reading lesson maps to a documentation reference card.
    reading = svc._normalize_lesson_content(
        "reading",
        {
            "document_title": "Confluence Placeholder",
            "document_url": "https://example.com/doc",
            "instructions": "Read the SOP.",
        },
    )
    reading_instructional = svc._extract_instructional("reading", reading)
    assert reading_instructional["documents"] == [
        {
            "title": "Confluence Placeholder",
            "url": "https://example.com/doc",
            "instruction": "Read the SOP.",
        }
    ]

    # Quiz/exercise lessons can carry instructional material alongside activity.
    quiz_content = {"instructions": "Answer", "markdown": "### Context", "videos": [{"title": "Clip", "url": "https://example.com/c"}]}
    quiz_instructional = svc._extract_instructional("quiz", quiz_content)
    assert quiz_instructional["markdown"] == "### Context"
    assert quiz_instructional["videos"][0]["url"] == "https://example.com/c"


def test_instructional_content_url_validation():
    svc = AcademyService(None)
    svc._validate_structured_content(
        "text",
        {
            "markdown": "ok",
            "videos": [{"title": "V", "url": "https://example.com/v.mp4"}],
            "documents": [{"title": "Doc", "url": "https://example.com/d"}],
        },
    )
    with pytest.raises(AcademyValidationError):
        svc._validate_structured_content(
            "text", {"markdown": "ok", "videos": [{"title": "Bad", "url": "javascript:alert(1)"}]}
        )
    with pytest.raises(AcademyValidationError):
        svc._validate_structured_content(
            "quiz", {"markdown": "ok", "documents": [{"title": "Bad", "url": "ftp://example.com"}]}
        )
    with pytest.raises(AcademyValidationError):
        svc._validate_structured_content("reading", {"document_url": "not-a-url"})
    with pytest.raises(AcademyValidationError):
        svc._validate_structured_content(
            "video", {"video_url": "https://example.com/v", "documents": "not-a-list"}
        )


def test_training_home_resume_context_and_display_name():
    svc = AcademyService(None)
    lesson = _curriculum_lesson("l2", order=1)
    program = {
        "id": "p1",
        "title": "Company Fundamentals",
        "description": "Desc",
        "display_order": 0,
        "is_published": 1,
        "is_archived": 0,
        "is_ready_for_qualification": 1,
    }
    entry = {
        "program": program,
        "enrollment_id": "e1",
        "cycle": 1,
        "completed_at": None,
        "assigned_at": "2026-01-01T00:00:00+00:00",
        "curriculum": [
            _curriculum_lesson("l1", order=0),
            lesson,
        ],
        "progress_map": {
            ("l1", 1): {"lesson_id": "l1", "cycle": 1, "status": "completed"}
        },
    }
    summary = {
        "id": "p1",
        "title": "Company Fundamentals",
        "description": "Desc",
        "display_order": 0,
        "is_published": True,
        "is_ready_for_qualification": True,
        "enrollment_id": "e1",
        "cycle": 1,
        "required_lessons": 2,
        "completed_lessons": 1,
        "qualification_lessons": 2,
        "completed_qualification_lessons": 1,
        "progress_percent": 50,
        "qualification_progress_percent": 50,
        "status": "in_progress",
        "configured": True,
        "completed_at": None,
        "continuing_education_lessons": 0,
        "completed_continuing_education_lessons": 0,
        "outstanding_continuing_education": 0,
        "overdue_continuing_education": 0,
    }
    state = {
        "_entries": [entry],
        "programs": [summary],
    }

    async def fake_ensure(org_id):
        return None

    async def fake_load(operator_id, org_id):
        return {
            "id": operator_id,
            "organization_id": org_id,
            "username": "new-employee",
            "first_name": "Jordan",
            "last_name": "Sample",
            "role": "employee",
            "training_required": 1,
            "training_qualified_at": None,
            "training_requalification_required": 0,
        }

    async def fake_compute(operator, persist):
        return state

    async def fake_sync(operator, s):
        return None

    svc._ensure_curriculum = fake_ensure
    svc._load_operator = fake_load
    svc._compute_status = fake_compute
    svc._sync_ce_notifications = fake_sync
    svc._public_status = lambda s: {"qualification_status": "in_progress"}

    result = asyncio.run(svc.get_training_home("op-1", "org-1"))
    assert result["display_name"] == "Jordan Sample"
    assert result["resume_lesson_id"] == "l2"
    assert result["resume_program_id"] == "p1"
    assert result["resume_program_title"] == "Company Fundamentals"
    assert result["resume_lesson_title"] == "Lesson l2"
    assert result["resume_unit_title"] == "Unit u1"
    assert result["programs"][0]["resume_unit_title"] == "Unit u1"


def test_academy_sample_fixture_is_safe_dev_placeholder():
    from db.academy_sample import (
        SAMPLE_PROGRAM_KEY,
        sample_curriculum_definition,
        sample_id,
    )

    definition = sample_curriculum_definition()
    assert definition["key"] == SAMPLE_PROGRAM_KEY
    assert "placeholder" in definition["title"].lower()
    assert len(definition["units"]) == 1
    unit = definition["units"][0]
    assert unit["title"].startswith("Company Fundamentals")
    lessons = unit["lessons"]
    assert [l["lesson_type"] for l in lessons] == ["text", "text", "quiz", "exercise"]
    # Prerequisite chain: 1 -> 2 -> 3 -> 4.
    assert lessons[0]["prerequisite_key"] is None
    assert lessons[1]["prerequisite_key"] == lessons[0]["key"]
    assert lessons[2]["prerequisite_key"] == lessons[1]["key"]
    assert lessons[3]["prerequisite_key"] == lessons[2]["key"]
    # No real Confluence links or company policies are fabricated.
    serialized = str(definition)
    assert "atlassian.net" not in serialized
    assert "https://example.com/development-placeholder-reading" in serialized
    assert "public sample clip" in serialized.lower()
    # Sample definition must be valid for the existing backend validators.
    svc = AcademyService(None)
    for lesson in lessons:
        svc._validate_structured_content(lesson["lesson_type"], lesson["content"])
    # Deterministic ids per organization.
    assert sample_id("org-a", "program", SAMPLE_PROGRAM_KEY) == sample_id(
        "org-a", "program", SAMPLE_PROGRAM_KEY
    )
    assert sample_id("org-a", "program", SAMPLE_PROGRAM_KEY) != sample_id(
        "org-b", "program", SAMPLE_PROGRAM_KEY
    )
