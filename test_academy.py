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
    SUPPORTED_ACTIONS,
    SUPPORTED_OUTCOME_VALIDATORS,
    TRAINING_STATUSES,
)
from academy.evaluation import (
    evaluate_validation,
    grade_quiz,
    validate_assessment_config,
    validate_exercise_config,
)
from academy.schemas import LessonCreateRequest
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
        "training_retraining_required": 0,
    }
    row.update(overrides)
    return row


class _FakeDB:
    def __init__(self, row):
        self.row = row

    async def fetchrow(self, query, *params):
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


def _curriculum_lesson(lesson_id, *, unit_id="u1", order=0, published=True, required=True, unit_published=True):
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
        "is_required": 1 if required else 0,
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


def test_sequential_lesson_locking_and_completed_review():
    svc = AcademyService(None)
    program = {"id": "p1", "title": "Program", "is_published": 1, "is_archived": 0}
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


def test_compute_status_qualification_rules(monkeypatch):
    svc = AcademyService(None)
    qualified_calls = []
    svc._load_progress_map = _async_return({})
    svc._record_qualified = _record_qualified_stub(qualified_calls)

    async def no_enrollments(*args, **kwargs):
        return []

    svc._load_required_enrollments = no_enrollments
    svc._load_all_program_curricula = _async_return({})

    base_operator = {
        "id": "emp-1",
        "role": "employee",
        "organization_id": "org-1",
        "training_required": 1,
        "training_qualified_at": None,
        "training_retraining_required": 0,
    }

    state = asyncio.run(svc._compute_status(base_operator, persist=True))
    assert state["status"] == "awaiting_configuration"
    assert state["restricted"] is True
    assert state["awaiting_configuration"] is True
    assert state["completion_percent"] == 0

    existing = {**base_operator, "training_required": 0}
    state_existing = asyncio.run(svc._compute_status(existing))
    assert state_existing["status"] == "not_required"
    assert state_existing["restricted"] is False

    # Assigned program: draft lessons only -> awaiting_configuration.
    async def enrolled(*args, **kwargs):
        return [
            {
                "enrollment_id": "e1",
                "program_id": "p1",
                "cycle": 1,
                "is_required": 1,
                "completed_at": None,
                "assigned_at": "2026-01-01",
                "title": "Program",
                "description": "",
                "display_order": 0,
                "is_published": 1,
                "is_archived": 0,
                "program_created_at": "2026-01-01",
            }
        ]

    svc._load_required_enrollments = enrolled
    svc._load_all_program_curricula = _async_return(
        {"p1": [_curriculum_lesson("l1", published=False)]}
    )
    state_draft = asyncio.run(svc._compute_status(base_operator, persist=True))
    assert state_draft["status"] == "awaiting_configuration"
    assert state_draft["restricted"] is True
    assert qualified_calls == []

    # Published required lesson, no progress -> not_started.
    svc._load_all_program_curricula = _async_return(
        {"p1": [_curriculum_lesson("l1", published=True)]}
    )
    state_not_started = asyncio.run(svc._compute_status(base_operator, persist=True))
    assert state_not_started["status"] == "not_started"
    assert state_not_started["restricted"] is True

    # All required published lessons complete -> qualified/restricted lifted.
    svc._load_progress_map = _async_return(
        {
            ("l1", 1): {
                "lesson_id": "l1",
                "program_id": "p1",
                "unit_id": "u1",
                "cycle": 1,
                "status": "completed",
                "completed_at": "2026-01-02",
            }
        }
    )
    state_done = asyncio.run(svc._compute_status(base_operator, persist=True))
    assert state_done["status"] == "completed"
    assert state_done["completion_percent"] == 100
    assert state_done["restricted"] is False
    assert len(qualified_calls) == 1

    # Already-qualified employee does not lose access when new lessons are published.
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
    state_grace = asyncio.run(svc._compute_status(qualified_operator, persist=True))
    assert state_grace["status"] == "completed"
    assert state_grace["restricted"] is False
    assert len(qualified_calls) == 1

    # Explicit retraining restricts until new-cycle completion.
    retraining_operator = {
        **base_operator,
        "training_qualified_at": "2026-01-02T00:00:00+00:00",
        "training_retraining_required": 1,
    }
    state_retrain = asyncio.run(svc._compute_status(retraining_operator, persist=True))
    assert state_retrain["status"] == "retraining_required"
    assert state_retrain["restricted"] is True


def _async_return(value):
    async def inner(*args, **kwargs):
        return value

    return inner


def _record_qualified_stub(calls):
    async def inner(operator, entries, now):
        calls.append((operator["id"], now))
        operator["training_qualified_at"] = now
        operator["training_retraining_required"] = 0

    return inner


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
    assert set(TRAINING_STATUSES) == {
        "not_required",
        "awaiting_configuration",
        "not_started",
        "in_progress",
        "completed",
        "retraining_required",
    }
