"""
backend/academy/router.py

FastAPI router for DBA Academy (/api/training): employee curriculum/home,
program and lesson views, quizzes, guided practical exercises, independent
assessments, isolated sandbox workspace, and administrator curriculum /
enrollment management.

Thin HTTP layer only — all SQL and business rules live in academy/service.py.
"""

from __future__ import annotations

from typing import Any

from fastapi import APIRouter, Depends, HTTPException, Query, Request, status

from academy.constants import (
    COMPLETION_REQUIREMENTS,
    COMPLIANCE_STATUSES,
    DEADLINE_MODES,
    LESSON_TYPES,
    QUALIFICATION_STATUSES,
    REQUIREMENT_TYPES,
    SUPPORTED_ACTIONS,
    SUPPORTED_OUTCOME_VALIDATORS,
)
from academy.schemas import (
    AcknowledgeRequest,
    EnrollmentUpdateRequest,
    LessonAssignmentCreateRequest,
    LessonAssignmentUpdateRequest,
    LessonCreateRequest,
    LessonUpdateRequest,
    PracticalActionRequest,
    ProgramCreateRequest,
    ProgramUpdateRequest,
    QuizSubmissionRequest,
    QuizUpdateRequest,
    ReorderRequest,
    RequireRetrainingRequest,
    UnitCreateRequest,
    UnitUpdateRequest,
)
from academy.service import (
    AcademyForbidden,
    AcademyNotFound,
    AcademyService,
    AcademyValidationError,
    LessonLockedError,
)
from core.deps import get_current_user, get_db, require_admin
from core.errors import problem as create_problem_detail

router = APIRouter(prefix="/api/training", tags=["academy"])


def _translate(exc: Exception, path: str) -> HTTPException:
    if isinstance(exc, AcademyNotFound):
        return HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=create_problem_detail(
                status_code=404,
                error_type="https://dba-system.example.com/errors/not-found",
                title="Resource Not Found",
                detail=str(exc) or "Training resource not found.",
                instance=path,
            ),
        )
    if isinstance(exc, LessonLockedError):
        return HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail=create_problem_detail(
                status_code=403,
                error_type="https://dba-system.example.com/errors/lesson-locked",
                title="Lesson Locked",
                detail=exc.message,
                instance=path,
            ),
        )
    if isinstance(exc, AcademyForbidden):
        return HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail=create_problem_detail(
                status_code=403,
                error_type="https://dba-system.example.com/errors/forbidden",
                title="Forbidden",
                detail=str(exc) or "You do not have access to this Academy resource.",
                instance=path,
            ),
        )
    if isinstance(exc, AcademyValidationError):
        return HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail=create_problem_detail(
                status_code=422,
                error_type="https://dba-system.example.com/errors/validation",
                title="Validation Error",
                detail=str(exc),
                instance=path,
            ),
        )
    return HTTPException(
        status_code=status.HTTP_400_BAD_REQUEST,
        detail=create_problem_detail(
            status_code=400,
            error_type="https://dba-system.example.com/errors/bad-request",
            title="Bad Request",
            detail="The Academy request could not be completed.",
            instance=path,
        ),
    )


# ── Employee Academy endpoints ────────────────────────────────────────────


@router.get(
    "/me",
    response_model=dict[str, Any],
    summary="Assigned training programs, progress, and qualification status",
    responses={401: {"description": "Authentication Failed"}},
)
async def get_my_academy(
    request: Request,
    current_user: dict = Depends(get_current_user),
):
    service = AcademyService(get_db(request))
    try:
        return await service.get_training_home(
            current_user["operator_id"], current_user["organization_id"]
        )
    except Exception as exc:  # noqa: BLE001
        if isinstance(exc, (AcademyNotFound, AcademyForbidden, AcademyValidationError, LessonLockedError)):
            raise _translate(exc, request.url.path)
        raise


@router.get(
    "/programs/{program_id}",
    response_model=dict[str, Any],
    summary="Program detail with ordered units and available lessons",
)
async def get_program(
    program_id: str,
    request: Request,
    current_user: dict = Depends(get_current_user),
):
    service = AcademyService(get_db(request))
    try:
        return await service.get_program_detail(
            current_user["operator_id"],
            current_user["organization_id"],
            program_id,
            role=current_user.get("role") or "employee",
            restricted=bool(current_user.get("training_restricted")),
        )
    except Exception as exc:  # noqa: BLE001
        if isinstance(exc, (AcademyNotFound, AcademyForbidden, AcademyValidationError, LessonLockedError)):
            raise _translate(exc, request.url.path)
        raise


@router.get(
    "/lessons/{lesson_id}",
    response_model=dict[str, Any],
    summary="Lesson view with content, completion state and navigation",
)
async def get_lesson(
    lesson_id: str,
    request: Request,
    current_user: dict = Depends(get_current_user),
):
    service = AcademyService(get_db(request))
    try:
        return await service.get_lesson_detail(
            current_user,
            lesson_id,
            role=current_user.get("role") or "employee",
            restricted=bool(current_user.get("training_restricted")),
        )
    except Exception as exc:  # noqa: BLE001
        if isinstance(exc, (AcademyNotFound, AcademyForbidden, AcademyValidationError, LessonLockedError)):
            raise _translate(exc, request.url.path)
        raise


@router.post(
    "/lessons/{lesson_id}/start",
    response_model=dict[str, Any],
    summary="Mark a lesson as started/in progress",
)
async def start_lesson(
    lesson_id: str,
    request: Request,
    current_user: dict = Depends(get_current_user),
):
    service = AcademyService(get_db(request))
    try:
        return await service.start_lesson(
            current_user,
            lesson_id,
            role=current_user.get("role") or "employee",
            restricted=bool(current_user.get("training_restricted")),
        )
    except Exception as exc:  # noqa: BLE001
        if isinstance(exc, (AcademyNotFound, AcademyForbidden, AcademyValidationError, LessonLockedError)):
            raise _translate(exc, request.url.path)
        raise


@router.post(
    "/lessons/{lesson_id}/complete",
    response_model=dict[str, Any],
    summary="Acknowledge completion of a text/video/reading lesson",
)
async def complete_lesson(
    lesson_id: str,
    payload: AcknowledgeRequest,
    request: Request,
    current_user: dict = Depends(get_current_user),
):
    service = AcademyService(get_db(request))
    try:
        return await service.complete_acknowledged_lesson(
            current_user,
            lesson_id,
            acknowledged=payload.acknowledged,
            role=current_user.get("role") or "employee",
            restricted=bool(current_user.get("training_restricted")),
        )
    except Exception as exc:  # noqa: BLE001
        if isinstance(exc, (AcademyNotFound, AcademyForbidden, AcademyValidationError, LessonLockedError)):
            raise _translate(exc, request.url.path)
        raise


@router.post(
    "/lessons/{lesson_id}/quiz/attempts",
    response_model=dict[str, Any],
    summary="Submit a quiz attempt (graded on the backend)",
)
async def submit_quiz(
    lesson_id: str,
    payload: QuizSubmissionRequest,
    request: Request,
    current_user: dict = Depends(get_current_user),
):
    service = AcademyService(get_db(request))
    try:
        return await service.submit_quiz_attempt(
            current_user,
            lesson_id,
            [answer.model_dump() for answer in payload.answers],
            role=current_user.get("role") or "employee",
            restricted=bool(current_user.get("training_restricted")),
        )
    except Exception as exc:  # noqa: BLE001
        if isinstance(exc, (AcademyNotFound, AcademyForbidden, AcademyValidationError, LessonLockedError)):
            raise _translate(exc, request.url.path)
        raise


@router.get(
    "/lessons/{lesson_id}/workspace",
    response_model=dict[str, Any],
    summary="Practical exercise or independent assessment workspace",
)
async def get_workspace(
    lesson_id: str,
    request: Request,
    current_user: dict = Depends(get_current_user),
):
    service = AcademyService(get_db(request))
    try:
        return await service.get_practical_workspace(
            current_user,
            lesson_id,
            role=current_user.get("role") or "employee",
            restricted=bool(current_user.get("training_restricted")),
        )
    except Exception as exc:  # noqa: BLE001
        if isinstance(exc, (AcademyNotFound, AcademyForbidden, AcademyValidationError, LessonLockedError)):
            raise _translate(exc, request.url.path)
        raise


@router.post(
    "/lessons/{lesson_id}/actions",
    response_model=dict[str, Any],
    summary="Submit a semantic training action for a guided exercise/assessment",
)
async def submit_action(
    lesson_id: str,
    payload: PracticalActionRequest,
    request: Request,
    current_user: dict = Depends(get_current_user),
):
    service = AcademyService(get_db(request))
    try:
        return await service.submit_practical_action(
            current_user,
            lesson_id,
            action_key=payload.action_key,
            payload=payload.payload,
            role=current_user.get("role") or "employee",
            restricted=bool(current_user.get("training_restricted")),
        )
    except Exception as exc:  # noqa: BLE001
        if isinstance(exc, (AcademyNotFound, AcademyForbidden, AcademyValidationError, LessonLockedError)):
            raise _translate(exc, request.url.path)
        raise


@router.post(
    "/lessons/{lesson_id}/reset",
    response_model=dict[str, Any],
    summary="Reset guided exercise / assessment workspace and progress",
)
async def reset_workspace(
    lesson_id: str,
    request: Request,
    current_user: dict = Depends(get_current_user),
):
    service = AcademyService(get_db(request))
    try:
        return await service.reset_practical_workspace(
            current_user,
            lesson_id,
            role=current_user.get("role") or "employee",
            restricted=bool(current_user.get("training_restricted")),
        )
    except Exception as exc:  # noqa: BLE001
        if isinstance(exc, (AcademyNotFound, AcademyForbidden, AcademyValidationError, LessonLockedError)):
            raise _translate(exc, request.url.path)
        raise


@router.post(
    "/lessons/{lesson_id}/assessment/submit",
    response_model=dict[str, Any],
    summary="Submit an independent assessment for outcome validation",
)
async def submit_assessment(
    lesson_id: str,
    request: Request,
    current_user: dict = Depends(get_current_user),
):
    service = AcademyService(get_db(request))
    try:
        return await service.submit_assessment(
            current_user,
            lesson_id,
            role=current_user.get("role") or "employee",
            restricted=bool(current_user.get("training_restricted")),
        )
    except Exception as exc:  # noqa: BLE001
        if isinstance(exc, (AcademyNotFound, AcademyForbidden, AcademyValidationError, LessonLockedError)):
            raise _translate(exc, request.url.path)
        raise


# ── Academy administration endpoints (admin only) ────────────────────────


@router.get(
    "/admin/actions",
    response_model=dict[str, Any],
    summary="Supported practical-exercise actions and outcome validators",
)
async def admin_get_action_catalog(
    current_user: dict = Depends(require_admin),
):
    return {
        "actions": [
            {"key": key, **meta} for key, meta in SUPPORTED_ACTIONS.items()
        ],
        "outcome_validators": [
            {"type": key, **meta}
            for key, meta in SUPPORTED_OUTCOME_VALIDATORS.items()
        ],
        "lesson_types": list(LESSON_TYPES),
        "completion_requirements": list(COMPLETION_REQUIREMENTS),
        "requirement_types": list(REQUIREMENT_TYPES),
        "deadline_modes": list(DEADLINE_MODES),
        "qualification_statuses": list(QUALIFICATION_STATUSES),
        "compliance_statuses": list(COMPLIANCE_STATUSES),
        # Backward-compatible alias for the old single-status vocabulary.
        "training_statuses": list(QUALIFICATION_STATUSES),
    }


@router.get(
    "/admin/programs",
    response_model=list[dict[str, Any]],
    summary="List programs with units, lessons, and quiz configuration",
)
async def admin_list_programs(
    request: Request,
    include_archived: bool = Query(True),
    current_user: dict = Depends(require_admin),
):
    service = AcademyService(get_db(request))
    return await service.admin_list_programs(
        current_user["organization_id"], include_archived=include_archived
    )


@router.post(
    "/admin/programs",
    response_model=dict[str, Any],
    status_code=status.HTTP_201_CREATED,
    summary="Create a training program (draft by default)",
)
async def admin_create_program(
    payload: ProgramCreateRequest,
    request: Request,
    current_user: dict = Depends(require_admin),
):
    service = AcademyService(get_db(request))
    return await service.admin_create_program(
        current_user["organization_id"], payload
    )


@router.post(
    "/admin/programs/reorder",
    response_model=list[dict[str, Any]],
    summary="Reorder training programs",
)
async def admin_reorder_programs(
    payload: ReorderRequest,
    request: Request,
    current_user: dict = Depends(require_admin),
):
    service = AcademyService(get_db(request))
    try:
        return await service.admin_reorder_programs(
            current_user["organization_id"], payload.ids
        )
    except Exception as exc:  # noqa: BLE001
        if isinstance(exc, (AcademyNotFound, AcademyForbidden, AcademyValidationError, LessonLockedError)):
            raise _translate(exc, request.url.path)
        raise


@router.patch(
    "/admin/programs/{program_id}",
    response_model=dict[str, Any],
    summary="Update/publish/archive a training program",
)
async def admin_update_program(
    program_id: str,
    payload: ProgramUpdateRequest,
    request: Request,
    current_user: dict = Depends(require_admin),
):
    service = AcademyService(get_db(request))
    try:
        return await service.admin_update_program(
            current_user["organization_id"], program_id, payload
        )
    except Exception as exc:  # noqa: BLE001
        if isinstance(exc, (AcademyNotFound, AcademyForbidden, AcademyValidationError, LessonLockedError)):
            raise _translate(exc, request.url.path)
        raise


@router.post(
    "/admin/units",
    response_model=dict[str, Any],
    status_code=status.HTTP_201_CREATED,
    summary="Create a unit within a program",
)
async def admin_create_unit(
    payload: UnitCreateRequest,
    request: Request,
    current_user: dict = Depends(require_admin),
):
    service = AcademyService(get_db(request))
    try:
        return await service.admin_create_unit(
            current_user["organization_id"], payload
        )
    except Exception as exc:  # noqa: BLE001
        if isinstance(exc, (AcademyNotFound, AcademyForbidden, AcademyValidationError, LessonLockedError)):
            raise _translate(exc, request.url.path)
        raise


@router.post(
    "/admin/units/reorder",
    response_model=list[dict[str, Any]],
    summary="Reorder units",
)
async def admin_reorder_units(
    payload: ReorderRequest,
    request: Request,
    current_user: dict = Depends(require_admin),
):
    service = AcademyService(get_db(request))
    try:
        return await service.admin_reorder_units(
            current_user["organization_id"], payload.ids
        )
    except Exception as exc:  # noqa: BLE001
        if isinstance(exc, (AcademyNotFound, AcademyForbidden, AcademyValidationError, LessonLockedError)):
            raise _translate(exc, request.url.path)
        raise


@router.patch(
    "/admin/units/{unit_id}",
    response_model=dict[str, Any],
    summary="Update/publish/archive a unit",
)
async def admin_update_unit(
    unit_id: str,
    payload: UnitUpdateRequest,
    request: Request,
    current_user: dict = Depends(require_admin),
):
    service = AcademyService(get_db(request))
    try:
        return await service.admin_update_unit(
            current_user["organization_id"], unit_id, payload
        )
    except Exception as exc:  # noqa: BLE001
        if isinstance(exc, (AcademyNotFound, AcademyForbidden, AcademyValidationError, LessonLockedError)):
            raise _translate(exc, request.url.path)
        raise


@router.post(
    "/admin/lessons",
    response_model=dict[str, Any],
    status_code=status.HTTP_201_CREATED,
    summary="Create a lesson within a unit (draft by default)",
)
async def admin_create_lesson(
    payload: LessonCreateRequest,
    request: Request,
    current_user: dict = Depends(require_admin),
):
    service = AcademyService(get_db(request))
    try:
        return await service.admin_create_lesson(
            current_user["organization_id"],
            payload,
            actor_operator_id=current_user.get("operator_id"),
        )
    except Exception as exc:  # noqa: BLE001
        if isinstance(exc, (AcademyNotFound, AcademyForbidden, AcademyValidationError, LessonLockedError)):
            raise _translate(exc, request.url.path)
        raise


@router.post(
    "/admin/lessons/reorder",
    response_model=list[dict[str, Any]],
    summary="Reorder lessons",
)
async def admin_reorder_lessons(
    payload: ReorderRequest,
    request: Request,
    current_user: dict = Depends(require_admin),
):
    service = AcademyService(get_db(request))
    try:
        return await service.admin_reorder_lessons(
            current_user["organization_id"], payload.ids
        )
    except Exception as exc:  # noqa: BLE001
        if isinstance(exc, (AcademyNotFound, AcademyForbidden, AcademyValidationError, LessonLockedError)):
            raise _translate(exc, request.url.path)
        raise


@router.patch(
    "/admin/lessons/{lesson_id}",
    response_model=dict[str, Any],
    summary="Update/publish/archive a lesson",
)
async def admin_update_lesson(
    lesson_id: str,
    payload: LessonUpdateRequest,
    request: Request,
    current_user: dict = Depends(require_admin),
):
    service = AcademyService(get_db(request))
    try:
        return await service.admin_update_lesson(
            current_user["organization_id"],
            lesson_id,
            payload,
            actor_operator_id=current_user.get("operator_id"),
        )
    except Exception as exc:  # noqa: BLE001
        if isinstance(exc, (AcademyNotFound, AcademyForbidden, AcademyValidationError, LessonLockedError)):
            raise _translate(exc, request.url.path)
        raise


@router.get(
    "/admin/lessons/{lesson_id}/publish-impact",
    response_model=dict[str, Any],
    summary="Preview how publishing this lesson affects existing enrollees",
)
async def admin_lesson_publish_impact(
    lesson_id: str,
    request: Request,
    current_user: dict = Depends(require_admin),
):
    service = AcademyService(get_db(request))
    try:
        return await service.admin_get_lesson_publish_impact(
            current_user["organization_id"], lesson_id
        )
    except Exception as exc:  # noqa: BLE001
        if isinstance(exc, (AcademyNotFound, AcademyForbidden, AcademyValidationError, LessonLockedError)):
            raise _translate(exc, request.url.path)
        raise


@router.get(
    "/admin/lessons/{lesson_id}/preview",
    response_model=dict[str, Any],
    summary="Read-only admin preview of a lesson (published or draft)",
)
async def admin_preview_lesson(
    lesson_id: str,
    request: Request,
    current_user: dict = Depends(require_admin),
):
    service = AcademyService(get_db(request))
    try:
        return await service.admin_preview_lesson(
            current_user, current_user["organization_id"], lesson_id
        )
    except Exception as exc:  # noqa: BLE001
        if isinstance(exc, (AcademyNotFound, AcademyForbidden, AcademyValidationError, LessonLockedError)):
            raise _translate(exc, request.url.path)
        raise


@router.get(
    "/admin/lessons/{lesson_id}/preview/workspace",
    response_model=dict[str, Any],
    summary="Read-only admin preview of a practical exercise/assessment workspace",
)
async def admin_preview_workspace(
    lesson_id: str,
    request: Request,
    current_user: dict = Depends(require_admin),
):
    service = AcademyService(get_db(request))
    try:
        return await service.admin_preview_workspace(
            current_user, current_user["organization_id"], lesson_id
        )
    except Exception as exc:  # noqa: BLE001
        if isinstance(exc, (AcademyNotFound, AcademyForbidden, AcademyValidationError, LessonLockedError)):
            raise _translate(exc, request.url.path)
        raise


@router.get(
    "/admin/programs/{program_id}/preview",
    response_model=dict[str, Any],
    summary="Read-only admin preview of a program (published and draft content)",
)
async def admin_preview_program(
    program_id: str,
    request: Request,
    current_user: dict = Depends(require_admin),
):
    service = AcademyService(get_db(request))
    try:
        return await service.admin_preview_program(
            current_user["organization_id"], program_id
        )
    except Exception as exc:  # noqa: BLE001
        if isinstance(exc, (AcademyNotFound, AcademyForbidden, AcademyValidationError, LessonLockedError)):
            raise _translate(exc, request.url.path)
        raise


@router.put(
    "/admin/lessons/{lesson_id}/quiz",
    response_model=dict[str, Any],
    summary="Configure quiz questions, correct answers, explanations, passing score",
)
async def admin_set_quiz(
    lesson_id: str,
    payload: QuizUpdateRequest,
    request: Request,
    current_user: dict = Depends(require_admin),
):
    service = AcademyService(get_db(request))
    try:
        return await service.admin_set_quiz(
            current_user["organization_id"], lesson_id, payload
        )
    except Exception as exc:  # noqa: BLE001
        if isinstance(exc, (AcademyNotFound, AcademyForbidden, AcademyValidationError, LessonLockedError)):
            raise _translate(exc, request.url.path)
        raise


@router.get(
    "/admin/employees",
    response_model=list[dict[str, Any]],
    summary="List employees with training/qualification status",
)
async def admin_list_employees(
    request: Request,
    current_user: dict = Depends(require_admin),
):
    service = AcademyService(get_db(request))
    return await service.admin_list_employees(current_user["organization_id"])


@router.get(
    "/admin/employees/{operator_id}",
    response_model=dict[str, Any],
    summary="Employee training progress, quiz and assessment results",
)
async def admin_get_employee(
    operator_id: str,
    request: Request,
    current_user: dict = Depends(require_admin),
):
    service = AcademyService(get_db(request))
    try:
        return await service.admin_get_employee_detail(
            operator_id, current_user["organization_id"]
        )
    except Exception as exc:  # noqa: BLE001
        if isinstance(exc, (AcademyNotFound, AcademyForbidden, AcademyValidationError, LessonLockedError)):
            raise _translate(exc, request.url.path)
        raise


@router.put(
    "/admin/employees/{operator_id}/programs",
    response_model=dict[str, Any],
    summary="Assign programs / update mandatory training for an employee",
)
async def admin_set_employee_programs(
    operator_id: str,
    payload: EnrollmentUpdateRequest,
    request: Request,
    current_user: dict = Depends(require_admin),
):
    service = AcademyService(get_db(request))
    try:
        return await service.admin_set_enrollments(
            operator_id,
            current_user["organization_id"],
            payload.program_ids,
            training_required=payload.training_required,
            assigned_by_operator_id=current_user.get("operator_id"),
        )
    except Exception as exc:  # noqa: BLE001
        if isinstance(exc, (AcademyNotFound, AcademyForbidden, AcademyValidationError, LessonLockedError)):
            raise _translate(exc, request.url.path)
        raise


@router.post(
    "/admin/employees/{operator_id}/assignments",
    response_model=dict[str, Any],
    summary="Assign an eligible continuing education lesson to an employee",
)
async def admin_assign_ce_lesson(
    operator_id: str,
    payload: LessonAssignmentCreateRequest,
    request: Request,
    current_user: dict = Depends(require_admin),
):
    service = AcademyService(get_db(request))
    try:
        return await service.admin_assign_ce_lesson(
            operator_id,
            current_user["organization_id"],
            payload.lesson_id,
            deadline_mode=payload.deadline_mode,
            deadline_date=payload.deadline_date,
            deadline_days=payload.deadline_days,
            actor_operator_id=current_user.get("operator_id"),
        )
    except Exception as exc:  # noqa: BLE001
        if isinstance(exc, (AcademyNotFound, AcademyForbidden, AcademyValidationError, LessonLockedError)):
            raise _translate(exc, request.url.path)
        raise


@router.patch(
    "/admin/employees/{operator_id}/assignments/{assignment_id}",
    response_model=dict[str, Any],
    summary="Adjust an individual continuing education deadline",
)
async def admin_update_assignment_deadline(
    operator_id: str,
    assignment_id: str,
    payload: LessonAssignmentUpdateRequest,
    request: Request,
    current_user: dict = Depends(require_admin),
):
    service = AcademyService(get_db(request))
    try:
        return await service.admin_update_assignment_deadline(
            operator_id,
            current_user["organization_id"],
            assignment_id,
            deadline_mode=payload.deadline_mode,
            deadline_date=payload.deadline_date,
            deadline_days=payload.deadline_days,
        )
    except Exception as exc:  # noqa: BLE001
        if isinstance(exc, (AcademyNotFound, AcademyForbidden, AcademyValidationError, LessonLockedError)):
            raise _translate(exc, request.url.path)
        raise


@router.post(
    "/admin/employees/{operator_id}/require-retraining",
    response_model=dict[str, Any],
    summary="Require requalification while preserving prior results/history (deprecated path alias)",
)
@router.post(
    "/admin/employees/{operator_id}/require-requalification",
    response_model=dict[str, Any],
    summary="Explicitly require requalification (confirmation required to revoke access)",
)
async def admin_require_requalification(
    operator_id: str,
    request: Request,
    payload: RequireRetrainingRequest | None = None,
    current_user: dict = Depends(require_admin),
):
    service = AcademyService(get_db(request))
    try:
        return await service.admin_require_requalification(
            operator_id,
            current_user["organization_id"],
            note=payload.note if payload else None,
            actor_operator_id=current_user.get("operator_id"),
            confirm=payload.confirm if payload else False,
        )
    except Exception as exc:  # noqa: BLE001
        if isinstance(exc, (AcademyNotFound, AcademyForbidden, AcademyValidationError, LessonLockedError)):
            raise _translate(exc, request.url.path)
        raise
