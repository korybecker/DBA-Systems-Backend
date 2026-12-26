"""
backend/academy/service.py

DBA Academy business logic: curriculum hierarchy, enrollment qualification,
lesson progress, quizzes, guided practical exercises, independent assessments,
isolated training sandbox actions, and Academy administration.

Design rules (SYSTEM_DESIGN.md §offers/education extension; REQUIREMENTS.md):
- Qualification is derived only from mandatory, published training content.
- Unpublished/empty curriculum never qualifies an employee and never appears to
  employees. Existing qualified employees do not lose access when content is
  added/edited; only an explicit administrator retraining request restricts.
- Practical exercises and assessments validate resulting training state and
  semantic action history — never DOM selectors, button text, or click order.
- Every sandbox action operates only on the employee's isolated training
  organization; external communications are blocked at the dependency layer.
"""

from __future__ import annotations

import json
import re
import uuid
from datetime import datetime, timedelta, timezone
from typing import Any, Optional
from urllib.parse import urlparse

from academy.constants import (
    COMPLIANCE_STATUS_LABELS,
    COMPLETION_REQUIREMENTS,
    DEFAULT_PASSING_SCORE,
    DEADLINE_MODES,
    LESSON_TYPES,
    QUALIFICATION_STATUS_LABELS,
    REQUIREMENT_TYPES,
    REQUIREMENT_TYPE_LABELS,
    SANDBOX_AGENT_NURTURE_LIST_KEY,
    SUPPORTED_ACTIONS,
    SUPPORTED_OUTCOME_VALIDATORS,
)
from academy.evaluation import (
    evaluate_validation,
    grade_quiz,
    validate_assessment_config,
    validate_exercise_config,
)
from core.training import is_training_org, is_training_restricted
from db.training_seed import (
    ensure_training_environment,
    get_sandbox_snapshot,
    reset_training_environment,
    sandbox_agent_id,
    sandbox_entity_id,
    sandbox_list_id,
    update_environment_state,
)

_ERROR_BASE = "https://dba-system.example.com/errors"
_EMAIL_RE = re.compile(r"^[^@\s]+@[^@\s]+\.[^@\s]+$")

_DEFAULT_COMPLETION_BY_TYPE = {
    "text": "acknowledge",
    "video": "view",
    "reading": "acknowledge",
    "quiz": "pass_quiz",
    "exercise": "complete_exercise",
    "assessment": "pass_assessment",
}

# Curriculum ordering: qualification requirements first, then continuing
# education, then optional learning (display_order remains the tiebreaker so
# meaningful curriculum ordering is preserved within each band).
_REQUIREMENT_RANK = {
    "qualification": 0,
    "continuing_education": 1,
    "optional": 2,
}

_CE_DUE_SOON_DAYS = 7


class AcademyError(Exception):
    """Base domain error translated to RFC 7807 by the router."""


class AcademyNotFound(AcademyError):
    """Resource missing or hidden from the caller (404)."""


class AcademyForbidden(AcademyError):
    """Caller may not access this Academy resource (403)."""


class AcademyValidationError(AcademyError):
    """Configured/request action is invalid (422)."""


class LessonLockedError(AcademyError):
    """Prerequisite/sequential lock prevents accessing lesson content (403)."""

    def __init__(self, message: str):
        super().__init__(message)
        self.message = message


class AcademyService:
    def __init__(self, db):
        self.db = db

    # ── Generic helpers ──────────────────────────────────────────────────

    @staticmethod
    def _now() -> str:
        return datetime.now(timezone.utc).isoformat()

    @staticmethod
    def _parse_json_object(raw: Any) -> dict:
        if isinstance(raw, dict):
            return raw
        if not raw:
            return {}
        try:
            parsed = json.loads(raw)
            return parsed if isinstance(parsed, dict) else {}
        except (TypeError, ValueError):
            return {}

    @staticmethod
    def _parse_json_list(raw: Any) -> list:
        if isinstance(raw, list):
            return raw
        if not raw:
            return []
        try:
            parsed = json.loads(raw)
            return parsed if isinstance(parsed, list) else []
        except (TypeError, ValueError):
            return []

    @staticmethod
    def _row(row: Any) -> Optional[dict]:
        return dict(row) if row is not None else None

    async def _ensure_curriculum(self, organization_id: Optional[str]) -> None:
        if organization_id and not is_training_org(organization_id):
            from db.academy_seed import seed_initial_academy_curriculum

            await seed_initial_academy_curriculum(self.db, organization_id)

    async def _load_operator(
        self, operator_id: str, organization_id: Optional[str]
    ) -> dict:
        row = await self.db.fetchrow(
            """
            SELECT id, username, email, first_name, last_name, role,
                   organization_id, is_active,
                   training_required, training_qualified_at,
                   training_requalification_required
            FROM operators
            WHERE id = $1
              AND ($2::TEXT IS NULL OR organization_id = $2)
              AND deleted_at IS NULL
            """,
            operator_id,
            organization_id,
        )
        if not row:
            raise AcademyNotFound("Employee not found.")
        return dict(row)

    @staticmethod
    def _is_completed(progress_map: dict, lesson_id: str, cycle: int) -> bool:
        row = progress_map.get((lesson_id, cycle))
        return bool(row and row.get("status") == "completed")

    @staticmethod
    def _completed_any_ids(progress_map: dict) -> set[str]:
        return {
            lesson_id
            for (lesson_id, _cycle), row in progress_map.items()
            if row.get("status") == "completed"
        }

    @staticmethod
    def _completed_row_any(progress_map: dict, lesson_id: str) -> Optional[dict]:
        completed = [
            row
            for (lid, _cycle), row in progress_map.items()
            if lid == lesson_id and row.get("status") == "completed"
        ]
        if not completed:
            return None
        return max(completed, key=lambda r: r.get("completed_at") or "")

    async def _load_progress_map(self, operator_id: str, organization_id: str) -> dict:
        rows = await self.db.fetch(
            """
            SELECT id, program_id, unit_id, lesson_id, enrollment_id, cycle,
                   status, completion_method, score_percent, started_at,
                   completed_at, updated_at
            FROM academy_lesson_progress
            WHERE operator_id = $1 AND organization_id = $2
            """,
            operator_id,
            organization_id,
        )
        result: dict[tuple[str, int], dict] = {}
        for row in rows:
            item = dict(row)
            result[(item["lesson_id"], int(item["cycle"]))] = item
        return result

    async def _get_active_enrollment(
        self, operator_id: str, organization_id: str, program_id: str
    ) -> Optional[dict]:
        row = await self.db.fetchrow(
            """
            SELECT id, program_id, cycle, is_required, completed_at, assigned_at
            FROM academy_enrollments
            WHERE operator_id = $1 AND organization_id = $2
              AND program_id = $3 AND deleted_at IS NULL
            """,
            operator_id,
            organization_id,
            program_id,
        )
        return dict(row) if row else None

    async def _cycle_for_program(
        self,
        operator_id: str,
        organization_id: str,
        program_id: str,
        enrollment: Optional[dict] = None,
    ) -> int:
        if enrollment is not None:
            return int(enrollment.get("cycle") or 1)
        row = await self.db.fetchrow(
            """
            SELECT cycle FROM academy_enrollments
            WHERE operator_id = $1 AND organization_id = $2 AND program_id = $3
            ORDER BY deleted_at IS NULL DESC, cycle DESC
            LIMIT 1
            """,
            operator_id,
            organization_id,
            program_id,
        )
        return int(row["cycle"]) if row else 1

    async def _load_program_curriculum(
        self, program_id: str, organization_id: str
    ) -> list[dict]:
        """Non-archived/non-deleted units+lessons for one program, ordered."""
        rows = await self.db.fetch(
            """
            SELECT l.id, l.organization_id, l.program_id, l.unit_id,
                   l.title, l.description, l.display_order, l.lesson_type,
                   l.content, l.completion_requirement, l.passing_score,
                   l.prerequisite_lesson_id, l.requirement_type, l.is_published,
                   l.deadline_mode, l.deadline_date, l.deadline_days,
                   l.assign_to_future_enrollees,
                   l.is_archived, l.estimated_minutes, l.created_at, l.updated_at,
                   u.title AS unit_title, u.description AS unit_description,
                   u.display_order AS unit_order, u.is_published AS unit_published,
                   u.created_at AS unit_created_at
            FROM academy_lessons l
            JOIN academy_units u ON u.id = l.unit_id
            WHERE l.organization_id = $1 AND l.program_id = $2
              AND l.deleted_at IS NULL AND l.is_archived = 0
              AND u.deleted_at IS NULL AND u.is_archived = 0
            ORDER BY u.display_order ASC, u.created_at ASC,
                     l.display_order ASC, l.created_at ASC
            """,
            organization_id,
            program_id,
        )
        return [dict(row) for row in rows]

    async def _load_all_program_curricula(
        self, organization_id: str, program_ids: list[str]
    ) -> dict[str, list[dict]]:
        result: dict[str, list[dict]] = {pid: [] for pid in program_ids}
        if not program_ids:
            return result
        rows = await self.db.fetch(
            """
            SELECT l.id, l.organization_id, l.program_id, l.unit_id,
                   l.title, l.description, l.display_order, l.lesson_type,
                   l.content, l.completion_requirement, l.passing_score,
                   l.prerequisite_lesson_id, l.requirement_type, l.is_published,
                   l.deadline_mode, l.deadline_date, l.deadline_days,
                   l.assign_to_future_enrollees,
                   l.is_archived, l.estimated_minutes, l.created_at, l.updated_at,
                   u.title AS unit_title, u.description AS unit_description,
                   u.display_order AS unit_order, u.is_published AS unit_published,
                   u.created_at AS unit_created_at
            FROM academy_lessons l
            JOIN academy_units u ON u.id = l.unit_id
            WHERE l.organization_id = $1 AND l.program_id = ANY($2::TEXT[])
              AND l.deleted_at IS NULL AND l.is_archived = 0
              AND u.deleted_at IS NULL AND u.is_archived = 0
            ORDER BY u.display_order ASC, u.created_at ASC,
                     l.display_order ASC, l.created_at ASC
            """,
            organization_id,
            program_ids,
        )
        for row in rows:
            item = dict(row)
            result.setdefault(item["program_id"], []).append(item)
        return result

    @staticmethod
    def _lesson_published(program: dict, lesson: dict) -> bool:
        return bool(
            program.get("is_published")
            and lesson.get("is_published")
            and lesson.get("unit_published")
        )

    def _build_program_units(
        self,
        program: dict,
        curriculum: list[dict],
        progress_map: dict,
        cycle: int,
        *,
        context: Optional[dict] = None,
    ) -> dict:
        """Build employee-visible units/lessons with requirement types, CE
        deadlines, completion state and lock rules.

        Lock rules: explicit prerequisites always apply (except that optional or
        continuing-education material can never block a qualification lesson),
        and implicit sequential locking runs only across active qualification
        lessons so non-qualification material never blocks onboarding.
        """
        context = context or {}
        qualified_current = bool(context.get("qualified_current", False))
        assignments_by_lesson = context.get("assignments_by_lesson") or {}
        now = self._now()

        published = [
            lesson
            for lesson in curriculum
            if self._lesson_published(program, lesson) and not lesson.get("is_archived")
        ]
        completed_any = self._completed_any_ids(progress_map)

        effective_map: dict[str, str] = {}
        for lesson in published:
            underlying = lesson.get("requirement_type") or "qualification"
            assignment = assignments_by_lesson.get(lesson["id"])
            if underlying == "qualification" and qualified_current and assignment is not None:
                # A new qualification lesson assigned to an already-qualified
                # employee becomes a continuing-education obligation for that
                # employee only; the lesson's own classification is unchanged.
                effective_map[lesson["id"]] = "continuing_education"
            else:
                effective_map[lesson["id"]] = underlying

        def _is_lesson_completed(lesson: dict) -> bool:
            effective = effective_map.get(lesson["id"], "qualification")
            if effective == "qualification" and not qualified_current:
                return self._is_completed(progress_map, lesson["id"], cycle)
            return lesson["id"] in completed_any

        completed_ids = {lesson["id"] for lesson in published if _is_lesson_completed(lesson)}
        lesson_by_id = {lesson["id"]: lesson for lesson in published}

        ordered_lessons = sorted(
            published,
            key=lambda lesson: (
                _REQUIREMENT_RANK.get(effective_map.get(lesson["id"], "qualification"), 9),
                int(lesson.get("display_order") or 0),
                lesson.get("created_at") or "",
            ),
        )

        units_by_id: dict[str, dict] = {}
        unit_order: list[str] = []
        for lesson in ordered_lessons:
            uid = lesson["unit_id"]
            if uid not in units_by_id:
                units_by_id[uid] = {
                    "id": uid,
                    "title": lesson.get("unit_title") or "",
                    "description": lesson.get("unit_description") or "",
                    "display_order": int(lesson.get("unit_order") or 0),
                    "lessons": [],
                }
                unit_order.append(uid)
            units_by_id[uid]["lessons"].append(lesson)
        unit_order.sort(key=lambda uid: int(units_by_id[uid]["display_order"] or 0))

        units: list[dict] = []
        for uid in unit_order:
            unit = units_by_id[uid]
            unit_lessons = unit["lessons"]
            active_qual = [
                l for l in unit_lessons if effective_map.get(l["id"]) == "qualification"
            ]
            assigned_ce = [
                l
                for l in unit_lessons
                if effective_map.get(l["id"]) == "continuing_education"
                and assignments_by_lesson.get(l["id"]) is not None
            ]
            if qualified_current:
                # Qualified employees: unit progress follows assigned CE when
                # present, otherwise retained qualification lessons — optional
                # lessons never mark a unit incomplete.
                unit_completion_basis = assigned_ce or active_qual or unit_lessons
            else:
                unit_completion_basis = active_qual or assigned_ce or unit_lessons

            previous_qualification_lesson: Optional[dict] = None
            lesson_views: list[dict] = []
            for lesson in unit_lessons:
                lesson_id = lesson["id"]
                underlying = lesson.get("requirement_type") or "qualification"
                effective = effective_map.get(lesson_id, underlying)
                assignment = assignments_by_lesson.get(lesson_id)
                ce_assigned = effective == "continuing_education" and assignment is not None
                is_completed = lesson_id in completed_ids

                if effective == "qualification" and not qualified_current:
                    progress_row = progress_map.get((lesson_id, cycle)) or {}
                else:
                    progress_row = (
                        self._completed_row_any(progress_map, lesson_id)
                        or progress_map.get((lesson_id, cycle))
                        or {}
                    )
                in_progress = (
                    progress_row.get("status") == "in_progress" and not is_completed
                )

                deadline_at = assignment.get("deadline_at") if ce_assigned else None
                deadline_mode = assignment.get("deadline_mode") if ce_assigned else None
                is_overdue = bool(
                    ce_assigned
                    and not is_completed
                    and deadline_at
                    and deadline_at < now
                )
                if is_completed:
                    training_state = "completed"
                elif is_overdue:
                    training_state = "overdue"
                elif in_progress:
                    training_state = "in_progress"
                else:
                    training_state = "not_started"

                lock_reason: Optional[str] = None
                prereq_id = lesson.get("prerequisite_lesson_id")
                if prereq_id:
                    prereq = lesson_by_id.get(prereq_id)
                    if prereq and prereq["id"] not in completed_ids:
                        prereq_effective = effective_map.get(prereq["id"], "qualification")
                        ignore_for_qualification = (
                            effective == "qualification"
                            and not qualified_current
                            and prereq_effective != "qualification"
                        )
                        if not ignore_for_qualification:
                            lock_reason = f'Complete "{prereq["title"]}" first.'
                elif (
                    effective == "qualification"
                    and not qualified_current
                    and previous_qualification_lesson is not None
                    and previous_qualification_lesson["id"] not in completed_ids
                ):
                    lock_reason = (
                        f'Complete "{previous_qualification_lesson["title"]}" first.'
                    )
                is_locked = bool(lock_reason) and not is_completed
                available = is_completed or not is_locked

                lesson_views.append(
                    {
                        "id": lesson_id,
                        "unit_id": uid,
                        "title": lesson["title"],
                        "description": lesson.get("description") or "",
                        "display_order": int(lesson.get("display_order") or 0),
                        "lesson_type": lesson.get("lesson_type") or "text",
                        "completion_requirement": lesson.get("completion_requirement"),
                        "passing_score": lesson.get("passing_score"),
                        "requirement_type": underlying,
                        "requirement_type_label": REQUIREMENT_TYPE_LABELS.get(
                            underlying, underlying.title()
                        ),
                        "effective_requirement_type": effective,
                        "effective_requirement_type_label": REQUIREMENT_TYPE_LABELS.get(
                            effective, effective.title()
                        ),
                        "qualification_retained": bool(
                            underlying == "qualification"
                            and qualified_current
                            and effective == "qualification"
                        ),
                        "assignment_id": assignment.get("assignment_id") if ce_assigned else None,
                        "deadline_mode": deadline_mode,
                        "deadline_at": deadline_at,
                        "is_assigned": ce_assigned,
                        "is_overdue": is_overdue,
                        "training_state": training_state,
                        "is_published": bool(lesson.get("is_published")),
                        "estimated_minutes": lesson.get("estimated_minutes"),
                        "is_completed": is_completed,
                        "in_progress": in_progress,
                        "is_available": available,
                        "is_locked": is_locked,
                        "lock_reason": lock_reason,
                        "started_at": progress_row.get("started_at"),
                        "completed_at": progress_row.get("completed_at"),
                        "completion_method": progress_row.get("completion_method"),
                        "score_percent": progress_row.get("score_percent"),
                        "prerequisite_lesson_id": prereq_id,
                    }
                )
                if effective == "qualification":
                    previous_qualification_lesson = lesson

            completed_basis = sum(
                1 for l in unit_completion_basis if l["id"] in completed_ids
            )
            unit_complete = (
                len(unit_completion_basis) > 0
                and completed_basis == len(unit_completion_basis)
            )
            units.append(
                {
                    "id": unit["id"],
                    "title": unit["title"],
                    "description": unit["description"],
                    "display_order": unit["display_order"],
                    "lessons": lesson_views,
                    "is_complete": unit_complete,
                    "progress_percent": round(
                        100 * completed_basis / len(unit_completion_basis)
                    )
                    if unit_completion_basis
                    else 0,
                    "required_lessons": sum(
                        1 for l in unit_lessons if effective_map.get(l["id"]) == "qualification"
                    ),
                    "completed_lessons": sum(
                        1
                        for l in unit_lessons
                        if effective_map.get(l["id"]) == "qualification"
                        and l["id"] in completed_ids
                    ),
                    "qualification_lessons": sum(
                        1 for l in unit_lessons if effective_map.get(l["id"]) == "qualification"
                    ),
                    "completed_qualification_lessons": sum(
                        1
                        for l in unit_lessons
                        if effective_map.get(l["id"]) == "qualification"
                        and l["id"] in completed_ids
                    ),
                    "continuing_education_lessons": len(assigned_ce),
                    "completed_continuing_education_lessons": sum(
                        1 for l in assigned_ce if l["id"] in completed_ids
                    ),
                    "optional_lessons": sum(
                        1 for l in unit_lessons if effective_map.get(l["id"]) == "optional"
                    ),
                    "completed_optional_lessons": sum(
                        1
                        for l in unit_lessons
                        if effective_map.get(l["id"]) == "optional"
                        and l["id"] in completed_ids
                    ),
                    "status": "upcoming",
                }
            )

        current_assigned = False
        for unit in units:
            if unit["is_complete"]:
                unit["status"] = "completed"
            elif not current_assigned:
                unit["status"] = "current"
                current_assigned = True
            else:
                unit["status"] = "upcoming"

        qualification_lessons = [
            lesson
            for lesson in published
            if (lesson.get("requirement_type") or "qualification") == "qualification"
        ]
        required_count = len(qualification_lessons)
        if qualified_current:
            completed_required = required_count
            progress_percent = 100 if required_count else 100
        else:
            completed_required = sum(
                1 for lesson in qualification_lessons if lesson["id"] in completed_ids
            )
            progress_percent = (
                100
                if required_count and completed_required >= required_count
                else (
                    round(100 * completed_required / required_count)
                    if required_count
                    else 0
                )
            )

        ce_assigned_lessons = [
            lesson
            for lesson in published
            if effective_map.get(lesson["id"]) == "continuing_education"
            and assignments_by_lesson.get(lesson["id"]) is not None
        ]
        ce_completed = sum(
            1 for lesson in ce_assigned_lessons if lesson["id"] in completed_ids
        )
        ce_overdue = sum(
            1
            for lesson in ce_assigned_lessons
            if lesson["id"] not in completed_ids
            and (assignments_by_lesson[lesson["id"]].get("deadline_at") or "") != ""
            and assignments_by_lesson[lesson["id"]]["deadline_at"] < now
        )
        optional_lessons = [
            lesson
            for lesson in published
            if effective_map.get(lesson["id"]) == "optional"
        ]

        configured = bool(
            program.get("is_published")
            and not program.get("is_archived")
            and program.get("is_ready_for_qualification")
            and required_count > 0
        )

        resume_lesson: Optional[dict] = None
        all_views = [lesson for unit in units for lesson in unit["lessons"]]
        in_progress_candidates = [
            lesson
            for lesson in all_views
            if lesson["in_progress"] and lesson["is_available"] and not lesson["is_completed"]
        ]
        qualification_candidates = [
            lesson
            for lesson in all_views
            if lesson["effective_requirement_type"] == "qualification"
            and not lesson["qualification_retained"]
            and lesson["is_available"]
            and not lesson["is_completed"]
        ]
        ce_candidates = [
            lesson
            for lesson in all_views
            if lesson["effective_requirement_type"] == "continuing_education"
            and lesson["is_assigned"]
            and lesson["is_available"]
            and not lesson["is_completed"]
        ]
        if in_progress_candidates:
            resume_lesson = in_progress_candidates[0]
        elif qualification_candidates and not qualified_current:
            resume_lesson = qualification_candidates[0]
        elif qualified_current and ce_candidates:
            resume_lesson = ce_candidates[0]
        elif qualification_candidates:
            resume_lesson = qualification_candidates[0]
        elif ce_candidates:
            resume_lesson = ce_candidates[0]
        else:
            any_incomplete = [
                lesson
                for lesson in all_views
                if lesson["is_available"] and not lesson["is_completed"]
            ]
            if any_incomplete:
                resume_lesson = any_incomplete[0]

        qualification_met = qualified_current or (
            configured and required_count > 0 and completed_required >= required_count
        )
        ce_outstanding = len(ce_assigned_lessons) - ce_completed
        return {
            "units": units,
            "units_completed": [u for u in units if u["status"] == "completed"],
            "current_units": [u for u in units if u["status"] == "current"],
            "upcoming_units": [u for u in units if u["status"] == "upcoming"],
            "required_lessons": required_count,
            "completed_lessons": completed_required,
            "progress_percent": progress_percent,
            "qualification_lessons": required_count,
            "completed_qualification_lessons": completed_required,
            "qualification_progress_percent": progress_percent,
            "continuing_education_lessons": len(ce_assigned_lessons),
            "completed_continuing_education_lessons": ce_completed,
            "outstanding_continuing_education": ce_outstanding,
            "overdue_continuing_education": ce_overdue,
            "optional_lessons": len(optional_lessons),
            "completed_optional_lessons": sum(
                1 for lesson in optional_lessons if lesson["id"] in completed_ids
            ),
            "configured": configured,
            "is_complete": qualification_met and ce_outstanding == 0,
            "resume_lesson_id": resume_lesson["id"] if resume_lesson else None,
            "resume_lesson_title": resume_lesson["title"] if resume_lesson else None,
            "resume_lesson_type": resume_lesson["lesson_type"] if resume_lesson else None,
            "resume_requirement_type": (
                resume_lesson["effective_requirement_type"] if resume_lesson else None
            ),
        }

    def _public_status(self, state: dict) -> dict:
        return {
            key: value
            for key, value in state.items()
            if not key.startswith("_")
        }

    # ── Qualification / status computation ──────────────────────────────

    async def _load_active_enrollments(
        self, operator_id: str, organization_id: Optional[str]
    ) -> list[dict]:
        """All active enrollments regardless of training_required / legacy flags.

        Regression fix: enrollment visibility must never depend on the
        mandatory-training flag — programs assigned to an employee with
        training_required disabled still load, persist and appear on the
        Academy homepage and training detail.
        """
        rows = await self.db.fetch(
            """
            SELECT e.id AS enrollment_id, e.program_id, e.cycle,
                   e.completed_at, e.assigned_at,
                   p.title, p.description, p.display_order, p.is_published,
                   p.is_archived, p.is_ready_for_qualification,
                   p.created_at AS program_created_at
            FROM academy_enrollments e
            JOIN academy_programs p ON p.id = e.program_id
            WHERE e.operator_id = $1
              AND ($2::TEXT IS NULL OR e.organization_id = $2)
              AND e.deleted_at IS NULL
              AND p.organization_id = e.organization_id
              AND p.deleted_at IS NULL AND p.is_archived = 0
            ORDER BY p.display_order ASC, p.created_at ASC
            """,
            operator_id,
            organization_id,
        )
        return [dict(row) for row in rows]

    async def _load_ce_assignments(
        self, operator_id: str, organization_id: str
    ) -> list[dict]:
        rows = await self.db.fetch(
            """
            SELECT a.id AS assignment_id, a.program_id, a.lesson_id,
                   a.requirement_type AS assignment_type, a.deadline_mode,
                   a.deadline_at, a.assigned_at, a.source, a.created_at,
                   l.title AS lesson_title, l.lesson_type, l.unit_id,
                   l.requirement_type AS lesson_requirement_type,
                   l.is_published AS lesson_published,
                   l.is_archived AS lesson_archived,
                   l.deleted_at AS lesson_deleted_at,
                   u.title AS unit_title,
                   u.is_published AS unit_published,
                   u.is_archived AS unit_archived,
                   u.deleted_at AS unit_deleted_at,
                   p.title AS program_title,
                   p.is_published AS program_published,
                   p.is_archived AS program_archived,
                   p.deleted_at AS program_deleted_at
            FROM academy_lesson_assignments a
            JOIN academy_lessons l ON l.id = a.lesson_id
            JOIN academy_units u ON u.id = l.unit_id
            JOIN academy_programs p ON p.id = a.program_id
            WHERE a.operator_id = $1 AND a.organization_id = $2
              AND a.deleted_at IS NULL
            ORDER BY a.created_at ASC
            """,
            operator_id,
            organization_id,
        )
        return [dict(row) for row in rows]

    @staticmethod
    def _parse_deadline_date(value: Optional[str]) -> Optional[datetime]:
        if not value:
            return None
        raw = str(value).strip()
        if not raw:
            return None
        try:
            if len(raw) == 10 and raw[4] == "-" and raw[7] == "-":
                return datetime.strptime(raw, "%Y-%m-%d").replace(
                    hour=23, minute=59, second=59, tzinfo=timezone.utc
                )
            parsed = datetime.fromisoformat(raw.replace("Z", "+00:00"))
            if parsed.tzinfo is None:
                parsed = parsed.replace(tzinfo=timezone.utc)
            return parsed.astimezone(timezone.utc)
        except ValueError:
            return None

    def _resolve_deadline(
        self,
        deadline_mode: Optional[str],
        deadline_date: Optional[str],
        deadline_days: Optional[int],
        *,
        base: Optional[datetime] = None,
    ) -> tuple[str, Optional[str], Optional[int], Optional[str]]:
        """Validate deadline config and return (mode, date, days, effective ISO)."""
        mode = deadline_mode or "none"
        if mode not in DEADLINE_MODES:
            raise AcademyValidationError(
                f"Invalid deadline mode. Valid: {', '.join(DEADLINE_MODES)}"
            )
        if mode == "none":
            return "none", None, None, None
        if mode == "fixed":
            parsed = self._parse_deadline_date(deadline_date)
            if parsed is None:
                raise AcademyValidationError(
                    "A valid fixed completion date is required for a fixed deadline."
                )
            return "fixed", str(deadline_date).strip(), None, parsed.isoformat()
        if deadline_days is None or int(deadline_days) < 1:
            raise AcademyValidationError(
                "Relative deadlines require a number of days of at least 1."
            )
        anchor = base or datetime.now(timezone.utc)
        deadline_at = (anchor + timedelta(days=int(deadline_days))).isoformat()
        return "relative", None, int(deadline_days), deadline_at

    @staticmethod
    def _validate_future_deadline(
        assign_to_future: bool,
        deadline_mode: str,
    ) -> None:
        if assign_to_future and deadline_mode == "fixed":
            raise AcademyValidationError(
                "A fixed deadline cannot be reused for future enrollees; choose a "
                "relative deadline or no deadline for future enrollees."
            )

    async def _record_qualified(
        self,
        operator: dict,
        entries: list[dict],
        now: str,
    ) -> None:
        organization_id = operator.get("organization_id")
        operator_id = operator.get("id") or operator["operator_id"]
        await self.db.execute(
            """
            UPDATE operators
            SET training_qualified_at = $2,
                training_requalification_required = 0
            WHERE id = $1
            """,
            operator_id,
            now,
        )
        for entry in entries:
            program = entry["program"]
            if not (
                program.get("is_published")
                and program.get("is_ready_for_qualification")
                and entry["required_count"] > 0
                and entry["completed_count"] >= entry["required_count"]
            ):
                continue
            cycle = int(entry["cycle"])
            existing = await self.db.fetchval(
                """
                SELECT 1 FROM academy_program_completions
                WHERE operator_id = $1 AND program_id = $2 AND cycle = $3
                """,
                operator_id,
                program["id"],
                cycle,
            )
            if not existing:
                await self.db.execute(
                    """
                    INSERT INTO academy_program_completions
                        (id, organization_id, operator_id, program_id,
                         enrollment_id, cycle, completed_at)
                    VALUES ($1, $2, $3, $4, $5, $6, $7)
                    """,
                    str(uuid.uuid4()),
                    organization_id,
                    operator_id,
                    program["id"],
                    entry["enrollment_id"],
                    cycle,
                    now,
                )
            await self.db.execute(
                """
                UPDATE academy_enrollments
                SET completed_at = COALESCE(completed_at, $2)
                WHERE id = $1
                """,
                entry["enrollment_id"],
                now,
            )

        max_cycle = max((int(e["cycle"]) for e in entries), default=1)
        await self.db.execute(
            """
            INSERT INTO academy_qualifications
                (id, organization_id, operator_id, qualified_at,
                 qualification_type, program_id, cycle, note)
            VALUES ($1, $2, $3, $4, 'overall', NULL, $5, $6)
            """,
            str(uuid.uuid4()),
            organization_id,
            operator_id,
            now,
            max_cycle,
            "Qualified after completing all mandatory qualification training.",
        )
        operator["training_qualified_at"] = now
        operator["training_requalification_required"] = 0
        # Keep the status-computation local flags in sync after persisting.
        for entry in entries:
            entry["program"]["is_ready_for_qualification"] = bool(
                entry["program"].get("is_ready_for_qualification")
            )

    @staticmethod
    def _obligation_sort_key(item: dict) -> tuple:
        if item.get("is_completed"):
            return (3, str(item.get("completed_at") or ""))
        if item.get("is_overdue"):
            return (0, str(item.get("deadline_at") or ""))
        if item.get("deadline_at"):
            return (1, str(item["deadline_at"]))
        return (2, str(item.get("assigned_at") or ""))

    def _build_ce_obligations(
        self,
        assignments: list[dict],
        active_program_ids: set[str],
        progress_map: dict,
        *,
        qualified: bool,
        now: str,
    ) -> list[dict]:
        """Resolve effective continuing-education obligations for one employee.

        Obligations exist only for published lessons in programs the employee
        is actively enrolled in and only when a per-employee assignment record
        exists. Optional lessons never become obligations. Qualification
        lessons assigned to already-qualified employees are CE obligations for
        those employees; while an employee is (re)qualifying they are part of
        initial qualification instead.
        """
        completed_any = self._completed_any_ids(progress_map)
        in_progress_any = {
            lesson_id
            for (lesson_id, _cycle), row in progress_map.items()
            if row.get("status") == "in_progress"
        }
        obligations: list[dict] = []
        for row in assignments:
            if row.get("program_id") not in active_program_ids:
                continue
            if (
                row.get("program_deleted_at") is not None
                or row.get("lesson_deleted_at") is not None
                or row.get("unit_deleted_at") is not None
            ):
                continue
            if (
                row.get("program_archived")
                or row.get("lesson_archived")
                or row.get("unit_archived")
            ):
                continue
            if not (
                row.get("program_published")
                and row.get("lesson_published")
                and row.get("unit_published")
            ):
                continue
            lesson_type = row.get("lesson_requirement_type") or "qualification"
            if lesson_type == "qualification":
                if not qualified:
                    continue
            elif lesson_type != "continuing_education":
                continue
            lesson_id = row["lesson_id"]
            is_completed = lesson_id in completed_any
            progress_row = (
                self._completed_row_any(progress_map, lesson_id)
                or progress_map.get((lesson_id, 1))
                or {}
            )
            deadline_at = row.get("deadline_at")
            is_overdue = bool(
                not is_completed and deadline_at and str(deadline_at) < now
            )
            in_progress = (not is_completed) and lesson_id in in_progress_any
            if is_completed:
                training_state = "completed"
            elif is_overdue:
                training_state = "overdue"
            elif in_progress:
                training_state = "in_progress"
            else:
                training_state = "not_started"
            obligations.append(
                {
                    "assignment_id": row["assignment_id"],
                    "lesson_id": lesson_id,
                    "program_id": row["program_id"],
                    "program_title": row.get("program_title") or "",
                    "unit_id": row.get("unit_id"),
                    "unit_title": row.get("unit_title") or "",
                    "lesson_title": row.get("lesson_title") or "",
                    "lesson_type": row.get("lesson_type") or "text",
                    "requirement_type": "continuing_education",
                    "requirement_type_label": REQUIREMENT_TYPE_LABELS[
                        "continuing_education"
                    ],
                    "deadline_mode": row.get("deadline_mode") or "none",
                    "deadline_at": deadline_at,
                    "assigned_at": row.get("assigned_at"),
                    "source": row.get("source"),
                    "training_state": training_state,
                    "is_completed": is_completed,
                    "is_overdue": is_overdue,
                    "in_progress": in_progress,
                    "completed_at": progress_row.get("completed_at"),
                    "score_percent": progress_row.get("score_percent"),
                }
            )
        obligations.sort(key=self._obligation_sort_key)
        return obligations

    @staticmethod
    def _team_display_label(
        qualification_status: str,
        completion_percent: int,
        overdue_count: int,
        outstanding_count: int,
    ) -> str:
        if qualification_status == "not_required":
            if overdue_count:
                plural = "s" if overdue_count != 1 else ""
                return f"Not Required — {overdue_count} Overdue Lesson{plural}"
            if outstanding_count:
                plural = "s" if outstanding_count != 1 else ""
                return f"Not Required — {outstanding_count} Outstanding Lesson{plural}"
            return "Not Required"
        if qualification_status == "awaiting_configuration":
            return "Awaiting Configuration"
        if qualification_status == "requalification_required":
            return "Requalification Required"
        if qualification_status in ("not_started", "in_progress"):
            return f"Initial Training — {completion_percent}%"
        if overdue_count:
            plural = "s" if overdue_count != 1 else ""
            return f"Qualified — {overdue_count} Overdue Lesson{plural}"
        if outstanding_count:
            plural = "s" if outstanding_count != 1 else ""
            return f"Qualified — {outstanding_count} Outstanding Lesson{plural}"
        return "Qualified — Up to Date"

    async def _compute_status(
        self,
        operator: dict,
        *,
        persist: bool = True,
    ) -> dict:
        """Compute the independent qualification and training-compliance state.

        Qualification reflects qualification-requirement lessons only and is
        gated by program readiness. Training compliance reflects assigned
        continuing-education obligations/deadlines only and never restricts
        production access.
        """
        organization_id = operator.get("organization_id")
        operator_id = operator.get("id") or operator["operator_id"]
        training_required = bool(operator.get("training_required", 0))
        role = operator.get("role") or "employee"
        qualified_at = operator.get("training_qualified_at")
        requalification_required = bool(
            operator.get("training_requalification_required", 0)
        )
        qualified_current = bool(qualified_at) and not requalification_required

        # Enrollment loading is unconditional: programs assigned to an
        # operator with mandatory training disabled must still be visible.
        enrollments = await self._load_active_enrollments(operator_id, organization_id)
        program_ids = [row["program_id"] for row in enrollments]
        curricula = await self._load_all_program_curricula(organization_id, program_ids)
        progress_map = await self._load_progress_map(operator_id, organization_id)
        assignments = await self._load_ce_assignments(operator_id, organization_id)

        entries: list[dict] = []
        for row in enrollments:
            program = {
                "id": row["program_id"],
                "title": row["title"],
                "description": row.get("description") or "",
                "display_order": int(row.get("display_order") or 0),
                "is_published": bool(row.get("is_published")),
                "is_archived": bool(row.get("is_archived")),
                "is_ready_for_qualification": bool(
                    row.get("is_ready_for_qualification")
                ),
                "created_at": row.get("program_created_at"),
            }
            curriculum = curricula.get(row["program_id"], [])
            cycle = int(row["cycle"])
            published_qualification = [
                lesson
                for lesson in curriculum
                if self._lesson_published(program, lesson)
                and (lesson.get("requirement_type") or "qualification") == "qualification"
                and not lesson.get("is_archived")
            ]
            completed = [
                lesson
                for lesson in published_qualification
                if self._is_completed(progress_map, lesson["id"], cycle)
            ]
            program_configured = bool(
                program["is_published"]
                and not program["is_archived"]
                and program["is_ready_for_qualification"]
                and len(published_qualification) > 0
            )
            entries.append(
                {
                    "program": program,
                    "enrollment_id": row["enrollment_id"],
                    "cycle": cycle,
                    "completed_at": row.get("completed_at"),
                    "assigned_at": row.get("assigned_at"),
                    "curriculum": curriculum,
                    "progress_map": progress_map,
                    "required_lessons": [l["id"] for l in published_qualification],
                    "required_count": len(published_qualification),
                    "completed_count": len(completed),
                    "program_configured": program_configured,
                }
            )

        required_total = sum(entry["required_count"] for entry in entries)
        completed_total = sum(entry["completed_count"] for entry in entries)
        configured = bool(entries) and all(
            entry["program_configured"] for entry in entries
        )
        all_complete = bool(
            configured and required_total > 0 and completed_total >= required_total
        )
        now = self._now()

        if not training_required and not requalification_required:
            qualification_status = "not_required"
            qualification_percent = 0
            qualified = False
            awaiting_configuration = False
            display_total = required_total
            display_completed = 0
        elif qualified_current:
            qualification_status = "qualified"
            qualification_percent = 100
            qualified = True
            awaiting_configuration = False
            display_total = required_total
            display_completed = required_total
        elif all_complete:
            if persist:
                await self._record_qualified(operator, entries, now)
            qualified_at = now
            requalification_required = False
            qualified_current = True
            qualification_status = "qualified"
            qualification_percent = 100
            qualified = True
            awaiting_configuration = False
            display_total = required_total
            display_completed = required_total
        elif requalification_required:
            qualification_status = "requalification_required"
            qualification_percent = (
                round(100 * completed_total / required_total)
                if configured and required_total
                else 0
            )
            qualified = False
            awaiting_configuration = not configured
            display_total = required_total
            display_completed = completed_total
        elif not configured:
            qualification_status = "awaiting_configuration"
            qualification_percent = 0
            qualified = False
            awaiting_configuration = True
            display_total = required_total
            display_completed = 0
        elif completed_total == 0:
            qualification_status = "not_started"
            qualification_percent = 0
            qualified = False
            awaiting_configuration = False
            display_total = required_total
            display_completed = 0
        else:
            qualification_status = "in_progress"
            qualification_percent = round(100 * completed_total / required_total)
            qualified = False
            awaiting_configuration = False
            display_total = required_total
            display_completed = completed_total

        restricted = is_training_restricted(
            role,
            training_required or requalification_required,
            qualified_at,
            requalification_required,
        )

        active_program_ids = {entry["program"]["id"] for entry in entries}
        obligations = self._build_ce_obligations(
            assignments,
            active_program_ids,
            progress_map,
            qualified=qualified,
            now=now,
        )
        ce_total = len(obligations)
        ce_completed = sum(1 for o in obligations if o["is_completed"])
        ce_outstanding = ce_total - ce_completed
        ce_overdue = sum(1 for o in obligations if o["is_overdue"])
        if ce_total == 0:
            compliance_status = "not_applicable"
        elif ce_overdue:
            compliance_status = "overdue"
        elif ce_outstanding:
            compliance_status = "outstanding"
        else:
            compliance_status = "up_to_date"

        ce_upcoming_deadlines = [
            obligation
            for obligation in obligations
            if not obligation["is_completed"]
            and obligation.get("deadline_at")
            and str(obligation["deadline_at"]) >= now
        ][:10]

        ce_by_program: dict[str, dict] = {}
        for obligation in obligations:
            stats = ce_by_program.setdefault(
                obligation["program_id"],
                {"total": 0, "completed": 0, "outstanding": 0, "overdue": 0},
            )
            stats["total"] += 1
            if obligation["is_completed"]:
                stats["completed"] += 1
            else:
                stats["outstanding"] += 1
            if obligation["is_overdue"]:
                stats["overdue"] += 1

        qualification_label = QUALIFICATION_STATUS_LABELS[qualification_status]
        compliance_label = COMPLIANCE_STATUS_LABELS[compliance_status]
        display_label = self._team_display_label(
            qualification_status,
            qualification_percent,
            ce_overdue,
            ce_outstanding,
        )

        program_summaries = []
        for entry in entries:
            program = entry["program"]
            required_count = entry["required_count"]
            completed_count = entry["completed_count"]
            if qualified_current and required_count > 0:
                shown_completed = required_count
            else:
                shown_completed = completed_count
            if not training_required and not requalification_required and not qualified:
                program_status = "not_required"
            elif qualified_current:
                program_status = "qualified"
            elif not entry["program_configured"]:
                program_status = "awaiting_configuration"
            elif required_count > 0 and completed_count >= required_count:
                program_status = "qualified"
            elif completed_count == 0:
                program_status = "not_started"
            else:
                program_status = "in_progress"
            if qualified_current and required_count > 0:
                program_percent = 100
            elif required_count:
                program_percent = round(100 * completed_count / required_count)
            else:
                program_percent = 0
            ce_stats = ce_by_program.get(
                program["id"],
                {"total": 0, "completed": 0, "outstanding": 0, "overdue": 0},
            )
            program_summaries.append(
                {
                    "id": program["id"],
                    "title": program["title"],
                    "description": program.get("description") or "",
                    "display_order": program["display_order"],
                    "is_published": program["is_published"],
                    "is_ready_for_qualification": program[
                        "is_ready_for_qualification"
                    ],
                    "enrollment_id": entry["enrollment_id"],
                    "cycle": entry["cycle"],
                    "required_lessons": required_count,
                    "completed_lessons": shown_completed,
                    "qualification_lessons": required_count,
                    "completed_qualification_lessons": shown_completed,
                    "progress_percent": program_percent,
                    "qualification_progress_percent": program_percent,
                    "status": program_status,
                    "configured": entry["program_configured"],
                    "completed_at": entry.get("completed_at"),
                    "continuing_education_lessons": ce_stats["total"],
                    "completed_continuing_education_lessons": ce_stats["completed"],
                    "outstanding_continuing_education": ce_stats["outstanding"],
                    "overdue_continuing_education": ce_stats["overdue"],
                }
            )

        return {
            "operator_id": operator_id,
            "training_required": training_required,
            "qualification_required": training_required,
            "qualification_status": qualification_status,
            "qualification_status_label": qualification_label,
            "qualification_progress_percent": qualification_percent,
            "qualification_lessons_total": display_total,
            "qualification_lessons_completed": display_completed,
            "qualified": qualified,
            "qualified_at": qualified_at,
            "requalification_required": requalification_required,
            "awaiting_configuration": awaiting_configuration,
            "restricted": restricted,
            "configured": configured,
            "compliance_status": compliance_status,
            "compliance_status_label": compliance_label,
            "ce_total_lessons": ce_total,
            "ce_completed_lessons": ce_completed,
            "ce_outstanding_lessons": ce_outstanding,
            "ce_overdue_lessons": ce_overdue,
            "ce_progress_percent": round(100 * ce_completed / ce_total)
            if ce_total
            else 0,
            "ce_upcoming_deadlines": ce_upcoming_deadlines,
            "continuing_education": obligations,
            "training_display_label": display_label,
            "programs": program_summaries,
            "programs_active": len(entries),
            # Derived aliases (kept consistent with the canonical fields above)
            "status": qualification_status,
            "status_label": qualification_label,
            "completion_percent": qualification_percent,
            "required_lessons": display_total,
            "completed_lessons": display_completed,
            "_entries": entries,
            "_assignments_by_lesson": {
                assignment["lesson_id"]: assignment for assignment in assignments
            },
            "_ce_obligations": obligations,
        }

    async def get_operator_training_status(
        self,
        operator_id: str,
        organization_id: Optional[str],
        *,
        persist: bool = True,
    ) -> dict:
        operator = await self._load_operator(operator_id, organization_id)
        state = await self._compute_status(operator, persist=persist)
        return self._public_status(state)

    # ── Employee Academy home / program / lesson views ──────────────────

    @staticmethod
    def _build_context_from_state(state: dict) -> dict:
        return {
            "training_required": bool(state.get("training_required")),
            "qualified_current": bool(
                state.get("qualified_at")
                and not state.get("requalification_required")
            ),
            "requalification_required": bool(state.get("requalification_required")),
            "assignments_by_lesson": state.get("_assignments_by_lesson", {}),
        }

    async def _sync_ce_notifications(self, operator: dict, state: dict) -> None:
        """Best-effort in-app notifications for approaching/overdue CE.

        NotificationService.emit dedupes on (event_type, entity_type,
        entity_id); the entity id includes the assignment plus effective
        deadline, so routine page loads never create duplicates while an
        adjusted deadline can notify again.
        """
        organization_id = operator.get("organization_id")
        if not organization_id or is_training_org(organization_id):
            return
        obligations = state.get("continuing_education") or []
        if not obligations:
            return
        try:
            from notifications.service import NotificationService

            notifications = NotificationService(self.db)
            now_dt = datetime.now(timezone.utc)
            for item in obligations:
                if item.get("is_completed"):
                    continue
                deadline_at = item.get("deadline_at")
                if not deadline_at:
                    continue
                try:
                    deadline_dt = datetime.fromisoformat(
                        str(deadline_at).replace("Z", "+00:00")
                    )
                    if deadline_dt.tzinfo is None:
                        deadline_dt = deadline_dt.replace(tzinfo=timezone.utc)
                except ValueError:
                    continue
                entity_id = f"{item['assignment_id']}:{deadline_at}"
                link = f"/training/lessons/{item['lesson_id']}"
                if deadline_dt < now_dt:
                    await notifications.emit(
                        event_type="training.ce_overdue",
                        organization_id=organization_id,
                        title="Continuing education overdue",
                        body=(
                            f'"{item["lesson_title"]}" is overdue. Complete it to '
                            "clear the overdue status (production access is unaffected)."
                        ),
                        entity_type="academy_assignment",
                        entity_id=entity_id,
                        recipient_operator_ids=[(operator.get("id") or operator["operator_id"])],
                        link=link,
                    )
                elif deadline_dt <= now_dt + timedelta(days=_CE_DUE_SOON_DAYS):
                    await notifications.emit(
                        event_type="training.ce_due_soon",
                        organization_id=organization_id,
                        title="Continuing education deadline approaching",
                        body=(
                            f'"{item["lesson_title"]}" is due '
                            f"{str(deadline_at)[:10]}."
                        ),
                        entity_type="academy_assignment",
                        entity_id=entity_id,
                        recipient_operator_ids=[(operator.get("id") or operator["operator_id"])],
                        link=link,
                    )
        except Exception:
            # Notifications are best-effort and must never break Academy views.
            pass

    async def get_training_home(
        self, operator_id: str, organization_id: str
    ) -> dict:
        await self._ensure_curriculum(organization_id)
        operator = await self._load_operator(operator_id, organization_id)
        state = await self._compute_status(operator, persist=True)
        context = self._build_context_from_state(state)
        programs: list[dict] = []
        resume_lesson_id: Optional[str] = None
        resume_program_id: Optional[str] = None
        resume_program_title: Optional[str] = None
        resume_lesson_title: Optional[str] = None
        resume_lesson_type: Optional[str] = None
        resume_requirement_type: Optional[str] = None
        resume_unit_title: Optional[str] = None
        for entry in state["_entries"]:
            built = self._build_program_units(
                entry["program"],
                entry["curriculum"],
                entry["progress_map"],
                entry["cycle"],
                context=context,
            )
            summary = next(
                (p for p in state["programs"] if p["id"] == entry["program"]["id"]),
                None,
            )
            if not summary:
                continue
            program_view = {
                **summary,
                "units": built["units"],
                "units_completed": built["units_completed"],
                "current_units": built["current_units"],
                "upcoming_units": built["upcoming_units"],
                "units_total": len(built["units"]),
                "resume_lesson_id": built["resume_lesson_id"],
                "resume_lesson_title": built["resume_lesson_title"],
                "resume_lesson_type": built["resume_lesson_type"],
                "resume_requirement_type": built["resume_requirement_type"],
                "resume_unit_title": None,
                "required_lessons": built["required_lessons"],
                "completed_lessons": built["completed_lessons"],
                "progress_percent": built["progress_percent"],
                "qualification_lessons": built["qualification_lessons"],
                "completed_qualification_lessons": built[
                    "completed_qualification_lessons"
                ],
                "qualification_progress_percent": built[
                    "qualification_progress_percent"
                ],
                "continuing_education_lessons": built[
                    "continuing_education_lessons"
                ],
                "completed_continuing_education_lessons": built[
                    "completed_continuing_education_lessons"
                ],
                "outstanding_continuing_education": built[
                    "outstanding_continuing_education"
                ],
                "overdue_continuing_education": built[
                    "overdue_continuing_education"
                ],
                "optional_lessons": built["optional_lessons"],
                "completed_optional_lessons": built["completed_optional_lessons"],
                "configured": built["configured"],
                "is_complete": built["is_complete"],
            }
            resume_lesson_view: Optional[dict] = None
            for unit in built["units"]:
                for lesson in unit["lessons"]:
                    if lesson["id"] == built["resume_lesson_id"]:
                        resume_lesson_view = lesson
                        program_view["resume_unit_title"] = unit["title"]
                        break
                if resume_lesson_view:
                    break
            programs.append(program_view)
            if not resume_lesson_id and built["resume_lesson_id"]:
                resume_lesson_id = built["resume_lesson_id"]
                resume_program_id = entry["program"]["id"]
                resume_program_title = entry["program"]["title"]
                resume_lesson_title = built["resume_lesson_title"]
                resume_lesson_type = built["resume_lesson_type"]
                resume_requirement_type = built["resume_requirement_type"]
                resume_unit_title = program_view["resume_unit_title"]

        await self._sync_ce_notifications(operator, state)
        result = self._public_status(state)
        display_name = (
            f"{operator.get('first_name') or ''} {operator.get('last_name') or ''}".strip()
            or operator.get("username")
            or ""
        )
        result.update(
            {
                "display_name": display_name,
                "programs": programs,
                "resume_lesson_id": resume_lesson_id,
                "resume_program_id": resume_program_id,
                "resume_program_title": resume_program_title,
                "resume_lesson_title": resume_lesson_title,
                "resume_lesson_type": resume_lesson_type,
                "resume_requirement_type": resume_requirement_type,
                "resume_unit_title": resume_unit_title,
            }
        )
        return result

    async def get_program_detail(
        self,
        operator_id: str,
        organization_id: str,
        program_id: str,
        *,
        role: str,
        restricted: bool,
    ) -> dict:
        await self._ensure_curriculum(organization_id)
        operator = await self._load_operator(operator_id, organization_id)
        is_admin = role == "admin"
        row = await self.db.fetchrow(
            """
            SELECT id, title, description, display_order, is_published,
                   is_archived, is_ready_for_qualification, created_at
            FROM academy_programs
            WHERE id = $1 AND organization_id = $2 AND deleted_at IS NULL
            """,
            program_id,
            organization_id,
        )
        if not row:
            raise AcademyNotFound("Training program not found.")
        program = dict(row)
        program["is_published"] = bool(program.get("is_published"))
        program["is_archived"] = bool(program.get("is_archived"))
        program["is_ready_for_qualification"] = bool(
            program.get("is_ready_for_qualification")
        )
        enrollment = await self._get_active_enrollment(
            operator_id, organization_id, program_id
        )
        if restricted and not is_admin and not enrollment:
            raise AcademyForbidden("This training program is not assigned to you.")
        if not is_admin and (
            not program["is_published"] or program["is_archived"]
        ):
            raise AcademyNotFound("Training program not found.")

        cycle = await self._cycle_for_program(
            operator_id, organization_id, program_id, enrollment
        )
        curriculum = await self._load_program_curriculum(program_id, organization_id)
        progress_map = await self._load_progress_map(operator_id, organization_id)
        state = await self._compute_status(operator, persist=True)
        built = self._build_program_units(
            program,
            curriculum,
            progress_map,
            cycle,
            context=self._build_context_from_state(state),
        )
        summary = next(
            (p for p in state["programs"] if p["id"] == program_id), None
        ) or {"status": state.get("qualification_status", "not_required")}
        return {
            "id": program["id"],
            "title": program["title"],
            "description": program["description"],
            "display_order": int(program.get("display_order") or 0),
            "is_published": program["is_published"],
            "is_ready_for_qualification": program["is_ready_for_qualification"],
            "enrollment_id": enrollment["id"] if enrollment else None,
            "cycle": cycle,
            "status": summary.get("status"),
            "progress_percent": built["progress_percent"],
            "required_lessons": built["required_lessons"],
            "completed_lessons": built["completed_lessons"],
            "qualification_lessons": built["qualification_lessons"],
            "completed_qualification_lessons": built[
                "completed_qualification_lessons"
            ],
            "qualification_progress_percent": built[
                "qualification_progress_percent"
            ],
            "continuing_education_lessons": built[
                "continuing_education_lessons"
            ],
            "completed_continuing_education_lessons": built[
                "completed_continuing_education_lessons"
            ],
            "outstanding_continuing_education": built[
                "outstanding_continuing_education"
            ],
            "overdue_continuing_education": built[
                "overdue_continuing_education"
            ],
            "optional_lessons": built["optional_lessons"],
            "completed_optional_lessons": built["completed_optional_lessons"],
            "configured": built["configured"],
            "awaiting_configuration": not built["configured"],
            "units": built["units"],
            "units_completed": built["units_completed"],
            "current_units": built["current_units"],
            "upcoming_units": built["upcoming_units"],
            "resume_lesson_id": built["resume_lesson_id"],
            "resume_lesson_title": built["resume_lesson_title"],
            "training_status": self._public_status(state),
        }

    # ── Lesson access + content ──────────────────────────────────────────

    async def _resolve_lesson_context(
        self,
        operator: dict,
        lesson_id: str,
        *,
        role: str,
        restricted: bool,
        require_unlocked: bool = True,
    ) -> dict:
        organization_id = operator["organization_id"]
        operator_id = operator.get("id") or operator["operator_id"]
        is_admin = role == "admin"
        row = await self.db.fetchrow(
            """
            SELECT l.id, l.organization_id, l.program_id, l.unit_id,
                   l.title, l.description, l.display_order, l.lesson_type,
                   l.content, l.completion_requirement, l.passing_score,
                   l.prerequisite_lesson_id, l.requirement_type, l.is_published,
                   l.deadline_mode, l.deadline_date, l.deadline_days,
                   l.assign_to_future_enrollees,
                   l.is_archived, l.estimated_minutes, l.created_at, l.updated_at,
                   u.title AS unit_title, u.description AS unit_description,
                   u.display_order AS unit_order, u.is_published AS unit_published,
                   u.is_archived AS unit_archived, u.deleted_at AS unit_deleted_at,
                   p.title AS program_title, p.description AS program_description,
                   p.display_order AS program_order,
                   p.is_published AS program_is_published,
                   p.is_archived AS program_is_archived,
                   p.is_ready_for_qualification AS program_is_ready,
                   p.deleted_at AS program_deleted_at
            FROM academy_lessons l
            JOIN academy_units u ON u.id = l.unit_id
            JOIN academy_programs p ON p.id = l.program_id
            WHERE l.id = $1 AND l.organization_id = $2 AND l.deleted_at IS NULL
            """,
            lesson_id,
            organization_id,
        )
        if not row:
            raise AcademyNotFound("Training lesson not found.")
        lesson = dict(row)
        program = {
            "id": lesson["program_id"],
            "title": lesson["program_title"],
            "description": lesson.get("program_description") or "",
            "display_order": int(lesson.get("program_order") or 0),
            "is_published": bool(lesson.get("program_is_published")),
            "is_archived": bool(lesson.get("program_is_archived")),
            "is_ready_for_qualification": bool(lesson.get("program_is_ready")),
        }
        unit = {
            "id": lesson["unit_id"],
            "title": lesson.get("unit_title") or "",
            "description": lesson.get("unit_description") or "",
            "display_order": int(lesson.get("unit_order") or 0),
        }
        if not is_admin:
            visible = bool(
                lesson.get("is_published")
                and not lesson.get("is_archived")
                and lesson.get("unit_published")
                and not lesson.get("unit_archived")
                and lesson.get("unit_deleted_at") is None
                and program["is_published"]
                and not program["is_archived"]
                and lesson.get("program_deleted_at") is None
            )
            if not visible:
                raise AcademyNotFound("Training lesson not found.")

        enrollment = await self._get_active_enrollment(
            operator_id, organization_id, lesson["program_id"]
        )
        if restricted and not is_admin and not enrollment:
            raise AcademyForbidden(
                "This training lesson is not part of your assigned training."
            )
        cycle = await self._cycle_for_program(
            operator_id, organization_id, lesson["program_id"], enrollment
        )
        curriculum = await self._load_program_curriculum(
            lesson["program_id"], organization_id
        )
        progress_map = await self._load_progress_map(operator_id, organization_id)
        assignments = await self._load_ce_assignments(operator_id, organization_id)
        context = {
            "training_required": bool(operator.get("training_required", 0)),
            "qualified_current": bool(operator.get("training_qualified_at"))
            and not bool(operator.get("training_requalification_required", 0)),
            "requalification_required": bool(
                operator.get("training_requalification_required", 0)
            ),
            "assignments_by_lesson": {
                assignment["lesson_id"]: assignment for assignment in assignments
            },
        }
        built = self._build_program_units(
            program, curriculum, progress_map, cycle, context=context
        )
        built_lesson = None
        for unit_view in built["units"]:
            for candidate in unit_view["lessons"]:
                if candidate["id"] == lesson_id:
                    built_lesson = candidate
                    break
            if built_lesson:
                break

        progress_row = dict(progress_map.get((lesson_id, cycle)) or {})
        is_completed = (
            bool(built_lesson.get("is_completed"))
            if built_lesson is not None
            else progress_row.get("status") == "completed"
        )
        if not is_admin and not is_completed:
            await self._touch_lesson_started(
                operator_id,
                organization_id,
                lesson,
                enrollment,
                cycle,
            )
            if not progress_row:
                now = self._now()
                progress_row = {
                    "lesson_id": lesson_id,
                    "cycle": cycle,
                    "status": "in_progress",
                    "started_at": now,
                    "updated_at": now,
                }

        lock_reason: Optional[str] = None
        is_locked = False
        if not is_admin and built_lesson:
            is_locked = bool(built_lesson.get("is_locked"))
            lock_reason = built_lesson.get("lock_reason")
        if require_unlocked and not is_admin and is_locked and not is_completed:
            raise LessonLockedError(
                lock_reason or "Complete the previous lesson first."
            )

        return {
            "operator": operator,
            "lesson": lesson,
            "program": program,
            "unit": unit,
            "enrollment": enrollment,
            "cycle": cycle,
            "progress": progress_row,
            "progress_map": progress_map,
            "curriculum": curriculum,
            "built": built,
            "built_lesson": built_lesson,
            "is_admin": is_admin,
            "is_completed": is_completed,
            "is_locked": is_locked,
            "lock_reason": lock_reason,
        }

    async def _touch_lesson_started(
        self,
        operator_id: str,
        organization_id: str,
        lesson: dict,
        enrollment: Optional[dict],
        cycle: int,
    ) -> None:
        now = self._now()
        await self.db.execute(
            """
            INSERT INTO academy_lesson_progress (
                id, organization_id, operator_id, program_id, unit_id,
                lesson_id, enrollment_id, cycle, status, started_at, updated_at
            )
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, 'in_progress', $9, $9)
            ON CONFLICT (operator_id, lesson_id, cycle) DO UPDATE
            SET updated_at = EXCLUDED.updated_at,
                started_at = COALESCE(
                    academy_lesson_progress.started_at, EXCLUDED.started_at
                ),
                enrollment_id = COALESCE(
                    academy_lesson_progress.enrollment_id, EXCLUDED.enrollment_id
                )
            WHERE academy_lesson_progress.status <> 'completed'
            """,
            str(uuid.uuid4()),
            organization_id,
            operator_id,
            lesson["program_id"],
            lesson["unit_id"],
            lesson["id"],
            enrollment["id"] if enrollment else None,
            cycle,
            now,
        )

    async def _build_lesson_content(
        self, ctx: dict
    ) -> dict:
        lesson = ctx["lesson"]
        operator = ctx["operator"]
        organization_id = operator["organization_id"]
        lesson_type = lesson.get("lesson_type") or "text"
        raw_content = lesson.get("content") or ""
        cycle = ctx["cycle"]
        instructional = self._extract_instructional(lesson_type, raw_content)

        if lesson_type == "text":
            return {
                "content": instructional["markdown"],
                "instructional": instructional,
            }

        if lesson_type == "video":
            cfg = self._parse_json_object(raw_content)
            return {
                "content": {
                    "video_url": cfg.get("video_url") or "",
                    "title": cfg.get("title") or lesson["title"],
                    "supporting_text": cfg.get("supporting_text") or "",
                },
                "instructional": instructional,
            }

        if lesson_type == "reading":
            cfg = self._parse_json_object(raw_content)
            return {
                "content": {
                    "document_title": cfg.get("document_title") or lesson["title"],
                    "document_url": cfg.get("document_url") or "",
                    "instructions": cfg.get("instructions") or "",
                },
                "instructional": instructional,
            }

        if lesson_type == "quiz":
            cfg = self._parse_json_object(raw_content)
            questions = await self._load_quiz_questions(lesson["id"], include_correct=False)
            attempt_rows = await self.db.fetch(
                """
                SELECT attempt_number, score_percent, passed, completed_at
                FROM academy_quiz_attempts
                WHERE operator_id = $1 AND lesson_id = $2 AND cycle = $3
                ORDER BY attempt_number DESC
                LIMIT 20
                """,
                (operator.get("id") or operator["operator_id"]),
                lesson["id"],
                cycle,
            )
            attempts = [
                {
                    "attempt_number": int(r["attempt_number"]),
                    "score_percent": int(r["score_percent"]),
                    "passed": bool(r["passed"]),
                    "completed_at": r["completed_at"],
                }
                for r in attempt_rows
            ]
            best_score = max((a["score_percent"] for a in attempts), default=None)
            passed_before = any(a["passed"] for a in attempts)
            return {
                "content": {
                    "instructions": cfg.get("instructions") or "",
                    "passing_score": int(
                        lesson.get("passing_score")
                        if lesson.get("passing_score") is not None
                        else DEFAULT_PASSING_SCORE
                    ),
                    "questions": questions,
                    "attempts": attempts,
                    "attempts_count": len(attempts),
                    "best_score": best_score,
                    "passed_before": passed_before,
                },
                "instructional": instructional,
            }

        # Practical exercise / independent assessment: expose the isolated
        # sandbox workspace snapshot but never the validation rules.
        cfg = self._parse_json_object(raw_content)
        env = await ensure_training_environment(
            self.db, (operator.get("id") or operator["operator_id"]), organization_id
        )
        snapshot = await get_sandbox_snapshot(
            self.db,
            (operator.get("id") or operator["operator_id"]),
            env["sandbox_organization_id"],
            env.get("state") or {},
        )
        if lesson_type == "exercise":
            progress = await self._get_exercise_progress(
                (operator.get("id") or operator["operator_id"]), lesson["id"], cycle
            )
            raw_steps = cfg.get("steps") if isinstance(cfg.get("steps"), list) else []
            steps = []
            for idx, step in enumerate(raw_steps):
                if not isinstance(step, dict):
                    continue
                steps.append(
                    {
                        "index": idx,
                        "id": step.get("id"),
                        "instruction": step.get("instruction") or "",
                        "expected_actions": step.get("expected_actions") or [],
                        "highlight": step.get("highlight"),
                    }
                )
            current_index = (
                int(progress["current_step_index"]) if progress else 0
            )
            return {
                "content": {
                    "scenario": cfg.get("scenario") or "",
                    "steps": steps,
                    "total_steps": len(steps),
                    "current_step_index": min(current_index, len(steps)),
                    "completed": bool(progress["completed"]) if progress else False,
                    "started_at": progress.get("started_at") if progress else None,
                    "completed_at": progress.get("completed_at") if progress else None,
                    "configured": bool(steps),
                    "sandbox": snapshot,
                },
                "instructional": instructional,
            }

        outcomes = []
        raw_outcomes = (
            cfg.get("required_outcomes")
            if isinstance(cfg.get("required_outcomes"), list)
            else []
        )
        for idx, outcome in enumerate(raw_outcomes):
            if not isinstance(outcome, dict):
                continue
            outcomes.append(
                {
                    "id": outcome.get("id") or f"outcome_{idx + 1}",
                    "description": outcome.get("description") or "",
                }
            )
        attempt_count = await self.db.fetchval(
            """
            SELECT COUNT(*) FROM academy_assessment_attempts
            WHERE operator_id = $1 AND lesson_id = $2
            """,
            (operator.get("id") or operator["operator_id"]),
            lesson["id"],
        )
        attempts = await self.db.fetch(
            """
            SELECT id, passed, outcomes, attempted_at, completed_at
            FROM academy_assessment_attempts
            WHERE operator_id = $1 AND lesson_id = $2
            ORDER BY completed_at DESC
            LIMIT 10
            """,
            (operator.get("id") or operator["operator_id"]),
            lesson["id"],
        )
        attempt_views = []
        for row in attempts:
            item = dict(row)
            item["passed"] = bool(item["passed"])
            item["outcomes"] = self._parse_json_list(item.get("outcomes"))
            attempt_views.append(item)
        return {
            "content": {
                "scenario": cfg.get("scenario") or "",
                "outcomes": outcomes,
                "required_outcomes": len(outcomes),
                "configured": bool((cfg.get("scenario") or "").strip() and outcomes),
                "attempts_count": int(attempt_count or 0),
                "attempts": attempt_views,
                "sandbox": snapshot,
            },
            "instructional": instructional,
        }

    async def _load_quiz_questions(
        self, lesson_id: str, *, include_correct: bool
    ) -> list[dict]:
        question_rows = await self.db.fetch(
            """
            SELECT id, question_type, prompt, explanation, display_order, points
            FROM academy_quiz_questions
            WHERE lesson_id = $1
            ORDER BY display_order ASC, created_at ASC
            """,
            lesson_id,
        )
        if not question_rows:
            return []
        qids = [row["id"] for row in question_rows]
        option_rows = await self.db.fetch(
            """
            SELECT id, question_id, label, is_correct, display_order
            FROM academy_quiz_options
            WHERE question_id = ANY($1::TEXT[])
            ORDER BY display_order ASC, created_at ASC
            """,
            qids,
        )
        options_by_q: dict[str, list[dict]] = {qid: [] for qid in qids}
        for row in option_rows:
            opt = {
                "id": row["id"],
                "label": row["label"],
                "display_order": int(row.get("display_order") or 0),
            }
            if include_correct:
                opt["is_correct"] = bool(row.get("is_correct"))
            options_by_q.setdefault(row["question_id"], []).append(opt)

        result = []
        for row in question_rows:
            item = {
                "id": row["id"],
                "question_type": row["question_type"],
                "prompt": row["prompt"],
                "points": int(row.get("points") or 1),
                "display_order": int(row.get("display_order") or 0),
                "options": options_by_q.get(row["id"], []),
            }
            if include_correct:
                item["explanation"] = row.get("explanation") or ""
            result.append(item)
        return result

    async def _ordered_lesson_nav(
        self, ctx: dict
    ) -> tuple[Optional[dict], Optional[dict]]:
        curriculum = ctx["curriculum"]
        lesson_id = ctx["lesson"]["id"]
        if ctx["is_admin"]:
            ordered = list(curriculum)
        else:
            ordered = [
                lesson
                for lesson in curriculum
                if self._lesson_published(ctx["program"], lesson)
            ]
        ordered = sorted(
            ordered,
            key=lambda l: (
                int(l.get("unit_order") or 0),
                _REQUIREMENT_RANK.get(l.get("requirement_type") or "qualification", 9),
                int(l.get("display_order") or 0),
                l.get("created_at") or "",
            ),
        )
        index = next(
            (i for i, lesson in enumerate(ordered) if lesson["id"] == lesson_id),
            None,
        )
        if index is None:
            return None, None
        previous = ordered[index - 1] if index > 0 else None
        following = ordered[index + 1] if index + 1 < len(ordered) else None
        to_ref = lambda lesson: {  # noqa: E731
            "id": lesson["id"],
            "title": lesson["title"],
            "lesson_type": lesson.get("lesson_type"),
        }
        return (
            to_ref(previous) if previous else None,
            to_ref(following) if following else None,
        )

    async def get_lesson_detail(
        self,
        operator: dict,
        lesson_id: str,
        *,
        role: str,
        restricted: bool,
    ) -> dict:
        ctx = await self._resolve_lesson_context(
            operator, lesson_id, role=role, restricted=restricted
        )
        lesson = ctx["lesson"]
        content_payload = await self._build_lesson_content(ctx)
        previous, following = await self._ordered_lesson_nav(ctx)
        progress = ctx["progress"]
        built_lesson = ctx.get("built_lesson") or {}
        underlying = lesson.get("requirement_type") or "qualification"
        effective = built_lesson.get("effective_requirement_type") or underlying
        if ctx["is_completed"]:
            progress_status = "completed"
        elif progress.get("status") == "in_progress":
            progress_status = "in_progress"
        else:
            progress_status = "not_started"
        if ctx["is_admin"] and not progress.get("status") and not ctx["is_completed"]:
            progress_status = "not_started"
        status_state = await self._compute_status(
            ctx["operator"], persist=False
        )
        enrichment = {}
        if "content" in content_payload:
            enrichment["content"] = content_payload["content"]
        if "instructional" in content_payload:
            enrichment["instructional"] = content_payload["instructional"]
        return {
            "id": lesson["id"],
            "title": lesson["title"],
            "description": lesson.get("description") or "",
            "lesson_type": lesson.get("lesson_type") or "text",
            "display_order": int(lesson.get("display_order") or 0),
            "requirement_type": underlying,
            "requirement_type_label": REQUIREMENT_TYPE_LABELS.get(
                underlying, underlying.title()
            ),
            "effective_requirement_type": effective,
            "effective_requirement_type_label": REQUIREMENT_TYPE_LABELS.get(
                effective, effective.title()
            ),
            "qualification_retained": bool(built_lesson.get("qualification_retained")),
            "assignment_id": built_lesson.get("assignment_id"),
            "deadline_mode": built_lesson.get("deadline_mode"),
            "deadline_at": built_lesson.get("deadline_at"),
            "is_overdue": bool(built_lesson.get("is_overdue")),
            "training_state": built_lesson.get("training_state")
            or ("completed" if ctx["is_completed"] else progress_status),
            "estimated_minutes": lesson.get("estimated_minutes"),
            "completion_requirement": lesson.get("completion_requirement"),
            "passing_score": lesson.get("passing_score"),
            "prerequisite_lesson_id": lesson.get("prerequisite_lesson_id"),
            "unit": ctx["unit"],
            "program": ctx["program"],
            "is_published": bool(lesson.get("is_published")),
            "preview": bool(ctx["is_admin"]),
            "read_only_preview": False,
            "is_locked": bool(ctx["is_locked"]),
            "lock_reason": ctx["lock_reason"],
            "is_available": not ctx["is_locked"] or ctx["is_completed"],
            "is_completed": bool(ctx["is_completed"]),
            "in_progress": progress_status == "in_progress",
            "completion": {
                "status": progress_status,
                "completed_at": progress.get("completed_at"),
                "completion_method": progress.get("completion_method"),
                "score_percent": progress.get("score_percent"),
            },
            "previous_lesson": previous,
            "next_lesson": following,
            "training_status": self._public_status(status_state),
            **enrichment,
        }

    async def start_lesson(
        self,
        operator: dict,
        lesson_id: str,
        *,
        role: str,
        restricted: bool,
    ) -> dict:
        detail = await self.get_lesson_detail(
            operator, lesson_id, role=role, restricted=restricted
        )
        return {
            "lesson_id": lesson_id,
            "started": True,
            "completion": detail["completion"],
            "is_completed": detail["is_completed"],
        }

    async def _complete_lesson(
        self,
        operator: dict,
        ctx: dict,
        *,
        method: str,
        score_percent: Optional[int] = None,
    ) -> dict:
        lesson = ctx["lesson"]
        enrollment = ctx["enrollment"]
        cycle = ctx["cycle"]
        now = self._now()
        await self.db.execute(
            """
            INSERT INTO academy_lesson_progress (
                id, organization_id, operator_id, program_id, unit_id,
                lesson_id, enrollment_id, cycle, status, completion_method,
                score_percent, started_at, completed_at, updated_at
            )
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, 'completed', $9, $10, $11, $11, $11)
            ON CONFLICT (operator_id, lesson_id, cycle) DO UPDATE
            SET status = 'completed',
                completion_method = EXCLUDED.completion_method,
                score_percent = CASE
                    WHEN EXCLUDED.score_percent IS NOT NULL
                    THEN EXCLUDED.score_percent
                    ELSE academy_lesson_progress.score_percent
                END,
                enrollment_id = COALESCE(
                    academy_lesson_progress.enrollment_id, EXCLUDED.enrollment_id
                ),
                completed_at = COALESCE(
                    academy_lesson_progress.completed_at, EXCLUDED.completed_at
                ),
                updated_at = EXCLUDED.updated_at
            """,
            str(uuid.uuid4()),
            operator["organization_id"],
            (operator.get("id") or operator["operator_id"]),
            lesson["program_id"],
            lesson["unit_id"],
            lesson["id"],
            enrollment["id"] if enrollment else None,
            cycle,
            method,
            score_percent,
            now,
        )
        state = await self._compute_status(operator, persist=True)
        return self._public_status(state)

    async def complete_acknowledged_lesson(
        self,
        operator: dict,
        lesson_id: str,
        *,
        acknowledged: bool,
        role: str,
        restricted: bool,
    ) -> dict:
        ctx = await self._resolve_lesson_context(
            operator, lesson_id, role=role, restricted=restricted
        )
        lesson_type = ctx["lesson"].get("lesson_type")
        if lesson_type not in ("text", "video", "reading"):
            raise AcademyValidationError(
                "This lesson is completed through its required activity."
            )
        if not acknowledged:
            raise AcademyValidationError(
                "Acknowledge the lesson to mark it complete."
            )
        status = await self._complete_lesson(
            operator, ctx, method="acknowledge"
        )
        return {
            "lesson_id": lesson_id,
            "is_completed": True,
            "completed_at": self._now(),
            "training_status": status,
        }

    async def submit_quiz_attempt(
        self,
        operator: dict,
        lesson_id: str,
        answers: list[dict],
        *,
        role: str,
        restricted: bool,
    ) -> dict:
        ctx = await self._resolve_lesson_context(
            operator, lesson_id, role=role, restricted=restricted
        )
        lesson = ctx["lesson"]
        if lesson.get("lesson_type") != "quiz":
            raise AcademyValidationError("This lesson is not a quiz.")
        questions = await self._load_quiz_questions(
            lesson_id, include_correct=True
        )
        passing_score = int(
            lesson.get("passing_score")
            if lesson.get("passing_score") is not None
            else DEFAULT_PASSING_SCORE
        )
        grade = grade_quiz(questions, answers, passing_score)
        cycle = ctx["cycle"]
        prior_count = await self.db.fetchval(
            """
            SELECT COUNT(*) FROM academy_quiz_attempts
            WHERE operator_id = $1 AND lesson_id = $2 AND cycle = $3
            """,
            (operator.get("id") or operator["operator_id"]),
            lesson_id,
            cycle,
        )
        attempt_number = int(prior_count or 0) + 1
        attempt_id = str(uuid.uuid4())
        now = self._now()
        started_at = ctx["progress"].get("started_at") or now
        safe_answers = []
        for answer in answers:
            selected = answer.get("selected_option_ids") or []
            safe_answers.append(
                {
                    "question_id": str(answer.get("question_id") or ""),
                    "selected_option_ids": [str(opt) for opt in selected],
                }
            )
        await self.db.execute(
            """
            INSERT INTO academy_quiz_attempts (
                id, organization_id, operator_id, lesson_id, cycle,
                attempt_number, score_percent, passed, answers, feedback,
                started_at, completed_at
            )
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)
            """,
            attempt_id,
            operator["organization_id"],
            (operator.get("id") or operator["operator_id"]),
            lesson_id,
            cycle,
            attempt_number,
            grade["score_percent"],
            1 if grade["passed"] else 0,
            json.dumps(safe_answers),
            json.dumps(grade["feedback"]),
            started_at,
            now,
        )
        if grade["passed"]:
            training_status = await self._complete_lesson(
                operator, ctx, method="quiz", score_percent=grade["score_percent"]
            )
        else:
            await self._touch_lesson_started(
                (operator.get("id") or operator["operator_id"]),
                operator["organization_id"],
                lesson,
                ctx["enrollment"],
                cycle,
            )
            state = await self._compute_status(operator, persist=False)
            training_status = self._public_status(state)
        return {
            "attempt": {
                "id": attempt_id,
                "attempt_number": attempt_number,
                "score_percent": grade["score_percent"],
                "passed": grade["passed"],
                "passing_score": passing_score,
                "feedback": grade["feedback"],
                "completed_at": now,
            },
            "lesson_completed": grade["passed"],
            "training_status": training_status,
        }

    # ── Practical exercises / independent assessments ───────────────────

    async def _get_exercise_progress(
        self, operator_id: str, lesson_id: str, cycle: int
    ) -> Optional[dict]:
        row = await self.db.fetchrow(
            """
            SELECT id, current_step_index, completed, started_at, updated_at,
                   completed_at
            FROM academy_exercise_progress
            WHERE operator_id = $1 AND lesson_id = $2 AND cycle = $3
            """,
            operator_id,
            lesson_id,
            cycle,
        )
        return dict(row) if row else None

    async def _ensure_exercise_progress(
        self, operator: dict, lesson_id: str, cycle: int
    ) -> dict:
        now = self._now()
        await self.db.execute(
            """
            INSERT INTO academy_exercise_progress (
                id, organization_id, operator_id, lesson_id, cycle,
                current_step_index, completed, started_at, updated_at, completed_at
            )
            VALUES ($1, $2, $3, $4, $5, 0, 0, $6, $6, NULL)
            ON CONFLICT (operator_id, lesson_id, cycle) DO NOTHING
            """,
            str(uuid.uuid4()),
            operator["organization_id"],
            (operator.get("id") or operator["operator_id"]),
            lesson_id,
            cycle,
            now,
        )
        progress = await self._get_exercise_progress(
            (operator.get("id") or operator["operator_id"]), lesson_id, cycle
        )
        return progress or {
            "id": None,
            "current_step_index": 0,
            "completed": 0,
            "started_at": now,
            "updated_at": now,
            "completed_at": None,
        }

    async def _load_action_log(
        self,
        operator_id: str,
        sandbox_org: str,
        lesson_id: Optional[str],
        cycle: int,
    ) -> list[dict]:
        rows = await self.db.fetch(
            """
            SELECT id, lesson_id, cycle, action_key, payload, result, created_at
            FROM academy_action_log
            WHERE operator_id = $1 AND sandbox_organization_id = $2
              AND cycle = $3
              AND ($4::TEXT IS NULL OR lesson_id = $4)
            ORDER BY created_at ASC, id ASC
            """,
            operator_id,
            sandbox_org,
            cycle,
            lesson_id,
        )
        entries = []
        for row in rows:
            item = dict(row)
            item["payload"] = self._parse_json_object(item.get("payload"))
            item["result"] = self._parse_json_object(item.get("result"))
            entries.append(item)
        return entries

    async def _build_validation_context(
        self,
        operator_id: str,
        sandbox_org: str,
        state: dict,
        lesson_id: Optional[str],
        cycle: int,
    ) -> dict:
        snapshot = await get_sandbox_snapshot(
            self.db, operator_id, sandbox_org, state
        )
        action_log = await self._load_action_log(
            operator_id, sandbox_org, lesson_id, cycle
        )
        agents_by_key = {agent["key"]: agent for agent in snapshot["agents"]}
        lists_by_key = {item["key"]: item for item in snapshot["lists"]}
        return {
            "action_log": action_log,
            "state": state or {},
            "agents": agents_by_key,
            "lists": lists_by_key,
            "events": snapshot["events"],
            "snapshot": snapshot,
        }

    async def _resolve_sandbox_list(
        self, operator_id: str, sandbox_org: str, payload: dict
    ) -> tuple[str, dict]:
        list_key = payload.get("list_key")
        if not list_key and payload.get("list_id"):
            list_key = await self._list_key_for_sandbox_id(
                operator_id, sandbox_org, str(payload["list_id"])
            )
        if not list_key:
            raise AcademyValidationError("Select a training campaign list.")
        list_key = str(list_key)
        list_id = sandbox_list_id(operator_id, list_key)
        row = await self.db.fetchrow(
            """
            SELECT id, name, list_type
            FROM campaign_lists
            WHERE id = $1 AND organization_id = $2 AND deleted_at IS NULL
            """,
            list_id,
            sandbox_org,
        )
        if not row:
            raise AcademyValidationError("That training campaign list is not available.")
        return list_key, dict(row)

    async def _list_key_for_sandbox_id(
        self, operator_id: str, _sandbox_org: str, list_id: str
    ) -> Optional[str]:
        from db.training_seed import SANDBOX_LISTS

        for key, _name, _type in SANDBOX_LISTS:
            if sandbox_list_id(operator_id, key) == list_id:
                return key
        return None

    async def _resolve_sandbox_agent(
        self, operator_id: str, sandbox_org: str, payload: dict
    ) -> tuple[str, dict]:
        agent_key = payload.get("agent_key")
        if not agent_key and payload.get("agent_id"):
            from db.training_seed import SANDBOX_AGENTS

            for fixture in SANDBOX_AGENTS:
                if sandbox_agent_id(operator_id, fixture["key"]) == str(payload["agent_id"]):
                    agent_key = fixture["key"]
                    break
        if not agent_key:
            raise AcademyValidationError("Select a training agent first.")
        agent_key = str(agent_key)
        agent_id = sandbox_agent_id(operator_id, agent_key)
        row = await self.db.fetchrow(
            """
            SELECT id, full_name, phone, email, email_status, description,
                   connection_status, list_id
            FROM agents
            WHERE id = $1 AND organization_id = $2 AND deleted_at IS NULL
            """,
            agent_id,
            sandbox_org,
        )
        if not row:
            raise AcademyValidationError("That training agent is not available.")
        return agent_key, dict(row)

    async def _apply_sandbox_action(
        self,
        operator: dict,
        *,
        sandbox_org: str,
        action_key: str,
        payload: dict,
        lesson_id: Optional[str],
        cycle: int,
        state: dict,
    ) -> dict:
        organization_id = operator["organization_id"]
        operator_id = (operator.get("id") or operator["operator_id"])
        if action_key not in SUPPORTED_ACTIONS:
            raise AcademyValidationError(f"Unsupported training action '{action_key}'.")
        if not isinstance(payload, dict):
            raise AcademyValidationError("Action payload must be an object.")
        now = self._now()
        payload = dict(payload)
        result: dict = {}

        if action_key == "select_agent_list":
            list_key, list_row = await self._resolve_sandbox_list(
                operator_id, sandbox_org, payload
            )
            if (list_row.get("list_type") or "") != "AGENT":
                raise AcademyValidationError(
                    "Select an agent campaign list for this workflow."
                )
            state["selected_list_key"] = list_key
            state["selected_agent_key"] = None
            state["current_agent_key"] = None
            payload["list_key"] = list_key
            result = {"list_key": list_key, "list_id": list_row["id"]}

        elif action_key == "select_agent":
            agent_key, agent_row = await self._resolve_sandbox_agent(
                operator_id, sandbox_org, payload
            )
            selected_list_key = state.get("selected_list_key")
            if selected_list_key and agent_row.get("list_id") != sandbox_list_id(
                operator_id, selected_list_key
            ):
                raise AcademyValidationError(
                    "That agent is not in the selected campaign list."
                )
            state["selected_agent_key"] = agent_key
            state["current_agent_key"] = agent_key
            payload["agent_key"] = agent_key
            result = {"agent_key": agent_key, "agent_id": agent_row["id"]}

        elif action_key == "save_agent_email":
            agent_key, agent_row = await self._resolve_sandbox_agent(
                operator_id, sandbox_org, payload
            )
            raw_email = str(payload.get("email") or "").strip().lower()
            if not raw_email or not _EMAIL_RE.match(raw_email):
                raise AcademyValidationError("Enter a valid email address.")
            if raw_email.endswith("@scraped.com"):
                raise AcademyValidationError("Use a real email address, not a placeholder.")
            await self.db.execute(
                """
                UPDATE agents
                SET email = $2, email_status = 'unverified', updated_at = $3
                WHERE id = $1 AND organization_id = $4 AND deleted_at IS NULL
                """,
                agent_row["id"],
                raw_email,
                now,
                sandbox_org,
            )
            payload["agent_key"] = agent_key
            payload["email"] = raw_email
            result = {"agent_key": agent_key, "email": raw_email}

        elif action_key == "save_agent_notes":
            agent_key, agent_row = await self._resolve_sandbox_agent(
                operator_id, sandbox_org, payload
            )
            notes = str(payload.get("notes") or "").strip()
            if not notes:
                raise AcademyValidationError("Enter call notes before saving.")
            await self.db.execute(
                """
                UPDATE agents
                SET description = $2, notes_updated_at = $3,
                    notes_updated_by_operator_id = $4, updated_at = $3
                WHERE id = $1 AND organization_id = $5 AND deleted_at IS NULL
                """,
                agent_row["id"],
                notes,
                now,
                operator_id,
                sandbox_org,
            )
            payload["agent_key"] = agent_key
            payload["notes"] = notes
            result = {"agent_key": agent_key, "notes": notes}

        elif action_key == "schedule_agent_followup":
            agent_key, agent_row = await self._resolve_sandbox_agent(
                operator_id, sandbox_org, payload
            )
            raw_follow_up = str(payload.get("follow_up_at") or "").strip()
            if not raw_follow_up:
                raise AcademyValidationError("Choose a follow-up date and time.")
            try:
                normalized_follow_up = raw_follow_up.replace("Z", "+00:00")
                parsed = datetime.fromisoformat(normalized_follow_up)
                if parsed.tzinfo is None:
                    parsed = parsed.replace(tzinfo=timezone.utc)
                follow_up_at = parsed.astimezone(timezone.utc).isoformat()
            except ValueError:
                raise AcademyValidationError("Enter a valid follow-up date and time.")
            notes = str(
                payload.get("notes")
                or agent_row.get("description")
                or "Training follow-up scheduled."
            ).strip()
            event_id = str(uuid.uuid4())
            nurture_list_id = sandbox_list_id(
                operator_id, SANDBOX_AGENT_NURTURE_LIST_KEY
            )
            await self.db.execute(
                """
                INSERT INTO events (
                    id, lead_id, agent_id, buyer_id, event_time, outcome_notes,
                    status, operator_id, created_at, updated_at, organization_id,
                    assigned_operator_id, assigned_by_operator_id, assigned_at
                )
                VALUES ($1, NULL, $2, NULL, $3, $4, 'Pending', $5, $6, $6, $7,
                        $8, $8, $6)
                """,
                event_id,
                agent_row["id"],
                follow_up_at,
                notes,
                operator.get("username") or operator_id,
                now,
                sandbox_org,
                operator_id,
            )
            await self.db.execute(
                """
                UPDATE agents
                SET list_id = $2, connection_status = 'Nurture',
                    last_contacted_at = $3, updated_at = $3
                WHERE id = $1 AND organization_id = $4 AND deleted_at IS NULL
                """,
                agent_row["id"],
                nurture_list_id,
                now,
                sandbox_org,
            )
            payload["agent_key"] = agent_key
            payload["follow_up_at"] = follow_up_at
            payload["list_key"] = SANDBOX_AGENT_NURTURE_LIST_KEY
            result = {
                "agent_key": agent_key,
                "event_id": event_id,
                "follow_up_at": follow_up_at,
                "list_key": SANDBOX_AGENT_NURTURE_LIST_KEY,
            }

        elif action_key == "advance_to_next_agent":
            agent_key, agent_row = await self._resolve_sandbox_agent(
                operator_id, sandbox_org, payload
            )
            current_list_key = state.get("selected_list_key")
            next_row = None
            if current_list_key:
                next_row = await self.db.fetchrow(
                    """
                    SELECT id, full_name
                    FROM agents
                    WHERE organization_id = $1 AND list_id = $2
                      AND id <> $3 AND deleted_at IS NULL
                    ORDER BY created_at ASC, full_name ASC
                    LIMIT 1
                    """,
                    sandbox_org,
                    sandbox_list_id(operator_id, current_list_key),
                    agent_row["id"],
                )
            if next_row is None:
                next_row = await self.db.fetchrow(
                    """
                    SELECT id, full_name
                    FROM agents
                    WHERE organization_id = $1 AND id <> $2 AND deleted_at IS NULL
                    ORDER BY created_at ASC, full_name ASC
                    LIMIT 1
                    """,
                    sandbox_org,
                    agent_row["id"],
                )
            from db.training_seed import SANDBOX_AGENTS

            next_key = None
            if next_row:
                for fixture in SANDBOX_AGENTS:
                    if sandbox_agent_id(operator_id, fixture["key"]) == next_row["id"]:
                        next_key = fixture["key"]
                        break
            state["current_agent_key"] = next_key
            state["selected_agent_key"] = next_key
            payload["agent_key"] = agent_key
            result = {"next_agent_key": next_key}

        await update_environment_state(self.db, operator_id, state)
        log_id = str(uuid.uuid4())
        await self.db.execute(
            """
            INSERT INTO academy_action_log (
                id, organization_id, operator_id, sandbox_organization_id,
                lesson_id, cycle, action_key, payload, result, created_at
            )
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
            """,
            log_id,
            organization_id,
            operator_id,
            sandbox_org,
            lesson_id,
            cycle,
            action_key,
            json.dumps(payload),
            json.dumps(result),
            now,
        )
        return {"id": log_id, "action_key": action_key, "payload": payload, "result": result}

    async def _build_practical_workspace(
        self, operator: dict, ctx: dict
    ) -> dict:
        lesson = ctx["lesson"]
        organization_id = operator["organization_id"]
        lesson_type = lesson.get("lesson_type")
        cfg = self._parse_json_object(lesson.get("content") or "")
        env = await ensure_training_environment(
            self.db, (operator.get("id") or operator["operator_id"]), organization_id
        )
        snapshot = await get_sandbox_snapshot(
            self.db, (operator.get("id") or operator["operator_id"]), env["sandbox_organization_id"], env.get("state") or {}
        )
        cycle = ctx["cycle"]
        workspace: dict = {
            "lesson_id": lesson["id"],
            "lesson_type": lesson_type,
            "title": lesson["title"],
            "program": ctx["program"],
            "unit": ctx["unit"],
            "is_completed": bool(ctx["is_completed"]),
            "completion": {
                "status": "completed"
                if ctx["is_completed"]
                else ("in_progress" if ctx["progress"].get("status") == "in_progress" else "not_started"),
                "completed_at": ctx["progress"].get("completed_at"),
                "score_percent": ctx["progress"].get("score_percent"),
            },
            "sandbox": snapshot,
            "training_status": self._public_status(
                await self._compute_status(operator, persist=False)
            ),
        }
        if lesson_type == "exercise":
            progress = await self._get_exercise_progress(
                (operator.get("id") or operator["operator_id"]), lesson["id"], cycle
            )
            raw_steps = cfg.get("steps") if isinstance(cfg.get("steps"), list) else []
            steps = []
            for idx, step in enumerate(raw_steps):
                if not isinstance(step, dict):
                    continue
                steps.append(
                    {
                        "index": idx,
                        "id": step.get("id"),
                        "instruction": step.get("instruction") or "",
                        "expected_actions": step.get("expected_actions") or [],
                        "highlight": step.get("highlight"),
                    }
                )
            current_index = int(progress["current_step_index"]) if progress else 0
            current_step = None
            if not progress or not progress.get("completed"):
                if current_index < len(steps):
                    current_step = steps[current_index]
            workspace.update(
                {
                    "scenario": cfg.get("scenario") or "",
                    "steps": steps,
                    "total_steps": len(steps),
                    "current_step_index": min(current_index, len(steps)),
                    "current_step": current_step,
                    "steps_completed": min(current_index, len(steps)),
                    "completed": bool(progress["completed"]) if progress else False,
                    "started_at": progress.get("started_at") if progress else None,
                    "completed_at": progress.get("completed_at") if progress else None,
                    "configured": bool(steps),
                }
            )
        else:
            outcomes = []
            raw_outcomes = (
                cfg.get("required_outcomes")
                if isinstance(cfg.get("required_outcomes"), list)
                else []
            )
            for idx, outcome in enumerate(raw_outcomes):
                if not isinstance(outcome, dict):
                    continue
                outcomes.append(
                    {
                        "id": outcome.get("id") or f"outcome_{idx + 1}",
                        "description": outcome.get("description") or "",
                    }
                )
            attempt_count = await self.db.fetchval(
                """
                SELECT COUNT(*) FROM academy_assessment_attempts
                WHERE operator_id = $1 AND lesson_id = $2
                """,
                (operator.get("id") or operator["operator_id"]),
                lesson["id"],
            )
            workspace.update(
                {
                    "scenario": cfg.get("scenario") or "",
                    "outcomes": outcomes,
                    "required_outcomes": len(outcomes),
                    "configured": bool((cfg.get("scenario") or "").strip() and outcomes),
                    "attempts_count": int(attempt_count or 0),
                }
            )
        return workspace

    async def get_practical_workspace(
        self,
        operator: dict,
        lesson_id: str,
        *,
        role: str,
        restricted: bool,
    ) -> dict:
        ctx = await self._resolve_lesson_context(
            operator, lesson_id, role=role, restricted=restricted
        )
        if ctx["lesson"].get("lesson_type") not in ("exercise", "assessment"):
            raise AcademyValidationError(
                "This lesson is not a practical exercise or assessment."
            )
        return await self._build_practical_workspace(operator, ctx)

    async def submit_practical_action(
        self,
        operator: dict,
        lesson_id: str,
        *,
        action_key: str,
        payload: dict,
        role: str,
        restricted: bool,
    ) -> dict:
        ctx = await self._resolve_lesson_context(
            operator, lesson_id, role=role, restricted=restricted
        )
        lesson = ctx["lesson"]
        lesson_type = lesson.get("lesson_type")
        if lesson_type not in ("exercise", "assessment"):
            raise AcademyValidationError(
                "This lesson is not a practical exercise or assessment."
            )
        cycle = ctx["cycle"]
        env = await ensure_training_environment(
            self.db, (operator.get("id") or operator["operator_id"]), operator["organization_id"]
        )
        state = env.get("state") or {}
        await self._apply_sandbox_action(
            operator,
            sandbox_org=env["sandbox_organization_id"],
            action_key=action_key,
            payload=payload,
            lesson_id=lesson_id,
            cycle=cycle,
            state=state,
        )

        if lesson_type == "assessment":
            workspace = await self._build_practical_workspace(operator, ctx)
            return {
                "workspace": workspace,
                "step_completed": False,
                "completed": bool(workspace.get("is_completed")),
                "feedback": (
                    "Action recorded. Complete the necessary outcomes and submit "
                    "the assessment when ready."
                ),
            }

        cfg = self._parse_json_object(lesson.get("content") or "")
        steps = cfg.get("steps") if isinstance(cfg.get("steps"), list) else []
        progress = await self._ensure_exercise_progress(
            operator, lesson_id, cycle
        )
        if bool(progress.get("completed")):
            workspace = await self._build_practical_workspace(operator, ctx)
            return {
                "workspace": workspace,
                "step_completed": False,
                "completed": True,
                "feedback": (
                    "Exercise already completed. You can reset the exercise to "
                    "practice again."
                ),
            }

        validation_context = await self._build_validation_context(
            (operator.get("id") or operator["operator_id"]),
            env["sandbox_organization_id"],
            state,
            lesson_id,
            cycle,
        )
        index = int(progress.get("current_step_index") or 0)
        advanced = False
        while index < len(steps):
            step = steps[index] if isinstance(steps[index], dict) else {}
            if evaluate_validation(step.get("validation"), validation_context):
                index += 1
                advanced = True
            else:
                break

        now = self._now()
        step_completed = advanced
        if advanced:
            completed = index >= len(steps)
            await self.db.execute(
                """
                UPDATE academy_exercise_progress
                SET current_step_index = $4,
                    completed = $5,
                    completed_at = $6,
                    updated_at = $7
                WHERE operator_id = $1 AND lesson_id = $2 AND cycle = $3
                """,
                (operator.get("id") or operator["operator_id"]),
                lesson_id,
                cycle,
                index,
                1 if completed else 0,
                now if completed else None,
                now,
            )
            if completed:
                await self._complete_lesson(
                    operator, ctx, method="exercise"
                )
                ctx = await self._resolve_lesson_context(
                    operator,
                    lesson_id,
                    role=role,
                    restricted=restricted,
                    require_unlocked=False,
                )
                feedback = "Exercise complete. All guided steps were completed successfully."
            elif index < len(steps):
                next_step = steps[index] if isinstance(steps[index], dict) else {}
                feedback = (
                    "Step complete. Next: "
                    + str(next_step.get("instruction") or "")
                )
            else:
                feedback = "Step complete."
        else:
            completed = False
            await self.db.execute(
                """
                UPDATE academy_exercise_progress
                SET updated_at = $4
                WHERE operator_id = $1 AND lesson_id = $2 AND cycle = $3
                """,
                (operator.get("id") or operator["operator_id"]),
                lesson_id,
                cycle,
                now,
            )
            current = steps[index] if index < len(steps) and isinstance(steps[index], dict) else {}
            feedback = str(
                current.get("feedback")
                or "That action did not complete the current step. Review the instruction and try again."
            )

        workspace = await self._build_practical_workspace(operator, ctx)
        return {
            "workspace": workspace,
            "step_completed": step_completed,
            "completed": completed,
            "feedback": feedback,
        }

    async def reset_practical_workspace(
        self,
        operator: dict,
        lesson_id: str,
        *,
        role: str,
        restricted: bool,
    ) -> dict:
        ctx = await self._resolve_lesson_context(
            operator, lesson_id, role=role, restricted=restricted
        )
        if ctx["lesson"].get("lesson_type") not in ("exercise", "assessment"):
            raise AcademyValidationError(
                "This lesson is not a practical exercise or assessment."
            )
        await reset_training_environment(
            self.db, (operator.get("id") or operator["operator_id"]), operator["organization_id"]
        )
        now = self._now()
        if ctx["lesson"].get("lesson_type") == "exercise":
            await self.db.execute(
                """
                INSERT INTO academy_exercise_progress (
                    id, organization_id, operator_id, lesson_id, cycle,
                    current_step_index, completed, started_at, updated_at, completed_at
                )
                VALUES ($1, $2, $3, $4, $5, 0, 0, $6, $6, NULL)
                ON CONFLICT (operator_id, lesson_id, cycle) DO UPDATE
                SET current_step_index = 0, completed = 0,
                    started_at = EXCLUDED.started_at, updated_at = EXCLUDED.updated_at,
                    completed_at = NULL
                """,
                str(uuid.uuid4()),
                operator["organization_id"],
                (operator.get("id") or operator["operator_id"]),
                lesson_id,
                ctx["cycle"],
                now,
            )
        workspace = await self._build_practical_workspace(operator, ctx)
        return {
            "workspace": workspace,
            "reset": True,
            "feedback": "Training workspace reset to its original dummy data.",
        }

    async def submit_assessment(
        self,
        operator: dict,
        lesson_id: str,
        *,
        role: str,
        restricted: bool,
    ) -> dict:
        ctx = await self._resolve_lesson_context(
            operator, lesson_id, role=role, restricted=restricted
        )
        lesson = ctx["lesson"]
        if lesson.get("lesson_type") != "assessment":
            raise AcademyValidationError("This lesson is not an independent assessment.")
        cycle = ctx["cycle"]
        env = await ensure_training_environment(
            self.db, (operator.get("id") or operator["operator_id"]), operator["organization_id"]
        )
        state = env.get("state") or {}
        validation_context = await self._build_validation_context(
            (operator.get("id") or operator["operator_id"]),
            env["sandbox_organization_id"],
            state,
            lesson_id,
            cycle,
        )
        cfg = self._parse_json_object(lesson.get("content") or "")
        raw_outcomes = (
            cfg.get("required_outcomes")
            if isinstance(cfg.get("required_outcomes"), list)
            else []
        )
        results = []
        for idx, outcome in enumerate(raw_outcomes):
            if not isinstance(outcome, dict):
                continue
            outcome_id = str(outcome.get("id") or f"outcome_{idx + 1}")
            validation = outcome.get("validation")
            passed_outcome = bool(validation) and evaluate_validation(
                validation, validation_context
            )
            results.append(
                {
                    "id": outcome_id,
                    "description": outcome.get("description") or "",
                    "passed": passed_outcome,
                }
            )
        passed = bool(results) and all(item["passed"] for item in results)
        now = self._now()
        attempt_id = str(uuid.uuid4())
        await self.db.execute(
            """
            INSERT INTO academy_assessment_attempts (
                id, organization_id, operator_id, lesson_id, cycle, passed,
                outcomes, actions_snapshot, attempted_at, completed_at
            )
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $9)
            """,
            attempt_id,
            operator["organization_id"],
            (operator.get("id") or operator["operator_id"]),
            lesson_id,
            cycle,
            1 if passed else 0,
            json.dumps(results),
            json.dumps(validation_context["action_log"]),
            now,
        )
        if passed:
            training_status = await self._complete_lesson(
                operator, ctx, method="assessment", score_percent=100
            )
            feedback = "Assessment passed. All required outcomes were completed."
        else:
            state_summary = await self._compute_status(operator, persist=False)
            training_status = self._public_status(state_summary)
            if not results:
                feedback = (
                    "This assessment has no configured outcomes yet. "
                    "Contact your administrator."
                )
            else:
                missing = [r["description"] for r in results if not r["passed"]]
                feedback = (
                    "Assessment not yet passed. Complete the remaining outcomes: "
                    + "; ".join(missing)
                )
        return {
            "attempt_id": attempt_id,
            "passed": passed,
            "outcomes": results,
            "feedback": feedback,
            "completed_at": now,
            "training_status": training_status,
        }

    # ── Academy administration ───────────────────────────────────────────

    # ── Flexible lesson content (instructional material + completion activity) ──
    #
    # Phase 2 composition model: every lesson owns an "instructional" view
    # (formatted Markdown, embedded/referenced videos, external documentation
    # references) alongside its completion activity (which stays driven by
    # lesson_type / completion_requirement). The composition is stored inside
    # the existing `content` JSON column — no schema change — while legacy
    # records (plain Markdown text, video_url/reading config dicts) keep
    # rendering identically through the extraction below.

    @staticmethod
    def _is_safe_http_url(value: Any) -> bool:
        if not isinstance(value, str):
            return False
        raw = value.strip()
        if not raw or len(raw) > 2048:
            return False
        try:
            parsed = urlparse(raw)
        except ValueError:
            return False
        return parsed.scheme in ("http", "https") and bool(parsed.netloc)

    @classmethod
    def _parse_text_envelope(cls, raw: Any) -> tuple[bool, dict]:
        """Return (is_envelope, parsed) for text lesson content.

        A text lesson authored before Phase 2 is a plain Markdown string. A
        Phase 2 text lesson that carries videos/documents is stored as a JSON
        envelope object with at least one of the instructional keys.
        """
        if isinstance(raw, dict):
            return any(key in raw for key in ("markdown", "videos", "documents")), raw
        if not isinstance(raw, str):
            return False, {}
        stripped = raw.strip()
        if not stripped.startswith("{"):
            return False, {}
        parsed = cls._safe_json_dict(stripped)
        if not parsed:
            return False, {}
        if any(key in parsed for key in ("markdown", "videos", "documents")):
            return True, parsed
        return False, {}

    @classmethod
    def _extract_instructional(cls, lesson_type: str, raw_content: Any) -> dict:
        """Normalize any lesson record into instructional material blocks.

        Never raises and never exposes unsafe URLs: stored records from legacy
        phases or manual DB edits degrade gracefully rather than breaking the
        student lesson view.
        """
        cfg: dict
        markdown = ""
        if lesson_type == "text":
            is_envelope, parsed = cls._parse_text_envelope(raw_content)
            if is_envelope:
                cfg = parsed
                markdown = parsed.get("markdown") if isinstance(parsed.get("markdown"), str) else ""
            else:
                cfg = {}
                markdown = raw_content if isinstance(raw_content, str) else ""
        else:
            if isinstance(raw_content, dict):
                cfg = raw_content
            elif isinstance(raw_content, str):
                cfg = cls._safe_json_dict(raw_content)
            else:
                cfg = {}
            markdown = cfg.get("markdown") if isinstance(cfg.get("markdown"), str) else ""
            if lesson_type == "video" and not markdown and isinstance(cfg.get("supporting_text"), str):
                markdown = cfg["supporting_text"]

        videos: list[dict] = []
        seen_video_urls: set[str] = set()
        if lesson_type == "video":
            legacy_url = cfg.get("video_url")
            if isinstance(legacy_url, str) and legacy_url.strip():
                url = legacy_url.strip()
                if cls._is_safe_http_url(url):
                    videos.append(
                        {
                            "title": str(cfg.get("title") or "").strip(),
                            "url": url,
                        }
                    )
                    seen_video_urls.add(url)
        raw_videos = cfg.get("videos")
        if isinstance(raw_videos, list):
            for item in raw_videos:
                if not isinstance(item, dict):
                    continue
                url = item.get("url")
                if not isinstance(url, str):
                    continue
                url = url.strip()
                if not url or url in seen_video_urls or not cls._is_safe_http_url(url):
                    continue
                videos.append(
                    {
                        "title": str(item.get("title") or "").strip(),
                        "url": url,
                    }
                )
                seen_video_urls.add(url)

        documents: list[dict] = []
        seen_document_urls: set[str] = set()
        if lesson_type == "reading":
            legacy_url = cfg.get("document_url")
            if isinstance(legacy_url, str) and legacy_url.strip():
                url = legacy_url.strip()
                if cls._is_safe_http_url(url):
                    documents.append(
                        {
                            "title": str(cfg.get("document_title") or "").strip(),
                            "url": url,
                            "instruction": str(cfg.get("instructions") or "").strip(),
                        }
                    )
                    seen_document_urls.add(url)
        raw_documents = cfg.get("documents")
        if isinstance(raw_documents, list):
            for item in raw_documents:
                if not isinstance(item, dict):
                    continue
                url = item.get("url")
                if not isinstance(url, str):
                    continue
                url = url.strip()
                if not url or url in seen_document_urls or not cls._is_safe_http_url(url):
                    continue
                documents.append(
                    {
                        "title": str(item.get("title") or "").strip(),
                        "url": url,
                        "instruction": str(item.get("instruction") or "").strip(),
                    }
                )
                seen_document_urls.add(url)

        return {
            "markdown": markdown,
            "videos": videos,
            "documents": documents,
        }

    @classmethod
    def _validate_instructional_content(cls, lesson_type: str, content: Any) -> None:
        if isinstance(content, dict):
            cfg = content
        elif isinstance(content, str) and content.strip().startswith("{"):
            cfg = cls._safe_json_dict(content)
        else:
            cfg = {}
        if lesson_type == "text" and not cfg:
            # Plain Markdown text lesson (legacy + simple new lessons).
            if content is not None and not isinstance(content, str):
                raise AcademyValidationError("Text lesson content must be a Markdown string.")
            if isinstance(content, str) and len(content) > 100000:
                raise AcademyValidationError("Lesson content is too long.")
            return

        if lesson_type == "video" and cfg.get("video_url"):
            if not cls._is_safe_http_url(cfg.get("video_url")):
                raise AcademyValidationError("Video URL must be a valid http(s) URL.")
        if lesson_type == "reading" and cfg.get("document_url"):
            if not cls._is_safe_http_url(cfg.get("document_url")):
                raise AcademyValidationError("Document URL must be a valid http(s) URL.")

        markdown = cfg.get("markdown")
        if markdown is not None:
            if not isinstance(markdown, str):
                raise AcademyValidationError("Instructional text must be a string.")
            if len(markdown) > 100000:
                raise AcademyValidationError("Instructional text is too long.")

        for field, label in (("videos", "Video"), ("documents", "Documentation reference")):
            items = cfg.get(field)
            if items is None:
                continue
            if not isinstance(items, list):
                raise AcademyValidationError(f"{label} entries must be a list.")
            if len(items) > 25:
                raise AcademyValidationError(f"At most 25 {label.lower()} entries are allowed.")
            for index, item in enumerate(items, start=1):
                if not isinstance(item, dict):
                    raise AcademyValidationError(f"{label} {index} is invalid.")
                url = item.get("url")
                if not isinstance(url, str) or not cls._is_safe_http_url(url):
                    raise AcademyValidationError(
                        f"{label} {index} requires a valid http(s) URL."
                    )
                title = item.get("title")
                if title is not None and (not isinstance(title, str) or len(title) > 300):
                    raise AcademyValidationError(f"{label} {index} title is invalid.")
                if field == "documents":
                    instruction = item.get("instruction")
                    if instruction is not None and (
                        not isinstance(instruction, str) or len(instruction) > 2000
                    ):
                        raise AcademyValidationError(
                            f"{label} {index} instruction is invalid."
                        )

    @staticmethod
    def _normalize_lesson_content(lesson_type: str, content: Any) -> str:
        if content is None:
            return ""
        if lesson_type == "text":
            return content if isinstance(content, str) else json.dumps(content)
        if isinstance(content, str):
            stripped = content.strip()
            if not stripped:
                return json.dumps({})
            try:
                parsed = json.loads(stripped)
                return json.dumps(parsed)
            except (TypeError, ValueError):
                return json.dumps({"instructions": content})
        return json.dumps(content)

    @staticmethod
    def _expose_lesson_content(lesson_type: str, raw: Any) -> Any:
        if raw is None:
            raw = ""
        if lesson_type == "text":
            is_envelope, parsed = AcademyService._parse_text_envelope(raw)
            if is_envelope:
                return parsed
            return raw if isinstance(raw, str) else json.dumps(raw)
        if isinstance(raw, dict):
            return raw
        try:
            parsed = json.loads(raw)
            if isinstance(parsed, dict):
                return parsed
            return {}
        except (TypeError, ValueError):
            if isinstance(raw, str) and raw.strip():
                return {"instructions": raw}
            return {}

    @staticmethod
    def _validate_structured_content(lesson_type: str, content: Any) -> None:
        AcademyService._validate_instructional_content(lesson_type, content)
        if lesson_type == "exercise":
            cfg = (
                content
                if isinstance(content, dict)
                else AcademyService._safe_json_dict(content)
            )
            if cfg.get("steps"):
                errors = validate_exercise_config(cfg)
                if errors:
                    raise AcademyValidationError(" ".join(errors))
        elif lesson_type == "assessment":
            cfg = (
                content
                if isinstance(content, dict)
                else AcademyService._safe_json_dict(content)
            )
            if cfg.get("scenario") or cfg.get("required_outcomes"):
                errors = validate_assessment_config(cfg)
                if errors:
                    raise AcademyValidationError(" ".join(errors))

    @staticmethod
    def _safe_json_dict(raw: Any) -> dict:
        if isinstance(raw, dict):
            return raw
        if not raw:
            return {}
        try:
            parsed = json.loads(raw)
            return parsed if isinstance(parsed, dict) else {}
        except (TypeError, ValueError):
            return {}

    async def admin_list_programs(
        self, organization_id: str, *, include_archived: bool = True
    ) -> list[dict]:
        await self._ensure_curriculum(organization_id)
        program_rows = await self.db.fetch(
            """
            SELECT p.id, p.title, p.description, p.display_order,
                   p.is_published, p.is_archived, p.is_ready_for_qualification,
                   p.created_at, p.updated_at
            FROM academy_programs p
            WHERE p.organization_id = $1 AND p.deleted_at IS NULL
              AND ($2::BOOLEAN OR p.is_archived = 0)
            ORDER BY p.display_order ASC, p.created_at ASC
            """,
            organization_id,
            include_archived,
        )
        if not program_rows:
            return []
        program_ids = [row["id"] for row in program_rows]
        unit_rows = await self.db.fetch(
            """
            SELECT id, program_id, title, description, display_order,
                   completion_requirement, is_published, is_archived,
                   created_at, updated_at
            FROM academy_units
            WHERE organization_id = $1 AND program_id = ANY($2::TEXT[])
              AND deleted_at IS NULL
            ORDER BY display_order ASC, created_at ASC
            """,
            organization_id,
            program_ids,
        )
        lesson_rows = await self.db.fetch(
            """
            SELECT id, program_id, unit_id, title, description, display_order,
                   lesson_type, content, completion_requirement, passing_score,
                   prerequisite_lesson_id, requirement_type, is_published,
                   deadline_mode, deadline_date, deadline_days,
                   assign_to_future_enrollees,
                   is_archived, estimated_minutes, created_at, updated_at
            FROM academy_lessons
            WHERE organization_id = $1 AND program_id = ANY($2::TEXT[])
              AND deleted_at IS NULL
            ORDER BY display_order ASC, created_at ASC
            """,
            organization_id,
            program_ids,
        )
        lesson_ids = [row["id"] for row in lesson_rows]
        question_rows = []
        option_rows = []
        if lesson_ids:
            question_rows = await self.db.fetch(
                """
                SELECT id, lesson_id, question_type, prompt, explanation,
                       display_order, points
                FROM academy_quiz_questions
                WHERE lesson_id = ANY($1::TEXT[])
                ORDER BY display_order ASC, created_at ASC
                """,
                lesson_ids,
            )
            qids = [row["id"] for row in question_rows]
            if qids:
                option_rows = await self.db.fetch(
                    """
                    SELECT id, question_id, label, is_correct, display_order
                    FROM academy_quiz_options
                    WHERE question_id = ANY($1::TEXT[])
                    ORDER BY display_order ASC, created_at ASC
                    """,
                    qids,
                )

        options_by_q: dict[str, list[dict]] = {}
        for row in option_rows:
            item = dict(row)
            item["is_correct"] = bool(item.get("is_correct"))
            options_by_q.setdefault(item["question_id"], []).append(item)
        questions_by_lesson: dict[str, list[dict]] = {}
        for row in question_rows:
            item = dict(row)
            item["points"] = int(item.get("points") or 1)
            item["display_order"] = int(item.get("display_order") or 0)
            item["options"] = options_by_q.get(item["id"], [])
            questions_by_lesson.setdefault(item["lesson_id"], []).append(item)

        lessons_by_unit: dict[str, list[dict]] = {}
        for row in lesson_rows:
            lesson = self._serialize_admin_lesson(
                dict(row), questions_by_lesson.get(row["id"], [])
            )
            lessons_by_unit.setdefault(lesson["unit_id"], []).append(lesson)

        units_by_program: dict[str, list[dict]] = {}
        for row in unit_rows:
            unit = dict(row)
            unit["is_published"] = bool(unit.get("is_published"))
            unit["is_archived"] = bool(unit.get("is_archived"))
            unit["display_order"] = int(unit.get("display_order") or 0)
            unit["lessons"] = lessons_by_unit.get(unit["id"], [])
            units_by_program.setdefault(unit["program_id"], []).append(unit)

        result = []
        for row in program_rows:
            program = dict(row)
            program["is_published"] = bool(program.get("is_published"))
            program["is_archived"] = bool(program.get("is_archived"))
            program["is_ready_for_qualification"] = bool(
                program.get("is_ready_for_qualification")
            )
            program["display_order"] = int(program.get("display_order") or 0)
            program["units"] = units_by_program.get(program["id"], [])
            result.append(program)
        return result

    def _serialize_admin_lesson(
        self, lesson: dict, quiz_questions: list[dict]
    ) -> dict:
        lesson_type = lesson.get("lesson_type") or "text"
        serialized = {
            "id": lesson["id"],
            "program_id": lesson["program_id"],
            "unit_id": lesson["unit_id"],
            "title": lesson["title"],
            "description": lesson.get("description") or "",
            "display_order": int(lesson.get("display_order") or 0),
            "lesson_type": lesson_type,
            "content": self._expose_lesson_content(lesson_type, lesson.get("content")),
            "completion_requirement": lesson.get("completion_requirement"),
            "passing_score": lesson.get("passing_score"),
            "prerequisite_lesson_id": lesson.get("prerequisite_lesson_id"),
            "requirement_type": lesson.get("requirement_type") or "qualification",
            "requirement_type_label": REQUIREMENT_TYPE_LABELS.get(
                lesson.get("requirement_type") or "qualification",
                "Qualification",
            ),
            "deadline_mode": lesson.get("deadline_mode") or "none",
            "deadline_date": lesson.get("deadline_date"),
            "deadline_days": lesson.get("deadline_days"),
            "assign_to_future_enrollees": bool(
                lesson.get("assign_to_future_enrollees")
            ),
            "is_published": bool(lesson.get("is_published")),
            "is_archived": bool(lesson.get("is_archived")),
            "estimated_minutes": lesson.get("estimated_minutes"),
            "created_at": lesson.get("created_at"),
            "updated_at": lesson.get("updated_at"),
        }
        if lesson_type == "quiz":
            serialized["quiz_questions"] = quiz_questions
            serialized["passing_score"] = int(
                lesson.get("passing_score")
                if lesson.get("passing_score") is not None
                else DEFAULT_PASSING_SCORE
            )
        serialized["instructional"] = self._extract_instructional(
            lesson_type, lesson.get("content")
        )
        return serialized

    async def _admin_fetch_program(
        self, program_id: str, organization_id: str
    ) -> dict:
        programs = await self.admin_list_programs(organization_id)
        for program in programs:
            if program["id"] == program_id:
                return program
        raise AcademyNotFound("Training program not found.")

    async def _admin_fetch_lesson(
        self, lesson_id: str, organization_id: str
    ) -> dict:
        row = await self.db.fetchrow(
            """
            SELECT id, program_id, unit_id, title, description, display_order,
                   lesson_type, content, completion_requirement, passing_score,
                   prerequisite_lesson_id, requirement_type, is_published,
                   deadline_mode, deadline_date, deadline_days,
                   assign_to_future_enrollees,
                   is_archived, estimated_minutes, created_at, updated_at
            FROM academy_lessons
            WHERE id = $1 AND organization_id = $2 AND deleted_at IS NULL
            """,
            lesson_id,
            organization_id,
        )
        if not row:
            raise AcademyNotFound("Training lesson not found.")
        lesson = dict(row)
        questions = []
        if lesson.get("lesson_type") == "quiz":
            questions = await self._load_quiz_questions(lesson_id, include_correct=True)
        return self._serialize_admin_lesson(lesson, questions)

    async def admin_create_program(
        self, organization_id: str, payload
    ) -> dict:
        if payload.is_ready_for_qualification:
            raise AcademyValidationError(
                "Create and publish the program's qualification lessons before "
                "declaring it ready for qualification."
            )
        program_id = str(uuid.uuid4())
        now = self._now()
        await self.db.execute(
            """
            INSERT INTO academy_programs (
                id, organization_id, title, description, display_order,
                is_published, is_archived, is_ready_for_qualification,
                created_at, updated_at, deleted_at
            )
            VALUES ($1, $2, $3, $4, $5, $6, 0, 0, $7, $7, NULL)
            """,
            program_id,
            organization_id,
            payload.title.strip(),
            payload.description or "",
            int(payload.display_order or 0),
            1 if payload.is_published else 0,
            now,
        )
        return await self._admin_fetch_program(program_id, organization_id)

    async def _program_published_qualification_lesson_count(
        self, organization_id: str, program_id: str
    ) -> int:
        count = await self.db.fetchval(
            """
            SELECT COUNT(*)
            FROM academy_lessons l
            JOIN academy_units u ON u.id = l.unit_id
            WHERE l.organization_id = $1 AND l.program_id = $2
              AND l.deleted_at IS NULL AND l.is_archived = 0
              AND l.is_published = 1 AND l.requirement_type = 'qualification'
              AND u.deleted_at IS NULL AND u.is_archived = 0
              AND u.is_published = 1
            """,
            organization_id,
            program_id,
        )
        return int(count or 0)

    async def admin_update_program(
        self, organization_id: str, program_id: str, payload
    ) -> dict:
        existing = await self.db.fetchrow(
            """
            SELECT id, is_published, is_ready_for_qualification
            FROM academy_programs
            WHERE id = $1 AND organization_id = $2 AND deleted_at IS NULL
            """,
            program_id,
            organization_id,
        )
        if not existing:
            raise AcademyNotFound("Training program not found.")
        data = payload.model_dump(exclude_unset=True)
        has_title = "title" in data and data["title"] is not None
        has_description = "description" in data and data["description"] is not None
        has_display_order = "display_order" in data and data["display_order"] is not None
        has_published = "is_published" in data and data["is_published"] is not None
        has_archived = "is_archived" in data and data["is_archived"] is not None
        has_ready = (
            "is_ready_for_qualification" in data
            and data["is_ready_for_qualification"] is not None
        )
        resulting_published = (
            bool(data["is_published"])
            if has_published
            else bool(existing.get("is_published"))
        )
        if has_ready:
            resulting_ready = bool(data["is_ready_for_qualification"])
        elif not resulting_published:
            # Unpublishing a program withdraws qualification readiness so a
            # draft program is never advertised as onboarding-ready.
            resulting_ready = False
        else:
            resulting_ready = bool(existing.get("is_ready_for_qualification"))
        if resulting_ready:
            if not resulting_published:
                raise AcademyValidationError(
                    "Publish the program before declaring it ready for qualification."
                )
            lesson_count = await self._program_published_qualification_lesson_count(
                organization_id, program_id
            )
            if lesson_count == 0:
                raise AcademyValidationError(
                    "Add and publish at least one qualification lesson before "
                    "declaring this program ready for qualification."
                )
        if (
            has_title
            or has_description
            or has_display_order
            or has_published
            or has_archived
            or has_ready
        ):
            await self.db.execute(
                """
                UPDATE academy_programs
                SET title = CASE WHEN $3 THEN $4 ELSE title END,
                    description = CASE WHEN $5 THEN $6 ELSE description END,
                    display_order = CASE WHEN $7 THEN $8 ELSE display_order END,
                    is_published = CASE WHEN $9 THEN $10 ELSE is_published END,
                    is_archived = CASE WHEN $11 THEN $12 ELSE is_archived END,
                    is_ready_for_qualification = $13,
                    updated_at = $14
                WHERE id = $1 AND organization_id = $2
                  AND deleted_at IS NULL
                """,
                program_id,
                organization_id,
                has_title,
                data.get("title"),
                has_description,
                data.get("description"),
                has_display_order,
                data.get("display_order"),
                has_published,
                1 if data.get("is_published") else 0,
                has_archived,
                1 if data.get("is_archived") else 0,
                1 if resulting_ready else 0,
                self._now(),
            )
        return await self._admin_fetch_program(program_id, organization_id)

    async def admin_reorder_programs(
        self, organization_id: str, ids: list[str]
    ) -> list[dict]:
        unique_ids = list(dict.fromkeys(ids))
        if not unique_ids:
            raise AcademyValidationError("Provide program ids to reorder.")
        rows = await self.db.fetch(
            """
            SELECT id FROM academy_programs
            WHERE organization_id = $1 AND id = ANY($2::TEXT[])
              AND deleted_at IS NULL
            """,
            organization_id,
            unique_ids,
        )
        found = {row["id"] for row in rows}
        if len(found) != len(unique_ids):
            raise AcademyValidationError("One or more programs were not found.")
        now = self._now()
        for order, program_id in enumerate(unique_ids):
            await self.db.execute(
                """
                UPDATE academy_programs
                SET display_order = $3, updated_at = $4
                WHERE id = $1 AND organization_id = $2
                """,
                program_id,
                organization_id,
                order,
                now,
            )
        return await self.admin_list_programs(organization_id)

    async def admin_create_unit(
        self, organization_id: str, payload
    ) -> dict:
        program = await self.db.fetchrow(
            """
            SELECT id FROM academy_programs
            WHERE id = $1 AND organization_id = $2 AND deleted_at IS NULL
            """,
            payload.program_id,
            organization_id,
        )
        if not program:
            raise AcademyNotFound("Training program not found.")
        unit_id = str(uuid.uuid4())
        now = self._now()
        await self.db.execute(
            """
            INSERT INTO academy_units (
                id, organization_id, program_id, title, description,
                display_order, completion_requirement, is_published,
                is_archived, created_at, updated_at, deleted_at
            )
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, 0, $9, $9, NULL)
            """,
            unit_id,
            organization_id,
            payload.program_id,
            payload.title.strip(),
            payload.description or "",
            int(payload.display_order or 0),
            payload.completion_requirement or "all_lessons",
            1 if payload.is_published else 0,
            now,
        )
        return await self._admin_fetch_unit(unit_id, organization_id)

    async def _admin_fetch_unit(
        self, unit_id: str, organization_id: str
    ) -> dict:
        row = await self.db.fetchrow(
            """
            SELECT id, program_id, title, description, display_order,
                   completion_requirement, is_published, is_archived,
                   created_at, updated_at
            FROM academy_units
            WHERE id = $1 AND organization_id = $2 AND deleted_at IS NULL
            """,
            unit_id,
            organization_id,
        )
        if not row:
            raise AcademyNotFound("Training unit not found.")
        unit = dict(row)
        unit["is_published"] = bool(unit.get("is_published"))
        unit["is_archived"] = bool(unit.get("is_archived"))
        unit["display_order"] = int(unit.get("display_order") or 0)
        lesson_rows = await self.db.fetch(
            """
            SELECT id, program_id, unit_id, title, description, display_order,
                   lesson_type, content, completion_requirement, passing_score,
                   prerequisite_lesson_id, requirement_type, is_published,
                   deadline_mode, deadline_date, deadline_days,
                   assign_to_future_enrollees,
                   is_archived, estimated_minutes, created_at, updated_at
            FROM academy_lessons
            WHERE unit_id = $1 AND organization_id = $2 AND deleted_at IS NULL
            ORDER BY display_order ASC, created_at ASC
            """,
            unit_id,
            organization_id,
        )
        lessons = []
        for lrow in lesson_rows:
            lesson = dict(lrow)
            questions = []
            if lesson.get("lesson_type") == "quiz":
                questions = await self._load_quiz_questions(
                    lesson["id"], include_correct=True
                )
            lessons.append(self._serialize_admin_lesson(lesson, questions))
        unit["lessons"] = lessons
        return unit

    async def admin_update_unit(
        self, organization_id: str, unit_id: str, payload
    ) -> dict:
        existing = await self.db.fetchrow(
            "SELECT id FROM academy_units WHERE id = $1 AND organization_id = $2 AND deleted_at IS NULL",
            unit_id,
            organization_id,
        )
        if not existing:
            raise AcademyNotFound("Training unit not found.")
        data = payload.model_dump(exclude_unset=True)
        has_title = "title" in data and data["title"] is not None
        has_description = "description" in data and data["description"] is not None
        has_display_order = "display_order" in data and data["display_order"] is not None
        has_completion = (
            "completion_requirement" in data
            and data["completion_requirement"] is not None
        )
        has_published = "is_published" in data and data["is_published"] is not None
        has_archived = "is_archived" in data and data["is_archived"] is not None
        if (
            has_title
            or has_description
            or has_display_order
            or has_completion
            or has_published
            or has_archived
        ):
            await self.db.execute(
                """
                UPDATE academy_units
                SET title = CASE WHEN $3 THEN $4 ELSE title END,
                    description = CASE WHEN $5 THEN $6 ELSE description END,
                    display_order = CASE WHEN $7 THEN $8 ELSE display_order END,
                    completion_requirement = CASE WHEN $9 THEN $10 ELSE completion_requirement END,
                    is_published = CASE WHEN $11 THEN $12 ELSE is_published END,
                    is_archived = CASE WHEN $13 THEN $14 ELSE is_archived END,
                    updated_at = $15
                WHERE id = $1 AND organization_id = $2
                  AND deleted_at IS NULL
                """,
                unit_id,
                organization_id,
                has_title,
                data.get("title"),
                has_description,
                data.get("description"),
                has_display_order,
                data.get("display_order"),
                has_completion,
                data.get("completion_requirement"),
                has_published,
                1 if data.get("is_published") else 0,
                has_archived,
                1 if data.get("is_archived") else 0,
                self._now(),
            )
        return await self._admin_fetch_unit(unit_id, organization_id)

    async def admin_reorder_units(
        self, organization_id: str, ids: list[str]
    ) -> list[dict]:
        unique_ids = list(dict.fromkeys(ids))
        if not unique_ids:
            raise AcademyValidationError("Provide unit ids to reorder.")
        rows = await self.db.fetch(
            """
            SELECT id FROM academy_units
            WHERE organization_id = $1 AND id = ANY($2::TEXT[])
              AND deleted_at IS NULL
            """,
            organization_id,
            unique_ids,
        )
        if len(rows) != len(unique_ids):
            raise AcademyValidationError("One or more units were not found.")
        now = self._now()
        for order, unit_id in enumerate(unique_ids):
            await self.db.execute(
                """
                UPDATE academy_units
                SET display_order = $3, updated_at = $4
                WHERE id = $1 AND organization_id = $2
                """,
                unit_id,
                organization_id,
                order,
                now,
            )
        fetched = [await self._admin_fetch_unit(uid, organization_id) for uid in unique_ids]
        return fetched

    async def _emit_ce_assigned_notification(
        self,
        operator_id: str,
        organization_id: str,
        assignment_id: str,
        lesson_id: str,
        lesson_title: Optional[str],
        deadline_at: Optional[str],
    ) -> None:
        try:
            from notifications.service import NotificationService

            deadline_suffix = (
                f" Deadline: {str(deadline_at)[:10]}." if deadline_at else ""
            )
            await NotificationService(self.db).emit(
                event_type="training.ce_assigned",
                organization_id=organization_id,
                title="New continuing education assigned",
                body=(
                    f'"{lesson_title or "Continuing education lesson"}" was assigned '
                    f"to you.{deadline_suffix}"
                ),
                entity_type="academy_assignment",
                entity_id=assignment_id,
                recipient_operator_ids=[operator_id],
                link=f"/training/lessons/{lesson_id}",
            )
        except Exception:
            pass

    async def _create_assignment_row(
        self,
        *,
        operator_id: str,
        organization_id: str,
        program_id: str,
        lesson_id: str,
        deadline_mode: str,
        deadline_at: Optional[str],
        source: str,
        assigned_by_operator_id: Optional[str],
        now: Optional[str] = None,
        lesson_title: Optional[str] = None,
    ) -> bool:
        """Insert one per-employee CE assignment; idempotent via the partial
        unique index (operator_id, lesson_id) WHERE deleted_at IS NULL."""
        created_at = now or self._now()
        assignment_id = str(uuid.uuid4())
        row = await self.db.fetchrow(
            """
            INSERT INTO academy_lesson_assignments (
                id, organization_id, operator_id, program_id, lesson_id,
                requirement_type, deadline_mode, deadline_at, assigned_at,
                assigned_by_operator_id, source, created_at, updated_at,
                deleted_at
            )
            VALUES ($1, $2, $3, $4, $5, 'continuing_education', $6, $7, $8, $9, $10, $8, $8, NULL)
            ON CONFLICT (operator_id, lesson_id) WHERE deleted_at IS NULL
            DO NOTHING
            RETURNING id
            """,
            assignment_id,
            organization_id,
            operator_id,
            program_id,
            lesson_id,
            deadline_mode,
            deadline_at,
            created_at,
            assigned_by_operator_id,
            source,
        )
        if not row:
            return False
        await self._emit_ce_assigned_notification(
            operator_id,
            organization_id,
            row["id"],
            lesson_id,
            lesson_title,
            deadline_at,
        )
        return True

    async def _active_enrollees(
        self, organization_id: str, program_id: str
    ) -> list[dict]:
        rows = await self.db.fetch(
            """
            SELECT e.operator_id, o.training_qualified_at,
                   o.training_requalification_required
            FROM academy_enrollments e
            JOIN operators o ON o.id = e.operator_id
            WHERE e.organization_id = $1 AND e.program_id = $2
              AND e.deleted_at IS NULL
              AND o.deleted_at IS NULL
            ORDER BY e.assigned_at ASC
            """,
            organization_id,
            program_id,
        )
        return [dict(row) for row in rows]

    async def _assign_published_required_lesson(
        self,
        *,
        organization_id: str,
        program_id: str,
        lesson: dict,
        deadline_mode: str,
        deadline_date: Optional[str],
        deadline_days: Optional[int],
        assigned_by_operator_id: Optional[str],
        now: str,
        source: str = "publishing",
    ) -> int:
        """Apply publish-time assignment to currently enrolled employees.

        Continuing education lessons are assigned to every active enrollee.
        Qualification lessons only become CE obligations for enrolled
        employees who have already qualified — unqualified employees see them
        as part of their qualification curriculum automatically.
        """
        requirement_type = lesson.get("requirement_type") or "qualification"
        if requirement_type == "optional":
            return 0
        mode, _date, _days, deadline_at = self._resolve_deadline(
            deadline_mode, deadline_date, deadline_days
        )
        enrollees = await self._active_enrollees(organization_id, program_id)
        created = 0
        for enrollee in enrollees:
            qualified_current = bool(enrollee.get("training_qualified_at")) and not bool(
                enrollee.get("training_requalification_required", 0)
            )
            if requirement_type == "qualification" and not qualified_current:
                continue
            was_created = await self._create_assignment_row(
                operator_id=enrollee["operator_id"],
                organization_id=organization_id,
                program_id=program_id,
                lesson_id=lesson["id"],
                deadline_mode=mode,
                deadline_at=deadline_at,
                source=source,
                assigned_by_operator_id=assigned_by_operator_id,
                now=now,
                lesson_title=lesson.get("title"),
            )
            if was_created:
                created += 1
        return created

    async def _assign_future_ce_for_enrollment(
        self,
        *,
        operator_id: str,
        organization_id: str,
        program_id: str,
        now: str,
        assigned_by_operator_id: Optional[str] = None,
    ) -> int:
        """Create CE assignment rows for a new/updated enrollment based on each
        published CE lesson's future-enrollee configuration."""
        rows = await self.db.fetch(
            """
            SELECT l.id, l.title, l.deadline_mode, l.deadline_days
            FROM academy_lessons l
            JOIN academy_units u ON u.id = l.unit_id
            JOIN academy_programs p ON p.id = l.program_id
            WHERE l.organization_id = $1 AND l.program_id = $2
              AND l.deleted_at IS NULL AND l.is_archived = 0 AND l.is_published = 1
              AND l.requirement_type = 'continuing_education'
              AND l.assign_to_future_enrollees = 1
              AND u.deleted_at IS NULL AND u.is_archived = 0 AND u.is_published = 1
              AND p.deleted_at IS NULL AND p.is_archived = 0 AND p.is_published = 1
            ORDER BY l.display_order ASC, l.created_at ASC
            """,
            organization_id,
            program_id,
        )
        base = datetime.now(timezone.utc)
        created = 0
        for row in rows:
            mode = row.get("deadline_mode") or "none"
            deadline_at: Optional[str] = None
            if mode == "relative" and row.get("deadline_days"):
                deadline_at = (
                    base + timedelta(days=int(row["deadline_days"]))
                ).isoformat()
            else:
                # Fixed deadlines are never applied to future enrollees.
                mode = "none"
            was_created = await self._create_assignment_row(
                operator_id=operator_id,
                organization_id=organization_id,
                program_id=program_id,
                lesson_id=row["id"],
                deadline_mode=mode,
                deadline_at=deadline_at,
                source="enrollment",
                assigned_by_operator_id=assigned_by_operator_id,
                now=now,
                lesson_title=row.get("title"),
            )
            if was_created:
                created += 1
        return created

    async def admin_create_lesson(
        self,
        organization_id: str,
        payload,
        actor_operator_id: Optional[str] = None,
    ) -> dict:
        unit = await self.db.fetchrow(
            """
            SELECT id, program_id FROM academy_units
            WHERE id = $1 AND organization_id = $2 AND deleted_at IS NULL
            """,
            payload.unit_id,
            organization_id,
        )
        if not unit:
            raise AcademyNotFound("Training unit not found.")
        lesson_type = payload.lesson_type
        if payload.prerequisite_lesson_id:
            await self._validate_prerequisite(
                organization_id, payload.prerequisite_lesson_id, None
            )
        content = self._normalize_lesson_content(lesson_type, payload.content)
        self._validate_structured_content(lesson_type, payload.content)
        completion_requirement = (
            payload.completion_requirement
            or _DEFAULT_COMPLETION_BY_TYPE.get(lesson_type, "acknowledge")
        )
        passing_score = payload.passing_score
        if lesson_type == "quiz" and passing_score is None:
            passing_score = DEFAULT_PASSING_SCORE
        if payload.requirement_type == "optional" and (
            payload.assign_to_future_enrollees or payload.assign_to_current_enrollees
        ):
            raise AcademyValidationError(
                "Optional lessons cannot be assigned as continuing education obligations."
            )
        mode, deadline_date, deadline_days, _effective = self._resolve_deadline(
            payload.deadline_mode,
            payload.deadline_date,
            payload.deadline_days,
        )
        self._validate_future_deadline(
            payload.assign_to_future_enrollees
            and payload.requirement_type == "continuing_education",
            mode,
        )
        lesson_id = str(uuid.uuid4())
        now = self._now()
        await self.db.execute(
            """
            INSERT INTO academy_lessons (
                id, organization_id, program_id, unit_id, title, description,
                display_order, lesson_type, content, completion_requirement,
                passing_score, prerequisite_lesson_id, requirement_type,
                deadline_mode, deadline_date, deadline_days,
                assign_to_future_enrollees,
                is_published, is_archived, estimated_minutes,
                created_at, updated_at, deleted_at
            )
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13,
                    $14, $15, $16, $17, $18, 0, $19, $20, $20, NULL)
            """,
            lesson_id,
            organization_id,
            unit["program_id"],
            payload.unit_id,
            payload.title.strip(),
            payload.description or "",
            int(payload.display_order or 0),
            lesson_type,
            content,
            completion_requirement,
            passing_score,
            payload.prerequisite_lesson_id,
            payload.requirement_type,
            mode,
            deadline_date,
            deadline_days,
            1 if payload.assign_to_future_enrollees else 0,
            1 if payload.is_published else 0,
            payload.estimated_minutes,
            now,
        )
        if payload.is_published and payload.assign_to_current_enrollees:
            created = await self._admin_fetch_lesson(lesson_id, organization_id)
            await self._assign_published_required_lesson(
                organization_id=organization_id,
                program_id=unit["program_id"],
                lesson=created,
                deadline_mode=mode,
                deadline_date=deadline_date,
                deadline_days=deadline_days,
                assigned_by_operator_id=actor_operator_id,
                now=now,
            )
        return await self._admin_fetch_lesson(lesson_id, organization_id)

    async def _validate_prerequisite(
        self,
        organization_id: str,
        prerequisite_lesson_id: str,
        self_lesson_id: Optional[str],
    ) -> None:
        if self_lesson_id and prerequisite_lesson_id == self_lesson_id:
            raise AcademyValidationError(
                "A lesson cannot be its own prerequisite."
            )
        row = await self.db.fetchrow(
            """
            SELECT id FROM academy_lessons
            WHERE id = $1 AND organization_id = $2 AND deleted_at IS NULL
            """,
            prerequisite_lesson_id,
            organization_id,
        )
        if not row:
            raise AcademyValidationError("The selected prerequisite lesson was not found.")

    async def admin_update_lesson(
        self,
        organization_id: str,
        lesson_id: str,
        payload,
        actor_operator_id: Optional[str] = None,
    ) -> dict:
        existing = await self.db.fetchrow(
            """
            SELECT id, program_id, unit_id, title, description, display_order,
                   lesson_type, content, completion_requirement, passing_score,
                   prerequisite_lesson_id, requirement_type, deadline_mode,
                   deadline_date, deadline_days, assign_to_future_enrollees,
                   is_published, is_archived, estimated_minutes
            FROM academy_lessons
            WHERE id = $1 AND organization_id = $2 AND deleted_at IS NULL
            """,
            lesson_id,
            organization_id,
        )
        if not existing:
            raise AcademyNotFound("Training lesson not found.")
        existing_lesson = dict(existing)
        data = payload.model_dump(exclude_unset=True)
        final_type = data.get("lesson_type") or existing_lesson["lesson_type"]
        if "prerequisite_lesson_id" in data and data["prerequisite_lesson_id"]:
            await self._validate_prerequisite(
                organization_id, data["prerequisite_lesson_id"], lesson_id
            )
        new_program_id = existing_lesson["program_id"]
        new_unit_id = existing_lesson["unit_id"]
        has_unit = False
        if "unit_id" in data and data["unit_id"]:
            unit = await self.db.fetchrow(
                """
                SELECT id, program_id FROM academy_units
                WHERE id = $1 AND organization_id = $2 AND deleted_at IS NULL
                """,
                data["unit_id"],
                organization_id,
            )
            if not unit:
                raise AcademyNotFound("Training unit not found.")
            new_unit_id = unit["id"]
            new_program_id = unit["program_id"]
            has_unit = True

        has_title = "title" in data and data["title"] is not None
        has_description = "description" in data and data["description"] is not None
        has_display_order = "display_order" in data and data["display_order"] is not None
        has_lesson_type = bool(data.get("lesson_type"))
        has_explicit_completion = (
            "completion_requirement" in data
            and data["completion_requirement"] is not None
        )
        completion_value = (
            data.get("completion_requirement")
            if has_explicit_completion
            else _DEFAULT_COMPLETION_BY_TYPE.get(final_type, "acknowledge")
        )
        has_completion = has_explicit_completion or has_lesson_type
        has_passing = "passing_score" in data
        passing_value = data.get("passing_score")
        if not has_passing and has_lesson_type and final_type == "quiz":
            has_passing = True
            passing_value = (
                existing_lesson.get("passing_score")
                if existing_lesson.get("passing_score") is not None
                else DEFAULT_PASSING_SCORE
            )
        has_content = "content" in data
        content_value = None
        if has_content:
            content_value = self._normalize_lesson_content(final_type, data["content"])
            self._validate_structured_content(final_type, data["content"])
        has_prereq = "prerequisite_lesson_id" in data
        has_requirement = (
            "requirement_type" in data and data["requirement_type"] is not None
        )
        final_requirement = (
            data.get("requirement_type")
            or existing_lesson.get("requirement_type")
            or "qualification"
        )
        has_deadline_input = any(
            key in data for key in ("deadline_mode", "deadline_date", "deadline_days")
        )
        final_mode_input = (
            data.get("deadline_mode")
            if "deadline_mode" in data and data.get("deadline_mode")
            else existing_lesson.get("deadline_mode") or "none"
        )
        if final_mode_input == "fixed":
            final_date_input = (
                data["deadline_date"]
                if "deadline_date" in data
                else existing_lesson.get("deadline_date")
            )
            final_days_input = None
        elif final_mode_input == "relative":
            final_days_input = (
                data["deadline_days"]
                if "deadline_days" in data
                else existing_lesson.get("deadline_days")
            )
            final_date_input = None
        else:
            final_date_input = None
            final_days_input = None
        final_mode, final_deadline_date, final_deadline_days, _ = (
            self._resolve_deadline(final_mode_input, final_date_input, final_days_input)
        )
        has_assign_future = (
            "assign_to_future_enrollees" in data
            and data["assign_to_future_enrollees"] is not None
        )
        final_assign_future = (
            bool(data["assign_to_future_enrollees"])
            if has_assign_future
            else bool(existing_lesson.get("assign_to_future_enrollees"))
        )
        assign_to_current = bool(data.get("assign_to_current_enrollees"))
        if final_requirement == "optional" and (
            final_assign_future or assign_to_current
        ):
            raise AcademyValidationError(
                "Optional lessons cannot be assigned as continuing education obligations."
            )
        if final_requirement == "optional":
            has_assign_future = has_assign_future or bool(
                existing_lesson.get("assign_to_future_enrollees")
            )
            final_assign_future = False
            if existing_lesson.get("deadline_mode") not in (None, "none") or has_deadline_input:
                has_deadline_input = True
                final_mode = "none"
                final_deadline_date = None
                final_deadline_days = None
        if (
            final_requirement == "continuing_education"
            and final_assign_future
        ):
            self._validate_future_deadline(True, final_mode)
        has_published = "is_published" in data and data["is_published"] is not None
        resulting_published = (
            bool(data["is_published"])
            if has_published
            else bool(existing_lesson.get("is_published"))
        )
        if assign_to_current and not resulting_published:
            raise AcademyValidationError(
                "Publish the lesson before assigning it to currently enrolled employees."
            )
        has_archived = "is_archived" in data and data["is_archived"] is not None
        has_estimated = "estimated_minutes" in data
        title_value = data["title"].strip() if has_title else None
        now = self._now()
        if any(
            (
                has_unit,
                has_title,
                has_description,
                has_display_order,
                has_lesson_type,
                has_content,
                has_completion,
                has_passing,
                has_prereq,
                has_requirement,
                has_deadline_input,
                has_assign_future,
                has_published,
                has_archived,
                has_estimated,
            )
        ):
            await self.db.execute(
                """
                UPDATE academy_lessons
                SET unit_id = CASE WHEN $3 THEN $4 ELSE unit_id END,
                    program_id = CASE WHEN $3 THEN $5 ELSE program_id END,
                    title = CASE WHEN $6 THEN $7 ELSE title END,
                    description = CASE WHEN $8 THEN $9 ELSE description END,
                    display_order = CASE WHEN $10 THEN $11 ELSE display_order END,
                    lesson_type = CASE WHEN $12 THEN $13 ELSE lesson_type END,
                    content = CASE WHEN $14 THEN $15 ELSE content END,
                    completion_requirement = CASE WHEN $16 THEN $17 ELSE completion_requirement END,
                    passing_score = CASE WHEN $18 THEN $19 ELSE passing_score END,
                    prerequisite_lesson_id = CASE WHEN $20 THEN $21 ELSE prerequisite_lesson_id END,
                    requirement_type = CASE WHEN $22 THEN $23 ELSE requirement_type END,
                    deadline_mode = CASE WHEN $24 THEN $25 ELSE deadline_mode END,
                    deadline_date = CASE WHEN $26 THEN $27 ELSE deadline_date END,
                    deadline_days = CASE WHEN $28 THEN $29 ELSE deadline_days END,
                    assign_to_future_enrollees = CASE WHEN $30 THEN $31 ELSE assign_to_future_enrollees END,
                    is_published = CASE WHEN $32 THEN $33 ELSE is_published END,
                    is_archived = CASE WHEN $34 THEN $35 ELSE is_archived END,
                    estimated_minutes = CASE WHEN $36 THEN $37 ELSE estimated_minutes END,
                    updated_at = $38
                WHERE id = $1 AND organization_id = $2
                  AND deleted_at IS NULL
                """,
                lesson_id,
                organization_id,
                has_unit,
                new_unit_id,
                new_program_id,
                has_title,
                title_value,
                has_description,
                data.get("description"),
                has_display_order,
                int(data.get("display_order")) if has_display_order else None,
                has_lesson_type,
                final_type,
                has_content,
                content_value,
                has_completion,
                completion_value,
                has_passing,
                passing_value,
                has_prereq,
                data.get("prerequisite_lesson_id"),
                has_requirement,
                final_requirement,
                has_deadline_input,
                final_mode,
                has_deadline_input,
                final_deadline_date,
                has_deadline_input,
                final_deadline_days,
                has_assign_future,
                1 if final_assign_future else 0,
                has_published,
                1 if data.get("is_published") else 0,
                has_archived,
                1 if data.get("is_archived") else 0,
                has_estimated,
                data.get("estimated_minutes"),
                now,
            )
        if assign_to_current:
            updated = await self._admin_fetch_lesson(lesson_id, organization_id)
            await self._assign_published_required_lesson(
                organization_id=organization_id,
                program_id=updated.get("program_id") or new_program_id,
                lesson=updated,
                deadline_mode=final_mode,
                deadline_date=final_deadline_date,
                deadline_days=final_deadline_days,
                assigned_by_operator_id=actor_operator_id,
                now=now,
                source="publishing"
                if not existing_lesson.get("is_published")
                else "manual_assignment",
            )
        return await self._admin_fetch_lesson(lesson_id, organization_id)

    async def admin_reorder_lessons(
        self, organization_id: str, ids: list[str]
    ) -> list[dict]:
        unique_ids = list(dict.fromkeys(ids))
        if not unique_ids:
            raise AcademyValidationError("Provide lesson ids to reorder.")
        rows = await self.db.fetch(
            """
            SELECT id FROM academy_lessons
            WHERE organization_id = $1 AND id = ANY($2::TEXT[])
              AND deleted_at IS NULL
            """,
            organization_id,
            unique_ids,
        )
        if len(rows) != len(unique_ids):
            raise AcademyValidationError("One or more lessons were not found.")
        now = self._now()
        for order, lesson_id in enumerate(unique_ids):
            await self.db.execute(
                """
                UPDATE academy_lessons
                SET display_order = $3, updated_at = $4
                WHERE id = $1 AND organization_id = $2
                """,
                lesson_id,
                organization_id,
                order,
                now,
            )
        return [await self._admin_fetch_lesson(lid, organization_id) for lid in unique_ids]

    async def admin_set_quiz(
        self, organization_id: str, lesson_id: str, payload
    ) -> dict:
        row = await self.db.fetchrow(
            """
            SELECT id, lesson_type FROM academy_lessons
            WHERE id = $1 AND organization_id = $2 AND deleted_at IS NULL
            """,
            lesson_id,
            organization_id,
        )
        if not row:
            raise AcademyNotFound("Training lesson not found.")
        if row["lesson_type"] != "quiz":
            raise AcademyValidationError("Quiz questions can only be configured on a quiz lesson.")
        if not payload.questions:
            raise AcademyValidationError("Add at least one quiz question.")
        now = self._now()
        await self.db.execute(
            "DELETE FROM academy_quiz_questions WHERE lesson_id = $1",
            lesson_id,
        )
        for q_order, question in enumerate(payload.questions):
            question_id = str(uuid.uuid4())
            await self.db.execute(
                """
                INSERT INTO academy_quiz_questions (
                    id, lesson_id, question_type, prompt, explanation,
                    display_order, points, created_at, updated_at
                )
                VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $8)
                """,
                question_id,
                lesson_id,
                question.question_type,
                question.prompt,
                question.explanation or "",
                int(question.display_order or q_order),
                int(question.points or 1),
                now,
            )
            for o_order, option in enumerate(question.options):
                await self.db.execute(
                    """
                    INSERT INTO academy_quiz_options (
                        id, question_id, label, is_correct, display_order, created_at
                    )
                    VALUES ($1, $2, $3, $4, $5, $6)
                    """,
                    str(uuid.uuid4()),
                    question_id,
                    option.label,
                    1 if option.is_correct else 0,
                    int(option.display_order or o_order),
                    now,
                )
        instructions = payload.instructions or ""
        await self.db.execute(
            """
            UPDATE academy_lessons
            SET passing_score = $3, content = $4, updated_at = $5
            WHERE id = $1 AND organization_id = $2
            """,
            lesson_id,
            organization_id,
            payload.passing_score,
            json.dumps({"instructions": instructions}),
            now,
        )
        return await self._admin_fetch_lesson(lesson_id, organization_id)

    async def admin_list_employees(self, organization_id: str) -> list[dict]:
        rows = await self.db.fetch(
            """
            SELECT id, username, email, first_name, last_name, role, is_active,
                   training_required, training_qualified_at,
                   training_requalification_required
            FROM operators
            WHERE organization_id = $1 AND deleted_at IS NULL
            ORDER BY LOWER(COALESCE(last_name, '')), LOWER(username)
            """,
            organization_id,
        )
        result = []
        for row in rows:
            operator = dict(row)
            operator["organization_id"] = organization_id
            state = await self._compute_status(operator, persist=False)
            display = (
                f"{operator.get('first_name') or ''} {operator.get('last_name') or ''}".strip()
                or operator["username"]
            )
            result.append(
                {
                    "id": (operator.get("id") or operator["operator_id"]),
                    "username": operator["username"],
                    "display_name": display,
                    "email": operator.get("email"),
                    "role": operator["role"],
                    "is_active": bool(operator.get("is_active", 1)),
                    "training_required": state["training_required"],
                    "qualification_status": state["qualification_status"],
                    "qualification_status_label": state["qualification_status_label"],
                    "qualification_progress_percent": state[
                        "qualification_progress_percent"
                    ],
                    "qualification_lessons_total": state[
                        "qualification_lessons_total"
                    ],
                    "qualification_lessons_completed": state[
                        "qualification_lessons_completed"
                    ],
                    "training_qualified_at": state["qualified_at"],
                    "requalification_required": state["requalification_required"],
                    "awaiting_configuration": state["awaiting_configuration"],
                    "restricted": state["restricted"],
                    "compliance_status": state["compliance_status"],
                    "compliance_status_label": state["compliance_status_label"],
                    "ce_outstanding_lessons": state["ce_outstanding_lessons"],
                    "ce_overdue_lessons": state["ce_overdue_lessons"],
                    "training_display_label": state["training_display_label"],
                    "assigned_programs": state["programs"],
                }
            )
        return result

    async def admin_get_employee_detail(
        self, operator_id: str, organization_id: str
    ) -> dict:
        await self._ensure_curriculum(organization_id)
        operator = await self._load_operator(operator_id, organization_id)
        state = await self._compute_status(operator, persist=True)
        organization_id = operator.get("organization_id")
        context = self._build_context_from_state(state)
        qualified_current = bool(
            state.get("qualified_at") and not state.get("requalification_required")
        )

        assigned_programs = []
        outstanding_qualification_lessons = []
        eligible_ce_map: dict[str, dict] = {}
        for entry in state["_entries"]:
            built = self._build_program_units(
                entry["program"],
                entry["curriculum"],
                entry["progress_map"],
                entry["cycle"],
                context=context,
            )
            summary = next(
                (p for p in state["programs"] if p["id"] == entry["program"]["id"]),
                {},
            )
            assigned_programs.append(
                {
                    **summary,
                    "is_ready_for_qualification": entry["program"].get(
                        "is_ready_for_qualification", False
                    ),
                    "units": built["units"],
                    "units_completed": built["units_completed"],
                    "current_units": built["current_units"],
                    "upcoming_units": built["upcoming_units"],
                    "units_total": len(built["units"]),
                    "resume_lesson_id": built["resume_lesson_id"],
                    "resume_lesson_title": built["resume_lesson_title"],
                    "required_lessons": built["required_lessons"],
                    "completed_lessons": built["completed_lessons"],
                    "progress_percent": built["progress_percent"],
                    "qualification_lessons": built["qualification_lessons"],
                    "completed_qualification_lessons": built[
                        "completed_qualification_lessons"
                    ],
                    "qualification_progress_percent": built[
                        "qualification_progress_percent"
                    ],
                    "continuing_education_lessons": built[
                        "continuing_education_lessons"
                    ],
                    "completed_continuing_education_lessons": built[
                        "completed_continuing_education_lessons"
                    ],
                    "outstanding_continuing_education": built[
                        "outstanding_continuing_education"
                    ],
                    "overdue_continuing_education": built[
                        "overdue_continuing_education"
                    ],
                    "optional_lessons": built["optional_lessons"],
                    "completed_optional_lessons": built[
                        "completed_optional_lessons"
                    ],
                    "configured": built["configured"],
                    "is_complete": built["is_complete"],
                }
            )
            for unit in built["units"]:
                for lesson in unit["lessons"]:
                    if (
                        lesson["effective_requirement_type"] == "qualification"
                        and not lesson["qualification_retained"]
                        and not lesson["is_completed"]
                    ):
                        outstanding_qualification_lessons.append(
                            {
                                "id": lesson["id"],
                                "title": lesson["title"],
                                "lesson_type": lesson["lesson_type"],
                                "requirement_type": lesson["requirement_type"],
                                "effective_requirement_type": lesson[
                                    "effective_requirement_type"
                                ],
                                "program_id": entry["program"]["id"],
                                "program_title": entry["program"]["title"],
                                "unit_id": unit["id"],
                                "unit_title": unit["title"],
                                "locked": lesson["is_locked"],
                                "lock_reason": lesson["lock_reason"],
                            }
                        )
                    if not lesson["is_published"]:
                        continue
                    eligible = False
                    if (
                        lesson["effective_requirement_type"] == "continuing_education"
                        and not lesson["is_assigned"]
                    ):
                        eligible = True
                    if lesson["qualification_retained"]:
                        eligible = True
                    if eligible:
                        eligible_ce_map[lesson["id"]] = {
                            "lesson_id": lesson["id"],
                            "title": lesson["title"],
                            "program_id": entry["program"]["id"],
                            "program_title": entry["program"]["title"],
                            "unit_id": unit["id"],
                            "unit_title": unit["title"],
                            "requirement_type": lesson["requirement_type"],
                        }

        program_rows = await self.db.fetch(
            """
            SELECT id, title, description, display_order, is_published,
                   is_archived, is_ready_for_qualification
            FROM academy_programs
            WHERE organization_id = $1 AND deleted_at IS NULL
            ORDER BY display_order ASC, created_at ASC
            """,
            organization_id,
        )
        available_programs = [
            {
                "id": row["id"],
                "title": row["title"],
                "description": row.get("description") or "",
                "display_order": int(row.get("display_order") or 0),
                "is_published": bool(row.get("is_published")),
                "is_archived": bool(row.get("is_archived")),
                "is_ready_for_qualification": bool(
                    row.get("is_ready_for_qualification")
                ),
            }
            for row in program_rows
            if not row.get("is_archived")
        ]

        progress_rows = await self.db.fetch(
            """
            SELECT p.lesson_id, p.program_id, p.unit_id, p.cycle, p.status,
                   p.completion_method, p.score_percent, p.started_at,
                   p.completed_at, p.updated_at,
                   l.title AS lesson_title
            FROM academy_lesson_progress p
            LEFT JOIN academy_lessons l ON l.id = p.lesson_id
            WHERE p.operator_id = $1 AND p.organization_id = $2
            ORDER BY COALESCE(p.completed_at, p.updated_at) DESC
            """,
            operator_id,
            organization_id,
        )
        lesson_progress_history = [
            {
                "lesson_id": row["lesson_id"],
                "lesson_title": row.get("lesson_title"),
                "program_id": row["program_id"],
                "unit_id": row["unit_id"],
                "cycle": int(row["cycle"]),
                "status": row["status"],
                "completion_method": row.get("completion_method"),
                "score_percent": row.get("score_percent"),
                "started_at": row.get("started_at"),
                "completed_at": row.get("completed_at"),
                "updated_at": row.get("updated_at"),
            }
            for row in progress_rows
        ]

        quiz_rows = await self.db.fetch(
            """
            SELECT a.id, a.lesson_id, a.cycle, a.attempt_number,
                   a.score_percent, a.passed, a.answers, a.feedback,
                   a.started_at, a.completed_at, l.title AS lesson_title
            FROM academy_quiz_attempts a
            LEFT JOIN academy_lessons l ON l.id = a.lesson_id
            WHERE a.operator_id = $1 AND a.organization_id = $2
            ORDER BY a.completed_at DESC
            """,
            operator_id,
            organization_id,
        )
        quiz_attempts = []
        for row in quiz_rows:
            item = dict(row)
            item["passed"] = bool(item.get("passed"))
            item["attempt_number"] = int(item.get("attempt_number") or 1)
            item["score_percent"] = int(item.get("score_percent") or 0)
            item["answers"] = self._parse_json_list(item.get("answers"))
            item["feedback"] = self._parse_json_list(item.get("feedback"))
            quiz_attempts.append(item)

        assessment_rows = await self.db.fetch(
            """
            SELECT a.id, a.lesson_id, a.cycle, a.passed, a.outcomes,
                   a.actions_snapshot, a.attempted_at, a.completed_at,
                   l.title AS lesson_title
            FROM academy_assessment_attempts a
            LEFT JOIN academy_lessons l ON l.id = a.lesson_id
            WHERE a.operator_id = $1 AND a.organization_id = $2
            ORDER BY a.completed_at DESC
            """,
            operator_id,
            organization_id,
        )
        assessment_attempts = []
        for row in assessment_rows:
            item = dict(row)
            item["passed"] = bool(item.get("passed"))
            item["outcomes"] = self._parse_json_list(item.get("outcomes"))
            item["actions_snapshot"] = self._parse_json_list(
                item.get("actions_snapshot")
            )
            assessment_attempts.append(item)

        exercise_rows = await self.db.fetch(
            """
            SELECT p.lesson_id, p.cycle, p.current_step_index, p.completed,
                   p.started_at, p.updated_at, p.completed_at,
                   l.title AS lesson_title
            FROM academy_exercise_progress p
            LEFT JOIN academy_lessons l ON l.id = p.lesson_id
            WHERE p.operator_id = $1 AND p.organization_id = $2
            ORDER BY p.updated_at DESC
            """,
            operator_id,
            organization_id,
        )
        exercise_progress = [
            {
                "lesson_id": row["lesson_id"],
                "lesson_title": row.get("lesson_title"),
                "cycle": int(row["cycle"]),
                "current_step_index": int(row.get("current_step_index") or 0),
                "completed": bool(row.get("completed")),
                "started_at": row.get("started_at"),
                "updated_at": row.get("updated_at"),
                "completed_at": row.get("completed_at"),
            }
            for row in exercise_rows
        ]

        qualification_rows = await self.db.fetch(
            """
            SELECT id, qualified_at, qualification_type, program_id, cycle, note
            FROM academy_qualifications
            WHERE operator_id = $1 AND organization_id = $2
            ORDER BY qualified_at DESC
            """,
            operator_id,
            organization_id,
        )
        qualification_history = [dict(row) for row in qualification_rows]

        continuing_education = state.get("continuing_education") or []
        overdue_lessons = [
            item for item in continuing_education if item.get("is_overdue")
        ]
        display_name = (
            f"{operator.get('first_name') or ''} {operator.get('last_name') or ''}".strip()
            or operator["username"]
        )
        return {
            "employee": {
                "id": (operator.get("id") or operator["operator_id"]),
                "username": operator["username"],
                "display_name": display_name,
                "email": operator.get("email"),
                "first_name": operator.get("first_name"),
                "last_name": operator.get("last_name"),
                "role": operator["role"],
                "is_active": bool(operator.get("is_active", 1)),
                "training_required": state["training_required"],
                "training_qualified_at": state["qualified_at"],
                "requalification_required": state["requalification_required"],
            },
            "training_status": self._public_status(state),
            "assigned_programs": assigned_programs,
            "available_programs": available_programs,
            "completed_lessons": [
                row for row in lesson_progress_history if row["status"] == "completed"
            ],
            "outstanding_lessons": outstanding_qualification_lessons,
            "outstanding_qualification_lessons": outstanding_qualification_lessons,
            "continuing_education": continuing_education,
            "eligible_ce_lessons": sorted(
                eligible_ce_map.values(),
                key=lambda item: (
                    item.get("program_title") or "",
                    item.get("title") or "",
                ),
            ),
            "overdue_lessons": overdue_lessons,
            "lesson_progress_history": lesson_progress_history,
            "quiz_attempts": quiz_attempts,
            "assessment_attempts": assessment_attempts,
            "exercise_progress": exercise_progress,
            "qualification_history": qualification_history,
        }

    async def admin_get_lesson_publish_impact(
        self, organization_id: str, lesson_id: str
    ) -> dict:
        """Preview how publishing a lesson affects existing enrollees."""
        lesson = await self._admin_fetch_lesson(lesson_id, organization_id)
        enrollees = await self._active_enrollees(
            organization_id, lesson["program_id"]
        )
        qualified_count = sum(
            1
            for enrollee in enrollees
            if enrollee.get("training_qualified_at")
            and not enrollee.get("training_requalification_required")
        )
        program_row = await self.db.fetchrow(
            """
            SELECT id, title, is_published, is_ready_for_qualification
            FROM academy_programs
            WHERE id = $1 AND organization_id = $2 AND deleted_at IS NULL
            """,
            lesson["program_id"],
            organization_id,
        )
        program = dict(program_row) if program_row else {}
        requirement_type = lesson.get("requirement_type") or "qualification"
        if requirement_type == "qualification":
            effect = (
                "This lesson will be required for future employee qualification. "
                "Previously qualified employees will retain their qualification "
                "and receive this lesson as continuing education if assigned."
            )
        elif requirement_type == "continuing_education":
            effect = (
                "This lesson will be mandatory continuing education for currently "
                "enrolled employees if assigned now, and for future enrollees if "
                "enabled. Overdue status never revokes production access."
            )
        else:
            effect = (
                "This optional lesson is supplementary and will not affect "
                "qualification or training compliance."
            )
        return {
            "lesson_id": lesson["id"],
            "lesson_title": lesson["title"],
            "requirement_type": requirement_type,
            "is_published": bool(lesson.get("is_published")),
            "assign_to_future_enrollees": bool(
                lesson.get("assign_to_future_enrollees")
            ),
            "program_id": lesson["program_id"],
            "program_title": program.get("title") or "",
            "program_is_published": bool(program.get("is_published")),
            "program_is_ready_for_qualification": bool(
                program.get("is_ready_for_qualification")
            ),
            "qualified_enrollees": qualified_count,
            "unqualified_enrollees": len(enrollees) - qualified_count,
            "total_enrollees": len(enrollees),
            "effect_message": effect,
        }

    async def admin_assign_ce_lesson(
        self,
        operator_id: str,
        organization_id: str,
        lesson_id: str,
        *,
        deadline_mode: str = "none",
        deadline_date: Optional[str] = None,
        deadline_days: Optional[int] = None,
        actor_operator_id: Optional[str] = None,
    ) -> dict:
        operator = await self._load_operator(operator_id, organization_id)
        row = await self.db.fetchrow(
            """
            SELECT l.id, l.title, l.program_id, l.requirement_type,
                   l.is_published, l.is_archived, l.deleted_at,
                   u.is_published AS unit_published,
                   u.is_archived AS unit_archived,
                   u.deleted_at AS unit_deleted_at,
                   p.is_published AS program_published,
                   p.is_archived AS program_archived,
                   p.deleted_at AS program_deleted_at
            FROM academy_lessons l
            JOIN academy_units u ON u.id = l.unit_id
            JOIN academy_programs p ON p.id = l.program_id
            WHERE l.id = $1 AND l.organization_id = $2 AND l.deleted_at IS NULL
            """,
            lesson_id,
            organization_id,
        )
        if not row:
            raise AcademyNotFound("Training lesson not found.")
        lesson = dict(row)
        if (
            not lesson.get("is_published")
            or not lesson.get("unit_published")
            or not lesson.get("program_published")
            or lesson.get("is_archived")
            or lesson.get("unit_archived")
            or lesson.get("program_archived")
        ):
            raise AcademyValidationError(
                "Only published lessons from active programs can be assigned as continuing education."
            )
        enrollment = await self._get_active_enrollment(
            operator_id, organization_id, lesson["program_id"]
        )
        if not enrollment:
            raise AcademyValidationError(
                "The lesson's program is not assigned to this employee."
            )
        qualified_current = bool(operator.get("training_qualified_at")) and not bool(
            operator.get("training_requalification_required", 0)
        )
        lesson_type = lesson.get("requirement_type") or "qualification"
        if lesson_type == "optional":
            raise AcademyValidationError(
                "Optional lessons cannot be assigned as continuing education."
            )
        if lesson_type == "qualification" and not qualified_current:
            raise AcademyValidationError(
                "Qualification lessons are already part of this employee's qualification curriculum."
            )
        existing = await self.db.fetchval(
            """
            SELECT 1 FROM academy_lesson_assignments
            WHERE operator_id = $1 AND lesson_id = $2 AND deleted_at IS NULL
            """,
            operator_id,
            lesson_id,
        )
        if existing:
            raise AcademyValidationError(
                "This lesson is already assigned to the employee as continuing education."
            )
        mode, _date, _days, deadline_at = self._resolve_deadline(
            deadline_mode, deadline_date, deadline_days
        )
        now = self._now()
        created = await self._create_assignment_row(
            operator_id=operator_id,
            organization_id=organization_id,
            program_id=lesson["program_id"],
            lesson_id=lesson_id,
            deadline_mode=mode,
            deadline_at=deadline_at,
            source="manual",
            assigned_by_operator_id=actor_operator_id,
            now=now,
            lesson_title=lesson.get("title"),
        )
        if not created:
            raise AcademyValidationError(
                "This lesson is already assigned to the employee as continuing education."
            )
        return await self.admin_get_employee_detail(operator_id, organization_id)

    async def admin_update_assignment_deadline(
        self,
        operator_id: str,
        organization_id: str,
        assignment_id: str,
        *,
        deadline_mode: str,
        deadline_date: Optional[str] = None,
        deadline_days: Optional[int] = None,
    ) -> dict:
        await self._load_operator(operator_id, organization_id)
        existing = await self.db.fetchrow(
            """
            SELECT id FROM academy_lesson_assignments
            WHERE id = $1 AND operator_id = $2 AND organization_id = $3
              AND deleted_at IS NULL
            """,
            assignment_id,
            operator_id,
            organization_id,
        )
        if not existing:
            raise AcademyNotFound("Continuing education assignment not found.")
        mode, _date, _days, deadline_at = self._resolve_deadline(
            deadline_mode, deadline_date, deadline_days
        )
        await self.db.execute(
            """
            UPDATE academy_lesson_assignments
            SET deadline_mode = $3, deadline_at = $4, updated_at = $5
            WHERE id = $1 AND organization_id = $2 AND deleted_at IS NULL
            """,
            assignment_id,
            organization_id,
            mode,
            deadline_at,
            self._now(),
        )
        return await self.admin_get_employee_detail(operator_id, organization_id)

    async def admin_set_enrollments(
        self,
        operator_id: str,
        organization_id: str,
        program_ids: list[str],
        *,
        training_required: Optional[bool] = None,
        assigned_by_operator_id: Optional[str] = None,
    ) -> dict:
        await self._ensure_curriculum(organization_id)
        operator = await self._load_operator(operator_id, organization_id)
        desired_ids = list(dict.fromkeys(str(pid) for pid in program_ids or []))
        if desired_ids:
            rows = await self.db.fetch(
                """
                SELECT id, title, is_archived FROM academy_programs
                WHERE organization_id = $1 AND id = ANY($2::TEXT[])
                  AND deleted_at IS NULL
                """,
                organization_id,
                desired_ids,
            )
            found = {row["id"]: row for row in rows}
            if len(found) != len(desired_ids):
                raise AcademyValidationError("One or more selected programs were not found.")
            if any(row.get("is_archived") for row in found.values()):
                raise AcademyValidationError("Archived programs cannot be assigned.")

        active_rows = await self.db.fetch(
            """
            SELECT id, program_id, cycle FROM academy_enrollments
            WHERE operator_id = $1 AND organization_id = $2 AND deleted_at IS NULL
            """,
            operator_id,
            organization_id,
        )
        active_by_program = {row["program_id"]: dict(row) for row in active_rows}
        now = self._now()

        # Soft-remove enrollments no longer assigned.
        for program_id, row in active_by_program.items():
            if program_id not in desired_ids:
                await self.db.execute(
                    "UPDATE academy_enrollments SET deleted_at = $2 WHERE id = $1",
                    row["id"],
                    now,
                )

        added_programs = []
        for program_id in desired_ids:
            if program_id in active_by_program:
                continue
            max_cycle = await self.db.fetchval(
                """
                SELECT COALESCE(MAX(cycle), 0) FROM academy_enrollments
                WHERE operator_id = $1 AND program_id = $2
                """,
                operator_id,
                program_id,
            )
            next_cycle = int(max_cycle or 0) + 1
            await self.db.execute(
                """
                INSERT INTO academy_enrollments (
                    id, organization_id, operator_id, program_id, is_required,
                    cycle, assigned_at, assigned_by_operator_id, deleted_at
                )
                VALUES ($1, $2, $3, $4, 1, $5, $6, $7, NULL)
                """,
                str(uuid.uuid4()),
                organization_id,
                operator_id,
                program_id,
                next_cycle,
                now,
                assigned_by_operator_id,
            )
            added_programs.append(program_id)

        # Assign future-enrollee continuing education lessons for newly added
        # programs (per lesson config, relative to enrollment).
        for program_id in added_programs:
            await self._assign_future_ce_for_enrollment(
                operator_id=operator_id,
                organization_id=organization_id,
                program_id=program_id,
                now=now,
                assigned_by_operator_id=assigned_by_operator_id,
            )

        # Assignment/enrollment alone NEVER clears qualification or changes
        # training_required implicitly. Qualification is only revoked by the
        # explicit requalification action.
        if training_required is not None:
            if bool(training_required):
                await self.db.execute(
                    "UPDATE operators SET training_required = 1 WHERE id = $1",
                    operator_id,
                )
            else:
                await self.db.execute(
                    """
                    UPDATE operators
                    SET training_required = 0,
                        training_requalification_required = 0
                    WHERE id = $1
                    """,
                    operator_id,
                )

        fresh_operator = await self._load_operator(operator_id, organization_id)
        await self._compute_status(fresh_operator, persist=True)
        return await self.admin_get_employee_detail(operator_id, organization_id)

    async def admin_require_requalification(
        self,
        operator_id: str,
        organization_id: str,
        *,
        note: Optional[str] = None,
        actor_operator_id: Optional[str] = None,
        confirm: bool = False,
    ) -> dict:
        """Explicitly require requalification (revokes production access).

        Only qualification programs get a new cycle; unrelated continuing
        education/optional programs are left untouched. Historical progress,
        quiz attempts, assessments and qualification rows are preserved.
        """
        operator = await self._load_operator(operator_id, organization_id)
        current_state = await self._compute_status(operator, persist=False)
        role = operator.get("role") or "employee"
        will_revoke = role != "admin" and not bool(current_state.get("restricted"))
        if will_revoke and not confirm:
            raise AcademyValidationError(
                "Confirmation is required because requiring requalification revokes "
                "this employee's production access until they qualify again."
            )
        await self.db.execute(
            """
            UPDATE academy_enrollments
            SET cycle = cycle + 1, completed_at = NULL
            WHERE operator_id = $1 AND organization_id = $2
              AND deleted_at IS NULL
              AND EXISTS (
                  SELECT 1 FROM academy_lessons l
                  WHERE l.program_id = academy_enrollments.program_id
                    AND l.organization_id = academy_enrollments.organization_id
                    AND l.deleted_at IS NULL AND l.is_archived = 0
                    AND l.requirement_type = 'qualification'
              )
            """,
            operator_id,
            organization_id,
        )
        await self.db.execute(
            """
            UPDATE operators
            SET training_required = 1,
                training_requalification_required = 1
            WHERE id = $1
            """,
            operator_id,
        )
        max_cycle = await self.db.fetchval(
            """
            SELECT COALESCE(MAX(cycle), 1) FROM academy_enrollments
            WHERE operator_id = $1 AND organization_id = $2
            """,
            operator_id,
            organization_id,
        )
        await self.db.execute(
            """
            INSERT INTO academy_qualifications
                (id, organization_id, operator_id, qualified_at,
                 qualification_type, program_id, cycle, note)
            VALUES ($1, $2, $3, $4, 'requalification_required', NULL, $5, $6)
            """,
            str(uuid.uuid4()),
            organization_id,
            operator_id,
            self._now(),
            int(max_cycle or 1),
            note or "Requalification required by administrator.",
        )
        await reset_training_environment(self.db, operator_id, organization_id)
        return await self.admin_get_employee_detail(operator_id, organization_id)

    # ── Administrator preview mode (read-only) ──────────────────────────

    async def admin_preview_program(
        self, organization_id: str, program_id: str
    ) -> dict:
        program = await self._admin_fetch_program(program_id, organization_id)
        units: list[dict] = []
        published_lessons = 0
        draft_lessons = 0
        for unit in program.get("units", []):
            if unit.get("is_archived"):
                continue
            lessons = [
                lesson
                for lesson in unit.get("lessons", [])
                if not lesson.get("is_archived")
            ]
            lessons_sorted = sorted(
                lessons,
                key=lambda lesson: (
                    _REQUIREMENT_RANK.get(
                        lesson.get("requirement_type") or "qualification", 9
                    ),
                    int(lesson.get("display_order") or 0),
                    lesson.get("created_at") or "",
                ),
            )
            lesson_views = []
            for lesson in lessons_sorted:
                requirement = lesson.get("requirement_type") or "qualification"
                is_published = bool(lesson.get("is_published"))
                if is_published:
                    published_lessons += 1
                else:
                    draft_lessons += 1
                lesson_views.append(
                    {
                        "id": lesson["id"],
                        "unit_id": unit["id"],
                        "title": lesson["title"],
                        "description": lesson.get("description") or "",
                        "display_order": int(lesson.get("display_order") or 0),
                        "lesson_type": lesson.get("lesson_type") or "text",
                        "completion_requirement": lesson.get("completion_requirement"),
                        "passing_score": lesson.get("passing_score"),
                        "requirement_type": requirement,
                        "requirement_type_label": REQUIREMENT_TYPE_LABELS.get(
                            requirement, requirement.title()
                        ),
                        "effective_requirement_type": requirement,
                        "effective_requirement_type_label": REQUIREMENT_TYPE_LABELS.get(
                            requirement, requirement.title()
                        ),
                        "qualification_retained": False,
                        "assignment_id": None,
                        "deadline_mode": lesson.get("deadline_mode") or "none",
                        "deadline_at": None,
                        "is_assigned": False,
                        "is_overdue": False,
                        "training_state": "not_started",
                        "is_published": is_published,
                        "is_draft": not is_published,
                        "estimated_minutes": lesson.get("estimated_minutes"),
                        "is_completed": False,
                        "in_progress": False,
                        "is_available": True,
                        "is_locked": False,
                        "lock_reason": None,
                        "started_at": None,
                        "completed_at": None,
                        "completion_method": None,
                        "score_percent": None,
                        "prerequisite_lesson_id": lesson.get("prerequisite_lesson_id"),
                    }
                )
            unit_published = bool(unit.get("is_published"))
            units.append(
                {
                    "id": unit["id"],
                    "title": unit["title"],
                    "description": unit.get("description") or "",
                    "display_order": int(unit.get("display_order") or 0),
                    "is_published": unit_published,
                    "is_draft": not unit_published,
                    "lessons": lesson_views,
                    "is_complete": False,
                    "progress_percent": 0,
                    "required_lessons": sum(
                        1
                        for lesson in lesson_views
                        if lesson["requirement_type"] == "qualification"
                    ),
                    "completed_lessons": 0,
                    "qualification_lessons": sum(
                        1
                        for lesson in lesson_views
                        if lesson["requirement_type"] == "qualification"
                    ),
                    "completed_qualification_lessons": 0,
                    "continuing_education_lessons": sum(
                        1
                        for lesson in lesson_views
                        if lesson["requirement_type"] == "continuing_education"
                    ),
                    "completed_continuing_education_lessons": 0,
                    "optional_lessons": sum(
                        1
                        for lesson in lesson_views
                        if lesson["requirement_type"] == "optional"
                    ),
                    "completed_optional_lessons": 0,
                    "status": "current" if not units else "upcoming",
                }
            )
        qualification_count = sum(
            1
            for unit in units
            for lesson in unit["lessons"]
            if lesson["requirement_type"] == "qualification"
        )
        ce_count = sum(
            1
            for unit in units
            for lesson in unit["lessons"]
            if lesson["requirement_type"] == "continuing_education"
        )
        optional_count = sum(
            1
            for unit in units
            for lesson in unit["lessons"]
            if lesson["requirement_type"] == "optional"
        )
        configured = bool(
            program.get("is_published")
            and program.get("is_ready_for_qualification")
            and qualification_count > 0
        )
        return {
            "id": program["id"],
            "title": program["title"],
            "description": program.get("description") or "",
            "display_order": int(program.get("display_order") or 0),
            "is_published": bool(program.get("is_published")),
            "is_archived": bool(program.get("is_archived")),
            "is_ready_for_qualification": bool(
                program.get("is_ready_for_qualification")
            ),
            "preview": True,
            "read_only_preview": True,
            "status": "awaiting_configuration" if not configured else "in_progress",
            "progress_percent": 0,
            "required_lessons": qualification_count,
            "completed_lessons": 0,
            "qualification_lessons": qualification_count,
            "completed_qualification_lessons": 0,
            "qualification_progress_percent": 0,
            "continuing_education_lessons": ce_count,
            "completed_continuing_education_lessons": 0,
            "outstanding_continuing_education": 0,
            "overdue_continuing_education": 0,
            "optional_lessons": optional_count,
            "completed_optional_lessons": 0,
            "configured": configured,
            "awaiting_configuration": not configured,
            "units": units,
            "units_completed": [],
            "current_units": [unit for unit in units if unit["status"] == "current"],
            "upcoming_units": [unit for unit in units if unit["status"] == "upcoming"],
            "resume_lesson_id": None,
            "resume_lesson_title": None,
            "published_lessons": published_lessons,
            "draft_lessons": draft_lessons,
            "total_lessons": published_lessons + draft_lessons,
            "training_status": None,
        }

    async def _preview_program_lesson_rows(
        self, organization_id: str, program_id: str
    ) -> list[dict]:
        rows = await self.db.fetch(
            """
            SELECT l.id, l.title, l.lesson_type, l.display_order, l.created_at,
                   l.requirement_type, l.is_published, l.unit_id,
                   u.display_order AS unit_order, u.is_published AS unit_published,
                   u.is_archived AS unit_archived, u.deleted_at AS unit_deleted_at
            FROM academy_lessons l
            JOIN academy_units u ON u.id = l.unit_id
            WHERE l.organization_id = $1 AND l.program_id = $2
              AND l.deleted_at IS NULL AND l.is_archived = 0
              AND u.deleted_at IS NULL AND u.is_archived = 0
            ORDER BY u.display_order ASC, l.display_order ASC, l.created_at ASC
            """,
            organization_id,
            program_id,
        )
        return sorted(
            [dict(row) for row in rows],
            key=lambda row: (
                int(row.get("unit_order") or 0),
                _REQUIREMENT_RANK.get(row.get("requirement_type") or "qualification", 9),
                int(row.get("display_order") or 0),
                row.get("created_at") or "",
            ),
        )

    async def _build_preview_lesson_content(
        self, operator: dict, lesson: dict
    ) -> dict:
        lesson_type = lesson.get("lesson_type") or "text"
        raw_content = lesson.get("content") or ""
        instructional = self._extract_instructional(lesson_type, raw_content)
        if lesson_type == "text":
            return {
                "content": instructional["markdown"],
                "instructional": instructional,
            }
        if lesson_type == "video":
            cfg = self._parse_json_object(raw_content)
            return {
                "content": {
                    "video_url": cfg.get("video_url") or "",
                    "title": cfg.get("title") or lesson["title"],
                    "supporting_text": cfg.get("supporting_text") or "",
                },
                "instructional": instructional,
            }
        if lesson_type == "reading":
            cfg = self._parse_json_object(raw_content)
            return {
                "content": {
                    "document_title": cfg.get("document_title") or lesson["title"],
                    "document_url": cfg.get("document_url") or "",
                    "instructions": cfg.get("instructions") or "",
                },
                "instructional": instructional,
            }
        if lesson_type == "quiz":
            cfg = self._parse_json_object(raw_content)
            questions = await self._load_quiz_questions(
                lesson["id"], include_correct=False
            )
            return {
                "content": {
                    "instructions": cfg.get("instructions") or "",
                    "passing_score": int(
                        lesson.get("passing_score")
                        if lesson.get("passing_score") is not None
                        else DEFAULT_PASSING_SCORE
                    ),
                    "questions": questions,
                    "attempts": [],
                    "attempts_count": 0,
                    "best_score": None,
                    "passed_before": False,
                },
                "instructional": instructional,
            }
        cfg = self._parse_json_object(raw_content)
        env = await ensure_training_environment(
            self.db,
            operator.get("id") or operator["operator_id"],
            operator.get("organization_id"),
        )
        snapshot = await get_sandbox_snapshot(
            self.db,
            operator.get("id") or operator["operator_id"],
            env["sandbox_organization_id"],
            env.get("state") or {},
        )
        if lesson_type == "exercise":
            raw_steps = cfg.get("steps") if isinstance(cfg.get("steps"), list) else []
            steps = []
            for idx, step in enumerate(raw_steps):
                if not isinstance(step, dict):
                    continue
                steps.append(
                    {
                        "index": idx,
                        "id": step.get("id"),
                        "instruction": step.get("instruction") or "",
                        "expected_actions": step.get("expected_actions") or [],
                        "highlight": step.get("highlight"),
                    }
                )
            return {
                "content": {
                    "scenario": cfg.get("scenario") or "",
                    "steps": steps,
                    "total_steps": len(steps),
                    "current_step_index": 0,
                    "completed": False,
                    "started_at": None,
                    "completed_at": None,
                    "configured": bool(steps),
                    "sandbox": snapshot,
                },
                "instructional": instructional,
            }
        outcomes = []
        raw_outcomes = (
            cfg.get("required_outcomes")
            if isinstance(cfg.get("required_outcomes"), list)
            else []
        )
        for idx, outcome in enumerate(raw_outcomes):
            if not isinstance(outcome, dict):
                continue
            outcomes.append(
                {
                    "id": outcome.get("id") or f"outcome_{idx + 1}",
                    "description": outcome.get("description") or "",
                }
            )
        return {
            "content": {
                "scenario": cfg.get("scenario") or "",
                "outcomes": outcomes,
                "required_outcomes": len(outcomes),
                "configured": bool((cfg.get("scenario") or "").strip() and outcomes),
                "attempts_count": 0,
                "attempts": [],
                "sandbox": snapshot,
            },
            "instructional": instructional,
        }

    async def admin_preview_lesson(
        self, operator: dict, organization_id: str, lesson_id: str
    ) -> dict:
        row = await self.db.fetchrow(
            """
            SELECT l.id, l.organization_id, l.program_id, l.unit_id,
                   l.title, l.description, l.display_order, l.lesson_type,
                   l.content, l.completion_requirement, l.passing_score,
                   l.prerequisite_lesson_id, l.requirement_type, l.is_published,
                   l.deadline_mode, l.deadline_date, l.deadline_days,
                   l.assign_to_future_enrollees,
                   l.is_archived, l.estimated_minutes, l.created_at, l.updated_at,
                   u.title AS unit_title, u.description AS unit_description,
                   u.display_order AS unit_order, u.is_published AS unit_published,
                   u.is_archived AS unit_archived, u.created_at AS unit_created_at,
                   p.title AS program_title, p.description AS program_description,
                   p.display_order AS program_order,
                   p.is_published AS program_is_published,
                   p.is_archived AS program_is_archived,
                   p.is_ready_for_qualification AS program_is_ready
            FROM academy_lessons l
            JOIN academy_units u ON u.id = l.unit_id
            JOIN academy_programs p ON p.id = l.program_id
            WHERE l.id = $1 AND l.organization_id = $2 AND l.deleted_at IS NULL
              AND u.deleted_at IS NULL AND p.deleted_at IS NULL
            """,
            lesson_id,
            organization_id,
        )
        if not row:
            raise AcademyNotFound("Training lesson not found.")
        lesson = dict(row)
        program = {
            "id": lesson["program_id"],
            "title": lesson["program_title"],
            "description": lesson.get("program_description") or "",
            "display_order": int(lesson.get("program_order") or 0),
            "is_published": bool(lesson.get("program_is_published")),
            "is_archived": bool(lesson.get("program_is_archived")),
            "is_ready_for_qualification": bool(lesson.get("program_is_ready")),
        }
        unit = {
            "id": lesson["unit_id"],
            "title": lesson.get("unit_title") or "",
            "description": lesson.get("unit_description") or "",
            "display_order": int(lesson.get("unit_order") or 0),
            "is_published": bool(lesson.get("unit_published")),
            "is_draft": not bool(lesson.get("unit_published")),
        }
        nav_rows = await self._preview_program_lesson_rows(
            organization_id, lesson["program_id"]
        )
        index = next(
            (i for i, item in enumerate(nav_rows) if item["id"] == lesson_id), None
        )
        to_ref = lambda item: {  # noqa: E731
            "id": item["id"],
            "title": item["title"],
            "lesson_type": item.get("lesson_type"),
            "is_published": bool(item.get("is_published")),
            "is_draft": not bool(item.get("is_published")),
        }
        previous = (
            to_ref(nav_rows[index - 1]) if index is not None and index > 0 else None
        )
        following = (
            to_ref(nav_rows[index + 1])
            if index is not None and index + 1 < len(nav_rows)
            else None
        )
        content_payload = await self._build_preview_lesson_content(operator, lesson)
        requirement = lesson.get("requirement_type") or "qualification"
        return {
            "id": lesson["id"],
            "title": lesson["title"],
            "description": lesson.get("description") or "",
            "lesson_type": lesson.get("lesson_type") or "text",
            "display_order": int(lesson.get("display_order") or 0),
            "requirement_type": requirement,
            "requirement_type_label": REQUIREMENT_TYPE_LABELS.get(
                requirement, requirement.title()
            ),
            "effective_requirement_type": requirement,
            "effective_requirement_type_label": REQUIREMENT_TYPE_LABELS.get(
                requirement, requirement.title()
            ),
            "qualification_retained": False,
            "assignment_id": None,
            "deadline_mode": lesson.get("deadline_mode") or "none",
            "deadline_at": None,
            "is_overdue": False,
            "training_state": "not_started",
            "estimated_minutes": lesson.get("estimated_minutes"),
            "completion_requirement": lesson.get("completion_requirement"),
            "passing_score": lesson.get("passing_score"),
            "prerequisite_lesson_id": lesson.get("prerequisite_lesson_id"),
            "unit": unit,
            "program": program,
            "is_published": bool(lesson.get("is_published")),
            "is_draft": not bool(lesson.get("is_published")),
            "preview": True,
            "read_only_preview": True,
            "is_locked": False,
            "lock_reason": None,
            "is_available": True,
            "is_completed": False,
            "in_progress": False,
            "completion": {
                "status": "not_started",
                "completed_at": None,
                "completion_method": None,
                "score_percent": None,
            },
            "previous_lesson": previous,
            "next_lesson": following,
            "training_status": None,
            **content_payload,
        }

    async def admin_preview_workspace(
        self, operator: dict, organization_id: str, lesson_id: str
    ) -> dict:
        row = await self.db.fetchrow(
            """
            SELECT l.id, l.title, l.lesson_type, l.content, l.unit_id, l.program_id,
                   u.title AS unit_title, u.description AS unit_description,
                   u.display_order AS unit_order,
                   p.title AS program_title, p.description AS program_description,
                   p.display_order AS program_order,
                   p.is_published AS program_is_published,
                   p.is_archived AS program_is_archived
            FROM academy_lessons l
            JOIN academy_units u ON u.id = l.unit_id
            JOIN academy_programs p ON p.id = l.program_id
            WHERE l.id = $1 AND l.organization_id = $2 AND l.deleted_at IS NULL
            """,
            lesson_id,
            organization_id,
        )
        if not row:
            raise AcademyNotFound("Training lesson not found.")
        lesson = dict(row)
        lesson_type = lesson.get("lesson_type")
        if lesson_type not in ("exercise", "assessment"):
            raise AcademyValidationError(
                "This lesson is not a practical exercise or assessment."
            )
        cfg = self._parse_json_object(lesson.get("content") or "")
        env = await ensure_training_environment(
            self.db, operator.get("id") or operator["operator_id"], organization_id
        )
        snapshot = await get_sandbox_snapshot(
            self.db,
            operator.get("id") or operator["operator_id"],
            env["sandbox_organization_id"],
            env.get("state") or {},
        )
        workspace: dict = {
            "lesson_id": lesson["id"],
            "lesson_type": lesson_type,
            "title": lesson["title"],
            "program": {
                "id": lesson["program_id"],
                "title": lesson["program_title"],
                "description": lesson.get("program_description") or "",
                "display_order": int(lesson.get("program_order") or 0),
                "is_published": bool(lesson.get("program_is_published")),
                "is_archived": bool(lesson.get("program_is_archived")),
            },
            "unit": {
                "id": lesson["unit_id"],
                "title": lesson.get("unit_title") or "",
                "description": lesson.get("unit_description") or "",
                "display_order": int(lesson.get("unit_order") or 0),
            },
            "is_completed": False,
            "completion": {
                "status": "not_started",
                "completed_at": None,
                "score_percent": None,
            },
            "sandbox": snapshot,
            "preview": True,
            "read_only_preview": True,
            "training_status": self._public_status(
                await self._compute_status(operator, persist=False)
            ),
        }
        if lesson_type == "exercise":
            raw_steps = cfg.get("steps") if isinstance(cfg.get("steps"), list) else []
            steps = []
            for idx, step in enumerate(raw_steps):
                if not isinstance(step, dict):
                    continue
                steps.append(
                    {
                        "index": idx,
                        "id": step.get("id"),
                        "instruction": step.get("instruction") or "",
                        "expected_actions": step.get("expected_actions") or [],
                        "highlight": step.get("highlight"),
                    }
                )
            workspace.update(
                {
                    "scenario": cfg.get("scenario") or "",
                    "steps": steps,
                    "total_steps": len(steps),
                    "current_step_index": 0,
                    "current_step": steps[0] if steps else None,
                    "steps_completed": 0,
                    "completed": False,
                    "started_at": None,
                    "completed_at": None,
                    "configured": bool(steps),
                }
            )
        else:
            outcomes = []
            raw_outcomes = (
                cfg.get("required_outcomes")
                if isinstance(cfg.get("required_outcomes"), list)
                else []
            )
            for idx, outcome in enumerate(raw_outcomes):
                if not isinstance(outcome, dict):
                    continue
                outcomes.append(
                    {
                        "id": outcome.get("id") or f"outcome_{idx + 1}",
                        "description": outcome.get("description") or "",
                    }
                )
            workspace.update(
                {
                    "scenario": cfg.get("scenario") or "",
                    "outcomes": outcomes,
                    "required_outcomes": len(outcomes),
                    "configured": bool((cfg.get("scenario") or "").strip() and outcomes),
                    "attempts_count": 0,
                }
            )
        return workspace
