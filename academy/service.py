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
from datetime import datetime, timezone
from typing import Any, Optional

from academy.constants import (
    COMPLETION_REQUIREMENTS,
    DEFAULT_PASSING_SCORE,
    LESSON_TYPES,
    SANDBOX_AGENT_NURTURE_LIST_KEY,
    SUPPORTED_ACTIONS,
    SUPPORTED_OUTCOME_VALIDATORS,
    TRAINING_STATUS_LABELS,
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
                   training_retraining_required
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
                   l.prerequisite_lesson_id, l.is_required, l.is_published,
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
                   l.prerequisite_lesson_id, l.is_required, l.is_published,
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
    ) -> dict:
        """Build employee-visible units/lessons with completion + lock state."""
        published = [
            lesson
            for lesson in curriculum
            if self._lesson_published(program, lesson) and not lesson.get("is_archived")
        ]
        required_published = [lesson for lesson in published if lesson.get("is_required")]
        completed_ids = {
            lesson["id"]
            for lesson in published
            if self._is_completed(progress_map, lesson["id"], cycle)
        }
        lesson_by_id = {lesson["id"]: lesson for lesson in published}

        units_by_id: dict[str, dict] = {}
        unit_order: list[str] = []
        for lesson in published:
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

        units: list[dict] = []
        for uid in unit_order:
            unit = units_by_id[uid]
            unit_lessons = unit["lessons"]
            unit_completion_basis = (
                [l for l in unit_lessons if l.get("is_required")] or unit_lessons
            )
            previous_lesson: Optional[dict] = None
            lesson_views: list[dict] = []
            for lesson in unit_lessons:
                progress_row = progress_map.get((lesson["id"], cycle)) or {}
                is_completed = progress_row.get("status") == "completed"
                in_progress = (
                    progress_row.get("status") == "in_progress"
                    and not is_completed
                )
                lock_reason: Optional[str] = None
                prereq_id = lesson.get("prerequisite_lesson_id")
                if prereq_id:
                    prereq = lesson_by_id.get(prereq_id)
                    if prereq and prereq["id"] not in completed_ids:
                        lock_reason = f'Complete "{prereq["title"]}" first.'
                elif previous_lesson is not None and previous_lesson["id"] not in completed_ids:
                    lock_reason = f'Complete "{previous_lesson["title"]}" first.'
                is_locked = bool(lock_reason) and not is_completed
                available = is_completed or not is_locked
                lesson_views.append(
                    {
                        "id": lesson["id"],
                        "unit_id": uid,
                        "title": lesson["title"],
                        "description": lesson.get("description") or "",
                        "display_order": int(lesson.get("display_order") or 0),
                        "lesson_type": lesson.get("lesson_type") or "text",
                        "completion_requirement": lesson.get("completion_requirement"),
                        "passing_score": lesson.get("passing_score"),
                        "is_required": bool(lesson.get("is_required")),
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
                previous_lesson = lesson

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
                        1 for l in unit_lessons if l.get("is_required")
                    ),
                    "completed_lessons": sum(
                        1
                        for l in unit_lessons
                        if l.get("is_required") and l["id"] in completed_ids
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

        required_count = len(required_published)
        completed_required = sum(
            1 for lesson in required_published if lesson["id"] in completed_ids
        )
        configured = bool(
            program.get("is_published")
            and not program.get("is_archived")
            and required_count > 0
        )
        if required_count:
            progress_percent = (
                100
                if completed_required >= required_count
                else round(100 * completed_required / required_count)
            )
        else:
            progress_percent = 0

        resume_lesson: Optional[dict] = None
        in_progress_candidates = [
            lesson
            for unit in units
            for lesson in unit["lessons"]
            if lesson["in_progress"]
            and lesson["is_available"]
            and not lesson["is_completed"]
        ]
        incomplete_candidates = [
            lesson
            for unit in units
            for lesson in unit["lessons"]
            if lesson["is_required"]
            and lesson["is_available"]
            and not lesson["is_completed"]
        ]
        if in_progress_candidates:
            resume_lesson = in_progress_candidates[0]
        elif incomplete_candidates:
            resume_lesson = incomplete_candidates[0]
        else:
            any_incomplete = [
                lesson
                for unit in units
                for lesson in unit["lessons"]
                if lesson["is_available"] and not lesson["is_completed"]
            ]
            if any_incomplete:
                resume_lesson = any_incomplete[0]

        return {
            "units": units,
            "units_completed": [u for u in units if u["status"] == "completed"],
            "current_units": [u for u in units if u["status"] == "current"],
            "upcoming_units": [u for u in units if u["status"] == "upcoming"],
            "required_lessons": required_count,
            "completed_lessons": completed_required,
            "progress_percent": progress_percent,
            "configured": configured,
            "is_complete": configured and completed_required >= required_count,
            "resume_lesson_id": resume_lesson["id"] if resume_lesson else None,
            "resume_lesson_title": resume_lesson["title"] if resume_lesson else None,
            "resume_lesson_type": resume_lesson["lesson_type"] if resume_lesson else None,
        }

    def _public_status(self, state: dict) -> dict:
        return {
            key: value
            for key, value in state.items()
            if not key.startswith("_")
        }

    # ── Qualification / status computation ──────────────────────────────

    async def _load_required_enrollments(
        self, operator_id: str, organization_id: str
    ) -> list[dict]:
        rows = await self.db.fetch(
            """
            SELECT e.id AS enrollment_id, e.program_id, e.cycle, e.is_required,
                   e.completed_at, e.assigned_at,
                   p.title, p.description, p.display_order, p.is_published,
                   p.is_archived, p.created_at AS program_created_at
            FROM academy_enrollments e
            JOIN academy_programs p ON p.id = e.program_id
            WHERE e.operator_id = $1 AND e.organization_id = $2
              AND e.deleted_at IS NULL AND e.is_required = 1
              AND p.organization_id = $2
              AND p.deleted_at IS NULL AND p.is_archived = 0
            ORDER BY p.display_order ASC, p.created_at ASC
            """,
            operator_id,
            organization_id,
        )
        return [dict(row) for row in rows]

    async def _record_qualified(
        self,
        operator: dict,
        entries: list[dict],
        now: str,
    ) -> None:
        organization_id = operator.get("organization_id")
        operator_id = operator["id"]
        await self.db.execute(
            """
            UPDATE operators
            SET training_qualified_at = $2,
                training_retraining_required = 0
            WHERE id = $1
            """,
            operator_id,
            now,
        )
        for entry in entries:
            program = entry["program"]
            if not (
                program.get("is_published")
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
            "Qualified after completing all mandatory published training.",
        )
        operator["training_qualified_at"] = now
        operator["training_retraining_required"] = 0

    async def _compute_status(
        self,
        operator: dict,
        *,
        persist: bool = True,
    ) -> dict:
        organization_id = operator.get("organization_id")
        operator_id = operator["id"]
        training_required = bool(operator.get("training_required", 0))
        role = operator.get("role") or "employee"
        qualified_at = operator.get("training_qualified_at")
        retraining_required = bool(operator.get("training_retraining_required", 0))

        entries: list[dict] = []
        if training_required:
            enrollments = await self._load_required_enrollments(
                operator_id, organization_id
            )
            program_ids = [row["program_id"] for row in enrollments]
            curricula = await self._load_all_program_curricula(
                organization_id, program_ids
            )
            progress_map = await self._load_progress_map(operator_id, organization_id)
            for row in enrollments:
                program = {
                    "id": row["program_id"],
                    "title": row["title"],
                    "description": row.get("description") or "",
                    "display_order": int(row.get("display_order") or 0),
                    "is_published": bool(row.get("is_published")),
                    "is_archived": bool(row.get("is_archived")),
                    "created_at": row.get("program_created_at"),
                }
                curriculum = curricula.get(row["program_id"], [])
                cycle = int(row["cycle"])
                published_required = [
                    lesson
                    for lesson in curriculum
                    if self._lesson_published(program, lesson)
                    and lesson.get("is_required")
                    and not lesson.get("is_archived")
                ]
                completed = [
                    lesson
                    for lesson in published_required
                    if self._is_completed(progress_map, lesson["id"], cycle)
                ]
                entries.append(
                    {
                        "program": program,
                        "enrollment_id": row["enrollment_id"],
                        "cycle": cycle,
                        "completed_at": row.get("completed_at"),
                        "curriculum": curriculum,
                        "progress_map": progress_map,
                        "required_lessons": [l["id"] for l in published_required],
                        "required_count": len(published_required),
                        "completed_count": len(completed),
                    }
                )

        required_total = sum(entry["required_count"] for entry in entries)
        completed_total = sum(entry["completed_count"] for entry in entries)
        configured = bool(entries) and all(
            entry["required_count"] > 0 for entry in entries
        )
        all_complete = (
            configured
            and required_total > 0
            and completed_total >= required_total
        )
        qualified_current = bool(qualified_at) and not retraining_required
        now = self._now()

        if not training_required:
            status = "not_required"
            restricted = False
            qualified = False
            completion_percent = 0
            awaiting_configuration = False
        elif all_complete:
            if not qualified_current:
                if persist:
                    await self._record_qualified(operator, entries, now)
                qualified_at = now
                retraining_required = False
            status = "completed"
            restricted = False
            qualified = True
            completion_percent = 100
            awaiting_configuration = False
        elif retraining_required:
            status = "retraining_required"
            restricted = is_training_restricted(
                role, True, qualified_at, True
            )
            qualified = False
            completion_percent = (
                round(100 * completed_total / required_total)
                if configured and required_total
                else 0
            )
            awaiting_configuration = not configured
        elif qualified_current:
            status = "completed"
            restricted = False
            qualified = True
            completion_percent = 100
            awaiting_configuration = False
        elif not configured:
            status = "awaiting_configuration"
            restricted = role != "admin"
            qualified = False
            completion_percent = 0
            awaiting_configuration = True
        elif completed_total == 0:
            status = "not_started"
            restricted = role != "admin"
            qualified = False
            completion_percent = 0
            awaiting_configuration = False
        else:
            status = "in_progress"
            restricted = role != "admin"
            qualified = False
            completion_percent = round(100 * completed_total / required_total)
            awaiting_configuration = False

        status_label = TRAINING_STATUS_LABELS[status]
        if status == "in_progress":
            status_label = f"In Progress — {completion_percent}%"

        program_summaries = []
        for entry in entries:
            program = entry["program"]
            required_count = entry["required_count"]
            completed_count = entry["completed_count"]
            if required_count == 0 or not program.get("is_published"):
                program_status = "awaiting_configuration"
                program_percent = 0
            elif completed_count >= required_count:
                program_status = "completed"
                program_percent = 100
            elif completed_count == 0:
                program_status = "not_started"
                program_percent = 0
            else:
                program_status = "in_progress"
                program_percent = round(100 * completed_count / required_count)
            program_summaries.append(
                {
                    "id": program["id"],
                    "title": program["title"],
                    "description": program.get("description") or "",
                    "display_order": program["display_order"],
                    "is_published": program["is_published"],
                    "enrollment_id": entry["enrollment_id"],
                    "cycle": entry["cycle"],
                    "required_lessons": required_count,
                    "completed_lessons": completed_count,
                    "progress_percent": program_percent,
                    "status": program_status,
                    "configured": required_count > 0
                    and bool(program.get("is_published")),
                    "completed_at": entry.get("completed_at"),
                }
            )

        return {
            "operator_id": operator_id,
            "training_required": training_required,
            "status": status,
            "status_label": status_label,
            "completion_percent": completion_percent,
            "awaiting_configuration": awaiting_configuration,
            "restricted": restricted,
            "qualified": qualified,
            "qualified_at": qualified_at,
            "retraining_required": retraining_required,
            "required_lessons": required_total,
            "completed_lessons": completed_total,
            "configured": configured,
            "programs": program_summaries,
            "_entries": entries,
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

    async def get_training_home(
        self, operator_id: str, organization_id: str
    ) -> dict:
        await self._ensure_curriculum(organization_id)
        operator = await self._load_operator(operator_id, organization_id)
        state = await self._compute_status(operator, persist=True)
        programs: list[dict] = []
        resume_lesson_id: Optional[str] = None
        resume_program_id: Optional[str] = None
        for entry in state["_entries"]:
            built = self._build_program_units(
                entry["program"],
                entry["curriculum"],
                entry["progress_map"],
                entry["cycle"],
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
                "required_lessons": built["required_lessons"],
                "completed_lessons": built["completed_lessons"],
                "progress_percent": built["progress_percent"],
                "configured": built["configured"],
            }
            programs.append(program_view)
            if not resume_lesson_id and built["resume_lesson_id"]:
                resume_lesson_id = built["resume_lesson_id"]
                resume_program_id = entry["program"]["id"]

        result = self._public_status(state)
        result.update(
            {
                "programs": programs,
                "resume_lesson_id": resume_lesson_id,
                "resume_program_id": resume_program_id,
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
                   is_archived, created_at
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
        built = self._build_program_units(program, curriculum, progress_map, cycle)
        state = await self._compute_status(operator, persist=True)
        summary = next(
            (p for p in state["programs"] if p["id"] == program_id), None
        ) or {
            "status": "awaiting_configuration"
            if not built["configured"]
            else ("completed" if built["is_complete"] else "in_progress"),
        }
        return {
            "id": program["id"],
            "title": program["title"],
            "description": program["description"],
            "display_order": int(program.get("display_order") or 0),
            "is_published": program["is_published"],
            "enrollment_id": enrollment["id"] if enrollment else None,
            "cycle": cycle,
            "status": summary.get("status"),
            "progress_percent": built["progress_percent"],
            "required_lessons": built["required_lessons"],
            "completed_lessons": built["completed_lessons"],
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
        operator_id = operator["id"]
        is_admin = role == "admin"
        row = await self.db.fetchrow(
            """
            SELECT l.id, l.organization_id, l.program_id, l.unit_id,
                   l.title, l.description, l.display_order, l.lesson_type,
                   l.content, l.completion_requirement, l.passing_score,
                   l.prerequisite_lesson_id, l.is_required, l.is_published,
                   l.is_archived, l.estimated_minutes, l.created_at, l.updated_at,
                   u.title AS unit_title, u.description AS unit_description,
                   u.display_order AS unit_order, u.is_published AS unit_published,
                   u.is_archived AS unit_archived, u.deleted_at AS unit_deleted_at,
                   p.title AS program_title, p.description AS program_description,
                   p.display_order AS program_order,
                   p.is_published AS program_is_published,
                   p.is_archived AS program_is_archived,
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
        built = self._build_program_units(program, curriculum, progress_map, cycle)
        built_lesson = None
        for unit_view in built["units"]:
            for candidate in unit_view["lessons"]:
                if candidate["id"] == lesson_id:
                    built_lesson = candidate
                    break
            if built_lesson:
                break

        progress_row = dict(progress_map.get((lesson_id, cycle)) or {})
        is_completed = progress_row.get("status") == "completed"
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

        if lesson_type == "text":
            return {"content": raw_content}

        if lesson_type == "video":
            cfg = self._parse_json_object(raw_content)
            return {
                "content": {
                    "video_url": cfg.get("video_url") or "",
                    "title": cfg.get("title") or lesson["title"],
                    "supporting_text": cfg.get("supporting_text") or "",
                }
            }

        if lesson_type == "reading":
            cfg = self._parse_json_object(raw_content)
            return {
                "content": {
                    "document_title": cfg.get("document_title") or lesson["title"],
                    "document_url": cfg.get("document_url") or "",
                    "instructions": cfg.get("instructions") or "",
                }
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
                operator["id"],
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
                }
            }

        # Practical exercise / independent assessment: expose the isolated
        # sandbox workspace snapshot but never the validation rules.
        cfg = self._parse_json_object(raw_content)
        env = await ensure_training_environment(
            self.db, operator["id"], organization_id
        )
        snapshot = await get_sandbox_snapshot(
            self.db,
            operator["id"],
            env["sandbox_organization_id"],
            env.get("state") or {},
        )
        if lesson_type == "exercise":
            progress = await self._get_exercise_progress(
                operator["id"], lesson["id"], cycle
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
                }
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
            operator["id"],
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
            operator["id"],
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
            }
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
            ordered = curriculum
        else:
            ordered = [
                lesson
                for lesson in curriculum
                if self._lesson_published(ctx["program"], lesson)
            ]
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
        progress_status = (
            "completed"
            if progress.get("status") == "completed"
            else ("in_progress" if progress.get("status") == "in_progress" else "not_started")
        )
        if ctx["is_admin"] and not progress.get("status"):
            progress_status = "not_started"
        status_state = await self._compute_status(
            ctx["operator"], persist=False
        )
        enrichment = {}
        if "content" in content_payload:
            enrichment["content"] = content_payload["content"]
        return {
            "id": lesson["id"],
            "title": lesson["title"],
            "description": lesson.get("description") or "",
            "lesson_type": lesson.get("lesson_type") or "text",
            "display_order": int(lesson.get("display_order") or 0),
            "is_required": bool(lesson.get("is_required")),
            "estimated_minutes": lesson.get("estimated_minutes"),
            "completion_requirement": lesson.get("completion_requirement"),
            "passing_score": lesson.get("passing_score"),
            "prerequisite_lesson_id": lesson.get("prerequisite_lesson_id"),
            "unit": ctx["unit"],
            "program": ctx["program"],
            "is_published": bool(lesson.get("is_published")),
            "preview": bool(ctx["is_admin"]),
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
            operator["id"],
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
            operator["id"],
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
            operator["id"],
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
                operator["id"],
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
            operator["id"],
            lesson_id,
            cycle,
            now,
        )
        progress = await self._get_exercise_progress(
            operator["id"], lesson_id, cycle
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
        operator_id = operator["id"]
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
            self.db, operator["id"], organization_id
        )
        snapshot = await get_sandbox_snapshot(
            self.db, operator["id"], env["sandbox_organization_id"], env.get("state") or {}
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
                operator["id"], lesson["id"], cycle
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
                operator["id"],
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
            self.db, operator["id"], operator["organization_id"]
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
            operator["id"],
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
                operator["id"],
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
                operator["id"],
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
            self.db, operator["id"], operator["organization_id"]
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
                operator["id"],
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
            self.db, operator["id"], operator["organization_id"]
        )
        state = env.get("state") or {}
        validation_context = await self._build_validation_context(
            operator["id"],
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
            operator["id"],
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
                   p.is_published, p.is_archived, p.created_at, p.updated_at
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
                   prerequisite_lesson_id, is_required, is_published,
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
            "is_required": bool(lesson.get("is_required")),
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
                   prerequisite_lesson_id, is_required, is_published,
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
        program_id = str(uuid.uuid4())
        now = self._now()
        await self.db.execute(
            """
            INSERT INTO academy_programs (
                id, organization_id, title, description, display_order,
                is_published, is_archived, created_at, updated_at, deleted_at
            )
            VALUES ($1, $2, $3, $4, $5, $6, 0, $7, $7, NULL)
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

    async def admin_update_program(
        self, organization_id: str, program_id: str, payload
    ) -> dict:
        existing = await self.db.fetchrow(
            "SELECT id FROM academy_programs WHERE id = $1 AND organization_id = $2 AND deleted_at IS NULL",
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
        if has_title or has_description or has_display_order or has_published or has_archived:
            await self.db.execute(
                """
                UPDATE academy_programs
                SET title = CASE WHEN $3 THEN $4 ELSE title END,
                    description = CASE WHEN $5 THEN $6 ELSE description END,
                    display_order = CASE WHEN $7 THEN $8 ELSE display_order END,
                    is_published = CASE WHEN $9 THEN $10 ELSE is_published END,
                    is_archived = CASE WHEN $11 THEN $12 ELSE is_archived END,
                    updated_at = $13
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
                   prerequisite_lesson_id, is_required, is_published,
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

    async def admin_create_lesson(
        self, organization_id: str, payload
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
        lesson_id = str(uuid.uuid4())
        now = self._now()
        await self.db.execute(
            """
            INSERT INTO academy_lessons (
                id, organization_id, program_id, unit_id, title, description,
                display_order, lesson_type, content, completion_requirement,
                passing_score, prerequisite_lesson_id, is_required,
                is_published, is_archived, estimated_minutes,
                created_at, updated_at, deleted_at
            )
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13,
                    $14, 0, $15, $16, $16, NULL)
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
            1 if payload.is_required else 0,
            1 if payload.is_published else 0,
            payload.estimated_minutes,
            now,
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
        self, organization_id: str, lesson_id: str, payload
    ) -> dict:
        existing = await self.db.fetchrow(
            """
            SELECT id, program_id, unit_id, title, description, display_order,
                   lesson_type, content, completion_requirement, passing_score,
                   prerequisite_lesson_id, is_required, is_published,
                   is_archived, estimated_minutes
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
        has_required = "is_required" in data and data["is_required"] is not None
        has_published = "is_published" in data and data["is_published"] is not None
        has_archived = "is_archived" in data and data["is_archived"] is not None
        has_estimated = "estimated_minutes" in data
        title_value = data["title"].strip() if has_title else None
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
                has_required,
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
                    is_required = CASE WHEN $22 THEN $23 ELSE is_required END,
                    is_published = CASE WHEN $24 THEN $25 ELSE is_published END,
                    is_archived = CASE WHEN $26 THEN $27 ELSE is_archived END,
                    estimated_minutes = CASE WHEN $28 THEN $29 ELSE estimated_minutes END,
                    updated_at = $30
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
                has_required,
                1 if data.get("is_required") else 0,
                has_published,
                1 if data.get("is_published") else 0,
                has_archived,
                1 if data.get("is_archived") else 0,
                has_estimated,
                data.get("estimated_minutes"),
                self._now(),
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
                   training_retraining_required
            FROM operators
            WHERE organization_id = $1 AND deleted_at IS NULL
            ORDER BY LOWER(COALESCE(last_name, '')), LOWER(username)
            """,
            organization_id,
        )
        result = []
        for row in rows:
            operator = dict(row)
            state = await self._compute_status(operator, persist=False)
            display = (
                f"{operator.get('first_name') or ''} {operator.get('last_name') or ''}".strip()
                or operator["username"]
            )
            result.append(
                {
                    "id": operator["id"],
                    "username": operator["username"],
                    "display_name": display,
                    "email": operator.get("email"),
                    "role": operator["role"],
                    "is_active": bool(operator.get("is_active", 1)),
                    "training_required": state["training_required"],
                    "training_status": state["status"],
                    "training_status_label": state["status_label"],
                    "training_completion_percent": state["completion_percent"],
                    "training_qualified_at": state["qualified_at"],
                    "training_retraining_required": state["retraining_required"],
                    "training_awaiting_configuration": state["awaiting_configuration"],
                    "training_restricted": state["restricted"],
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

        assigned_programs = []
        outstanding_lessons = []
        for entry in state["_entries"]:
            built = self._build_program_units(
                entry["program"],
                entry["curriculum"],
                entry["progress_map"],
                entry["cycle"],
            )
            summary = next(
                (p for p in state["programs"] if p["id"] == entry["program"]["id"]),
                {},
            )
            assigned_programs.append(
                {
                    **summary,
                    "units": built["units"],
                    "units_completed": built["units_completed"],
                    "current_units": built["current_units"],
                    "upcoming_units": built["upcoming_units"],
                    "units_total": len(built["units"]),
                }
            )
            for unit in built["units"]:
                for lesson in unit["lessons"]:
                    if lesson["is_required"] and not lesson["is_completed"]:
                        outstanding_lessons.append(
                            {
                                "id": lesson["id"],
                                "title": lesson["title"],
                                "lesson_type": lesson["lesson_type"],
                                "program_id": entry["program"]["id"],
                                "program_title": entry["program"]["title"],
                                "unit_id": unit["id"],
                                "unit_title": unit["title"],
                                "locked": lesson["is_locked"],
                                "lock_reason": lesson["lock_reason"],
                            }
                        )

        program_rows = await self.db.fetch(
            """
            SELECT id, title, description, display_order, is_published, is_archived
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

        display_name = (
            f"{operator.get('first_name') or ''} {operator.get('last_name') or ''}".strip()
            or operator["username"]
        )
        return {
            "employee": {
                "id": operator["id"],
                "username": operator["username"],
                "display_name": display_name,
                "email": operator.get("email"),
                "first_name": operator.get("first_name"),
                "last_name": operator.get("last_name"),
                "role": operator["role"],
                "is_active": bool(operator.get("is_active", 1)),
                "training_required": state["training_required"],
                "training_qualified_at": state["qualified_at"],
                "training_retraining_required": state["retraining_required"],
            },
            "training_status": self._public_status(state),
            "assigned_programs": assigned_programs,
            "available_programs": available_programs,
            "completed_lessons": [
                row for row in lesson_progress_history if row["status"] == "completed"
            ],
            "outstanding_lessons": outstanding_lessons,
            "lesson_progress_history": lesson_progress_history,
            "quiz_attempts": quiz_attempts,
            "assessment_attempts": assessment_attempts,
            "exercise_progress": exercise_progress,
            "qualification_history": qualification_history,
        }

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

        existing_training_required = bool(operator.get("training_required", 0))
        if training_required is not None:
            new_training_required = bool(training_required)
        elif desired_ids and not existing_training_required:
            new_training_required = True
        else:
            new_training_required = existing_training_required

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

        # Qualification changes require deliberate completion of newly assigned
        # programs; previous qualification rows remain in history.
        clear_qualification = bool(added_programs) or (
            new_training_required and not existing_training_required
        )
        if not new_training_required:
            await self.db.execute(
                """
                UPDATE operators
                SET training_required = 0,
                    training_retraining_required = 0
                WHERE id = $1
                """,
                operator_id,
            )
        elif clear_qualification:
            await self.db.execute(
                """
                UPDATE operators
                SET training_required = 1,
                    training_qualified_at = NULL,
                    training_retraining_required = 0
                WHERE id = $1
                """,
                operator_id,
            )
        elif new_training_required != existing_training_required:
            await self.db.execute(
                "UPDATE operators SET training_required = 1 WHERE id = $1",
                operator_id,
            )

        # Re-evaluate and persist qualification state after enrollment changes.
        fresh_operator = await self._load_operator(operator_id, organization_id)
        await self._compute_status(fresh_operator, persist=True)
        return await self.admin_get_employee_detail(operator_id, organization_id)

    async def admin_require_retraining(
        self,
        operator_id: str,
        organization_id: str,
        *,
        note: Optional[str] = None,
        actor_operator_id: Optional[str] = None,
    ) -> dict:
        operator = await self._load_operator(operator_id, organization_id)
        now = self._now()
        await self.db.execute(
            """
            UPDATE academy_enrollments
            SET cycle = cycle + 1, completed_at = NULL
            WHERE operator_id = $1 AND organization_id = $2 AND deleted_at IS NULL
            """,
            operator_id,
            organization_id,
        )
        await self.db.execute(
            """
            UPDATE operators
            SET training_required = 1,
                training_retraining_required = 1
            WHERE id = $1
            """,
            operator_id,
        )
        await reset_training_environment(self.db, operator_id, organization_id)
        # Preserve previous results: old cycle progress/completions/attempts
        # remain in place and are shown in the employee detail history.
        return await self.admin_get_employee_detail(operator_id, organization_id)
