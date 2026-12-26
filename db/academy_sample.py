"""
backend/db/academy_sample.py

Development-only sample curriculum fixture for validating the DBA Academy
learning experience (Phase 2): persistent classroom navigation, flexible
instructional content, completion activities, prerequisites, progress and
administrator preview.

The sample is an isolated, clearly labelled development placeholder:

- It is created as an unpublished draft and NEVER declared ready for
  qualification.
- It is not assigned to any employee unless a developer explicitly passes an
  operator id (the seed script's --activate-for flag).
- It contains no fabricated company policies, SOPs, scripts, Confluence page
  URLs or company videos. External references use clearly labelled
  example.com documentation placeholders and a public CC0 sample video clip.

Deterministic uuid5 ids keep the fixture idempotent and easy to clean up.
"""

from __future__ import annotations

import json
import uuid
from datetime import datetime, timezone

from academy.constants import DEFAULT_PASSING_SCORE
from db.academy_seed import poc_exercise_config

SAMPLE_PROGRAM_KEY = "academy-experience-sample"
SAMPLE_UNIT_KEY = "company-fundamentals-sample"
SAMPLE_VIDEO_URL = "https://media.w3.org/2010/05/sintel/trailer.mp4"
SAMPLE_READING_URL = "https://example.com/development-placeholder-reading"

_NAMESPACE = uuid.UUID("6f9619ff-8b86-d011-b42d-00c04fc964ff")


def sample_id(organization_id: str, kind: str, key: str) -> str:
    return str(
        uuid.uuid5(
            _NAMESPACE,
            f"dba-academy-sample:{organization_id}:{kind}:{key}",
        )
    )


def sample_curriculum_definition() -> dict:
    """Pure data definition of the illustrative Company Fundamentals sample unit."""
    return {
        "key": SAMPLE_PROGRAM_KEY,
        "title": "Academy Experience Sample (Development Placeholder)",
        "description": (
            "Development-only sample curriculum used to validate the Academy "
            "learning experience. Not official company training. Created as an "
            "unpublished draft and never ready for qualification."
        ),
        "units": [
            {
                "key": SAMPLE_UNIT_KEY,
                "title": "Company Fundamentals (Sample)",
                "description": (
                    "Illustrative development placeholder unit. Replace with "
                    "official authored curriculum during content development."
                ),
                "lessons": [
                    {
                        "key": "formatted-instructional",
                        "title": "Sample Lesson 1: Formatted Instructional Content",
                        "description": (
                            "Development placeholder demonstrating formatted "
                            "instructional material and manual completion."
                        ),
                        "lesson_type": "text",
                        "requirement_type": "qualification",
                        "completion_requirement": "acknowledge",
                        "passing_score": None,
                        "prerequisite_key": None,
                        "estimated_minutes": 8,
                        "content": {
                            "markdown": (
                                "## Overview\n\n"
                                "> **Development placeholder content.** This sample lesson exists "
                                "only to validate the Academy learning experience. It is not an "
                                "official company policy, procedure, script or training material.\n\n"
                                "### Learning objectives\n\n"
                                "- Confirm that formatted instructional lessons render cleanly.\n"
                                "- Confirm that manual completion records progress.\n"
                                "- Confirm that prerequisite locking works across a unit.\n\n"
                                "### Example scenario\n\n"
                                "A new team member opens the Academy and continues where they "
                                "left off. The classroom sidebar shows completed, available "
                                "and locked lessons.\n\n"
                                "| Classroom element | Placeholder meaning |\n"
                                "| --- | --- |\n"
                                "| Sidebar | Navigate units and lessons |\n"
                                "| Lesson area | Read instructional material |\n"
                                "| Complete & Continue | Record completion and advance |\n\n"
                                "**Reminder:** All content in this program is illustrative "
                                "development placeholder material."
                            ),
                            "videos": [],
                            "documents": [],
                        },
                    },
                    {
                        "key": "video-reading",
                        "title": "Sample Lesson 2: Video and External Reading (Placeholder)",
                        "description": (
                            "Development placeholder demonstrating an embedded video and an "
                            "external documentation reference in one instructional lesson."
                        ),
                        "lesson_type": "text",
                        "requirement_type": "qualification",
                        "completion_requirement": "acknowledge",
                        "passing_score": None,
                        "prerequisite_key": "formatted-instructional",
                        "estimated_minutes": 12,
                        "content": {
                            "markdown": (
                                "## Watch and read\n\n"
                                "> **Development placeholder content.** The video below is a public "
                                "sample clip and the reading link is an example.com placeholder. "
                                "Neither is official company material.\n\n"
                                "Review the referenced material, then acknowledge completion "
                                "manually. Opening an external reference never records "
                                "completion by itself."
                            ),
                            "videos": [
                                {
                                    "title": (
                                        "Development placeholder video "
                                        "(public sample clip — not company content)"
                                    ),
                                    "url": SAMPLE_VIDEO_URL,
                                }
                            ],
                            "documents": [
                                {
                                    "title": "Development Placeholder Reading (not a real policy)",
                                    "url": SAMPLE_READING_URL,
                                    "instruction": (
                                        "Development placeholder only. Replace with the official "
                                        "Confluence reading once real curriculum is authored."
                                    ),
                                }
                            ],
                        },
                    },
                    {
                        "key": "knowledge-check",
                        "title": "Sample Lesson 3: Knowledge Check (Placeholder Quiz)",
                        "description": (
                            "Development placeholder quiz demonstrating that quiz lessons "
                            "require a passing attempt to complete."
                        ),
                        "lesson_type": "quiz",
                        "requirement_type": "qualification",
                        "completion_requirement": "pass_quiz",
                        "passing_score": DEFAULT_PASSING_SCORE,
                        "prerequisite_key": "video-reading",
                        "estimated_minutes": 5,
                        "content": {
                            "instructions": (
                                "Development placeholder knowledge check. Passing this quiz is "
                                "the only way to complete this lesson."
                            ),
                            "markdown": (
                                "## Knowledge check\n\n"
                                "This placeholder quiz validates quiz authoring, grading and "
                                "prerequisite sequencing. It is not company training."
                            ),
                            "passing_score": DEFAULT_PASSING_SCORE,
                        },
                        "quiz": {
                            "passing_score": DEFAULT_PASSING_SCORE,
                            "questions": [
                                {
                                    "question_type": "multiple_choice",
                                    "prompt": (
                                        "What kind of reading reference is included in this "
                                        "development sample?"
                                    ),
                                    "explanation": (
                                        "The reading link is an example.com development "
                                        "placeholder, not an official company document."
                                    ),
                                    "points": 1,
                                    "options": [
                                        {
                                            "label": "A clearly labelled development placeholder",
                                            "is_correct": True,
                                        },
                                        {
                                            "label": "An official company Confluence policy",
                                            "is_correct": False,
                                        },
                                        {
                                            "label": "A legally binding company SOP",
                                            "is_correct": False,
                                        },
                                    ],
                                },
                                {
                                    "question_type": "true_false",
                                    "prompt": (
                                        "This sample program is ready for employee qualification."
                                    ),
                                    "explanation": (
                                        "Sample content is never declared ready for qualification."
                                    ),
                                    "points": 1,
                                    "options": [
                                        {"label": "False", "is_correct": True},
                                        {"label": "True", "is_correct": False},
                                    ],
                                },
                                {
                                    "question_type": "multiple_selection",
                                    "prompt": (
                                        "Which instructional elements can coexist in one lesson? "
                                        "(Select all that apply.)"
                                    ),
                                    "explanation": (
                                        "A single lesson can carry formatted text, video and "
                                        "documentation references alongside its completion activity."
                                    ),
                                    "points": 1,
                                    "options": [
                                        {"label": "Formatted text", "is_correct": True},
                                        {"label": "Embedded or referenced video", "is_correct": True},
                                        {"label": "External documentation reference", "is_correct": True},
                                        {
                                            "label": "A live production CRM record",
                                            "is_correct": False,
                                        },
                                    ],
                                },
                            ],
                        },
                    },
                    {
                        "key": "guided-exercise",
                        "title": "Sample Lesson 4: Guided Practical Exercise (Placeholder)",
                        "description": (
                            "Development placeholder reusing the existing isolated training "
                            "sandbox guided-exercise infrastructure."
                        ),
                        "lesson_type": "exercise",
                        "requirement_type": "qualification",
                        "completion_requirement": "complete_exercise",
                        "passing_score": None,
                        "prerequisite_key": "knowledge-check",
                        "estimated_minutes": 15,
                        "content": {
                            "markdown": (
                                "## Guided practice placeholder\n\n"
                                "> **Development placeholder content.** This guided exercise uses "
                                "the existing isolated training sandbox and dummy data. It never "
                                "touches production CRM records."
                            ),
                            **poc_exercise_config(),
                        },
                    },
                ],
            }
        ],
    }


async def _insert_quiz_config(
    db, lesson_id: str, quiz: dict, now: str
) -> None:
    await db.execute(
        "DELETE FROM academy_quiz_questions WHERE lesson_id = $1",
        lesson_id,
    )
    for q_order, question in enumerate(quiz.get("questions", [])):
        question_id = str(uuid.uuid4())
        await db.execute(
            """
            INSERT INTO academy_quiz_questions (
                id, lesson_id, question_type, prompt, explanation,
                display_order, points, created_at, updated_at
            )
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $8)
            """,
            question_id,
            lesson_id,
            question["question_type"],
            question["prompt"],
            question.get("explanation", ""),
            q_order,
            int(question.get("points") or 1),
            now,
        )
        for o_order, option in enumerate(question.get("options", [])):
            await db.execute(
                """
                INSERT INTO academy_quiz_options (
                    id, question_id, label, is_correct, display_order, created_at
                )
                VALUES ($1, $2, $3, $4, $5, $6)
                """,
                str(uuid.uuid4()),
                question_id,
                option["label"],
                1 if option.get("is_correct") else 0,
                o_order,
                now,
            )


async def seed_academy_experience_sample(
    db,
    organization_id: str,
    *,
    activate_for_operator_id: str | None = None,
) -> dict:
    """Idempotently install the isolated sample curriculum for one organization.

    Default state: unpublished draft program/unit/lessons, not ready for
    qualification, no enrollment. When `activate_for_operator_id` is provided
    (development validation only) the sample is published and enrolled for that
    single operator; readiness stays false and the operator's training
    requirement/qualification state is never modified.
    """
    if not organization_id:
        raise ValueError("organization_id is required")
    definition = sample_curriculum_definition()
    now = datetime.now(timezone.utc).isoformat()
    program_id = sample_id(organization_id, "program", definition["key"])

    await db.execute(
        """
        INSERT INTO academy_programs (
            id, organization_id, title, description, display_order,
            is_published, is_archived, is_ready_for_qualification,
            created_at, updated_at, deleted_at
        )
        VALUES ($1, $2, $3, $4, 0, 0, 0, 0, $5, $5, NULL)
        ON CONFLICT (id) DO UPDATE
        SET title = EXCLUDED.title,
            description = EXCLUDED.description,
            updated_at = EXCLUDED.updated_at
        """,
        program_id,
        organization_id,
        definition["title"],
        definition["description"],
        now,
    )

    lesson_ids: dict[str, str] = {}
    unit_ids: list[str] = []
    for unit_order, unit in enumerate(definition["units"]):
        unit_id = sample_id(organization_id, "unit", f"{definition['key']}:{unit['key']}")
        unit_ids.append(unit_id)
        await db.execute(
            """
            INSERT INTO academy_units (
                id, organization_id, program_id, title, description,
                display_order, completion_requirement, is_published,
                is_archived, created_at, updated_at, deleted_at
            )
            VALUES ($1, $2, $3, $4, $5, $6, 'all_lessons', 0, 0, $7, $7, NULL)
            ON CONFLICT (id) DO UPDATE
            SET title = EXCLUDED.title,
                description = EXCLUDED.description,
                updated_at = EXCLUDED.updated_at
            """,
            unit_id,
            organization_id,
            program_id,
            unit["title"],
            unit.get("description", ""),
            unit_order,
            now,
        )

        for lesson_order, lesson in enumerate(unit.get("lessons", [])):
            lesson_id = sample_id(
                organization_id,
                "lesson",
                f"{definition['key']}:{unit['key']}:{lesson['key']}",
            )
            lesson_ids[lesson["key"]] = lesson_id
            prerequisite_id = (
                lesson_ids.get(lesson["prerequisite_key"])
                if lesson.get("prerequisite_key")
                else None
            )
            await db.execute(
                """
                INSERT INTO academy_lessons (
                    id, organization_id, program_id, unit_id, title, description,
                    display_order, lesson_type, content, completion_requirement,
                    passing_score, prerequisite_lesson_id, requirement_type,
                    deadline_mode, deadline_date, deadline_days,
                    assign_to_future_enrollees, is_published, is_archived,
                    estimated_minutes, created_at, updated_at, deleted_at
                )
                VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13,
                        'none', NULL, NULL, 0, 0, 0, $14, $15, $15, NULL)
                ON CONFLICT (id) DO UPDATE
                SET title = EXCLUDED.title,
                    description = EXCLUDED.description,
                    lesson_type = EXCLUDED.lesson_type,
                    content = EXCLUDED.content,
                    completion_requirement = EXCLUDED.completion_requirement,
                    passing_score = EXCLUDED.passing_score,
                    prerequisite_lesson_id = EXCLUDED.prerequisite_lesson_id,
                    requirement_type = EXCLUDED.requirement_type,
                    estimated_minutes = EXCLUDED.estimated_minutes,
                    updated_at = EXCLUDED.updated_at
                """,
                lesson_id,
                organization_id,
                program_id,
                unit_id,
                lesson["title"],
                lesson.get("description", ""),
                lesson_order,
                lesson["lesson_type"],
                json.dumps(lesson["content"]),
                lesson["completion_requirement"],
                lesson.get("passing_score"),
                prerequisite_id,
                lesson["requirement_type"],
                lesson.get("estimated_minutes"),
                now,
            )
            if lesson.get("quiz"):
                await _insert_quiz_config(db, lesson_id, lesson["quiz"], now)

    activated = False
    if activate_for_operator_id:
        operator = await db.fetchrow(
            """
            SELECT id, organization_id FROM operators
            WHERE id = $1 AND organization_id = $2 AND deleted_at IS NULL
            """,
            activate_for_operator_id,
            organization_id,
        )
        if not operator:
            raise ValueError(
                "activate_for_operator_id must belong to the target organization"
            )
        await db.execute(
            """
            UPDATE academy_programs
            SET is_published = 1, updated_at = $2
            WHERE id = $1
            """,
            program_id,
            now,
        )
        await db.execute(
            """
            UPDATE academy_units
            SET is_published = 1, updated_at = $2
            WHERE program_id = $1
            """,
            program_id,
            now,
        )
        await db.execute(
            """
            UPDATE academy_lessons
            SET is_published = 1, updated_at = $2
            WHERE program_id = $1
            """,
            program_id,
            now,
        )
        existing_enrollment = await db.fetchval(
            """
            SELECT id FROM academy_enrollments
            WHERE operator_id = $1 AND program_id = $2 AND deleted_at IS NULL
            """,
            activate_for_operator_id,
            program_id,
        )
        if not existing_enrollment:
            await db.execute(
                """
                INSERT INTO academy_enrollments (
                    id, organization_id, operator_id, program_id, is_required,
                    cycle, assigned_at, assigned_by_operator_id, completed_at,
                    deleted_at
                )
                VALUES ($1, $2, $3, $4, 0, 1, $5, NULL, NULL, NULL)
                """,
                str(uuid.uuid4()),
                organization_id,
                activate_for_operator_id,
                program_id,
                now,
            )
        activated = True

    return {
        "program_id": program_id,
        "unit_ids": unit_ids,
        "lesson_ids": lesson_ids,
        "organization_id": organization_id,
        "is_ready_for_qualification": False,
        "activated": activated,
        "activated_for_operator_id": activate_for_operator_id if activated else None,
    }


async def delete_academy_experience_sample(db, organization_id: str) -> int:
    """Development fixture cleanup: remove the sample program and its children."""
    program_id = sample_id(organization_id, "program", SAMPLE_PROGRAM_KEY)
    status = await db.execute(
        """
        DELETE FROM academy_programs
        WHERE id = $1 AND organization_id = $2
        """,
        program_id,
        organization_id,
    )
    try:
        return int(str(status).split()[-1])
    except (ValueError, IndexError):
        return 0
