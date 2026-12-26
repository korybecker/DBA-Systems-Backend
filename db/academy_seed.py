"""
backend/db/academy_seed.py

Idempotent seeding of the initial DBA Academy curriculum structures.

Every organization gets its own deterministic copies (uuid5 keyed by
organization id) so administrators can edit/publish content without affecting
other tenants. Programs and units start published; every lesson placeholder
starts unpublished (Draft) and contains no fabricated company policy, script,
video, or Confluence URL. The proof-of-concept guided exercise is seeded as an
unpublished draft until an administrator decides to publish it.
"""

from __future__ import annotations

import json
import uuid
from datetime import datetime, timezone

from academy.constants import (
    DEFAULT_PASSING_SCORE,
    SANDBOX_AGENT_LIST_KEY,
    SANDBOX_AGENT_NURTURE_LIST_KEY,
    SANDBOX_POC_AGENT_EMAIL,
    SANDBOX_POC_AGENT_KEY,
    SANDBOX_POC_NEXT_AGENT_KEY,
)

INITIAL_PROGRAMS: list[dict] = [
    {
        "key": "company-fundamentals",
        "title": "Company Fundamentals",
        "description": "Core company knowledge, culture, conduct, and real estate wholesaling foundations.",
        "units": [
            "Company Overview",
            "Mission, Vision and Core Values",
            "Organizational Structure",
            "Professional Conduct and Company Policies",
            "Real Estate Wholesaling Fundamentals",
            "Communication and Professional Development",
        ],
    },
    {
        "key": "acquisitions-representative-training",
        "title": "Acquisitions Representative Training",
        "description": "Role training for acquisitions representatives covering agent and seller conversations, underwriting, offers, and DBA Systems operations.",
        "units": [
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
        ],
    },
    {
        "key": "dispositions-representative-training",
        "title": "Dispositions Representative Training",
        "description": "Role training for dispositions representatives covering buyer sourcing, qualification, marketing, negotiation, and DBA Systems operations.",
        "units": [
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
        ],
    },
]


def _slugify(value: str) -> str:
    return "".join(ch.lower() if ch.isalnum() else "-" for ch in value).strip("-")


def _id(organization_id: str, kind: str, key: str) -> str:
    return str(
        uuid.uuid5(
            uuid.UUID("6f9619ff-8b86-d011-b42d-00c04fc964ff"),
            f"dba-academy:{organization_id}:{kind}:{key}",
        )
    )


def poc_exercise_config() -> dict:
    """Guided proof-of-concept exercise: agent follow-up workflow."""
    return {
        "scenario": (
            "You are working the Training: Agent Outreach campaign list. "
            "Complete the agent follow-up workflow using the isolated training workspace."
        ),
        "steps": [
            {
                "id": "select_list",
                "instruction": 'Select the "Training: Agent Outreach" campaign list.',
                "expected_actions": ["select_agent_list"],
                "validation": {
                    "type": "action_performed",
                    "params": {
                        "action_key": "select_agent_list",
                        "payload_match": {"list_key": SANDBOX_AGENT_LIST_KEY},
                    },
                },
                "feedback": 'Choose the "Training: Agent Outreach" list first.',
                "highlight": "list-picker",
            },
            {
                "id": "select_agent",
                "instruction": "Open Marcus Reed's agent record.",
                "expected_actions": ["select_agent"],
                "validation": {
                    "all_of": [
                        {
                            "type": "state_equals",
                            "params": {"state": {"selected_list_key": SANDBOX_AGENT_LIST_KEY}},
                        },
                        {
                            "type": "state_equals",
                            "params": {"state": {"selected_agent_key": SANDBOX_POC_AGENT_KEY}},
                        },
                    ]
                },
                "feedback": "Open Marcus Reed's agent record from the selected list.",
                "highlight": "agent-list",
            },
            {
                "id": "save_email",
                "instruction": f"Enter and save Marcus Reed's email address: {SANDBOX_POC_AGENT_EMAIL}.",
                "expected_actions": ["save_agent_email"],
                "validation": {
                    "type": "agent_email_equals",
                    "params": {
                        "agent_key": SANDBOX_POC_AGENT_KEY,
                        "email": SANDBOX_POC_AGENT_EMAIL,
                    },
                },
                "feedback": f"Save the email {SANDBOX_POC_AGENT_EMAIL} on Marcus Reed's record.",
                "highlight": "agent-email",
            },
            {
                "id": "save_notes",
                "instruction": (
                    'Record call notes: "Requested callback next Tuesday about off-market property."'
                ),
                "expected_actions": ["save_agent_notes"],
                "validation": {
                    "type": "agent_notes_contains",
                    "params": {
                        "agent_key": SANDBOX_POC_AGENT_KEY,
                        "text": "Requested callback next Tuesday",
                    },
                },
                "feedback": "Save call notes noting the requested callback next Tuesday.",
                "highlight": "agent-notes",
            },
            {
                "id": "schedule_followup",
                "instruction": (
                    "Schedule a follow-up for next Tuesday, then save it. "
                    "Scheduling moves Marcus to the Nurture list."
                ),
                "expected_actions": ["schedule_agent_followup"],
                "validation": {
                    "all_of": [
                        {
                            "type": "agent_followup_scheduled",
                            "params": {"agent_key": SANDBOX_POC_AGENT_KEY},
                        },
                        {
                            "type": "agent_in_list",
                            "params": {
                                "agent_key": SANDBOX_POC_AGENT_KEY,
                                "list_key": SANDBOX_AGENT_NURTURE_LIST_KEY,
                            },
                        },
                    ]
                },
                "feedback": "Schedule a follow-up for Marcus Reed from the follow-up form.",
                "highlight": "agent-followup",
            },
            {
                "id": "advance_next",
                "instruction": "Advance to the next agent in the list.",
                "expected_actions": ["advance_to_next_agent"],
                "validation": {
                    "type": "state_equals",
                    "params": {"state": {"current_agent_key": SANDBOX_POC_NEXT_AGENT_KEY}},
                },
                "feedback": "Use Advance to Next Agent to move on from Marcus Reed.",
                "highlight": "advance-next",
            },
        ],
    }


def _placeholder_lesson_content(unit_title: str) -> str:
    return (
        f"## {unit_title}\n\n"
        "> **Draft placeholder.** This lesson has not been authored yet. "
        "DBA leadership will publish the official training material here."
    )


async def seed_initial_academy_curriculum(db, organization_id: str) -> None:
    """Ensure the initial unpublished curriculum exists for one organization."""
    if not organization_id:
        return
    marker_id = _id(organization_id, "program", INITIAL_PROGRAMS[0]["key"])
    existing = await db.fetchval(
        "SELECT 1 FROM academy_programs WHERE id = $1 AND organization_id = $2",
        marker_id,
        organization_id,
    )
    if existing:
        return

    now = datetime.now(timezone.utc).isoformat()
    for program_order, program in enumerate(INITIAL_PROGRAMS):
        program_id = _id(organization_id, "program", program["key"])
        await db.execute(
            """
            INSERT INTO academy_programs (
                id, organization_id, title, description, display_order,
                is_published, is_archived, is_ready_for_qualification,
                created_at, updated_at, deleted_at
            )
            VALUES ($1, $2, $3, $4, $5, 1, 0, 0, $6, $6, NULL)
            ON CONFLICT (id) DO NOTHING
            """,
            program_id,
            organization_id,
            program["title"],
            program["description"],
            program_order,
            now,
        )
        for unit_order, unit_title in enumerate(program["units"]):
            unit_key = _slugify(unit_title)
            unit_id = _id(organization_id, f"unit:{program['key']}", unit_key)
            await db.execute(
                """
                INSERT INTO academy_units (
                    id, organization_id, program_id, title, description,
                    display_order, completion_requirement, is_published,
                    is_archived, created_at, updated_at, deleted_at
                )
                VALUES ($1, $2, $3, $4, '', $5, 'all_lessons', 1, 0, $6, $6, NULL)
                ON CONFLICT (id) DO NOTHING
                """,
                unit_id,
                organization_id,
                program_id,
                unit_title,
                unit_order,
                now,
            )

            lesson_id = _id(
                organization_id,
                f"lesson:{program['key']}:{unit_key}",
                "overview",
            )
            await db.execute(
                """
                INSERT INTO academy_lessons (
                    id, organization_id, program_id, unit_id, title, description,
                    display_order, lesson_type, content, completion_requirement,
                    passing_score, prerequisite_lesson_id, requirement_type,
                    is_published, is_archived, estimated_minutes,
                    created_at, updated_at, deleted_at
                )
                VALUES ($1, $2, $3, $4, $5, '', 0, 'text', $6, 'acknowledge',
                        NULL, NULL, 'qualification', 0, 0, NULL, $7, $7, NULL)
                ON CONFLICT (id) DO NOTHING
                """,
                lesson_id,
                organization_id,
                program_id,
                unit_id,
                f"{unit_title} — Lesson 1 (Draft)",
                _placeholder_lesson_content(unit_title),
                now,
            )

            # The proof-of-concept guided exercise and draft assessment
            # skeletons live under each role's Practical Qualification unit.
            if unit_title == "Practical Qualification" and program["key"] == "acquisitions-representative-training":
                await _insert_poc_lessons(
                    db,
                    organization_id,
                    program_id,
                    unit_id,
                    now,
                )
            elif unit_title == "Practical Qualification" and program["key"] == "dispositions-representative-training":
                await _insert_draft_assessment(
                    db,
                    organization_id,
                    program_id,
                    unit_id,
                    key="dispositions-agent-followup-assessment",
                    title="Independent Assessment: Buyer Follow-Up (Draft)",
                    now=now,
                )


async def _insert_poc_lessons(
    db,
    organization_id: str,
    program_id: str,
    unit_id: str,
    now: str,
) -> None:
    exercise_id = _id(
        organization_id,
        "lesson:acquisitions-practical-qualification",
        "poc-agent-followup-exercise",
    )
    await db.execute(
        """
        INSERT INTO academy_lessons (
            id, organization_id, program_id, unit_id, title, description,
            display_order, lesson_type, content, completion_requirement,
            passing_score, prerequisite_lesson_id, requirement_type,
            is_published, is_archived, estimated_minutes,
            created_at, updated_at, deleted_at
        )
        VALUES ($1, $2, $3, $4, $5, $6, 1, 'exercise', $7, 'complete_exercise',
                NULL, NULL, 'qualification', 0, 0, NULL, $8, $8, NULL)
        ON CONFLICT (id) DO NOTHING
        """,
        exercise_id,
        organization_id,
        program_id,
        unit_id,
        "Practice: Agent Follow-Up Workflow",
        "Guided training exercise for updating an agent's email, call notes, and follow-up in the isolated training workspace.",
        json.dumps(poc_exercise_config()),
        now,
    )

    assessment_id = _id(
        organization_id,
        "lesson:acquisitions-practical-qualification",
        "agent-followup-assessment-draft",
    )
    await db.execute(
        """
        INSERT INTO academy_lessons (
            id, organization_id, program_id, unit_id, title, description,
            display_order, lesson_type, content, completion_requirement,
            passing_score, prerequisite_lesson_id, requirement_type,
            is_published, is_archived, estimated_minutes,
            created_at, updated_at, deleted_at
        )
        VALUES ($1, $2, $3, $4, $5, $6, 2, 'assessment', $7, 'pass_assessment',
                NULL, NULL, 'qualification', 0, 0, NULL, $8, $8, NULL)
        ON CONFLICT (id) DO NOTHING
        """,
        assessment_id,
        organization_id,
        program_id,
        unit_id,
        "Independent Assessment: Agent Follow-Up (Draft)",
        "Independent practical assessment. Substantive scenarios and outcomes are configured once workflows stabilize.",
        json.dumps({"scenario": "", "required_outcomes": []}),
        now,
    )


async def _insert_draft_assessment(
    db,
    organization_id: str,
    program_id: str,
    unit_id: str,
    *,
    key: str,
    title: str,
    now: str,
) -> None:
    assessment_id = _id(organization_id, "lesson:dispositions-practical-qualification", key)
    await db.execute(
        """
        INSERT INTO academy_lessons (
            id, organization_id, program_id, unit_id, title, description,
            display_order, lesson_type, content, completion_requirement,
            passing_score, prerequisite_lesson_id, requirement_type,
            is_published, is_archived, estimated_minutes,
            created_at, updated_at, deleted_at
        )
        VALUES ($1, $2, $3, $4, $5, $6, 2, 'assessment', $7, 'pass_assessment',
                NULL, NULL, 'qualification', 0, 0, NULL, $8, $8, NULL)
        ON CONFLICT (id) DO NOTHING
        """,
        assessment_id,
        organization_id,
        program_id,
        unit_id,
        title,
        "Independent practical assessment. Substantive scenarios and outcomes are configured once workflows stabilize.",
        json.dumps({"scenario": "", "required_outcomes": []}),
        now,
    )
