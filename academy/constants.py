"""
backend/academy/constants.py

Canonical DBA Academy vocabularies: lesson types, completion requirements,
training statuses, guided-exercise semantic actions and outcome validators.
Mirrored by the frontend's lib/academy.ts and the DB CHECK constraints in
migration 090.
"""

from __future__ import annotations

LESSON_TYPES: tuple[str, ...] = (
    "text",
    "video",
    "reading",
    "quiz",
    "exercise",
    "assessment",
)

COMPLETION_REQUIREMENTS: tuple[str, ...] = (
    "acknowledge",
    "view",
    "pass_quiz",
    "complete_exercise",
    "pass_assessment",
)

# Requirement types mirror the academy_lessons.requirement_type CHECK
# constraint (migration 091). Qualification = required before production
# access; continuing_education = mandatory but never blocks production access;
# optional = supplementary material that never affects status.
REQUIREMENT_TYPES: tuple[str, ...] = (
    "qualification",
    "continuing_education",
    "optional",
)

REQUIREMENT_TYPE_LABELS: dict[str, str] = {
    "qualification": "Qualification",
    "continuing_education": "Continuing Education",
    "optional": "Optional",
}

# Qualification status (initial access gate) mirrors QUALIFICATION_STATUSES
# CHECK/constants; independent from continuing-education compliance.
QUALIFICATION_STATUSES: tuple[str, ...] = (
    "not_required",
    "awaiting_configuration",
    "not_started",
    "in_progress",
    "qualified",
    "requalification_required",
)

QUALIFICATION_STATUS_LABELS: dict[str, str] = {
    "not_required": "Not Required",
    "awaiting_configuration": "Awaiting Configuration",
    "not_started": "Not Started",
    "in_progress": "In Progress",
    "qualified": "Qualified",
    "requalification_required": "Requalification Required",
}

# Continuing-education training compliance status (never blocks access).
COMPLIANCE_STATUSES: tuple[str, ...] = (
    "not_applicable",
    "up_to_date",
    "outstanding",
    "overdue",
)

COMPLIANCE_STATUS_LABELS: dict[str, str] = {
    "not_applicable": "Not Applicable",
    "up_to_date": "Up to Date",
    "outstanding": "Outstanding Training",
    "overdue": "Overdue",
}

DEADLINE_MODES: tuple[str, ...] = ("none", "fixed", "relative")

# Backward-compatible aliases (pre-Phase-1 names) — qualification status is
# the successor of the old single training status vocabulary.
TRAINING_STATUSES = QUALIFICATION_STATUSES
TRAINING_STATUS_LABELS = QUALIFICATION_STATUS_LABELS

DEFAULT_PASSING_SCORE = 80

# ── Guided practical exercises / independent assessments ──────────────────
# Semantic actions operate on the employee's isolated training sandbox. Steps
# and assessment outcomes are validated by server-side state, never by DOM
# selectors, button labels, or click sequences.
SUPPORTED_ACTIONS: dict[str, dict] = {
    "select_agent_list": {
        "label": "Select agent campaign list",
        "description": "Select a training campaign list for the agent workflow.",
        "payload_fields": ["list_key"],
    },
    "select_agent": {
        "label": "Select agent",
        "description": "Open an agent record in the training workspace.",
        "payload_fields": ["agent_key"],
    },
    "save_agent_email": {
        "label": "Save agent email",
        "description": "Save an email address on an agent record.",
        "payload_fields": ["agent_key", "email"],
    },
    "save_agent_notes": {
        "label": "Save agent notes",
        "description": "Save call notes on an agent record.",
        "payload_fields": ["agent_key", "notes"],
    },
    "schedule_agent_followup": {
        "label": "Schedule agent follow-up",
        "description": "Schedule a follow-up event for an agent and move them to Nurture.",
        "payload_fields": ["agent_key", "follow_up_at", "notes"],
    },
    "advance_to_next_agent": {
        "label": "Advance to next agent",
        "description": "Advance the training dialer to the next agent in the list.",
        "payload_fields": ["agent_key"],
    },
}

SUPPORTED_OUTCOME_VALIDATORS: dict[str, dict] = {
    "action_performed": {
        "label": "Action performed",
        "description": "An action with this semantic key (and optional payload fields) was performed.",
        "params": ["action_key", "payload_match"],
    },
    "state_equals": {
        "label": "Sandbox state equals",
        "description": "The training session state contains the given key/value pairs.",
        "params": ["state"],
    },
    "agent_email_equals": {
        "label": "Agent email equals",
        "description": "The agent's stored email matches the expected address.",
        "params": ["agent_key", "email"],
    },
    "agent_notes_contains": {
        "label": "Agent notes contain",
        "description": "The agent's stored notes contain the expected text.",
        "params": ["agent_key", "text"],
    },
    "agent_followup_scheduled": {
        "label": "Agent follow-up scheduled",
        "description": "The agent has a scheduled follow-up event in the sandbox.",
        "params": ["agent_key", "notes_contains"],
    },
    "agent_in_list": {
        "label": "Agent in list",
        "description": "The agent currently belongs to the specified training list.",
        "params": ["agent_key", "list_key"],
    },
}

# Stable sandbox fixture keys (per-employee ids are derived deterministically
# in db/training_seed.py so two employees can never collide).
SANDBOX_AGENT_LIST_KEY = "agent_outreach"
SANDBOX_AGENT_NURTURE_LIST_KEY = "agent_nurture"
SANDBOX_PROSPECT_LIST_KEY = "prospect_outreach"
SANDBOX_AGENTS: tuple[dict, ...] = (
    {
        "key": "marcus_reed",
        "full_name": "Marcus Reed",
        "phone": "+15550101101",
        "brokerage": "Training Realty",
        "list_key": SANDBOX_AGENT_LIST_KEY,
    },
    {
        "key": "priya_shah",
        "full_name": "Priya Shah",
        "phone": "+15550101102",
        "brokerage": "Training Realty",
        "list_key": SANDBOX_AGENT_LIST_KEY,
    },
)
SANDBOX_POC_AGENT_KEY = "marcus_reed"
SANDBOX_POC_AGENT_EMAIL = "marcus.reed@example.com"
SANDBOX_POC_NEXT_AGENT_KEY = "priya_shah"
