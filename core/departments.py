"""
backend/core/departments.py

Fixed departmental affiliation and operational-responsibility catalog for
Phase 1 (Relationship Management, Ownership and Campaign Foundations).

Departments and responsibilities are descriptive/operational metadata in
Phase 1 — they intentionally do NOT gate authorization (existing roles,
manager hierarchy, dialer access scopes, org isolation and Academy
restrictions remain authoritative). The catalog uses stable machine-readable
identifiers independent of display labels and is mirrored by seeded
`departments` / `responsibilities` reference tables (migration 092) plus a
parity test.
"""

from __future__ import annotations

from typing import Optional

# ── Departments ────────────────────────────────────────────────────────────
DEPARTMENT_ACQUISITIONS = "acquisitions"
DEPARTMENT_DISPOSITIONS = "dispositions"
DEPARTMENT_TRANSACTION_COORDINATION = "transaction_coordination"
DEPARTMENT_ADMINISTRATION = "administration"

DEPARTMENTS: tuple[tuple[str, str, int], ...] = (
    (DEPARTMENT_ACQUISITIONS, "Acquisitions", 1),
    (DEPARTMENT_DISPOSITIONS, "Dispositions", 2),
    (DEPARTMENT_TRANSACTION_COORDINATION, "Transaction Coordination", 3),
    (DEPARTMENT_ADMINISTRATION, "Administration", 4),
)
DEPARTMENT_IDS = frozenset(entry[0] for entry in DEPARTMENTS)
DEPARTMENT_LABELS = {entry[0]: entry[1] for entry in DEPARTMENTS}

# ── Responsibilities (department -> ordered (id, label) list) ──────────────
RESPONSIBILITIES_BY_DEPARTMENT: dict[str, tuple[tuple[str, str], ...]] = {
    DEPARTMENT_ACQUISITIONS: (
        ("agent_outreach", "Agent Outreach"),
        ("seller_outreach", "Seller Outreach"),
        ("relationship_management", "Relationship Management"),
        ("preliminary_lead_qualification", "Preliminary Lead Qualification"),
        ("appointment_setting", "Appointment Setting"),
        ("underwriting", "Underwriting"),
        ("offer_preparation", "Offer Preparation"),
        ("offer_negotiation", "Offer Negotiation"),
        ("contract_acquisition", "Contract Acquisition"),
    ),
    DEPARTMENT_DISPOSITIONS: (
        ("buyer_outreach", "Buyer Outreach"),
        ("buyer_qualification", "Buyer Qualification"),
        ("buyer_relationship_management", "Buyer Relationship Management"),
        ("deal_marketing", "Deal Marketing"),
        ("buyer_negotiation", "Buyer Negotiation"),
        ("assignment_coordination", "Assignment Coordination"),
    ),
    DEPARTMENT_TRANSACTION_COORDINATION: (
        ("transaction_management", "Transaction Management"),
        ("closing_coordination", "Closing Coordination"),
    ),
    DEPARTMENT_ADMINISTRATION: (
        ("employee_management", "Employee Management"),
        ("operational_oversight", "Operational Oversight"),
    ),
}

RESPONSIBILITY_DEPARTMENT: dict[str, str] = {}
RESPONSIBILITY_LABELS: dict[str, str] = {}
RESPONSIBILITY_IDS: set[str] = set()
for _department_id, _entries in RESPONSIBILITIES_BY_DEPARTMENT.items():
    for _resp_id, _resp_label in _entries:
        RESPONSIBILITY_DEPARTMENT[_resp_id] = _department_id
        RESPONSIBILITY_LABELS[_resp_id] = _resp_label
        RESPONSIBILITY_IDS.add(_resp_id)
RESPONSIBILITY_IDS = frozenset(RESPONSIBILITY_IDS)


def responsibilities_for_departments(department_ids: list[str] | tuple[str, ...]) -> list[str]:
    """Return ordered responsibility ids belonging to the given departments."""
    result: list[str] = []
    for department_id in department_ids:
        for resp_id, _label in RESPONSIBILITIES_BY_DEPARTMENT.get(department_id, ()):
            if resp_id not in result:
                result.append(resp_id)
    return result


# ── Presets ────────────────────────────────────────────────────────────────
PRESET_ACQUISITIONS_APPOINTMENT_SETTER = "acquisitions_appointment_setter"
PRESET_FULL_CYCLE_ACQUISITIONS_REP = "full_cycle_acquisitions_representative"
PRESET_DISPOSITIONS_REP = "dispositions_representative"
PRESET_TRANSACTION_COORDINATOR = "transaction_coordinator"
PRESET_ADMINISTRATOR = "administrator"

PRESETS: dict[str, dict] = {
    PRESET_ACQUISITIONS_APPOINTMENT_SETTER: {
        "id": PRESET_ACQUISITIONS_APPOINTMENT_SETTER,
        "label": "Acquisitions Appointment Setter",
        "default_department": DEPARTMENT_ACQUISITIONS,
        "responsibilities": [
            "agent_outreach",
            "seller_outreach",
            "relationship_management",
            "preliminary_lead_qualification",
            "appointment_setting",
        ],
    },
    PRESET_FULL_CYCLE_ACQUISITIONS_REP: {
        "id": PRESET_FULL_CYCLE_ACQUISITIONS_REP,
        "label": "Full-Cycle Acquisitions Representative",
        "default_department": DEPARTMENT_ACQUISITIONS,
        "responsibilities": [
            resp_id
            for resp_id, _label in RESPONSIBILITIES_BY_DEPARTMENT[DEPARTMENT_ACQUISITIONS]
        ],
    },
    PRESET_DISPOSITIONS_REP: {
        "id": PRESET_DISPOSITIONS_REP,
        "label": "Dispositions Representative",
        "default_department": DEPARTMENT_DISPOSITIONS,
        "responsibilities": [
            resp_id
            for resp_id, _label in RESPONSIBILITIES_BY_DEPARTMENT[DEPARTMENT_DISPOSITIONS]
        ],
    },
    PRESET_TRANSACTION_COORDINATOR: {
        "id": PRESET_TRANSACTION_COORDINATOR,
        "label": "Transaction Coordinator",
        "default_department": DEPARTMENT_TRANSACTION_COORDINATION,
        "responsibilities": [
            resp_id
            for resp_id, _label in RESPONSIBILITIES_BY_DEPARTMENT[
                DEPARTMENT_TRANSACTION_COORDINATION
            ]
        ],
    },
    PRESET_ADMINISTRATOR: {
        "id": PRESET_ADMINISTRATOR,
        "label": "Administrator",
        "default_department": DEPARTMENT_ADMINISTRATION,
        "responsibilities": ["employee_management", "operational_oversight"],
    },
}

PRESET_IDS = frozenset(PRESETS.keys())


def preset_default_responsibilities(preset_id: str) -> list[str]:
    preset = PRESETS.get(preset_id)
    if preset is None:
        raise ValueError(f"Unknown responsibility preset '{preset_id}'.")
    return list(preset["responsibilities"])


def catalog_payload() -> dict:
    """Serializable catalog for the frontend Team page / admin API."""
    return {
        "departments": [
            {"id": dept_id, "label": label, "sort_order": order}
            for dept_id, label, order in DEPARTMENTS
        ],
        "responsibilities": [
            {
                "id": resp_id,
                "label": RESPONSIBILITY_LABELS[resp_id],
                "department_id": RESPONSIBILITY_DEPARTMENT[resp_id],
            }
            for dept_id in DEPARTMENT_LABELS
            for resp_id in responsibilities_for_departments([dept_id])
        ],
        "presets": [
            {
                "id": preset["id"],
                "label": preset["label"],
                "default_department": preset["default_department"],
                "responsibilities": list(preset["responsibilities"]),
            }
            for preset in PRESETS.values()
        ],
    }


def validate_department(value: Optional[str]) -> Optional[str]:
    """Validate a department id; None stays None, invalid raises ValueError."""
    if value is None:
        return None
    cleaned = str(value).strip()
    if not cleaned:
        return None
    if cleaned not in DEPARTMENT_IDS:
        raise ValueError(f"Unknown department '{value}'.")
    return cleaned


def validate_departments(values: Optional[list[str]]) -> list[str]:
    result: list[str] = []
    for value in values or []:
        cleaned = validate_department(value)
        if cleaned and cleaned not in result:
            result.append(cleaned)
    return result


def validate_responsibilities(values: Optional[list[str]]) -> list[str]:
    result: list[str] = []
    for value in values or []:
        cleaned = str(value or "").strip()
        if not cleaned:
            continue
        if cleaned not in RESPONSIBILITY_IDS:
            raise ValueError(f"Unknown responsibility '{value}'.")
        if cleaned not in result:
            result.append(cleaned)
    return result
