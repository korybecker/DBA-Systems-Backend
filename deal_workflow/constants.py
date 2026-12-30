"""
backend/deal_workflow/constants.py

Shared vocabularies for Phase 5D interdepartmental deal coordination.
Mirrored by DB CHECK constraints (migration 117), schemas, and frontend
constants.
"""

from __future__ import annotations

from core.departments import (
    DEPARTMENT_ACQUISITIONS,
    DEPARTMENT_DISPOSITIONS,
    DEPARTMENT_TRANSACTION_COORDINATION,
)

RESPONSIBILITY_DEPARTMENTS = ("dispositions", "transaction_coordination")
DEPARTMENT_RESPONSIBILITY_LABELS = {
    DEPARTMENT_DISPOSITIONS: "Dispositions",
    DEPARTMENT_TRANSACTION_COORDINATION: "Transaction Coordination",
}

HANDOFF_STATUSES = (
    "pending",
    "accepted",
    "declined",
    "withdrawn",
    "returned",
    "reassigned",
    "cancelled",
)
HANDOFF_TERMINAL_STATUSES = frozenset(
    {"accepted", "declined", "withdrawn", "returned", "reassigned", "cancelled"}
)

ASSIGNMENT_SOURCES = (
    "accepted_handoff",
    "queue_claim",
    "manager_assignment",
    "legacy_closing_coordinator",
)

TASK_TYPES = (
    "earnest_money",
    "due_diligence",
    "contingency",
    "title_coordination",
    "document_collection",
    "required_signature",
    "seller_follow_up",
    "buyer_follow_up",
    "assignment_deadline",
    "closing_target",
    "closing_completion",
    "funds_reconciliation",
    "failed_closing_resolution",
    "other",
)
TASK_TYPE_LABELS = {
    "earnest_money": "Earnest money deposit",
    "due_diligence": "Due diligence",
    "contingency": "Contingency",
    "title_coordination": "Title coordination",
    "document_collection": "Document collection",
    "required_signature": "Required signature",
    "seller_follow_up": "Seller follow-up",
    "buyer_follow_up": "Buyer follow-up",
    "assignment_deadline": "Assignment deadline",
    "closing_target": "Closing target",
    "closing_completion": "Closing completion",
    "funds_reconciliation": "Funds reconciliation",
    "failed_closing_resolution": "Failed closing resolution",
    "other": "Other",
}
TASK_RESPONSIBLE_DEPARTMENTS = (
    DEPARTMENT_ACQUISITIONS,
    DEPARTMENT_DISPOSITIONS,
    DEPARTMENT_TRANSACTION_COORDINATION,
)
TASK_STATUSES = ("pending", "completed", "waived", "failed", "canceled")
TASK_OPEN_STATUSES = ("pending",)
TASK_TERMINAL_STATUSES = ("completed", "waived", "failed", "canceled")
TASK_TYPE_DEFAULT_DEPARTMENT = {
    "earnest_money": DEPARTMENT_TRANSACTION_COORDINATION,
    "due_diligence": DEPARTMENT_TRANSACTION_COORDINATION,
    "contingency": DEPARTMENT_TRANSACTION_COORDINATION,
    "title_coordination": DEPARTMENT_TRANSACTION_COORDINATION,
    "document_collection": DEPARTMENT_TRANSACTION_COORDINATION,
    "required_signature": DEPARTMENT_TRANSACTION_COORDINATION,
    "seller_follow_up": DEPARTMENT_ACQUISITIONS,
    "buyer_follow_up": DEPARTMENT_DISPOSITIONS,
    "assignment_deadline": DEPARTMENT_DISPOSITIONS,
    "closing_target": DEPARTMENT_TRANSACTION_COORDINATION,
    "closing_completion": DEPARTMENT_TRANSACTION_COORDINATION,
    "funds_reconciliation": DEPARTMENT_TRANSACTION_COORDINATION,
    "failed_closing_resolution": DEPARTMENT_TRANSACTION_COORDINATION,
    "other": None,
}

READINESS_ITEM_DEFINITIONS = (
    ("photographs", "Photographs / property media"),
    ("access_information", "Access information"),
    ("inspection_information", "Inspection information"),
    ("title_information", "Title / ownership information"),
    ("other_materials", "Other applicable property materials"),
)
READINESS_STATUSES = ("incomplete", "complete", "not_applicable")

DEFAULT_READINESS_ITEMS = [
    {"item_key": key, "label": label, "status": "incomplete", "notes": None}
    for key, label in READINESS_ITEM_DEFINITIONS
]

EVALUATION_REQUIRED_CONTRACT_EVIDENCE_MESSAGE = (
    "Executed acquisition contract evidence is required before release to Dispositions."
)
MARKETING_READY_BLOCKERS = {
    "not_released": "Deal has not been released to Dispositions.",
    "missing_contract_evidence": "Executed acquisition contract evidence is missing.",
    "missing_acquisition_terms": "Acquisition price or transaction structure is not recorded.",
    "missing_disposition_responsibility": "A disposition responsibility or collaborator is required.",
    "missing_buyer_price": "Buyer-facing price is required before buyer marketing.",
    "missing_recipients": "At least one eligible buyer recipient is required.",
    "missing_documents": "Approved marketing documents are required where applicable.",
}

ASSIGNMENT_TEMPLATE_MISSING_MESSAGE = (
    "No authorized assignment agreement template is registered for this organization. "
    "Register an approved template in Admin/deal workflow before generating or dispatching assignment agreements."
)
