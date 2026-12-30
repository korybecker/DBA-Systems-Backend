"""
backend/deal_workflow/schemas.py

Pydantic request/response schemas for Phase 5D departmental handoffs,
disposition release/readiness, transaction tasks, and assignment agreements.
"""

from __future__ import annotations

import re
from typing import Any, Literal, Optional

from pydantic import BaseModel, Field, field_validator


DepartmentName = Literal["dispositions", "transaction_coordination"]


class ContractEvidenceRequest(BaseModel):
    executed_at: str = Field(..., description="ISO-8601 execution timestamp of the externally executed acquisition contract.")
    reference: Optional[str] = Field(None, max_length=500, description="Reference or storage identifier for the executed contract.")
    document_id: Optional[str] = Field(None, description="Optional existing document library record id or Documenso-linked document id.")
    evidence_type: Optional[Literal["documenso", "external"]] = Field(
        None,
        description="Optional explicit evidence type; inferred from a completed Documenso document when omitted.",
    )
    transaction_type: Optional[Literal["assignment", "double_close", "sub_to", "creative_financing", "other"]] = None
    notes: Optional[str] = Field(None, max_length=4000)

    @field_validator("executed_at")
    @classmethod
    def _nonempty_time(cls, value: str) -> str:
        if not str(value or "").strip():
            raise ValueError("executed_at is required.")
        return value.strip()


class ReleaseRequest(BaseModel):
    note: Optional[str] = Field(None, max_length=2000)
    release_to_queue: bool = Field(
        False,
        description="When true and no dispositions responsibility/pending offer exists, also create a shared Dispositions queue offer.",
    )


class ReadinessItemUpdate(BaseModel):
    item_key: str = Field(..., max_length=80)
    label: Optional[str] = Field(None, max_length=200)
    status: Literal["incomplete", "complete", "not_applicable"]
    notes: Optional[str] = Field(None, max_length=2000)


class ReadinessUpdateRequest(BaseModel):
    items: list[ReadinessItemUpdate] = Field(default_factory=list)


class DealHandoffCreateRequest(BaseModel):
    department: DepartmentName
    to_operator_id: Optional[str] = Field(None, description="Target operator for a directed offer; null/omitted creates a shared queue offer.")
    request_note: Optional[str] = Field(None, max_length=2000)
    idempotency_key: Optional[str] = Field(None, max_length=200)


class DealHandoffReasonRequest(BaseModel):
    reason: Optional[str] = Field(None, max_length=2000)


class DealHandoffReassignRequest(BaseModel):
    to_operator_id: str = Field(..., description="New target operator / responsible representative.")
    reason: str = Field(..., min_length=1, max_length=2000)


class ManagerResponsibilityAssignRequest(BaseModel):
    operator_id: Optional[str] = Field(None, description="Operator to assign; null clears the responsibility.")
    reason: str = Field(..., min_length=1, max_length=2000)


class CollaboratorAddRequest(BaseModel):
    operator_id: str = Field(...)
    reason: Optional[str] = Field(None, max_length=2000)


class CollaboratorRemoveRequest(BaseModel):
    reason: Optional[str] = Field(None, max_length=2000)


class TaskCreateRequest(BaseModel):
    task_type: str = Field(..., max_length=60)
    title: str = Field(..., min_length=1, max_length=240)
    description: Optional[str] = Field(None, max_length=4000)
    responsible_department: Optional[Literal["acquisitions", "dispositions", "transaction_coordination"]] = None
    responsible_operator_id: Optional[str] = None
    due_at: Optional[str] = Field(None, description="ISO-8601 deadline/time for the task.")

    @field_validator("title")
    @classmethod
    def _clean_title(cls, value: str) -> str:
        cleaned = str(value or "").strip()
        if not cleaned:
            raise ValueError("title is required.")
        return cleaned


class TaskUpdateRequest(BaseModel):
    title: Optional[str] = Field(None, min_length=1, max_length=240)
    description: Optional[str] = Field(None, max_length=4000)
    responsible_department: Optional[Literal["acquisitions", "dispositions", "transaction_coordination"]] = None
    responsible_operator_id: Optional[str] = None
    due_at: Optional[str] = None
    status: Optional[Literal["pending", "completed", "waived", "failed", "canceled"]] = None
    completion_evidence: Optional[str] = Field(None, max_length=4000)
    completion_notes: Optional[str] = Field(None, max_length=4000)
    reason: Optional[str] = Field(None, max_length=2000)
    performed_by_operator_id: Optional[str] = Field(
        None,
        description="Actual performer for completion/waiver/failure; distinct from the recording actor.",
    )


class StallRequest(BaseModel):
    stalled: bool = True
    reason: Optional[str] = Field(None, max_length=2000)
    follow_up_at: Optional[str] = None


class RenewMarketingRequest(BaseModel):
    reason: str = Field(..., min_length=1, max_length=2000)
    release_buyer_selection: bool = Field(True, description="Explicitly release the prior selected buyer for a replacement buyer search.")
    recording_attribution: bool = Field(True, description="Preserve the failed/renewed state as a separate marketing cycle without erasing history.")
    acknowledge_executed_agreement: bool = Field(
        False,
        description="Explicit acknowledgement required when releasing a selected buyer that already has an executed assignment agreement.",
    )


class AssignmentFailureRequest(BaseModel):
    reason: str = Field(..., min_length=1, max_length=2000)
    buyer_id: Optional[str] = Field(None, description="Selected buyer whose assignment failed; defaults to the current selected buyer.")
    agreement_id: Optional[str] = Field(None, description="Optional assignment agreement record that failed.")
    notes: Optional[str] = Field(None, max_length=4000)


class ClosingOutcomeRequest(BaseModel):
    reason: str = Field(..., min_length=1, max_length=2000)
    buyer_id: Optional[str] = None
    agreement_id: Optional[str] = None
    notes: Optional[str] = Field(None, max_length=4000)


class BuyerDispositionOutcomeRequest(BaseModel):
    status: Literal["rejected", "withdrawn"]
    reason: str = Field(..., min_length=1, max_length=2000)
    notes: Optional[str] = Field(None, max_length=4000)


class ClosingExceptionRequest(BaseModel):
    reason: str = Field(..., min_length=1, max_length=2000)


class AssignmentAgreementPreviewRequest(BaseModel):
    buyer_id: Optional[str] = Field(None, description="Override buyer; defaults to the deal's selected buyer.")


class AssignmentAgreementDispatchRequest(BaseModel):
    buyer_id: Optional[str] = None
    note: Optional[str] = Field(None, max_length=2000)
    idempotency_key: Optional[str] = Field(None, max_length=200)


class AssignmentExternalEvidenceRequest(BaseModel):
    buyer_id: Optional[str] = None
    executed_at: str = Field(...)
    reference: Optional[str] = Field(None, max_length=500)
    document_id: Optional[str] = None
    notes: Optional[str] = Field(None, max_length=4000)
    mark_assignment_signed: bool = Field(False, description="Also advance an assignment-type deal to assignment_signed using this execution evidence.")

    @field_validator("executed_at")
    @classmethod
    def _nonempty_time(cls, value: str) -> str:
        if not str(value or "").strip():
            raise ValueError("executed_at is required.")
        return value.strip()


class AssignmentTemplateUpdateRequest(BaseModel):
    name: str = Field(..., min_length=1, max_length=200)
    html_content: str = Field(..., min_length=1)
    signatory_name: str = Field(..., min_length=1, max_length=200)
    signatory_email: str = Field(..., min_length=3, max_length=320)
    notes: Optional[str] = Field(None, max_length=2000)

    @field_validator("signatory_email")
    @classmethod
    def _valid_signatory_email(cls, value: str) -> str:
        email = str(value or "").strip()
        if not re.match(r"^[^@\s]+@[^@\s]+\.[^@\s]+$", email):
            raise ValueError("signatory_email must be a valid email address.")
        return email

    @field_validator("signatory_name")
    @classmethod
    def _valid_signatory_name(cls, value: str) -> str:
        name = str(value or "").strip()
        if not name:
            raise ValueError("signatory_name is required for the approved assignment template.")
        return name


class WorkflowWorkspaceResponse(BaseModel):
    lead_id: str
    deal_id: Optional[str] = None
    data: dict[str, Any]
