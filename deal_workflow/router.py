"""
backend/deal_workflow/router.py

Phase 5D.1 departmental responsibility and handoff HTTP endpoints.
Thin HTTP layer only; all SQL and business rules live in the service.
"""

from __future__ import annotations

from typing import Optional

from fastapi import APIRouter, Depends, Header, HTTPException, Query, Request

from core.deps import get_current_user, get_db
from core.errors import ERROR_BASE, problem
from core.phase5d import require_phase5d
from core.phase5e import require_phase5e
from deal_workflow.schemas import (
    AssignmentAgreementDispatchRequest,
    AssignmentAgreementPreviewRequest,
    AssignmentExternalEvidenceRequest,
    AssignmentFailureRequest,
    AssignmentTemplateUpdateRequest,
    BuyerDispositionOutcomeRequest,
    ClosingExceptionRequest,
    ClosingOutcomeRequest,
    CollaboratorAddRequest,
    ContractEvidenceRequest,
    DealHandoffCreateRequest,
    DealHandoffReassignRequest,
    DealHandoffReasonRequest,
    ManagerResponsibilityAssignRequest,
    ReadinessUpdateRequest,
    ReleaseRequest,
    RenewMarketingRequest,
    StallRequest,
    TaskCreateRequest,
    TaskUpdateRequest,
)
from deal_workflow.assignment_service import AssignmentDispositionService
from deal_workflow.service import (
    DealWorkflowError,
    DealWorkflowService,
)

router = APIRouter(
    prefix="/api/deal-workflow",
    tags=["deal-workflow"],
    dependencies=[Depends(require_phase5d)],
)


def _workflow_error(exc: DealWorkflowError, path: str) -> HTTPException:
    return HTTPException(
        status_code=exc.status_code,
        detail=problem(
            exc.status_code,
            f"{ERROR_BASE}/{exc.slug}",
            exc.title,
            exc.detail,
            path,
        ),
    )


@router.get("/deals/{deal_id}/readiness")
async def get_release_readiness(deal_id: str, request: Request, current_user: dict = Depends(get_current_user)):
    service = DealWorkflowService(get_db(request))
    try:
        return await service.get_release_readiness(deal_id, current_user)
    except DealWorkflowError as exc:
        raise _workflow_error(exc, request.url.path) from exc


@router.post("/deals/{deal_id}/contract-evidence")
async def record_contract_evidence(
    deal_id: str,
    data: ContractEvidenceRequest,
    request: Request,
    current_user: dict = Depends(get_current_user),
):
    service = DealWorkflowService(get_db(request))
    try:
        return await service.record_contract_evidence(deal_id, data, current_user)
    except DealWorkflowError as exc:
        raise _workflow_error(exc, request.url.path) from exc


@router.put("/deals/{deal_id}/readiness")
async def update_readiness(
    deal_id: str,
    data: ReadinessUpdateRequest,
    request: Request,
    current_user: dict = Depends(get_current_user),
):
    service = DealWorkflowService(get_db(request))
    try:
        return await service.update_readiness(deal_id, data, current_user)
    except DealWorkflowError as exc:
        raise _workflow_error(exc, request.url.path) from exc


@router.post("/deals/{deal_id}/release")
async def release_to_dispositions(
    deal_id: str,
    data: Optional[ReleaseRequest],
    request: Request,
    current_user: dict = Depends(get_current_user),
):
    service = DealWorkflowService(get_db(request))
    try:
        return await service.release_to_dispositions(
            deal_id, data or ReleaseRequest(), current_user
        )
    except DealWorkflowError as exc:
        raise _workflow_error(exc, request.url.path) from exc


@router.get("/deals/{deal_id}/workflow")
async def get_workflow(deal_id: str, request: Request, current_user: dict = Depends(get_current_user)):
    service = DealWorkflowService(get_db(request))
    try:
        return await service.get_workflow(deal_id, current_user)
    except DealWorkflowError as exc:
        raise _workflow_error(exc, request.url.path) from exc


@router.get("/deals/{deal_id}/responsibilities")
async def list_responsibilities(deal_id: str, request: Request, current_user: dict = Depends(get_current_user)):
    service = DealWorkflowService(get_db(request))
    try:
        return await service.list_responsibilities(deal_id, current_user)
    except DealWorkflowError as exc:
        raise _workflow_error(exc, request.url.path) from exc


@router.post("/deals/{deal_id}/responsibilities/{department}/assign")
async def assign_responsibility(
    deal_id: str,
    department: str,
    data: ManagerResponsibilityAssignRequest,
    request: Request,
    current_user: dict = Depends(get_current_user),
):
    service = DealWorkflowService(get_db(request))
    try:
        return await service.assign_responsibility(deal_id, department, data, current_user)
    except DealWorkflowError as exc:
        raise _workflow_error(exc, request.url.path) from exc


@router.post("/deals/{deal_id}/handoffs", status_code=201)
async def create_handoff(
    deal_id: str,
    data: DealHandoffCreateRequest,
    request: Request,
    idempotency_key: Optional[str] = Header(None, alias="Idempotency-Key"),
    current_user: dict = Depends(get_current_user),
):
    service = DealWorkflowService(get_db(request))
    try:
        return await service.create_handoff(
            deal_id, data, current_user, idempotency_key=idempotency_key
        )
    except DealWorkflowError as exc:
        raise _workflow_error(exc, request.url.path) from exc


@router.post("/deals/{deal_id}/collaborators", status_code=201)
async def add_collaborator(
    deal_id: str,
    data: CollaboratorAddRequest,
    request: Request,
    current_user: dict = Depends(get_current_user),
):
    service = DealWorkflowService(get_db(request))
    try:
        return await service.add_collaborator(deal_id, data, current_user)
    except DealWorkflowError as exc:
        raise _workflow_error(exc, request.url.path) from exc


@router.delete("/deals/{deal_id}/collaborators/{operator_id}")
async def remove_collaborator(
    deal_id: str,
    operator_id: str,
    request: Request,
    reason: Optional[str] = Query(None),
    current_user: dict = Depends(get_current_user),
):
    service = DealWorkflowService(get_db(request))
    try:
        return await service.remove_collaborator(deal_id, operator_id, reason, current_user)
    except DealWorkflowError as exc:
        raise _workflow_error(exc, request.url.path) from exc


@router.get("/eligible-operators")
async def eligible_operators(
    request: Request,
    department: str = Query(...),
    q: Optional[str] = Query(None),
    current_user: dict = Depends(get_current_user),
):
    service = DealWorkflowService(get_db(request))
    try:
        items = await service.eligible_operators(current_user, department=department, q=q)
    except DealWorkflowError as exc:
        raise _workflow_error(exc, request.url.path) from exc
    return {"items": items}


@router.get("/responsibilities/inactive")
async def inactive_responsibilities(request: Request, current_user: dict = Depends(get_current_user)):
    service = DealWorkflowService(get_db(request))
    try:
        return await service.list_inactive_responsibilities(current_user)
    except DealWorkflowError as exc:
        raise _workflow_error(exc, request.url.path) from exc


@router.get("/handoffs")
async def list_handoffs(
    request: Request,
    box: str = Query("incoming"),
    department: Optional[str] = Query(None),
    deal_id: Optional[str] = Query(None),
    lead_id: Optional[str] = Query(None),
    status: Optional[str] = Query(None),
    page: int = Query(1, ge=1),
    per_page: int = Query(20, ge=1, le=100),
    current_user: dict = Depends(get_current_user),
):
    service = DealWorkflowService(get_db(request))
    try:
        return await service.list_handoffs(
            current_user,
            box=box,
            department=department,
            deal_id=deal_id,
            lead_id=lead_id,
            status=status,
            page=max(1, page),
            per_page=min(max(1, per_page), 100),
        )
    except DealWorkflowError as exc:
        raise _workflow_error(exc, request.url.path) from exc


@router.get("/handoffs/{handoff_id}")
async def get_handoff(handoff_id: str, request: Request, current_user: dict = Depends(get_current_user)):
    service = DealWorkflowService(get_db(request))
    try:
        return await service.get_handoff(handoff_id, current_user)
    except DealWorkflowError as exc:
        raise _workflow_error(exc, request.url.path) from exc


@router.post("/handoffs/{handoff_id}/claim")
async def claim_handoff(handoff_id: str, request: Request, current_user: dict = Depends(get_current_user)):
    service = DealWorkflowService(get_db(request))
    try:
        return await service.claim_handoff(handoff_id, current_user)
    except DealWorkflowError as exc:
        raise _workflow_error(exc, request.url.path) from exc


@router.post("/handoffs/{handoff_id}/accept")
async def accept_handoff(handoff_id: str, request: Request, current_user: dict = Depends(get_current_user)):
    service = DealWorkflowService(get_db(request))
    try:
        return await service.accept_handoff(handoff_id, current_user)
    except DealWorkflowError as exc:
        raise _workflow_error(exc, request.url.path) from exc


@router.post("/handoffs/{handoff_id}/decline")
async def decline_handoff(
    handoff_id: str,
    data: Optional[DealHandoffReasonRequest],
    request: Request,
    current_user: dict = Depends(get_current_user),
):
    service = DealWorkflowService(get_db(request))
    try:
        return await service.decline_handoff(
            handoff_id, data.reason if data else None, current_user
        )
    except DealWorkflowError as exc:
        raise _workflow_error(exc, request.url.path) from exc


@router.post("/handoffs/{handoff_id}/withdraw")
async def withdraw_handoff(
    handoff_id: str,
    data: Optional[DealHandoffReasonRequest],
    request: Request,
    current_user: dict = Depends(get_current_user),
):
    service = DealWorkflowService(get_db(request))
    try:
        return await service.withdraw_handoff(
            handoff_id, data.reason if data else None, current_user
        )
    except DealWorkflowError as exc:
        raise _workflow_error(exc, request.url.path) from exc


@router.post("/handoffs/{handoff_id}/return")
async def return_handoff(
    handoff_id: str,
    data: Optional[DealHandoffReasonRequest],
    request: Request,
    current_user: dict = Depends(get_current_user),
):
    service = DealWorkflowService(get_db(request))
    try:
        return await service.return_handoff(
            handoff_id, data.reason if data else None, current_user
        )
    except DealWorkflowError as exc:
        raise _workflow_error(exc, request.url.path) from exc


@router.post("/handoffs/{handoff_id}/reassign")
async def reassign_handoff(
    handoff_id: str,
    data: DealHandoffReassignRequest,
    request: Request,
    current_user: dict = Depends(get_current_user),
):
    service = DealWorkflowService(get_db(request))
    try:
        return await service.reassign_handoff(
            handoff_id, data.to_operator_id, data.reason, current_user
        )
    except DealWorkflowError as exc:
        raise _workflow_error(exc, request.url.path) from exc


# ---------------------------------------------------------------------------
# Phase 5D.4 — Assignment agreements and disposition lifecycle
# ---------------------------------------------------------------------------


@router.get("/assignment-templates")
async def list_assignment_templates(
    request: Request, current_user: dict = Depends(get_current_user)
):
    service = AssignmentDispositionService(get_db(request))
    try:
        return await service.list_templates(current_user)
    except DealWorkflowError as exc:
        raise _workflow_error(exc, request.url.path) from exc


@router.post("/assignment-templates", status_code=201)
async def register_assignment_template(
    data: AssignmentTemplateUpdateRequest,
    request: Request,
    current_user: dict = Depends(get_current_user),
):
    service = AssignmentDispositionService(get_db(request))
    try:
        return await service.register_template(data, current_user)
    except DealWorkflowError as exc:
        raise _workflow_error(exc, request.url.path) from exc


@router.get("/deals/{deal_id}/assignment-disposition")
async def get_assignment_overview(
    deal_id: str, request: Request, current_user: dict = Depends(get_current_user)
):
    service = AssignmentDispositionService(get_db(request))
    try:
        return await service.get_assignment_overview(deal_id, current_user)
    except DealWorkflowError as exc:
        raise _workflow_error(exc, request.url.path) from exc


@router.post("/deals/{deal_id}/assignment-agreements/preview")
async def preview_assignment_agreement(
    deal_id: str,
    request: Request,
    data: Optional[AssignmentAgreementPreviewRequest] = None,
    current_user: dict = Depends(get_current_user),
):
    service = AssignmentDispositionService(get_db(request))
    try:
        buyer_id = data.buyer_id if data else None
        return await service.preview_assignment(deal_id, buyer_id, current_user)
    except DealWorkflowError as exc:
        raise _workflow_error(exc, request.url.path) from exc


@router.post("/deals/{deal_id}/assignment-agreements/dispatch")
async def dispatch_assignment_agreement(
    deal_id: str,
    request: Request,
    data: Optional[AssignmentAgreementDispatchRequest] = None,
    idempotency_key: Optional[str] = Header(None, alias="Idempotency-Key"),
    current_user: dict = Depends(get_current_user),
):
    service = AssignmentDispositionService(get_db(request))
    try:
        payload = data or AssignmentAgreementDispatchRequest()
        return await service.dispatch_assignment(
            deal_id, payload, current_user, header_idempotency_key=idempotency_key
        )
    except DealWorkflowError as exc:
        raise _workflow_error(exc, request.url.path) from exc


@router.post("/deals/{deal_id}/assignment-agreements/external")
async def record_external_assignment_agreement(
    deal_id: str,
    data: AssignmentExternalEvidenceRequest,
    request: Request,
    current_user: dict = Depends(get_current_user),
):
    service = AssignmentDispositionService(get_db(request))
    try:
        return await service.record_external_assignment(deal_id, data, current_user)
    except DealWorkflowError as exc:
        raise _workflow_error(exc, request.url.path) from exc


@router.post("/deals/{deal_id}/assignment-agreements/{agreement_id}/execution")
async def record_assignment_agreement_execution(
    deal_id: str,
    agreement_id: str,
    data: AssignmentExternalEvidenceRequest,
    request: Request,
    current_user: dict = Depends(get_current_user),
):
    service = AssignmentDispositionService(get_db(request))
    try:
        return await service.record_agreement_execution(
            deal_id, agreement_id, data, current_user
        )
    except DealWorkflowError as exc:
        raise _workflow_error(exc, request.url.path) from exc


@router.post("/deals/{deal_id}/stall")
async def stall_deal(
    deal_id: str,
    data: StallRequest,
    request: Request,
    current_user: dict = Depends(get_current_user),
):
    service = AssignmentDispositionService(get_db(request))
    try:
        return await service.stall_deal(deal_id, data, current_user)
    except DealWorkflowError as exc:
        raise _workflow_error(exc, request.url.path) from exc


@router.post("/deals/{deal_id}/engagements/{engagement_id}/outcome")
async def record_buyer_outcome(
    deal_id: str,
    engagement_id: str,
    data: BuyerDispositionOutcomeRequest,
    request: Request,
    current_user: dict = Depends(get_current_user),
):
    service = AssignmentDispositionService(get_db(request))
    try:
        return await service.record_buyer_outcome(
            deal_id, engagement_id, data, current_user
        )
    except DealWorkflowError as exc:
        raise _workflow_error(exc, request.url.path) from exc


@router.post("/deals/{deal_id}/assignment-failed")
async def record_assignment_failed(
    deal_id: str,
    data: AssignmentFailureRequest,
    request: Request,
    current_user: dict = Depends(get_current_user),
):
    service = AssignmentDispositionService(get_db(request))
    try:
        return await service.record_assignment_failed(deal_id, data, current_user)
    except DealWorkflowError as exc:
        raise _workflow_error(exc, request.url.path) from exc


@router.post("/deals/{deal_id}/closing-failed")
async def record_closing_failed(
    deal_id: str,
    data: ClosingOutcomeRequest,
    request: Request,
    current_user: dict = Depends(get_current_user),
):
    service = AssignmentDispositionService(get_db(request))
    try:
        return await service.record_closing_outcome(deal_id, "failed", data, current_user)
    except DealWorkflowError as exc:
        raise _workflow_error(exc, request.url.path) from exc


@router.post("/deals/{deal_id}/closing-delayed")
async def record_closing_delayed(
    deal_id: str,
    data: ClosingOutcomeRequest,
    request: Request,
    current_user: dict = Depends(get_current_user),
):
    service = AssignmentDispositionService(get_db(request))
    try:
        return await service.record_closing_outcome(deal_id, "delayed", data, current_user)
    except DealWorkflowError as exc:
        raise _workflow_error(exc, request.url.path) from exc


@router.post("/deals/{deal_id}/renew-marketing")
async def renew_marketing(
    deal_id: str,
    data: RenewMarketingRequest,
    request: Request,
    current_user: dict = Depends(get_current_user),
):
    service = AssignmentDispositionService(get_db(request))
    try:
        return await service.renew_marketing(deal_id, data, current_user)
    except DealWorkflowError as exc:
        raise _workflow_error(exc, request.url.path) from exc


# ---------------------------------------------------------------------------
# Phase 5E.2 — Cross-deal transaction task projection
# ---------------------------------------------------------------------------


@router.get("/tasks", dependencies=[Depends(require_phase5e)])
async def list_workspace_tasks(
    request: Request,
    status_filter: Optional[str] = Query("open", alias="status"),
    department: Optional[str] = Query(None),
    scope: str = Query("mine"),
    page: int = Query(1, ge=1),
    per_page: int = Query(25, ge=1, le=100),
    current_user: dict = Depends(get_current_user),
):
    from deal_workflow.task_service import TransactionTaskService

    service = TransactionTaskService(get_db(request))
    try:
        return await service.list_tasks(
            current_user,
            status_filter=status_filter,
            department=department,
            scope_mode=scope,
            page=page,
            per_page=per_page,
        )
    except DealWorkflowError as exc:
        raise _workflow_error(exc, request.url.path) from exc


# ---------------------------------------------------------------------------
# Phase 5D.5 — Transaction Coordinator structured tasks & closing readiness
# ---------------------------------------------------------------------------


@router.get("/deals/{deal_id}/tasks")
async def list_transaction_tasks(
    deal_id: str, request: Request, current_user: dict = Depends(get_current_user)
):
    from deal_workflow.task_service import TransactionTaskService
    service = TransactionTaskService(get_db(request))
    try:
        return await service.get_tasks(deal_id, current_user)
    except DealWorkflowError as exc:
        raise _workflow_error(exc, request.url.path) from exc


@router.post("/deals/{deal_id}/tasks", status_code=201)
async def create_transaction_task(
    deal_id: str,
    data: TaskCreateRequest,
    request: Request,
    current_user: dict = Depends(get_current_user),
):
    from deal_workflow.task_service import TransactionTaskService
    service = TransactionTaskService(get_db(request))
    try:
        return await service.create_task(deal_id, data, current_user)
    except DealWorkflowError as exc:
        raise _workflow_error(exc, request.url.path) from exc


@router.get("/deals/{deal_id}/tasks/{task_id}")
async def get_transaction_task(
    deal_id: str,
    task_id: str,
    request: Request,
    current_user: dict = Depends(get_current_user),
):
    from deal_workflow.task_service import TransactionTaskService
    service = TransactionTaskService(get_db(request))
    try:
        return await service.get_task(deal_id, task_id, current_user)
    except DealWorkflowError as exc:
        raise _workflow_error(exc, request.url.path) from exc


@router.patch("/deals/{deal_id}/tasks/{task_id}")
async def update_transaction_task(
    deal_id: str,
    task_id: str,
    data: TaskUpdateRequest,
    request: Request,
    current_user: dict = Depends(get_current_user),
):
    from deal_workflow.task_service import TransactionTaskService
    service = TransactionTaskService(get_db(request))
    try:
        return await service.update_task(deal_id, task_id, data, current_user)
    except DealWorkflowError as exc:
        raise _workflow_error(exc, request.url.path) from exc


@router.get("/deals/{deal_id}/closing-readiness")
async def get_closing_readiness(
    deal_id: str, request: Request, current_user: dict = Depends(get_current_user)
):
    from deal_workflow.task_service import TransactionTaskService
    service = TransactionTaskService(get_db(request))
    try:
        return await service.get_closing_readiness(deal_id, current_user)
    except DealWorkflowError as exc:
        raise _workflow_error(exc, request.url.path) from exc


@router.post("/deals/{deal_id}/closing-responsibility-exception")
async def record_closing_responsibility_exception(
    deal_id: str,
    data: ClosingExceptionRequest,
    request: Request,
    current_user: dict = Depends(get_current_user),
):
    from deal_workflow.task_service import TransactionTaskService
    service = TransactionTaskService(get_db(request))
    try:
        return await service.record_closing_exception(deal_id, data, current_user)
    except DealWorkflowError as exc:
        raise _workflow_error(exc, request.url.path) from exc
