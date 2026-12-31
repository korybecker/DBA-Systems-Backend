"""
backend/deal_workflow/assignment_service.py

Phase 5D.4 assignment agreement workflow and disposition lifecycle.

Integrates assignment agreements with the existing canonical deal, property
(lead), buyer engagement, document library, and provider (Documenso) records:

- Organization-approved assignment template registration (no invented terms).
- Preview rendered from the exact deal/property/selected buyer/recorded terms.
- Atomic idempotent dispatch reservation with migration 116 integrity
  protections applied to the provider envelope documents row.
- Durable factual provider-success recording independent of later permission
  or responsibility changes; authorization-dependent progression is separate.
- Explicit verified execution evidence (provider completion or externally
  executed agreement) required before an assignment is considered executed.
- Disposition lifecycle: stalled negotiations/follow-ups, rejected/withdrawn
  buyers, failed assignments, delayed/failed closings, and authorized audited
  reopening for renewed marketing that preserves history and prior cycles.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import re
import uuid
from datetime import datetime, timedelta, timezone
from typing import Any, Optional

import asyncpg

from core.contributions import record_contribution
from core.db import transaction
from core.email import is_synthetic_placeholder_email
from core.training import is_training_restricted
from deal_workflow.constants import ASSIGNMENT_TEMPLATE_MISSING_MESSAGE
from loi.generator import LOIGenerator, PLACEHOLDER_TOKENS
from deal_workflow.readiness import (
    contract_evidence,
    contract_executed,
    valid_iso_timestamp,
)
from deal_workflow.schemas import (
    AssignmentExternalEvidenceRequest,
    AssignmentFailureRequest,
    AssignmentTemplateUpdateRequest,
    BuyerDispositionOutcomeRequest,
    ClosingOutcomeRequest,
    RenewMarketingRequest,
    StallRequest,
)
from deal_workflow.service import (
    DealWorkflowConflict,
    DealWorkflowError,
    DealWorkflowForbidden,
    DealWorkflowNotFound,
    DealWorkflowService,
    DealWorkflowValidation,
)
from deals.permissions import redact_deal_metadata
from deals.service import _deal_context, _insert_deal_event

ASSIGNMENT_TEMPLATE_KEY = "assignment_agreement"
AGREEMENT_STATUSES = (
    "draft", "dispatching", "dispatched", "dispatch_uncertain",
    "failed", "executed", "voided", "superseded",
)


class AssignmentDispatchError(DealWorkflowError):
    status_code = 502
    slug = "assignment-dispatch-failed"
    title = "Assignment Dispatch Failed"


class AssignmentDispatchUncertain(DealWorkflowError):
    status_code = 409
    slug = "assignment-dispatch-uncertain"
    title = "Assignment Dispatch Uncertain"


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def _parse_dt(value: Any) -> Optional[datetime]:
    if not value or not isinstance(value, str):
        return None
    try:
        dt = datetime.fromisoformat(value.strip().replace("Z", "+00:00"))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.astimezone(timezone.utc)
    except ValueError:
        return None


def _money(cents: Any) -> str:
    if cents is None:
        return ""
    try:
        return f"${int(cents) / 100:,.2f}"
    except (TypeError, ValueError):
        return ""


def _status_rowcount(result: Any) -> int:
    try:
        return int(str(result).split()[-1])
    except Exception:
        return 0


def _hash_payload(payload: Any) -> str:
    encoded = json.dumps(payload, sort_keys=True, separators=(",", ":"), default=str).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


def _render_template(html_content: str, context: dict[str, Any]) -> str:
    def repl(match: re.Match) -> str:
        key = match.group(1).strip()
        value = context.get(key)
        if value is None:
            return ""
        return str(value)
    return re.sub(r"\{\{\s*([a-zA-Z0-9_]+)\s*\}\}", repl, html_content or "")


def _buyer_name(buyer: Optional[dict]) -> Optional[str]:
    if not buyer:
        return None
    return (buyer.get("full_name") or "").strip() or None


def _buyer_email(buyer: Optional[dict]) -> Optional[str]:
    if not buyer:
        return None
    return (buyer.get("email") or "").strip() or None


REQUIRED_ASSIGNMENT_SIGNATURE_TOKENS = ("{{signature, r1}}", "{{signature, r2}}")


def _has_signature_token(html_content: str, party: str) -> bool:
    token = "{{signature, " + party + "}}"
    return token in (html_content or "")


def _has_required_signature_tokens(html_content: str) -> bool:
    return _has_signature_token(html_content, "r1") and _has_signature_token(html_content, "r2")


def _valid_email(value: Any) -> bool:
    return bool(re.match(r"^[^@\s]+@[^@\s]+\.[^@\s]+$", str(value or "").strip()))


async def _emit_assignment_notification(
    conn,
    *,
    event_type: str,
    deal: dict,
    agreement: dict,
    actor_operator_id: Optional[str],
    performed_by_operator_id: Optional[str] = None,
) -> None:
    try:
        from notifications.service import NotificationService

        if event_type == "assignment_agreement.executed":
            title = "Assignment execution verified"
            body = "Verified execution evidence was recorded for the assignment agreement."
        else:
            title = "Assignment agreement dispatched"
            body = "The assignment agreement was dispatched for signature. Dispatch is not execution."
        rows = await conn.fetch(
            """
            SELECT operator_id FROM deal_responsibilities
            WHERE deal_id = $1 AND department = 'dispositions' AND operator_id IS NOT NULL
            UNION
            SELECT operator_id FROM deal_responsibilities
            WHERE deal_id = $1 AND department = 'transaction_coordination' AND operator_id IS NOT NULL
            """,
            deal["id"],
        )
        recipients = [r["operator_id"] for r in rows if r.get("operator_id")]
        for extra in (
            agreement.get("created_by_operator_id"),
            agreement.get("dispatched_by_operator_id"),
        ):
            if extra:
                recipients.append(extra)
        exclude = [actor_operator_id] if actor_operator_id else []
        if event_type == "assignment_agreement.executed" and performed_by_operator_id:
            exclude.append(performed_by_operator_id)
        recipients = [r for r in dict.fromkeys(recipients) if r and r not in exclude]
        if not recipients:
            return
        await NotificationService(conn).emit(
            event_type=event_type,
            organization_id=deal.get("organization_id"),
            title=title,
            body=body,
            entity_type="deal_assignment_agreement",
            entity_id=agreement.get("id"),
            link=f"/leads/{deal.get('lead_id')}?deal={deal.get('id')}",
            recipient_operator_ids=recipients,
            exclude_operator_ids=exclude,
            dedupe_suffix=f"assignment_agreement:{agreement.get('id')}:{event_type.split('.')[-1]}",
        )
    except Exception:
        import logging
        logging.getLogger("deal_workflow").exception(
            "Phase 5D assignment notification failed for %s (%s)",
            agreement.get("id"), event_type,
        )


class AssignmentDispositionService:
    def __init__(self, db: Any):
        self.db = db
        self.wf = DealWorkflowService(db)
        self.generator = LOIGenerator()

    # ── Shared authorization helpers ─────────────────────────────────────
    async def _load(
        self, conn: Any, current_user: dict, deal_id: str, *, lock: bool = False
    ) -> tuple[dict, dict, Any, dict]:
        actor = await self.wf._require_actor(conn, current_user)
        if current_user.get("organization_id") and actor.get("organization_id") != current_user.get("organization_id"):
            raise DealWorkflowForbidden("Your organization context does not match your account.")
        deal = await self.wf._fetch_deal(conn, actor["organization_id"], deal_id, for_update=lock)
        perms, context = await self.wf._load_permissions(conn, actor, current_user, deal)
        if not perms.can_read:
            raise DealWorkflowForbidden("You do not have access to this deal.")
        return actor, deal, perms, context

    async def _can_manage_lifecycle(
        self, conn: Any, actor: dict, current_user: dict, deal: dict, perms: Any, context: dict
    ) -> bool:
        if actor.get("role") == "admin":
            return True
        if perms.can_manage_engagements:
            return True
        if actor.get("role") == "manager" and actor.get("can_manage_dispositions"):
            if await self.wf._is_manager_in_deal_scope(conn, actor, current_user, context, deal):
                return True
        return False

    async def _can_manage_closing_outcome(
        self, conn: Any, actor: dict, current_user: dict, deal: dict, perms: Any, context: dict
    ) -> bool:
        if await self._can_manage_lifecycle(conn, actor, current_user, deal, perms, context):
            return True
        if perms.can_close:
            return True
        if perms.is_tc_owner and perms.can_coordinate_transactions:
            return True
        return False

    async def _can_reopen_marketing(
        self, conn: Any, actor: dict, current_user: dict, deal: dict, context: dict
    ) -> bool:
        if actor.get("role") == "admin":
            return True
        if actor.get("role") != "manager":
            return False
        if not (actor.get("can_manage_dispositions") or actor.get("can_manage_deal_corrections")):
            return False
        return await self.wf._is_manager_in_deal_scope(conn, actor, current_user, context, deal)

    def _can_manage_templates(self, actor: dict) -> bool:
        if actor.get("role") == "admin":
            return True
        return bool(
            actor.get("role") == "manager" and actor.get("can_manage_deal_corrections")
        )

    # ── Templates ────────────────────────────────────────────────────────
    async def _active_template(self, conn: Any, organization_id: str) -> Optional[dict]:
        row = await conn.fetchrow(
            """
            SELECT * FROM deal_assignment_templates
            WHERE organization_id = $1 AND is_active = 1
            ORDER BY version DESC LIMIT 1
            """,
            organization_id,
        )
        return dict(row) if row else None

    async def list_templates(self, current_user: dict) -> dict:
        async with transaction(self.db) as conn:
            actor = await self.wf._require_actor(conn, current_user)
            rows = await conn.fetch(
                """
                SELECT id, organization_id, name, version, is_active,
                       signatory_name, signatory_email,
                       approved_by_operator_id, approved_at, notes,
                       created_by_operator_id, created_at, updated_at
                FROM deal_assignment_templates
                WHERE organization_id = $1
                ORDER BY version DESC
                """,
                actor["organization_id"],
            )
            return {
                "items": [dict(r) for r in rows],
                "active_template": await self._active_template(conn, actor["organization_id"]) and (
                    await self._template_public(await self._active_template(conn, actor["organization_id"]))
                ),
                "missing_template": (await self._active_template(conn, actor["organization_id"])) is None,
                "missing_template_message": ASSIGNMENT_TEMPLATE_MISSING_MESSAGE,
                "can_manage": self._can_manage_templates(actor),
            }

    @staticmethod
    async def _template_public(tpl: Optional[dict]) -> Optional[dict]:
        if not tpl:
            return None
        return {
            "id": tpl.get("id"),
            "name": tpl.get("name"),
            "version": tpl.get("version"),
            "is_active": bool(tpl.get("is_active")),
            "signatory_name": tpl.get("signatory_name"),
            "signatory_email": tpl.get("signatory_email"),
            "approved_by_operator_id": tpl.get("approved_by_operator_id"),
            "approved_at": tpl.get("approved_at"),
            "notes": tpl.get("notes"),
            "created_at": tpl.get("created_at"),
            "updated_at": tpl.get("updated_at"),
        }

    async def register_template(
        self, data: AssignmentTemplateUpdateRequest, current_user: dict
    ) -> dict:
        async with transaction(self.db) as conn:
            actor = await self.wf._require_actor(conn, current_user)
            if not self._can_manage_templates(actor):
                raise DealWorkflowForbidden(
                    "Registering an assignment agreement template requires administrator authority "
                    "(or a scoped manager with deal correction capability)."
                )
            name = (data.name or "").strip()
            html = data.html_content or ""
            signatory_name = str(getattr(data, "signatory_name", "") or "").strip()
            signatory_email = str(getattr(data, "signatory_email", "") or "").strip()
            if not name:
                raise DealWorkflowValidation("Template name is required.")
            if not html.strip():
                raise DealWorkflowValidation("Template html_content is required.")
            if len(html) > 200_000:
                raise DealWorkflowValidation("Template html_content is too large.")
            if not signatory_name or not signatory_email:
                raise DealWorkflowValidation(
                    "An approved company signatory name and email are required on the assignment template."
                )
            if not _valid_email(signatory_email) or is_synthetic_placeholder_email(signatory_email):
                raise DealWorkflowValidation("The approved signatory email must be a valid company email address.")
            if not _has_required_signature_tokens(html):
                raise DealWorkflowValidation(
                    "The approved assignment template must include signature fields for both parties: "
                    "{{signature, r1}} (buyer/assignee) and {{signature, r2}} (company assignor)."
                )
            notes = (data.notes or "").strip() or None
            now = _now_iso()
            current_max = await conn.fetchval(
                "SELECT COALESCE(MAX(version), 0) FROM deal_assignment_templates WHERE organization_id = $1",
                actor["organization_id"],
            )
            version = int(current_max or 0) + 1
            await conn.execute(
                "UPDATE deal_assignment_templates SET is_active = 0, updated_at = $2 WHERE organization_id = $1 AND is_active = 1",
                actor["organization_id"], now,
            )
            template_id = str(uuid.uuid4())
            await conn.execute(
                """
                INSERT INTO deal_assignment_templates (
                    id, organization_id, name, html_content, version, is_active,
                    notes, signatory_name, signatory_email,
                    created_by_operator_id, approved_by_operator_id,
                    approved_at, created_at, updated_at
                ) VALUES ($1,$2,$3,$4,$5,1,$6,$7,$8,$9,$9,$10,$10,$10)
                """,
                template_id, actor["organization_id"], name, html, version,
                notes, signatory_name, signatory_email, actor["id"], now,
            )
            row = dict(await conn.fetchrow(
                "SELECT * FROM deal_assignment_templates WHERE id = $1", template_id
            ))
            return {
                "template": await self._template_public(row),
                "active_template": await self._template_public(row),
                "missing_template": False,
            }

    # ── Contract / agreement context ─────────────────────────────────────
    async def _active_cycle(self, conn: Any, deal: dict) -> Optional[dict]:
        if deal.get("active_marketing_cycle_id"):
            row = await conn.fetchrow(
                "SELECT * FROM deal_marketing_cycles WHERE id = $1 AND deal_id = $2",
                deal["active_marketing_cycle_id"], deal["id"],
            )
            if row:
                return dict(row)
        row = await conn.fetchrow(
            """
            SELECT * FROM deal_marketing_cycles
            WHERE deal_id = $1 AND status IN ('open','active')
            ORDER BY cycle_number DESC LIMIT 1
            """,
            deal["id"],
        )
        return dict(row) if row else None

    async def _selected_buyer_context(
        self, conn: Any, deal: dict
    ) -> dict:
        buyer_id = deal.get("assignment_buyer_id")
        buyer = None
        engagement = None
        if buyer_id:
            b_row = await conn.fetchrow(
                "SELECT * FROM buyers WHERE id = $1 AND deleted_at IS NULL",
                buyer_id,
            )
            if b_row and b_row.get("organization_id") == deal["organization_id"]:
                buyer = dict(b_row)
            e_row = await conn.fetchrow(
                """
                SELECT * FROM deal_buyer_engagements
                WHERE deal_id = $1 AND buyer_id = $2
                ORDER BY updated_at DESC LIMIT 1
                """,
                deal["id"], buyer_id,
            )
            engagement = dict(e_row) if e_row else None
        return {"buyer_id": buyer_id, "buyer": buyer, "engagement": engagement}

    @staticmethod
    def _terms_payload(deal: dict, buyer: Optional[dict]) -> dict:
        return {
            "deal_id": deal.get("id"),
            "lead_id": deal.get("lead_id"),
            "transaction_type": deal.get("transaction_type"),
            "property_address": deal.get("lead_address"),
            "owner_name": deal.get("lead_owner_name"),
            "acquisition_purchase_price_cents": deal.get("acquisition_purchase_price_cents"),
            "buyer_assignment_price_cents": deal.get("buyer_assignment_price_cents"),
            "expected_assignment_fee_cents": deal.get("expected_assignment_fee_cents"),
            "actual_assignment_fee_cents": deal.get("actual_assignment_fee_cents"),
            "closing_target_date": deal.get("closing_target_date"),
            "financing_structure": deal.get("financing_structure"),
            "buyer_id": buyer.get("id") if buyer else None,
            "buyer_name": _buyer_name(buyer),
            "buyer_email": _buyer_email(buyer),
        }

    async def _resolve_dispatch_context(
        self, conn: Any, deal: dict, *, requested_buyer_id: Optional[str] = None
    ) -> dict:
        blockers: list[dict[str, str]] = []
        warnings: list[dict[str, str]] = []
        tx = deal.get("transaction_type")
        if tx != "assignment":
            blockers.append({
                "code": "non_assignment_structure",
                "message": "Assignment agreements and assignment execution milestones apply only to assignment transactions.",
            })
        if deal.get("stage") in ("closed", "fell_through"):
            blockers.append({
                "code": "deal_terminal",
                "message": "The deal is already closed or fell through; assignment agreements cannot be generated for it.",
            })
        buyer_ctx = await self._selected_buyer_context(conn, deal)
        buyer = buyer_ctx["buyer"]
        engagement = buyer_ctx["engagement"]
        buyer_id = deal.get("assignment_buyer_id")
        if requested_buyer_id and requested_buyer_id != buyer_id:
            blockers.append({
                "code": "buyer_mismatch",
                "message": "The requested buyer is not the deal's authoritative selected buyer.",
            })
        if not buyer_id:
            blockers.append({
                "code": "missing_selected_buyer",
                "message": "Select an authoritative buyer on the deal before generating an assignment agreement.",
            })
        elif not buyer:
            blockers.append({
                "code": "missing_selected_buyer",
                "message": "The selected buyer could not be found in this organization.",
            })
        elif not engagement or engagement.get("status") != "selected":
            blockers.append({
                "code": "buyer_not_selected",
                "message": "The selected buyer must have an active selected engagement on this deal.",
            })
        if buyer:
            if not _buyer_name(buyer):
                blockers.append({
                    "code": "missing_buyer_name",
                    "message": "The selected buyer's legal name is required for the agreement.",
                })
            if not _buyer_email(buyer):
                blockers.append({
                    "code": "missing_buyer_email",
                    "message": "The selected buyer's email address is required for provider dispatch.",
                })
            elif is_synthetic_placeholder_email(_buyer_email(buyer)):
                blockers.append({
                    "code": "invalid_buyer_email",
                    "message": "The selected buyer's email cannot be a synthetic placeholder address.",
                })
        acquisition_price = deal.get("acquisition_purchase_price_cents")
        if acquisition_price is None or int(acquisition_price) <= 0:
            blockers.append({
                "code": "missing_acquisition_terms",
                "message": "Recorded acquisition purchase price is required.",
            })
        buyer_price = deal.get("buyer_assignment_price_cents")
        if tx == "assignment" and (buyer_price is None or int(buyer_price) <= 0):
            blockers.append({
                "code": "missing_assignment_price",
                "message": "Recorded buyer assignment price is required; assignment prices are never fabricated.",
            })
        if not contract_executed(deal):
            blockers.append({
                "code": "missing_contract_evidence",
                "message": "Acquisition contract execution evidence is required before assignment agreements.",
            })
        template = await self._active_template(conn, deal["organization_id"])
        if template is None:
            blockers.append({
                "code": "missing_template",
                "message": ASSIGNMENT_TEMPLATE_MISSING_MESSAGE,
            })
        else:
            signatory_name = str(template.get("signatory_name") or "").strip()
            signatory_email = str(template.get("signatory_email") or "").strip()
            if not signatory_name or not signatory_email:
                blockers.append({
                    "code": "missing_signatory",
                    "message": "The approved assignment template is missing the authorized company signatory name/email; register a compliant approved template before dispatch.",
                })
            elif not _valid_email(signatory_email) or is_synthetic_placeholder_email(signatory_email):
                blockers.append({
                    "code": "invalid_signatory_email",
                    "message": "The approved assignment template signatory email is not a valid company email address.",
                })
            if not _has_required_signature_tokens(template.get("html_content") or ""):
                blockers.append({
                    "code": "missing_signature_fields",
                    "message": "The approved assignment template must contain signature fields for both parties: {{signature, r1}} (buyer/assignee) and {{signature, r2}} (company assignor).",
                })
        if deal.get("assignment_failed_at"):
            blockers.append({
                "code": "assignment_failed",
                "message": "The current assignment is marked failed. Authorized renewed marketing must open a replacement cycle before dispatching a new agreement.",
            })
        cycle = await self._active_cycle(conn, deal)
        if deal.get("stalled_at"):
            warnings.append({
                "code": "deal_stalled",
                "message": deal.get("stalled_reason") or "The disposition is marked stalled.",
            })
        terms = self._terms_payload(deal, buyer)
        payload = {
            "deal_id": deal["id"],
            "lead_id": deal["lead_id"],
            "organization_id": deal["organization_id"],
            "buyer_id": buyer_id,
            "buyer_engagement_id": engagement.get("id") if engagement else None,
            "marketing_cycle_id": cycle.get("id") if cycle else None,
            "template_id": template.get("id") if template else None,
            "template_version": template.get("version") if template else None,
            "template_signatory_name": template.get("signatory_name") if template else None,
            "template_signatory_email": template.get("signatory_email") if template else None,
            "terms": terms,
        }
        return {
            "deal": deal,
            "buyer_ctx": buyer_ctx,
            "buyer_id": buyer_id,
            "buyer": buyer,
            "engagement": engagement,
            "template": template,
            "cycle": cycle,
            "cycle_id": cycle.get("id") if cycle else None,
            "terms": terms,
            "payload": payload,
            "payload_hash": _hash_payload(payload),
            "blockers": blockers,
            "warnings": warnings,
        }

    def _render_context(
        self, deal: dict, buyer: Optional[dict], executed_at: str,
        template: Optional[dict] = None,
    ) -> dict[str, Any]:
        template = template or {}
        return {
            "deal_id": deal.get("id") or "",
            "lead_id": deal.get("lead_id") or "",
            "property_address": deal.get("lead_address") or "",
            "owner_name": deal.get("lead_owner_name") or "",
            "buyer_name": _buyer_name(buyer) or "",
            "buyer_email": _buyer_email(buyer) or "",
            "buyer_id": buyer.get("id") if buyer else "",
            "assignor_name": str(template.get("signatory_name") or "").strip(),
            "assignor_email": str(template.get("signatory_email") or "").strip(),
            "company_signatory_name": str(template.get("signatory_name") or "").strip(),
            "company_signatory_email": str(template.get("signatory_email") or "").strip(),
            "acquisition_price": _money(deal.get("acquisition_purchase_price_cents")),
            "buyer_assignment_price": _money(deal.get("buyer_assignment_price_cents")),
            "expected_assignment_fee": _money(deal.get("expected_assignment_fee_cents")),
            "transaction_type": deal.get("transaction_type") or "",
            "closing_target_date": deal.get("closing_target_date") or "",
            "agreement_date": executed_at[:10],
        }

    # ── Preview ──────────────────────────────────────────────────────────
    async def preview_assignment(
        self, deal_id: str, buyer_id: Optional[str], current_user: dict
    ) -> dict:
        async with transaction(self.db) as conn:
            actor, deal, perms, context = await self._load(conn, current_user, deal_id)
            if not (
                perms.can_dispatch_assignment
                or perms.can_prepare_marketing
                or perms.can_execute_assignment
                or perms.is_admin
                or perms.is_manager
            ):
                raise DealWorkflowForbidden(
                    "Preparing an assignment agreement requires disposition authority and the assignment dispatch capability."
                )
            resolved = await self._resolve_dispatch_context(
                conn, deal, requested_buyer_id=buyer_id
            )
            template = resolved["template"]
            buyer = resolved["buyer"]
            now = _now_iso()
            rendered = None
            if template and buyer:
                rendered = _render_template(
                    template.get("html_content") or "",
                    self._render_context(deal, buyer, now, template),
                )
            await _insert_deal_event(
                conn,
                organization_id=deal["organization_id"],
                deal_id=deal["id"],
                lead_id=deal["lead_id"],
                event_type="assignment_document_previewed",
                from_stage=deal.get("stage"),
                to_stage=deal.get("stage"),
                actor_operator_id=actor["id"],
                performed_by_operator_id=actor["id"],
                buyer_id=resolved["buyer_id"],
                occurred_at=now,
                metadata={
                    "buyer_id": resolved["buyer_id"],
                    "template_id": template.get("id") if template else None,
                    "template_version": template.get("version") if template else None,
                    "marketing_cycle_id": resolved["cycle_id"],
                    "payload_hash": resolved["payload_hash"],
                    "blocker_codes": [b["code"] for b in resolved["blockers"]],
                },
            )
            return {
                "deal_id": deal["id"],
                "lead_id": deal["lead_id"],
                "address": deal.get("lead_address"),
                "transaction_type": deal.get("transaction_type"),
                "stage": deal.get("stage"),
                "buyer": {
                    "id": resolved["buyer_id"],
                    "name": _buyer_name(buyer),
                    "email": _buyer_email(buyer),
                    "engagement_id": resolved["engagement"].get("id") if resolved["engagement"] else None,
                    "engagement_status": resolved["engagement"].get("status") if resolved["engagement"] else None,
                },
                "template": await self._template_public(template),
                "missing_template_message": ASSIGNMENT_TEMPLATE_MISSING_MESSAGE,
                "rendered_html": rendered,
                "payload": resolved["payload"],
                "payload_hash": resolved["payload_hash"],
                "blockers": resolved["blockers"],
                "warnings": resolved["warnings"],
                "ready_to_dispatch": not resolved["blockers"],
            }

    # ── Dispatch ─────────────────────────────────────────────────────────
    def _assignment_agreement_matches_request(
        self,
        existing: dict,
        *,
        deal: dict,
        buyer_id: Optional[str],
        cycle_id: Optional[str],
        template_version: Any,
        payload_hash: str,
    ) -> bool:
        return bool(
            existing.get("organization_id") == deal.get("organization_id")
            and existing.get("deal_id") == deal.get("id")
            and existing.get("lead_id") == deal.get("lead_id")
            and existing.get("source_type") == "generated"
            and existing.get("buyer_id") == buyer_id
            and (existing.get("marketing_cycle_id") or None) == (cycle_id or None)
            and existing.get("template_version") == template_version
            and existing.get("provider_payload_hash") == payload_hash
        )

    def _idempotency_conflict(self) -> DealWorkflowConflict:
        return DealWorkflowConflict(
            "The assignment agreement idempotency key conflicts with an earlier request. "
            "Use the original request or a new key."
        )

    async def _build_assignment_pdf(self, rendered_html: str) -> tuple[bytes, dict]:
        """Render the approved assignment agreement to PDF and locate the exact
        signature-field tokens for provider field positioning."""
        if not _has_required_signature_tokens(rendered_html):
            raise ValueError(
                "Rendered assignment agreement is missing required signature fields for both parties."
            )
        hidden_html = LOIGenerator._hide_placeholder_tokens(rendered_html)
        pdf_bytes = await asyncio.to_thread(self.generator.generate_pdf_bytes, hidden_html)
        positions = await asyncio.to_thread(self.generator.extract_placeholder_positions, pdf_bytes)
        for token in REQUIRED_ASSIGNMENT_SIGNATURE_TOKENS:
            if not positions.get(token):
                raise ValueError(
                    f"Rendered assignment agreement PDF is missing required signature field {token}."
                )
        return pdf_bytes, positions

    async def _send_via_provider(
        self, *, deal: dict, buyer: dict, agreement_id: str, pdf_bytes: bytes,
        placeholder_positions: dict, template: dict, title: str,
    ) -> dict:
        """Provider transport boundary for the approved rendered agreement.

        The buyer is the assignee (r1) and the approved company signatory is
        the assignor (r2); neither party is duplicated or invented.
        """
        from documenso.service import DocumensoService
        buyer_name = _buyer_name(buyer) or ""
        buyer_email = _buyer_email(buyer) or ""
        assignor_name = str(template.get("signatory_name") or "").strip()
        assignor_email = str(template.get("signatory_email") or "").strip()
        if not buyer_name or not buyer_email or not assignor_name or not assignor_email:
            raise ValueError(
                "Assignment agreement dispatch requires the selected buyer identity and approved company signatory."
            )
        if buyer_email.strip().lower() == assignor_email.strip().lower():
            raise ValueError(
                "Assignment agreement signing parties must be distinct buyer/assignee and company assignor recipients."
            )
        return await DocumensoService().send_contract_for_signature(
            pdf_bytes=pdf_bytes,
            lead_id=deal["lead_id"] or "",
            seller_name=assignor_name,
            seller_email=assignor_email,
            buyer_name=buyer_name,
            buyer_email=buyer_email,
            placeholder_positions=placeholder_positions,
            title=title,
        )

    async def _revalidate_live_dispatch(
        self,
        *,
        deal_id: str,
        current_user: dict,
        payload_hash: str,
        buyer_id: str,
        actor_id: str,
        organization_id: str,
        requested_buyer_id: Optional[str],
    ) -> None:
        async with transaction(self.db) as conn:
            actor2 = await self.wf._require_actor(conn, current_user)
            if actor2["id"] != actor_id or actor2.get("organization_id") != organization_id:
                raise DealWorkflowForbidden("Live operator identity changed before dispatch.")
            deal2 = await self.wf._fetch_deal(
                conn, actor2["organization_id"], deal_id, for_update=True
            )
            perms2, context2 = await self.wf._load_permissions(conn, actor2, current_user, deal2)
            if not perms2.can_dispatch_assignment:
                raise DealWorkflowForbidden(
                    "Assignment agreement dispatch authorization was revoked before provider dispatch."
                )
            resolved2 = await self._resolve_dispatch_context(
                conn, deal2, requested_buyer_id=requested_buyer_id
            )
            if resolved2["blockers"]:
                detail = "; ".join(b["message"] for b in resolved2["blockers"])
                raise DealWorkflowConflict(
                    f"Assignment agreement dispatch revalidation failed: {detail}"
                )
            if resolved2["payload_hash"] != payload_hash:
                raise DealWorkflowConflict(
                    "Deal terms, selected buyer, template, or marketing cycle changed before dispatch; "
                    "review the agreement again before sending."
                )
            if resolved2["buyer_id"] != buyer_id:
                raise DealWorkflowConflict("The authoritative selected buyer changed before dispatch.")

    async def dispatch_assignment(
        self,
        deal_id: str,
        data: Any,
        current_user: dict,
        *,
        header_idempotency_key: Optional[str] = None,
    ) -> dict:
        # Phase A — live authorization, validation, and atomic reservation.
        async with transaction(self.db) as conn:
            actor, deal, perms, context = await self._load(conn, current_user, deal_id, lock=True)
            if not perms.can_dispatch_assignment:
                raise DealWorkflowForbidden(
                    "Dispatching an assignment agreement requires disposition authority "
                    "and the explicit assignment agreement dispatch capability."
                )
            resolved = await self._resolve_dispatch_context(
                conn, deal, requested_buyer_id=data.buyer_id
            )
            if resolved["blockers"]:
                detail = "; ".join(b["message"] for b in resolved["blockers"])
                raise DealWorkflowConflict(f"Assignment agreement dispatch blocked: {detail}")
            template = resolved["template"]
            buyer = resolved["buyer"]
            buyer_id = resolved["buyer_id"]
            payload = resolved["payload"]
            payload_hash = resolved["payload_hash"]
            provided_key = (data.idempotency_key or header_idempotency_key or "").strip() or None
            idem_key = provided_key or f"assignment:{payload_hash}"
            existing = await conn.fetchrow(
                """
                SELECT * FROM deal_assignment_agreements
                WHERE organization_id = $1 AND idempotency_key = $2
                """,
                deal["organization_id"], idem_key,
            )
            if existing:
                existing_dict = dict(existing)
                if not self._assignment_agreement_matches_request(
                    existing_dict,
                    deal=deal,
                    buyer_id=buyer_id,
                    cycle_id=resolved["cycle_id"],
                    template_version=template.get("version"),
                    payload_hash=payload_hash,
                ):
                    raise self._idempotency_conflict()
                if existing_dict["status"] in ("dispatched", "executed"):
                    return {
                        "agreement": await self._agreement_public(conn, existing_dict, deal, perms=perms),
                        "already_dispatched": True,
                        "mock": bool(
                            json.loads(existing_dict.get("provider_response_json") or "{}").get("mock")
                        ),
                    }
                raise DealWorkflowConflict(
                    "The assignment agreement dispatch for these exact inputs is already in progress "
                    "or its outcome is uncertain/failed. Reconcile the existing document instead of resending."
                )
            active_existing = await conn.fetchrow(
                """
                SELECT id, status FROM deal_assignment_agreements
                WHERE deal_id = $1 AND buyer_id = $2
                  AND COALESCE(marketing_cycle_id, '') = COALESCE($3, '')
                  AND status IN ('dispatching', 'dispatch_uncertain', 'dispatched', 'executed')
                ORDER BY created_at DESC LIMIT 1
                """,
                deal_id, buyer_id, resolved["cycle_id"],
            )
            if active_existing:
                raise DealWorkflowConflict(
                    "An active assignment agreement already exists for this deal, buyer, and marketing cycle. "
                    "Use the existing agreement or explicitly void/supersede it before dispatching another."
                )
            now = _now_iso()
            agreement_id = str(uuid.uuid4())
            doc_id = str(uuid.uuid4())
            rendered = _render_template(
                template.get("html_content") or "",
                self._render_context(deal, buyer, now, template),
            )
            title = f"Assignment Agreement — {deal.get('lead_address') or deal['id']}"
            recipient_json = json.dumps({
                "buyer_name": _buyer_name(buyer),
                "buyer_email": _buyer_email(buyer),
                "buyer_id": buyer_id,
                "signatory_name": str(template.get("signatory_name") or "").strip(),
                "signatory_email": str(template.get("signatory_email") or "").strip(),
            }, sort_keys=True)
            await conn.execute(
                """
                INSERT INTO documents (
                    id, organization_id, lead_id, kind, template_key, title, status,
                    created_by, payload_json, recipient_json, idempotency_key,
                    created_at, updated_at
                ) VALUES ($1,$2,$3,'envelope','assignment_agreement',$4,'dispatching',$5,$6,$7,$8,$9,$9)
                ON CONFLICT (idempotency_key) WHERE idempotency_key IS NOT NULL DO NOTHING
                """,
                doc_id, deal["organization_id"], deal["lead_id"], title,
                actor.get("username"), json.dumps({
                    "agreement_id": agreement_id,
                    "payload": payload,
                    "payload_hash": payload_hash,
                    "rendered_html": rendered,
                }, sort_keys=True),
                recipient_json, f"assignment-agreement:{agreement_id}", now,
            )
            try:
                await conn.execute(
                    """
                    INSERT INTO deal_assignment_agreements (
                        id, organization_id, deal_id, lead_id, buyer_id, source_type,
                        status, document_id, template_version, payload_json,
                        created_by_operator_id, created_at, updated_at, idempotency_key,
                        marketing_cycle_id, buyer_engagement_id, provider_payload_hash
                    ) VALUES ($1,$2,$3,$4,$5,'generated','dispatching',$6,$7,$8,$9,$10,$10,$11,$12,$13,$14)
                    """,
                    agreement_id, deal["organization_id"], deal["id"], deal["lead_id"],
                    buyer_id, doc_id, template.get("version"),
                    json.dumps({
                        "payload": payload,
                        "payload_hash": payload_hash,
                        "rendered_html": rendered,
                        "term_snapshot": resolved["terms"],
                    }, sort_keys=True),
                    actor["id"], now, idem_key, resolved["cycle_id"],
                    resolved["engagement"].get("id") if resolved["engagement"] else None,
                    payload_hash,
                )
            except asyncpg.UniqueViolationError as exc:
                if getattr(exc, "constraint_name", "") == "uq_deal_assignment_agreements_idempotency":
                    # Rollback removes the reserved document row; never leak
                    # the competing agreement's buyer/provider information.
                    raise self._idempotency_conflict() from exc
                raise
            await conn.execute(
                """
                INSERT INTO document_events (id, document_id, event_type, actor, meta_json, created_at)
                VALUES ($1,$2,'dispatch_started',$3,$4,$5) ON CONFLICT (id) DO NOTHING
                """,
                str(uuid.uuid4()), doc_id, actor.get("username"),
                json.dumps({"agreement_id": agreement_id, "deal_id": deal_id, "buyer_id": buyer_id}),
                now,
            )
            reserved_agreement = dict(await conn.fetchrow(
                "SELECT * FROM deal_assignment_agreements WHERE id = $1", agreement_id
            ))

        # Phase B — revalidate live authorization and exact identity before
        # generating provider material.
        try:
            await self._revalidate_live_dispatch(
                deal_id=deal_id,
                current_user=current_user,
                payload_hash=payload_hash,
                buyer_id=buyer_id,
                actor_id=actor["id"],
                organization_id=deal["organization_id"],
                requested_buyer_id=data.buyer_id,
            )
        except DealWorkflowError as exc:
            await self._record_dispatch_failure(
                agreement_id=agreement_id, doc_id=doc_id, deal=reserved_agreement,
                actor_id=actor["id"], error=exc.detail, uncertain=False,
                now_iso=_now_iso(),
            )
            raise

        # Phase C — render PDF, then repeat authoritative live revalidation
        # immediately before the external provider request.
        try:
            pdf_bytes, placeholder_positions = await self._build_assignment_pdf(rendered)
        except Exception as exc:
            await self._record_dispatch_failure(
                agreement_id=agreement_id, doc_id=doc_id, deal=reserved_agreement,
                actor_id=actor["id"], error=str(exc), uncertain=False,
                now_iso=_now_iso(),
            )
            raise AssignmentDispatchError(
                "The assignment agreement could not be rendered with required signature fields; "
                "review the approved template before retrying."
            ) from exc
        try:
            await self._revalidate_live_dispatch(
                deal_id=deal_id,
                current_user=current_user,
                payload_hash=payload_hash,
                buyer_id=buyer_id,
                actor_id=actor["id"],
                organization_id=deal["organization_id"],
                requested_buyer_id=data.buyer_id,
            )
        except DealWorkflowError as exc:
            await self._record_dispatch_failure(
                agreement_id=agreement_id, doc_id=doc_id, deal=reserved_agreement,
                actor_id=actor["id"], error=exc.detail, uncertain=False,
                now_iso=_now_iso(),
            )
            raise
        try:
            provider_res = await self._send_via_provider(
                deal=deal,
                buyer=buyer,
                agreement_id=agreement_id,
                pdf_bytes=pdf_bytes,
                placeholder_positions=placeholder_positions,
                template=template,
                title=title,
            )
        except ValueError as exc:
            # Definite provider rejection before acceptance.
            await self._record_dispatch_failure(
                agreement_id=agreement_id, doc_id=doc_id, deal=reserved_agreement,
                actor_id=actor["id"], error=str(exc), uncertain=False,
                now_iso=_now_iso(),
            )
            raise AssignmentDispatchError(
                "The signature provider rejected the assignment agreement dispatch. "
                "Review the agreement and reconcile before retrying."
            ) from exc
        except Exception as exc:
            # Uncertain outcome: never blindly retry.
            await self._record_dispatch_failure(
                agreement_id=agreement_id, doc_id=doc_id, deal=reserved_agreement,
                actor_id=actor["id"], error=str(exc), uncertain=True,
                now_iso=_now_iso(),
            )
            raise AssignmentDispatchUncertain(
                "The assignment agreement dispatch outcome is uncertain. Reconcile the existing document "
                "before attempting another dispatch."
            ) from exc

        # Phase D — durable factual provider-success recording, independent of
        # any permission or responsibility changes during the provider request.
        provider_document_id = str(provider_res.get("document_id") or "")
        if not provider_document_id:
            await self._record_dispatch_failure(
                agreement_id=agreement_id, doc_id=doc_id, deal=reserved_agreement,
                actor_id=actor["id"], error="provider_missing_document_id", uncertain=True,
                now_iso=_now_iso(),
            )
            raise AssignmentDispatchUncertain(
                "The signature provider did not return a document identifier; reconcile before retrying."
            )
        now = _now_iso()
        async with transaction(self.db) as conn:
            # Consistent lock ordering: deal -> agreement -> document.
            await conn.fetchrow(
                "SELECT id FROM deals WHERE id = $1 AND organization_id = $2 FOR UPDATE",
                deal_id, deal["organization_id"],
            )
            await conn.fetchrow(
                "SELECT id FROM deal_assignment_agreements WHERE id = $1 FOR UPDATE",
                agreement_id,
            )
            await conn.execute(
                """
                UPDATE documents
                   SET status = CASE WHEN status = 'dispatching' THEN 'sent' ELSE status END,
                       documenso_document_id = COALESCE($3, documenso_document_id),
                       updated_at = $4
                 WHERE id = $1 AND organization_id = $2
                """,
                doc_id, deal["organization_id"], provider_document_id, now,
            )
            await conn.execute(
                """
                INSERT INTO document_events (id, document_id, event_type, actor, meta_json, created_at)
                VALUES ($1,$2,'sent',$3,$4,$5) ON CONFLICT (id) DO NOTHING
                """,
                str(uuid.uuid4()), doc_id, actor.get("username"),
                json.dumps({
                    "provider": "documenso",
                    "provider_document_id": provider_document_id,
                    "provider_status": provider_res.get("status"),
                    "mock": bool(provider_res.get("mock")),
                    "agreement_id": agreement_id,
                }, sort_keys=True),
                now,
            )
            await conn.execute(
                """
                UPDATE deal_assignment_agreements
                   SET status = CASE WHEN status = 'dispatching' THEN 'dispatched' ELSE status END,
                       provider_document_id = $2,
                       provider_status = $3,
                       provider_response_json = $4,
                       dispatched_at = COALESCE(dispatched_at, $5),
                       dispatched_by_operator_id = COALESCE(dispatched_by_operator_id, $6),
                       updated_at = $5
                 WHERE id = $1
                """,
                agreement_id, provider_document_id, str(provider_res.get("status") or "SENT"),
                json.dumps(provider_res, sort_keys=True, default=str), now, actor["id"],
            )
            await _insert_deal_event(
                conn,
                organization_id=deal["organization_id"],
                deal_id=deal_id,
                lead_id=deal["lead_id"],
                event_type="assignment_document_dispatched",
                from_stage=deal.get("stage"),
                to_stage=deal.get("stage"),
                actor_operator_id=actor["id"],
                performed_by_operator_id=actor["id"],
                buyer_id=buyer_id,
                occurred_at=now,
                notes=data.note,
                metadata={
                    "agreement_id": agreement_id,
                    "document_id": doc_id,
                    "provider_document_id": provider_document_id,
                    "template_version": template.get("version"),
                    "buyer_id": buyer_id,
                    "marketing_cycle_id": resolved["cycle_id"],
                    "mock": bool(provider_res.get("mock")),
                    "assignment_executed": False,
                },
                idempotency_key=f"assignment-dispatched-{agreement_id}",
            )
            agreement_row = dict(await conn.fetchrow(
                "SELECT * FROM deal_assignment_agreements WHERE id = $1", agreement_id
            ))
            await _emit_assignment_notification(
                conn,
                event_type="assignment_agreement.dispatched",
                deal=deal,
                agreement=agreement_row,
                actor_operator_id=actor["id"],
            )
            refreshed_deal = await self.wf._fetch_deal(
                conn, deal["organization_id"], deal_id
            )
            evidence_visible = bool(
                perms.can_view_buyer_details
                and perms.can_view_disposition_financials
            )
            return {
                "agreement": await self._agreement_public(conn, agreement_row, refreshed_deal, perms=perms),
                "already_dispatched": False,
                "mock": bool(provider_res.get("mock")),
                "document_id": doc_id if evidence_visible else None,
                "provider_document_id": provider_document_id if evidence_visible else None,
            }

    async def _record_dispatch_failure(
        self,
        *,
        agreement_id: str,
        doc_id: str,
        deal: dict,
        actor_id: Optional[str],
        error: str,
        uncertain: bool,
        now_iso: str,
    ) -> None:
        status = "dispatch_uncertain" if uncertain else "failed"
        doc_status = "dispatch_uncertain" if uncertain else "dispatch_failed"
        try:
            async with transaction(self.db) as conn:
                agreement_deal_id = deal.get("deal_id") or deal.get("deal_id") or deal["id"]
                await conn.fetchrow(
                    "SELECT id FROM deals WHERE id = $1 AND organization_id = $2 FOR UPDATE",
                    agreement_deal_id, deal["organization_id"],
                )
                await conn.fetchrow(
                    "SELECT id FROM deal_assignment_agreements WHERE id = $1 FOR UPDATE",
                    agreement_id,
                )
                await conn.execute(
                    """
                    UPDATE documents SET status = $2, updated_at = $3
                    WHERE id = $1 AND status = 'dispatching'
                    """,
                    doc_id, doc_status, now_iso,
                )
                await conn.execute(
                    """
                    INSERT INTO document_events (id, document_id, event_type, actor, meta_json, created_at)
                    VALUES ($1,$2,$3,$4,$5,$6) ON CONFLICT (id) DO NOTHING
                    """,
                    str(uuid.uuid4()), doc_id, doc_status, actor_id,
                    json.dumps({"error": str(error)[:1000], "agreement_id": agreement_id}),
                    now_iso,
                )
                await conn.execute(
                    """
                    UPDATE deal_assignment_agreements
                       SET status = $2, provider_error = $3, updated_at = $4
                     WHERE id = $1 AND status = 'dispatching'
                    """,
                    agreement_id, status, str(error)[:1000], now_iso,
                )
                event_type = (
                    "assignment_document_dispatch_uncertain" if uncertain
                    else "assignment_document_dispatch_failed"
                )
                await _insert_deal_event(
                    conn,
                    organization_id=deal["organization_id"],
                    deal_id=deal["deal_id"] or deal.get("deal_id") or deal["id"],
                    lead_id=deal["lead_id"],
                    event_type=event_type,
                    from_stage=deal.get("stage"),
                    to_stage=deal.get("stage"),
                    actor_operator_id=actor_id,
                    performed_by_operator_id=actor_id,
                    buyer_id=deal.get("buyer_id"),
                    occurred_at=now_iso,
                    notes=str(error)[:500],
                    metadata={
                        "agreement_id": agreement_id,
                        "document_id": doc_id,
                        "uncertain": uncertain,
                    },
                    idempotency_key=f"assignment-dispatch-{status}-{agreement_id}",
                )
        except Exception:
            # Failure state persistence must not mask the original dispatch error.
            import logging
            logging.getLogger("deal_workflow").exception(
                "Failed to persist assignment dispatch failure state for %s", agreement_id
            )

    # ── Execution evidence ───────────────────────────────────────────────
    async def _execution_stale_reason(self, conn: Any, deal: dict, agreement: dict) -> Optional[str]:
        if agreement.get("status") in ("voided", "superseded"):
            return "agreement_voided"
        if agreement.get("status") == "failed":
            return "agreement_dispatch_failed"
        if deal.get("assignment_failed_at"):
            return "assignment_failed"
        if deal.get("stage") in ("closed", "fell_through"):
            return "deal_terminal"
        if agreement.get("buyer_id") and agreement.get("buyer_id") != deal.get("assignment_buyer_id"):
            return "buyer_no_longer_selected"
        buyer_id = agreement.get("buyer_id")
        if buyer_id:
            engagement = await conn.fetchrow(
                """
                SELECT status FROM deal_buyer_engagements
                WHERE deal_id = $1 AND buyer_id = $2
                ORDER BY updated_at DESC LIMIT 1
                """,
                deal.get("id"), buyer_id,
            )
            if not engagement or engagement.get("status") != "selected":
                return "buyer_engagement_not_selected"
        cycle = await self._active_cycle(conn, deal)
        active_cycle_id = cycle.get("id") if cycle else None
        if agreement.get("marketing_cycle_id") and active_cycle_id and agreement["marketing_cycle_id"] != active_cycle_id:
            return "marketing_cycle_superseded"
        if agreement.get("marketing_cycle_id") is None and int(deal.get("marketing_renewal_count") or 0) > 0 and active_cycle_id:
            return "marketing_renewed_after_agreement"
        return None

    async def _apply_execution(
        self,
        conn: Any,
        *,
        deal: dict,
        agreement: dict,
        buyer: dict,
        evidence_type: str,
        performed_by_id: Optional[str],
        executed_at: str,
        now: str,
        source_document_id: Optional[str],
        reference: Optional[str],
        notes: Optional[str],
    ) -> bool:
        """Apply verified execution evidence to the canonical deal exactly once.

        Returns True when this agreement's evidence progressed the deal.
        """
        agreement_id = agreement["id"]
        # Per-agreement and per-cycle execution idempotency: a second agreement
        # for the same buyer and marketing cycle is duplicate evidence for the
        # current cycle, while a legitimate replacement-buyer agreement in a
        # renewed cycle must progress normally.
        prior_same_scope = await conn.fetchrow(
            """
            SELECT id FROM deal_assignment_agreements
            WHERE organization_id = $1 AND deal_id = $2 AND buyer_id = $3
              AND COALESCE(marketing_cycle_id, '') = COALESCE($4, '')
              AND execution_applied = 1
              AND id <> $5
            LIMIT 1
            """,
            deal["organization_id"], deal["id"], buyer["id"],
            agreement.get("marketing_cycle_id"), agreement_id,
        )
        if prior_same_scope:
            claimed = await conn.execute(
                """
                UPDATE deal_assignment_agreements
                   SET execution_applied = 1, execution_applied_at = $2,
                       execution_ignored_reason = 'duplicate_execution_evidence',
                       execution_ignored_at = $2, updated_at = $2
                 WHERE id = $1 AND execution_applied = 0
                """,
                agreement_id, now,
            )
            if _status_rowcount(claimed) > 0:
                await _insert_deal_event(
                    conn,
                    organization_id=deal["organization_id"],
                    deal_id=deal["id"],
                    lead_id=deal["lead_id"],
                    event_type="assignment_execution_ignored",
                    from_stage=deal.get("stage"),
                    to_stage=deal.get("stage"),
                    actor_operator_id=performed_by_id,
                    performed_by_operator_id=performed_by_id,
                    buyer_id=agreement.get("buyer_id"),
                    occurred_at=now,
                    notes="Duplicate current-cycle assignment execution evidence ignored.",
                    metadata={
                        "agreement_id": agreement_id,
                        "reason": "duplicate_execution_evidence",
                        "marketing_cycle_id": agreement.get("marketing_cycle_id"),
                    },
                    idempotency_key=f"assignment-ignore-{agreement_id}",
                )
            return False

        claimed = await conn.execute(
            """
            UPDATE deal_assignment_agreements
               SET execution_applied = 1, execution_applied_at = $2, updated_at = $2
             WHERE id = $1 AND execution_applied = 0
            """,
            agreement_id, now,
        )
        if _status_rowcount(claimed) <= 0:
            return False

        old_stage = deal.get("stage")
        progresses = bool(
            deal.get("transaction_type") == "assignment"
            and old_stage in ("buyer_interest", "negotiating", "assignment_pending")
        )
        evidence_meta = {
            "agreement_id": agreement_id,
            "buyer_id": buyer["id"],
            "marketing_cycle_id": agreement.get("marketing_cycle_id"),
            "buyer_engagement_id": agreement.get("buyer_engagement_id"),
            "template_version": agreement.get("template_version"),
            "document_id": source_document_id,
            "provider_document_id": agreement.get("provider_document_id"),
            "reference": reference,
            "executed_at": executed_at,
            "evidence_type": evidence_type,
            "source_type": agreement.get("source_type"),
        }
        await _insert_deal_event(
            conn,
            organization_id=deal["organization_id"],
            deal_id=deal["id"],
            lead_id=deal["lead_id"],
            event_type="assignment_execution_recorded",
            from_stage=old_stage,
            to_stage="assignment_signed" if progresses else old_stage,
            actor_operator_id=performed_by_id,
            performed_by_operator_id=performed_by_id,
            buyer_id=buyer["id"],
            occurred_at=executed_at,
            notes=notes,
            metadata=evidence_meta,
            evidence_reference=reference,
            idempotency_key=f"assignment-exec-{agreement_id}",
        )
        if progresses:
            await conn.execute(
                """
                UPDATE deals
                   SET stage = 'assignment_signed',
                       assignment_signed_at = $1,
                       assignment_buyer_id = $2,
                       assignment_execution_evidence_type = $3,
                       assignment_execution_evidence_document_id = $4,
                       assignment_execution_evidence_reference = $5,
                       assignment_execution_evidence_recorded_by_operator_id = $6,
                       assignment_execution_evidence_recorded_at = $7,
                       assignment_execution_evidence_agreement_id = $8,
                       assignment_execution_evidence_marketing_cycle_id = $9,
                       assignment_execution_evidence_buyer_id = $2,
                       assignment_failed_at = NULL,
                       assignment_failure_reason = NULL,
                       assignment_failed_by_operator_id = NULL,
                       updated_by_operator_id = $6,
                       updated_at = $7
                 WHERE id = $10 AND organization_id = $11
                """,
                executed_at, buyer["id"], evidence_type, source_document_id,
                reference, performed_by_id, now, agreement_id,
                agreement.get("marketing_cycle_id"), deal["id"], deal["organization_id"],
            )
            await _insert_deal_event(
                conn,
                organization_id=deal["organization_id"],
                deal_id=deal["id"],
                lead_id=deal["lead_id"],
                event_type="assignment_signed",
                from_stage=old_stage,
                to_stage="assignment_signed",
                actor_operator_id=performed_by_id,
                performed_by_operator_id=performed_by_id,
                buyer_id=buyer["id"],
                occurred_at=executed_at,
                notes=notes,
                metadata=evidence_meta,
                evidence_reference=reference,
                idempotency_key=f"assignment-signed-{agreement_id}",
            )
            await conn.execute(
                """
                UPDATE deal_buyer_engagements
                   SET status = 'selected', closed_at = NULL, updated_at = $2
                 WHERE deal_id = $1 AND buyer_id = $3 AND status IN ('interested','negotiating','offer_made')
                """,
                deal["id"], now, buyer["id"],
            )
        else:
            await conn.execute(
                """
                UPDATE deals
                   SET assignment_execution_evidence_type = COALESCE(assignment_execution_evidence_type, $1),
                       assignment_execution_evidence_document_id = COALESCE(assignment_execution_evidence_document_id, $2),
                       assignment_execution_evidence_reference = COALESCE(assignment_execution_evidence_reference, $3),
                       assignment_execution_evidence_recorded_by_operator_id = COALESCE(assignment_execution_evidence_recorded_by_operator_id, $4),
                       assignment_execution_evidence_recorded_at = COALESCE(assignment_execution_evidence_recorded_at, $5),
                       assignment_execution_evidence_agreement_id = COALESCE(assignment_execution_evidence_agreement_id, $6),
                       assignment_execution_evidence_marketing_cycle_id = COALESCE(assignment_execution_evidence_marketing_cycle_id, $7),
                       assignment_execution_evidence_buyer_id = COALESCE(assignment_execution_evidence_buyer_id, $8),
                       updated_by_operator_id = $4,
                       updated_at = $5
                 WHERE id = $9 AND organization_id = $10
                """,
                evidence_type, source_document_id, reference,
                performed_by_id, now, agreement_id,
                agreement.get("marketing_cycle_id"), buyer["id"],
                deal["id"], deal["organization_id"],
            )

        # Contribution credit goes to the actual performer/recorder for EACH
        # legitimate agreement (Buyer A history remains, Buyer B adds new
        # evidence); duplicate agreement notifications are blocked by the
        # execution_applied guard + contribution source uniqueness. Company
        # analytics dedup continues to count the deal/lead milestone once.
        if performed_by_id:
            await record_contribution(
                conn,
                organization_id=deal["organization_id"],
                entity_type="deal",
                entity_id=deal["id"],
                lead_id=deal["lead_id"],
                operator_id=performed_by_id,
                contribution_type="assignment_secured",
                source_type="deal_assignment_agreement",
                source_id=agreement_id,
                occurred_at=executed_at,
                attribution_basis="recorded",
                metadata=evidence_meta,
            )
        await _emit_assignment_notification(
            conn,
            event_type="assignment_agreement.executed",
            deal=deal,
            agreement=agreement,
            actor_operator_id=performed_by_id,
            performed_by_operator_id=performed_by_id,
        )
        return True

    async def _validate_execution_request(
        self,
        conn: Any,
        *,
        deal: dict,
        buyer_id: Optional[str],
        executed_at: str,
    ) -> tuple[dict, dict]:
        if not valid_iso_timestamp(executed_at):
            raise DealWorkflowValidation("executed_at must be a valid ISO-8601 timestamp.")
        executed_dt = _parse_dt(executed_at)
        now_dt = datetime.now(timezone.utc)
        if executed_dt is None:
            raise DealWorkflowValidation("executed_at must be a valid ISO-8601 timestamp.")
        if executed_dt > now_dt + timedelta(seconds=30):
            raise DealWorkflowValidation("executed_at cannot be in the future.")
        if deal.get("transaction_type") != "assignment":
            raise DealWorkflowConflict(
                "Assignment execution evidence applies only to assignment transactions; "
                "non-assignment structures do not carry assignment milestones."
            )
        if deal.get("stage") in ("closed", "fell_through"):
            raise DealWorkflowConflict(
                "The deal is already closed or fell through; assignment execution cannot progress it."
            )
        if deal.get("assignment_failed_at"):
            raise DealWorkflowConflict(
                "The current assignment is marked failed. Authorized renewed marketing must open a replacement cycle before replacement assignment execution."
            )
        buyer_ctx = await self._selected_buyer_context(conn, deal)
        buyer = buyer_ctx["buyer"]
        engagement = buyer_ctx["engagement"]
        selected_buyer_id = deal.get("assignment_buyer_id")
        if buyer_id and selected_buyer_id and buyer_id != selected_buyer_id:
            raise DealWorkflowConflict(
                "The agreement buyer does not match the deal's authoritative selected buyer."
            )
        if not selected_buyer_id or not buyer:
            raise DealWorkflowConflict(
                "A selected authoritative buyer is required before recording assignment execution."
            )
        if not engagement or engagement.get("status") != "selected":
            raise DealWorkflowConflict(
                "The selected buyer must have an active selected engagement on this deal."
            )
        contract_ev = contract_evidence(deal)
        contract_at = _parse_dt(contract_ev.get("executed_at") or deal.get("contract_signed_at"))
        if contract_at and executed_dt < contract_at:
            raise DealWorkflowValidation(
                "Assignment execution cannot predate the acquisition contract execution."
            )
        cycle = await self._active_cycle(conn, deal)
        if cycle and cycle.get("opened_at"):
            cycle_open = _parse_dt(cycle.get("opened_at"))
            if cycle_open and executed_dt < cycle_open:
                raise DealWorkflowConflict(
                    "Assignment execution predates the current renewed marketing cycle; "
                    "obtain a current-buyer agreement for the active cycle."
                )
        return buyer, engagement

    async def record_external_assignment(
        self, deal_id: str, data: AssignmentExternalEvidenceRequest, current_user: dict
    ) -> dict:
        async with transaction(self.db) as conn:
            actor, deal, perms, context = await self._load(conn, current_user, deal_id, lock=True)
            if not perms.can_execute_assignment:
                raise DealWorkflowForbidden(
                    "Recording an externally executed assignment agreement requires disposition "
                    "authority and the explicit assignment execution capability."
                )
            buyer, engagement = await self._validate_execution_request(
                conn, deal=deal, buyer_id=data.buyer_id, executed_at=data.executed_at,
            )
            doc = None
            if data.document_id:
                d_row = await conn.fetchrow(
                    "SELECT * FROM documents WHERE id = $1 AND deleted_at IS NULL",
                    data.document_id,
                )
                if not d_row:
                    raise DealWorkflowValidation("Associated executed agreement document was not found.")
                if d_row["organization_id"] != deal["organization_id"] or d_row["lead_id"] != deal["lead_id"]:
                    raise DealWorkflowValidation(
                        "The executed agreement document must belong to the exact organization and property/deal."
                    )
                doc = dict(d_row)
            reference = (data.reference or "").strip() or None
            if not reference and not doc:
                raise DealWorkflowValidation(
                    "External assignment execution evidence requires a reference or an associated document."
                )
            if not reference and doc:
                reference = doc.get("title") or doc.get("id")
            cycle = await self._active_cycle(conn, deal)
            payload = {
                "deal_id": deal["id"],
                "buyer_id": buyer["id"],
                "buyer_engagement_id": engagement.get("id"),
                "marketing_cycle_id": cycle.get("id") if cycle else None,
                "terms": self._terms_payload(deal, buyer),
                "executed_at": data.executed_at.strip(),
                "reference": reference,
                "document_id": doc.get("id") if doc else None,
            }
            idem_key = f"external:{_hash_payload(payload)}"
            existing = await conn.fetchrow(
                """
                SELECT * FROM deal_assignment_agreements
                WHERE organization_id = $1 AND idempotency_key = $2
                """,
                deal["organization_id"], idem_key,
            )
            now = _now_iso()
            if existing:
                refreshed = await self.wf._fetch_deal(conn, deal["organization_id"], deal_id)
                return {
                    "agreement": await self._agreement_public(conn, dict(existing), refreshed, perms=perms),
                    "already_recorded": True,
                    "deal_stage": refreshed.get("stage"),
                }
            agreement_id = str(uuid.uuid4())
            await conn.execute(
                """
                INSERT INTO deal_assignment_agreements (
                    id, organization_id, deal_id, lead_id, buyer_id, source_type,
                    status, document_id, payload_json, external_reference,
                    executed_at, execution_evidence, executed_recorded_by_operator_id,
                    created_by_operator_id, created_at, updated_at, idempotency_key,
                    marketing_cycle_id, buyer_engagement_id, execution_source,
                    execution_notes, execution_recorded_at, provider_payload_hash
                ) VALUES (
                    $1,$2,$3,$4,$5,'external','executed',$6,$7,$8,$9,$10,$11,$11,$12,$12,
                    $13,$14,$15,'external_recorded',$16,$12,$17
                )
                """,
                agreement_id, deal["organization_id"], deal["id"], deal["lead_id"],
                buyer["id"], doc.get("id") if doc else None,
                json.dumps({
                    "payload": payload,
                    "term_snapshot": self._terms_payload(deal, buyer),
                }, sort_keys=True),
                reference, data.executed_at.strip(), reference, actor["id"],
                now, idem_key, cycle.get("id") if cycle else None,
                engagement.get("id"), data.notes, _hash_payload(payload),
            )
            agreement = dict(await conn.fetchrow(
                "SELECT * FROM deal_assignment_agreements WHERE id = $1", agreement_id
            ))
            await _insert_deal_event(
                conn,
                organization_id=deal["organization_id"],
                deal_id=deal["id"],
                lead_id=deal["lead_id"],
                event_type="assignment_document_recorded",
                from_stage=deal.get("stage"),
                to_stage=deal.get("stage"),
                actor_operator_id=actor["id"],
                performed_by_operator_id=actor["id"],
                buyer_id=buyer["id"],
                occurred_at=now,
                notes=data.notes,
                metadata={
                    "agreement_id": agreement_id,
                    "source_type": "external",
                    "reference": reference,
                    "document_id": doc.get("id") if doc else None,
                    "executed_at": data.executed_at.strip(),
                    "buyer_id": buyer["id"],
                },
                evidence_reference=reference,
                idempotency_key=f"assignment-recorded-{agreement_id}",
            )
            await self._apply_execution(
                conn,
                deal=deal,
                agreement=agreement,
                buyer=buyer,
                evidence_type="external",
                performed_by_id=actor["id"],
                executed_at=data.executed_at.strip(),
                now=now,
                source_document_id=doc.get("id") if doc else None,
                reference=reference,
                notes=data.notes,
            )
            refreshed = await self.wf._fetch_deal(conn, deal["organization_id"], deal_id)
            updated_agreement = dict(await conn.fetchrow(
                "SELECT * FROM deal_assignment_agreements WHERE id = $1", agreement_id
            ))
            return {
                "agreement": await self._agreement_public(conn, updated_agreement, refreshed, perms=perms),
                "already_recorded": False,
                "deal_stage": refreshed.get("stage"),
            }

    async def record_agreement_execution(
        self, deal_id: str, agreement_id: str, data: AssignmentExternalEvidenceRequest,
        current_user: dict,
    ) -> dict:
        async with transaction(self.db) as conn:
            actor, deal, perms, context = await self._load(conn, current_user, deal_id, lock=True)
            if not perms.can_execute_assignment:
                raise DealWorkflowForbidden(
                    "Recording assignment execution evidence requires disposition authority "
                    "and the explicit assignment execution capability."
                )
            agreement_row = await conn.fetchrow(
                """
                SELECT * FROM deal_assignment_agreements
                WHERE id = $1 AND deal_id = $2 AND organization_id = $3
                FOR UPDATE
                """,
                agreement_id, deal_id, deal["organization_id"],
            )
            if not agreement_row:
                raise DealWorkflowNotFound("Assignment agreement not found.")
            agreement = dict(agreement_row)
            if agreement["status"] == "dispatching":
                raise DealWorkflowConflict(
                    "This agreement dispatch is still in progress; wait for reconciliation before recording execution."
                )
            if agreement["status"] in ("voided", "superseded"):
                raise DealWorkflowConflict(
                    "This assignment agreement is voided/superseded and cannot progress the deal."
                )
            buyer, engagement = await self._validate_execution_request(
                conn, deal=deal,
                buyer_id=data.buyer_id or agreement.get("buyer_id"),
                executed_at=data.executed_at,
            )
            stale = await self._execution_stale_reason(conn, deal, agreement)
            if stale:
                raise DealWorkflowConflict(
                    f"Stale assignment agreement cannot progress the deal ({stale})."
                )
            if agreement.get("execution_applied"):
                refreshed = await self.wf._fetch_deal(conn, deal["organization_id"], deal_id)
                return {
                    "agreement": await self._agreement_public(conn, agreement, refreshed, perms=perms),
                    "already_recorded": True,
                    "deal_stage": refreshed.get("stage"),
                }
            reference = (data.reference or "").strip() or agreement.get("provider_document_id") or agreement.get("id")
            doc_id = agreement.get("document_id")
            if data.document_id:
                d_row = await conn.fetchrow(
                    "SELECT * FROM documents WHERE id = $1 AND deleted_at IS NULL",
                    data.document_id,
                )
                if not d_row:
                    raise DealWorkflowValidation("Associated executed agreement document was not found.")
                if d_row["organization_id"] != deal["organization_id"] or d_row["lead_id"] != deal["lead_id"]:
                    raise DealWorkflowValidation(
                        "The executed agreement document must belong to the exact organization and property/deal."
                    )
                doc_id = d_row["id"]
            now = _now_iso()
            executed_at = data.executed_at.strip()
            await conn.execute(
                """
                UPDATE deal_assignment_agreements
                   SET status = 'executed',
                       executed_at = COALESCE(executed_at, $2),
                       execution_evidence = COALESCE(execution_evidence, $3),
                       external_reference = COALESCE(external_reference, $3),
                       execution_source = COALESCE(execution_source, 'external_recorded'),
                       execution_notes = COALESCE(execution_notes, $4),
                       executed_recorded_by_operator_id = COALESCE(executed_recorded_by_operator_id, $5),
                       execution_recorded_at = COALESCE(execution_recorded_at, $6),
                       document_id = COALESCE($7, document_id),
                       updated_at = $6
                 WHERE id = $1
                """,
                agreement_id, executed_at, reference, data.notes, actor["id"], now, doc_id,
            )
            updated = dict(await conn.fetchrow(
                "SELECT * FROM deal_assignment_agreements WHERE id = $1", agreement_id
            ))
            await self._apply_execution(
                conn,
                deal=deal,
                agreement=updated,
                buyer=buyer,
                evidence_type="external" if updated.get("source_type") == "external" else "documenso",
                performed_by_id=actor["id"],
                executed_at=executed_at,
                now=now,
                source_document_id=doc_id,
                reference=reference,
                notes=data.notes,
            )
            refreshed = await self.wf._fetch_deal(conn, deal["organization_id"], deal_id)
            final_row = dict(await conn.fetchrow(
                "SELECT * FROM deal_assignment_agreements WHERE id = $1", agreement_id
            ))
            return {
                "agreement": await self._agreement_public(conn, final_row, refreshed, perms=perms),
                "already_recorded": False,
                "deal_stage": refreshed.get("stage"),
            }

    async def handle_provider_completion(
        self,
        provider_document_id: str,
        *,
        completed_at: Optional[str] = None,
        provider_payload: Optional[dict] = None,
    ) -> None:
        """Provider completion callback for assignment agreement envelopes.

        Duplicate and out-of-order callbacks are safe: evidence is recorded
        idempotently, stale agreements (old buyer/cycle or terminal deal) are
        audited and never progress the deal, and milestones/credit fire once.
        """
        rows = await self.db.fetch(
            """
            SELECT a.id FROM deal_assignment_agreements a
            LEFT JOIN documents d ON d.id = a.document_id
            WHERE a.provider_document_id = $1 OR d.documenso_document_id = $1
            """,
            provider_document_id,
        )
        if not rows:
            return
        now = _now_iso()
        completed = completed_at if valid_iso_timestamp(completed_at) else now
        for row in rows:
            agreement_id = row["id"]
            try:
                async with transaction(self.db) as conn:
                    # Consistent lock ordering: deal -> agreement.
                    ident = await conn.fetchrow(
                        "SELECT id, deal_id, organization_id FROM deal_assignment_agreements WHERE id = $1",
                        agreement_id,
                    )
                    if not ident:
                        continue
                    deal_row = await conn.fetchrow(
                        "SELECT id FROM deals WHERE id = $1 AND organization_id = $2 FOR UPDATE",
                        ident["deal_id"], ident["organization_id"],
                    )
                    if not deal_row:
                        continue
                    deal = await self.wf._fetch_deal(
                        conn, ident["organization_id"], ident["deal_id"]
                    )
                    a_row = await conn.fetchrow(
                        """
                        SELECT * FROM deal_assignment_agreements
                        WHERE id = $1 AND deal_id = $2 AND organization_id = $3
                        FOR UPDATE
                        """,
                        agreement_id, ident["deal_id"], ident["organization_id"],
                    )
                    if not a_row:
                        continue
                    agreement = dict(a_row)
                    # Review stale eligibility BEFORE changing agreement status.
                    stale = await self._execution_stale_reason(conn, deal, agreement)
                    provider_ref = f"documenso:{provider_document_id}"
                    if stale:
                        # Preserve factual provider execution evidence separately
                        # from authorization to progress the current deal; the
                        # invalidated agreement status is never resurrected.
                        had_ignored = bool(agreement.get("execution_ignored_reason"))
                        await conn.execute(
                            """
                            UPDATE deal_assignment_agreements
                               SET provider_document_id = COALESCE(provider_document_id, $2),
                                   provider_completed_at = COALESCE(provider_completed_at, $3),
                                   provider_status = CASE
                                       WHEN provider_status IS NULL OR provider_status IN ('SENT','sent','PENDING','pending')
                                       THEN 'completed_stale' ELSE provider_status END,
                                   execution_evidence = COALESCE(execution_evidence, $4),
                                   execution_source = COALESCE(execution_source, 'provider_webhook'),
                                   execution_recorded_at = COALESCE(execution_recorded_at, $5),
                                   execution_ignored_reason = COALESCE(execution_ignored_reason, $6),
                                   execution_ignored_at = COALESCE(execution_ignored_at, $5),
                                   updated_at = $5
                             WHERE id = $1
                            """,
                            agreement_id, provider_document_id, completed, provider_ref,
                            now, stale,
                        )
                        if not had_ignored:
                            await _insert_deal_event(
                                conn,
                                organization_id=deal["organization_id"],
                                deal_id=deal["id"],
                                lead_id=deal["lead_id"],
                                event_type="assignment_execution_ignored",
                                from_stage=deal.get("stage"),
                                to_stage=deal.get("stage"),
                                actor_operator_id=None,
                                performed_by_operator_id=None,
                                buyer_id=agreement.get("buyer_id"),
                                occurred_at=now,
                                notes=f"Stale assignment agreement completion ignored ({stale}); provider evidence preserved without deal progression.",
                                metadata={
                                    "agreement_id": agreement_id,
                                    "reason": stale,
                                    "provider_document_id": provider_document_id,
                                    "provider_completed_at": completed,
                                    "agreement_status_preserved": agreement.get("status"),
                                },
                                idempotency_key=f"assignment-ignore-{agreement_id}",
                            )
                        continue
                    if agreement["status"] != "executed":
                        await conn.execute(
                            """
                            UPDATE deal_assignment_agreements
                               SET status = 'executed',
                                   provider_document_id = COALESCE(provider_document_id, $2),
                                   provider_completed_at = COALESCE(provider_completed_at, $3),
                                   provider_status = 'completed',
                                   executed_at = COALESCE(executed_at, $3),
                                   execution_evidence = COALESCE(execution_evidence, $4),
                                   execution_source = COALESCE(execution_source, 'provider_webhook'),
                                   execution_recorded_at = COALESCE(execution_recorded_at, $5),
                                   updated_at = $5
                             WHERE id = $1
                            """,
                            agreement_id, provider_document_id, completed, provider_ref, now,
                        )
                        agreement = dict(await conn.fetchrow(
                            "SELECT * FROM deal_assignment_agreements WHERE id = $1", agreement_id
                        ))
                    elif not agreement.get("provider_completed_at"):
                        await conn.execute(
                            "UPDATE deal_assignment_agreements SET provider_completed_at = COALESCE(provider_completed_at, $2), updated_at = $3 WHERE id = $1",
                            agreement_id, completed, now,
                        )
                    if agreement.get("execution_applied"):
                        continue
                    buyer_row = await conn.fetchrow(
                        "SELECT * FROM buyers WHERE id = $1 AND deleted_at IS NULL",
                        agreement.get("buyer_id"),
                    )
                    if not buyer_row or buyer_row.get("organization_id") != deal["organization_id"]:
                        continue
                    performed_by = agreement.get("dispatched_by_operator_id") or agreement.get("created_by_operator_id")
                    await self._apply_execution(
                        conn,
                        deal=deal,
                        agreement=agreement,
                        buyer=dict(buyer_row),
                        evidence_type="documenso",
                        performed_by_id=performed_by,
                        executed_at=agreement.get("executed_at") or completed,
                        now=now,
                        source_document_id=agreement.get("document_id"),
                        reference=provider_document_id,
                        notes=None,
                    )
            except Exception:
                import logging
                logging.getLogger("deal_workflow").exception(
                    "Assignment agreement provider completion handling failed for %s", agreement_id
                )

    # ── Disposition lifecycle ────────────────────────────────────────────
    async def stall_deal(self, deal_id: str, data: StallRequest, current_user: dict) -> dict:
        async with transaction(self.db) as conn:
            actor, deal, perms, context = await self._load(conn, current_user, deal_id, lock=True)
            if not await self._can_manage_lifecycle(conn, actor, current_user, deal, perms, context):
                raise DealWorkflowForbidden(
                    "Recording disposition stall/follow-up requires the accountable disposition "
                    "representative, a scoped manager, or an administrator."
                )
            now = _now_iso()
            if data.stalled:
                reason = (data.reason or "").strip()
                if not reason:
                    raise DealWorkflowValidation("A reason is required to mark a disposition stalled.")
                follow_up = None
                if data.follow_up_at:
                    if not valid_iso_timestamp(data.follow_up_at):
                        raise DealWorkflowValidation("follow_up_at must be a valid ISO-8601 timestamp.")
                    follow_up = data.follow_up_at.strip()
                await conn.execute(
                    """
                    UPDATE deals
                       SET stalled_at = COALESCE(stalled_at, $1),
                           stalled_reason = $2,
                           stalled_follow_up_at = $3,
                           stalled_by_operator_id = $4,
                           updated_by_operator_id = $4,
                           updated_at = $1
                     WHERE id = $5 AND organization_id = $6
                    """,
                    now, reason, follow_up, actor["id"], deal_id, deal["organization_id"],
                )
                await _insert_deal_event(
                    conn,
                    organization_id=deal["organization_id"],
                    deal_id=deal_id,
                    lead_id=deal["lead_id"],
                    event_type="stalled",
                    from_stage=deal.get("stage"),
                    to_stage=deal.get("stage"),
                    actor_operator_id=actor["id"],
                    performed_by_operator_id=actor["id"],
                    buyer_id=deal.get("assignment_buyer_id"),
                    occurred_at=now,
                    notes=reason,
                    metadata={
                        "reason": reason,
                        "follow_up_at": follow_up,
                        "acquisition_contract_preserved": True,
                    },
                )
            else:
                await conn.execute(
                    """
                    UPDATE deals
                       SET stalled_at = NULL,
                           stalled_reason = NULL,
                           stalled_follow_up_at = NULL,
                           stalled_by_operator_id = NULL,
                           updated_by_operator_id = $1,
                           updated_at = $2
                     WHERE id = $3 AND organization_id = $4
                    """,
                    actor["id"], now, deal_id, deal["organization_id"],
                )
                await _insert_deal_event(
                    conn,
                    organization_id=deal["organization_id"],
                    deal_id=deal_id,
                    lead_id=deal["lead_id"],
                    event_type="stall_cleared",
                    from_stage=deal.get("stage"),
                    to_stage=deal.get("stage"),
                    actor_operator_id=actor["id"],
                    performed_by_operator_id=actor["id"],
                    buyer_id=deal.get("assignment_buyer_id"),
                    occurred_at=now,
                    notes=(data.reason or "").strip() or None,
                    metadata={"previous_stalled_reason": deal.get("stalled_reason")},
                )
            return await self._overview_payload(conn, await self._fetch_for_overview(conn, deal["organization_id"], deal_id), actor, current_user, perms)

    async def record_buyer_outcome(
        self, deal_id: str, engagement_id: str, data: BuyerDispositionOutcomeRequest, current_user: dict
    ) -> dict:
        from deals.schemas import BuyerEngagementUpdateRequest
        from deals.service import DealService, DealValidationError, DealForbiddenError

        org = current_user.get("organization_id")
        # Load/inspect + authorization using our lifecycle rules first.
        async with transaction(self.db) as conn:
            actor, deal, perms, context = await self._load(conn, current_user, deal_id)
            if not await self._can_manage_lifecycle(conn, actor, current_user, deal, perms, context):
                raise DealWorkflowForbidden(
                    "Recording a rejected/withdrawn buyer requires disposition authority or scoped management."
                )
            eng_row = await conn.fetchrow(
                "SELECT * FROM deal_buyer_engagements WHERE id = $1 AND deal_id = $2 AND organization_id = $3",
                engagement_id, deal_id, deal["organization_id"],
            )
            if not eng_row:
                raise DealWorkflowNotFound("Buyer engagement not found.")
            engagement = dict(eng_row)
            if engagement.get("status") in ("offer_rejected", "offer_withdrawn", "not_selected"):
                raise DealWorkflowConflict(
                    "This buyer engagement is already rejected, withdrawn, or not selected."
                )
            if deal.get("assignment_buyer_id") == engagement.get("buyer_id"):
                if deal.get("assignment_signed_at") or deal.get("assignment_execution_evidence_recorded_at") or deal.get("closed_at"):
                    raise DealWorkflowConflict(
                        "The executed selected-buyer agreement is preserved; use audited management "
                        "reopening/renewed marketing instead of silently unlocking or replacing the buyer."
                    )
            previous_status = engagement.get("status")
            reason = (data.reason or "").strip()
            if not reason:
                raise DealWorkflowValidation("A reason is required.")
            target_status = "offer_rejected" if data.status == "rejected" else "offer_withdrawn"

        deal_svc = DealService(self.db)
        notes = data.notes or f"{data.status.title()} reason: {reason}"
        live_user = self.wf._scope_user(actor, current_user)
        try:
            await deal_svc.update_engagement(
                deal["organization_id"],
                engagement_id,
                BuyerEngagementUpdateRequest(status=target_status, notes=notes),
                actor["id"],
                current_user=live_user,
            )
        except DealValidationError as exc:
            raise DealWorkflowConflict(str(exc)) from exc
        except DealForbiddenError as exc:
            raise DealWorkflowForbidden(str(exc)) from exc

        async with transaction(self.db) as conn:
            refreshed = await self.wf._fetch_deal(conn, deal["organization_id"], deal_id)
            now = _now_iso()
            await conn.execute(
                "UPDATE deal_buyer_engagements SET status_reason = $2 WHERE id = $1",
                engagement_id, reason,
            )
            await _insert_deal_event(
                conn,
                organization_id=deal["organization_id"],
                deal_id=deal_id,
                lead_id=deal["lead_id"],
                event_type="buyer_rejected" if data.status == "rejected" else "buyer_withdrawn",
                from_stage=refreshed.get("stage"),
                to_stage=refreshed.get("stage"),
                actor_operator_id=actor["id"],
                performed_by_operator_id=actor["id"],
                buyer_id=engagement.get("buyer_id"),
                occurred_at=now,
                notes=reason,
                metadata={
                    "engagement_id": engagement_id,
                    "previous_status": previous_status,
                    "status": target_status,
                    "reason": reason,
                    "acquisition_contract_preserved": True,
                },
            )
            return await self._overview_payload(conn, refreshed, actor, current_user,
                                                await self._load_perms_for_overview(conn, actor, current_user, refreshed))

    async def record_assignment_failed(
        self, deal_id: str, data: AssignmentFailureRequest, current_user: dict
    ) -> dict:
        async with transaction(self.db) as conn:
            actor, deal, perms, context = await self._load(conn, current_user, deal_id, lock=True)
            if not await self._can_manage_lifecycle(conn, actor, current_user, deal, perms, context):
                raise DealWorkflowForbidden(
                    "Recording a failed assignment requires disposition authority or scoped management."
                )
            if deal.get("stage") == "closed":
                raise DealWorkflowConflict("A closed deal cannot be marked as a failed assignment.")
            if deal.get("transaction_type") != "assignment":
                raise DealWorkflowConflict(
                    "Failed-assignment disposition handling applies only to assignment transactions."
                )
            reason = (data.reason or "").strip()
            if not reason:
                raise DealWorkflowValidation("A reason is required to record a failed assignment.")
            buyer_id = data.buyer_id or deal.get("assignment_buyer_id")
            agreement = None
            if data.agreement_id:
                a_row = await conn.fetchrow(
                    "SELECT * FROM deal_assignment_agreements WHERE id = $1 AND deal_id = $2 AND organization_id = $3 FOR UPDATE",
                    data.agreement_id, deal_id, deal["organization_id"],
                )
                if not a_row:
                    raise DealWorkflowNotFound("Assignment agreement not found.")
                agreement = dict(a_row)
                buyer_id = buyer_id or agreement.get("buyer_id")
            now = _now_iso()
            # Never terminate the underlying acquisition contract, never set the
            # deal stage to fell_through, never replace the selected buyer, and
            # never mutate executed agreements here.
            await conn.execute(
                """
                UPDATE deals
                   SET assignment_failed_at = $1,
                       assignment_failure_reason = $2,
                       assignment_failed_by_operator_id = $3,
                       updated_by_operator_id = $3,
                       updated_at = $1
                 WHERE id = $4 AND organization_id = $5
                """,
                now, reason, actor["id"], deal_id, deal["organization_id"],
            )
            await _insert_deal_event(
                conn,
                organization_id=deal["organization_id"],
                deal_id=deal_id,
                lead_id=deal["lead_id"],
                event_type="assignment_failed",
                from_stage=deal.get("stage"),
                to_stage=deal.get("stage"),
                actor_operator_id=actor["id"],
                performed_by_operator_id=actor["id"],
                buyer_id=buyer_id,
                occurred_at=now,
                notes=reason,
                metadata={
                    "reason": reason,
                    "notes": data.notes,
                    "agreement_id": data.agreement_id,
                    "buyer_id": buyer_id,
                    "acquisition_contract_preserved": True,
                    "selected_buyer_unlocked": False,
                },
                idempotency_key=f"assignment-failed-{uuid.uuid4().hex}",
            )
            refreshed = await self.wf._fetch_deal(conn, deal["organization_id"], deal_id)
            return await self._overview_payload(conn, refreshed, actor, current_user, perms)

    async def record_closing_outcome(
        self, deal_id: str, outcome: str, data: ClosingOutcomeRequest, current_user: dict
    ) -> dict:
        if outcome not in ("failed", "delayed"):
            raise DealWorkflowValidation("Unknown closing outcome.")
        async with transaction(self.db) as conn:
            actor, deal, perms, context = await self._load(conn, current_user, deal_id, lock=True)
            if not await self._can_manage_closing_outcome(conn, actor, current_user, deal, perms, context):
                raise DealWorkflowForbidden(
                    "Recording a delayed/failed closing requires disposition, transaction coordination, "
                    "scoped management, or administrator authority."
                )
            if deal.get("stage") == "closed":
                raise DealWorkflowConflict("A closed deal cannot be marked as a delayed/failed closing.")
            reason = (data.reason or "").strip()
            if not reason:
                raise DealWorkflowValidation("A reason is required.")
            now = _now_iso()
            if outcome == "failed":
                await conn.execute(
                    """
                    UPDATE deals
                       SET closing_failed_at = $1,
                           closing_failure_reason = $2,
                           closing_failed_by_operator_id = $3,
                           updated_by_operator_id = $3,
                           updated_at = $1
                     WHERE id = $4 AND organization_id = $5
                    """,
                    now, reason, actor["id"], deal_id, deal["organization_id"],
                )
            else:
                await conn.execute(
                    """
                    UPDATE deals
                       SET closing_delayed_at = $1,
                           closing_delay_reason = $2,
                           closing_delayed_by_operator_id = $3,
                           updated_by_operator_id = $3,
                           updated_at = $1
                     WHERE id = $4 AND organization_id = $5
                    """,
                    now, reason, actor["id"], deal_id, deal["organization_id"],
                )
            await _insert_deal_event(
                conn,
                organization_id=deal["organization_id"],
                deal_id=deal_id,
                lead_id=deal["lead_id"],
                event_type="closing_failed" if outcome == "failed" else "closing_delayed",
                from_stage=deal.get("stage"),
                to_stage=deal.get("stage"),
                actor_operator_id=actor["id"],
                performed_by_operator_id=actor["id"],
                buyer_id=data.buyer_id or deal.get("assignment_buyer_id"),
                occurred_at=now,
                notes=reason,
                metadata={
                    "reason": reason,
                    "notes": data.notes,
                    "agreement_id": data.agreement_id,
                    "acquisition_contract_preserved": True,
                },
                idempotency_key=f"closing-{outcome}-{uuid.uuid4().hex}",
            )
            refreshed = await self.wf._fetch_deal(conn, deal["organization_id"], deal_id)
            return await self._overview_payload(conn, refreshed, actor, current_user, perms)

    async def renew_marketing(
        self, deal_id: str, data: RenewMarketingRequest, current_user: dict
    ) -> dict:
        async with transaction(self.db) as conn:
            actor, deal, perms, context = await self._load(conn, current_user, deal_id, lock=True)
            if not await self._can_reopen_marketing(conn, actor, current_user, deal, context):
                raise DealWorkflowForbidden(
                    "Reopening a deal for renewed disposition marketing requires administrator "
                    "or authorized scoped management authority."
                )
            reason = (data.reason or "").strip()
            if not reason:
                raise DealWorkflowValidation("A reason is required to reopen for renewed marketing.")
            if not contract_executed(deal) or not contract_evidence(deal)["recorded"]:
                raise DealWorkflowConflict(
                    "Renewed marketing requires the underlying acquisition contract to remain valid "
                    "with recorded execution evidence."
                )
            if deal.get("stage") == "fell_through":
                raise DealWorkflowConflict(
                    "The underlying acquisition contract is terminated (fell through); it cannot be reopened for marketing."
                )
            if deal.get("stage") == "closed":
                raise DealWorkflowConflict(
                    "A closed deal cannot be reopened for renewed disposition marketing."
                )
            if not deal.get("ready_for_dispositions_at"):
                raise DealWorkflowConflict(
                    "Deal must be released to Dispositions before renewed marketing."
                )
            selected_buyer_id = deal.get("assignment_buyer_id")
            executed_agreement = None
            if selected_buyer_id:
                a_rows = await conn.fetch(
                    """
                    SELECT * FROM deal_assignment_agreements
                    WHERE deal_id = $1 AND buyer_id = $2
                    ORDER BY created_at DESC
                    FOR UPDATE
                    """,
                    deal_id, selected_buyer_id,
                )
                executed_agreement = next(
                    (dict(r) for r in a_rows if r["status"] == "executed"), None
                )
            evidence_present = bool(
                deal.get("assignment_signed_at")
                or deal.get("assignment_execution_evidence_recorded_at")
                or deal.get("assignment_execution_evidence_agreement_id")
                or deal.get("stage") in ("assignment_signed", "pending_closing", "closed")
            )
            if not data.release_buyer_selection:
                if executed_agreement or evidence_present:
                    raise DealWorkflowConflict(
                        "The current selected buyer has an executed assignment or active assignment execution evidence. "
                        "Releasing that buyer explicitly (with acknowledgement) is required before renewed marketing."
                    )
            if data.release_buyer_selection and executed_agreement and not data.acknowledge_executed_agreement:
                raise DealWorkflowConflict(
                    "The current selected buyer has an executed assignment agreement. "
                    "Acknowledge the executed-agreement preservation explicitly before releasing the buyer for renewed marketing."
                )
            now = _now_iso()
            # Close any open/active marketing cycle and open the next cycle.
            await conn.execute(
                """
                UPDATE deal_marketing_cycles
                   SET status = 'closed', closed_at = $2, close_reason = $3, updated_at = $2
                 WHERE deal_id = $1 AND status IN ('open','active')
                """,
                deal_id, now, reason,
            )
            next_cycle_number = int(await conn.fetchval(
                "SELECT COALESCE(MAX(cycle_number), 0) FROM deal_marketing_cycles WHERE deal_id = $1",
                deal_id,
            ) or 0) + 1
            cycle_id = str(uuid.uuid4())
            await conn.execute(
                """
                INSERT INTO deal_marketing_cycles (
                    id, organization_id, deal_id, lead_id, cycle_number, status,
                    opened_by_operator_id, opened_at, created_at, updated_at
                ) VALUES ($1,$2,$3,$4,$5,'active',$6,$7,$7,$7)
                """,
                cycle_id, deal["organization_id"], deal_id, deal["lead_id"],
                next_cycle_number, actor["id"], now,
            )
            previous_snapshot = {
                "stage": deal.get("stage"),
                "assignment_buyer_id": selected_buyer_id,
                "assignment_signed_at": deal.get("assignment_signed_at"),
                "assignment_execution_evidence_type": deal.get("assignment_execution_evidence_type"),
                "assignment_execution_evidence_reference": deal.get("assignment_execution_evidence_reference"),
                "executed_agreement_id": executed_agreement.get("id") if executed_agreement else None,
                "ready_for_marketing_at": deal.get("ready_for_marketing_at"),
                "stalled_reason": deal.get("stalled_reason"),
                "assignment_failure_reason": deal.get("assignment_failure_reason"),
            }
            # Preserve genuine historical milestones/events/contributions, but
            # the current disposition cycle starts fresh: selected buyer is
            # released only when explicitly requested (with acknowledgement for
            # executed agreements), marketing readiness must be re-established,
            # and prior approval hashes no longer match.
            if data.release_buyer_selection and selected_buyer_id:
                await conn.execute(
                    """
                    UPDATE deal_buyer_engagements
                       SET status = 'not_selected',
                           closed_at = COALESCE(closed_at, $3),
                           updated_at = $3
                     WHERE deal_id = $1 AND buyer_id = $2 AND status = 'selected'
                    """,
                    deal_id, selected_buyer_id, now,
                )
            await conn.execute(
                """
                UPDATE deals
                   SET stage = 'buyer_interest',
                       assignment_buyer_id = CASE WHEN $2 THEN NULL ELSE assignment_buyer_id END,
                       assignment_signed_at = CASE WHEN $2 THEN NULL ELSE assignment_signed_at END,
                       assignment_execution_evidence_type = CASE WHEN $2 THEN NULL ELSE assignment_execution_evidence_type END,
                       assignment_execution_evidence_document_id = CASE WHEN $2 THEN NULL ELSE assignment_execution_evidence_document_id END,
                       assignment_execution_evidence_reference = CASE WHEN $2 THEN NULL ELSE assignment_execution_evidence_reference END,
                       assignment_execution_evidence_recorded_by_operator_id = CASE WHEN $2 THEN NULL ELSE assignment_execution_evidence_recorded_by_operator_id END,
                       assignment_execution_evidence_recorded_at = CASE WHEN $2 THEN NULL ELSE assignment_execution_evidence_recorded_at END,
                       assignment_execution_evidence_agreement_id = CASE WHEN $2 THEN NULL ELSE assignment_execution_evidence_agreement_id END,
                       assignment_execution_evidence_marketing_cycle_id = CASE WHEN $2 THEN NULL ELSE assignment_execution_evidence_marketing_cycle_id END,
                       assignment_execution_evidence_buyer_id = CASE WHEN $2 THEN NULL ELSE assignment_execution_evidence_buyer_id END,
                       assignment_failed_at = NULL,
                       assignment_failure_reason = NULL,
                       assignment_failed_by_operator_id = NULL,
                       closing_failed_at = NULL,
                       closing_failure_reason = NULL,
                       closing_failed_by_operator_id = NULL,
                       closing_delayed_at = NULL,
                       closing_delay_reason = NULL,
                       closing_delayed_by_operator_id = NULL,
                       stalled_at = NULL,
                       stalled_reason = NULL,
                       stalled_follow_up_at = NULL,
                       stalled_by_operator_id = NULL,
                       ready_for_marketing_at = NULL,
                       ready_for_marketing_by_operator_id = NULL,
                       marketing_renewal_count = marketing_renewal_count + 1,
                       active_marketing_cycle_id = $1,
                       reopened_at = $3,
                       reopened_by_operator_id = $4,
                       reopen_reason = $5,
                       updated_by_operator_id = $4,
                       updated_at = $3
                 WHERE id = $6 AND organization_id = $7
                """,
                cycle_id, bool(data.release_buyer_selection), now,
                actor["id"], reason, deal_id, deal["organization_id"],
            )
            await _insert_deal_event(
                conn,
                organization_id=deal["organization_id"],
                deal_id=deal_id,
                lead_id=deal["lead_id"],
                event_type="marketing_renewed",
                from_stage=deal.get("stage"),
                to_stage="buyer_interest",
                actor_operator_id=actor["id"],
                performed_by_operator_id=actor["id"],
                buyer_id=selected_buyer_id if not data.release_buyer_selection else None,
                occurred_at=now,
                notes=reason,
                metadata={
                    "reason": reason,
                    "cycle_number": next_cycle_number,
                    "marketing_cycle_id": cycle_id,
                    "release_buyer_selection": bool(data.release_buyer_selection),
                    "previous_buyer_id": selected_buyer_id,
                    "previous": previous_snapshot,
                    "executed_agreements_preserved": True,
                    "acquisition_contract_preserved": True,
                },
            )
            if data.release_buyer_selection and selected_buyer_id:
                await _insert_deal_event(
                    conn,
                    organization_id=deal["organization_id"],
                    deal_id=deal_id,
                    lead_id=deal["lead_id"],
                    event_type="buyer_deselected",
                    from_stage="buyer_interest",
                    to_stage="buyer_interest",
                    actor_operator_id=actor["id"],
                    performed_by_operator_id=actor["id"],
                    buyer_id=selected_buyer_id,
                    occurred_at=now,
                    notes=reason,
                    metadata={
                        "reason": "renewed_marketing",
                        "marketing_cycle_id": cycle_id,
                        "executed_agreement_id": executed_agreement.get("id") if executed_agreement else None,
                    },
                )
            refreshed = await self.wf._fetch_deal(conn, deal["organization_id"], deal_id)
            return await self._overview_payload(conn, refreshed, actor, current_user, perms)


    _PRIVATE_ASSIGNMENT_KEYS = {
        "reference",
        "evidence_reference",
        "evidence_note",
        "execution_evidence",
        "execution_notes",
        "external_reference",
        "document_id",
        "provider_document_id",
        "provider_status",
        "provider_error",
        "provider_response",
        "from_email",
        "buyer_email",
        "buyer_phone",
        "subject",
    }

    def _strip_private_assignment_fields(self, value: Any) -> Any:
        if isinstance(value, dict):
            cleaned = {}
            for key, nested in value.items():
                key_text = str(key).lower()
                if any(
                    token in key_text
                    for token in self._PRIVATE_ASSIGNMENT_KEYS
                ):
                    continue
                cleaned[key] = self._strip_private_assignment_fields(nested)
            return cleaned
        if isinstance(value, list):
            return [
                self._strip_private_assignment_fields(entry)
                for entry in value
            ]
        return value


    # -- Overview / read surface ------------------------------------------
    async def _agreement_public(
        self, conn: Any, agreement: dict, deal: dict, *, perms: Any = None
    ) -> dict:
        buyer = None
        if agreement.get("buyer_id"):
            b_row = await conn.fetchrow(
                "SELECT id, full_name, email FROM buyers WHERE id = $1 AND deleted_at IS NULL",
                agreement["buyer_id"],
            )
            buyer = dict(b_row) if b_row else None
        cycle = await self._active_cycle(conn, deal)
        active_cycle_id = cycle.get("id") if cycle else None
        stale_reason = None
        if agreement.get("status") in ("voided", "superseded"):
            stale_reason = "agreement_voided"
        elif deal.get("stage") in ("closed", "fell_through"):
            stale_reason = "deal_terminal"
        elif agreement.get("buyer_id") and agreement.get("buyer_id") != deal.get("assignment_buyer_id"):
            stale_reason = "buyer_no_longer_selected"
        elif agreement.get("marketing_cycle_id") and active_cycle_id and agreement["marketing_cycle_id"] != active_cycle_id:
            stale_reason = "marketing_cycle_superseded"
        elif agreement.get("marketing_cycle_id") is None and int(deal.get("marketing_renewal_count") or 0) > 0 and active_cycle_id:
            stale_reason = "marketing_renewed_after_agreement"
        provider_response = None
        if agreement.get("provider_response_json"):
            try:
                provider_response = json.loads(agreement["provider_response_json"])
            except Exception:
                provider_response = None
        buyer_visible = perms is None or bool(perms.can_view_buyer_details)
        financial_visible = perms is None or bool(
            perms.can_view_disposition_financials
        )
        evidence_visible = buyer_visible and financial_visible
        if provider_response is not None and perms is not None:
            provider_response = redact_deal_metadata(provider_response, perms)
        if not buyer_visible:
            provider_response = None
        elif not financial_visible and provider_response is not None:
            provider_response = self._strip_private_assignment_fields(
                provider_response
            )
        return {
            "id": agreement.get("id"),
            "deal_id": agreement.get("deal_id"),
            "lead_id": agreement.get("lead_id"),
            "buyer_id": agreement.get("buyer_id") if buyer_visible else None,
            "buyer_name": buyer.get("full_name") if buyer and buyer_visible else None,
            "buyer_email": buyer.get("email") if buyer and buyer_visible else None,
            "source_type": agreement.get("source_type"),
            "status": agreement.get("status"),
            "document_id": (
                agreement.get("document_id") if evidence_visible else None
            ),
            "provider_document_id": (
                agreement.get("provider_document_id") if buyer_visible else None
            ),
            "provider_status": (
                agreement.get("provider_status") if buyer_visible else None
            ),
            "provider_error": (
                agreement.get("provider_error") if buyer_visible else None
            ),
            "provider_response": provider_response,
            "template_version": agreement.get("template_version"),
            "marketing_cycle_id": agreement.get("marketing_cycle_id"),
            "buyer_engagement_id": (
                agreement.get("buyer_engagement_id") if buyer_visible else None
            ),
            "external_reference": (
                agreement.get("external_reference") if financial_visible else None
            ),
            "executed_at": agreement.get("executed_at"),
            "execution_evidence": (
                agreement.get("execution_evidence") if financial_visible else None
            ),
            "execution_source": agreement.get("execution_source"),
            "execution_notes": (
                agreement.get("execution_notes")
                if evidence_visible
                else None
            ),
            "execution_recorded_at": agreement.get("execution_recorded_at"),
            "execution_applied": bool(agreement.get("execution_applied")),
            "execution_applied_at": agreement.get("execution_applied_at"),
            "execution_ignored_reason": agreement.get("execution_ignored_reason"),
            "executed_recorded_by_operator_id": agreement.get("executed_recorded_by_operator_id"),
            "dispatched_at": agreement.get("dispatched_at"),
            "dispatched_by_operator_id": agreement.get("dispatched_by_operator_id"),
            "created_by_operator_id": agreement.get("created_by_operator_id"),
            "created_at": agreement.get("created_at"),
            "updated_at": agreement.get("updated_at"),
            "is_stale": bool(stale_reason),
            "stale_reason": stale_reason,
        }

    async def _load_perms_for_overview(
        self, conn: Any, actor: dict, current_user: dict, deal: dict
    ) -> Any:
        perms, _ = await self.wf._load_permissions(conn, actor, current_user, deal)
        return perms

    async def _overview_payload(
        self, conn: Any, deal: dict, actor: dict, current_user: dict, perms: Any
    ) -> dict:
        resolved = await self._resolve_dispatch_context(conn, deal)
        template = resolved["template"]
        buyer = resolved["buyer"]
        engagement = resolved["engagement"]
        agreement_rows = await conn.fetch(
            """
            SELECT * FROM deal_assignment_agreements
            WHERE deal_id = $1 AND organization_id = $2
            ORDER BY created_at DESC LIMIT 100
            """,
            deal["id"], deal["organization_id"],
        )
        agreements = [
            await self._agreement_public(conn, dict(r), deal, perms=perms)
            for r in agreement_rows
        ]
        engagement_rows = await conn.fetch(
            """
            SELECT e.*, b.full_name AS buyer_name, b.email AS buyer_email
            FROM deal_buyer_engagements e
            LEFT JOIN buyers b ON b.id = e.buyer_id
            WHERE e.deal_id = $1 AND e.organization_id = $2
            ORDER BY e.updated_at DESC LIMIT 50
            """,
            deal["id"], deal["organization_id"],
        )
        engagements_payload = []
        for er in engagement_rows:
            item = dict(er)
            engagements_payload.append({
                "id": item.get("id"),
                "buyer_id": item.get("buyer_id") if perms.can_view_buyer_details else None,
                "buyer_name": item.get("buyer_name") if perms.can_view_buyer_details else None,
                "buyer_email": item.get("buyer_email") if perms.can_view_buyer_details else None,
                "status": item.get("status"),
                "status_reason": item.get("status_reason"),
                "offer_amount_cents": item.get("offer_amount_cents") if perms.can_view_disposition_financials else None,
                "notes": item.get("notes") if perms.can_view_buyer_details else None,
                "next_follow_up_at": item.get("next_follow_up_at"),
                "created_at": item.get("created_at"),
                "updated_at": item.get("updated_at"),
                "is_selected": bool(resolved["buyer_id"] and item.get("buyer_id") == resolved["buyer_id"] and item.get("status") == "selected"),
            })
        cycle_rows = await conn.fetch(
            """
            SELECT * FROM deal_marketing_cycles
            WHERE deal_id = $1 ORDER BY cycle_number DESC LIMIT 50
            """,
            deal["id"],
        )
        cycles = [dict(r) for r in cycle_rows]
        active_cycle = await self._active_cycle(conn, deal)
        history_rows = await conn.fetch(
            """
            SELECT id, event_type, from_stage, to_stage, actor_operator_id,
                   performed_by_operator_id, buyer_id, occurred_at, notes,
                   metadata_json
            FROM deal_events
            WHERE deal_id = $1 AND event_type IN (
                'assignment_document_previewed','assignment_document_dispatched',
                'assignment_document_dispatch_failed','assignment_document_dispatch_uncertain',
                'assignment_document_recorded','assignment_execution_recorded',
                'assignment_execution_ignored','assignment_failed','assignment_signed',
                'stalled','stall_cleared','marketing_renewed','buyer_rejected',
                'buyer_withdrawn','buyer_deselected','buyer_selected',
                'closing_failed','closing_delayed','reopened','stage_changed',
                'fell_through','closed'
            )
            ORDER BY occurred_at DESC, created_at DESC LIMIT 100
            """,
            deal["id"],
        )
        evidence_visible = bool(
            perms.can_view_buyer_details and perms.can_view_disposition_financials
        )
        history = []
        for r in history_rows:
            item = dict(r)
            if not perms.can_view_buyer_details:
                item["buyer_id"] = None
            if not evidence_visible and "notes" in item:
                item["notes"] = None
            try:
                item["metadata"] = redact_deal_metadata(
                    json.loads(item.pop("metadata_json") or "{}"), perms
                )
            except Exception:
                item["metadata"] = {}
            if not evidence_visible:
                item["metadata"] = self._strip_private_assignment_fields(
                    item["metadata"]
                )
            history.append(item)

        overview_context = await _deal_context(
            conn, deal["organization_id"], deal["lead_id"], deal
        )
        can_manage_lifecycle = await self._can_manage_lifecycle(
            conn, actor, current_user, deal, perms, overview_context
        )
        can_manage_closing = await self._can_manage_closing_outcome(
            conn, actor, current_user, deal, perms, overview_context
        )
        can_reopen = await self._can_reopen_marketing(
            conn, actor, current_user, deal, overview_context
        )
        evidence = contract_evidence(deal)
        selected_buyer_payload = None
        if resolved["buyer_id"] and perms.can_view_buyer_details:
            selected_buyer_payload = {
                "id": resolved["buyer_id"],
                "name": _buyer_name(buyer),
                "email": _buyer_email(buyer),
                "engagement_id": engagement.get("id") if engagement else None,
                "engagement_status": engagement.get("status") if engagement else None,
                "engagement_notes": engagement.get("notes") if engagement else None,
                "next_follow_up_at": engagement.get("next_follow_up_at") if engagement else None,
            }
        elif resolved["buyer_id"]:
            selected_buyer_payload = {"restricted": True}
        return {
            "deal_id": deal["id"],
            "lead_id": deal["lead_id"],
            "organization_id": deal["organization_id"],
            "address": deal.get("lead_address"),
            "stage": deal.get("stage"),
            "transaction_type": deal.get("transaction_type"),
            "is_assignment_transaction": deal.get("transaction_type") == "assignment",
            "acquisition_contract_executed": contract_executed(deal),
            "acquisition_contract_valid": bool(
                contract_executed(deal)
                and evidence.get("recorded")
                and deal.get("stage") != "fell_through"
            ),
            "contract_evidence": evidence,
            "selected_buyer": selected_buyer_payload,
            "selected_buyer_id": resolved["buyer_id"] if perms.can_view_buyer_details else None,
            "buyer_assignment_price_cents": (
                deal.get("buyer_assignment_price_cents") if perms.can_view_disposition_financials else None
            ),
            "buyer_assignment_price": (
                _money(deal.get("buyer_assignment_price_cents")) if perms.can_view_disposition_financials else None
            ),
            "acquisition_purchase_price_cents": (
                deal.get("acquisition_purchase_price_cents") if perms.can_view_acquisition_price else None
            ),
            "acquisition_purchase_price": (
                _money(deal.get("acquisition_purchase_price_cents")) if perms.can_view_acquisition_price else None
            ),
            "expected_assignment_fee_cents": (
                deal.get("expected_assignment_fee_cents") if perms.can_view_disposition_financials else None
            ),
            "closing_target_date": deal.get("closing_target_date"),
            "assignment_signed_at": deal.get("assignment_signed_at"),
            "assignment_execution_evidence": {
                "type": deal.get("assignment_execution_evidence_type"),
                "document_id": (
                    deal.get("assignment_execution_evidence_document_id")
                    if perms.can_view_disposition_financials else None
                ),
                "reference": (
                    deal.get("assignment_execution_evidence_reference")
                    if perms.can_view_disposition_financials else None
                ),
                "recorded_by_operator_id": deal.get("assignment_execution_evidence_recorded_by_operator_id"),
                "recorded_at": deal.get("assignment_execution_evidence_recorded_at"),
            },
            "template": await self._template_public(template),
            "missing_template": template is None,
            "missing_template_message": ASSIGNMENT_TEMPLATE_MISSING_MESSAGE,
            "preview_blockers": resolved["blockers"],
            "warnings": resolved["warnings"],
            "agreements": agreements,
            "engagements": engagements_payload,
            "marketing_cycles": cycles,
            "active_marketing_cycle": active_cycle,
            "active_marketing_cycle_number": active_cycle.get("cycle_number") if active_cycle else None,
            "marketing_renewal_count": int(deal.get("marketing_renewal_count") or 0),
            "lifecycle": {
                "stalled_at": deal.get("stalled_at"),
                "stalled_reason": deal.get("stalled_reason"),
                "stalled_follow_up_at": deal.get("stalled_follow_up_at"),
                "stalled_by_operator_id": deal.get("stalled_by_operator_id"),
                "assignment_failed_at": deal.get("assignment_failed_at"),
                "assignment_failure_reason": deal.get("assignment_failure_reason"),
                "assignment_failed_by_operator_id": deal.get("assignment_failed_by_operator_id"),
                "closing_failed_at": deal.get("closing_failed_at"),
                "closing_failure_reason": deal.get("closing_failure_reason"),
                "closing_delayed_at": deal.get("closing_delayed_at"),
                "closing_delay_reason": deal.get("closing_delay_reason"),
                "reopened_at": deal.get("reopened_at"),
                "reopened_by_operator_id": deal.get("reopened_by_operator_id"),
                "reopen_reason": deal.get("reopen_reason"),
                "ready_for_dispositions_at": deal.get("ready_for_dispositions_at"),
                "ready_for_marketing_at": deal.get("ready_for_marketing_at"),
                "fell_through_at": deal.get("fell_through_at"),
                "fell_through_reason": deal.get("fell_through_reason"),
                "closed_at": deal.get("closed_at"),
            },
            "history": history,
            "permissions": {
                "can_preview": bool(
                    perms.can_dispatch_assignment or perms.can_prepare_marketing
                    or perms.can_execute_assignment or perms.is_admin or perms.is_manager
                ),
                "can_dispatch": bool(perms.can_dispatch_assignment and not resolved["blockers"]),
                "can_dispatch_capability": bool(perms.can_dispatch_assignment),
                "can_record_execution": bool(perms.can_execute_assignment),
                "can_record_external": bool(perms.can_execute_assignment),
                "can_stall": bool(can_manage_lifecycle),
                "can_fail_assignment": bool(can_manage_lifecycle),
                "can_fail_closing": bool(can_manage_closing),
                "can_renew_marketing": bool(can_reopen and bool(deal.get("ready_for_dispositions_at"))
                                            and evidence.get("recorded")
                                            and contract_executed(deal)
                                            and deal.get("stage") not in ("closed", "fell_through")),
                "can_manage_templates": self._can_manage_templates(actor),
            },
        }

    async def get_assignment_overview(self, deal_id: str, current_user: dict) -> dict:
        async with transaction(self.db) as conn:
            actor, deal, perms, context = await self._load(conn, current_user, deal_id)
            return await self._overview_payload(conn, deal, actor, current_user, perms)


    async def _fetch_for_overview(self, conn: Any, organization_id: str, deal_id: str) -> dict:
        return await self.wf._fetch_deal(conn, organization_id, deal_id)
