"""
backend/loi/service.py

LOI generation service.
Owns the offer-type dispatch, cents-to-dollars conversions, PDF path
resolution, and lead updates; the router only parses the request and maps
results onto responses.

Based on SYSTEM_DESIGN.md Section 3.5.
"""

from __future__ import annotations

import asyncio
import logging
from pathlib import Path
from typing import Optional

import asyncpg

import json as _json
import uuid as _uuid
from datetime import datetime as _dt, timezone as _tz

from leads.service import LeadService
from loi.generator import LOIGenerator

logger = logging.getLogger(__name__)


class LOIValidationError(Exception):
    """
    Validation failure during LOI generation.
    The router maps this to a 422 RFC 7807 response carrying str(self).
    """


class LOIService:
    """Service class for LOI generation and retrieval."""

    def __init__(self, db: asyncpg.Connection, outputs_dir: Path):
        self.db = db
        self.outputs_dir = Path(outputs_dir)
        self.leads = LeadService(db)

    async def generate_loi(self, lead_id: str, lead: dict, offer_type: str, data: dict, operator_id: Optional[str] = None, organization_id: Optional[str] = None) -> str:
        """
        Generate an LOI PDF for the lead with the given offer terms,
        persist offer_type/loi_pdf_path on the lead, and return the pdf_url.

        Generation is inseparable from submission: the lead advances straight
        to 'Offer Submitted' (the 'Offer Generated' stage was removed in
        migration 010) via update_lead_loi.

        Raises LOIValidationError for invalid offer_type or missing
        offer-type-specific fields.
        """
        generator = LOIGenerator(self.outputs_dir)

        address = lead["address"]
        arv = lead.get("arv_override")
        if arv:
            arv = arv / 100.0  # Convert cents to dollars
        estimated_repairs = lead.get("estimated_repairs")
        if estimated_repairs:
            estimated_repairs = estimated_repairs / 100.0  # Convert cents to dollars

        if offer_type == "Cash":
            # Validate cash-specific fields
            purchase_price = data.get("purchase_price")
            earnest_money_deposit = data.get("earnest_money_deposit")
            closing_date = data.get("closing_date")
            due_diligence_days = data.get("due_diligence_days", 30)

            if purchase_price is None or earnest_money_deposit is None or closing_date is None:
                raise LOIValidationError(
                    "purchase_price, earnest_money_deposit, and closing_date are required for Cash offers."
                )

            # Reachable via POST /api/loi/generate (loi/router.py). The legacy
            # generator renders Jinja + WeasyPrint + writes to disk — all
            # blocking, so offload to a worker thread (§3).
            pdf_path = await asyncio.to_thread(
                generator.generate_cash_loi,
                lead_id=lead_id,
                address=address,
                purchase_price=purchase_price,
                earnest_money_deposit=earnest_money_deposit,
                closing_date=closing_date,
                due_diligence_days=due_diligence_days,
                arv=arv,
                estimated_repairs=estimated_repairs,
                lead_data=dict(lead),
            )

        elif offer_type == "Subject-To":
            # Validate subject-to specific fields
            cash_to_seller = data.get("cash_to_seller")
            arrears_to_be_paid = data.get("arrears_to_be_paid")
            existing_monthly_payment = data.get("existing_monthly_payment")
            estimated_principal_balance = data.get("estimated_principal_balance")

            if None in [cash_to_seller, arrears_to_be_paid, existing_monthly_payment, estimated_principal_balance]:
                raise LOIValidationError(
                    "cash_to_seller, arrears_to_be_paid, existing_monthly_payment, and estimated_principal_balance are required for Subject-To offers."
                )

            pdf_path = await asyncio.to_thread(
                generator.generate_subject_to_loi,
                lead_id=lead_id,
                address=address,
                cash_to_seller=cash_to_seller,
                arrears_to_be_paid=arrears_to_be_paid,
                existing_monthly_payment=existing_monthly_payment,
                estimated_principal_balance=estimated_principal_balance,
                arv=arv,
                estimated_repairs=estimated_repairs,
            )

        elif offer_type == "Seller Finance":
            # Validate seller finance specific fields
            total_purchase_price = data.get("total_purchase_price")
            down_payment = data.get("down_payment")
            financed_amount = data.get("financed_amount")

            if None in [total_purchase_price, down_payment, financed_amount]:
                raise LOIValidationError(
                    "total_purchase_price, down_payment, and financed_amount are required for Seller Finance offers."
                )

            interest_rate = data.get("interest_rate", 4.0)
            amortization_months = data.get("amortization_months", 360)
            balloon_months = data.get("balloon_months", 60)

            pdf_path = await asyncio.to_thread(
                generator.generate_seller_finance_loi,
                lead_id=lead_id,
                address=address,
                total_purchase_price=total_purchase_price,
                down_payment=down_payment,
                financed_amount=financed_amount,
                interest_rate=interest_rate,
                amortization_months=amortization_months,
                balloon_months=balloon_months,
                arv=arv,
                estimated_repairs=estimated_repairs,
            )

        else:
            raise LOIValidationError(
                f"Invalid offer_type '{offer_type}'. Must be one of: Cash, Subject-To, Seller Finance."
            )

        # Update lead with offer_type/loi_pdf_path and advance it to
        # 'Offer Submitted' (P1-5: org-scoped; operator recorded for the
        # funnel audit trail). Also record an envelope row in the document
        # library so the per-lead history and dashboard widget surface it.
        await self.leads.update_lead_loi(
            lead_id, offer_type, pdf_path,
            operator_id=operator_id, organization_id=organization_id,
        )

        try:
            now_iso = _dt.now(_tz.utc).isoformat()
            template_key = {
                "Cash": "cash_purchase_agreement",
                "Subject-To": "cash_purchase_agreement",
                "Seller Finance": "cash_purchase_agreement",
            }.get(offer_type, "cash_purchase_agreement")
            payload = _json.dumps({k: str(v) for k, v in data.items() if v is not None})
            doc_id = str(_uuid.uuid4())
            await self.db.execute(
                """
                INSERT INTO documents (
                    id, organization_id, lead_id, kind, template_key, title, status,
                    pdf_storage_key, created_by, payload_json, created_at, updated_at
                ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$11)
                ON CONFLICT (id) DO NOTHING
                """,
                doc_id, organization_id, lead_id, "envelope", template_key,
                f"{offer_type} LOI — {lead.get('address') or lead_id}",
                "sent", pdf_path, operator_id, payload, now_iso,
            )
            await self.db.execute(
                "INSERT INTO document_events (id, document_id, event_type, actor, created_at) VALUES ($1,$2,$3,$4,$5) ON CONFLICT (id) DO NOTHING",
                str(_uuid.uuid4()), doc_id, "sent", operator_id, now_iso,
            )
        except Exception:
            logger.exception(
                "LOI document library mirror failed for lead %s (best-effort)",
                lead_id,
            )

        filename = Path(pdf_path).name
        return f"/api/loi/{filename}"

    def resolve_pdf_path(self, filename: str) -> Optional[Path]:
        """
        Resolve a filename to a path inside outputs_dir.

        Returns None when the path escapes outputs_dir (path traversal)
        or the file does not exist.
        """
        file_path = self.outputs_dir / filename

        # Security check: ensure the file is within outputs_dir.
        # P3-4: path-aware containment — string startswith would also match
        # sibling prefixes like "outputs-evil/".
        try:
            file_path = file_path.resolve()
            outputs_dir_resolved = self.outputs_dir.resolve()
            if not file_path.is_relative_to(outputs_dir_resolved):
                return None
        except Exception:
            return None

        if not file_path.exists():
            return None

        return file_path
