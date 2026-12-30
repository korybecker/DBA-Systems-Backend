# backend/documenso/service.py

import asyncio
import hashlib
import os
import json as _json
import logging
import re
import uuid
from datetime import datetime, timezone
from html import escape
from typing import Dict, Any, Optional, Tuple

import asyncpg
import httpx
from fastapi import BackgroundTasks
from jinja2 import TemplateSyntaxError

from core.db import transaction
from core.deps import get_scoped_operator_ids
from core.training import is_training_restricted
from core.email import is_synthetic_placeholder_email, normalize_email_value
from core.models import DEFAULT_ORG_ID
from core.storage import R2Storage, get_storage
from documents.schemas import TEMPLATE_KEY_TO_DEAL_TYPE
from core.lead_events import record_initial_stage
from core.contributions import record_contribution
from leads.constants import DRAFT_SENT_ADVANCEABLE_STAGES, STAGE_ORDER
from loi.generator import LOIGenerator
from resend.service import ResendService
from .schemas import DraftOfferRequest, PreviewOfferRequest, SendOfferRequest

logger = logging.getLogger("documenso")


def _real_email_or_none(value: Any) -> Optional[str]:
    """Normalize an email and never surface legacy @scraped.com placeholders."""
    cleaned = normalize_email_value(value)
    if cleaned is None or is_synthetic_placeholder_email(cleaned):
        return None
    return cleaned


def _dispatch_idempotency_key(
    lead_id: Optional[str], template_key: str, canonical_terms_json: str
) -> str:
    """
    Deterministic key for one offer/draft dispatch. Derived from the inputs
    that fully determine the document (lead + template + canonical terms), so a
    legitimately different offer still dispatches while a retry of the same one
    is deduped by the documents.idempotency_key partial unique index.
    """
    raw = f"{lead_id or ''}:{template_key}:{canonical_terms_json}"
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()


def _canonical_offer_payload(
    req: Any,
    *,
    kind: str,
    effective_agent_signature: bool,
    earnest_money: float,
    closing_days: int,
    due_diligence_days: int,
) -> dict:
    """
    Every render-affecting input for one draft/envelope dispatch.

    This dict is stored on the documents row as payload_json and hashed into the
    idempotency key. It deliberately includes the contract-language modifiers
    and the subject-to terms (which the first version omitted): two sends that
    differ only by `include_emd` / `buyer_pays_agent_fees` /
    `include_included_items` / `seller_belongings_days`, or by a subject-to
    field, are different documents and must dispatch separately. The parties and
    subject addresses are included because they also change the rendered PDF and
    the recipients, while `kind` prevents a draft and an envelope for the same
    terms from colliding on the unique idempotency key.

    `custom_html` can be very large, so only its digest participates.
    """
    custom_html = getattr(req, "custom_html", None)
    return {
        "kind": kind,
        "purchase_price": getattr(req, "purchase_price", None),
        "earnest_money": earnest_money,
        "closing_days": closing_days,
        "due_diligence_days": due_diligence_days,
        "require_agent_signature": bool(effective_agent_signature),
        "seller_name": getattr(req, "seller_name", None),
        "seller_email": getattr(req, "seller_email", None),
        "agent_name": getattr(req, "agent_name", None),
        "agent_email": getattr(req, "agent_email", None),
        "property_address": getattr(req, "property_address", None),
        "property_addresses": getattr(req, "property_addresses", None),
        "custom_html_sha256": (
            hashlib.sha256(custom_html.encode("utf-8")).hexdigest()
            if custom_html
            else None
        ),
        # Contract-language modifiers.
        "include_emd": bool(getattr(req, "include_emd", True)),
        "buyer_pays_agent_fees": bool(getattr(req, "buyer_pays_agent_fees", True)),
        "include_included_items": bool(getattr(req, "include_included_items", True)),
        "seller_belongings_days": getattr(req, "seller_belongings_days", None),
        # Creative (seller-financing) terms.
        "creative_deal": bool(getattr(req, "creative_deal", False)),
        "down_payment": getattr(req, "down_payment", None),
        "amortization_period": getattr(req, "amortization_period", None),
        "interest_rate": getattr(req, "interest_rate", None),
        "balloon": getattr(req, "balloon", None),
        # Novation (flip) terms.
        "novation_deal": bool(getattr(req, "novation_deal", False)),
        "seller_net": getattr(req, "seller_net", None),
        "flip_days": getattr(req, "flip_days", None),
        # Subject-To (existing-financing) terms.
        "subto_deal": bool(getattr(req, "subto_deal", False)),
        "cash_to_seller": getattr(req, "cash_to_seller", None),
        "loan_balance": getattr(req, "loan_balance", None),
        "existing_interest_rate": getattr(req, "existing_interest_rate", None),
        "monthly_payment": getattr(req, "monthly_payment", None),
        "arrears_amount": getattr(req, "arrears_amount", None),
        "loan_servicer": getattr(req, "loan_servicer", None),
        "loan_number": getattr(req, "loan_number", None),
    }


BUYER_NAME = "Acquisitions Manager"
BUYER_EMAIL = "acquisitions@drivenbyassets.com"

# Documenso placeholder token grammar ({{signature, r1}}, {{date, r2}}, ...).
# Used by the draft path as a defensive assertion: a draft render must be
# structurally incapable of leaking signature tokens into an agent's inbox (P4).
TOKEN_GRAMMAR_RE = re.compile(r"\{\{\s*(?:signature|date|text)\s*,\s*r\d+\s*\}\}")


class OfferError(Exception):
    """
    HTTP-mappable error raised by OfferService.
    The router converts it into an HTTPException with the same
    status_code and detail.
    """

    def __init__(self, status_code: int, detail: str):
        super().__init__(detail)
        self.status_code = status_code
        self.detail = detail

class DocumensoService:
    def __init__(self):
        self.api_url = os.getenv("DOCUMENSO_API_URL", "https://sign.drivenbyassets.com/api/v1").rstrip("/")
        self.api_key = os.getenv("DOCUMENSO_API_KEY", "mock_key")

    async def send_contract_for_signature(
        self,
        pdf_bytes: bytes,
        lead_id: str,
        seller_name: str,
        seller_email: str,
        agent_name: Optional[str] = None,
        agent_email: Optional[str] = None,
        require_agent_signature: bool = False,
        placeholder_positions: Optional[Dict[str, Any]] = None,
        title: str = "Purchase and Sale Agreement",
        buyer_name: Optional[str] = None,
        buyer_email: Optional[str] = None,
    ) -> Dict[str, Any]:
        """
        Documenso API v1 lifecycle:
          1. POST /documents             -> returns uploadUrl, documentId, recipients[]
          2. PUT  uploadUrl              -> raw PDF bytes to the pre-signed S3 URL
          3. POST /documents/:id/fields  -> bind SIGNATURE/DATE fields at the exact
             placeholder positions from the PDF (v1 keys: pageNumber, pageX, pageY,
             pageWidth, pageHeight; top-left percentage origin)
          4. POST /documents/:id/send    -> distribute (a JSON body is required)

        Recipients are built dynamically (P5): Buyer (r1) and Seller (r2) are
        always present; the Listing Agent (r3) is appended only when
        `require_agent_signature` is true. All recipients carry
        `signingOrder: 1` under a PARALLEL document meta so every party is
        notified simultaneously on send.
        """
        if is_synthetic_placeholder_email(seller_email) or (
            agent_email and is_synthetic_placeholder_email(agent_email)
        ):
            raise ValueError(
                "Generated placeholder email addresses cannot receive Documenso envelopes."
            )
        effective_buyer_name = buyer_name or BUYER_NAME
        effective_buyer_email = buyer_email or BUYER_EMAIL
        if not effective_buyer_email or not seller_email:
            raise ValueError("Signature envelopes require both signing party email addresses.")
        if is_synthetic_placeholder_email(effective_buyer_email):
            raise ValueError(
                "Generated placeholder email addresses cannot receive Documenso envelopes."
            )
        if self.api_key == "mock_key" or "mock" in self.api_url:
            parties = f"buyer={effective_buyer_email}, seller={seller_email}"
            if require_agent_signature:
                parties += f", agent={agent_email}"
            logger.info(f"📄 [MOCK DOCUMENSO] Contract prepared in-memory ({parties}) (Lead ID: {lead_id})")
            # Include a deterministic suffix when this is not the default buyer
            # party so assignment envelopes for different buyers/deals do not
            # collide on one mock provider id.
            mock_suffix = f"{lead_id}_{uuid.uuid4().hex[:8]}"
            return {
                "document_id": f"doc_mock_{mock_suffix}",
                "status": "SENT",
                "signing_url": f"https://sign.drivenbyassets.com/sign/mock_{mock_suffix}",
                "mock": True
            }

        headers = {
            "Authorization": f"Bearer {self.api_key}",
            "Content-Type": "application/json"
        }

        async with httpx.AsyncClient(timeout=30.0) as client:
            try:
                # 1. Initialize Document Creation with a dynamically built recipient
                #    array. Fixed order (buyer r1, seller r2, agent r3) keeps the
                #    recipient index <-> rN correspondence human-auditable in logs;
                #    correctness never depends on order (binding is by email/token).
                #    `externalId` is the v1-sanctioned field for our internal lead tracking.
                recipients = [
                    {
                        "name": effective_buyer_name,
                        "email": effective_buyer_email,
                        "role": "SIGNER",
                        "signingOrder": 1
                    },
                    {
                        "name": seller_name,
                        "email": seller_email,
                        "role": "SIGNER",
                        "signingOrder": 1
                    }
                ]
                if require_agent_signature:
                    recipients.append({
                        "name": agent_name,
                        "email": agent_email,
                        "role": "SIGNER",
                        "signingOrder": 1
                    })

                payload = {
                    "title": title,
                    "externalId": lead_id,
                    # PARALLEL: notify ALL recipients immediately on send. Without an
                    # explicit meta, a SEQUENTIAL document meta only emails the first
                    # recipient and holds the seller invite until the buyer signs.
                    "meta": {"signingOrder": "PARALLEL"},
                    "recipients": recipients
                }

                create_res = await client.post(
                    f"{self.api_url}/documents",
                    json=payload,
                    headers=headers
                )
                create_res.raise_for_status()
                res_data = create_res.json()

                document_id = res_data.get("documentId") or res_data.get("id")
                upload_url = res_data.get("uploadUrl")
                recipients_res = res_data.get("recipients", [])

                if not document_id or not upload_url:
                    raise ValueError(f"Invalid Documenso v1 initialization response: {res_data}")

                # 2. Upload the PDF binary bytes to the pre-signed uploadUrl
                upload_res = await client.put(
                    upload_url,
                    content=pdf_bytes,
                    headers={"Content-Type": "application/octet-stream"}
                )
                upload_res.raise_for_status()

                # 3. Bind SIGNATURE + DATE fields at the exact PDF coordinates where the
                #    placeholder tokens render (extracted from the same bytes being uploaded).
                recipient_id_by_email = {
                    r.get("email", "").lower(): r["recipientId"]
                    for r in recipients_res
                    if r.get("recipientId") and r.get("email")
                }

                # Explicit token-suffix -> party map. The previous binary heuristic
                # (r1 = buyer, everything else = seller) would silently misroute r3
                # fields to the seller; each suffix now binds to exactly one party.
                party_email_by_suffix = {
                    "r1}}": effective_buyer_email,
                    "r2}}": seller_email,
                }
                if require_agent_signature and agent_email:
                    party_email_by_suffix["r3}}"] = agent_email

                fields_payload = []
                for token, coords in (placeholder_positions or {}).items():
                    if not coords:
                        continue

                    email = next(
                        (addr for suffix, addr in party_email_by_suffix.items() if token.endswith(suffix)),
                        None
                    )
                    if not email:
                        # A token whose party is absent from the recipient array
                        # (e.g., an r3 token with the flag false) is skipped with a
                        # warning — never misrouted to another signer.
                        logger.warning(f"Skipping placeholder token with no matching recipient: {token}")
                        continue

                    recipient_id = recipient_id_by_email.get(email.lower())
                    if not recipient_id:
                        continue

                    if "signature" in token:
                        field_type, min_width, field_height = "SIGNATURE", 30.0, 5.0
                    elif "date" in token:
                        field_type, min_width, field_height = "DATE", 15.0, 3.0
                    else:
                        continue

                    for coord in coords:
                        # Documenso v1 coordinates are % from the top-left of the page.
                        fields_payload.append({
                            "recipientId": recipient_id,
                            "type": field_type,
                            "pageNumber": coord["page"],
                            "pageX": coord["pageX"],
                            "pageY": max(0.0, coord["pageY"] - (field_height - coord["pageHeight"]) / 2),
                            "pageWidth": max(coord["pageWidth"], min_width),
                            "pageHeight": field_height,
                        })

                signature_recipients = {f["recipientId"] for f in fields_payload if f["type"] == "SIGNATURE"}
                if not signature_recipients or not all(rid in signature_recipients for rid in recipient_id_by_email.values()):
                    raise ValueError(f"Could not map placeholders to signature fields: {placeholder_positions}")

                field_res = await client.post(
                    f"{self.api_url}/documents/{document_id}/fields",
                    json=fields_payload,
                    headers=headers
                )
                field_res.raise_for_status()

                # 4. Send/Distribute the Document for Signing.
                #    v1 requires a JSON body here; an empty body with a JSON
                #    Content-Type is rejected with a 400 before reaching the handler.
                send_res = await client.post(
                    f"{self.api_url}/documents/{document_id}/send",
                    json={"sendEmail": True},
                    headers=headers
                )
                send_res.raise_for_status()

                seller = next((r for r in recipients_res if r.get("email", "").lower() == seller_email.lower()), {})

                return {
                    "document_id": str(document_id),
                    "status": "SENT",
                    "signing_url": seller.get("signingUrl")
                }

            except httpx.HTTPStatusError as e:
                # P2-1: Documenso returns {"message": "..."} on 4xx/5xx — keep it
                # in server logs for debugging, but raise a sanitized message
                # (ASVS V7.4.1 — upstream bodies never reach API clients).
                logger.error(f"Documenso API {e.response.status_code} on {e.request.method} {e.request.url}: {e.response.text}")
                raise RuntimeError(
                    f"Signature provider rejected the request (status {e.response.status_code})."
                )
            except Exception as e:
                logger.error(f"Documenso API Error: {str(e)}")
                raise RuntimeError("Signature provider request failed.")

    async def download_completed_pdf(self, document_id: str) -> bytes:
        """
        Fetch the signed PDF for a completed Documenso envelope.

        Uses the v1 download endpoint (GET /api/v1/documents/:id/download) —
        the layout-agnostic authority for the signed bytes — so the CRM never
        depends on Documenso's internal R2 key scheme (dba-contracts/{random}/...).
        In mock mode the envelope never really signed, so log-only and return
        empty bytes (the archive step stores a zero-byte placeholder).
        """
        if self.api_key == "mock_key" or "mock" in self.api_url:
            logger.info(f"[MOCK DOCUMENSO] Signed PDF download requested for {document_id} — no real bytes.")
            return b""

        headers = {"Authorization": f"Bearer {self.api_key}"}
        async with httpx.AsyncClient(timeout=30.0) as client:
            try:
                # 1. Fetch the JSON response containing the pre-signed downloadUrl
                res = await client.get(
                    f"{self.api_url}/documents/{document_id}/download",
                    headers=headers,
                )
                res.raise_for_status()
                
                # Documenso v1 returns a JSON structure with a temporary downloadUrl.
                # We defensively fall back to res.content if it's already raw bytes.
                try:
                    data = res.json()
                    download_url = data.get("downloadUrl")
                except Exception:
                    download_url = None

                if download_url:
                    # 2. Follow the pre-signed URL to stream the actual PDF binary bytes
                    pdf_res = await client.get(download_url)
                    pdf_res.raise_for_status()
                    return pdf_res.content
                
                return res.content

            except httpx.HTTPStatusError as e:
                # P2-1: keep upstream bodies server-side, sanitized message out.
                logger.error(
                    f"Documenso API {e.response.status_code} downloading signed document {document_id}: {e.response.text}"
                )
                raise RuntimeError(
                    f"Signature provider rejected the download (status {e.response.status_code})."
                )
            except Exception as e:
                logger.error(f"Documenso API download error for {document_id}: {str(e)}")
                raise RuntimeError("Signature provider download failed.")

class OfferService:
    """
    Offer orchestration service for the draft and official signature paths.

    Owns all lead/party resolution SQL, contract rendering, email/envelope
    dispatch, and offer state updates. The router only parses the request
    and maps OfferError onto HTTPException.
    """

    def __init__(
        self,
        db: asyncpg.Connection,
        documenso_svc: Optional[DocumensoService] = None,
        storage: Optional[R2Storage] = None,
        generator: Optional[LOIGenerator] = None,
    ):
        self.db = db
        self.generator = generator or LOIGenerator()
        self.resend_svc = ResendService()
        self.documenso_svc = documenso_svc or DocumensoService()
        # Gatekeeper storage half: R2 client owned here, injected for tests.
        self.storage = storage or get_storage()

    # ── Phase 5C correction: live offer dispatch authorization ────────────
    async def _live_offer_operator(
        self, operator_ref: Optional[str], organization_id: Optional[str]
    ) -> dict:
        if not operator_ref:
            raise OfferError(status_code=403, detail="Authentication required to dispatch offers.")
        row = await self.db.fetchrow(
            """
            SELECT id, username, role, organization_id, is_active, deleted_at,
                   prospect_dialer_access, agent_dialer_access, buyer_dialer_access,
                   can_send_draft_offers, can_send_official_offers,
                   training_required, training_qualified_at,
                   training_requalification_required
            FROM operators
            WHERE (id = $1 OR LOWER(username) = LOWER($1))
              AND deleted_at IS NULL
              AND ($2::TEXT IS NULL OR organization_id = $2)
            LIMIT 1
            """,
            operator_ref, organization_id,
        )
        if not row or not row.get("is_active"):
            raise OfferError(status_code=403, detail="Active operator account not found for offer dispatch.")
        if organization_id and row.get("organization_id") != organization_id:
            raise OfferError(status_code=403, detail="Operator does not belong to this organization.")
        if is_training_restricted(
            row.get("role"),
            bool(row.get("training_required", 0)),
            row.get("training_qualified_at"),
            bool(row.get("training_requalification_required", 0)),
        ):
            raise OfferError(
                status_code=403,
                detail="Complete required training before dispatching offers.",
            )
        return dict(row)

    @staticmethod
    def _norm_address(value: Optional[str]) -> str:
        return " ".join(str(value or "").strip().lower().split())

    async def _authorize_offer_dispatch(
        self,
        *,
        operator_ref: Optional[str],
        organization_id: Optional[str],
        action: str,
        lead_id: Optional[str] = None,
        lead: Optional[dict] = None,
        agent_id: Optional[str] = None,
        dialer_source: Optional[str] = None,
        require_lead: bool = False,
        expected_address: Optional[str] = None,
        executor=None,
    ) -> dict:
        """Authorize draft/official offer dispatch against LIVE state."""
        db = executor or self.db
        op = await self._live_offer_operator(operator_ref, organization_id)
        role = op.get("role")
        actor_id = op["id"]

        # Resolve current opportunity context from fresh row(s) — fail closed
        # when a previously resolved linked opportunity is missing/deleted/org.
        if lead_id and lead is None:
            lead = await db.fetchrow(
                "SELECT * FROM leads WHERE id = $1 AND deleted_at IS NULL"
                + (" AND organization_id = $2" if organization_id else ""),
                *([lead_id, organization_id] if organization_id else [lead_id]),
            )
            lead = dict(lead) if lead else None
            if lead is None:
                raise OfferError(
                    status_code=403,
                    detail="Linked opportunity is no longer available for offer dispatch.",
                )
        if require_lead and lead is None:
            raise OfferError(
                status_code=403,
                detail="Linked opportunity is no longer available for offer dispatch.",
            )
        if lead is not None and organization_id and lead.get("organization_id") != organization_id:
            raise OfferError(status_code=403, detail="Opportunity does not belong to this organization.")
        if lead is not None and expected_address is not None and lead.get("address"):
            if self._norm_address(lead.get("address")) != self._norm_address(expected_address):
                raise OfferError(
                    status_code=409,
                    detail="The linked opportunity's property address changed during dispatch. Refresh and select the exact property.",
                )

        agent_owner = None
        linked_agent_id = agent_id or (lead.get("agent_id") if lead else None)
        if linked_agent_id:
            agent_row = await db.fetchrow(
                "SELECT owner_operator_id FROM agents WHERE id = $1 AND deleted_at IS NULL"
                + (" AND organization_id = $2" if organization_id else ""),
                *([linked_agent_id, organization_id] if organization_id else [linked_agent_id]),
            )
            agent_owner = agent_row.get("owner_operator_id") if agent_row else None

        if role == "admin":
            return op

        if role == "employee":
            required_flag = (
                "can_send_draft_offers" if action == "draft" else "can_send_official_offers"
            )
            if not op.get(required_flag):
                label = "draft offer dispatch" if action == "draft" else "official offer dispatch"
                raise OfferError(
                    status_code=403,
                    detail=f"Employee account lacks the explicit {label} permission. Ask an administrator to grant it.",
                )

        # Domain access enforcement (admin bypasses; managers/employees need
        # the matching dialer domain capability for the resolved opportunity).
        domain = (
            "agent"
            if (lead is not None and lead.get("agent_id")) or (lead is None and dialer_source == "agents")
            else "lead"
        )
        required_domain_flag = "agent_dialer_access" if domain == "agent" else "prospect_dialer_access"
        if not op.get(required_domain_flag):
            raise OfferError(
                status_code=403,
                detail=(
                    "You do not have the required domain access for this offer "
                    f"({'agent' if domain == 'agent' else 'seller/prospect'} domain)."
                ),
            )

        reassignment_required = bool(
            lead is not None and int(lead.get("opportunity_reassignment_required") or 0) == 1
        )
        if reassignment_required and role == "employee":
            raise OfferError(
                status_code=403,
                detail="This opportunity requires authorized management reassignment before offer dispatch.",
            )

        primary_owner = None
        if lead is not None:
            primary_owner = lead.get("opportunity_owner_operator_id")
            if not primary_owner and not lead.get("agent_id"):
                primary_owner = lead.get("assigned_representative_id")
            if not primary_owner and lead.get("agent_id"):
                primary_owner = agent_owner
            if reassignment_required and not primary_owner:
                primary_owner = lead.get("assigned_representative_id") or agent_owner
        elif agent_owner:
            # Agent-only resolution/new-property creation: the independent
            # agent relationship owner is the authorization context.
            primary_owner = agent_owner

        if role == "manager":
            if reassignment_required and not primary_owner:
                raise OfferError(
                    status_code=403,
                    detail="This opportunity requires administrator resolution of management reassignment.",
                )
            if primary_owner:
                scoped = await get_scoped_operator_ids(
                    {
                        "role": "manager",
                        "operator_id": actor_id,
                        "organization_id": op.get("organization_id"),
                    },
                    db,
                )
                if scoped is not None and primary_owner not in scoped:
                    raise OfferError(
                        status_code=403,
                        detail="This opportunity is outside your authorized management scope.",
                    )
            return op

        # Employee with the required dispatch capability: still scoped to the
        # authorized opportunity (or a legitimate unowned/manual entry).
        if primary_owner and primary_owner != actor_id:
            raise OfferError(
                status_code=403,
                detail="You are not the responsible representative for this opportunity.",
            )
        return op

    async def _authorize_dispatch_now(
        self,
        *,
        operator_ref: Optional[str],
        organization_id: Optional[str],
        action: str,
        lead_id: Optional[str],
        agent_id: Optional[str] = None,
        dialer_source: Optional[str] = None,
        expected_address: Optional[str] = None,
        executor=None,
    ) -> None:
        await self._authorize_offer_dispatch(
            operator_ref=operator_ref,
            organization_id=organization_id,
            action=action,
            lead_id=lead_id,
            agent_id=agent_id,
            dialer_source=dialer_source,
            require_lead=bool(lead_id),
            expected_address=expected_address,
            executor=executor,
        )

    async def _find_agent_property_lead(
        self,
        *,
        agent: dict,
        organization_id: Optional[str],
        property_address: Optional[str],
    ) -> tuple[Optional[dict], str]:
        """Resolve a specific agent property without name/email guessing.

        Returns (lead_or_None, reason). Multiple matches are always an explicit
        409 ambiguity rather than an arbitrary pick.
        """
        org_sql = " AND organization_id = $2" if organization_id else ""
        base_params = [agent["id"], organization_id] if organization_id else [agent["id"]]
        if property_address:
            addr_sql = org_sql + " AND LOWER(TRIM(address)) = LOWER(TRIM($3))" if organization_id else " AND LOWER(TRIM(address)) = LOWER(TRIM($2))"
            addr_params = base_params + [property_address]
            rows = await self.db.fetch(
                f"SELECT * FROM leads WHERE agent_id = $1{addr_sql} AND deleted_at IS NULL ORDER BY created_at ASC",
                *addr_params,
            )
            if len(rows) > 1:
                raise OfferError(
                    status_code=409,
                    detail="Multiple opportunities match this agent and property address. Select the explicit lead/opportunity record.",
                )
            if rows:
                return dict(rows[0]), "matched"
            return None, "no_match"
        rows = await self.db.fetch(
            f"SELECT * FROM leads WHERE agent_id = $1{org_sql} AND deleted_at IS NULL ORDER BY created_at ASC LIMIT 2",
            *base_params,
        )
        if len(rows) > 1:
            raise OfferError(
                status_code=409,
                detail="This agent has multiple properties. Select the explicit property/opportunity before dispatching.",
            )
        if rows:
            return dict(rows[0]), "matched"
        return None, "no_match"

    async def resolve_lead_and_parties(
        self,
        prospect_or_lead_id: Optional[str],
        dialer_source: Optional[str],
        seller_email: Optional[str],
        organization_id: Optional[str] = None,
        property_address: Optional[str] = None,
        operator_ref: Optional[str] = None,
        offer_action: Optional[str] = None,
    ) -> Tuple[Optional[str], dict, str]:
        """
        Shared lead-resolution block for both offer paths (P2: fork at the edge,
        share only the core). Semantics preserved from the original /draft-offer:

        - agents dialer: accept a lead id directly, or fall back to an agent id
          (reusing an existing lead match or creating an 'Ingested' lead —
          the official send path moves it straight to 'Offer Submitted').
        - prospects dialer: the id must be an existing lead.
        - no id (manual entry): render from operator input only; no lead or
          agent is looked up, created, or mutated and lead_id returns None.
        - `seller_email` is upserted onto the lead when provided.

        P1-5: when `organization_id` is supplied, leads/agents outside that
        organization resolve as not-found.

        Returns (lead_id, lead_data, contract_type). When an agent record is
        involved, its name/email are stashed on lead_data as agent_name /
        agent_email fallbacks for the template context (manual input still wins).
        """
        db = self.db
        entity_id = prospect_or_lead_id
        contract_type = "agent" if dialer_source == "agents" else "dts"
        lead_id = entity_id
        now_iso = datetime.now(timezone.utc).isoformat()
        agent = None

        # Manual-entry mode: no record selected. Authorization still applies
        # to the dispatch action (draft/official) before any provider work.
        if not entity_id:
            if offer_action:
                await self._authorize_offer_dispatch(
                    operator_ref=operator_ref,
                    organization_id=organization_id,
                    action=offer_action,
                    dialer_source=dialer_source,
                )
            return None, {"address": property_address or "Property Address"}, contract_type

        lead_scope = " AND organization_id = $2" if organization_id else ""
        lead_params = [entity_id, organization_id] if organization_id else [entity_id]

        if dialer_source == "agents":
            lead = await db.fetchrow(
                f"SELECT * FROM leads WHERE id = $1{lead_scope} AND deleted_at IS NULL",
                *lead_params,
            )
            if lead:
                lead_id = str(lead['id'])
                lead_data = dict(lead)
                if property_address and lead_data.get("address") and (
                    self._norm_address(lead_data["address"]) != self._norm_address(property_address)
                ):
                    raise OfferError(
                        status_code=409,
                        detail="The supplied property address contradicts the selected opportunity. Select the exact property/lead or correct the lead address explicitly.",
                    )
                if lead.get('agent_id'):
                    agent = await db.fetchrow(
                        "SELECT * FROM agents WHERE id = $1 AND deleted_at IS NULL"
                        + (" AND organization_id = $2" if organization_id else ""),
                        *([lead['agent_id'], organization_id] if organization_id else [lead['agent_id']]),
                    )
                if offer_action:
                    await self._authorize_offer_dispatch(
                        operator_ref=operator_ref,
                        organization_id=organization_id,
                        action=offer_action,
                        lead=lead_data,
                        agent_id=lead.get('agent_id'),
                        dialer_source=dialer_source,
                    )
                if seller_email and not lead.get('owner_email'):
                    await db.execute(
                        "UPDATE leads SET owner_email = $1 WHERE id = $2",
                        seller_email, lead_id,
                    )
                    lead_data['owner_email'] = seller_email
            else:
                agent = await db.fetchrow(
                    "SELECT * FROM agents WHERE id = $1 AND deleted_at IS NULL"
                    + (" AND organization_id = $2" if organization_id else ""),
                    *lead_params,
                )
                if not agent:
                    raise OfferError(status_code=404, detail="Agent or lead record not found")

                existing_lead, _match_reason = await self._find_agent_property_lead(
                    agent=dict(agent),
                    organization_id=organization_id,
                    property_address=property_address,
                )
                if existing_lead:
                    lead_id = str(existing_lead['id'])
                    lead_data = dict(existing_lead)
                    if offer_action:
                        await self._authorize_offer_dispatch(
                            operator_ref=operator_ref,
                            organization_id=organization_id,
                            action=offer_action,
                            lead=lead_data,
                            agent_id=agent['id'],
                            dialer_source=dialer_source,
                        )
                    if seller_email and not lead_data.get('owner_email'):
                        await db.execute(
                            "UPDATE leads SET owner_email = $1 WHERE id = $2",
                            seller_email, lead_id,
                        )
                        lead_data['owner_email'] = seller_email
                else:
                    # Authorization must precede creation of a replacement lead.
                    if offer_action:
                        await self._authorize_offer_dispatch(
                            operator_ref=operator_ref,
                            organization_id=organization_id,
                            action=offer_action,
                            lead=None,
                            agent_id=agent['id'],
                            dialer_source=dialer_source,
                        )
                    new_lead_id = str(uuid.uuid4())
                    resolved_address = property_address or agent.get('office_address') or 'On-Market Listing'
                    await db.fetchrow(
                        """
                        INSERT INTO leads (id, owner_name, owner_phone, owner_email, address, lead_source, kanban_stage, agent_id, created_at, updated_at, organization_id)
                        VALUES ($1, $2, $3, $4, $5, 'Agent Listing', 'Ingested', $6, $7, $7, $8)
                        RETURNING id
                        """,
                        new_lead_id, agent['full_name'], agent['phone'], seller_email,
                        resolved_address, entity_id, now_iso, organization_id,
                    )
                    lead_id = new_lead_id
                    await record_initial_stage(db, lead_id, "Agent Listing", now_iso)
                    lead_data = dict(agent)
                    lead_data['address'] = resolved_address
                    lead_data['owner_name'] = agent['full_name']
        else:
            lead = await db.fetchrow(
                f"SELECT * FROM leads WHERE id = $1{lead_scope} AND deleted_at IS NULL",
                *lead_params,
            )
            if not lead:
                raise OfferError(status_code=404, detail="Lead record not found")
            lead_data = dict(lead)
            if property_address and lead_data.get("address") and (
                self._norm_address(lead_data["address"]) != self._norm_address(property_address)
            ):
                raise OfferError(
                    status_code=409,
                    detail="The supplied property address contradicts the selected opportunity. Select the exact property/lead or correct the lead address explicitly.",
                )
            if offer_action:
                await self._authorize_offer_dispatch(
                    operator_ref=operator_ref,
                    organization_id=organization_id,
                    action=offer_action,
                    lead=lead_data,
                    agent_id=lead.get('agent_id'),
                    dialer_source=dialer_source,
                )
            if seller_email:
                await db.execute("UPDATE leads SET owner_email = $1 WHERE id = $2", seller_email, entity_id)
                lead_data['owner_email'] = seller_email

        if agent:
            lead_data.setdefault('agent_name', agent.get('full_name'))
            lead_data.setdefault('agent_email', _real_email_or_none(agent.get('email')))

        return lead_id, lead_data, contract_type

    async def resolve_preview_context(
        self,
        prospect_or_lead_id: Optional[str],
        dialer_source: Optional[str],
        seller_email: Optional[str],
        organization_id: Optional[str] = None,
        property_address: Optional[str] = None,
    ) -> Tuple[Optional[str], dict, str]:
        """
        Read-only sibling of resolve_lead_and_parties for the preview path.

        Identical lookups and identical lead_data context construction — so the
        preview renders byte-faithfully to what send_draft_offer / send_offer
        would dispatch — but with every mutation stripped:

          - `seller_email` is NEVER upserted onto the lead
          - an agent id with no matching lead does NOT create an 'Ingested'
            lead; the preview renders from the agent record alone

        Returns the same (lead_id, lead_data, contract_type) contract; on the
        agents-dialer fallback the lead_id may reference a lead that does not
        exist yet — preview only needs it as the render context id.
        """
        db = self.db
        entity_id = prospect_or_lead_id
        contract_type = "agent" if dialer_source == "agents" else "dts"
        lead_id = entity_id
        agent = None

        # Manual-entry mode: no entity — nothing to read, render from input only.
        if not entity_id:
            return None, {"address": property_address or "Property Address"}, contract_type

        # P1-5 tenant-scope fragments (parameterized; empty when unscoped)
        lead_scope = " AND organization_id = $2" if organization_id else ""
        lead_params = [entity_id, organization_id] if organization_id else [entity_id]

        # 1. AGENTS DIALER FLOW (read-only: no email upsert, no lead creation)
        if dialer_source == "agents":
            lead = await db.fetchrow(
                f"SELECT * FROM leads WHERE id = $1{lead_scope} AND deleted_at IS NULL",
                *lead_params,
            )
            if lead:
                lead_id = str(lead['id'])
                lead_data = dict(lead)
                if property_address and lead_data.get("address") and (
                    self._norm_address(lead_data["address"]) != self._norm_address(property_address)
                ):
                    raise OfferError(
                        status_code=409,
                        detail="The supplied property address contradicts the selected opportunity. Select the exact property/lead or correct the lead address explicitly.",
                    )
                if lead.get('agent_id'):
                    agent = await db.fetchrow(
                        "SELECT * FROM agents WHERE id = $1 AND deleted_at IS NULL"
                        + (" AND organization_id = $2" if organization_id else ""),
                        *([lead['agent_id'], organization_id] if organization_id else [lead['agent_id']]),
                    )
                # In-memory mirror of the send path's post-upsert context —
                # nothing is persisted (P3: manual input still wins at render).
                if seller_email and not lead_data.get('owner_email'):
                    lead_data['owner_email'] = seller_email
            else:
                agent = await db.fetchrow(
                    "SELECT * FROM agents WHERE id = $1 AND deleted_at IS NULL"
                    + (" AND organization_id = $2" if organization_id else ""),
                    *lead_params,
                )
                if not agent:
                    raise OfferError(status_code=404, detail="Agent or lead record not found")

                existing_lead, _match_reason = await self._find_agent_property_lead(
                    agent=dict(agent),
                    organization_id=organization_id,
                    property_address=property_address,
                )
                if existing_lead:
                    lead_id = str(existing_lead['id'])
                    lead_data = dict(existing_lead)
                    if seller_email and not lead_data.get('owner_email'):
                        lead_data['owner_email'] = seller_email
                else:
                    lead_data = dict(agent)
                    lead_data['address'] = (
                        property_address or agent.get('office_address') or 'On-Market Listing'
                    )
                    lead_data['owner_name'] = agent['full_name']

        # 2. PROSPECTS DIALER FLOW (DTS) — read-only
        else:
            lead = await db.fetchrow(
                f"SELECT * FROM leads WHERE id = $1{lead_scope} AND deleted_at IS NULL",
                *lead_params,
            )
            if not lead:
                raise OfferError(status_code=404, detail="Lead record not found")
            lead_data = dict(lead)
            if property_address and lead_data.get("address") and (
                self._norm_address(lead_data["address"]) != self._norm_address(property_address)
            ):
                raise OfferError(
                    status_code=409,
                    detail="The supplied property address contradicts the selected opportunity. Select the exact property/lead or correct the lead address explicitly.",
                )
            # In-memory mirror of the send path's post-upsert context.
            if seller_email and not lead_data.get('owner_email'):
                lead_data['owner_email'] = seller_email

        # Agent-record fallbacks for the template context (manual input outranks
        # these at the generator layer, P3).
        if agent:
            lead_data.setdefault('agent_name', agent.get('full_name'))
            lead_data.setdefault('agent_email', _real_email_or_none(agent.get('email')))

        return lead_id, lead_data, contract_type

    @staticmethod
    def _resolve_template_key(req: Any, contract_type: str) -> str:
        """
        Map a request + contract type to the contract_templates.template_key
        for the contract actually being rendered. Mirrors the template
        selection in LOIGenerator.generate_cash_loi exactly: creative and
        novation deals only apply to agent-dialer offers; the subject-to
        agreement applies to both flows (the seller's existing mortgage stays
        in place regardless of how the lead arrived).
        """
        subto = bool(getattr(req, "subto_deal", False))
        creative = bool(getattr(req, "creative_deal", False)) and contract_type == "agent"
        novation = bool(getattr(req, "novation_deal", False)) and contract_type == "agent"
        if subto:
            return "subject_to_agreement"
        if creative:
            return "creative_agent_agreement"
        if novation:
            return "novation_agreement"
        return "agent_purchase_agreement" if contract_type == "agent" else "dts_purchase_agreement"

    async def _fetch_contract_defaults(
        self,
        req: Any,
        contract_type: str,
        organization_id: Optional[str],
    ) -> dict:
        """
        Fetch the active defaults_json for the selected contract template,
        preferring the org-scoped overlay and falling back to the global seed
        row. Returns {} when no active row exists or the JSON is unparsable.

        This is what connects the settings page (PATCH /api/contract-templates)
        to the offer render — previously only earnest_money was read, so the
        closing and due-diligence org defaults were written but never applied.
        """
        template_key = self._resolve_template_key(req, contract_type)
        row = await self.db.fetchrow(
            """
            SELECT defaults_json FROM contract_templates
            WHERE template_key = $1 AND deleted_at IS NULL AND is_active = 1
              AND (organization_id IS NULL OR organization_id = $2)
            ORDER BY organization_id NULLS LAST, version DESC
            LIMIT 1
            """,
            template_key, organization_id,
        )
        if row and row.get("defaults_json"):
            try:
                defaults = _json.loads(row["defaults_json"])
                if isinstance(defaults, dict):
                    return defaults
            except (ValueError, TypeError):
                pass
        return {}

    async def _resolve_contract_economics(
        self,
        req: Any,
        contract_type: str,
        organization_id: Optional[str],
    ) -> Tuple[float, int, int]:
        """
        Resolve the effective (earnest_money, closing_days, due_diligence_days)
        for the render in a single defaults fetch.

        Precedence for each field: an explicit request value wins; otherwise
        the org-scoped contract default (contract_templates.defaults_json) for
        the selected template key; otherwise the global fallback (EMD 1000.0,
        close 30, DD 14 for agent / 30 for dts).

        When `include_emd` is false the effective EMD is forced to 0.0: the
        rendered contract omits every EMD clause, so the audit payload must not
        record a deposit that is not part of the document.
        """
        defaults = await self._fetch_contract_defaults(req, contract_type, organization_id)

        include_emd = bool(getattr(req, "include_emd", True))
        earnest_money = req.earnest_money if include_emd else 0.0
        if include_emd and earnest_money is None:
            emd = defaults.get("earnest_money")
            earnest_money = float(emd) if emd is not None else 1000.0

        closing_days = getattr(req, "closing_days", None)
        if closing_days is None:
            cd = defaults.get("closing_days")
            closing_days = int(cd) if cd is not None else 30

        due_diligence_days = getattr(req, "due_diligence_days", None)
        if due_diligence_days is None:
            dd = defaults.get("due_diligence_days")
            due_diligence_days = int(dd) if dd is not None else (14 if contract_type == "agent" else 30)

        return float(earnest_money), int(closing_days), int(due_diligence_days)

    async def _render_offer_pdf(
        self,
        *,
        lead_id: Optional[str],
        lead_data: dict,
        contract_type: str,
        req: Any,
        is_draft: bool,
        effective_agent_signature: bool,
        earnest_money: float,
        closing_days: int,
        due_diligence_days: int,
        custom_html: Optional[str] = None,
    ) -> bytes:
        """
        Shared render block for all three offer paths (draft send, official
        send, preview). One Jinja invocation + one WeasyPrint pass means the
        preview is byte-faithful to what dispatch would produce.

        `custom_html`, when present, is an operator-edited copy of the base
        template for THIS generation only: the generator renders it from
        string, the base template file stays untouched, and all Jinja context
        (variables + {% raw %} Documenso tokens + is_draft) still applies. The
        source is syntax-validated up front so a broken edit is a 422, not a
        500.

        WeasyPrint is synchronous CPU work (hundreds of ms on long contracts);
        it runs in a worker thread via asyncio.to_thread so the async event
        loop is never blocked (AGENTS.md: never write synchronous blocking
        code). `req` is any of DraftOfferRequest / SendOfferRequest /
        PreviewOfferRequest — all three expose the same terms fields.

        `earnest_money` is the already-resolved effective EMD (explicit value
        or org default), so the render and the audit payload_json agree.

        The draft-leak invariant (P4) lives here too: a draft render must be
        structurally incapable of emitting Documenso placeholder tokens, on
        both the send path and the preview.
        """
        if custom_html:
            # Reject broken Jinja/HTML before WeasyPrint ever sees it.
            try:
                self.generator.validate_template_source(custom_html)
            except TemplateSyntaxError as exc:
                raise OfferError(
                    status_code=422,
                    detail=f"Customized document content is not valid: {exc.message} (line {exc.lineno}).",
                )

        # Jinja render + template read is CPU/IO-bound — off the event loop so
        # one large contract render cannot stall every other request (§3).
        html_content = await asyncio.to_thread(
            self.generator.generate_cash_loi,
            lead_id=lead_id,
            address=lead_data.get('address', 'Property Address'),
            property_addresses=getattr(req, "property_addresses", None),
            purchase_price=req.purchase_price,
            earnest_money_deposit=earnest_money,
            closing_date=f"{closing_days} Days from Execution",
            due_diligence_days=due_diligence_days,
            lead_data=lead_data,
            contract_type=contract_type,
            seller_name=req.seller_name,
            # getattr: only PreviewOfferRequest defines blank_seller; the
            # Draft/Send request models intentionally keep the seller fallback.
            blank_seller=getattr(req, "blank_seller", False),
            agent_name=req.agent_name,
            require_agent_signature=effective_agent_signature,
            is_draft=is_draft,
            # Contract-language toggles (default true = existing wording).
            include_emd=bool(getattr(req, "include_emd", True)),
            buyer_pays_agent_fees=bool(getattr(req, "buyer_pays_agent_fees", True)),
            include_included_items=bool(getattr(req, "include_included_items", True)),
            seller_belongings_days=getattr(req, "seller_belongings_days", None),
            creative_deal=req.creative_deal,
            down_payment=req.down_payment,
            amortization_period=req.amortization_period,
            interest_rate=req.interest_rate,
            balloon=req.balloon,
            novation_deal=req.novation_deal,
            seller_net=req.seller_net,
            flip_days=req.flip_days,
            # Subject-to (existing-financing) terms — rendered only by the
            # subject_to_agreement template; ignored by every other contract.
            subto_deal=req.subto_deal,
            cash_to_seller=req.cash_to_seller,
            loan_balance=req.loan_balance,
            existing_interest_rate=req.existing_interest_rate,
            monthly_payment=req.monthly_payment,
            arrears_amount=req.arrears_amount,
            loan_servicer=req.loan_servicer,
            loan_number=req.loan_number,
            html_override=custom_html,
        )

        # Defensive assertion: a draft render must contain zero placeholder
        # tokens before WeasyPrint ever sees it (P4).
        if is_draft:
            leaked = TOKEN_GRAMMAR_RE.search(html_content)
            if leaked:
                raise OfferError(
                    status_code=500,
                    detail=f"Draft render leaked signature placeholder token: {leaked.group(0)}"
                )

        # Convert HTML directly to PDF bytes in RAM (no disk storage), in a
        # worker thread so the async event loop stays responsive.
        return await asyncio.to_thread(self.generator.generate_pdf_bytes, html_content)

    async def preview_offer(self, req: PreviewOfferRequest, organization_id: Optional[str] = None) -> dict:
        """
        Pure preview path: render the exact contract PDF the draft or official
        dispatch would produce and return the bytes — with ZERO side effects.

        - never calls Resend or Documenso
        - never writes documents / document_events / lead_stage_history
        - never mutates the lead (no owner_email upsert, no kanban stage, no
          draft_sent_at / offer_sent_at / documenso_document_id stamps)
        - never creates leads on the agents-dialer fallback
        - never writes files (the WeasyPrint render stays fully in RAM and runs
          in a worker thread via asyncio.to_thread)

        preview_mode='draft' renders the token-free draft variant (is_draft=True,
        agent signature forced off — mirror of send_draft_offer); preview_mode=
        'official' renders the token-bearing envelope variant (effective agent
        signature = require_agent_signature AND NOT novation — mirror of
        send_offer).

        Returns {"pdf_bytes": bytes, "filename": str}.
        """
        lead_id, lead_data, contract_type = await self.resolve_preview_context(
            req.prospect_or_lead_id, req.dialer_source, req.seller_email,
            organization_id=organization_id,
            property_address=req.property_address,
        )

        is_draft = req.preview_mode == "draft"
        # Mirror of send_offer: the agent acknowledgement (r3) renders iff
        # requested AND the contract structurally supports it.
        effective_agent_signature = (not is_draft) and req.require_agent_signature and not req.novation_deal

        earnest_money, closing_days, due_diligence_days = await self._resolve_contract_economics(
            req, contract_type, organization_id
        )

        pdf_bytes = await self._render_offer_pdf(
            lead_id=lead_id,
            lead_data=lead_data,
            contract_type=contract_type,
            req=req,
            is_draft=is_draft,
            effective_agent_signature=effective_agent_signature,
            earnest_money=earnest_money,
            closing_days=closing_days,
            due_diligence_days=due_diligence_days,
            custom_html=req.custom_html,
        )

        now = datetime.now(timezone.utc)
        address = lead_data.get('address') or 'the subject property'
        # Joint contracts identify every covered property in the attachment name
        # so the agent can tell the combined offer apart from single-property
        # contracts at a glance.
        subjects = [
            a for a in (getattr(req, "property_addresses", None) or []) if a
        ] or [address]
        address_slug = "_and_".join(
            re.sub(r"[^A-Za-z0-9_-]+", "_", a).strip("_") for a in subjects
        )[:100] or "Property"
        prefix = "Draft_Preview" if is_draft else "Preview"
        filename = f"{prefix}_Purchase_Agreement_{address_slug}_{now.strftime('%Y%m%d')}.pdf"

        return {"pdf_bytes": pdf_bytes, "filename": filename}

    async def get_template_source(self, req: Any, contract_type: str) -> dict:
        """
        Resolve which base template `req` would render and return its untouched
        on-disk source.

        This seeds the Documents-page document editor: the operator edits a
        per-generation copy that is handed back as `custom_html`; the base
        template file is never written, so the original always remains intact.
        Manager/admin-gated at the router layer.
        """
        template_key = self._resolve_template_key(req, contract_type)
        try:
            html_content = self.generator.read_template_source(template_key)
        except (ValueError, FileNotFoundError):
            raise OfferError(
                status_code=404,
                detail=f"Base template for '{template_key}' could not be found.",
            )
        return {"template_key": template_key, "html_content": html_content}

    async def _reserve_document_dispatch(
        self,
        *,
        organization_id: Optional[str],
        lead_id: Optional[str],
        kind: str,
        template_key: str,
        title: str,
        created_by: Optional[str],
        payload_json: str,
        recipient_json: str,
        idempotency_key: str,
    ) -> Tuple[str, Optional[str], Optional[str]]:
        """
        Persist a 'queued' documents row for this exact offer/draft BEFORE the
        external provider is called (persist-before-send), so a retry cannot
        mint a second legally binding envelope / draft email.

        Returns (doc_id, existing_status, existing_envelope_id):
          - fresh reservation  -> (new_id, None, None)
          - idempotency hit    -> (existing_id, existing_status, existing_document_id)

        The caller short-circuits when the existing status is not 'queued'
        (already dispatched); a 'queued' hit means a previous attempt crashed
        before/around dispatch, so the same row is reused rather than a second
        one inserted.
        """
        now_iso = datetime.now(timezone.utc).isoformat()
        new_id = str(uuid.uuid4())
        async with transaction(self.db) as conn:
            inserted = await conn.fetchrow(
                """
                INSERT INTO documents (
                    id, organization_id, lead_id, kind, template_key, title, status,
                    created_by, payload_json, recipient_json, idempotency_key,
                    created_at, updated_at
                ) VALUES ($1,$2,$3,$4,$5,$6,'dispatching',$7,$8,$9,$10,$11,$11)
                ON CONFLICT (idempotency_key) WHERE idempotency_key IS NOT NULL DO NOTHING
                RETURNING id
                """,
                new_id, organization_id, lead_id, kind, template_key, title,
                created_by, payload_json, recipient_json, idempotency_key, now_iso,
            )
            if inserted is not None:
                # Fresh row is atomically claimed in 'dispatching' state before
                # any provider I/O; concurrent identical requests cannot also
                # claim it and will short-circuit/conflict instead of sending.
                return str(inserted["id"]), None, None
            existing = await conn.fetchrow(
                "SELECT id, status, documenso_document_id FROM documents WHERE idempotency_key = $1",
                idempotency_key,
            )
            if existing is not None and existing.get("status") == "queued":
                # Legacy ambiguous queued row: never blindly re-dispatch.
                await conn.execute(
                    "UPDATE documents SET status = 'dispatch_uncertain', updated_at = $2 WHERE id = $1 AND status = 'queued'",
                    existing["id"], now_iso,
                )
                await conn.execute(
                    """
                    INSERT INTO document_events (id, document_id, event_type, actor, meta_json, created_at)
                    VALUES ($1,$2,'dispatch_uncertain',$3,$4,$5) ON CONFLICT (id) DO NOTHING
                    """,
                    str(uuid.uuid4()), existing["id"], created_by,
                    _json.dumps({"reason": "legacy_queued_reservation_reused"}),
                    now_iso,
                )
                return str(existing["id"]), "dispatch_uncertain", existing.get("documenso_document_id")
        if existing is None:
            return new_id, None, None
        return (
            str(existing["id"]),
            existing.get("status"),
            existing.get("documenso_document_id"),
        )

    async def _record_dispatch_success(
        self,
        *,
        doc_id: str,
        final_status: str,
        event_type: str,
        provider_document_id: Optional[str],
        actor: Optional[str],
        provider_metadata: dict,
        now_iso: str,
    ) -> None:
        """Persist a confirmed provider result regardless of subsequent
        employee authorization/ownership changes (dispatch-result
        reconciliation is independent from lead progression)."""
        async with transaction(self.db) as conn:
            await conn.execute(
                """
                UPDATE documents
                SET status = $2,
                    documenso_document_id = COALESCE($3, documenso_document_id),
                    updated_at = $4
                WHERE id = $1 AND status = 'dispatching'
                """,
                doc_id, final_status, provider_document_id, now_iso,
            )
            await conn.execute(
                """
                INSERT INTO document_events (id, document_id, event_type, actor, meta_json, created_at)
                VALUES ($1,$2,$3,$4,$5,$6) ON CONFLICT (id) DO NOTHING
                """,
                str(uuid.uuid4()), doc_id, event_type, actor,
                _json.dumps(provider_metadata, sort_keys=True, default=str), now_iso,
            )

    async def _record_dispatch_failure(
        self,
        *,
        doc_id: str,
        actor: Optional[str],
        error_detail: str,
        uncertain: bool = False,
        now_iso: Optional[str] = None,
    ) -> None:
        status = "dispatch_uncertain" if uncertain else "dispatch_failed"
        ts = now_iso or datetime.now(timezone.utc).isoformat()
        try:
            async with transaction(self.db) as conn:
                await conn.execute(
                    "UPDATE documents SET status = $2, updated_at = $3 WHERE id = $1 AND status = 'dispatching'",
                    doc_id, status, ts,
                )
                await conn.execute(
                    """
                    INSERT INTO document_events (id, document_id, event_type, actor, meta_json, created_at)
                    VALUES ($1,$2,$3,$4,$5,$6) ON CONFLICT (id) DO NOTHING
                    """,
                    str(uuid.uuid4()), doc_id, status, actor,
                    _json.dumps({"error": str(error_detail)[:1000]}), ts,
                )
        except Exception:
            logger.exception("Failed to persist dispatch failure state for document %s", doc_id)

    async def _progress_lead_after_dispatch(
        self,
        *,
        lead_id: Optional[str],
        lead_data: dict,
        organization_id: Optional[str],
        operator_id: Optional[str],
        operator_username: Optional[str],
        action: str,
        dialer_source: Optional[str],
        doc_id: str,
        provider_document_id: Optional[str],
        purchase_price: float,
        now_iso: str,
    ) -> bool:
        """Authorization-dependent pipeline progression, separate from durable
        dispatch reconciliation. If authorization/identity changed after the
        provider accepted the dispatch, record the reconciliation skip and do
        not mutate the lead."""
        if not lead_id:
            return False
        try:
            async with transaction(self.db) as conn:
                lead_lock = await conn.fetchrow(
                    "SELECT kanban_stage, address FROM leads WHERE id = $1 AND deleted_at IS NULL FOR UPDATE",
                    lead_id,
                )
                if lead_lock is None:
                    await conn.execute(
                        """
                        INSERT INTO document_events (id, document_id, event_type, actor, meta_json, created_at)
                        VALUES ($1,$2,'dispatch_reconciled','system:dispatch_reconciliation',$3,$4)
                        ON CONFLICT (id) DO NOTHING
                        """,
                        str(uuid.uuid4()), doc_id,
                        _json.dumps({"lead_progressed": False, "reason": "lead_unavailable"}),
                        now_iso,
                    )
                    return False
                try:
                    await self._authorize_dispatch_now(
                        operator_ref=operator_id or operator_username,
                        organization_id=organization_id,
                        action=action,
                        lead_id=lead_id,
                        agent_id=lead_data.get("agent_id"),
                        dialer_source=dialer_source,
                        expected_address=lead_data.get("address"),
                        executor=conn,
                    )
                except OfferError as exc:
                    await conn.execute(
                        """
                        INSERT INTO document_events (id, document_id, event_type, actor, meta_json, created_at)
                        VALUES ($1,$2,'dispatch_reconciled','system:dispatch_reconciliation',$3,$4)
                        ON CONFLICT (id) DO NOTHING
                        """,
                        str(uuid.uuid4()), doc_id,
                        _json.dumps({
                            "lead_progressed": False,
                            "reason": "authorization_or_identity_changed_after_provider",
                            "detail": exc.detail,
                            "status_code": exc.status_code,
                        }),
                        now_iso,
                    )
                    return False

                current_stage = lead_lock["kanban_stage"]
                if action == "draft":
                    if current_stage in DRAFT_SENT_ADVANCEABLE_STAGES:
                        await conn.execute(
                            """
                            UPDATE leads
                            SET kanban_stage = 'Draft Sent', draft_sent_at = $1, updated_at = $1
                            WHERE id = $2 AND deleted_at IS NULL
                            """,
                            now_iso, lead_id,
                        )
                        await conn.execute(
                            """
                            INSERT INTO lead_stage_history (id, lead_id, from_stage, to_stage, operator_id, changed_at)
                            VALUES ($1, $2, $3, 'Draft Sent', $4, $5)
                            """,
                            str(uuid.uuid4()), lead_id, current_stage,
                            operator_username or operator_id, now_iso,
                        )
                        if operator_id:
                            await record_contribution(
                                conn,
                                organization_id=organization_id,
                                entity_type="lead",
                                entity_id=lead_id,
                                lead_id=lead_id,
                                operator_id=operator_id,
                                contribution_type="draft_sent",
                                source_type="document",
                                source_id=doc_id,
                                occurred_at=now_iso,
                                attribution_basis="recorded",
                                metadata={"source": "draft_offer"},
                            )
                    else:
                        await conn.execute(
                            """
                            UPDATE leads SET draft_sent_at = $1, updated_at = $1
                            WHERE id = $2 AND deleted_at IS NULL
                            """,
                            now_iso, lead_id,
                        )
                    return True

                # Official envelope: forward-only stage progression.
                advance_to_offer = bool(
                    current_stage in STAGE_ORDER
                    and STAGE_ORDER.index(current_stage) <= STAGE_ORDER.index("Offer Submitted")
                )
                if advance_to_offer:
                    await conn.execute(
                        """
                        UPDATE leads
                        SET kanban_stage = 'Offer Submitted',
                            updated_at = $1,
                            documenso_document_id = $2,
                            offer_price = $3,
                            offer_sent_at = $1,
                            offer_submitted_at = COALESCE(offer_submitted_at, $1)
                        WHERE id = $4 AND deleted_at IS NULL
                        """,
                        now_iso, provider_document_id, int(round(purchase_price * 100)), lead_id,
                    )
                    if current_stage != "Offer Submitted":
                        await conn.execute(
                            """
                            INSERT INTO lead_stage_history (id, lead_id, from_stage, to_stage, operator_id, changed_at)
                            VALUES ($1, $2, $3, 'Offer Submitted', $4, $5)
                            """,
                            str(uuid.uuid4()), lead_id, current_stage, operator_id, now_iso,
                        )
                else:
                    await conn.execute(
                        """
                        UPDATE leads
                        SET updated_at = $1,
                            documenso_document_id = $2,
                            offer_price = $3,
                            offer_sent_at = $1,
                            offer_submitted_at = COALESCE(offer_submitted_at, $1)
                        WHERE id = $4 AND deleted_at IS NULL
                        """,
                        now_iso, provider_document_id, int(round(purchase_price * 100)), lead_id,
                    )
                return True
        except OfferError:
            return False

    async def send_draft_offer(
        self,
        req: DraftOfferRequest,
        organization_id: Optional[str] = None,
        operator_id: Optional[str] = None,
        operator_username: Optional[str] = None,
    ) -> dict:
        """
        Review-and-Trigger draft path: compile the Jinja HTML, render a flat PDF
        in RAM via WeasyPrint, and email it as a Resend attachment. This path
        never calls Documenso, never extracts placeholder positions, and never
        writes `documenso_document_id`.

        The recipient is the listing agent when one exists and the seller
        otherwise — an off-market lead has no agent, and the draft is still the
        normal first step before an official envelope. A successful send also
        advances the lead to 'Draft Sent' (forward-only) and writes the funnel
        audit row, exactly like the Marketing send path; before this, the
        lead-detail draft stamped `draft_sent_at` without moving the stage, so
        those drafts were invisible to Stage-to-Stage conversion.
        """
        lead_id, lead_data, contract_type = await self.resolve_lead_and_parties(
            req.prospect_or_lead_id, req.dialer_source, req.seller_email,
            organization_id=organization_id,
            property_address=req.property_address,
            operator_ref=operator_id or operator_username,
            offer_action="draft",
        )

        # Recipient precedence: explicit agent → explicit seller → the record's
        # agent email → the record's owner email. Manual entry has no record, so
        # the operator must supply one of the two addresses.
        is_agent_recipient = bool((req.agent_email or "").strip())
        recipient_email = (
            (req.agent_email or "").strip()
            or (req.seller_email or "").strip()
            or (lead_data.get("agent_email") or "").strip()
            or (lead_data.get("owner_email") or "").strip()
        )
        if not recipient_email:
            raise OfferError(
                status_code=422,
                detail=(
                    "A recipient email is required to email the draft: provide "
                    "the listing agent's email, or the seller's email for an "
                    "off-market lead."
                ),
            )
        if is_synthetic_placeholder_email(recipient_email):
            raise OfferError(
                status_code=422,
                detail=(
                    "The recipient address is a generated placeholder and cannot "
                    "receive email. Add the agent's real email address first."
                ),
            )

        # Draft render: token-free by construction (P4). require_agent_signature is
        # forced False regardless of any UI state — the draft never carries an r3.
        # The shared helper owns the render + WeasyPrint pass (worker thread).
        earnest_money, closing_days, due_diligence_days = await self._resolve_contract_economics(
            req, contract_type, organization_id
        )

        # Transactional contract draft: enforce hard do-not-contact /
        # suppression restrictions but preserve legitimate transactional
        # workflows (marketing email unsubscribes do not block contract drafts).
        from communications.eligibility import (
            CHANNEL_EMAIL,
            PURPOSE_TRANSACTIONAL,
            CommunicationEligibilityService,
        )

        decision = await CommunicationEligibilityService(self.db).evaluate(
            channel=CHANNEL_EMAIL,
            purpose=PURPOSE_TRANSACTIONAL,
            organization_id=organization_id,
            entity_type="prospect" if lead_id else None,
            entity_id=lead_id,
            email=recipient_email,
            entity=lead_data if lead_id else None,
        )
        if not decision.eligible:
            raise OfferError(status_code=403, detail=decision.detail)

        # Persist-before-send: reserve the documents row (idempotency key) BEFORE
        # rendering/emailing, so a retry with identical inputs cannot send a
        # second draft email. A row already dispatched short-circuits.
        template_key = self._resolve_template_key(req, contract_type)
        payload_json = _json.dumps(
            _canonical_offer_payload(
                req,
                kind="draft",
                # Drafts never carry the agent acknowledgement; the forced
                # False is part of the document identity.
                effective_agent_signature=False,
                earnest_money=earnest_money,
                closing_days=closing_days,
                due_diligence_days=due_diligence_days,
            ),
            sort_keys=True,
        )
        recipient_json = _json.dumps({
            "to_email": recipient_email,
            "agent_name": req.agent_name,
            "seller_email": req.seller_email,
            "recipient_kind": "agent" if is_agent_recipient else "seller",
        })
        title = f"Draft — {lead_data.get('address') or lead_id or 'Manual Document'} (${req.purchase_price:,.0f})"
        idempotency_key = _dispatch_idempotency_key(lead_id, template_key, payload_json)

        await self._authorize_dispatch_now(
            operator_ref=operator_id or operator_username,
            organization_id=organization_id,
            action="draft",
            lead_id=lead_id,
            agent_id=lead_data.get("agent_id"),
            dialer_source=req.dialer_source,
            expected_address=lead_data.get("address") if lead_id else None,
        )

        doc_id, existing_status, _existing_envelope = await self._reserve_document_dispatch(
            organization_id=organization_id,
            lead_id=lead_id,
            kind="draft",
            template_key=template_key,
            title=title,
            created_by=None,
            payload_json=payload_json,
            recipient_json=recipient_json,
            idempotency_key=idempotency_key,
        )
        if existing_status in ("draft_sent", "sent", "viewed", "completed", "declined", "expired", "voided"):
            # This exact draft was already emailed: reuse the stored dispatch,
            # never send a duplicate.
            return {
                "status": "success",
                "lead_id": lead_id,
                "draft_sent_to": recipient_email,
                "mock": False,
                "contract_type": contract_type,
            }
        if existing_status is not None:
            raise OfferError(
                status_code=409,
                detail=(
                    "A dispatch for these exact draft inputs is already in progress "
                    "or its outcome is uncertain. Reconcile the existing document before retrying."
                ),
            )

        pdf_bytes = await self._render_offer_pdf(
            lead_id=lead_id,
            lead_data=lead_data,
            contract_type=contract_type,
            req=req,
            is_draft=True,
            effective_agent_signature=False,
            earnest_money=earnest_money,
            closing_days=closing_days,
            due_diligence_days=due_diligence_days,
            custom_html=req.custom_html,
        )

        # Final live authorization check at the point of provider dispatch —
        # ownership/permission may have changed during render/reservation.
        await self._authorize_dispatch_now(
            operator_ref=operator_id or operator_username,
            organization_id=organization_id,
            action="draft",
            lead_id=lead_id,
            agent_id=lead_data.get("agent_id"),
            dialer_source=req.dialer_source,
            expected_address=lead_data.get("address") if lead_id else None,
        )

        # Dispatch the raw PDF as a Resend email attachment.
        now = datetime.now(timezone.utc)
        address = lead_data.get('address') or 'the subject property'
        address_slug = re.sub(r"[^A-Za-z0-9_-]+", "_", address).strip("_")[:60] or "Property"
        filename = f"Draft_Purchase_Agreement_{address_slug}_{now.strftime('%Y%m%d')}.pdf"
        if is_agent_recipient:
            recipient_display = (
                req.agent_name or lead_data.get('agent_name') or "Listing Agent"
            )
        else:
            recipient_display = (
                req.seller_name or lead_data.get('owner_name') or "there"
            )

        subject = f"DRAFT for Review: Purchase Agreement — {address} (${req.purchase_price:,.0f})"
        html_body = f"""
            <p>Hi {escape(recipient_display)},</p>
            <p>Attached is a <b>DRAFT</b> Purchase and Sale Agreement for
            <b>{escape(address)}</b> at an offer price of
            <b>${req.purchase_price:,.0f}</b>.</p>
            <p><b>This draft is for your review only and is not for signature.</b>
            Please reply to this email with any corrections or questions. Once the
            terms are confirmed, we will dispatch the official e-signature envelope
            to all parties via Documenso.</p>
            <p>— Driven By Assets Acquisitions</p>
        """

        try:
            email_res = await self.resend_svc.send_draft_pdf(
                to_email=recipient_email,
                subject=subject,
                html_body=html_body,
                pdf_bytes=pdf_bytes,
                filename=filename,
            )
        except Exception as e:
            await self._record_dispatch_failure(
                doc_id=doc_id,
                actor=operator_id or operator_username,
                error_detail=str(e),
                now_iso=now.isoformat(),
            )
            # 502-style surface: the upstream email provider failed. No Documenso
            # side effects exist on this path by construction.
            raise OfferError(status_code=502, detail=str(e))

        # Factual dispatch reconciliation is independent from authorization:
        # once the provider accepted the email, persist that success regardless
        # of subsequent permission/ownership changes so retries cannot duplicate.
        now_iso = now.isoformat()
        provider_message_id = email_res.get("id") or email_res.get("message_id")
        await self._record_dispatch_success(
            doc_id=doc_id,
            final_status="draft_sent",
            event_type="draft_sent",
            provider_document_id=None,
            actor=operator_id or operator_username,
            provider_metadata={
                "provider": "resend",
                "message_id": provider_message_id,
                "provider_status": email_res.get("status"),
                "mock": bool(email_res.get("mock")),
                "recipient": recipient_email,
            },
            now_iso=now_iso,
        )
        lead_progressed = await self._progress_lead_after_dispatch(
            lead_id=lead_id,
            lead_data=lead_data,
            organization_id=organization_id,
            operator_id=operator_id,
            operator_username=operator_username,
            action="draft",
            dialer_source=req.dialer_source,
            doc_id=doc_id,
            provider_document_id=None,
            purchase_price=req.purchase_price,
            now_iso=now_iso,
        )

        return {
            "status": "success",
            "lead_id": lead_id,
            "draft_sent_to": recipient_email,
            "message_id": provider_message_id,
            "lead_progressed": lead_progressed,
            # True when the server has no Resend API key configured — the "send"
            # was log-only and no real email left the building. The UI must say so.
            "mock": bool(email_res.get("mock")),
            "contract_type": contract_type
        }

    async def send_offer(self, req: SendOfferRequest, organization_id: Optional[str] = None, operator_id: Optional[str] = None) -> dict:
        """
        Official signature path: render the token-bearing contract, extract
        placeholder positions, and dispatch the Documenso envelope with a dynamic
        recipient array (Buyer r1 + Seller r2, plus Agent r3 iff
        require_agent_signature). The model validator has already guaranteed agent
        identity is present when the flag is set.

        A dispatched envelope IS the offer submission — the lead moves straight
        to 'Offer Submitted' (the intermediate 'Offer Generated' stage was
        removed in migration 010), stamping offer_submitted_at on first send
        and writing the funnel audit trail.
        """
        now_iso = datetime.now(timezone.utc).isoformat()

        lead_id, lead_data, contract_type = await self.resolve_lead_and_parties(
            req.prospect_or_lead_id, req.dialer_source, req.seller_email,
            organization_id=organization_id,
            property_address=req.property_address,
            operator_ref=operator_id,
            offer_action="official",
        )

        # Official render: tokens present; the r3 acknowledgement block renders iff
        # require_agent_signature is true (P1 — the flag passes through verbatim).
        # Exception: the novation agreement has no agent acknowledgement (r3)
        # block, so an agent signature is structurally impossible on that
        # contract — the flag is forced off before rendering and dispatch so the
        # recipient array stays Buyer+Seller and field binding never looks for
        # r3 tokens that the template cannot emit.
        effective_agent_signature = req.require_agent_signature and not req.novation_deal

        if is_synthetic_placeholder_email(req.seller_email) or (
            req.agent_email and is_synthetic_placeholder_email(req.agent_email)
        ):
            raise OfferError(
                status_code=422,
                detail=(
                    "Generated placeholder email addresses cannot receive "
                    "contract envelopes. Use a real email address."
                ),
            )

        earnest_money, closing_days, due_diligence_days = await self._resolve_contract_economics(
            req, contract_type, organization_id
        )

        # Persist-before-send: reserve the envelope row (idempotency key) BEFORE
        # rendering/dispatching, so a retry with identical inputs cannot mint a
        # second legally binding envelope. A row already dispatched short-circuits.
        template_key = self._resolve_template_key(req, contract_type)
        title = f"Offer — {lead_data.get('address') or lead_id or 'Manual Document'} (${req.purchase_price:,.0f})"
        payload_json = _json.dumps(
            _canonical_offer_payload(
                req,
                kind="envelope",
                effective_agent_signature=effective_agent_signature,
                earnest_money=earnest_money,
                closing_days=closing_days,
                due_diligence_days=due_diligence_days,
            ),
            sort_keys=True,
        )
        recipient_json = _json.dumps({
            "seller_name": req.seller_name, "seller_email": req.seller_email,
            "agent_name": req.agent_name if effective_agent_signature else None,
            "agent_email": req.agent_email if effective_agent_signature else None,
        })
        idempotency_key = _dispatch_idempotency_key(lead_id, template_key, payload_json)

        # Revalidate live authorization before reserving a dispatch record or
        # mutating any linked lead/document state.
        try:
            await self._authorize_dispatch_now(
                operator_ref=operator_id or operator_username,
                organization_id=organization_id,
                action="draft",
                lead_id=lead_id,
                agent_id=lead_data.get("agent_id"),
                dialer_source=req.dialer_source,
                expected_address=lead_data.get("address") if lead_id else None,
            )
        except OfferError as exc:
            await self._record_dispatch_failure(
                doc_id=doc_id,
                actor=operator_id or operator_username,
                error_detail=exc.detail,
                now_iso=now.isoformat(),
            )
            raise

        doc_id, existing_status, existing_envelope = await self._reserve_document_dispatch(
            organization_id=organization_id,
            lead_id=lead_id,
            kind="envelope",
            template_key=template_key,
            title=title,
            created_by=operator_id,
            payload_json=payload_json,
            recipient_json=recipient_json,
            idempotency_key=idempotency_key,
        )
        if existing_status in ("sent", "draft_sent", "viewed", "completed", "declined", "expired", "voided"):
            # This exact offer was already dispatched: reuse the stored envelope,
            # never create a second one.
            return {
                "status": "success",
                "lead_id": lead_id,
                "document_id": existing_envelope or "",
                "mock": False,
                "contract_type": contract_type,
            }
        if existing_status is not None:
            raise OfferError(
                status_code=409,
                detail=(
                    "A dispatch for these exact offer inputs is already in progress "
                    "or its outcome is uncertain. Reconcile the existing document before retrying."
                ),
            )

        pdf_bytes = await self._render_offer_pdf(
            lead_id=lead_id,
            lead_data=lead_data,
            contract_type=contract_type,
            req=req,
            is_draft=False,
            effective_agent_signature=effective_agent_signature,
            earnest_money=earnest_money,
            closing_days=closing_days,
            due_diligence_days=due_diligence_days,
            custom_html=req.custom_html,
        )

        # Locate the placeholder tokens in the rendered PDF so Documenso fields
        # are placed exactly over them (the tokens are hidden in the document but
        # remain extractable from the PDF text layer).
        # PyMuPDF text extraction is CPU-bound — run it in a worker thread.
        placeholder_positions = await asyncio.to_thread(
            self.generator.extract_placeholder_positions, pdf_bytes
        )

        # Revalidate live authorization immediately before provider dispatch.
        try:
            await self._authorize_dispatch_now(
                operator_ref=operator_id,
                organization_id=organization_id,
                action="official",
                lead_id=lead_id,
                agent_id=lead_data.get("agent_id"),
                dialer_source=req.dialer_source,
                expected_address=lead_data.get("address") if lead_id else None,
            )
        except OfferError as exc:
            await self._record_dispatch_failure(
                doc_id=doc_id,
                actor=operator_id,
                error_detail=exc.detail,
                now_iso=now_iso,
            )
            raise

        # Map the separated party variables explicitly — no overloaded recipient_*.
        # Agent data reaches Documenso only when the flag is set.
        try:
            documenso_res = await self.documenso_svc.send_contract_for_signature(
                pdf_bytes=pdf_bytes,
                lead_id=lead_id or "",
                seller_name=req.seller_name,
                seller_email=req.seller_email,
                agent_name=req.agent_name if effective_agent_signature else None,
                agent_email=req.agent_email if effective_agent_signature else None,
                require_agent_signature=effective_agent_signature,
                placeholder_positions=placeholder_positions
            )
        except Exception as e:
            await self._record_dispatch_failure(
                doc_id=doc_id,
                actor=operator_id,
                error_detail=str(e),
                now_iso=now_iso,
            )
            raise OfferError(status_code=502, detail=str(e))

        document_id = documenso_res["document_id"]

        # Factual dispatch reconciliation: once Documenso accepted the envelope,
        # persist that result and provider metadata regardless of subsequent
        # permission/ownership/training/address changes so retries short-circuit
        # and cannot duplicate the signature envelope.
        await self._record_dispatch_success(
            doc_id=doc_id,
            final_status="sent",
            event_type="sent",
            provider_document_id=document_id,
            actor=operator_id,
            provider_metadata={
                "provider": "documenso",
                "provider_document_id": document_id,
                "provider_status": documenso_res.get("status"),
                "mock": bool(documenso_res.get("mock")),
            },
            now_iso=now_iso,
        )
        # Authorization-dependent lead progression is separate. Changes during
        # provider processing skip progression rather than rolling back the
        # recorded dispatch or advancing the wrong opportunity.
        lead_progressed = await self._progress_lead_after_dispatch(
            lead_id=lead_id,
            lead_data=lead_data,
            organization_id=organization_id,
            operator_id=operator_id,
            operator_username=None,
            action="official",
            dialer_source=req.dialer_source,
            doc_id=doc_id,
            provider_document_id=document_id,
            purchase_price=req.purchase_price,
            now_iso=now_iso,
        )

        return {
            "status": "success",
            "lead_id": lead_id,
            "document_id": document_id,
            "lead_progressed": lead_progressed,
            # True when the server has no real Documenso API key — the envelope was
            # log-only and no real signature request email was dispatched.
            "mock": bool(documenso_res.get("mock")),
            "contract_type": contract_type
        }

    async def archive_completed_document(self, documenso_document_id: str) -> None:
        """
        Archive a signed contract into R2 under the tenant-aware key
        `organizations/{org_id}/leads/{lead_id}/contracts/signed_purchase_agreement_{deal_type}.pdf`
        and record it on `documents.pdf_storage_key`.

        Called from the completion webhook (and reusable by a reconciliation
        script for pre-existing completed rows). Idempotent: rows that already
        carry a pdf_storage_key are skipped, and the UPDATE is guarded on
        `pdf_storage_key IS NULL` so concurrent webhook retries cannot double
        upload. Failures are logged and swallowed per row — the webhook must
        still ACK 200 so Documenso stops retrying; a later pass retries.

        org/lead resolution: the document row's organization_id wins, then the
        lead's, then DEFAULT_ORG_ID (legacy/NULL-org rows); deal_type derives
        from template_key via TEMPLATE_KEY_TO_DEAL_TYPE (documents/schemas.py).
        """
        rows = await self.db.fetch(
            "SELECT * FROM documents WHERE documenso_document_id = $1 AND deleted_at IS NULL",
            documenso_document_id,
        )
        if not rows:
            logger.warning(
                "Archive skipped: no documents row for Documenso document %s", documenso_document_id
            )
            return

        for raw_row in rows:
            row = dict(raw_row)
            if row.get("pdf_storage_key"):
                continue
            try:
                await self._archive_document_row(row)
            except Exception as exc:
                logger.error("Failed to archive signed document %s: %s", row.get("id"), exc)

    async def _archive_document_row(self, row: dict) -> None:
        """Upload one document's signed PDF and stamp pdf_storage_key."""
        org_id = row.get("organization_id")
        if not org_id and row.get("lead_id"):
            lead_row = await self.db.fetchrow(
                "SELECT organization_id FROM leads WHERE id = $1", row["lead_id"]
            )
            if lead_row:
                org_id = lead_row["organization_id"]
        org_id = org_id or DEFAULT_ORG_ID

        lead_id = row.get("lead_id")
        if not lead_id:
            logger.warning("Archive skipped for document %s: no lead_id to build the key.", row.get("id"))
            return

        deal_type = TEMPLATE_KEY_TO_DEAL_TYPE.get(row.get("template_key") or "", "dts")
        key = (
            f"organizations/{org_id}/leads/{lead_id}/contracts/"
            f"signed_purchase_agreement_{deal_type}.pdf"
        )

        # Download the actual PDF binary bytes from Documenso
        pdf_bytes = await self.documenso_svc.download_completed_pdf(row["documenso_document_id"])
        
        # Store the raw PDF binary directly in R2 with the correct content type
        await self.storage.put_object(key, pdf_bytes, content_type="application/pdf")

        now_iso = datetime.now(timezone.utc).isoformat()
        await self.db.execute(
            "UPDATE documents SET pdf_storage_key = $1, updated_at = $2 WHERE id = $3 AND pdf_storage_key IS NULL",
            key, now_iso, row["id"],
        )
        await self.db.execute(
            "INSERT INTO document_events (id, document_id, event_type, actor, meta_json, created_at) VALUES ($1,$2,$3,$4,$5,$6) ON CONFLICT (id) DO NOTHING",
            str(uuid.uuid4()), row["id"], "completed", "system:archive",
            _json.dumps({"storage_key": key}), now_iso,
        )
        
    async def _emit_notification(
        self,
        *,
        event_type: str,
        organization_id: Optional[str],
        title: str,
        body: str,
        entity_type: Optional[str] = None,
        entity_id: Optional[str] = None,
        link: Optional[str] = None,
    ) -> None:
        """
        Best-effort in-app notification emit for webhook-driven events.
        NotificationService.emit never raises, so a notification failure can
        never break the webhook ACK (mirrors the archive / buyer-blast
        best-effort pattern above).
        """
        try:
            from notifications.service import NotificationService

            await NotificationService(self.db).emit(
                event_type=event_type,
                organization_id=organization_id,
                title=title,
                body=body,
                entity_type=entity_type,
                entity_id=entity_id,
                link=link,
            )
        except Exception:
            logger.exception(
                "Notification emit failed for %s (best-effort)", event_type
            )

    async def _emit_document_status_notification(
        self,
        *,
        event_type: str,
        title: str,
        body_template: str,
        documenso_document_id: str,
    ) -> None:
        """
        Resolve a document's org / lead / address and emit a best-effort
        notification tied to that document (declined / expired / viewed).
        No matching document row -> no notification. Idempotent via the
        per-recipient dedupe key in notifications.service.
        """
        try:
            row = await self.db.fetchrow(
                """
                SELECT d.lead_id, d.organization_id, l.address
                FROM documents d
                LEFT JOIN leads l ON l.id = d.lead_id
                WHERE d.documenso_document_id = $1 AND d.deleted_at IS NULL
                LIMIT 1
                """,
                documenso_document_id,
            )
            if not row:
                return
            await self._emit_notification(
                event_type=event_type,
                organization_id=row["organization_id"],
                title=title,
                body=body_template.format(address=row["address"] or "the property"),
                entity_type="document",
                entity_id=documenso_document_id,
                link="/documents",
            )
        except Exception:
            logger.exception(
                "Document notification emit failed for %s (best-effort)", event_type
            )

    async def handle_webhook(
        self, body: dict, background_tasks: Optional[BackgroundTasks] = None
    ) -> None:
        """
        Process a Documenso webhook payload (such as document completion)
        and update the lead's kanban stage to 'Under Contract'.
        Also mirrors status into the documents audit trail when a matching
        envelope row exists (idempotent for pre-library documents).

        Buyer distribution is no longer automatic: completion queues a blast
        that stays awaiting admin approval, so `background_tasks` is accepted
        for route compatibility and carries no send task.
        """
        # Extract event type and data payload structure from Documenso webhook
        event_type = body.get("event") or body.get("type", "")
        payload = body.get("data") or body.get("payload") or body
        event_lower = str(event_type).lower()
        status_lower = str(payload.get("status") or "").lower()

        # ── Generic document status mirror (Phase 1 audit trail) ──────────
        _doc_id_guess = payload.get("id") or payload.get("documentId") or payload.get("document_id")
        if _doc_id_guess:
            try:
                _webhook_meta = _json.dumps({"event": event_type, "status": payload.get("status")})
                if "completed" in event_lower or status_lower == "completed":
                    await self.db.execute(
                        "UPDATE documents SET status='completed', completed_at=COALESCE(completed_at,$2), updated_at=$2 WHERE documenso_document_id=$1 AND deleted_at IS NULL",
                        str(_doc_id_guess), datetime.now(timezone.utc).isoformat(),
                    )
                    rows = await self.db.fetch("SELECT id FROM documents WHERE documenso_document_id=$1 AND deleted_at IS NULL", str(_doc_id_guess))
                    for _row in rows:
                        try:
                            await self.db.execute(
                                "INSERT INTO document_events (id, document_id, event_type, actor, meta_json, created_at) VALUES ($1,$2,$3,$4,$5,$6) ON CONFLICT (id) DO NOTHING",
                                str(uuid.uuid4()), str(_row["id"]), "completed", "system:documenso-webhook", _webhook_meta, datetime.now(timezone.utc).isoformat(),
                            )
                        except Exception:
                            logger.exception(
                                "document_events 'completed' audit write failed for document %s",
                                _row["id"],
                            )
                elif "declined" in event_lower or "rejected" in event_lower or status_lower in ("declined", "rejected"):
                    await self.db.execute(
                        "UPDATE documents SET status='declined', updated_at=$2 WHERE documenso_document_id=$1 AND deleted_at IS NULL",
                        str(_doc_id_guess), datetime.now(timezone.utc).isoformat(),
                    )
                    rows = await self.db.fetch("SELECT id FROM documents WHERE documenso_document_id=$1 AND deleted_at IS NULL", str(_doc_id_guess))
                    for _row in rows:
                        try:
                            await self.db.execute(
                                "INSERT INTO document_events (id, document_id, event_type, actor, meta_json, created_at) VALUES ($1,$2,$3,$4,$5,$6) ON CONFLICT (id) DO NOTHING",
                                str(uuid.uuid4()), str(_row["id"]), "declined", "system:documenso-webhook", _webhook_meta, datetime.now(timezone.utc).isoformat(),
                            )
                        except Exception:
                            logger.exception(
                                "document_events 'declined' audit write failed for document %s",
                                _row["id"],
                            )
                    # In-app notification (best-effort): a seller declined.
                    await self._emit_document_status_notification(
                        event_type="contract.declined",
                        title="Contract declined",
                        body_template="A seller declined the purchase agreement for {address}.",
                        documenso_document_id=str(_doc_id_guess),
                    )
                elif "expired" in event_lower or status_lower == "expired":
                    await self.db.execute(
                        "UPDATE documents SET status='expired', updated_at=$2 WHERE documenso_document_id=$1 AND deleted_at IS NULL",
                        str(_doc_id_guess), datetime.now(timezone.utc).isoformat(),
                    )
                    rows = await self.db.fetch("SELECT id FROM documents WHERE documenso_document_id=$1 AND deleted_at IS NULL", str(_doc_id_guess))
                    for _row in rows:
                        try:
                            await self.db.execute(
                                "INSERT INTO document_events (id, document_id, event_type, actor, meta_json, created_at) VALUES ($1,$2,$3,$4,$5,$6) ON CONFLICT (id) DO NOTHING",
                                str(uuid.uuid4()), str(_row["id"]), "expired", "system:documenso-webhook", _webhook_meta, datetime.now(timezone.utc).isoformat(),
                            )
                        except Exception:
                            logger.exception(
                                "document_events 'expired' audit write failed for document %s",
                                _row["id"],
                            )
                    # In-app notification (best-effort): envelope expired.
                    await self._emit_document_status_notification(
                        event_type="contract.expired",
                        title="Contract expired",
                        body_template="The signature envelope for {address} expired without completion.",
                        documenso_document_id=str(_doc_id_guess),
                    )
                elif "viewed" in event_lower or "opened" in event_lower or status_lower in ("viewed", "opened"):
                    viewed_result = await self.db.execute(
                        "UPDATE documents SET status='viewed', viewed_at=COALESCE(viewed_at,$2), updated_at=$2 WHERE documenso_document_id=$1 AND deleted_at IS NULL AND status='sent'",
                        str(_doc_id_guess), datetime.now(timezone.utc).isoformat(),
                    )
                    rows = await self.db.fetch("SELECT id FROM documents WHERE documenso_document_id=$1 AND deleted_at IS NULL", str(_doc_id_guess))
                    for _row in rows:
                        try:
                            await self.db.execute(
                                "INSERT INTO document_events (id, document_id, event_type, actor, meta_json, created_at) VALUES ($1,$2,$3,$4,$5,$6) ON CONFLICT (id) DO NOTHING",
                                str(uuid.uuid4()), str(_row["id"]), "viewed", "system:documenso-webhook", _webhook_meta, datetime.now(timezone.utc).isoformat(),
                            )
                        except Exception:
                            logger.exception(
                                "document_events 'viewed' audit write failed for document %s",
                                _row["id"],
                            )
                    # In-app notification only on the actual sent->viewed
                    # transition (webhook retries find status != 'sent' and
                    # skip, mirroring the ratchet semantics elsewhere).
                    if int(str(viewed_result).split()[-1]) > 0:
                        await self._emit_document_status_notification(
                            event_type="document.viewed",
                            title="Envelope viewed",
                            body_template="The signature envelope for {address} was opened by the recipient.",
                            documenso_document_id=str(_doc_id_guess),
                        )
            except Exception:
                pass

        # Phase 5D.4: assignment agreement provider completion. Handled
        # independently from acquisition-contract lead progression so repeated
        # or stale signature notifications cannot duplicate milestones/credit.
        _assignment_doc_guess = payload.get("id") or payload.get("documentId") or payload.get("document_id")
        if _assignment_doc_guess and (
            "completed" in event_lower or status_lower == "completed" or payload.get("status") == "COMPLETED"
        ):
            try:
                from deal_workflow.assignment_service import AssignmentDispositionService
                await AssignmentDispositionService(self.db).handle_provider_completion(
                    str(_assignment_doc_guess),
                    completed_at=datetime.now(timezone.utc).isoformat(),
                    provider_payload=payload if isinstance(payload, dict) else None,
                )
            except Exception:
                logger.exception(
                    "Assignment agreement completion reconciliation failed for document %s",
                    _assignment_doc_guess,
                )

        # Intercept document completion events (existing funnel promotion)
        if "completed" in str(event_type).lower() or payload.get("status") == "COMPLETED":
            doc_id = str(payload.get("id") or payload.get("documentId")) # <-- ADD str() HERE

            if doc_id and doc_id != "None":
                now_iso = datetime.now(timezone.utc).isoformat()

                # Capture the current stage before transition for the audit trail
                lead_row = await self.db.fetchrow(
                    "SELECT id, kanban_stage, organization_id, address FROM leads WHERE documenso_document_id = $1",
                    doc_id
                )

                # Compare-and-swap the transition: exactly one delivery wins. A
                # concurrent delivery or a webhook retry finds the stage already
                # 'Under Contract' (or loses the row race) and claims nothing, so
                # the audit row, buyer blast, and notification fire exactly once.
                claimed = False
                if lead_row:
                    observed = lead_row["kanban_stage"]
                    async with transaction(self.db) as conn:
                        if observed != "Under Contract":
                            claimed_row = await conn.fetchrow(
                                """
                                UPDATE leads
                                SET kanban_stage = 'Under Contract',
                                    contract_signed_at = COALESCE(contract_signed_at, $2),
                                    updated_at = $2
                                WHERE id = $1 AND deleted_at IS NULL AND kanban_stage = $3
                                RETURNING id
                                """,
                                lead_row["id"], now_iso, observed,
                            )
                            if claimed_row is not None:
                                claimed = True
                                # Funnel audit trail (system transition, no operator)
                                await conn.execute("""
                                    INSERT INTO lead_stage_history (id, lead_id, from_stage, to_stage, operator_id, changed_at)
                                    VALUES ($1, $2, $3, 'Under Contract', NULL, $4)
                                """, str(uuid.uuid4()), lead_row["id"], observed, now_iso)
                                # Phase 4F: preserve evidence-backed employee
                                # contribution from the document creator rather
                                # than attributing to the system transition or
                                # whichever employee currently owns the lead.
                                doc_row = await conn.fetchrow(
                                    """
                                    SELECT id, created_by, organization_id
                                    FROM documents
                                    WHERE documenso_document_id = $1 AND deleted_at IS NULL
                                    LIMIT 1
                                    """,
                                    doc_id,
                                )
                                if doc_row and doc_row.get("created_by"):
                                    creator = await conn.fetchrow(
                                        """
                                        SELECT id FROM operators
                                        WHERE LOWER(username) = LOWER($1)
                                          AND deleted_at IS NULL
                                          AND ($2::TEXT IS NULL OR organization_id = $2)
                                        LIMIT 1
                                        """,
                                        doc_row["created_by"],
                                        lead_row.get("organization_id"),
                                    )
                                    if creator:
                                        await record_contribution(
                                            conn,
                                            organization_id=lead_row.get("organization_id"),
                                            entity_type="lead",
                                            entity_id=lead_row["id"],
                                            lead_id=lead_row["id"],
                                            operator_id=creator["id"],
                                            contribution_type="acquisition_contract_secured",
                                            source_type="document",
                                            source_id=doc_row["id"],
                                            occurred_at=now_iso,
                                            attribution_basis="recorded",
                                            metadata={
                                                "documenso_document_id": doc_id,
                                                "evidence": "document_creator_webhook",
                                            },
                                        )
                        else:
                            # Already Under Contract: refresh the signed-at ratchet
                            # without touching the stage or re-running side effects.
                            await conn.execute(
                                """
                                UPDATE leads
                                SET contract_signed_at = COALESCE(contract_signed_at, $2),
                                    updated_at = $2
                                WHERE id = $1
                                """,
                                lead_row["id"], now_iso,
                            )

                if claimed:
                    # Queue a buyer blast for admin approval: every buyer whose
                    # markets contain this lead's market is snapshotted, but
                    # nothing is emailed until an admin approves the blast on
                    # the Buyers page. Fires only for the winning transition.
                    # Best-effort and idempotent — failures never fail the
                    # webhook ACK, mirroring the archive step below. Runs AFTER
                    # the transaction commits (enqueue_blast acquires its own
                    # connection).
                    from core.feature_flags import phase5d_enabled
                    if phase5d_enabled():
                        logger.info(
                            "Skipping automatic buyer blast enqueue for lead %s (Phase 5D released workflow)",
                            lead_row["id"],
                        )
                    else:
                        try:
                            from buyers.service import BuyerService
                            await BuyerService(self.db).enqueue_blast(
                                lead_row["id"],
                                organization_id=lead_row["organization_id"],
                            )
                        except Exception:
                            logger.exception(
                                "Buyer blast enqueue failed for lead %s (Documenso completion)",
                                lead_row["id"],
                            )

                    # In-app notification: every active operator in the lead's
                    # org learns a contract was signed. Best-effort and
                    # idempotent (per-recipient dedupe key on lead id).
                    await self._emit_notification(
                        event_type="contract.signed",
                        organization_id=lead_row["organization_id"],
                        title="Contract signed",
                        body=(
                            f"The purchase agreement for "
                            f"{lead_row.get('address') or 'the property'} was signed."
                        ),
                        entity_type="lead",
                        entity_id=lead_row["id"],
                        link=f"/leads/{lead_row['id']}",
                    )

                # Gatekeeper storage half: copy the signed PDF from Documenso
                # into R2 under organizations/{org}/leads/{lead}/contracts/...
                # so the CRM's GET /api/documents/{id}/pdf endpoint can serve
                # it. Best-effort and idempotent; failures never fail the ACK.
                try:
                    await self.archive_completed_document(doc_id)
                except Exception:
                    logger.exception(
                        "Archive step failed for completed Documenso document %s", doc_id
                    )
