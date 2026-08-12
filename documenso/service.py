# backend/documenso/service.py

import os
import logging
import re
import uuid
from datetime import datetime, timezone
from html import escape
from typing import Dict, Any, Optional, Tuple

import asyncpg
import httpx

from loi.generator import LOIGenerator
from resend.service import ResendService
from .schemas import DraftOfferRequest, SendOfferRequest

logger = logging.getLogger("documenso")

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
        title: str = "Purchase and Sale Agreement"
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
        if self.api_key == "mock_key" or "mock" in self.api_url:
            parties = f"buyer={BUYER_EMAIL}, seller={seller_email}"
            if require_agent_signature:
                parties += f", agent={agent_email}"
            logger.info(f"📄 [MOCK DOCUMENSO] Contract prepared in-memory ({parties}) (Lead ID: {lead_id})")
            return {
                "document_id": f"doc_mock_{lead_id}",
                "status": "SENT",
                "signing_url": f"https://sign.drivenbyassets.com/sign/mock_{lead_id}",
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
                        "name": BUYER_NAME,
                        "email": BUYER_EMAIL,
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
                    "r1}}": BUYER_EMAIL,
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


class OfferService:
    """
    Offer orchestration service for the draft and official signature paths.

    Owns all lead/party resolution SQL, contract rendering, email/envelope
    dispatch, and offer state updates. The router only parses the request
    and maps OfferError onto HTTPException.
    """

    def __init__(self, db: asyncpg.Connection):
        self.db = db
        self.generator = LOIGenerator()
        self.resend_svc = ResendService()
        self.documenso_svc = DocumensoService()

    async def resolve_lead_and_parties(
        self,
        prospect_or_lead_id: str,
        dialer_source: Optional[str],
        seller_email: Optional[str],
        organization_id: Optional[str] = None,
    ) -> Tuple[str, dict, str]:
        """
        Shared lead-resolution block for both offer paths (P2: fork at the edge,
        share only the core). Semantics preserved from the original /draft-offer:

        - agents dialer: accept a lead id directly, or fall back to an agent id
          (reusing an existing lead match or creating an 'Ingested' lead —
          the official send path moves it straight to 'Offer Submitted').
        - prospects dialer: the id must be an existing lead.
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

        # P1-5 tenant-scope fragments (parameterized; empty when unscoped)
        lead_scope = " AND organization_id = $2" if organization_id else ""
        lead_params = [entity_id, organization_id] if organization_id else [entity_id]

        # 1. AGENTS DIALER FLOW
        if dialer_source == "agents":
            # Check if entity_id is already a lead (passed via selectedPropertyId from the UI)
            lead = await db.fetchrow(f"SELECT * FROM leads WHERE id = $1{lead_scope}", *lead_params)
            if lead:
                lead_id = str(lead['id'])
                lead_data = dict(lead)
                agent = await db.fetchrow("SELECT * FROM agents WHERE id = $1", lead['agent_id'])
                if seller_email and not lead.get('owner_email'):
                    await db.execute("UPDATE leads SET owner_email = $1 WHERE id = $2", seller_email, lead_id)
                    lead_data['owner_email'] = seller_email
            else:
                # Fallback if entity_id was an agent ID directly
                agent_scope = " AND organization_id = $2" if organization_id else ""
                agent_params = [entity_id, organization_id] if organization_id else [entity_id]
                agent = await db.fetchrow(f"SELECT * FROM agents WHERE id = $1{agent_scope}", *agent_params)
                if not agent:
                    raise OfferError(status_code=404, detail="Agent or lead record not found")

                if organization_id:
                    existing_lead = await db.fetchrow(
                        "SELECT * FROM leads WHERE (owner_email = $1 OR owner_name = $2) AND organization_id = $3",
                        seller_email, agent['full_name'], organization_id
                    )
                else:
                    existing_lead = await db.fetchrow(
                        "SELECT * FROM leads WHERE owner_email = $1 OR owner_name = $2",
                        seller_email, agent['full_name']
                    )
                if existing_lead:
                    lead_id = str(existing_lead['id'])
                    lead_data = dict(existing_lead)
                else:
                    new_lead_id = str(uuid.uuid4())
                    # New leads enter at 'Ingested'; send_offer moves them
                    # straight to 'Offer Submitted' once the envelope is
                    # dispatched ('Offer Generated' was removed, migration 010).
                    inserted_lead = await db.fetchrow("""
                        INSERT INTO leads (id, owner_name, owner_phone, owner_email, address, kanban_stage, agent_id, created_at, updated_at, organization_id)
                        VALUES ($1, $2, $3, $4, $5, 'Ingested', $6, $7, $7, $8)
                        RETURNING id
                    """, new_lead_id, agent['full_name'], agent['phone'], seller_email, agent.get('office_address') or 'On-Market Listing', entity_id, now_iso, organization_id)

                    lead_id = str(inserted_lead['id'])
                    lead_data = dict(agent)
                    lead_data['address'] = agent.get('office_address') or 'On-Market Listing'
                    lead_data['owner_name'] = agent['full_name']

        # 2. PROSPECTS DIALER FLOW (DTS)
        else:
            lead = await db.fetchrow(f"SELECT * FROM leads WHERE id = $1{lead_scope}", *lead_params)
            if not lead:
                raise OfferError(status_code=404, detail="Lead record not found")

            # Ensure seller_email is stored on the lead
            if seller_email:
                await db.execute("UPDATE leads SET owner_email = $1 WHERE id = $2", seller_email, entity_id)
                lead = await db.fetchrow(f"SELECT * FROM leads WHERE id = $1{lead_scope}", *lead_params)

            lead_data = dict(lead)

        # Agent-record fallbacks for the template context (manual input outranks
        # these at the generator layer, P3).
        if agent:
            lead_data.setdefault('agent_name', agent.get('full_name'))
            lead_data.setdefault('agent_email', agent.get('email'))

        return lead_id, lead_data, contract_type

    async def send_draft_offer(self, req: DraftOfferRequest, organization_id: Optional[str] = None) -> dict:
        """
        Review-and-Trigger draft path: compile the Jinja HTML, render a flat PDF
        in RAM via WeasyPrint, and email it as a Resend attachment directly to the
        listing agent. This path never calls Documenso, never extracts placeholder
        positions, and never writes `documenso_document_id`.
        """
        lead_id, lead_data, contract_type = await self.resolve_lead_and_parties(
            req.prospect_or_lead_id, req.dialer_source, req.seller_email,
            organization_id=organization_id,
        )

        # Draft render: token-free by construction (P4). require_agent_signature is
        # forced False regardless of any UI state — the draft never carries an r3.
        html_content = self.generator.generate_cash_loi(
            lead_id=lead_id,
            address=lead_data.get('address', 'Property Address'),
            purchase_price=req.purchase_price,
            earnest_money_deposit=req.earnest_money,
            closing_date=f"{req.closing_days} Days from Execution",
            due_diligence_days=14 if contract_type == "agent" else 30,
            lead_data=lead_data,
            contract_type=contract_type,
            seller_name=req.seller_name,
            agent_name=req.agent_name,
            require_agent_signature=False,
            is_draft=True,
            creative_deal=req.creative_deal,
            down_payment=req.down_payment,
            amortization_period=req.amortization_period,
            interest_rate=req.interest_rate,
            balloon=req.balloon,
            novation_deal=req.novation_deal,
            seller_net=req.seller_net,
            flip_days=req.flip_days,
        )

        # Defensive assertion: a draft render must contain zero placeholder tokens
        # before WeasyPrint ever sees it.
        leaked = TOKEN_GRAMMAR_RE.search(html_content)
        if leaked:
            raise OfferError(
                status_code=500,
                detail=f"Draft render leaked signature placeholder token: {leaked.group(0)}"
            )

        # Convert HTML directly to PDF bytes in RAM (no disk storage)
        pdf_bytes = self.generator.generate_pdf_bytes(html_content)

        # Dispatch the raw PDF as a Resend email attachment to the agent only.
        now = datetime.now(timezone.utc)
        address = lead_data.get('address') or 'the subject property'
        address_slug = re.sub(r"[^A-Za-z0-9_-]+", "_", address).strip("_")[:60] or "Property"
        filename = f"Draft_Purchase_Agreement_{address_slug}_{now.strftime('%Y%m%d')}.pdf"
        agent_display = req.agent_name or lead_data.get('agent_name') or "Listing Agent"

        subject = f"DRAFT for Review: Purchase Agreement — {address} (${req.purchase_price:,.0f})"
        html_body = f"""
            <p>Hi {escape(agent_display)},</p>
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
                to_email=req.agent_email,
                subject=subject,
                html_body=html_body,
                pdf_bytes=pdf_bytes,
                filename=filename,
            )
        except RuntimeError as e:
            # 502-style surface: the upstream email provider failed. No Documenso
            # side effects exist on this path by construction.
            raise OfferError(status_code=502, detail=str(e))

        # Persist a draft audit marker only — the kanban stage does not move and no
        # envelope state is written on this path.
        await self.db.execute("""
            UPDATE leads
            SET draft_sent_at = $1,
                updated_at = $1
            WHERE id = $2
        """, now.isoformat(), lead_id)

        return {
            "status": "success",
            "lead_id": lead_id,
            "draft_sent_to": req.agent_email,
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
        )

        # Official render: tokens present; the r3 acknowledgement block renders iff
        # require_agent_signature is true (P1 — the flag passes through verbatim).
        # Exception: the novation agreement has no agent acknowledgement (r3)
        # block, so an agent signature is structurally impossible on that
        # contract — the flag is forced off before rendering and dispatch so the
        # recipient array stays Buyer+Seller and field binding never looks for
        # r3 tokens that the template cannot emit.
        effective_agent_signature = req.require_agent_signature and not req.novation_deal

        html_content = self.generator.generate_cash_loi(
            lead_id=lead_id,
            address=lead_data.get('address', 'Property Address'),
            purchase_price=req.purchase_price,
            earnest_money_deposit=req.earnest_money,
            closing_date=f"{req.closing_days} Days from Execution",
            due_diligence_days=14 if contract_type == "agent" else 30,
            lead_data=lead_data,
            contract_type=contract_type,
            seller_name=req.seller_name,
            agent_name=req.agent_name,
            require_agent_signature=effective_agent_signature,
            is_draft=False,
            creative_deal=req.creative_deal,
            down_payment=req.down_payment,
            amortization_period=req.amortization_period,
            interest_rate=req.interest_rate,
            balloon=req.balloon,
            novation_deal=req.novation_deal,
            seller_net=req.seller_net,
            flip_days=req.flip_days,
        )

        # Convert HTML directly to PDF bytes in RAM
        pdf_bytes = self.generator.generate_pdf_bytes(html_content)

        # Locate the placeholder tokens in the rendered PDF so Documenso fields
        # are placed exactly over them (the tokens are hidden in the document but
        # remain extractable from the PDF text layer).
        placeholder_positions = self.generator.extract_placeholder_positions(pdf_bytes)

        # Map the separated party variables explicitly — no overloaded recipient_*.
        # Agent data reaches Documenso only when the flag is set.
        documenso_res = await self.documenso_svc.send_contract_for_signature(
            pdf_bytes=pdf_bytes,
            lead_id=lead_id,
            seller_name=req.seller_name,
            seller_email=req.seller_email,
            agent_name=req.agent_name if effective_agent_signature else None,
            agent_email=req.agent_email if effective_agent_signature else None,
            require_agent_signature=effective_agent_signature,
            placeholder_positions=placeholder_positions
        )
        document_id = documenso_res["document_id"]

        # Commit state, document tracking, and offer economics to database.
        # The offer cannot be generated without being submitted, so the lead
        # skips the removed 'Offer Generated' stage and lands directly on
        # 'Offer Submitted'. offer_submitted_at is a COALESCE ratchet: a
        # re-sent envelope never moves the original submission timestamp.
        current_stage = await self.db.fetchval(
            "SELECT kanban_stage FROM leads WHERE id = $1", lead_id
        )

        await self.db.execute("""
            UPDATE leads
            SET kanban_stage = 'Offer Submitted',
                updated_at = $1,
                documenso_document_id = $2,
                offer_price = $3,
                offer_sent_at = $1,
                offer_submitted_at = COALESCE(offer_submitted_at, $1)
            WHERE id = $4
        """, now_iso, document_id, int(round(req.purchase_price * 100)), lead_id)

        # Funnel audit trail — only record actual transitions (operator-driven)
        if current_stage and current_stage != "Offer Submitted":
            await self.db.execute("""
                INSERT INTO lead_stage_history (id, lead_id, from_stage, to_stage, operator_id, changed_at)
                VALUES ($1, $2, $3, 'Offer Submitted', $4, $5)
            """, str(uuid.uuid4()), lead_id, current_stage, operator_id, now_iso)

        return {
            "status": "success",
            "lead_id": lead_id,
            "document_id": document_id,
            # True when the server has no real Documenso API key — the envelope was
            # log-only and no real signature request email was dispatched.
            "mock": bool(documenso_res.get("mock")),
            "contract_type": contract_type
        }

    async def handle_webhook(self, body: dict) -> None:
        """
        Process a Documenso webhook payload (such as document completion)
        and update the lead's kanban stage to 'Under Contract'.
        """
        # Extract event type and data payload structure from Documenso webhook
        event_type = body.get("event") or body.get("type", "")
        payload = body.get("data") or body.get("payload") or body

        # Intercept document completion events
        if "completed" in str(event_type).lower() or payload.get("status") == "COMPLETED":
            doc_id = payload.get("id") or payload.get("documentId")

            if doc_id:
                now_iso = datetime.now(timezone.utc).isoformat()

                # Capture the current stage before transition for the audit trail
                lead_row = await self.db.fetchrow(
                    "SELECT id, kanban_stage FROM leads WHERE documenso_document_id = $1",
                    doc_id
                )

                # Update the lead kanban stage and contract signed timestamp
                await self.db.execute("""
                    UPDATE leads
                    SET kanban_stage = 'Under Contract',
                        contract_signed_at = $1,
                        updated_at = $1
                    WHERE documenso_document_id = $2
                """, now_iso, doc_id)

                # Funnel audit trail (system-driven transition, no operator)
                if lead_row and lead_row["kanban_stage"] != "Under Contract":
                    await self.db.execute("""
                        INSERT INTO lead_stage_history (id, lead_id, from_stage, to_stage, operator_id, changed_at)
                        VALUES ($1, $2, $3, 'Under Contract', NULL, $4)
                    """, str(uuid.uuid4()), lead_row["id"], lead_row["kanban_stage"], now_iso)
