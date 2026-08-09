# backend/documenso/service.py

import os
import logging
import httpx
from typing import Dict, Any, Optional

logger = logging.getLogger("documenso")

BUYER_NAME = "Acquisitions Manager"
BUYER_EMAIL = "acquisitions@drivenbyassets.com"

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
                # Documenso returns {"message": "..."} on 4xx/5xx — surface it for debugging.
                logger.error(f"Documenso API {e.response.status_code} on {e.request.method} {e.request.url}: {e.response.text}")
                raise RuntimeError(f"Documenso API failed: {e.response.status_code} - {e.response.text}")
            except Exception as e:
                logger.error(f"Documenso API Error: {str(e)}")
                raise RuntimeError(f"Documenso API failed: {str(e)}")
