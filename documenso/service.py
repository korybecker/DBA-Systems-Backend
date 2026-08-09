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
        recipient_email: str,
        recipient_name: str,
        lead_id: str,
        title: str = "Purchase and Sale Agreement"
    ) -> Dict[str, Any]:
        """
        Documenso API v1 lifecycle:
          1. POST /documents             -> returns uploadUrl, documentId, recipients[]
          2. PUT  uploadUrl              -> raw PDF bytes to the pre-signed S3 URL
          3. POST /documents/:id/fields  -> bind SIGNATURE fields using the v1 request
             schema keys: pageNumber, pageX, pageY, pageWidth, pageHeight
          4. POST /documents/:id/send    -> distribute (a JSON body is required)
        """
        if self.api_key == "mock_key" or "mock" in self.api_url:
            logger.info(f"📄 [MOCK DOCUMENSO] Contract prepared in-memory for {recipient_email} (Lead ID: {lead_id})")
            return {
                "document_id": f"doc_mock_{lead_id}",
                "status": "SENT",
                "signing_url": f"https://sign.drivenbyassets.com/sign/mock_{lead_id}"
            }

        headers = {
            "Authorization": f"Bearer {self.api_key}",
            "Content-Type": "application/json"
        }

        async with httpx.AsyncClient(timeout=30.0) as client:
            try:
                # 1. Initialize Document Creation with both recipients (r1 = Buyer, r2 = Seller).
                #    `externalId` is the v1-sanctioned field for our internal lead tracking.
                payload = {
                    "title": title,
                    "externalId": lead_id,
                    # PARALLEL: notify ALL recipients immediately on send. Without an
                    # explicit meta, a SEQUENTIAL document meta only emails the first
                    # recipient and holds the seller invite until the buyer signs.
                    "meta": {"signingOrder": "PARALLEL"},
                    "recipients": [
                        {
                            "name": BUYER_NAME,
                            "email": BUYER_EMAIL,
                            "role": "SIGNER",
                            "signingOrder": 1
                        },
                        {
                            "name": recipient_name,
                            "email": recipient_email,
                            "role": "SIGNER",
                            "signingOrder": 1
                        }
                    ]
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

                # 3. Bind one SIGNATURE field per recipient. Static two-column placement
                #    matching the contract signature blocks: seller left, buyer right.
                positions = {
                    recipient_email.lower(): {"pageNumber": 1, "pageX": 15, "pageY": 80, "pageWidth": 30, "pageHeight": 5},
                    BUYER_EMAIL.lower(): {"pageNumber": 1, "pageX": 55, "pageY": 80, "pageWidth": 30, "pageHeight": 5},
                }
                fields_payload = [
                    {
                        "recipientId": recip["recipientId"],
                        "type": "SIGNATURE",
                        **positions[recip.get("email", "").lower()]
                    }
                    for recip in recipients_res
                    if recip.get("recipientId") and recip.get("email", "").lower() in positions
                ]

                if len(fields_payload) != len(recipients_res):
                    raise ValueError(f"Could not map Documenso recipients to signature fields: {recipients_res}")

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

                seller = next((r for r in recipients_res if r.get("email", "").lower() == recipient_email.lower()), {})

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
