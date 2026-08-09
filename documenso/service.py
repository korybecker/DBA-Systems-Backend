# backend/documenso/service.py

import os
import logging
import httpx
from typing import Dict, Any, Optional

logger = logging.getLogger("documenso")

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
        Creates a document via Documenso API v1 with Buyer and Seller recipients,
        uploads the PDF bytes, programmatically creates valid signature fields using 
        the correct API v1 coordinate schema (`page`, `positionX`, `positionY`), 
        and sends the document for signature.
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

        async with httpx.AsyncClient() as client:
            try:
                # 1. Initialize Document Creation with both recipients (r1 = Buyer, r2 = Seller)
                payload = {
                    "title": title,
                    "recipients": [
                        {
                            "name": "Acquisitions Manager",
                            "email": "acquisitions@drivenbyassets.com",
                            "role": "SIGNER",
                            "signingOrder": 1
                        },
                        {
                            "name": recipient_name,
                            "email": recipient_email,
                            "role": "SIGNER",
                            "signingOrder": 2
                        }
                    ],
                    "meta": {
                        "lead_id": lead_id
                    }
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

                # 3. Create Signature Fields for the recipients using correct API v1 schema keys
                for recip in recipients_res:
                    recip_id = recip.get("id") or recip.get("recipientId")
                    if recip_id:
                        field_payload = {
                            "type": "SIGNATURE",
                            "recipientId": recip_id,
                            "page": 1,
                            "positionX": 15,
                            "positionY": 80,
                            "width": 30,
                            "height": 5
                        }
                        field_res = await client.post(
                            f"{self.api_url}/documents/{document_id}/fields",
                            json=field_payload,
                            headers=headers
                        )
                        field_res.raise_for_status()

                # 4. Send/Distribute the Document for Signing
                send_res = await client.post(
                    f"{self.api_url}/documents/{document_id}/send",
                    headers=headers
                )
                send_res.raise_for_status()

                return {
                    "document_id": str(document_id),
                    "status": "SENT"
                }

            except Exception as e:
                logger.error(f"Documenso API Error: {str(e)}")
                raise RuntimeError(f"Documenso API failed: {str(e)}")