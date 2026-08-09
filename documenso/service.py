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
        Creates a document in Documenso with recipients, uploads the in-memory PDF, 
        and sends the signing email.
        """
        if self.api_key == "mock_key" or "mock" in self.api_url:
            logger.info(f"📄 [MOCK DOCUMENSO] Contract prepared in-memory for {recipient_email} (Lead ID: {lead_id})")
            return {
                "document_id": f"doc_mock_{lead_id}",
                "status": "SENT",
                "signing_url": f"https://sign.drivenbyassets.com/sign/mock_{lead_id}"
            }

        headers = {
            "Authorization": f"Bearer {self.api_key}"
        }

        async with httpx.AsyncClient() as client:
            try:
                # 1. Create Document Shell with required recipients payload
                create_res = await client.post(
                    f"{self.api_url}/documents",
                    json={
                        "title": title,
                        "meta": {"lead_id": lead_id},
                        "recipients": [
                            {
                                "name": recipient_name,
                                "email": recipient_email,
                                "role": "SIGNER"
                            }
                        ]
                    },
                    headers={**headers, "Content-Type": "application/json"}
                )
                create_res.raise_for_status()
                doc_data = create_res.json()
                
                # Robustly extract document ID across different Documenso API response variants
                document_id = (
                    doc_data.get("id") or 
                    doc_data.get("documentId") or 
                    doc_data.get("data", {}).get("id") or
                    doc_data.get("data", {}).get("documentId")
                )
                
                if not document_id:
                    logger.error(f"Documenso unexpected response payload: {doc_data}")
                    raise ValueError(f"Could not extract document ID from Documenso response: {doc_data}")

                # 2. Upload the In-Memory PDF (Multipart)
                files = {
                    'upload': (f"contract_{lead_id}.pdf", pdf_bytes, "application/pdf")
                }
                upload_res = await client.post(
                    f"{self.api_url}/documents/{document_id}/upload",
                    files=files,
                    headers=headers
                )
                upload_res.raise_for_status()

                # 3. Send Document
                send_res = await client.post(
                    f"{self.api_url}/documents/{document_id}/send",
                    headers={**headers, "Content-Type": "application/json"}
                )
                send_res.raise_for_status()

                return {
                    "document_id": document_id,
                    "status": "SENT"
                }

            except Exception as e:
                logger.error(f"Documenso API Error: {str(e)}")
                raise RuntimeError(f"Documenso API failed: {str(e)}")