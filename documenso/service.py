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
        file_path: str,
        recipient_email: str,
        recipient_name: str,
        lead_id: str,
        title: str = "Purchase and Sale Agreement"
    ) -> Dict[str, Any]:
        """
        Creates a document in Documenso, attaches recipient field, and sends signing email.
        Falls back to Mock mode if unconfigured.
        """
        if self.api_key == "mock_key" or "mock" in self.api_url:
            logger.info(f"📄 [MOCK DOCUMENSO] Contract '{file_path}' prepared for {recipient_email} (Lead ID: {lead_id})")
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
                # 1. Create Document Shell
                create_res = await client.post(
                    f"{self.api_url}/documents",
                    json={"title": title, "meta": {"lead_id": lead_id}},
                    headers=headers
                )
                create_res.raise_for_status()
                doc_data = create_res.json()
                document_id = doc_data["id"]

                # 2. Add Recipient
                recipient_res = await client.post(
                    f"{self.api_url}/documents/{document_id}/recipients",
                    json={
                        "email": recipient_email,
                        "name": recipient_name,
                        "role": "SIGNER"
                    },
                    headers=headers
                )
                recipient_res.raise_for_status()

                # 3. Send Document via Email from acquisitions@drivenbyassets.com
                send_res = await client.post(
                    f"{self.api_url}/documents/{document_id}/send",
                    headers=headers
                )
                send_res.raise_for_status()

                return {
                    "document_id": document_id,
                    "status": "SENT"
                }

            except Exception as e:
                logger.error(f"Documenso API Error: {str(e)}")
                raise RuntimeError(f"Documenso API failed: {str(e)}")