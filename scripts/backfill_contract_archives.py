"""
backend/scripts/backfill_contract_archives.py

Reconciliation pass for the signed-contract archive (Gatekeeper storage half).

Completed Documenso envelopes that predate the archive feature carry a
completed_at timestamp but no pdf_storage_key — they were never copied from
Documenso into R2 under the tenant-aware key. This script replays the webhook
archive step for every such envelope so the CRM's GET /api/documents/{id}/pdf
endpoint can serve them.

Idempotent by construction: archive_completed_document skips rows that already
have a pdf_storage_key and swallows per-row failures (logging them), so safe to
re-run.

Run (from backend/): python -m scripts.backfill_contract_archives
"""
from __future__ import annotations

import asyncio
import os
import sys
from datetime import datetime, timezone

sys.path.insert(0, ".")

from dotenv import load_dotenv

load_dotenv(os.getenv("DOTENV_FILE", ".env"))

from db.connection import get_db_context
from db.environment import assert_safe_database_environment
from documenso.service import OfferService


async def main() -> None:
    assert_safe_database_environment("write")
    async with get_db_context(operation="write") as db:
        # Distinct Documenso envelopes that completed but were never archived.
        rows = await db.fetch(
            """
            SELECT DISTINCT documenso_document_id
            FROM documents
            WHERE status = 'completed'
              AND deleted_at IS NULL
              AND documenso_document_id IS NOT NULL
              AND pdf_storage_key IS NULL
            """
        )
        documenso_ids = [str(r["documenso_document_id"]) for r in rows]
        print(f"Found {len(documenso_ids)} completed-but-unarchived envelopes at {datetime.now(timezone.utc).isoformat()}")

        service = OfferService(db)
        archived = 0
        for doc_id in documenso_ids:
            await service.archive_completed_document(doc_id)
            archived += 1

        # Report what actually got stamped (the pass is best-effort; rows left
        # NULL are visible in the DB and will be retried on the next run).
        remaining = await db.fetchval(
            """
            SELECT COUNT(*) FROM documents
            WHERE status = 'completed'
              AND deleted_at IS NULL
              AND documenso_document_id IS NOT NULL
              AND pdf_storage_key IS NULL
            """
        )
        print(f"Processed {archived} envelope(s); {remaining} still unarchived (retry next run).")


if __name__ == "__main__":
    asyncio.run(main())
