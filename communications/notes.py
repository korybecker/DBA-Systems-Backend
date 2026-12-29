"""
backend/communications/notes.py

Phase 2A append-only communication notes.

Why:
- Existing contact notes are overwritten single fields, so a call note could
  destroy a representative's relationship notes. Communication notes preserve
  author, timestamp, organization, and association to a call, conversation,
  or obligation.

Scope:
- No private visibility tiers in Phase 2. Notes are visible to employees
  authorized to view the associated communication.
"""

from __future__ import annotations

import uuid
from datetime import datetime, timezone
from typing import Any, Optional

from core.db import transaction

NOT_FOUND_MESSAGE = "Communication note target not found"


class NoteTargetNotFound(Exception):
    pass


class NoteValidationError(Exception):
    pass


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


class CommunicationNoteService:
    def __init__(self, db):
        self.db = db

    async def create_note(
        self,
        *,
        organization_id: Optional[str],
        author_operator_id: Optional[str],
        body: str,
        call_log_id: Optional[str] = None,
        conversation_id: Optional[str] = None,
        obligation_id: Optional[str] = None,
        contact_type: Optional[str] = None,
        contact_id: Optional[str] = None,
    ) -> dict[str, Any]:
        text = (body or "").strip()
        if not text:
            raise NoteValidationError("Note content is required")
        if not (call_log_id or conversation_id or obligation_id):
            raise NoteValidationError(
                "A communication note must be associated with a call, conversation, or obligation"
            )
        if not organization_id:
            raise NoteValidationError("organization_id is required")
        if contact_type not in (None, "agent", "buyer", "lead"):
            raise NoteValidationError("Unsupported contact type")
        if bool(contact_type) != bool(contact_id):
            raise NoteValidationError("contact_type and contact_id must be provided together")

        async with transaction(self.db) as conn:
            if call_log_id:
                row = await conn.fetchrow(
                    """
                    SELECT organization_id FROM call_logs
                    WHERE id = $1
                    """,
                    call_log_id,
                )
                if row is None:
                    raise NoteTargetNotFound("Call log not found")
                if row.get("organization_id") and row["organization_id"] != organization_id:
                    raise NoteTargetNotFound("Call log not found")
            if conversation_id:
                row = await conn.fetchrow(
                    """
                    SELECT organization_id FROM sms_conversations
                    WHERE id = $1
                    """,
                    conversation_id,
                )
                if row is None or row.get("organization_id") != organization_id:
                    raise NoteTargetNotFound("Conversation not found")
            if obligation_id:
                row = await conn.fetchrow(
                    """
                    SELECT organization_id FROM communication_obligations
                    WHERE id = $1
                    """,
                    obligation_id,
                )
                if row is None or row.get("organization_id") != organization_id:
                    raise NoteTargetNotFound("Communication obligation not found")

            note_id = str(uuid.uuid4())
            now = _now_iso()
            await conn.execute(
                """
                INSERT INTO communication_notes (
                    id, organization_id, author_operator_id, body,
                    call_log_id, conversation_id, obligation_id,
                    contact_type, contact_id, created_at
                )
                VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10)
                """,
                note_id,
                organization_id,
                author_operator_id,
                text,
                call_log_id,
                conversation_id,
                obligation_id,
                contact_type,
                contact_id,
                now,
            )
            # Read the row back on the same connection/transaction so callers
            # using a pool never miss the just-inserted uncommitted note.
            row = await conn.fetchrow(
                """
                SELECT n.*,
                       COALESCE(NULLIF(TRIM(CONCAT_WS(' ', o.first_name, o.last_name)), ''), o.username) AS author_name
                FROM communication_notes n
                LEFT JOIN operators o ON o.id = n.author_operator_id
                WHERE n.id = $1 AND ($2::TEXT IS NULL OR n.organization_id = $2)
                """,
                note_id,
                organization_id,
            )
            return dict(row) if row else None

    async def get_note(
        self, note_id: str, organization_id: Optional[str]
    ) -> Optional[dict[str, Any]]:
        row = await self.db.fetchrow(
            """
            SELECT n.*,
                   COALESCE(NULLIF(TRIM(CONCAT_WS(' ', o.first_name, o.last_name)), ''), o.username) AS author_name
            FROM communication_notes n
            LEFT JOIN operators o ON o.id = n.author_operator_id
            WHERE n.id = $1 AND ($2::TEXT IS NULL OR n.organization_id = $2)
            """,
            note_id,
            organization_id,
        )
        return dict(row) if row else None

    async def list_for_call(
        self, call_log_id: str, organization_id: Optional[str]
    ) -> list[dict[str, Any]]:
        rows = await self.db.fetch(
            """
            SELECT n.*,
                   COALESCE(NULLIF(TRIM(CONCAT_WS(' ', o.first_name, o.last_name)), ''), o.username) AS author_name
            FROM communication_notes n
            LEFT JOIN operators o ON o.id = n.author_operator_id
            WHERE n.call_log_id = $1
              AND ($2::TEXT IS NULL OR n.organization_id = $2)
            ORDER BY n.created_at ASC
            """,
            call_log_id,
            organization_id,
        )
        return [dict(r) for r in rows or []]

    async def list_for_conversation(
        self, conversation_id: str, organization_id: Optional[str]
    ) -> list[dict[str, Any]]:
        rows = await self.db.fetch(
            """
            SELECT n.*,
                   COALESCE(NULLIF(TRIM(CONCAT_WS(' ', o.first_name, o.last_name)), ''), o.username) AS author_name
            FROM communication_notes n
            LEFT JOIN operators o ON o.id = n.author_operator_id
            WHERE n.conversation_id = $1
              AND ($2::TEXT IS NULL OR n.organization_id = $2)
            ORDER BY n.created_at ASC
            """,
            conversation_id,
            organization_id,
        )
        return [dict(r) for r in rows or []]

    async def list_for_obligation(
        self, obligation_id: str, organization_id: Optional[str]
    ) -> list[dict[str, Any]]:
        rows = await self.db.fetch(
            """
            SELECT n.*,
                   COALESCE(NULLIF(TRIM(CONCAT_WS(' ', o.first_name, o.last_name)), ''), o.username) AS author_name
            FROM communication_notes n
            LEFT JOIN operators o ON o.id = n.author_operator_id
            WHERE n.obligation_id = $1
              AND ($2::TEXT IS NULL OR n.organization_id = $2)
            ORDER BY n.created_at ASC
            """,
            obligation_id,
            organization_id,
        )
        return [dict(r) for r in rows or []]
