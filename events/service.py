"""
backend/events/service.py

Event service for database operations.
Handles CRUD for polymorphic events (lead follow-ups, agent meetings).

Maps the API field `notes` to the DB column `outcome_notes`
to match the SYSTEM_DESIGN.md schema.
"""

from __future__ import annotations

import uuid
from datetime import datetime, timezone

import asyncpg

from events.schemas import CreateEventRequest, UpdateEventRequest

class EventService:
    def __init__(self, db: asyncpg.Connection):
        self.db = db

    async def create_event(self, data: CreateEventRequest, operator_id: str | None = None) -> dict | None:
        event_id = str(uuid.uuid4())
        now_utc = datetime.now(timezone.utc).isoformat()

        await self.db.execute(
            """
            INSERT INTO events (id, lead_id, agent_id, event_time, outcome_notes,
                                status, operator_id, created_at, updated_at)
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
            """,
            event_id, data.lead_id, data.agent_id, data.event_time,
            data.notes, 'Pending', operator_id, now_utc, now_utc
        )

        row = await self.db.fetchrow(
            """
            SELECT id, lead_id, agent_id, event_time,
                   outcome_notes AS notes,
                   status, created_at, updated_at
            FROM events WHERE id = $1
            """,
            event_id
        )
        return dict(row) if row else None

    async def get_events(
        self,
        agent_id: str | None = None,
        lead_id: str | None = None,
        date: str | None = None,
    ) -> list[dict]:
        """Fetch pending events optionally filtered by agent_id, lead_id, or date (YYYY-MM-DD)."""
        conditions = ["deleted_at IS NULL"]
        params = []
        idx = 1

        if agent_id:
            conditions.append(f"agent_id = ${idx}")
            params.append(agent_id)
            idx += 1

        if lead_id:
            conditions.append(f"lead_id = ${idx}")
            params.append(lead_id)
            idx += 1

        if date:
            # Matches ISO timestamps starting with YYYY-MM-DD (e.g., '2026-08-08%')
            conditions.append(f"event_time LIKE ${idx}")
            params.append(f"{date}%")
            idx += 1

        where_clause = " AND ".join(conditions)
        
        query = f"""
            SELECT id, lead_id, agent_id, event_time,
                   outcome_notes AS notes,
                   status, created_at, updated_at
            FROM events 
            WHERE {where_clause}
            ORDER BY event_time ASC
        """
        
        rows = await self.db.fetch(query, *params)
        return [dict(row) for row in rows]
    
    async def soft_delete_event(self, event_id: str) -> bool:
        now = datetime.now(timezone.utc).isoformat()
        status = await self.db.execute(
            "UPDATE events SET deleted_at = $1, updated_at = $2 WHERE id = $3 AND deleted_at IS NULL",
            now, now, event_id
        )
        return int(status.split()[-1]) > 0

    async def restore_event(self, event_id: str) -> dict | None:
        now = datetime.now(timezone.utc).isoformat()
        status = await self.db.execute(
            "UPDATE events SET deleted_at = NULL, updated_at = $1 WHERE id = $2 AND deleted_at IS NOT NULL",
            now, event_id
        )
        
        if int(status.split()[-1]) == 0:
            return None
            
        row = await self.db.fetchrow(
            """
            SELECT id, lead_id, agent_id, event_time,
                   outcome_notes AS notes,
                   status, created_at, updated_at
            FROM events WHERE id = $1
            """,
            event_id
        )
        return dict(row) if row else None

    async def permanent_delete_event(self, event_id: str) -> bool:
        """Permanently deletes a single event."""
        status = await self.db.execute(
            "DELETE FROM events WHERE id = $1 AND deleted_at IS NOT NULL",
            event_id
        )
        return int(status.split()[-1]) > 0

    async def bulk_permanent_delete(self, event_ids: list[str]) -> int:
        """Bulk permanent deletion utilizing asyncpg array matching."""
        status = await self.db.execute(
            "DELETE FROM events WHERE id = ANY($1) AND deleted_at IS NOT NULL", 
            event_ids
        )
        return int(status.split()[-1])

    async def bulk_restore(self, event_ids: list[str]) -> int:
        """Bulk restore utilizing asyncpg array matching."""
        now = datetime.now(timezone.utc).isoformat()
        status = await self.db.execute(
            "UPDATE events SET deleted_at = NULL, updated_at = $1 WHERE id = ANY($2)", 
            now, event_ids
        )
        return int(status.split()[-1])

    async def empty_trash(self) -> int:
        """Directly wipes all soft-deleted events in one database transaction."""
        status = await self.db.execute("DELETE FROM events WHERE deleted_at IS NOT NULL")
        return int(status.split()[-1])

    async def get_trashed_events(self, page: int = 1, per_page: int = 50) -> tuple[list[dict], int]:
        offset = (page - 1) * per_page
        total = await self.db.fetchval("SELECT COUNT(*) FROM events WHERE deleted_at IS NOT NULL")
        
        rows = await self.db.fetch(
            """
            SELECT id, lead_id, agent_id, event_time,
                   outcome_notes AS notes,
                   status, created_at, updated_at
            FROM events WHERE deleted_at IS NOT NULL ORDER BY deleted_at DESC LIMIT $1 OFFSET $2
            """,
            per_page, offset
        )
        return [dict(row) for row in rows], total or 0

    async def update_event(self, event_id: str, data: UpdateEventRequest) -> dict | None:
        now_utc = datetime.now(timezone.utc).isoformat()
        
        updates = []
        values = []
        idx = 1
        
        if data.notes is not None:
            updates.append(f"outcome_notes = ${idx}")
            values.append(data.notes)
            idx += 1
            
        if data.event_time is not None:
            updates.append(f"event_time = ${idx}")
            values.append(data.event_time)
            idx += 1
            
        if not updates:
            return await self.get_event(event_id) # Optional: implement get_event or return None if no updates
            
        updates.append(f"updated_at = ${idx}")
        values.append(now_utc)
        idx += 1 # <-- THIS WAS THE MISSING LINE!
        
        query = f"""
            UPDATE events 
            SET {', '.join(updates)}
            WHERE id = ${idx} AND deleted_at IS NULL
            RETURNING id, lead_id, agent_id, event_time, outcome_notes AS notes, status, created_at, updated_at
        """
        values.append(event_id)
        
        row = await self.db.fetchrow(query, *values)
        return dict(row) if row else None