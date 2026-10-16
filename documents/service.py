"""
backend/documents/service.py

Document library service (Phase 1).

Owns all documents / document_events / contract_templates SQL and read
helpers. Mutations to documents are driven by documenso/service.py and
loi/service.py (see those modules) — this service also exposes helpers they
call to insert rows, and the read helpers consumed by documents/router.py.

Tenant scoping: every read is filtered by `organization_id` when supplied.
Cross-org rows are invisible (return None / empty), mirroring the leads
service pattern. IDs are UUIDs generated in Python. Money stays in integer
cents in payload_json; timestamps are ISO 8601 TEXT.

Refs: SYSTEM_DESIGN.md Section 3.5 (LOI), documenso contracts, AGENTS.md
vertical-slice + asyncpg conventions.
"""

from __future__ import annotations

import json
import logging
import math
import uuid
from datetime import datetime, timezone
from typing import Optional

import asyncpg

from core.db import transaction

logger = logging.getLogger(__name__)


class DocumentService:
    """Service class for documents / document_events / contract_templates."""

    def __init__(self, db: asyncpg.Connection):
        self.db = db

    # ── Writes used by the offer/LOI slices ──────────────────────────────

    async def create_document(
        self,
        *,
        organization_id: Optional[str],
        lead_id: Optional[str],
        agent_id: Optional[str],
        kind: str,
        template_key: str,
        title: str,
        status: str,
        created_by: Optional[str],
        documenso_document_id: Optional[str] = None,
        pdf_storage_key: Optional[str] = None,
        payload_json: Optional[str] = None,
        recipient_json: Optional[str] = None,
        now_iso: Optional[str] = None,
    ) -> str:
        """
        Insert one row into documents and its initial document_events row.
        Returns the new document id.
        """
        now_iso = now_iso or datetime.now(timezone.utc).isoformat()
        document_id = str(uuid.uuid4())
        initial_event = "draft_sent" if kind == "draft" else "sent"
        # One unit of work: a document row never exists without its initial
        # timeline event (a crash between the two would orphan the document).
        async with transaction(self.db) as conn:
            await conn.execute(
                """
                INSERT INTO documents (
                    id, organization_id, lead_id, agent_id,
                    kind, template_key, title, status,
                    documenso_document_id, pdf_storage_key,
                    created_by, payload_json, recipient_json,
                    created_at, updated_at
                ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$14)
                """,
                document_id, organization_id, lead_id, agent_id,
                kind, template_key, title, status,
                documenso_document_id, pdf_storage_key,
                created_by, payload_json, recipient_json,
                now_iso,
            )
            await conn.execute(
                """
                INSERT INTO document_events (id, document_id, event_type, actor, created_at)
                VALUES ($1,$2,$3,$4,$5)
                """,
                str(uuid.uuid4()), document_id, initial_event, created_by, now_iso,
            )
        return document_id

    async def append_event(
        self,
        document_id: str,
        event_type: str,
        actor: Optional[str] = None,
        meta_json: Optional[str] = None,
        now_iso: Optional[str] = None,
    ) -> None:
        """Append one row to document_events for the given document."""
        now_iso = now_iso or datetime.now(timezone.utc).isoformat()
        await self.db.execute(
            """
            INSERT INTO document_events (id, document_id, event_type, actor, meta_json, created_at)
            VALUES ($1,$2,$3,$4,$5,$6)
            """,
            str(uuid.uuid4()), document_id, event_type, actor, meta_json, now_iso,
        )

    async def update_document_status(
        self,
        documenso_document_id: str,
        status: str,
        *,
        now_iso: Optional[str] = None,
        extra_event_type: Optional[str] = None,
        actor: str = "system:documenso-webhook",
        meta_json: Optional[str] = None,
    ) -> Optional[dict]:
        """
        Transition documents matching the Documenso document id to `status`.
        Also appends an event row when an event type applies.
        Returns the updated document row or None when not found.
        """
        now_iso = now_iso or datetime.now(timezone.utc).isoformat()
        set_clauses = ["status = $1", "updated_at = $2"]
        params: list[object] = [status, now_iso]
        param_idx = 3
        if status == "viewed":
            set_clauses.append(f"viewed_at = COALESCE(viewed_at, ${param_idx})")
            params.append(now_iso)
            param_idx += 1
        if status == "completed":
            set_clauses.append(f"completed_at = COALESCE(completed_at, ${param_idx})")
            params.append(now_iso)
            param_idx += 1
        params.append(documenso_document_id)
        status_result = await self.db.execute(
            f"""
            UPDATE documents
            SET {", ".join(set_clauses)}
            WHERE documenso_document_id = ${param_idx} AND deleted_at IS NULL
            """,
            *params,
        )
        if int(str(status_result).split()[-1]) == 0:
            return None

        # Best-effort event (emit one per mutated document row).
        rows = await self.db.fetch(
            "SELECT id FROM documents WHERE documenso_document_id = $1 AND deleted_at IS NULL",
            documenso_document_id,
        )
        event_type = extra_event_type or status
        for row in rows:
            await self.append_event(
                str(row["id"]), event_type, actor=actor, meta_json=meta_json, now_iso=now_iso,
            )
        return await self.db.fetchrow(
            "SELECT * FROM documents WHERE documenso_document_id = $1 AND deleted_at IS NULL LIMIT 1",
            documenso_document_id,
        )

    # ── Reads ────────────────────────────────────────────────────────────

    async def get_document_by_id(
        self, document_id: str, organization_id: Optional[str] = None
    ) -> Optional[dict]:
        org_clause = " AND organization_id = $2" if organization_id else ""
        params: list[object] = [document_id, organization_id] if organization_id else [document_id]
        row = await self.db.fetchrow(
            f"SELECT * FROM documents WHERE id = $1 AND deleted_at IS NULL{org_clause}",
            *params,
        )
        return dict(row) if row else None

    async def list_documents(
        self,
        *,
        organization_id: Optional[str] = None,
        lead_id: Optional[str] = None,
        agent_id: Optional[str] = None,
        kind: Optional[str] = None,
        status: Optional[str] = None,
        template_key: Optional[str] = None,
        created_by: Optional[str] = None,
        date_from: Optional[str] = None,
        date_to: Optional[str] = None,
        search: Optional[str] = None,
        page: int = 1,
        per_page: int = 50,
    ) -> tuple[list[dict], int]:
        per_page = min(max(1, per_page), 100)
        page = max(1, page)
        offset = (page - 1) * per_page

        where_clauses = ["deleted_at IS NULL"]
        params: list[object] = []
        param_idx = 1

        if organization_id:
            where_clauses.append(f"organization_id = ${param_idx}")
            params.append(organization_id)
            param_idx += 1
        if lead_id:
            where_clauses.append(f"lead_id = ${param_idx}")
            params.append(lead_id)
            param_idx += 1
        if agent_id:
            where_clauses.append(f"agent_id = ${param_idx}")
            params.append(agent_id)
            param_idx += 1
        if kind:
            where_clauses.append(f"kind = ${param_idx}")
            params.append(kind)
            param_idx += 1
        if status:
            where_clauses.append(f"status = ${param_idx}")
            params.append(status)
            param_idx += 1
        if template_key:
            where_clauses.append(f"template_key = ${param_idx}")
            params.append(template_key)
            param_idx += 1
        if created_by:
            where_clauses.append(f"created_by = ${param_idx}")
            params.append(created_by)
            param_idx += 1
        if date_from:
            where_clauses.append(f"created_at >= ${param_idx}")
            params.append(date_from)
            param_idx += 1
        if date_to:
            where_clauses.append(f"created_at <= ${param_idx}")
            params.append(date_to)
            param_idx += 1
        if search:
            where_clauses.append(f"(title ILIKE ${param_idx} OR template_key ILIKE ${param_idx})")
            params.append(f"%{search}%")
            param_idx += 1

        where_sql = " AND ".join(where_clauses)
        total = await self.db.fetchval(f"SELECT COUNT(*) FROM documents WHERE {where_sql}", *params)
        rows = await self.db.fetch(
            f"SELECT * FROM documents WHERE {where_sql} ORDER BY created_at DESC LIMIT ${param_idx} OFFSET ${param_idx + 1}",
            *params, per_page, offset,
        )
        return [dict(r) for r in rows], total or 0

    async def get_lead_documents(
        self, lead_id: str, organization_id: Optional[str] = None
    ) -> tuple[list[dict], dict[str, list[dict]]]:
        """
        Documents for a single lead + their event timelines.
        The lead is re-fetched to enforce org ownership before returning rows.
        """
        if organization_id:
            lead = await self.db.fetchrow(
                "SELECT id FROM leads WHERE id = $1 AND organization_id = $2 AND deleted_at IS NULL",
                lead_id, organization_id,
            )
            if not lead:
                return [], {}
        docs, _ = await self.list_documents(
            organization_id=organization_id, lead_id=lead_id, page=1, per_page=100
        )
        if not docs:
            return [], {}
        timelines: dict[str, list[dict]] = {}
        doc_ids = [d["id"] for d in docs]
        rows = await self.db.fetch(
            "SELECT * FROM document_events WHERE document_id = ANY($1) ORDER BY created_at ASC",
            doc_ids,
        )
        for row in rows:
            timelines.setdefault(str(row["document_id"]), []).append(dict(row))
        for doc in docs:
            timelines.setdefault(doc["id"], [])
        return docs, timelines

    async def get_recent_documents(
        self, organization_id: Optional[str] = None, limit: int = 5
    ) -> tuple[list[dict], int]:
        limit = min(max(1, limit), 20)
        docs, total = await self.list_documents(
            organization_id=organization_id, page=1, per_page=limit
        )
        return docs, total

    async def get_document_events(
        self, document_id: str, organization_id: Optional[str] = None
    ) -> Optional[list[dict]]:
        doc = await self.get_document_by_id(document_id, organization_id=organization_id)
        if not doc:
            return None
        rows = await self.db.fetch(
            "SELECT * FROM document_events WHERE document_id = $1 ORDER BY created_at ASC",
            document_id,
        )
        return [dict(r) for r in rows]

    async def list_contract_templates(
        self, organization_id: Optional[str] = None
    ) -> list[dict]:
        """
        Global + org-scoped templates. Active, non-deleted.
        Global rows (organization_id IS NULL) shadow as defaults when no org
        row exists for a key; the DB already seeds globals.
        """
        rows = await self.db.fetch(
            """
            SELECT * FROM contract_templates
            WHERE deleted_at IS NULL AND is_active = 1
              AND (organization_id IS NULL OR organization_id = $1)
            ORDER BY template_key ASC, organization_id NULLS LAST, version DESC
            """,
            organization_id,
        )
        # Per-key dedup: prefer org row over global; keep highest version.
        seen: dict[str, dict] = {}
        for row in rows:
            key = str(row["template_key"])
            if key not in seen:
                seen[key] = dict(row)
        return list(seen.values())

    async def get_contract_template(
        self, template_id: str, organization_id: Optional[str] = None
    ) -> Optional[dict]:
        row = await self.db.fetchrow(
            """
            SELECT * FROM contract_templates
            WHERE id = $1 AND deleted_at IS NULL AND is_active = 1
              AND (organization_id IS NULL OR organization_id = $2)
            LIMIT 1
            """,
            template_id, organization_id,
        )
        return dict(row) if row else None

    async def get_contract_template_by_key(
        self, template_key: str, organization_id: Optional[str] = None
    ) -> Optional[dict]:
        row = await self.db.fetchrow(
            """
            SELECT * FROM contract_templates
            WHERE template_key = $1 AND deleted_at IS NULL AND is_active = 1
              AND (organization_id IS NULL OR organization_id = $2)
            ORDER BY organization_id NULLS LAST, version DESC
            LIMIT 1
            """,
            template_key, organization_id,
        )
        return dict(row) if row else None

    async def upsert_contract_template_defaults(
        self,
        *,
        template_key: str,
        organization_id: str,
        actor_id: Optional[str],
        label: Optional[str] = None,
        earnest_money: Optional[float] = None,
        closing_days: Optional[int] = None,
        due_diligence_days: Optional[int] = None,
        flip_days: Optional[int] = None,
    ) -> dict:
        """
        Upsert the per-org overlay for `template_key` (ADMIN-only).

        If an org row for this key already exists, merge the supplied
        defaults into its defaults_json; otherwise clone the global row's
        defaults and version bumps. Version increments on every write.
        """
        existing_org_row = await self.db.fetchrow(
            "SELECT * FROM contract_templates WHERE template_key = $1 AND organization_id = $2 AND deleted_at IS NULL LIMIT 1",
            template_key, organization_id,
        )
        if existing_org_row:
            try:
                defaults = json.loads(existing_org_row["defaults_json"] or "{}")
            except Exception:
                logger.exception(
                    "Malformed defaults_json for org template %s; using empty defaults",
                    template_key,
                )
                defaults = {}
            updates: dict[str, object] = {}
            if label is not None:
                updates["label"] = label
            if earnest_money is not None:
                defaults["earnest_money"] = earnest_money
            if closing_days is not None:
                defaults["closing_days"] = closing_days
            if due_diligence_days is not None:
                defaults["due_diligence_days"] = due_diligence_days
            if flip_days is not None:
                defaults["flip_days"] = flip_days
            set_clauses: list[str] = []
            params: list[object] = []
            param_idx = 1
            set_clauses.append(f"defaults_json = ${param_idx}")
            params.append(json.dumps(defaults))
            param_idx += 1
            if "label" in updates:
                set_clauses.append(f"label = ${param_idx}")
                params.append(updates["label"])
                param_idx += 1
            set_clauses.append(f"version = version + 1")
            set_clauses.append(f"updated_at = ${param_idx}")
            now_iso = datetime.now(timezone.utc).isoformat()
            params.append(now_iso)
            param_idx += 1
            params.append(existing_org_row["id"])
            row = await self.db.fetchrow(
                f"UPDATE contract_templates SET {', '.join(set_clauses)} WHERE id = ${param_idx} RETURNING *",
                *params,
            )
            return dict(row) if row else dict(existing_org_row)

        global_row = await self.db.fetchrow(
            "SELECT * FROM contract_templates WHERE template_key = $1 AND organization_id IS NULL AND deleted_at IS NULL LIMIT 1",
            template_key,
        )
        base_defaults: dict[str, object] = {}
        base_label = template_key
        if global_row:
            base_label = str(global_row["label"])
            try:
                base_defaults = json.loads(global_row["defaults_json"] or "{}")
            except Exception:
                logger.exception(
                    "Malformed defaults_json for global template %s; using empty defaults",
                    template_key,
                )
                base_defaults = {}
        if label is not None:
            base_label = label
        if earnest_money is not None:
            base_defaults["earnest_money"] = earnest_money
        if closing_days is not None:
            base_defaults["closing_days"] = closing_days
        if due_diligence_days is not None:
            base_defaults["due_diligence_days"] = due_diligence_days
        if flip_days is not None:
            base_defaults["flip_days"] = flip_days

        new_id = str(uuid.uuid4())
        now_iso = datetime.now(timezone.utc).isoformat()
        row = await self.db.fetchrow(
            """
            INSERT INTO contract_templates (
                id, organization_id, template_key, label, version,
                defaults_json, is_active, created_by, created_at, updated_at
            ) VALUES ($1,$2,$3,$4,1,$5,1,$6,$7,$7)
            RETURNING *
            """,
            new_id, organization_id, template_key, base_label,
            json.dumps(base_defaults), actor_id, now_iso,
        )
        return dict(row) if row else {"id": new_id, "organization_id": organization_id, "template_key": template_key, "label": base_label, "version": 1, "defaults_json": json.dumps(base_defaults), "is_active": 1, "created_at": now_iso, "updated_at": now_iso}

