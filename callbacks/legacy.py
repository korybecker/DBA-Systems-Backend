"""
backend/callbacks/legacy.py

Cohesive Phase 2C legacy callback-list transition, reconciliation, and admin
review behavior (REQUIREMENTS.md Phase 2C §16). Extracted from CallbackService
as a mixin; public methods remain on CallbackService via inheritance.
"""

from __future__ import annotations

import logging
import uuid
from typing import Any, Optional

from core.db import transaction
from core.phone import format_phone, phone_key
from communications.obligations import (
    ObligationConflict,
    ObligationForbidden,
    ObligationInvalid,
    ObligationNotFound,
    _now_iso,
)
from db.system_lists import (
    BUYER_CALLBACKS_LIST_ID,
    PROSPECT_CALLBACKS_LIST_ID,
    PROSPECT_CALLBACKS_UNKNOWN_LIST_ID,
)

logger = logging.getLogger(__name__)

AGENT_CALLBACKS_LIST_ID = "agent-callbacks-list"
LEGACY_CALLBACK_LIST_IDS: tuple[str, ...] = (
    AGENT_CALLBACKS_LIST_ID,
    BUYER_CALLBACKS_LIST_ID,
    PROSPECT_CALLBACKS_LIST_ID,
    PROSPECT_CALLBACKS_UNKNOWN_LIST_ID,
)


class LegacyReconciliationMixin:
    # ── Administrative legacy review ────────────────────────────────────

    def _require_management(self, ctx: dict) -> None:
        if not (ctx["is_admin"] or ctx.get("is_manager")):
            raise ObligationForbidden("Only managers or administrators can review legacy callback entries")

    async def list_legacy_review(
        self,
        current_user: dict,
        *,
        status_filter: str = "pending",
        page: int = 1,
        per_page: int = 25,
    ) -> dict:
        ctx = await self._ctx(current_user)
        self._require_management(ctx)
        page = max(1, int(page or 1))
        per_page = max(1, min(100, int(per_page or 25)))
        status_value = (status_filter or "pending").strip().lower()
        if status_value not in ("pending", "converted", "dismissed", "all"):
            raise ObligationInvalid("Unsupported legacy review status filter")
        where = ["(organization_id = $1 OR organization_id IS NULL)"]
        params: list[Any] = [ctx["organization_id"]]
        if status_value != "all":
            params.append(status_value)
            where.append(f"status = ${len(params)}")
        where_sql = " AND ".join(where)
        total_row = await self.db.fetchrow(
            f"SELECT COUNT(*)::INTEGER AS total FROM communication_legacy_review WHERE {where_sql}",
            *params,
        )
        total = int((total_row or {}).get("total") or 0)
        params.extend([per_page, (page - 1) * per_page])
        rows = await self.db.fetch(
            f"""
            SELECT r.* FROM communication_legacy_review r
            WHERE {where_sql}
            ORDER BY r.created_at ASC, r.id ASC
            LIMIT ${len(params) - 1} OFFSET ${len(params)}
            """,
            *params,
        )
        items = []
        for raw in rows or []:
            row = dict(raw)
            # Enrich with contact name/phone if missing.
            if row.get("entity_type") and row.get("entity_id"):
                try:
                    contact = await self._load_contact_for_association(
                        self.db, row["entity_type"], row["entity_id"],
                        row.get("organization_id") or ctx["organization_id"],
                    )
                    row["contact_name"] = row.get("contact_name") or contact.get("name")
                    row["contact_phone"] = row.get("contact_phone") or contact.get("phone")
                except Exception:
                    pass
            items.append(row)
        return {
            "items": items,
            "total": total,
            "page": page,
            "per_page": per_page,
            "pages": (total + per_page - 1) // per_page if total else 0,
        }


    async def _clear_legacy_list_pointer(
        self, conn, entity_type: str, entity_id: str, legacy_list_id: str
    ) -> None:
        """Clear only the scalar legacy list pointer, using static SQL per entity."""
        if entity_type == "lead":
            await conn.execute(
                "UPDATE leads SET list_id = NULL WHERE id = $1 AND list_id = $2",
                entity_id, legacy_list_id,
            )
        elif entity_type == "agent":
            await conn.execute(
                "UPDATE agents SET list_id = NULL WHERE id = $1 AND list_id = $2",
                entity_id, legacy_list_id,
            )
        elif entity_type == "buyer":
            await conn.execute(
                "UPDATE buyers SET list_id = NULL WHERE id = $1 AND list_id = $2",
                entity_id, legacy_list_id,
            )

    async def resolve_legacy_review(
        self, review_id: str, current_user: dict, *, action: str, contact_type=None, contact_id=None, notes=None
    ) -> dict:
        ctx = await self._ctx(current_user)
        self._require_management(ctx)
        actor_id = ctx["operator_id"]
        if action not in ("convert", "dismiss"):
            raise ObligationInvalid("Unsupported legacy review action")
        merged_into = None
        obligation_id = None
        async with transaction(self.db) as conn:
            row = await conn.fetchrow(
                """
                SELECT * FROM communication_legacy_review
                WHERE id = $1 AND (organization_id = $2 OR organization_id IS NULL)
                FOR UPDATE
                """,
                review_id, ctx["organization_id"],
            )
            if row is None:
                raise ObligationNotFound("Legacy review entry not found")
            entry = dict(row)
            if entry.get("status") != "pending":
                raise ObligationConflict("This legacy review entry was already resolved")
            now = _now_iso()
            org = entry.get("organization_id") or ctx["organization_id"]
            if action == "dismiss":
                # Remove only the legacy callback-list pointer; durable campaign
                # memberships and the underlying contact remain untouched.
                await self._clear_legacy_list_pointer(
                    conn, entry["entity_type"], entry["entity_id"], entry["legacy_list_id"]
                )
                await conn.execute(
                    """
                    UPDATE communication_legacy_review
                    SET status = 'dismissed', reviewed_by_operator_id = $2,
                        reviewed_at = $3, updated_at = $3,
                        evidence = CASE WHEN $4::TEXT IS NULL THEN evidence
                                        ELSE COALESCE(evidence || E'\n', '') || $4 END
                    WHERE id = $1
                    """,
                    review_id, actor_id, now, (notes or "").strip() or None,
                )
                return {"status": "dismissed", "review_id": review_id, "action": action}

            if not org:
                raise ObligationInvalid("Review entry has no organization context")
            target_type = contact_type or entry.get("entity_type")
            target_id = contact_id or entry.get("entity_id")
            if target_type not in ("lead", "agent", "buyer") or not target_id:
                raise ObligationInvalid("A valid contact is required to convert this legacy entry")
            contact = await self._load_contact_for_association(conn, target_type, target_id, org)
            phone_value = entry.get("contact_phone") or contact.get("phone")
            if not phone_key(phone_value):
                raise ObligationInvalid("This legacy entry has no usable phone evidence; dismiss it or correct the contact phone first")
            # Gather actual historical missed-call evidence for this contact,
            # preferring calls whose phone matches the legacy/contact number.
            pk = phone_key(phone_value)
            pk_match = await conn.fetch(
                """
                SELECT cl.id, cl.created_at, cl.contact_phone_key, cl.from_phone_key
                FROM call_logs cl
                WHERE cl.direction = 'inbound'
                  AND cl.organization_id = $1
                  AND (
                    (cl.lead_id = $2 AND $3 = 'lead')
                    OR (cl.agent_id = $2 AND $3 = 'agent')
                    OR (cl.buyer_id = $2 AND $3 = 'buyer')
                  )
                  AND cl.provider_status IS DISTINCT FROM 'completed'
                  AND COALESCE(cl.answered_at, '') = ''
                  AND (
                    COALESCE(cl.contact_phone_key, cl.from_phone_key, '') = ''
                    OR COALESCE(cl.contact_phone_key, cl.from_phone_key, '') = $4
                  )
                ORDER BY cl.created_at ASC
                """,
                org, target_id, target_type, pk,
            )
            missed_ids = [str(r["id"]) for r in pk_match or []]
            latest_missed = (
                str(pk_match[-1]["created_at"]) if pk_match else entry.get("latest_missed_at")
            )
            owner_id = contact.get("owner_operator_id")
            source_id = missed_ids[-1] if missed_ids else review_id
            source_type = "call_log" if missed_ids else "legacy_list_entry"
            result = await self._create_or_merge_callback_on_conn(
                conn,
                organization_id=org,
                phone=pk,
                contact_type=target_type,
                contact_id=target_id,
                context_key=f"{target_type}:{target_id}",
                owner_operator_id=owner_id,
                assignment_source="relationship_owner",
                source_type=source_type,
                source_id=source_id,
                source_role="manual",
                occurred_at=latest_missed or entry.get("created_at") or now,
                origin="legacy_callback_list",
                actor_id=actor_id,
                metadata={
                    "legacy_list_id": entry.get("legacy_list_id"),
                    "legacy_review_id": review_id,
                    "historical_missed_call_count": len(missed_ids),
                },
            )
            if result.get("skipped"):
                raise ObligationConflict("This number is excluded from actionable callback creation by classification")
            obligation_id = result["obligation_id"]
            merged_into = obligation_id if not result.get("created") else None
            # Link all matching historical missed calls as sources (phones and
            # entity IDs are the actual evidence; no fabricated events).
            ob = await self._get_obligation(conn, obligation_id, org)
            for cl in pk_match or []:
                inserted = await self._link_source(
                    conn, ob,
                    source_type="call_log", source_id=str(cl["id"]),
                    source_role="missed_call",
                    occurred_at=str(cl["created_at"]),
                    actor_id=actor_id,
                )
                if inserted:
                    await self._event(
                        conn, ob, "source_linked", actor_id,
                        from_state="needs_callback" if result.get("created") else None,
                        to_state=None, source_type="call_log",
                        source_id=str(cl["id"]), reason="legacy_reconciliation",
                    )
            await self._recompute_source_aggregates(conn, obligation_id, org)
            # Ensure first attention reflects the earliest historical miss if
            # that is earlier than the creation timestamp.
            if pk_match:
                earliest = str(pk_match[0]["created_at"])
                await conn.execute(
                    """
                    UPDATE communication_obligations
                    SET first_required_attention_at = LEAST(first_required_attention_at, $2),
                        first_source_at = LEAST(COALESCE(first_source_at, $2), $2),
                        last_source_at = GREATEST(COALESCE(last_source_at, $2), $2)
                    WHERE id = $1
                    """,
                    obligation_id, earliest,
                )
            if notes and notes.strip():
                await self._add_note_internal(conn, ob, notes.strip(), actor_id)
            await conn.execute(
                """
                UPDATE communication_legacy_review
                SET organization_id = $2, status = 'converted',
                    reviewed_by_operator_id = $3, reviewed_at = $4,
                    obligation_id = $5, updated_at = $4,
                    evidence = CASE WHEN $6::TEXT IS NULL THEN evidence
                                    ELSE COALESCE(evidence || E'\n', '') || $6 END
                WHERE id = $1
                """,
                review_id, org, actor_id, now, obligation_id, (notes or "").strip() or None,
            )
        if obligation_id:
            try:
                fresh = await self._get_obligation(self.db, obligation_id, ctx["organization_id"])
                await self.notify_inbound_callback(
                    {
                        "obligation_id": obligation_id,
                        "created": merged_into is None,
                        "restricted": (await self.restriction_info_for_obligation(self.db, fresh))["is_restricted"],
                    },
                    source_role="legacy_reconciliation",
                )
            except Exception:
                logger.exception("Legacy conversion notification failed for %s", obligation_id)
        return {
            "status": "converted",
            "review_id": review_id,
            "obligation_id": obligation_id,
            "action": action,
            "merged": merged_into is not None,
        }






    # ── Legacy reconciliation (Phase 2C activation) ─────────────────────

    async def _upsert_legacy_review(
        self,
        conn,
        *,
        organization_id: Optional[str],
        legacy_list_id: Optional[str],
        entity_type: Optional[str],
        entity_id: Optional[str],
        contact_name: Optional[str],
        contact_phone: Optional[str],
        latest_missed_at: Optional[str],
        reason: str,
        status: str = "pending",
        evidence: Optional[str] = None,
        obligation_id: Optional[str] = None,
        reviewer_id: Optional[str] = None,
    ) -> None:
        now = _now_iso()
        existing = await conn.fetchrow(
            """
            SELECT id FROM communication_legacy_review
            WHERE COALESCE(organization_id, '') = COALESCE($1, '')
              AND COALESCE(legacy_list_id, '') = COALESCE($2, '')
              AND COALESCE(entity_type, '') = COALESCE($3, '')
              AND COALESCE(entity_id, '') = COALESCE($4, '')
              AND reason = $5
            LIMIT 1
            """,
            organization_id, legacy_list_id, entity_type, entity_id, reason,
        )
        if existing:
            await conn.execute(
                """
                UPDATE communication_legacy_review
                SET contact_name = COALESCE($2, contact_name),
                    contact_phone = COALESCE($3, contact_phone),
                    latest_missed_at = COALESCE($4, latest_missed_at),
                    status = $5,
                    evidence = CASE WHEN $6::TEXT IS NULL THEN evidence
                                    ELSE COALESCE(evidence || E'\n', '') || $6 END,
                    obligation_id = COALESCE($7, obligation_id),
                    reviewed_by_operator_id = COALESCE($8, reviewed_by_operator_id),
                    reviewed_at = CASE WHEN $5 <> 'pending' THEN $9 ELSE reviewed_at END,
                    updated_at = $9
                WHERE id = $1
                """,
                existing["id"], contact_name, contact_phone, latest_missed_at,
                status, evidence, obligation_id, reviewer_id, now,
            )
        else:
            await conn.execute(
                """
                INSERT INTO communication_legacy_review (
                    id, organization_id, legacy_list_id, entity_type, entity_id,
                    contact_name, contact_phone, latest_missed_at, reason, status,
                    evidence, obligation_id, reviewed_by_operator_id, reviewed_at,
                    created_at, updated_at
                ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$15)
                """,
                str(uuid.uuid4()), organization_id, legacy_list_id, entity_type,
                entity_id, contact_name, contact_phone, latest_missed_at, reason,
                status, evidence, obligation_id, reviewer_id,
                now if reviewer_id else None, now,
            )

    async def reconcile_legacy_callbacks(self, *, apply: bool = False) -> dict:
        """Idempotent legacy callback reconciliation for Phase 2C activation.

        Converts entries with reliable historical missed-call/phone evidence,
        records ambiguous entries in communication_legacy_review, cleans
        addressed entries, and clears legacy callback-list pointers in favor of
        Calls. Campaign memberships and contact rows are preserved.
        Dry-run makes no writes.
        """
        callback_lists = list(LEGACY_CALLBACK_LIST_IDS)
        conn = self.db
        summary = {
            "dry_run": not apply,
            "candidates": 0,
            "converted": 0,
            "merged": 0,
            "already_open": 0,
            "addressed_cleaned": 0,
            "review_created": 0,
            "skipped": 0,
            "samples": [],
        }
        rows = await conn.fetch(
            """
            SELECT 'lead'::TEXT AS entity_type, l.id AS id, l.organization_id AS organization_id,
                   COALESCE(NULLIF(l.owner_name, ''), l.address) AS contact_name,
                   l.owner_phone AS contact_phone, l.owner_phone_key AS phone_key,
                   COALESCE(NULLIF(l.assigned_representative_id, ''), la.owner_operator_id) AS owner_operator_id,
                   l.list_id AS legacy_list_id
            FROM leads l
            LEFT JOIN agents la ON la.id = l.agent_id
            WHERE l.list_id = ANY($1::TEXT[])
            UNION ALL
            SELECT 'agent'::TEXT, id, organization_id, full_name,
                   phone, phone_key, owner_operator_id, list_id
            FROM agents WHERE list_id = ANY($1::TEXT[])
            UNION ALL
            SELECT 'buyer'::TEXT, id, organization_id, full_name,
                   phone, phone_key, assigned_representative_id, list_id
            FROM buyers WHERE list_id = ANY($1::TEXT[])
            ORDER BY entity_type, id
            """,
            callback_lists,
        )
        for raw in rows or []:
            entry = dict(raw)
            summary["candidates"] += 1
            entity_type = entry["entity_type"]
            entity_id = str(entry["id"])
            legacy_list_id = entry["legacy_list_id"]
            org = entry.get("organization_id")
            async def _run_entry(target_conn) -> None:
                nonlocal summary
                contact_phone = entry.get("contact_phone")
                pk = phone_key(contact_phone) or entry.get("phone_key")
                if not org or not pk:
                    reason = "legacy_list_organization_missing" if not org else "legacy_list_phone_missing"
                    summary["review_created"] += 1
                    if len(summary["samples"]) < 25:
                        summary["samples"].append({
                            "entity_type": entity_type, "entity_id": entity_id,
                            "outcome": "review", "reason": reason,
                        })
                    if apply:
                        await self._upsert_legacy_review(
                            target_conn, organization_id=org, legacy_list_id=legacy_list_id,
                            entity_type=entity_type, entity_id=entity_id,
                            contact_name=entry.get("contact_name"), contact_phone=contact_phone,
                            latest_missed_at=None, reason=reason,
                            evidence="Legacy callback-list entry missing usable organization/phone.",
                        )
                    return

                # Gather actual contact phone keys (primary/secondary/manual
                # associations) for evidence matching, while always using the
                # historical call phone as the obligation phone evidence.
                contact = await self._load_contact_for_association(
                    target_conn, entity_type, entity_id, org
                )
                phones = set(await self._load_contact_phones(target_conn, entity_type, entity_id))
                if pk:
                    phones.add(pk)
                assoc_rows = await target_conn.fetch(
                    """
                    SELECT phone_key FROM contact_phone_associations
                    WHERE organization_id = $1 AND entity_type = $2
                      AND entity_id = $3 AND deleted_at IS NULL
                    """,
                    org, entity_type, entity_id,
                )
                phones.update(str(r["phone_key"]) for r in assoc_rows or [] if r.get("phone_key"))
                phones = {p for p in phones if p}

                # Historical missed calls: explicit entity linkage OR actual
                # matched phone evidence (including secondary numbers).
                missed_rows = await target_conn.fetch(
                    """
                    SELECT cl.id, cl.created_at, cl.contact_phone, cl.contact_phone_key,
                           cl.from_phone_key, cl.provider_status, cl.answered_at,
                           cl.duration
                    FROM call_logs cl
                    WHERE cl.direction = 'inbound'
                      AND cl.organization_id = $1
                      AND cl.answered_at IS NULL
                      AND cl.answered_by_operator_id IS NULL
                      AND COALESCE(cl.duration, 0) = 0
                      AND COALESCE(cl.provider_status, '') <> 'completed'
                      AND (
                            ($2 = 'lead' AND cl.lead_id = $3)
                         OR ($2 = 'agent' AND cl.agent_id = $3)
                         OR ($2 = 'buyer' AND cl.buyer_id = $3)
                         OR COALESCE(cl.contact_phone_key, cl.from_phone_key, '') = ANY($4::TEXT[])
                      )
                    ORDER BY cl.created_at ASC
                    """,
                    org, entity_type, entity_id, list(phones),
                )
                missed = []
                phone_evidence: set[str] = set()
                for r in missed_rows or []:
                    row = dict(r)
                    call_pk = phone_key(row.get("contact_phone")) or row.get("contact_phone_key") or row.get("from_phone_key")
                    missed.append(row)
                    if call_pk:
                        phone_evidence.add(str(call_pk))
                latest_missed = str(missed[-1]["created_at"]) if missed else None

                # Addressed after latest miss? Check answered call/meaningful
                # activity for this entity/phone set after the last miss.
                addressed = False
                if missed:
                    addressed_row = await target_conn.fetchrow(
                        """
                        SELECT cl.id FROM call_logs cl
                        WHERE cl.organization_id = $1
                          AND cl.direction = 'inbound'
                          AND cl.created_at > $2
                          AND (
                              cl.answered_at IS NOT NULL
                              OR COALESCE(cl.provider_status, '') = 'completed'
                              OR COALESCE(cl.duration, 0) > 0
                          )
                          AND (
                                ($3 = 'lead' AND cl.lead_id = $4)
                             OR ($3 = 'agent' AND cl.agent_id = $4)
                             OR ($3 = 'buyer' AND cl.buyer_id = $4)
                             OR COALESCE(cl.contact_phone_key, cl.from_phone_key, '') = ANY($5::TEXT[])
                          )
                        LIMIT 1
                        """,
                        org, latest_missed, entity_type, entity_id, list(phones),
                    )
                    addressed = addressed_row is not None
                if not missed:
                    # No missed evidence: if answered history exists it was
                    # already addressed; otherwise ambiguous manual list entry.
                    answered_row = await target_conn.fetchrow(
                        """
                        SELECT cl.id FROM call_logs cl
                        WHERE cl.organization_id = $1
                          AND cl.direction = 'inbound'
                          AND (
                              cl.answered_at IS NOT NULL
                              OR COALESCE(cl.provider_status, '') = 'completed'
                              OR COALESCE(cl.duration, 0) > 0
                          )
                          AND (
                                ($2 = 'lead' AND cl.lead_id = $3)
                             OR ($2 = 'agent' AND cl.agent_id = $3)
                             OR ($2 = 'buyer' AND cl.buyer_id = $3)
                             OR COALESCE(cl.contact_phone_key, cl.from_phone_key, '') = ANY($4::TEXT[])
                          )
                        LIMIT 1
                        """,
                        org, entity_type, entity_id, list(phones),
                    )
                    addressed = answered_row is not None
                if addressed:
                    summary["addressed_cleaned"] += 1
                    if len(summary["samples"]) < 25:
                        summary["samples"].append({
                            "entity_type": entity_type, "entity_id": entity_id,
                            "outcome": "addressed_cleaned",
                        })
                    if apply:
                        await self._clear_legacy_list_pointer(
                            target_conn, entity_type, entity_id, legacy_list_id
                        )
                        await self._upsert_legacy_review(
                            target_conn, organization_id=org, legacy_list_id=legacy_list_id,
                            entity_type=entity_type, entity_id=entity_id,
                            contact_name=entry.get("contact_name") or contact.get("name"),
                            contact_phone=contact_phone, latest_missed_at=latest_missed,
                            reason="legacy_already_addressed", status="dismissed",
                            evidence="Entry had later answered/meaningful communication; cleaned.",
                        )
                    return

                if not missed:
                    summary["review_created"] += 1
                    if len(summary["samples"]) < 25:
                        summary["samples"].append({
                            "entity_type": entity_type, "entity_id": entity_id,
                            "outcome": "review", "reason": "legacy_list_without_missed_call",
                        })
                    if apply:
                        await self._upsert_legacy_review(
                            target_conn, organization_id=org, legacy_list_id=legacy_list_id,
                            entity_type=entity_type, entity_id=entity_id,
                            contact_name=entry.get("contact_name") or contact.get("name"),
                            contact_phone=contact_phone, latest_missed_at=None,
                            reason="legacy_list_without_missed_call",
                            evidence="No reliable missed-call evidence found for this legacy callback entry.",
                        )
                    return

                if len(phone_evidence) > 1:
                    summary["review_created"] += 1
                    if len(summary["samples"]) < 25:
                        summary["samples"].append({
                            "entity_type": entity_type, "entity_id": entity_id,
                            "outcome": "review", "reason": "legacy_secondary_phone_evidence",
                            "phones": sorted(phone_evidence),
                        })
                    if apply:
                        await self._upsert_legacy_review(
                            target_conn, organization_id=org, legacy_list_id=legacy_list_id,
                            entity_type=entity_type, entity_id=entity_id,
                            contact_name=entry.get("contact_name") or contact.get("name"),
                            contact_phone=contact_phone, latest_missed_at=latest_missed,
                            reason="legacy_secondary_phone_evidence",
                            evidence=f"Missed-call history spans multiple phones: {sorted(phone_evidence)}",
                        )
                    return

                actual_phone_key = next(iter(phone_evidence)) if phone_evidence else pk
                owner_id = contact.get("owner_operator_id") or entry.get("owner_operator_id")
                existing_open = await target_conn.fetchrow(
                    """
                    SELECT id FROM communication_obligations
                    WHERE organization_id = $1 AND phone_key = $2
                      AND context_key = $3 AND kind = 'callback'
                      AND state IN ('needs_callback', 'scheduled')
                    LIMIT 1
                    """,
                    org, actual_phone_key, f"{entity_type}:{entity_id}",
                )
                if existing_open:
                    summary["already_open"] += 1
                    if len(summary["samples"]) < 25:
                        summary["samples"].append({
                            "entity_type": entity_type, "entity_id": entity_id,
                            "outcome": "already_open", "obligation_id": existing_open["id"],
                        })
                    if apply:
                        # Ensure all evidence is linked, clear legacy list pointer.
                        ob = await self._get_obligation(target_conn, existing_open["id"], org)
                        for m in missed:
                            await self._link_source(
                                target_conn, ob, source_type="call_log", source_id=str(m["id"]),
                                source_role="missed_call", occurred_at=str(m["created_at"]),
                                actor_id=None,
                            )
                        await self._recompute_source_aggregates(target_conn, ob["id"], org)
                        await self._clear_legacy_list_pointer(
                            target_conn, entity_type, entity_id, legacy_list_id
                        )
                        await self._upsert_legacy_review(
                            target_conn, organization_id=org, legacy_list_id=legacy_list_id,
                            entity_type=entity_type, entity_id=entity_id,
                            contact_name=entry.get("contact_name") or contact.get("name"),
                            contact_phone=contact_phone, latest_missed_at=latest_missed,
                            reason="legacy_list_ambiguous", status="converted",
                            evidence="Reconciled into an existing open callback obligation.",
                            obligation_id=existing_open["id"],
                        )
                    return

                if not apply:
                    summary["converted"] += 1
                    if len(summary["samples"]) < 25:
                        summary["samples"].append({
                            "entity_type": entity_type, "entity_id": entity_id,
                            "outcome": "convert", "phone_key": actual_phone_key,
                            "missed_count": len(missed),
                            "latest_missed_at": latest_missed,
                        })
                    return

                result = await self._create_or_merge_callback_on_conn(
                    target_conn,
                    organization_id=org,
                    phone=format_phone(actual_phone_key) or actual_phone_key,
                    contact_type=entity_type,
                    contact_id=entity_id,
                    context_key=f"{entity_type}:{entity_id}",
                    owner_operator_id=owner_id,
                    assignment_source="relationship_owner",
                    source_type="call_log",
                    source_id=str(missed[0]["id"]),
                    source_role="missed_call",
                    occurred_at=str(missed[0]["created_at"]),
                    origin="legacy_callback_list",
                    metadata={
                        "legacy_list_id": legacy_list_id,
                        "historical_missed_call_count": len(missed),
                        "reconciliation": "phase2c",
                    },
                )
                if result.get("skipped"):
                    summary["skipped"] += 1
                    return
                ob = await self._get_obligation(target_conn, result["obligation_id"], org)
                for m in missed[1:]:
                    inserted = await self._link_source(
                        target_conn, ob, source_type="call_log", source_id=str(m["id"]),
                        source_role="missed_call", occurred_at=str(m["created_at"]),
                        actor_id=None,
                    )
                    if inserted:
                        await self._event(
                            target_conn, ob, "source_linked", None,
                            from_state=ob["state"], to_state=ob["state"],
                            source_type="call_log", source_id=str(m["id"]),
                            reason="legacy_reconciliation",
                        )
                await self._recompute_source_aggregates(target_conn, ob["id"], org)
                await target_conn.execute(
                    """
                    UPDATE communication_obligations
                    SET first_required_attention_at = LEAST(first_required_attention_at, $2),
                        first_source_at = LEAST(COALESCE(first_source_at, $2), $2),
                        last_source_at = GREATEST(COALESCE(last_source_at, $2), $2)
                    WHERE id = $1
                    """,
                    ob["id"], str(missed[0]["created_at"]),
                )
                await self._clear_legacy_list_pointer(
                    target_conn, entity_type, entity_id, legacy_list_id
                )
                await self._upsert_legacy_review(
                    target_conn, organization_id=org, legacy_list_id=legacy_list_id,
                    entity_type=entity_type, entity_id=entity_id,
                    contact_name=entry.get("contact_name") or contact.get("name"),
                    contact_phone=contact_phone, latest_missed_at=latest_missed,
                    reason="legacy_list_ambiguous", status="converted",
                    evidence=f"Converted from {len(missed)} historical missed-call record(s) using phone {actual_phone_key}.",
                    obligation_id=ob["id"],
                )
                if result.get("created"):
                    summary["converted"] += 1
                    outcome = "convert"
                else:
                    summary["merged"] += 1
                    outcome = "merge"
                if len(summary["samples"]) < 25:
                    summary["samples"].append({
                        "entity_type": entity_type, "entity_id": entity_id,
                        "outcome": outcome, "obligation_id": ob["id"],
                        "missed_count": len(missed),
                    })

            if apply:
                async with transaction(self.db) as entry_conn:
                    await _run_entry(entry_conn)
            else:
                await _run_entry(conn)
        return summary

