"""
backend/callbacks/reservations.py

Phase 2C universal phone/contact reservation coordination
(REQUIREMENTS.md Phase 2C §15). Used by callback returns, ordinary direct
manual dialing, campaign queue allocation, inbound answer protection, call-end
webhooks, and authorized management stale-reservation release.

Reservation lifecycle:
  active + confirmed_at NULL + call_sid NULL  -> unused/held before customer leg
  active + confirmed_at set + call_sid set    -> established dialing/live call
  released                                    -> freed; reason/actor recorded

Frontend/disconnect/unused-release requests may only free the first state.
Confirmed live calls are released by provider call-end webhooks or by an
audited management stale release after expiry with no active call session.
"""

from __future__ import annotations

import logging
import uuid
from datetime import datetime, timedelta, timezone
from typing import Any, Optional

from communications.obligations import (
    ObligationConflict,
    ObligationForbidden,
    ObligationInvalid,
    ObligationNotFound,
    _now_iso,
)
from core.db import transaction
from core.deps import ROLE_ADMIN
from core.phone import format_phone, phone_key

logger = logging.getLogger(__name__)

DEFAULT_RESERVATION_TTL_SECONDS = 180
CONFIRMED_CALL_RESERVATION_SECONDS = 4 * 60 * 60

_PURPOSE_LABELS = {
    "callback": "returning this callback",
    "inbound": "handling an inbound call",
    "campaign": "dialing this contact from a campaign",
    "direct": "on a direct call",
    "contact": "calling this contact",
}

_VALID_ENTITY_TYPES = ("lead", "agent", "buyer")


class ReservationService:
    def __init__(self, db):
        self.db = db

    @staticmethod
    def _utc_after(seconds: int) -> str:
        return (datetime.now(timezone.utc) + timedelta(seconds=seconds)).isoformat()

    async def release_expired(self, conn, organization_id: Optional[str] = None) -> None:
        """Release expired unused holds and demonstrably stale confirmed holds.

        Never releases a confirmed call that still has an active call session
        or inbound occupancy lock, regardless of the short TTL.
        """
        now = _now_iso()
        await conn.execute(
            "DELETE FROM operator_call_occupancy WHERE expires_at IS NOT NULL AND expires_at <= $1",
            now,
        )
        await conn.execute(
            """
            WITH candidates AS (
                SELECT cr.id,
                       cl.id AS call_log_id,
                       cl.outbound_dispatch_state AS dispatch_state
                FROM contact_reservations cr
                LEFT JOIN call_logs cl
                  ON cl.outbound_dispatch_reservation_id = cr.id
                  OR (
                      cl.outbound_dispatch_reservation_id IS NULL
                      AND cr.initiation_call_sid IS NOT NULL
                      AND cl.call_sid = cr.initiation_call_sid
                  )
                WHERE cr.status = 'active' AND cr.confirmed_at IS NULL
                  AND cr.expires_at IS NOT NULL AND cr.expires_at <= $1
                  AND ($2::TEXT IS NULL OR cr.organization_id = $2)
            ),
            transitioned AS (
                UPDATE call_logs cl
                SET outbound_dispatch_state = 'interrupted',
                    outbound_dispatch_interrupted_at = COALESCE(cl.outbound_dispatch_interrupted_at, $1),
                    outbound_dispatch_failure_reason = 'interrupted_dispatch'
                FROM candidates c
                WHERE cl.id = c.call_log_id
                  AND cl.outbound_dispatch_state = 'dispatching'
                RETURNING cl.id
            ),
            released AS (
                UPDATE contact_reservations cr
                SET status = 'released', released_at = $1, release_reason = 'expired',
                    initiation_call_sid = NULL, initiation_started_at = NULL
                WHERE cr.id IN (
                    SELECT c.id
                    FROM candidates c
                    WHERE c.call_log_id IS NULL
                       OR c.dispatch_state IS NULL
                       OR c.dispatch_state IN ('failed', 'initiating')
                )
                RETURNING cr.id
            )
            UPDATE call_logs cl
            SET outbound_dispatch_state = 'failed',
                outbound_dispatch_failed_at = $1,
                outbound_dispatch_failure_reason = 'expired_before_dispatch'
            FROM candidates c
            WHERE cl.id = c.call_log_id
              AND cl.outbound_dispatch_state = 'initiating'
              AND c.id IN (SELECT id FROM released)
            """,
            now, organization_id,
        )
        await conn.execute(
            """
            UPDATE contact_reservations cr
            SET status = 'released', released_at = $1,
                release_reason = 'expired_after_call_end'
            WHERE cr.status = 'active' AND cr.confirmed_at IS NOT NULL
              AND cr.expires_at IS NOT NULL AND cr.expires_at <= $1
              AND ($2::TEXT IS NULL OR cr.organization_id = $2)
              AND NOT EXISTS (
                  SELECT 1 FROM active_call_sessions s
                  WHERE s.agent_call_sid = cr.call_sid
                    AND s.status = 'active' AND s.deleted_at IS NULL
              )
              AND NOT EXISTS (
                  SELECT 1 FROM operator_call_occupancy oc
                  WHERE oc.call_sid = cr.call_sid AND oc.expires_at > $1
              )
            """,
            now, organization_id,
        )

    async def _holder_name(self, conn, operator_id: Optional[str]) -> str:
        if not operator_id:
            return "another employee"
        row = await conn.fetchrow(
            """
            SELECT COALESCE(NULLIF(TRIM(CONCAT_WS(' ', first_name, last_name)), ''), username) AS name
            FROM operators WHERE id = $1
            """,
            operator_id,
        )
        return (row or {}).get("name") or "another employee"

    @staticmethod
    def _conflict_message(holder_name: str, purpose: Optional[str]) -> str:
        label = _PURPOSE_LABELS.get(purpose or "contact", "handling this contact")
        return f"{holder_name} is currently {label}. Refresh to see the latest state."

    async def _find_active_rows(
        self,
        conn,
        *,
        organization_id: Optional[str],
        pk: Optional[str],
        entity_type: Optional[str],
        entity_id: Optional[str],
        for_update: bool = False,
    ) -> list[dict]:
        etype = entity_type if entity_type in _VALID_ENTITY_TYPES else None
        eid = str(entity_id) if etype and entity_id else None
        rows = await conn.fetch(
            f"""
            SELECT * FROM contact_reservations
            WHERE status = 'active'
              AND COALESCE(organization_id, '') = COALESCE($1, '')
              AND (
                  ($2::TEXT IS NOT NULL AND phone_key = $2)
                  OR ($3::TEXT IS NOT NULL AND entity_type = $3 AND entity_id = $4)
              )
            ORDER BY confirmed_at NULLS LAST, acquired_at ASC
            {'FOR UPDATE' if for_update else ''}
            """,
            organization_id, pk, etype, eid,
        )
        return [dict(r) for r in rows or []]

    async def _find_active(
        self,
        conn,
        *,
        organization_id: Optional[str],
        pk: Optional[str],
        entity_type: Optional[str],
        entity_id: Optional[str],
        for_update: bool = False,
    ) -> Optional[dict]:
        rows = await self._find_active_rows(
            conn, organization_id=organization_id, pk=pk,
            entity_type=entity_type, entity_id=entity_id,
            for_update=for_update,
        )
        return rows[0] if rows else None

    async def begin_outbound_initiation(
        self,
        *,
        organization_id: Optional[str],
        operator_id: str,
        phone: Optional[str],
        call_sid: str,
        entity_type: Optional[str] = None,
        entity_id: Optional[str] = None,
        purpose: str = "direct",
        obligation_id: Optional[str] = None,
        ttl_seconds: int = DEFAULT_RESERVATION_TTL_SECONDS,
    ) -> dict:
        """Atomically acquire/transition a reservation for ONE provider initiation.

        Must be called before the provider customer leg is created. The short DB
        transaction ends before external provider calls. A reservation can be
        claimed for initiation only once; competing requests (including the same
        operator) get conflict, unless they are an idempotent duplicate for the
        same provider/agent `call_sid`, which returns duplicate/already_confirmed
        without initiating another leg. Campaign/prepare holds transition cleanly
        for their owner; failed provider initiation releases the hold separately.
        """
        pk = phone_key(phone) if phone else None
        if not pk and not (entity_type in _VALID_ENTITY_TYPES and entity_id):
            raise ObligationInvalid("A phone number or contact is required to reserve dialing")
        if not operator_id:
            raise ObligationForbidden("An active operator is required to reserve dialing")
        if not call_sid:
            raise ObligationInvalid("A provider/agent call SID is required to begin dialing")
        etype = entity_type if entity_type in _VALID_ENTITY_TYPES else None
        eid = str(entity_id) if etype and entity_id else None

        async def _run() -> dict:
            async with transaction(self.db) as conn:
                await self.release_expired(conn, organization_id)
                rows = await self._find_active_rows(
                    conn, organization_id=organization_id, pk=pk,
                    entity_type=etype, entity_id=eid, for_update=True,
                )
                now = _now_iso()
                expires = self._utc_after(ttl_seconds)
                if rows:
                    # Confirmed active calls are preserved. Only exact duplicate
                    # provider requests for the same call_sid are idempotent.
                    confirmed_rows = [r for r in rows if r.get("confirmed_at")]
                    if confirmed_rows:
                        for r in confirmed_rows:
                            if r.get("call_sid") == call_sid:
                                return {"status": "already_confirmed", "reservation": r}
                        holder = await self._holder_name(conn, confirmed_rows[0].get("operator_id"))
                        raise ObligationConflict(
                            self._conflict_message(holder, confirmed_rows[0].get("purpose"))
                        )
                    initiating_rows = [r for r in rows if r.get("initiation_call_sid")]
                    if initiating_rows:
                        for r in initiating_rows:
                            if r.get("initiation_call_sid") == call_sid:
                                return {"status": "duplicate_in_progress", "reservation": r}
                        holder = await self._holder_name(conn, initiating_rows[0].get("operator_id"))
                        raise ObligationConflict(
                            self._conflict_message(holder, initiating_rows[0].get("purpose"))
                        )
                    # Unused reservations: only the owning operator can transition
                    # a compatible campaign/direct/contact hold or its callback hold.
                    for r in rows:
                        same_phone = not r.get("phone_key") or not pk or r.get("phone_key") == pk
                        same_entity = bool(
                            etype and r.get("entity_type") == etype
                            and str(r.get("entity_id") or "") == str(eid)
                        )
                        same_obligation = bool(
                            obligation_id and r.get("obligation_id") == obligation_id
                        )
                        compatible_purpose = (
                            not obligation_id
                            and r.get("purpose") in ("campaign", "direct", "contact")
                        )
                        if (
                            r.get("operator_id") == operator_id
                            and same_phone
                            and (same_obligation or compatible_purpose or same_entity)
                        ):
                            updated = await conn.fetchrow(
                                """
                                UPDATE contact_reservations
                                SET initiation_call_sid = $2,
                                    initiation_started_at = $3,
                                    expires_at = $4,
                                    phone_key = COALESCE(phone_key, $5),
                                    purpose = CASE
                                        WHEN $6::TEXT IS NOT NULL THEN $7
                                        ELSE purpose END,
                                    obligation_id = COALESCE($6, obligation_id)
                                WHERE id = $1 AND status = 'active'
                                  AND confirmed_at IS NULL
                                  AND initiation_call_sid IS NULL
                                RETURNING *
                                """,
                                r["id"], call_sid, now, expires, pk,
                                obligation_id, purpose,
                            )
                            if updated is None:
                                raise ObligationConflict(
                                    "This reservation is already being initiated by another request"
                                )
                            return {"status": "initiated", "reservation": dict(updated)}
                    holder = await self._holder_name(conn, rows[0].get("operator_id"))
                    raise ObligationConflict(
                        self._conflict_message(holder, rows[0].get("purpose"))
                    )

                row = await conn.fetchrow(
                    """
                    INSERT INTO contact_reservations (
                        id, organization_id, entity_type, entity_id, phone_key,
                        operator_id, call_sid, status, acquired_at, expires_at,
                        purpose, obligation_id, initiation_call_sid,
                        initiation_started_at
                    ) VALUES ($1,$2,$3,$4,$5,$6,NULL,'active',$7,$8,$9,$10,$11,$7)
                    RETURNING *
                    """,
                    str(uuid.uuid4()), organization_id, etype, eid, pk,
                    operator_id, now, expires, purpose, obligation_id, call_sid,
                )
                return {"status": "initiated", "reservation": dict(row)}

        # A concurrent first-time insert may race on the unique active-phone /
        # entity index; retry once after the winning transaction commits so the
        # loser sees duplicate/already-confirmed or conflict deterministically.
        try:
            return await _run()
        except Exception as exc:
            if "unique" not in str(exc).lower() and "duplicate" not in str(exc).lower():
                raise
            return await _run()

    async def acquire_outbound(
        self,
        *,
        organization_id: Optional[str],
        operator_id: str,
        phone: Optional[str],
        entity_type: Optional[str] = None,
        entity_id: Optional[str] = None,
        purpose: str = "direct",
        obligation_id: Optional[str] = None,
        conn=None,
        ttl_seconds: int = DEFAULT_RESERVATION_TTL_SECONDS,
    ) -> dict:
        """Atomically check/acquire phone + entity reservations before dialing.

        Callers must call this before initiating the provider customer leg.
        Reuses a compatible unused same-operator reservation (campaign queue
        reservation or callback prepare hold); conflicts with anyone else.
        """
        pk = phone_key(phone) if phone else None
        if not pk and not (entity_type in _VALID_ENTITY_TYPES and entity_id):
            raise ObligationInvalid("A phone number or contact is required to reserve dialing")
        if not operator_id:
            raise ObligationForbidden("An active operator is required to reserve dialing")
        etype = entity_type if entity_type in _VALID_ENTITY_TYPES else None
        eid = str(entity_id) if etype and entity_id else None

        async def _run(target_conn) -> dict:
            await self.release_expired(target_conn, organization_id)
            existing = await self._find_active(
                target_conn,
                organization_id=organization_id,
                pk=pk,
                entity_type=etype,
                entity_id=eid,
            )
            now = _now_iso()
            expires = self._utc_after(ttl_seconds)
            if existing:
                same_entity = (
                    etype
                    and existing.get("entity_type") == etype
                    and str(existing.get("entity_id") or "") == str(eid)
                )
                same_obligation = bool(
                    obligation_id and existing.get("obligation_id") == obligation_id
                )
                same_operator_unused = (
                    existing.get("operator_id") == operator_id
                    and existing.get("confirmed_at") is None
                    and not existing.get("call_sid")
                    and not existing.get("initiation_call_sid")
                )
                same_phone = (
                    not existing.get("phone_key")
                    or not pk
                    or existing.get("phone_key") == pk
                )
                compatible_purpose = (
                    not obligation_id
                    and existing.get("purpose") in ("campaign", "direct", "contact")
                )
                if same_operator_unused and same_phone and (same_obligation or compatible_purpose):
                    updated = await target_conn.fetchrow(
                        """
                        UPDATE contact_reservations
                        SET phone_key = COALESCE(phone_key, $2),
                            purpose = CASE WHEN $3::TEXT IS NOT NULL AND $4::TEXT IS NOT NULL
                                           THEN $5 ELSE purpose END,
                            obligation_id = COALESCE($4, obligation_id),
                            expires_at = CASE
                                WHEN expires_at IS NULL OR expires_at < $6 THEN $6
                                ELSE expires_at END,
                            release_reason = NULL,
                            released_at = NULL
                        WHERE id = $1 AND status = 'active'
                        RETURNING *
                        """,
                        existing["id"], pk,
                        obligation_id, obligation_id, purpose, expires,
                    )
                    return dict(updated)
                holder = await self._holder_name(target_conn, existing.get("operator_id"))
                raise ObligationConflict(
                    self._conflict_message(holder, existing.get("purpose"))
                )

            reservation_id = str(uuid.uuid4())
            try:
                row = await target_conn.fetchrow(
                    """
                    INSERT INTO contact_reservations (
                        id, organization_id, entity_type, entity_id, phone_key,
                        operator_id, call_sid, status, acquired_at, expires_at,
                        purpose, obligation_id
                    ) VALUES ($1,$2,$3,$4,$5,$6,NULL,'active',$7,$8,$9,$10)
                    RETURNING *
                    """,
                    reservation_id, organization_id, etype, eid, pk,
                    operator_id, now, expires, purpose, obligation_id,
                )
                return dict(row)
            except Exception as exc:
                if "unique" in str(exc).lower() or "duplicate" in str(exc).lower():
                    current = await self._find_active(
                        target_conn, organization_id=organization_id,
                        pk=pk, entity_type=etype, entity_id=eid,
                    )
                    holder = await self._holder_name(
                        target_conn, (current or {}).get("operator_id")
                    )
                    raise ObligationConflict(
                        self._conflict_message(holder, (current or {}).get("purpose"))
                    ) from exc
                raise

        if conn is not None:
            return await _run(conn)
        async with transaction(self.db) as new_conn:
            return await _run(new_conn)

    async def confirm_started(
        self,
        *,
        call_sid: str,
        reservation_id: Optional[str] = None,
        operator_id: Optional[str] = None,
        organization_id: Optional[str] = None,
        phone: Optional[str] = None,
        entity_type: Optional[str] = None,
        entity_id: Optional[str] = None,
        conn=None,
    ) -> Optional[dict]:
        """Mark a reservation confirmed once the provider customer leg starts.

        Confirmation protects the reservation from unused/frontend release
        requests and extends its expiry past normal abandonment windows.
        """
        if not call_sid:
            return None
        pk = phone_key(phone) if phone else None
        now = _now_iso()
        expires = self._utc_after(CONFIRMED_CALL_RESERVATION_SECONDS)

        async def _run(target_conn) -> Optional[dict]:
            if reservation_id:
                row = await target_conn.fetchrow(
                    """
                    UPDATE contact_reservations
                    SET call_sid = COALESCE(call_sid, $2),
                        confirmed_at = COALESCE(confirmed_at, $3),
                        initiation_call_sid = COALESCE(initiation_call_sid, $2),
                        initiation_started_at = COALESCE(initiation_started_at, $3),
                        expires_at = $4
                    WHERE id = $1 AND status = 'active'
                      AND (initiation_call_sid IS NULL OR initiation_call_sid = $2)
                    RETURNING *
                    """,
                    reservation_id, call_sid, now, expires,
                )
                return dict(row) if row else None
            etype = entity_type if entity_type in _VALID_ENTITY_TYPES else None
            eid = str(entity_id) if etype and entity_id else None
            params: list[Any] = [call_sid, now, expires, operator_id, organization_id]
            clauses = [
                "status = 'active'",
                "operator_id = $4",
                "COALESCE(organization_id, '') = COALESCE($5, '')",
            ]
            if pk:
                params.append(pk)
                clauses.append(f"phone_key = ${len(params)}")
            if etype and eid:
                params.extend([etype, eid])
                clauses.append(
                    f"(entity_type = ${len(params) - 1} AND entity_id = ${len(params)})"
                )
            row = await target_conn.fetchrow(
                f"""
                UPDATE contact_reservations
                SET call_sid = COALESCE(call_sid, $1),
                    confirmed_at = COALESCE(confirmed_at, $2),
                    initiation_call_sid = COALESCE(initiation_call_sid, $1),
                    initiation_started_at = COALESCE(initiation_started_at, $2),
                    expires_at = $3
                WHERE {' AND '.join(clauses)}
                  AND (initiation_call_sid IS NULL OR initiation_call_sid = $1)
                RETURNING *
                """,
                *params,
            )
            return dict(row) if row else None

        if conn is not None:
            return await _run(conn)
        async with transaction(self.db) as new_conn:
            return await _run(new_conn)

    async def ensure_inbound_hold(
        self,
        conn,
        *,
        organization_id: Optional[str],
        phone: Optional[str],
        contact_type: Optional[str],
        contact_id: Optional[str],
        operator_id: Optional[str],
        call_sid: str,
        obligation_id: Optional[str] = None,
    ) -> Optional[dict]:
        """Protect a phone/contact during any answered inbound call.

        - Preserves genuinely active calls (confirmed live calls) and an
          outbound initiation already in progress.
        - Supersedes UNUSED outbound reservations (campaign/direct/prepare
          holds with no call_sid/confirmed/initiation marker) so the inbound
          conversation owns confirmed phone/contact protection and the previous
          holder cannot later initiate a conflicting outbound customer leg.
        - Creates a confirmed inbound hold even when no callback matches.
        """
        pk = phone_key(phone) if phone else None
        if not pk and not (contact_type in _VALID_ENTITY_TYPES and contact_id):
            return None
        etype = contact_type if contact_type in _VALID_ENTITY_TYPES else None
        eid = str(contact_id) if etype and contact_id else None
        now = _now_iso()
        expires = self._utc_after(CONFIRMED_CALL_RESERVATION_SECONDS)
        await self.release_expired(conn, organization_id)
        rows = await self._find_active_rows(
            conn, organization_id=organization_id, pk=pk,
            entity_type=etype, entity_id=eid, for_update=True,
        )
        if rows:
            # Preserve active calls and initiation already underway; they may
            # represent another live conversation on the same phone.
            for r in rows:
                if r.get("confirmed_at") or r.get("initiation_call_sid"):
                    return r
            # Supersede an unused outbound hold (campaign/manual/prepare) by
            # converting the same row into confirmed inbound protection.
            target = rows[0]
            updated = await conn.fetchrow(
                """
                UPDATE contact_reservations
                SET operator_id = $2,
                    call_sid = $3,
                    confirmed_at = $4,
                    initiation_call_sid = NULL,
                    initiation_started_at = NULL,
                    expires_at = $5,
                    purpose = 'inbound',
                    obligation_id = COALESCE($6, obligation_id),
                    phone_key = COALESCE(phone_key, $7)
                WHERE id = $1 AND status = 'active'
                  AND confirmed_at IS NULL
                  AND initiation_call_sid IS NULL
                RETURNING *
                """,
                target["id"], operator_id, call_sid, now, expires,
                obligation_id, pk,
            )
            if updated is not None:
                return dict(updated)
            return await self._find_active(
                conn, organization_id=organization_id, pk=pk,
                entity_type=etype, entity_id=eid,
            )
        row = await conn.fetchrow(
            """
            INSERT INTO contact_reservations (
                id, organization_id, entity_type, entity_id, phone_key,
                operator_id, call_sid, status, acquired_at, expires_at,
                purpose, obligation_id, confirmed_at
            ) VALUES ($1,$2,$3,$4,$5,$6,$7,'active',$8,$9,'inbound',$10,$8)
            ON CONFLICT DO NOTHING
            RETURNING *
            """,
            str(uuid.uuid4()), organization_id, etype, eid, pk,
            operator_id, call_sid, now, expires, obligation_id,
        )
        if row is not None:
            return dict(row)
        return await self._find_active(
            conn, organization_id=organization_id, pk=pk,
            entity_type=etype, entity_id=eid,
        )

    async def release_unused(
        self,
        *,
        operator_id: str,
        obligation_id: Optional[str] = None,
        reservation_id: Optional[str] = None,
        reason: str = "unused_attempt",
        conn=None,
    ) -> int:
        """Release only an unused/unconfirmed hold; never a confirmed live call."""
        async def _run(target_conn) -> int:
            result = await target_conn.execute(
                """
                UPDATE contact_reservations
                SET status = 'released', released_at = $1, release_reason = $2,
                    released_by_operator_id = $3,
                    initiation_call_sid = NULL, initiation_started_at = NULL
                WHERE status = 'active'
                  AND confirmed_at IS NULL
                  AND call_sid IS NULL
                  AND initiation_call_sid IS NULL
                  AND ($3::TEXT IS NULL OR operator_id = $3)
                  AND ($4::TEXT IS NULL OR obligation_id = $4)
                  AND ($5::TEXT IS NULL OR id = $5)
                """,
                _now_iso(), reason, operator_id, obligation_id, reservation_id,
            )
            try:
                return int(str(result).split()[-1])
            except (ValueError, IndexError):
                return 0

        if conn is not None:
            return await _run(conn)
        async with transaction(self.db) as new_conn:
            return await _run(new_conn)


    async def release_unused_for_obligation(
        self, obligation_id: str, *, reason: str = "terminal", conn=None
    ) -> int:
        """Terminal callback action may free only unconfirmed holds, never a live call."""
        return await self.release_unused(
            operator_id=None, obligation_id=obligation_id, reason=reason, conn=conn
        )

    async def release_unused_by_id(
        self,
        reservation_id: Optional[str],
        *,
        reason: str = "dial_failed",
        clear_dispatch: bool = True,
    ) -> None:
        """Release an unconfirmed reservation (provider failure / duplicate guard).

        ``clear_dispatch=False`` is used when the caller is only undoing a
        reservation it just acquired because a durable dispatch claim already
        belongs to another/completed request; the dispatch row must keep its
        existing state. Provider-failure cleanup clears only the matching
        in-flight dispatch claim so the same call SID can be retried.
        """
        if not reservation_id:
            return
        async with transaction(self.db) as conn:
            await conn.execute(
                """
                WITH released AS (
                    UPDATE contact_reservations
                    SET status = 'released', released_at = $1, release_reason = $2,
                        initiation_call_sid = NULL, initiation_started_at = NULL
                    WHERE id = $3 AND status = 'active'
                      AND confirmed_at IS NULL AND call_sid IS NULL
                    RETURNING id
                )
                UPDATE call_logs cl
                SET outbound_dispatch_state = 'failed',
                    outbound_dispatch_failed_at = $1,
                    outbound_dispatch_failure_reason = $2
                WHERE $4::BOOLEAN
                  AND cl.outbound_dispatch_state IN ('initiating', 'dispatching')
                  AND cl.outbound_dispatch_reservation_id IN (SELECT id FROM released)
                """,
                _now_iso(), reason, reservation_id, clear_dispatch,
            )

    async def release_for_call_sid(
        self, call_sid: Optional[str], reason: str = "call_ended", conn=None
    ) -> None:
        """Provider call-end path: release a confirmed/held reservation by call SID."""
        if not call_sid:
            return

        async def _run(target_conn) -> None:
            now = _now_iso()
            await target_conn.execute(
                """
                UPDATE contact_reservations
                SET status = 'released', released_at = COALESCE(released_at, $1),
                    release_reason = $2,
                    initiation_call_sid = NULL, initiation_started_at = NULL
                WHERE (call_sid = $3 OR initiation_call_sid = $3)
                  AND status = 'active'
                """,
                now, reason, call_sid,
            )
            await target_conn.execute(
                "DELETE FROM operator_call_occupancy WHERE call_sid = $1", call_sid
            )
            # Call termination is provider evidence that the call existed. If
            # the dispatch was still pending/uncertain/interrupted, resolve it
            # conservatively: a pre-dispatch claim becomes failed (no provider
            # request was ever sent), while any potentially-sent claim becomes
            # initiated so the same CallSid can never dial a second leg.
            await target_conn.execute(
                """
                UPDATE call_logs
                SET outbound_dispatch_state = CASE
                        WHEN outbound_dispatch_state = 'initiating' THEN 'failed'
                        ELSE 'initiated'
                    END,
                    outbound_dispatch_failed_at = CASE
                        WHEN outbound_dispatch_state = 'initiating' THEN $1
                        ELSE outbound_dispatch_failed_at
                    END,
                    outbound_dispatch_failure_reason = CASE
                        WHEN outbound_dispatch_state = 'initiating' THEN $2
                        ELSE NULL
                    END,
                    outbound_dispatch_initiated_at = CASE
                        WHEN outbound_dispatch_state = 'initiating' THEN outbound_dispatch_initiated_at
                        ELSE COALESCE(outbound_dispatch_initiated_at, $1)
                    END,
                    outbound_dispatch_reconciled_at = $1,
                    outbound_dispatch_reconciliation_source = 'call_termination_webhook'
                WHERE call_sid = $3
                  AND outbound_dispatch_state IN (
                      'initiating', 'dispatching', 'uncertain', 'interrupted'
                  )
                """,
                now, reason, call_sid,
            )

        if conn is not None:
            await _run(conn)
        else:
            async with transaction(self.db) as new_conn:
                await _run(new_conn)

    async def management_release(
        self,
        reservation_id: str,
        *,
        actor_operator_id: Optional[str],
        actor_role: Optional[str],
        team_ids: Optional[list[str]],
        notes: Optional[str],
        reason: str = "management_stale_release",
        conn=None,
    ) -> dict:
        """Authorized management release of a genuinely stale reservation.

        Never force-releases a confirmed live customer call (active call
        session/occupancy) or an unexpired confirmed hold. Records actor,
        reason and notes on the reservation row for audit.
        """
        if not notes or not notes.strip():
            raise ObligationInvalid("A reason/note is required to release a stale reservation")
        is_admin = str(actor_role or "").lower() == ROLE_ADMIN
        now_dt = datetime.now(timezone.utc)
        now = now_dt.isoformat()

        async def _run(target_conn) -> dict:
            row = await target_conn.fetchrow(
                "SELECT * FROM contact_reservations WHERE id = $1 FOR UPDATE",
                reservation_id,
            )
            if row is None:
                raise ObligationNotFound("Reservation not found")
            res = dict(row)
            if res.get("status") != "active":
                raise ObligationConflict("Reservation is no longer active")
            if not is_admin:
                if res.get("operator_id") and res.get("operator_id") not in (team_ids or []):
                    raise ObligationForbidden(
                        "You may only release reservations within your management scope"
                    )
            # Confirmed live call protection: active outbound session or inbound
            # occupancy. Also covers an in-flight initiation whose call_sid has
            # not been confirmed yet (session is keyed by the agent call SID).
            # An unconfirmed reservation whose durable dispatch outcome is
            # uncertain/interrupted may use audited management release after
            # expiry to clean up a ghost session; the dispatch guard itself
            # stays blocked for the old CallSid.
            dispatch_row = await target_conn.fetchrow(
                """
                SELECT id, outbound_dispatch_state
                FROM call_logs
                WHERE outbound_dispatch_reservation_id = $1
                ORDER BY created_at DESC LIMIT 1
                """,
                reservation_id,
            )
            dispatch_state = (dispatch_row or {}).get("outbound_dispatch_state")
            dispatch_uncertain = dispatch_state in ("dispatching", "uncertain", "interrupted")
            reservation_expired = bool(
                res.get("expires_at") and res.get("expires_at") <= now
            )
            ghost_session_bypass = bool(
                not res.get("confirmed_at")
                and not res.get("call_sid")
                and dispatch_uncertain
                and reservation_expired
            )
            live_call_sid = res.get("call_sid") or res.get("initiation_call_sid")
            live_session = await target_conn.fetchval(
                """
                SELECT 1 FROM active_call_sessions
                WHERE agent_call_sid = $1 AND status = 'active' AND deleted_at IS NULL
                LIMIT 1
                """,
                live_call_sid,
            ) if live_call_sid else None
            live_occupancy = await target_conn.fetchval(
                """
                SELECT 1 FROM operator_call_occupancy
                WHERE call_sid = $1 AND expires_at > $2
                LIMIT 1
                """,
                live_call_sid, now,
            ) if live_call_sid else None
            if live_occupancy or (live_session and not ghost_session_bypass):
                raise ObligationConflict(
                    "This reservation belongs to a confirmed live call and cannot be force-released"
                )
            expires = res.get("expires_at")
            if (
                not res.get("confirmed_at")
                and res.get("initiation_call_sid")
                and expires and expires > now
            ):
                raise ObligationConflict(
                    "This reservation is in the middle of an outbound initiation and cannot be force-released"
                )
            if res.get("confirmed_at") and expires and expires > now:
                raise ObligationConflict(
                    "Confirmed reservations cannot be force-released before expiry"
                )
            if not res.get("confirmed_at") and not res.get("call_sid") and not notes.strip():
                raise ObligationInvalid("Notes are required for a stale release")
            updated = await target_conn.fetchrow(
                """
                UPDATE contact_reservations
                SET status = 'released',
                    released_at = $2,
                    release_reason = $3,
                    released_by_operator_id = $4,
                    release_notes = $5,
                    initiation_call_sid = NULL,
                    initiation_started_at = NULL
                WHERE id = $1 AND status = 'active'
                RETURNING *
                """,
                reservation_id, now, reason, actor_operator_id, notes.strip(),
            )
            if updated and dispatch_row and dispatch_state in (
                "initiating", "dispatching", "uncertain", "interrupted"
            ):
                await target_conn.execute(
                    """
                    UPDATE call_logs
                    SET outbound_dispatch_state = CASE
                            WHEN outbound_dispatch_state = 'initiating' THEN 'failed'
                            WHEN outbound_dispatch_state = 'dispatching' THEN 'interrupted'
                            ELSE outbound_dispatch_state
                        END,
                        outbound_dispatch_failed_at = CASE
                            WHEN outbound_dispatch_state = 'initiating' THEN $2
                            ELSE outbound_dispatch_failed_at
                        END,
                        outbound_dispatch_failure_reason = CASE
                            WHEN outbound_dispatch_state = 'initiating' THEN $3
                            ELSE COALESCE(
                                outbound_dispatch_failure_reason,
                                'inconclusive_dispatch_audited_release'
                            )
                        END,
                        outbound_dispatch_interrupted_at = CASE
                            WHEN outbound_dispatch_state = 'dispatching'
                                THEN COALESCE(outbound_dispatch_interrupted_at, $2)
                            ELSE outbound_dispatch_interrupted_at
                        END,
                        outbound_dispatch_reconciled_at = $2,
                        outbound_dispatch_reconciliation_source = 'management_audited_release',
                        outbound_dispatch_resolved_by_operator_id = $4,
                        outbound_dispatch_resolution_notes = $5
                    WHERE outbound_dispatch_reservation_id = $1
                      AND outbound_dispatch_state IN (
                          'initiating', 'dispatching', 'uncertain', 'interrupted'
                      )
                    """,
                    reservation_id, now, reason, actor_operator_id, notes.strip(),
                )
            if updated and ghost_session_bypass and res.get("initiation_call_sid"):
                await target_conn.execute(
                    """
                    UPDATE active_call_sessions
                    SET status = 'ended', ended_at = $2
                    WHERE agent_call_sid = $1 AND status = 'active' AND deleted_at IS NULL
                    """,
                    res["initiation_call_sid"], now,
                )
            return dict(updated)

        if conn is not None:
            return await _run(conn)
        async with transaction(self.db) as new_conn:
            return await _run(new_conn)

    async def status_for_obligation(self, conn, obligation_id: str) -> Optional[dict]:
        row = await conn.fetchrow(
            """
            SELECT * FROM contact_reservations
            WHERE obligation_id = $1 AND status = 'active'
            ORDER BY acquired_at DESC LIMIT 1
            """,
            obligation_id,
        )
        return dict(row) if row else None
