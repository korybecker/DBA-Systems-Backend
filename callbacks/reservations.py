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
            UPDATE contact_reservations
            SET status = 'released', released_at = $1, release_reason = 'expired'
            WHERE status = 'active' AND confirmed_at IS NULL
              AND expires_at IS NOT NULL AND expires_at <= $1
              AND ($2::TEXT IS NULL OR organization_id = $2)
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

    async def _find_active(
        self,
        conn,
        *,
        organization_id: Optional[str],
        pk: Optional[str],
        entity_type: Optional[str],
        entity_id: Optional[str],
    ) -> Optional[dict]:
        params: list[Any] = [organization_id, pk]
        entity_clause = ""
        if entity_type in _VALID_ENTITY_TYPES and entity_id:
            params.extend([entity_type, entity_id])
            entity_clause = " OR (entity_type = $3 AND entity_id = $4)"
        row = await conn.fetchrow(
            f"""
            SELECT * FROM contact_reservations
            WHERE status = 'active'
              AND COALESCE(organization_id, '') = COALESCE($1, '')
              AND (
                  ($2::TEXT IS NOT NULL AND phone_key = $2)
                  {entity_clause}
              )
            ORDER BY confirmed_at NULLS LAST, acquired_at ASC
            LIMIT 1
            """,
            *params,
        )
        return dict(row) if row else None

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
                        expires_at = $4
                    WHERE id = $1 AND status = 'active'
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
                    expires_at = $3
                WHERE {' AND '.join(clauses)}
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

        Runs even when no callback obligation matches. If an outbound/other
        active reservation already protects the phone, inbound answer is not
        blocked and that existing protection remains in force.
        """
        pk = phone_key(phone) if phone else None
        if not pk and not (contact_type in _VALID_ENTITY_TYPES and contact_id):
            return None
        etype = contact_type if contact_type in _VALID_ENTITY_TYPES else None
        eid = str(contact_id) if etype and contact_id else None
        existing = await self._find_active(
            conn, organization_id=organization_id, pk=pk,
            entity_type=etype, entity_id=eid,
        )
        if existing:
            return existing
        now = _now_iso()
        expires = self._utc_after(CONFIRMED_CALL_RESERVATION_SECONDS)
        try:
            row = await conn.fetchrow(
                """
                INSERT INTO contact_reservations (
                    id, organization_id, entity_type, entity_id, phone_key,
                    operator_id, call_sid, status, acquired_at, expires_at,
                    purpose, obligation_id, confirmed_at
                ) VALUES ($1,$2,$3,$4,$5,$6,$7,'active',$8,$9,'inbound',$10,$8)
                RETURNING *
                """,
                str(uuid.uuid4()), organization_id, etype, eid, pk,
                operator_id, call_sid, now, expires, obligation_id,
            )
            return dict(row)
        except Exception as exc:
            if "unique" in str(exc).lower() or "duplicate" in str(exc).lower():
                return await self._find_active(
                    conn, organization_id=organization_id, pk=pk,
                    entity_type=etype, entity_id=eid,
                )
            raise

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
                    released_by_operator_id = $3
                WHERE status = 'active'
                  AND confirmed_at IS NULL
                  AND call_sid IS NULL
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
        self, reservation_id: Optional[str], *, reason: str = "dial_failed"
    ) -> None:
        if not reservation_id:
            return
        async with transaction(self.db) as conn:
            await conn.execute(
                """
                UPDATE contact_reservations
                SET status = 'released', released_at = $1, release_reason = $2
                WHERE id = $3 AND status = 'active'
                  AND confirmed_at IS NULL AND call_sid IS NULL
                """,
                _now_iso(), reason, reservation_id,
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
                    release_reason = $2
                WHERE call_sid = $3 AND status = 'active'
                """,
                now, reason, call_sid,
            )
            await target_conn.execute(
                "DELETE FROM operator_call_occupancy WHERE call_sid = $1", call_sid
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
            # Confirmed live call protection: active outbound session or inbound occupancy.
            live_session = await target_conn.fetchval(
                """
                SELECT 1 FROM active_call_sessions
                WHERE agent_call_sid = $1 AND status = 'active' AND deleted_at IS NULL
                LIMIT 1
                """,
                res.get("call_sid"),
            ) if res.get("call_sid") else None
            live_occupancy = await target_conn.fetchval(
                """
                SELECT 1 FROM operator_call_occupancy
                WHERE call_sid = $1 AND expires_at > $2
                LIMIT 1
                """,
                res.get("call_sid"), now,
            ) if res.get("call_sid") else None
            if live_session or live_occupancy:
                raise ObligationConflict(
                    "This reservation belongs to a confirmed live call and cannot be force-released"
                )
            expires = res.get("expires_at")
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
                    release_notes = $5
                WHERE id = $1 AND status = 'active'
                RETURNING *
                """,
                reservation_id, now, reason, actor_operator_id, notes.strip(),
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
