"""
backend/callbacks/notifications.py

Cohesive Phase 2C callback notification fan-out and recipient-scope rules
(REQUIREMENTS.md Phase 2C §17). Public CallbackService notification methods
are inherited from this mixin.
"""

from __future__ import annotations

import logging
from typing import Optional

from core.deps import ROLE_ADMIN, ROLE_MANAGER
from communications.obligations import _now_iso

logger = logging.getLogger(__name__)


class NotificationMixin:
    # ── Notifications ───────────────────────────────────────────────────

    async def _eligible_pool(
        self, conn, organization_id: Optional[str], contact_type: Optional[str], *, include_management: bool = True
    ) -> list[str]:
        rows = await conn.fetch(
            """
            SELECT id, username, first_name, last_name, role, organization_id,
                   is_active, deleted_at, receives_inbound_calls,
                   prospect_dialer_access, agent_dialer_access, buyer_dialer_access
            FROM operators
            WHERE deleted_at IS NULL AND is_active = 1
              AND ($1::TEXT IS NULL OR organization_id = $1)
            """,
            organization_id,
        )
        recipients: list[str] = []
        for raw in rows or []:
            row = dict(raw)
            role = str(row.get("role") or "").lower()
            if self._operator_has_domain(row, contact_type) or (
                include_management and role in (ROLE_ADMIN, ROLE_MANAGER)
            ):
                recipients.append(row["id"])
        return list(dict.fromkeys(recipients))

    async def _management_recipients(
        self, conn, organization_id: Optional[str], contact_type: Optional[str] = None
    ) -> list[str]:
        rows = await conn.fetch(
            """
            SELECT id, role, organization_id, receives_inbound_calls,
                   prospect_dialer_access, agent_dialer_access, buyer_dialer_access
            FROM operators
            WHERE deleted_at IS NULL AND is_active = 1
              AND LOWER(role) IN ($2, $3)
              AND ($1::TEXT IS NULL OR organization_id = $1)
            """,
            organization_id, ROLE_ADMIN, ROLE_MANAGER,
        )
        recipients: list[str] = []
        for raw in rows or []:
            row = dict(raw)
            role = str(row.get("role") or "").lower()
            if role == ROLE_ADMIN:
                recipients.append(row["id"])
                continue
            if contact_type is not None:
                if self._operator_has_domain(row, contact_type):
                    recipients.append(row["id"])
            elif (
                row.get("prospect_dialer_access")
                or row.get("agent_dialer_access")
                or row.get("buyer_dialer_access")
                or row.get("receives_inbound_calls")
            ):
                recipients.append(row["id"])
        return recipients

    async def _recipients_for_work(self, conn, ob: dict, *, restricted: bool = False) -> list[str]:
        org = ob.get("organization_id")
        if restricted:
            return await self._management_recipients(conn, org, ob.get("contact_type"))
        assignee = ob.get("assigned_operator_id")
        if assignee:
            row = await self._operator_row(conn, assignee)
            if row and row.get("is_active") and not row.get("deleted_at"):
                if self._operator_has_domain(row, ob.get("contact_type")):
                    return [assignee]
        pool = await self._eligible_pool(conn, org, ob.get("contact_type"))
        return pool or await self._management_recipients(conn, org, ob.get("contact_type"))

    async def notify_inbound_callback(self, result: dict, *, source_role: str = "missed_call") -> None:
        obligation_id = result.get("obligation_id")
        if not obligation_id:
            return
        conn = self.db
        ob = await self._get_obligation(conn, obligation_id, None)
        info = await self.restriction_info_for_obligation(conn, ob)
        if info["is_restricted"]:
            # Restricted callbacks are discoverable in the dedicated Restricted
            # view; they are not reported as immediately actionable new work.
            return
        recipients = await self._recipients_for_work(conn, ob, restricted=False)
        if not recipients:
            return
        from notifications.service import NotificationService

        display = "Unknown caller"
        if ob.get("contact_type") and ob.get("contact_id"):
            try:
                contact = await self._load_contact_for_association(
                    conn, ob["contact_type"], ob["contact_id"], ob["organization_id"]
                )
                display = contact.get("name") or display
            except Exception:
                pass
        count = int(ob.get("source_count") or 0)
        created = bool(result.get("created", True))
        if created:
            title = f"New callback from {display}"
            body = "A missed inbound call needs callback follow-up."
        else:
            title = f"Callback from {display} needs attention"
            body = (
                f"Another inbound call was missed; {count} call source"
                f"{'s' if count != 1 else ''} are now linked to this callback."
            )
        await NotificationService(conn).emit(
            event_type="callback.new",
            organization_id=ob.get("organization_id"),
            title=title,
            body=body,
            entity_type="callback_obligation",
            entity_id=obligation_id,
            link=f"/calls?obligation={obligation_id}",
            recipient_operator_ids=recipients,
            dedupe_suffix=obligation_id,
            update_existing=not created,
            raise_on_error=True,
        )

    async def notify_assignment(
        self, conn, ob: dict, *, previous: Optional[str], new: Optional[str], actor_id: Optional[str]
    ) -> None:
        info = await self.restriction_info_for_obligation(conn, ob)
        if info["is_restricted"]:
            return
        from notifications.service import NotificationService

        if new and new != previous:
            recipient = [new]
            if new == actor_id:
                # Self-claim/self-schedule needs no "assigned to you" bell.
                return
            await NotificationService(conn).emit(
                event_type="callback.assigned",
                organization_id=ob.get("organization_id"),
                title="Callback assigned to you",
                body="A callback obligation is now your responsibility.",
                entity_type="callback_obligation",
                entity_id=ob["id"],
                link=f"/calls?obligation={ob['id']}",
                recipient_operator_ids=recipient,
                dedupe_suffix=f"{ob['id']}:{new}:{_now_iso()}",
                raise_on_error=True,
            )
        elif new is None and previous:
            # Optional general pool activity on release.
            pool = await self._recipients_for_work(conn, ob, restricted=False)
            if pool:
                await NotificationService(conn).emit(
                    event_type="callback.pool_activity",
                    organization_id=ob.get("organization_id"),
                    title="Callback returned to the queue",
                    body="A callback is available for an authorized representative.",
                    entity_type="callback_obligation",
                    entity_id=ob["id"],
                    link=f"/calls?obligation={ob['id']}",
                    recipient_operator_ids=pool,
                    dedupe_suffix=f"{ob['id']}:released:{_now_iso()}",
                )

    async def notify_reopened(self, conn, ob: dict, actor_id: Optional[str]) -> None:
        info = await self.restriction_info_for_obligation(conn, ob)
        if info["is_restricted"]:
            return
        from notifications.service import NotificationService

        recipients = await self._recipients_for_work(conn, ob, restricted=False)
        if not recipients:
            return
        await NotificationService(conn).emit(
            event_type="callback.reopened",
            organization_id=ob.get("organization_id"),
            title="Callback reopened",
            body="A previously resolved or dismissed callback needs attention again.",
            entity_type="callback_obligation",
            entity_id=ob["id"],
            link=f"/calls?obligation={ob['id']}",
            recipient_operator_ids=recipients,
            dedupe_suffix=f"{ob['id']}:{_now_iso()}",
            raise_on_error=True,
        )

