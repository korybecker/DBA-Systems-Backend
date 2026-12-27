"""
backend/notifications/service.py

NotificationService: all SQL and business rules for the in-app notification
system (bell icon feed + two-tier preferences).

Emit model (best-effort, mirrors the documenso-webhook ACK pattern):
- emit() NEVER raises: preference lookup failures, dead rows, or DB hiccups
  log and return 0 so callers (webhooks, background tasks, Twilio fallbacks)
  are never broken by the notification layer.
- Recipients are resolved to concrete operator ids at emit time: an explicit
  recipient list wins; otherwise every active operator in the organization
  (optionally filtered by role, e.g. manager/admin-only team events).
- Tier gating:
    mandatory -> org-wide preference row (recipient_operator_id IS NULL);
                missing row means enabled. Admins control it org-wide.
    optional  -> per-user preference row; missing row means enabled.
- Idempotency: when entity_type + entity_id are supplied, a per-recipient
  dedupe_key ("{recipient}:{event_type}:{entity_type}:{entity_id}") is
  enforced by the partial UNIQUE index from migration 020, so webhook
  retries / repeated cron runs never double-notify. NULL keys skip dedupe.

Refs: AGENTS.md two-tier notification design; notifications/schemas.py
NOTIFICATION_CATALOG (event types must be registered there); RFC 7807 and
pagination conventions from core/errors.py and the root AGENTS.md.
"""

from __future__ import annotations

import logging
import uuid
from datetime import datetime, timezone
from typing import Optional

import asyncpg
from core.training import is_training_org

from core.models import DEFAULT_ORG_ID
from notifications.schemas import (
    NOTIFICATION_CATALOG,
    TIER_MANDATORY,
    TIER_OPTIONAL,
)

logger = logging.getLogger(__name__)

_INSERT_NOTIFICATION_SQL = """
INSERT INTO notifications (
    id, organization_id, recipient_operator_id, event_type,
    title, body, entity_type, entity_id, link, dedupe_key, created_at
) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11)
ON CONFLICT (dedupe_key) WHERE dedupe_key IS NOT NULL DO NOTHING
"""

_UPSERT_NOTIFICATION_SQL = """
INSERT INTO notifications (
    id, organization_id, recipient_operator_id, event_type,
    title, body, entity_type, entity_id, link, dedupe_key, created_at
) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11)
ON CONFLICT (dedupe_key) WHERE dedupe_key IS NOT NULL DO UPDATE SET
    title = EXCLUDED.title,
    body = EXCLUDED.body,
    entity_type = EXCLUDED.entity_type,
    entity_id = EXCLUDED.entity_id,
    link = EXCLUDED.link,
    read_at = NULL,
    created_at = EXCLUDED.created_at,
    deleted_at = NULL
"""


class NotificationPreferenceError(Exception):
    """Raised when a preference update targets the wrong tier."""


class NotificationService:
    """Service class for notification feed + preference operations."""

    def __init__(self, db):
        # `db` may be the app-state pool or a connection/task connection —
        # both expose execute/fetch/fetchrow/fetchval/executemany.
        self.db = db

    # ══════════════════════════════════════════════════════════════════════
    # EMIT — called from existing write paths across the codebase
    # ══════════════════════════════════════════════════════════════════════

    async def emit(
        self,
        *,
        event_type: str,
        organization_id: Optional[str],
        title: str,
        body: str,
        entity_type: Optional[str] = None,
        entity_id: Optional[str] = None,
        link: Optional[str] = None,
        recipient_operator_ids: Optional[list[str]] = None,
        recipient_roles: Optional[list[str]] = None,
        exclude_operator_ids: Optional[list[str]] = None,
        dedupe_suffix: Optional[str] = None,
        update_existing: bool = False,
        raise_on_error: bool = False,
    ) -> int:
        """
        Fan out one notification to the resolved recipients, honoring tier
        preferences and dedupe keys. By default best-effort: returns the number
        of recipients fanned out after preference filtering (dedupe may still
        reduce actual inserted rows inside the DB), or 0 when suppressed /
        unknown / failed — never raises. Callers with retryable delivery
        requirements (callback overdue processing) pass raise_on_error=True so
        failures are surfaced for a safe retry, and update_existing=True to
        refresh one existing notification instead of inserting another row.
        """
        if is_training_org(organization_id):
            # Training sandbox actions must never produce notifications for
            # production operators.
            return 0
        entry = NOTIFICATION_CATALOG.get(event_type)
        if entry is None:
            logger.warning(
                "Notification emit skipped: unregistered event_type %r — "
                "register it in notifications/schemas.py first.", event_type,
            )
            return 0

        try:
            org_id = organization_id or DEFAULT_ORG_ID
            tier = entry["tier"]

            # Mandatory tier: org-wide switch owned by admins.
            if tier == TIER_MANDATORY:
                org_row = await self.db.fetchrow(
                    """
                    SELECT enabled FROM notification_preferences
                    WHERE organization_id = $1 AND event_type = $2
                      AND recipient_operator_id IS NULL
                    """,
                    org_id, event_type,
                )
                if org_row is not None and not org_row["enabled"]:
                    return 0

            # Resolve recipients: explicit list wins; otherwise every active
            # operator in the org, optionally restricted to certain roles.
            if recipient_operator_ids:
                recipients = [r for r in recipient_operator_ids if r]
            else:
                recipients = await self._org_recipients(org_id, recipient_roles)
            if not recipients:
                return 0

            if exclude_operator_ids:
                excluded = set(exclude_operator_ids)
                recipients = [r for r in recipients if r not in excluded]
            if not recipients:
                return 0

            # Optional tier: drop operators who disabled this event for
            # themselves. Missing row = enabled (default-on).
            if tier == TIER_OPTIONAL:
                disabled_rows = await self.db.fetch(
                    """
                    SELECT recipient_operator_id FROM notification_preferences
                    WHERE event_type = $1
                      AND recipient_operator_id = ANY($2::TEXT[])
                      AND enabled = 0
                    """,
                    event_type, recipients,
                )
                disabled = {r["recipient_operator_id"] for r in disabled_rows}
                recipients = [r for r in recipients if r not in disabled]
            if not recipients:
                return 0

            now = datetime.now(timezone.utc).isoformat()
            final_suffix = None
            if dedupe_suffix:
                final_suffix = f"{event_type}:{dedupe_suffix}"
            elif entity_type and entity_id:
                final_suffix = f"{event_type}:{entity_type}:{entity_id}"

            rows = []
            for recipient in recipients:
                rows.append((
                    str(uuid.uuid4()), org_id, recipient, event_type,
                    title, body, entity_type, entity_id, link,
                    f"{recipient}:{final_suffix}" if final_suffix else None,
                    now,
                ))
            sql = _UPSERT_NOTIFICATION_SQL if update_existing else _INSERT_NOTIFICATION_SQL
            await self.db.executemany(sql, rows)
            return len(rows)
        except Exception:
            if raise_on_error:
                raise
            # Best-effort contract: a failing emit must never break the
            # caller (webhook ACK, background blast, Twilio fallback).
            logger.exception("Notification emit failed for %s (best-effort)", event_type)
            return 0

    async def _org_recipients(
        self, organization_id: str, roles: Optional[list[str]]
    ) -> list[str]:
        """Active operator ids in the org, optionally filtered by role."""
        if roles:
            rows = await self.db.fetch(
                """
                SELECT id FROM operators
                WHERE deleted_at IS NULL AND is_active = 1
                  AND organization_id = $1
                  AND role = ANY($2::TEXT[])
                """,
                organization_id, roles,
            )
        else:
            rows = await self.db.fetch(
                """
                SELECT id FROM operators
                WHERE deleted_at IS NULL AND is_active = 1
                  AND organization_id = $1
                """,
                organization_id,
            )
        return [str(r["id"]) for r in rows]

    # ══════════════════════════════════════════════════════════════════════
    # FEED READS / WRITES
    # ══════════════════════════════════════════════════════════════════════

    async def list_notifications(
        self, operator_id: str, page: int = 1, per_page: int = 50
    ) -> tuple[list[dict], int]:
        """Paginated feed for one operator, unread first, newest first."""
        per_page = min(max(1, per_page), 100)
        page = max(1, page)
        offset = (page - 1) * per_page

        total = await self.db.fetchval(
            """
            SELECT COUNT(*) FROM notifications
            WHERE recipient_operator_id = $1 AND deleted_at IS NULL
            """,
            operator_id,
        )
        rows = await self.db.fetch(
            """
            SELECT id, event_type, title, body, entity_type, entity_id,
                   link, read_at, created_at
            FROM notifications
            WHERE recipient_operator_id = $1 AND deleted_at IS NULL
            ORDER BY (read_at IS NOT NULL) ASC, created_at DESC
            LIMIT $2 OFFSET $3
            """,
            operator_id, per_page, offset,
        )
        return [dict(r) for r in rows], total or 0

    async def unread_count(self, operator_id: str) -> int:
        """Unread feed rows for the bell badge."""
        count = await self.db.fetchval(
            """
            SELECT COUNT(*) FROM notifications
            WHERE recipient_operator_id = $1 AND read_at IS NULL
              AND deleted_at IS NULL
            """,
            operator_id,
        )
        return count or 0

    async def mark_read(
        self, notification_id: str, operator_id: str
    ) -> Optional[dict]:
        """Mark one feed row read; only the recipient may mark their own.

        Returns the updated row, or None when missing / already read /
        owned by another operator (never leaked).
        """
        now = datetime.now(timezone.utc).isoformat()
        result = await self.db.execute(
            """
            UPDATE notifications
            SET read_at = $1
            WHERE id = $2 AND recipient_operator_id = $3
              AND read_at IS NULL AND deleted_at IS NULL
            """,
            now, notification_id, operator_id,
        )
        if int(str(result).split()[-1]) == 0:
            return None
        row = await self.db.fetchrow(
            """
            SELECT id, event_type, title, body, entity_type, entity_id,
                   link, read_at, created_at
            FROM notifications
            WHERE id = $1 AND recipient_operator_id = $2 AND deleted_at IS NULL
            """,
            notification_id, operator_id,
        )
        return dict(row) if row else None

    async def mark_all_read(self, operator_id: str) -> int:
        """Mark every unread feed row read; returns the row count updated."""
        now = datetime.now(timezone.utc).isoformat()
        result = await self.db.execute(
            """
            UPDATE notifications
            SET read_at = $1
            WHERE recipient_operator_id = $2 AND read_at IS NULL
              AND deleted_at IS NULL
            """,
            now, operator_id,
        )
        return int(str(result).split()[-1])

    # ══════════════════════════════════════════════════════════════════════
    # PREFERENCES — two-tier model
    # ══════════════════════════════════════════════════════════════════════

    async def get_preferences(
        self, operator_id: str, organization_id: Optional[str]
    ) -> list[dict]:
        """
        Full catalog merged with the effective state for this operator:
        mandatory items reflect the org-wide admin switch; optional items
        reflect the operator's own toggle (missing row = enabled).
        """
        org_prefs = await self.db.fetch(
            """
            SELECT event_type, enabled FROM notification_preferences
            WHERE organization_id = $1 AND recipient_operator_id IS NULL
            """,
            organization_id or DEFAULT_ORG_ID,
        )
        user_prefs = await self.db.fetch(
            """
            SELECT event_type, enabled FROM notification_preferences
            WHERE recipient_operator_id = $1
            """,
            operator_id,
        )
        org_map = {str(r["event_type"]): bool(r["enabled"]) for r in org_prefs}
        user_map = {str(r["event_type"]): bool(r["enabled"]) for r in user_prefs}

        items = []
        for event_type, entry in NOTIFICATION_CATALOG.items():
            if entry["tier"] == TIER_MANDATORY:
                enabled = org_map.get(event_type, True)
            else:
                enabled = user_map.get(event_type, True)
            items.append({
                "event_type": event_type,
                "tier": entry["tier"],
                "label": entry["label"],
                "description": entry["description"],
                "enabled": enabled,
            })
        return items

    async def update_preference(
        self,
        operator_id: str,
        organization_id: Optional[str],
        event_type: str,
        enabled: bool,
        updated_by: Optional[str] = None,
    ) -> dict:
        """
        Toggle one OPTIONAL-tier event for the caller. Mandatory events are
        not user-controllable -> NotificationPreferenceError.
        """
        entry = NOTIFICATION_CATALOG.get(event_type)
        if entry is None:
            raise NotificationPreferenceError("Unknown notification type.")
        if entry["tier"] != TIER_OPTIONAL:
            raise NotificationPreferenceError(
                "This notification is controlled organization-wide by an administrator."
            )

        now = datetime.now(timezone.utc).isoformat()
        await self.db.execute(
            """
            INSERT INTO notification_preferences (
                id, organization_id, recipient_operator_id, event_type,
                enabled, updated_by, updated_at
            ) VALUES ($1,$2,$3,$4,$5,$6,$7)
            ON CONFLICT (recipient_operator_id, event_type)
            WHERE recipient_operator_id IS NOT NULL
            DO UPDATE SET enabled = EXCLUDED.enabled,
                          updated_by = EXCLUDED.updated_by,
                          updated_at = EXCLUDED.updated_at
            """,
            str(uuid.uuid4()), organization_id or DEFAULT_ORG_ID,
            operator_id, event_type, 1 if enabled else 0, updated_by, now,
        )
        return {"event_type": event_type, "tier": TIER_OPTIONAL, "enabled": enabled}

    async def get_org_preferences(self, organization_id: Optional[str]) -> list[dict]:
        """Mandatory-tier catalog with the org-wide admin switches (ADMIN)."""
        org_prefs = await self.db.fetch(
            """
            SELECT event_type, enabled FROM notification_preferences
            WHERE organization_id = $1 AND recipient_operator_id IS NULL
            """,
            organization_id or DEFAULT_ORG_ID,
        )
        org_map = {str(r["event_type"]): bool(r["enabled"]) for r in org_prefs}

        items = []
        for event_type, entry in NOTIFICATION_CATALOG.items():
            if entry["tier"] != TIER_MANDATORY:
                continue
            items.append({
                "event_type": event_type,
                "tier": TIER_MANDATORY,
                "label": entry["label"],
                "description": entry["description"],
                "enabled": org_map.get(event_type, True),
            })
        return items

    async def update_org_preference(
        self,
        organization_id: Optional[str],
        event_type: str,
        enabled: bool,
        updated_by: Optional[str] = None,
    ) -> dict:
        """
        Toggle one MANDATORY-tier event org-wide (ADMIN only). Optional
        events live per-user and are rejected here.
        """
        entry = NOTIFICATION_CATALOG.get(event_type)
        if entry is None:
            raise NotificationPreferenceError("Unknown notification type.")
        if entry["tier"] != TIER_MANDATORY:
            raise NotificationPreferenceError(
                "This notification is controlled per-user and cannot be set organization-wide."
            )

        now = datetime.now(timezone.utc).isoformat()
        await self.db.execute(
            """
            INSERT INTO notification_preferences (
                id, organization_id, recipient_operator_id, event_type,
                enabled, updated_by, updated_at
            ) VALUES ($1,$2,NULL,$3,$4,$5,$6)
            ON CONFLICT (organization_id, event_type)
            WHERE recipient_operator_id IS NULL
            DO UPDATE SET enabled = EXCLUDED.enabled,
                          updated_by = EXCLUDED.updated_by,
                          updated_at = EXCLUDED.updated_at
            """,
            str(uuid.uuid4()), organization_id or DEFAULT_ORG_ID,
            event_type, 1 if enabled else 0, updated_by, now,
        )
        return {"event_type": event_type, "tier": TIER_MANDATORY, "enabled": enabled}
