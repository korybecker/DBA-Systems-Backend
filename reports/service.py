"""
backend/reports/service.py

ReportsService: all SQL and business rules for the per-organization email
report subscription system.

Model (mirrors the notification_preferences / contract_templates
precedents):
- report_subscriptions rows are per (organization, report_type). A row with
  organization_id IS NULL is the global platform default for that type.
- Reads merge: an org row shadows the global default; missing rows fall
  back to the global default, then to catalog defaults.
- Writes are org-scoped upserts (ON CONFLICT on the partial unique index
  (organization_id, report_type) WHERE deleted_at IS NULL). Org-less legacy
  admins (seeded/legacy platform accounts) map to DEFAULT_ORG_ID via
  _settings_org(), the same fallback AdminService uses for the telephony
  settings (admin/service.py).
- get_subscribers() is the runner-facing query: enabled org rows for
  approved organizations, plus the global default applied to approved orgs
  without their own row — the dispatcher (reports/tasks.py) consumes it.

Refs: AGENTS.md reporting design (per-org admin-configurable recipients,
Resend delivery, RFC 7807 error shapes).
"""

from __future__ import annotations

import json
import uuid
from datetime import datetime, timezone
from typing import Optional

import asyncpg

from core.models import DEFAULT_ORG_ID
from reports.schemas import REPORT_CATALOG


def _parse_recipients(raw: Optional[str]) -> list[str]:
    """
    Defensive normalization at the storage boundary: recipients_json is a
    JSON array of email strings; corrupt or missing values degrade to [].
    """
    if not raw:
        return []
    try:
        parsed = json.loads(raw)
    except (ValueError, TypeError):
        return []
    if not isinstance(parsed, list):
        return []
    return [str(e).strip().lower() for e in parsed if str(e).strip()]


class UnknownReportTypeError(Exception):
    """Raised when a report_type is not registered in REPORT_CATALOG."""


class ReportsService:
    """Service class for report-subscription operations."""

    def __init__(self, db: asyncpg.Connection):
        self.db = db

    # ══════════════════════════════════════════════════════════════════════
    # ORG RESOLUTION — org-less legacy admins read/write the default org
    # ══════════════════════════════════════════════════════════════════════

    @staticmethod
    def _settings_org(organization_id: Optional[str]) -> str:
        return organization_id or DEFAULT_ORG_ID

    # ══════════════════════════════════════════════════════════════════════
    # READS — merged view for the admin Reports panel
    # ══════════════════════════════════════════════════════════════════════

    async def get_subscriptions(self, organization_id: Optional[str]) -> list[dict]:
        """
        Return one resolved subscription per catalog report type: the org's
        row when present, else the global default row, else catalog defaults.
        """
        org_id = self._settings_org(organization_id)
        report_types = list(REPORT_CATALOG.keys())

        org_rows = await self.db.fetch(
            """
            SELECT * FROM report_subscriptions
            WHERE organization_id = $1
              AND report_type = ANY($2::TEXT[])
              AND deleted_at IS NULL
            """,
            org_id, report_types,
        )
        global_rows = await self.db.fetch(
            """
            SELECT * FROM report_subscriptions
            WHERE organization_id IS NULL
              AND report_type = ANY($1::TEXT[])
              AND deleted_at IS NULL
            """,
            report_types,
        )

        org_by_type = {row["report_type"]: dict(row) for row in org_rows}
        global_by_type = {row["report_type"]: dict(row) for row in global_rows}

        items = []
        for report_type in report_types:
            meta = REPORT_CATALOG[report_type]
            org_row = org_by_type.get(report_type)
            global_row = global_by_type.get(report_type)

            if org_row is not None:
                recipients = _parse_recipients(org_row.get("recipients_json"))
                schedule = org_row.get("schedule") or meta["default_schedule"]
                enabled = bool(org_row.get("enabled"))
                last_sent_at = org_row.get("last_sent_at")
                is_org_override = True
            elif global_row is not None:
                recipients = _parse_recipients(global_row.get("recipients_json"))
                schedule = global_row.get("schedule") or meta["default_schedule"]
                enabled = bool(global_row.get("enabled"))
                last_sent_at = global_row.get("last_sent_at")
                is_org_override = False
            else:
                recipients = []
                schedule = meta["default_schedule"]
                enabled = True
                last_sent_at = None
                is_org_override = False

            items.append({
                "report_type": report_type,
                "label": meta["label"],
                "description": meta["description"],
                "default_schedule": meta["default_schedule"],
                "allowed_schedules": list(meta["allowed_schedules"]),
                "recipients": recipients,
                "schedule": schedule,
                "enabled": enabled,
                "is_org_override": is_org_override,
                "last_sent_at": last_sent_at,
            })

        return items

    # ══════════════════════════════════════════════════════════════════════
    # WRITES — org-scoped upsert (ADMIN only, gated in the router)
    # ══════════════════════════════════════════════════════════════════════

    async def upsert_subscription(
        self,
        organization_id: Optional[str],
        report_type: str,
        recipients: list[str],
        schedule: str,
        enabled: bool,
    ) -> dict:
        """
        Insert or update the org's subscription row for report_type.

        The conflict target matches the partial unique index
        (organization_id, report_type) WHERE deleted_at IS NULL, so the
        write is idempotent for any org row. The org row always exists after
        this call (the default org is backfilled by migration 003, but a
        fallback INSERT keeps the upsert safe in the impossible case it does
        not — AdminService.update_org_settings precedent).
        """
        if report_type not in REPORT_CATALOG:
            raise UnknownReportTypeError(report_type)

        org_id = self._settings_org(organization_id)
        now = datetime.now(timezone.utc).isoformat()
        recipients_json = json.dumps([e.strip().lower() for e in recipients])

        await self.db.execute(
            """
            INSERT INTO report_subscriptions (
                id, organization_id, report_type, recipients_json, schedule,
                enabled, created_at, updated_at
            )
            VALUES ($1, $2, $3, $4, $5, $6, $7, $7)
            ON CONFLICT (organization_id, report_type) WHERE deleted_at IS NULL
            DO UPDATE SET
                recipients_json = EXCLUDED.recipients_json,
                schedule = EXCLUDED.schedule,
                enabled = EXCLUDED.enabled,
                updated_at = EXCLUDED.updated_at
            """,
            str(uuid.uuid4()), org_id, report_type, recipients_json,
            schedule, 1 if enabled else 0, now,
        )

        row = await self.db.fetchrow(
            """
            SELECT * FROM report_subscriptions
            WHERE organization_id = $1 AND report_type = $2
              AND deleted_at IS NULL
            LIMIT 1
            """,
            org_id, report_type,
        )
        return dict(row)

    # ══════════════════════════════════════════════════════════════════════
    # RUNNER-FACING — used by reports/tasks.py dispatch
    # ══════════════════════════════════════════════════════════════════════

    async def get_subscribers(self, report_type: str) -> list[dict]:
        """
        Return [{"organization_id", "recipients"}] for the runner: enabled
        org rows of approved organizations, plus the global default row
        applied to approved orgs without their own row. Organizations with
        no recipients are skipped.
        """
        if report_type not in REPORT_CATALOG:
            return []

        org_rows = await self.db.fetch(
            """
            SELECT s.organization_id AS org_id, s.recipients_json
            FROM report_subscriptions s
            JOIN organizations o ON o.id = s.organization_id
            WHERE s.report_type = $1
              AND s.deleted_at IS NULL
              AND s.enabled = 1
              AND o.is_approved = 1
            """,
            report_type,
        )

        global_row = await self.db.fetchrow(
            """
            SELECT recipients_json FROM report_subscriptions
            WHERE organization_id IS NULL AND report_type = $1
              AND deleted_at IS NULL AND enabled = 1
            LIMIT 1
            """,
            report_type,
        )
        global_recipients = _parse_recipients(
            global_row["recipients_json"] if global_row else None
        )

        subscribers = []
        orgs_with_rows = []
        for row in org_rows:
            orgs_with_rows.append(row["org_id"])
            recipients = _parse_recipients(row["recipients_json"])
            if recipients:
                subscribers.append({
                    "organization_id": row["org_id"],
                    "recipients": recipients,
                })

        if global_recipients:
            # An org with ANY row of its own (enabled or disabled) is exempt
            # from the global default: a stored disabled row is an explicit
            # opt-out, mirroring contract_templates shadow semantics — the
            # org row always wins over the global row.
            without_row = await self.db.fetch(
                """
                SELECT id AS org_id FROM organizations
                WHERE is_approved = 1
                  AND NOT EXISTS (
                      SELECT 1 FROM report_subscriptions s
                      WHERE s.organization_id = organizations.id
                        AND s.report_type = $1
                        AND s.deleted_at IS NULL
                  )
                """,
                report_type,
            )
            for row in without_row:
                if row["org_id"] not in orgs_with_rows:
                    subscribers.append({
                        "organization_id": row["org_id"],
                        "recipients": list(global_recipients),
                    })

        return subscribers

    async def record_sent(self, organization_id: Optional[str], report_type: str) -> None:
        """
        Stamp last_sent_at after a successful dispatch. Only the org's own
        row is stamped (a global-default delivery has no org row to write).
        """
        org_id = self._settings_org(organization_id)
        now = datetime.now(timezone.utc).isoformat()
        await self.db.execute(
            """
            UPDATE report_subscriptions
            SET last_sent_at = $2, updated_at = $2
            WHERE organization_id = $1 AND report_type = $3
              AND deleted_at IS NULL
            """,
            org_id, now, report_type,
        )
