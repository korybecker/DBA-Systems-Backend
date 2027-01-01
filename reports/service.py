"""
backend/reports/service.py

ReportsService: all SQL and business rules for the per-organization email
report subscription system.

Model (Phase 5F.1B.4):
- report_subscriptions rows are per (organization, report_type).
- Organization scope is explicit and mandatory for every settings, delivery
  recording and per-organization subscriber resolution operation. There is no
  implicit DEFAULT_ORG_ID fallback.
- NULL-organization global report rows are retired from effective settings and
  delivery resolution. Existing global/historical rows are preserved unchanged
  for the mandatory pre-production reconciliation.
- get_subscribers() is the runner-facing query: enabled explicit org rows for
  approved, non-demo, non-training organizations. It never applies a global
  default row. Optional organization_id targets one explicitly selected
  organization for manual execution.
- Schedules are fixed per catalog report type; incompatible historical stored
  schedule values are surfaced (schedule_incompatible) and never rewritten on
  read.

Refs: AGENTS.md reporting design (per-org admin-configurable recipients,
Resend delivery, RFC 7807 error shapes).
"""

from __future__ import annotations

import json
import uuid
from datetime import datetime, timezone
from typing import Optional

import asyncpg

from auth.service import (
    OrganizationPendingError,
    OrganizationRequiredError,
    load_eligible_operator_organization,
)
from core.authorization import normalize_organization_id, require_organization_id
from core.demo import DEMO_ORG_ID
from core.training import TRAINING_ORG_PREFIX, is_training_org, is_training_restricted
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


class InvalidScheduleError(ValueError):
    """Raised when a write requests a schedule other than the fixed one."""


class SubscriptionValidationError(ValueError):
    """Raised when a subscription configuration is invalid."""


class ReportsService:
    """Service class for report-subscription operations."""

    def __init__(self, db: asyncpg.Connection):
        self.db = db

    # ══════════════════════════════════════════════════════════════════════
    # READS — organization's explicit subscription view for the admin panel
    # ══════════════════════════════════════════════════════════════════════

    async def get_subscriptions(self, organization_id: Optional[str]) -> list[dict]:
        """
        Return one resolved subscription per catalog report type from the
        organization's own rows only (no NULL-org global fallback). Missing
        rows use catalog defaults with enabled=False. Incompatible historical
        schedules are identified without rewriting the stored row.
        """
        org_id = require_organization_id(organization_id, context="report settings")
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
        org_by_type = {row["report_type"]: dict(row) for row in org_rows}

        items = []
        for report_type in report_types:
            meta = REPORT_CATALOG[report_type]
            fixed_schedule = str(meta["default_schedule"])
            org_row = org_by_type.get(report_type)

            if org_row is not None:
                recipients = _parse_recipients(org_row.get("recipients_json"))
                stored_schedule = org_row.get("schedule")
                schedule_incompatible = bool(
                    stored_schedule and stored_schedule != fixed_schedule
                )
                enabled = bool(org_row.get("enabled"))
                last_sent_at = org_row.get("last_sent_at")
                is_org_override = True
            else:
                recipients = []
                stored_schedule = None
                schedule_incompatible = False
                enabled = False
                last_sent_at = None
                is_org_override = False

            items.append({
                "report_type": report_type,
                "label": meta["label"],
                "description": meta["description"],
                "default_schedule": fixed_schedule,
                "allowed_schedules": list(meta["allowed_schedules"]),
                "schedule_description": str(meta.get("schedule_description", "")),
                "recipients": recipients,
                "schedule": fixed_schedule,
                "stored_schedule": stored_schedule,
                "schedule_incompatible": schedule_incompatible,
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
        schedule: Optional[str] = None,
        enabled: bool = True,
    ) -> dict:
        """
        Insert or update the organization's explicit subscription row.

        The schedule is fixed by the catalog: an omitted schedule resolves to
        the fixed value and an incompatible explicit value is rejected. An
        enabled subscription requires at least one recipient; a disabled
        subscription may retain an empty recipient list.
        """
        if report_type not in REPORT_CATALOG:
            raise UnknownReportTypeError(report_type)

        org_id = require_organization_id(organization_id, context="report settings")
        meta = REPORT_CATALOG[report_type]
        fixed_schedule = str(meta["default_schedule"])
        if schedule is not None and schedule != fixed_schedule:
            raise InvalidScheduleError(
                f"Report '{report_type}' has fixed schedule '{fixed_schedule}'; "
                f"'{schedule}' is not supported."
            )

        cleaned = [str(e).strip().lower() for e in recipients if str(e).strip()]
        if enabled and not cleaned:
            raise SubscriptionValidationError(
                "At least one recipient is required when the report is enabled."
            )
        if len(cleaned) > 50:
            raise SubscriptionValidationError("A report may have at most 50 recipients.")

        now = datetime.now(timezone.utc).isoformat()
        recipients_json = json.dumps(cleaned)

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
            fixed_schedule, 1 if enabled else 0, now,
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

    async def get_subscribers(
        self,
        report_type: str,
        organization_id: Optional[str] = None,
    ) -> list[dict]:
        """
        Return [{"organization_id", "recipients", "last_sent_at"}] for the
        runner: enabled explicit organization rows only. Organizations must be
        non-empty, approved, non-demo and non-training. NULL-org global rows
        never contribute subscribers. When organization_id is explicitly
        provided, resolution is constrained to that organization.
        """
        if report_type not in REPORT_CATALOG:
            return []

        training_pattern = f"{TRAINING_ORG_PREFIX}%"
        if organization_id is not None:
            selected_org = require_organization_id(
                organization_id, context="report delivery"
            )
            org_rows = await self.db.fetch(
                """
                SELECT s.organization_id AS org_id, s.recipients_json, s.last_sent_at
                FROM report_subscriptions s
                JOIN organizations o ON o.id = s.organization_id
                WHERE s.report_type = $1
                  AND s.deleted_at IS NULL
                  AND s.enabled = 1
                  AND s.organization_id IS NOT NULL
                  AND btrim(s.organization_id) <> ''
                  AND o.is_approved = 1
                  AND COALESCE(o.is_demo, 0) = 0
                  AND o.id <> $3
                  AND o.id NOT LIKE $4
                  AND s.organization_id = $2
                """,
                report_type, selected_org, DEMO_ORG_ID, training_pattern,
            )
        else:
            org_rows = await self.db.fetch(
                """
                SELECT s.organization_id AS org_id, s.recipients_json, s.last_sent_at
                FROM report_subscriptions s
                JOIN organizations o ON o.id = s.organization_id
                WHERE s.report_type = $1
                  AND s.deleted_at IS NULL
                  AND s.enabled = 1
                  AND s.organization_id IS NOT NULL
                  AND btrim(s.organization_id) <> ''
                  AND o.is_approved = 1
                  AND COALESCE(o.is_demo, 0) = 0
                  AND o.id <> $2
                  AND o.id NOT LIKE $3
                """,
                report_type, DEMO_ORG_ID, training_pattern,
            )

        subscribers = []
        for row in org_rows:
            org_id = normalize_organization_id(row["org_id"])
            if org_id is None:
                continue
            recipients = _parse_recipients(row["recipients_json"])
            if not recipients:
                continue
            subscribers.append({
                "organization_id": org_id,
                "recipients": recipients,
                "last_sent_at": row.get("last_sent_at"),
            })

        return subscribers

    async def resolve_delivery(
        self,
        organization_id: Optional[str],
        report_type: str,
    ) -> Optional[dict]:
        """
        Revalidate live organization eligibility and current explicit
        subscription configuration for one organization immediately before
        report generation and delivery. Returns None when ineligible,
        unapproved, demo/training, missing its own subscription, disabled, or
        configured without recipients.
        """
        org_id = require_organization_id(organization_id, context="report delivery")
        if report_type not in REPORT_CATALOG:
            return None

        row = await self.db.fetchrow(
            """
            SELECT s.organization_id AS org_id, s.recipients_json, s.last_sent_at
            FROM report_subscriptions s
            JOIN organizations o ON o.id = s.organization_id
            WHERE s.organization_id = $1
              AND s.report_type = $2
              AND s.deleted_at IS NULL
              AND s.enabled = 1
              AND btrim(s.organization_id) <> ''
              AND o.is_approved = 1
              AND COALESCE(o.is_demo, 0) = 0
              AND o.id <> $3
              AND o.id NOT LIKE $4
            LIMIT 1
            """,
            org_id, report_type, DEMO_ORG_ID, f"{TRAINING_ORG_PREFIX}%",
        )
        if row is None:
            return None
        recipients = _parse_recipients(row["recipients_json"])
        if not recipients:
            return None
        return {
            "organization_id": org_id,
            "recipients": recipients,
            "last_sent_at": row.get("last_sent_at"),
        }

    async def is_live_eligible_notification_recipient(
        self,
        organization_id: Optional[str],
        operator_id: Optional[str],
    ) -> bool:
        """Canonical live org + operator eligibility check for notifications.

        Reuses auth.service.load_eligible_operator_organization for the live
        approved-organization requirement, then excludes demo/training
        organizations and operators who are deleted, inactive, belong to a
        different organization, or are training-restricted.
        """
        org_id = require_organization_id(
            organization_id, context="notification recipient"
        )
        recipient_id = str(operator_id or "").strip()
        if not recipient_id:
            return False
        if org_id == DEMO_ORG_ID or is_training_org(org_id):
            return False
        try:
            org = await load_eligible_operator_organization(self.db, org_id)
        except (OrganizationRequiredError, OrganizationPendingError):
            return False
        if bool(org.get("is_demo")) or org.get("id") == DEMO_ORG_ID:
            return False

        row = await self.db.fetchrow(
            """
            SELECT id, organization_id, role, is_active, deleted_at,
                   training_required, training_qualified_at,
                   training_requalification_required
            FROM operators
            WHERE id = $1
            """,
            recipient_id,
        )
        if row is None:
            return False
        if str(row.get("organization_id") or "").strip() != org_id:
            return False
        if row.get("deleted_at") is not None or not bool(row.get("is_active")):
            return False
        if is_training_restricted(
            row.get("role"),
            bool(row.get("training_required", 0)),
            row.get("training_qualified_at"),
            bool(row.get("training_requalification_required", 0)),
        ):
            return False
        return True

    async def record_sent(
        self,
        organization_id: Optional[str],
        report_type: str,
        *,
        sent_at: Optional[str] = None,
    ) -> None:
        """
        Stamp last_sent_at after a successful dispatch. Requires an explicit
        organization and stamps only that organization's own row.
        """
        org_id = require_organization_id(organization_id, context="report delivery")
        now = sent_at or datetime.now(timezone.utc).isoformat()
        await self.db.execute(
            """
            UPDATE report_subscriptions
            SET last_sent_at = $2, updated_at = $2
            WHERE organization_id = $1 AND report_type = $3
              AND deleted_at IS NULL
            """,
            org_id, now, report_type,
        )
