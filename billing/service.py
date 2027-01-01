"""
backend/billing/service.py

Billing & Infrastructure Expenses service (migration 009, extended by
migration 039). Owns every SQL statement and all cost math for the module:

- Static expense CRUD on expense_items (org-scoped, soft-deleted) with
  tax-audit fields and an append-only expense_item_history trail: every
  create/update/soft-delete records an immutable JSON snapshot plus the acting
  operator, so a later correction never erases the prior amount.
- Monthly run rate: monthly-equivalent of recurring expenses (yearly / 12);
  one_time costs are explicitly excluded from the projection but spike the
  current MTD actuals (approved plan, one-time decision).
- MTD static actuals: prorated by days active inside the current calendar
  month (from start_date / until end_date), one_time counted in full in the
  month it lands.
- Twilio usage: daily snapshots synced from the Usage Records API through
  TwilioService; Meta ad spend: daily snapshots synced from the Marketing API
  Insights endpoint through MetaAdsService (cross-domain rule: never raw httpx
  here). Both syncs are on-demand-when-stale (6h TTL + must cover yesterday);
  read paths serve stale snapshots with a stale flag when a refresh fails, so
  the page never breaks on an upstream outage. Only the explicit /sync
  endpoints surface 502.

All money is integer cents at rest; the schemas handle dollar conversion.
Proration uses Decimal with ROUND_HALF_UP — never float math.
"""

from __future__ import annotations

import json
import logging
import uuid
from calendar import monthrange
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal, ROUND_HALF_UP

import httpx

from core.authorization import require_organization_id
from core.models import DEFAULT_ORG_ID
from facebook_leads.service import (
    MetaAdsAPIError,
    MetaAdsError,
    MetaAdsNotConfiguredError,
    get_meta_ads_service,
)
from twilio_integration.service import TwilioService, get_twilio_service

logger = logging.getLogger(__name__)

# Platform-wide Twilio and Meta snapshots have no organization attribution.
# They belong to the primary Driven By Assets organization's financial reports
# only; other organizations never see them.
PRIMARY_ORG_ID = DEFAULT_ORG_ID

# Categories synced from the Twilio Usage Records API. `calls` is the
# aggregate voice category — never combine it with calls-inbound/outbound
# (double counting). `phonenumbers` is the single source of truth for
# phone-number rental (approved plan D4 — no static expense row for it).
TWILIO_USAGE_CATEGORIES = ("calls", "recordings", "recordingstorage", "phonenumbers")

# On-demand sync freshness: snapshots younger than this AND covering
# yesterday are served without an upstream round-trip.
SYNC_STALENESS_HOURS = 6
META_SYNC_STALENESS_HOURS = 6

# Each sync refreshes a rolling window so late-arriving records and partial
# current-day data are corrected by the next sync's upsert.
SYNC_WINDOW_DAYS = 30
META_SYNC_WINDOW_DAYS = 30

# Default tax category when a client omits it (mirrors the DB DEFAULT).
DEFAULT_TAX_CATEGORY = "other"


class TwilioSyncError(Exception):
    """Raised when the Twilio Usage Records API call fails."""


class TwilioNotConfiguredError(Exception):
    """Raised when a sync is requested but Twilio credentials are unset."""


class MetaSyncError(Exception):
    """Raised when the Meta Marketing API Insights call fails."""


# ─────────────────────────────────────────────────────────────────────────────
# COST MATH — pure functions (unit-tested directly)
# ─────────────────────────────────────────────────────────────────────────────

def monthly_equivalent_cents(cadence: str, amount_cents: int) -> int | None:
    """
    Monthly-equivalent cost of one expense. one_time returns None: it must
    never contribute to the projected run rate.
    """
    if cadence == "monthly":
        return amount_cents
    if cadence == "yearly":
        return int((Decimal(amount_cents) / 12).quantize(Decimal("1"), rounding=ROUND_HALF_UP))
    return None


def period_static_cents(
    expenses: list[dict], period_start: date, period_end: date
) -> int:
    """
    Static cost inside one calendar month period [period_start, period_end]:
    recurring expenses prorated by days active in the month; one_time
    expenses counted in full when their start_date falls inside the period.
    """
    if period_end < period_start:
        raise ValueError("period_end must be on or after period_start.")
    month_anchor = period_start
    days_in_month = monthrange(month_anchor.year, month_anchor.month)[1]
    total = 0

    for row in expenses:
        start = date.fromisoformat(row["start_date"])
        end = date.fromisoformat(row["end_date"]) if row.get("end_date") else None
        amount = row["amount_cents"]

        if row["cadence"] == "one_time":
            if period_start <= start <= period_end:
                total += amount
            continue

        active_from = max(start, period_start)
        active_to = min(end, period_end) if end else period_end
        if active_from > active_to:
            continue

        days_active = (active_to - active_from).days + 1
        monthly = monthly_equivalent_cents(row["cadence"], amount)
        if monthly is None:
            continue
        total += int(
            (Decimal(monthly) * days_active / days_in_month).quantize(
                Decimal("1"), rounding=ROUND_HALF_UP
            )
        )

    return total


def mtd_static_cents(expenses: list[dict], today: date) -> int:
    """
    Month-to-date static cost: recurring expenses prorated by days active in
    the current month up to `today`; one_time expenses counted in full when
    their start_date falls inside [month start, today].
    """
    return period_static_cents(expenses, today.replace(day=1), today)


def run_rate_cents(expenses: list[dict], today: date) -> int:
    """
    Projected monthly burn: monthly-equivalents of recurring expenses that
    are active today or committed to start in the future (a run rate is a
    steady-state projection, so a future start_date still counts). Expenses
    whose end_date has passed are excluded.
    """
    total = 0
    for row in expenses:
        monthly = monthly_equivalent_cents(row["cadence"], row["amount_cents"])
        if monthly is None:
            continue  # one_time never projects
        end = date.fromisoformat(row["end_date"]) if row.get("end_date") else None
        if end and end < today:
            continue
        total += monthly
    return total


# ─────────────────────────────────────────────────────────────────────────────
# SERVICE
# ─────────────────────────────────────────────────────────────────────────────

_UNSET = object()

_UPSERT_SNAPSHOT_SQL = """
    INSERT INTO twilio_usage_snapshots (
        id, category, usage_date, usage_quantity, usage_unit,
        usage_count, price_cents, description, synced_at
    )
    VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
    ON CONFLICT (category, usage_date) DO UPDATE SET
        usage_quantity = EXCLUDED.usage_quantity,
        usage_unit = EXCLUDED.usage_unit,
        usage_count = EXCLUDED.usage_count,
        price_cents = EXCLUDED.price_cents,
        description = EXCLUDED.description,
        synced_at = EXCLUDED.synced_at
"""

_UPSERT_META_SQL = """
    INSERT INTO meta_ad_spend_snapshots (
        id, ad_account_id, usage_date, spend_cents, currency, synced_at
    )
    VALUES ($1, $2, $3, $4, $5, $6)
    ON CONFLICT (ad_account_id, usage_date) DO UPDATE SET
        spend_cents = EXCLUDED.spend_cents,
        currency = EXCLUDED.currency,
        synced_at = EXCLUDED.synced_at
"""

_DELETE_TWILIO_SNAPSHOT_SQL = """
    DELETE FROM twilio_usage_snapshots
    WHERE category = $1
      AND usage_date >= $2
      AND usage_date <= $3
      AND usage_date <> ALL($4::TEXT[])
"""

_DELETE_META_SNAPSHOT_SQL = """
    DELETE FROM meta_ad_spend_snapshots
    WHERE ad_account_id = $1
      AND usage_date >= $2
      AND usage_date <= $3
      AND usage_date <> ALL($4::TEXT[])
"""

_UPSERT_COVERAGE_SQL = """
    INSERT INTO billing_snapshot_coverage (
        provider, scope_key, period_start, period_end, verified_at, record_count
    )
    VALUES ($1, $2, $3, $4, $5, $6)
    ON CONFLICT (provider, scope_key, period_start, period_end) DO UPDATE SET
        verified_at = EXCLUDED.verified_at,
        record_count = EXCLUDED.record_count
"""

class _ProviderResponseError(Exception):
    """Provider payload failed structural validation before reconciliation."""


COVERAGE_COMPLETE = "complete"
COVERAGE_VERIFIED_ZERO = "verified_zero"
COVERAGE_STALE = "stale"
COVERAGE_MISSING = "missing"
COVERAGE_UNCONFIGURED = "unconfigured"
COVERAGE_NOT_APPLICABLE = "not_applicable"

_INSERT_HISTORY_SQL = """
    INSERT INTO expense_item_history (
        id, expense_id, organization_id, action, snapshot,
        actor_operator_id, changed_at
    )
    VALUES ($1, $2, $3, $4, $5, $6, $7)
"""


class BillingService:
    def __init__(self, db, twilio: TwilioService | None = None, meta_ads=None):
        self.db = db
        # Lazy: constructing TwilioService/MetaAdsService must not be able to
        # break billing reads. The configured-ness gate is is_configured();
        # the try/except is defense-in-depth for client-library versions that
        # raise when credentials are unset.
        self._twilio = twilio if twilio is not None else _UNSET
        self._meta = meta_ads if meta_ads is not None else _UNSET

    def _get_twilio(self) -> TwilioService | None:
        if self._twilio is _UNSET:
            try:
                self._twilio = get_twilio_service()
            except Exception:
                self._twilio = None
        return self._twilio

    def _get_meta(self):
        if self._meta is _UNSET:
            try:
                self._meta = get_meta_ads_service()
            except Exception:
                self._meta = None
        return self._meta

    # ── Expense CRUD ──────────────────────────────────────────────────────

    @staticmethod
    def _row_to_response(row: dict) -> dict:
        """Map a DB row to the response shape (amount_cents -> amount)."""
        return {
            "id": row["id"],
            "name": row["name"],
            "vendor": row["vendor"],
            "amount": row["amount_cents"],
            "cadence": row["cadence"],
            "start_date": row["start_date"],
            "end_date": row.get("end_date"),
            "notes": row.get("notes"),
            "invoice_number": row.get("invoice_number"),
            "tax_category": row.get("tax_category") or DEFAULT_TAX_CATEGORY,
            "payment_date": row.get("payment_date"),
            # Stored as INTEGER 0/1; the schema coerces back to bool.
            "tax_deductible": row.get("tax_deductible", 1),
            "monthly_equivalent": monthly_equivalent_cents(row["cadence"], row["amount_cents"]),
            "created_at": row["created_at"],
            "updated_at": row["updated_at"],
        }

    async def _record_history(
        self,
        expense_id: str,
        organization_id: str | None,
        action: str,
        row: dict,
        actor_operator_id: str | None,
    ) -> None:
        """
        Append one immutable audit snapshot (the raw DB row, cents preserved)
        recording who changed what and when. Ordered after the primary write;
        a failure surfaces loudly rather than silently dropping audit data.
        """
        await self.db.execute(
            _INSERT_HISTORY_SQL,
            str(uuid.uuid4()),
            expense_id,
            organization_id,
            action,
            json.dumps(dict(row), default=str, sort_keys=True),
            actor_operator_id,
            datetime.now(timezone.utc).isoformat(),
        )

    async def list_expenses(
        self,
        organization_id: str | None,
        page: int = 1,
        per_page: int = 50,
    ) -> tuple[list[dict], int]:
        """Paginated non-deleted expenses, org-scoped when an org is given."""
        page = max(1, page)
        per_page = min(max(1, per_page), 100)
        offset = (page - 1) * per_page

        where_clauses = ["deleted_at IS NULL"]
        params: list = []
        param_idx = 1

        # Tenant scope (None = system path, unscoped — migration 006 pattern).
        if organization_id:
            where_clauses.append(f"organization_id = ${param_idx}")
            params.append(organization_id)
            param_idx += 1

        where_sql = " AND ".join(where_clauses)
        base_query = f"FROM expense_items WHERE {where_sql}"

        total = await self.db.fetchval(f"SELECT COUNT(*) {base_query}", *params)

        params.extend([per_page, offset])
        rows = await self.db.fetch(
            f"SELECT * {base_query} ORDER BY start_date ASC, created_at ASC "
            f"LIMIT ${param_idx} OFFSET ${param_idx + 1}",
            *params,
        )

        return [self._row_to_response(dict(row)) for row in rows], total or 0

    async def create_expense(
        self,
        organization_id: str | None,
        data: dict,
        actor_operator_id: str | None = None,
    ) -> dict:
        """Insert one expense. `data["amount"]` is already integer cents."""
        now = datetime.now(timezone.utc).isoformat()
        expense_id = str(uuid.uuid4())
        # bool -> INTEGER 0/1: asyncpg maps a Python bool to BOOLEAN, which the
        # INTEGER CHECK would reject, so convert explicitly.
        tax_deductible = 1 if data.get("tax_deductible", True) else 0

        await self.db.execute(
            """
            INSERT INTO expense_items (
                id, organization_id, name, vendor, amount_cents, cadence,
                start_date, end_date, notes, invoice_number, tax_category,
                payment_date, tax_deductible, created_at, updated_at, deleted_at
            )
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $14, NULL)
            """,
            expense_id, organization_id, data["name"], data["vendor"],
            data["amount"], data["cadence"], data["start_date"],
            data.get("end_date"), data.get("notes"), data.get("invoice_number"),
            data.get("tax_category") or DEFAULT_TAX_CATEGORY,
            data.get("payment_date"), tax_deductible, now,
        )

        row = await self.db.fetchrow("SELECT * FROM expense_items WHERE id = $1", expense_id)
        await self._record_history(expense_id, organization_id, "created", row, actor_operator_id)
        return self._row_to_response(dict(row))

    async def update_expense(
        self,
        expense_id: str,
        organization_id: str | None,
        fields: dict,
        actor_operator_id: str | None = None,
    ) -> dict | None:
        """
        Apply a partial update (exclude_unset semantics: omitted fields are
        untouched, explicit nulls clear). Returns None when the expense does
        not exist in scope — the router raises 404.
        """
        if "amount" in fields:
            fields["amount_cents"] = fields.pop("amount")
        if "tax_deductible" in fields and fields["tax_deductible"] is not None:
            fields["tax_deductible"] = 1 if fields["tax_deductible"] else 0

        set_clauses = []
        params: list = []
        param_idx = 1
        for key, value in fields.items():
            set_clauses.append(f"{key} = ${param_idx}")
            params.append(value)
            param_idx += 1

        now = datetime.now(timezone.utc).isoformat()
        set_clauses.append(f"updated_at = ${param_idx}")
        params.append(now)
        param_idx += 1

        params.append(expense_id)
        id_idx = param_idx
        param_idx += 1

        org_clause = ""
        if organization_id:
            org_clause = f" AND organization_id = ${param_idx}"
            params.append(organization_id)
            param_idx += 1

        result = await self.db.execute(
            f"UPDATE expense_items SET {', '.join(set_clauses)} "
            f"WHERE id = ${id_idx} AND deleted_at IS NULL{org_clause}",
            *params,
        )
        if int(result.split()[-1]) == 0:
            return None

        row = await self.db.fetchrow("SELECT * FROM expense_items WHERE id = $1", expense_id)
        if row is None:
            return None
        await self._record_history(expense_id, organization_id, "updated", row, actor_operator_id)
        return self._row_to_response(dict(row))

    async def delete_expense(
        self,
        expense_id: str,
        organization_id: str | None,
        actor_operator_id: str | None = None,
    ) -> bool:
        """Soft-delete (deleted_at). False when not found in scope."""
        now = datetime.now(timezone.utc).isoformat()

        params: list = [now, expense_id]
        org_clause = ""
        if organization_id:
            org_clause = " AND organization_id = $3"
            params.append(organization_id)

        result = await self.db.execute(
            f"UPDATE expense_items SET deleted_at = $1 "
            f"WHERE id = $2 AND deleted_at IS NULL{org_clause}",
            *params,
        )
        if int(result.split()[-1]) == 0:
            return False

        # Snapshot the row AFTER the delete so the audit record captures the
        # terminal deleted_at (the amount is preserved, never erased).
        row = await self.db.fetchrow("SELECT * FROM expense_items WHERE id = $1", expense_id)
        if row is not None:
            await self._record_history(expense_id, organization_id, "deleted", row, actor_operator_id)
        return True

    # ── Summary ───────────────────────────────────────────────────────────

    async def get_summary(
        self,
        organization_id: str | None,
        *,
        period_start: str | None = None,
        period_end: str | None = None,
        refresh_snapshots: bool = True,
    ) -> dict:
        """
        Organization-scoped billing summary. Explicit organization scope is
        required; expenses are strictly the organization's own records.

        Platform-wide Twilio/Meta snapshot costs are included only for the
        primary Driven By Assets organization. Other organizations receive
        zero platform costs and never trigger a platform snapshot sync.

        Optional period_start/period_end (inclusive YYYY-MM-DD) select a
        previous-calendar-month report window; when omitted the summary is
        month-to-date. refresh_snapshots=False is the read-only dry-run mode
        (no Twilio/Meta sync or writes).
        """
        org_id = require_organization_id(organization_id, context="billing summary")
        include_platform_costs = org_id == PRIMARY_ORG_ID
        explicit_period = period_start is not None or period_end is not None

        if explicit_period:
            if not period_start or not period_end:
                raise ValueError("period_start and period_end must be provided together.")
            start_day = date.fromisoformat(str(period_start)[:10])
            end_day = date.fromisoformat(str(period_end)[:10])
            if end_day < start_day:
                raise ValueError("period_end must be on or after period_start.")
        else:
            end_day = datetime.now(timezone.utc).date()
            start_day = end_day.replace(day=1)

        if include_platform_costs:
            if explicit_period:
                twilio_meta = await self._period_snapshot_status(
                    "twilio", start_day, end_day, refresh_snapshots
                )
                meta_meta = await self._period_snapshot_status(
                    "meta", start_day, end_day, refresh_snapshots
                )
            elif refresh_snapshots:
                twilio_meta = await self._mtd_coverage_status(
                    "twilio", await self._ensure_fresh_snapshots(), start_day, end_day
                )
                meta_meta = await self._mtd_coverage_status(
                    "meta", await self._ensure_fresh_meta_snapshots(), start_day, end_day
                )
            else:
                twilio_meta = await self._mtd_coverage_status(
                    "twilio",
                    await self._read_only_snapshot_status(
                        "twilio_usage_snapshots", SYNC_STALENESS_HOURS, self._get_twilio()
                    ),
                    start_day,
                    end_day,
                )
                meta_meta = await self._mtd_coverage_status(
                    "meta",
                    await self._read_only_snapshot_status(
                        "meta_ad_spend_snapshots", META_SYNC_STALENESS_HOURS, self._get_meta()
                    ),
                    start_day,
                    end_day,
                )
        else:
            twilio_meta = {
                "configured": False, "stale": False, "synced_at": None,
                "complete": True, "coverage_status": COVERAGE_NOT_APPLICABLE,
            }
            meta_meta = {
                "configured": False, "stale": False, "synced_at": None,
                "complete": True, "coverage_status": COVERAGE_NOT_APPLICABLE,
            }

        rows = await self.db.fetch(
            "SELECT * FROM expense_items "
            "WHERE deleted_at IS NULL AND organization_id = $1",
            org_id,
        )
        expenses = [dict(row) for row in rows]

        monthly_run_rate = run_rate_cents(expenses, end_day)
        mtd_static = period_static_cents(expenses, start_day, end_day)

        mtd_twilio = 0
        mtd_meta = 0
        if include_platform_costs:
            mtd_twilio = await self.db.fetchval(
                "SELECT COALESCE(SUM(price_cents), 0) FROM twilio_usage_snapshots "
                "WHERE usage_date >= $1 AND usage_date <= $2",
                start_day.isoformat(), end_day.isoformat(),
            )
            mtd_twilio = mtd_twilio or 0

            mtd_meta = await self.db.fetchval(
                "SELECT COALESCE(SUM(spend_cents), 0) FROM meta_ad_spend_snapshots "
                "WHERE usage_date >= $1 AND usage_date <= $2",
                start_day.isoformat(), end_day.isoformat(),
            )
            mtd_meta = mtd_meta or 0

        active_count = sum(
            1
            for row in expenses
            if row["cadence"] != "one_time"
            and date.fromisoformat(row["start_date"]) <= end_day
            and (not row.get("end_date") or date.fromisoformat(row["end_date"]) >= end_day)
        )

        twilio_meta = self._finalize_coverage_status(twilio_meta, mtd_twilio)
        meta_meta = self._finalize_coverage_status(meta_meta, mtd_meta)

        return {
            "monthly_run_rate": monthly_run_rate,
            "mtd_static": mtd_static,
            "mtd_twilio": mtd_twilio,
            "mtd_meta": mtd_meta,
            "mtd_total": mtd_static + mtd_twilio + mtd_meta,
            "active_expense_count": active_count,
            "twilio_configured": twilio_meta["configured"],
            "twilio_stale": twilio_meta["stale"],
            "twilio_complete": twilio_meta.get("complete", True),
            "twilio_coverage_status": twilio_meta["coverage_status"],
            "twilio_synced_at": twilio_meta["synced_at"],
            "meta_configured": meta_meta["configured"],
            "meta_stale": meta_meta["stale"],
            "meta_complete": meta_meta.get("complete", True),
            "meta_coverage_status": meta_meta["coverage_status"],
            "meta_synced_at": meta_meta["synced_at"],
        }

    async def _mtd_coverage_status(
        self,
        kind: str,
        meta: dict,
        start_day: date,
        end_day: date,
    ) -> dict:
        """Month-to-date completeness requires persisted coverage evidence.

        Snapshot freshness alone never yields complete/verified_zero: the
        persisted coverage rows must contain the full requested MTD period
        for every required category/account.
        """
        if not meta.get("configured"):
            return {
                **meta,
                "complete": False,
                "coverage_status": COVERAGE_UNCONFIGURED,
            }
        integration = self._get_twilio() if kind == "twilio" else self._get_meta()
        coverage = await self._get_period_coverage(
            kind, start_day, end_day, integration
        )
        synced_at = meta.get("synced_at") or coverage["synced_at"]
        if coverage["complete"]:
            return {
                **meta,
                "synced_at": synced_at,
                "complete": True,
                "coverage_status": (
                    COVERAGE_STALE if meta.get("stale") else COVERAGE_COMPLETE
                ),
            }
        return {
            **meta,
            "synced_at": synced_at,
            "complete": False,
            "coverage_status": COVERAGE_MISSING,
        }

    @staticmethod
    def _finalize_coverage_status(meta: dict, amount_cents: int) -> dict:
        status = meta.get("coverage_status") or COVERAGE_MISSING
        if status == COVERAGE_COMPLETE and int(amount_cents or 0) == 0:
            status = COVERAGE_VERIFIED_ZERO
        return {**meta, "coverage_status": status}

    async def _period_snapshot_status(
        self,
        kind: str,
        start_day: date,
        end_day: date,
        refresh_snapshots: bool,
    ) -> dict:
        """Synchronize/verify snapshot coverage for an explicit report period.

        Previous-calendar-month reports cover the complete requested range,
        not a generic rolling freshness window: when refresh is allowed the
        provider sync is called with the exact inclusive period bounds.
        Completeness relies on persisted provider-coverage evidence for every
        required scope (Twilio categories / Meta accounts), not endpoint-date
        inference, so sparse responses are legitimate while missing interior
        data remains missing.
        """
        integration = self._get_twilio() if kind == "twilio" else self._get_meta()
        if integration is None or not integration.is_configured():
            return {
                "configured": False,
                "stale": False,
                "synced_at": None,
                "complete": False,
                "coverage_status": COVERAGE_UNCONFIGURED,
            }

        if refresh_snapshots:
            try:
                if kind == "twilio":
                    result = await self.sync_twilio_usage(
                        start_date=start_day, end_date=end_day
                    )
                else:
                    result = await self.sync_meta_spend(
                        start_date=start_day, end_date=end_day
                    )
                # A successful sync only verifies the scopes it synchronized;
                # re-evaluate required coverage so historical cached
                # categories/accounts contributing to the total are not
                # silently treated as covered.
                coverage = await self._get_period_coverage(
                    kind, start_day, end_day, integration
                )
                if coverage["complete"]:
                    return {
                        "configured": True,
                        "stale": False,
                        "synced_at": result["synced_at"],
                        "complete": True,
                        "coverage_status": COVERAGE_COMPLETE,
                    }
                return {
                    "configured": True,
                    "stale": False,
                    "synced_at": result["synced_at"],
                    "complete": False,
                    "coverage_status": COVERAGE_MISSING,
                }
            except (
                TwilioSyncError,
                TwilioNotConfiguredError,
                MetaSyncError,
                MetaAdsNotConfiguredError,
                MetaAdsError,
            ) as exc:
                logger.warning(
                    "[WARNING] %s snapshot period sync failed for %s..%s; "
                    "reporting stale/missing costs: %s",
                    kind, start_day.isoformat(), end_day.isoformat(),
                    type(exc).__name__,
                )
                coverage = await self._get_period_coverage(
                    kind, start_day, end_day, integration
                )
                if coverage["complete"]:
                    return {
                        "configured": True,
                        "stale": True,
                        "synced_at": coverage["synced_at"],
                        "complete": True,
                        "coverage_status": COVERAGE_STALE,
                    }
                return {
                    "configured": True,
                    "stale": True,
                    "synced_at": coverage["synced_at"],
                    "complete": False,
                    "coverage_status": COVERAGE_MISSING,
                }

        coverage = await self._get_period_coverage(kind, start_day, end_day, integration)
        if coverage["complete"]:
            return {
                "configured": True,
                "stale": False,
                "synced_at": coverage["synced_at"],
                "complete": True,
                "coverage_status": COVERAGE_COMPLETE,
            }
        return {
            "configured": True,
            "stale": True,
            "synced_at": coverage["synced_at"],
            "complete": False,
            "coverage_status": COVERAGE_MISSING,
        }

    async def _get_period_coverage(
        self,
        kind: str,
        start_day: date,
        end_day: date,
        integration,
    ) -> dict:
        """Verify persisted provider coverage for all required scopes."""
        required: set[str] = set()
        if kind == "twilio":
            required.update(TWILIO_USAGE_CATEGORIES)
            rows = await self.db.fetch(
                "SELECT DISTINCT category FROM twilio_usage_snapshots "
                "WHERE usage_date >= $1 AND usage_date <= $2",
                start_day.isoformat(), end_day.isoformat(),
            )
            required.update(
                str(row.get("category")) for row in rows
                if row and row.get("category")
            )
        else:
            if integration is not None and integration.is_configured():
                account_path = integration.account_path()
                if account_path:
                    required.add(account_path)
            rows = await self.db.fetch(
                "SELECT DISTINCT ad_account_id FROM meta_ad_spend_snapshots "
                "WHERE usage_date >= $1 AND usage_date <= $2",
                start_day.isoformat(), end_day.isoformat(),
            )
            required.update(
                str(row.get("ad_account_id")) for row in rows
                if row and row.get("ad_account_id")
            )

        if not required:
            return {"complete": False, "synced_at": None, "scopes": []}

        coverage_rows = await self.db.fetch(
            "SELECT scope_key, MAX(verified_at) AS verified_at "
            "FROM billing_snapshot_coverage "
            "WHERE provider = $1 AND scope_key = ANY($2::TEXT[]) "
            "AND period_start <= $3 AND period_end >= $4 "
            "GROUP BY scope_key",
            kind, sorted(required), start_day.isoformat(), end_day.isoformat(),
        )
        covered = {
            str(row.get("scope_key")): row.get("verified_at")
            for row in coverage_rows
            if row and row.get("scope_key")
        }
        complete = set(required).issubset(covered.keys())
        verified_values = [str(v) for v in covered.values() if v]
        return {
            "complete": complete,
            "synced_at": max(verified_values) if verified_values else None,
            "scopes": sorted(required),
        }

    async def _read_only_snapshot_status(
        self,
        snapshot_table: str,
        staleness_hours: int,
        integration,
    ) -> dict:
        """Read snapshot freshness without triggering a sync or DB write."""
        if integration is None or not integration.is_configured():
            return {"configured": False, "stale": False, "synced_at": None}
        if snapshot_table == "twilio_usage_snapshots":
            row = await self.db.fetchrow(
                "SELECT MAX(synced_at) AS synced_at, MAX(usage_date) AS last_usage_date "
                "FROM twilio_usage_snapshots"
            )
        else:
            row = await self.db.fetchrow(
                "SELECT MAX(synced_at) AS synced_at, MAX(usage_date) AS last_usage_date "
                "FROM meta_ad_spend_snapshots"
            )
        health = self._freshness(row, staleness_hours)
        return {
            "configured": True,
            "stale": not health["fresh"],
            "synced_at": health["synced_at"],
        }

    # ── Expense report (on-demand download) ───────────────────────────────

    async def get_expense_report(self, organization_id: str | None) -> dict:
        """
        Assemble the month-to-date expense report the Financial Summary email
        and the on-demand CSV download both describe: summary totals plus
        the organization's own active expense line items (with tax-audit
        fields). Explicit organization scope is required.

        Kept here (billing owns its data) so the router can render it without
        reports/tasks.py importing billing back â€” no cycle.
        """
        org_id = require_organization_id(organization_id, context="expense report")
        summary = await self.get_summary(org_id)

        rows = await self.db.fetch(
            "SELECT * FROM expense_items "
            "WHERE deleted_at IS NULL AND organization_id = $1 "
            "ORDER BY start_date ASC, created_at ASC",
            org_id,
        )
        expenses = [self._row_to_response(dict(row)) for row in rows]

        today = datetime.now(timezone.utc).date()
        org_name = await self._get_org_name(org_id)

        return {
            "generated_at": datetime.now(timezone.utc).isoformat(),
            "organization_id": org_id,
            "organization_name": org_name,
            "period_start": today.replace(day=1).isoformat(),
            "period_end": today.isoformat(),
            "summary": summary,
            "expenses": expenses,
        }

    async def _get_org_name(self, organization_id: str | None) -> str | None:
        if not organization_id:
            return None
        row = await self.db.fetchrow(
            "SELECT name FROM organizations WHERE id = $1", organization_id
        )
        return (row["name"] if row and row.get("name") else None)

    # ── Twilio usage ──────────────────────────────────────────────────────

    async def get_twilio_usage(self, days: int) -> dict:
        meta = await self._ensure_fresh_snapshots()

        days = min(max(1, days), 365)
        today = datetime.now(timezone.utc).date()
        start = today - timedelta(days=days - 1)

        rows = await self.db.fetch(
            # O-7: the response only reads these columns — no `SELECT *`.
            "SELECT category, usage_date, usage_quantity, usage_unit, price_cents "
            "FROM twilio_usage_snapshots "
            "WHERE usage_date >= $1 AND usage_date <= $2 "
            "ORDER BY usage_date DESC, category ASC",
            start.isoformat(), today.isoformat(),
        )

        # Aggregate per category in Python with Decimal: usage_quantity is a
        # TEXT decimal string by design (precision over float convenience).
        totals: dict[str, dict] = {}
        daily = []
        for row in rows:
            record = dict(row)
            category = record["category"]
            bucket = totals.setdefault(
                category,
                {"category": category, "amount": 0, "usage": Decimal(0), "usage_unit": record.get("usage_unit")},
            )
            bucket["amount"] += record["price_cents"]
            if record.get("usage_quantity"):
                bucket["usage"] += Decimal(record["usage_quantity"])

            daily.append({
                "date": record["usage_date"],
                "category": category,
                "usage_quantity": record.get("usage_quantity"),
                "usage_unit": record.get("usage_unit"),
                "amount": record["price_cents"],
            })

        totals_by_category = [
            {
                "category": bucket["category"],
                # str(Decimal) — never .normalize(), which renders e.g. 15.0
                # as "1.5E+1" (scientific notation) and breaks display.
                "usage_quantity": str(bucket["usage"]),
                "usage_unit": bucket["usage_unit"],
                "amount": bucket["amount"],
            }
            for bucket in totals.values()
        ]
        totals_by_category.sort(key=lambda item: item["category"])

        return {
            "days": days,
            "configured": meta["configured"],
            "stale": meta["stale"],
            "synced_at": meta["synced_at"],
            "totals_by_category": totals_by_category,
            "daily": daily,
        }

    async def sync_twilio_usage(
        self,
        days_back: int = SYNC_WINDOW_DAYS,
        *,
        start_date: date | None = None,
        end_date: date | None = None,
    ) -> dict:
        """
        Pull daily usage records for every tracked category and upsert them
        into twilio_usage_snapshots. Idempotent: the (category, usage_date)
        unique constraint makes re-syncs safe. An explicit inclusive
        start_date/end_date range overrides the rolling days_back window.
        """
        twilio = self._get_twilio()
        if twilio is None or not twilio.is_configured():
            raise TwilioNotConfiguredError()

        if start_date is not None or end_date is not None:
            if start_date is None or end_date is None:
                raise ValueError("start_date and end_date must be provided together.")
            if end_date < start_date:
                raise ValueError("end_date must be on or after start_date.")
            start, end = start_date, end_date
        else:
            end = datetime.now(timezone.utc).date()
            start = end - timedelta(days=days_back)
        synced_at = datetime.now(timezone.utc).isoformat()

        upserted = 0
        try:
            async with self.db.transaction():
                await self.db.execute(
                    "SELECT pg_advisory_xact_lock(hashtext($1), hashtext($2))",
                    "billing_snapshot_sync", "twilio",
                )
                responses: dict[str, list[dict]] = {}
                for category in TWILIO_USAGE_CATEGORIES:
                    records = await twilio.fetch_usage_records(
                        category, start.isoformat(), end.isoformat()
                    )
                    responses[category] = self._validate_twilio_records(
                        records, category
                    )

                snapshot_params: list[tuple] = []
                dates_by_category: dict[str, set[str]] = {}
                for category in TWILIO_USAGE_CATEGORIES:
                    dates: set[str] = set()
                    for record in responses[category]:
                        raw_date = str(record["usage_date"])
                        period_date = self._normalize_period_date(raw_date, start, end)
                        if period_date is not None:
                            dates.add(period_date)
                        snapshot_params.append((
                            str(uuid.uuid4()),
                            category,
                            raw_date,
                            record.get("usage_quantity"),
                            record.get("usage_unit"),
                            record.get("usage_count"),
                            record["price_cents"],
                            record.get("description"),
                            synced_at,
                        ))
                    dates_by_category[category] = dates

                # Pipeline every snapshot upsert in one executemany.
                if snapshot_params:
                    await self.db.executemany(_UPSERT_SNAPSHOT_SQL, snapshot_params)

                # Reconcile cached rows omitted by the fresh provider response for
                # this exact period/category scope (sparse zero-activity days are
                # legitimate and must not be fabricated).
                for category in TWILIO_USAGE_CATEGORIES:
                    await self.db.execute(
                        _DELETE_TWILIO_SNAPSHOT_SQL,
                        category, start.isoformat(), end.isoformat(),
                        sorted(dates_by_category.get(category, set())),
                    )

                coverage_params = [
                    (
                        "twilio", category, start.isoformat(), end.isoformat(),
                        synced_at, len(dates_by_category.get(category, set())),
                    )
                    for category in TWILIO_USAGE_CATEGORIES
                ]
                await self.db.executemany(_UPSERT_COVERAGE_SQL, coverage_params)
                upserted = len(snapshot_params)
        except httpx.HTTPError as e:
            # Log the type server-side only; the upstream body never reaches
            # the client (ASVS V7.4.1) — the router raises a generic 502.
            logger.warning(
                "[WARNING] Twilio usage sync failed (%s) account=%s",
                type(e).__name__, getattr(twilio, "account_sid", None),
            )
            raise TwilioSyncError() from e
        except _ProviderResponseError as e:
            logger.warning(
                "[WARNING] Twilio usage response validation failed account=%s: %s",
                getattr(twilio, "account_sid", None), e,
            )
            raise TwilioSyncError() from e

        return {
            "records_upserted": upserted,
            "synced_at": synced_at,
            "period_start": start.isoformat(),
            "period_end": end.isoformat(),
            "categories": list(TWILIO_USAGE_CATEGORIES),
        }

    async def _ensure_fresh_snapshots(self) -> dict:
        """
        Return {configured, stale, synced_at} for read paths, triggering an
        on-demand sync when snapshots are older than SYNC_STALENESS_HOURS or
        do not cover yesterday. A failed refresh never breaks the read:
        stale snapshots are served with stale=True.
        """
        twilio = self._get_twilio()
        if twilio is None or not twilio.is_configured():
            return {"configured": False, "stale": False, "synced_at": None}

        row = await self.db.fetchrow(
            "SELECT MAX(synced_at) AS synced_at, MAX(usage_date) AS last_usage_date "
            "FROM twilio_usage_snapshots"
        )
        health = self._freshness(row, SYNC_STALENESS_HOURS)
        if health["fresh"]:
            return {"configured": True, "stale": False, "synced_at": health["synced_at"]}

        try:
            result = await self.sync_twilio_usage()
            return {"configured": True, "stale": False, "synced_at": result["synced_at"]}
        except (TwilioSyncError, TwilioNotConfiguredError) as e:
            logger.warning(
                "[WARNING] Twilio usage auto-sync failed; serving stale "
                "snapshots: %s",
                type(e).__name__,
            )
            return {"configured": True, "stale": True, "synced_at": health["synced_at"]}

    # ── Meta ad spend ─────────────────────────────────────────────────────

    async def get_meta_usage(self, days: int) -> dict:
        """Daily Meta ad spend from the local snapshot cache over `days`."""
        info = await self._ensure_fresh_meta_snapshots()

        days = min(max(1, days), 365)
        today = datetime.now(timezone.utc).date()
        start = today - timedelta(days=days - 1)

        rows = await self.db.fetch(
            # O-7: the response only reads these columns — no `SELECT *`.
            "SELECT usage_date, spend_cents, currency "
            "FROM meta_ad_spend_snapshots "
            "WHERE usage_date >= $1 AND usage_date <= $2 "
            "ORDER BY usage_date DESC",
            start.isoformat(), today.isoformat(),
        )

        daily = [
            {
                "date": row["usage_date"],
                "amount": row["spend_cents"],
                "currency": row["currency"],
            }
            for row in rows
        ]
        total_amount = sum(row["spend_cents"] for row in rows)
        currency = rows[0]["currency"] if rows else "USD"

        return {
            "days": days,
            "configured": info["configured"],
            "stale": info["stale"],
            "synced_at": info["synced_at"],
            "currency": currency,
            "total_amount": total_amount,
            "daily": daily,
        }

    async def sync_meta_spend(
        self,
        days_back: int = META_SYNC_WINDOW_DAYS,
        *,
        start_date: date | None = None,
        end_date: date | None = None,
    ) -> dict:
        """
        Pull daily account-level ad spend and upsert it into
        meta_ad_spend_snapshots. Idempotent: the (ad_account_id, usage_date)
        unique constraint makes re-syncs safe. An explicit inclusive
        start_date/end_date range overrides the rolling days_back window.
        """
        meta = self._get_meta()
        if meta is None or not meta.is_configured():
            raise MetaAdsNotConfiguredError()

        if start_date is not None or end_date is not None:
            if start_date is None or end_date is None:
                raise ValueError("start_date and end_date must be provided together.")
            if end_date < start_date:
                raise ValueError("end_date must be on or after start_date.")
            start, end = start_date, end_date
        else:
            end = datetime.now(timezone.utc).date()
            start = end - timedelta(days=days_back)
        synced_at = datetime.now(timezone.utc).isoformat()
        account_path = meta.account_path()

        upserted = 0
        try:
            async with self.db.transaction():
                await self.db.execute(
                    "SELECT pg_advisory_xact_lock(hashtext($1), hashtext($2))",
                    "billing_snapshot_sync", "meta",
                )
                records = self._validate_meta_records(
                    await meta.fetch_daily_spend(start.isoformat(), end.isoformat())
                )
                meta_params: list[tuple] = []
                dates: set[str] = set()
                for record in records:
                    raw_date = str(record["usage_date"])
                    period_date = self._normalize_period_date(raw_date, start, end)
                    if period_date is not None:
                        dates.add(period_date)
                    meta_params.append((
                        str(uuid.uuid4()),
                        account_path,
                        raw_date,
                        record["spend_cents"],
                        record.get("currency") or "USD",
                        synced_at,
                    ))
                # Pipeline every daily spend upsert in one executemany.
                if meta_params:
                    await self.db.executemany(_UPSERT_META_SQL, meta_params)
                # Reconcile cached rows omitted by the fresh provider response for
                # this exact period/ad-account scope.
                await self.db.execute(
                    _DELETE_META_SNAPSHOT_SQL,
                    account_path, start.isoformat(), end.isoformat(), sorted(dates),
                )
                await self.db.execute(
                    _UPSERT_COVERAGE_SQL,
                    "meta", account_path, start.isoformat(), end.isoformat(),
                    synced_at, len(dates),
                )
                upserted = len(meta_params)
        except MetaAdsAPIError as e:
            # Meta returned a structured error (bad token, missing ads_read,
            # invalid/inaccessible ad account, rate limit, ...). Log the full
            # redacted envelope + fbtrace_id so the cause is diagnosable in
            # the server logs; the client only ever sees a generic 502
            # (backend/AGENTS.md error-surface rule, ASVS V7.4.1).
            logger.warning(
                "[WARNING] Meta ad spend sync failed account=%s: %s",
                account_path, e,
            )
            raise MetaSyncError(str(e)) from e
        except httpx.HTTPError as e:
            logger.warning(
                "[WARNING] Meta ad spend sync failed (transport) account=%s: %s: %s",
                account_path, type(e).__name__, e,
            )
            raise MetaSyncError() from e
        except MetaAdsError as e:
            logger.warning(
                "[WARNING] Meta ad spend sync failed account=%s: %s",
                account_path, e,
            )
            raise MetaSyncError(str(e)) from e
        except _ProviderResponseError as e:
            logger.warning(
                "[WARNING] Meta ad spend response validation failed account=%s: %s",
                account_path, e,
            )
            raise MetaSyncError() from e

        return {
            "records_upserted": upserted,
            "ad_account_id": account_path,
            "synced_at": synced_at,
            "period_start": start.isoformat(),
            "period_end": end.isoformat(),
        }

    async def _ensure_fresh_meta_snapshots(self) -> dict:
        """
        Meta twin of _ensure_fresh_snapshots: on-demand-when-stale with a
        stale-serve fallback so a Meta outage never breaks the billing page.
        """
        meta = self._get_meta()
        if meta is None or not meta.is_configured():
            return {"configured": False, "stale": False, "synced_at": None}

        row = await self.db.fetchrow(
            "SELECT MAX(synced_at) AS synced_at, MAX(usage_date) AS last_usage_date "
            "FROM meta_ad_spend_snapshots"
        )
        health = self._freshness(row, META_SYNC_STALENESS_HOURS)
        if health["fresh"]:
            return {"configured": True, "stale": False, "synced_at": health["synced_at"]}

        try:
            result = await self.sync_meta_spend()
            return {"configured": True, "stale": False, "synced_at": result["synced_at"]}
        except (MetaSyncError, MetaAdsNotConfiguredError, MetaAdsError) as e:
            logger.warning(
                "[WARNING] Meta ad spend auto-sync failed; serving stale "
                "snapshots: %s",
                e,
            )
            return {"configured": True, "stale": True, "synced_at": health["synced_at"]}

    @staticmethod
    def _validate_twilio_records(records: object, category: str) -> list[dict]:
        if not isinstance(records, list):
            raise _ProviderResponseError(
                f"Twilio response for {category} must be a list."
            )
        for record in records:
            if not isinstance(record, dict):
                raise _ProviderResponseError(
                    f"Twilio response for {category} contains a non-object record."
                )
            raw_date = record.get("usage_date")
            try:
                date.fromisoformat(str(raw_date)[:10])
            except (TypeError, ValueError):
                raise _ProviderResponseError(
                    f"Twilio response for {category} has an invalid usage_date."
                ) from None
            if not raw_date:
                raise _ProviderResponseError(
                    f"Twilio response for {category} has a missing usage_date."
                )
            price_cents = record.get("price_cents")
            if (
                isinstance(price_cents, bool)
                or not isinstance(price_cents, int)
                or price_cents < 0
            ):
                raise _ProviderResponseError(
                    f"Twilio response for {category} has an invalid price_cents."
                )
        return records

    @staticmethod
    def _validate_meta_records(records: object) -> list[dict]:
        if not isinstance(records, list):
            raise _ProviderResponseError("Meta response must be a list.")
        for record in records:
            if not isinstance(record, dict):
                raise _ProviderResponseError("Meta response contains a non-object record.")
            raw_date = record.get("usage_date")
            try:
                date.fromisoformat(str(raw_date)[:10])
            except (TypeError, ValueError):
                raise _ProviderResponseError(
                    "Meta response has an invalid usage_date."
                ) from None
            if not raw_date:
                raise _ProviderResponseError("Meta response has a missing usage_date.")
            spend_cents = record.get("spend_cents")
            if (
                isinstance(spend_cents, bool)
                or not isinstance(spend_cents, int)
                or spend_cents < 0
            ):
                raise _ProviderResponseError(
                    "Meta response has an invalid spend_cents."
                )
            currency = record.get("currency")
            if currency is not None and (
                not isinstance(currency, str) or not currency.strip()
            ):
                raise _ProviderResponseError("Meta response has an invalid currency.")
        return records

    @staticmethod
    def _normalize_period_date(
        raw: object, start: date, end: date
    ) -> str | None:
        """Return YYYY-MM-DD only when inside the requested inclusive period."""
        if not raw:
            return None
        try:
            parsed = date.fromisoformat(str(raw)[:10])
        except (TypeError, ValueError):
            return None
        if parsed < start or parsed > end:
            return None
        return parsed.isoformat()

    @staticmethod
    def _freshness(row: dict | None, staleness_hours: int) -> dict:
        """
        Shared freshness verdict for a snapshot table: fresh when the newest
        sync is younger than `staleness_hours` AND the newest usage_date covers
        yesterday (so a silent sync gap is always re-tried).
        """
        synced_at = row["synced_at"] if row else None
        last_usage_date = row["last_usage_date"] if row else None

        now = datetime.now(timezone.utc)
        yesterday = (now - timedelta(days=1)).date().isoformat()

        fresh = False
        if synced_at and last_usage_date and last_usage_date >= yesterday:
            try:
                synced_dt = datetime.fromisoformat(synced_at)
                if synced_dt.tzinfo is None:
                    # Defensive: a legacy naive timestamp is read as UTC.
                    synced_dt = synced_dt.replace(tzinfo=timezone.utc)
                fresh = (now - synced_dt) < timedelta(hours=staleness_hours)
            except ValueError:
                fresh = False  # unparseable stored value -> force a resync

        return {"fresh": fresh, "synced_at": synced_at}
