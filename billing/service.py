"""
backend/billing/service.py

Billing & Infrastructure Expenses service (migration 009, approved billing
plan). Owns every SQL statement and all cost math for the module:

- Static expense CRUD on expense_items (org-scoped, soft-deleted).
- Monthly run rate: monthly-equivalent of recurring expenses (yearly / 12);
  one_time costs are explicitly excluded from the projection but spike the
  current MTD actuals (approved plan, one-time decision).
- MTD static actuals: prorated by days active inside the current calendar
  month (from start_date / until end_date), one_time counted in full in the
  month it lands.
- Twilio usage: daily snapshots synced from the Usage Records API through
  TwilioService (cross-domain rule: never raw httpx here). Sync is
  on-demand-when-stale (6h TTL + must cover yesterday); read paths serve
  stale snapshots with a stale flag when a refresh fails, so the page never
  breaks on a Twilio outage. Only the explicit /sync endpoint surfaces 502.

All money is integer cents at rest; the schemas handle dollar conversion.
Proration uses Decimal with ROUND_HALF_UP — never float math.
"""

from __future__ import annotations

import uuid
from calendar import monthrange
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal, ROUND_HALF_UP

import httpx

from twilio_integration.service import TwilioService, get_twilio_service

# Categories synced from the Twilio Usage Records API. `calls` is the
# aggregate voice category — never combine it with calls-inbound/outbound
# (double counting). `phonenumbers` is the single source of truth for
# phone-number rental (approved plan D4 — no static expense row for it).
TWILIO_USAGE_CATEGORIES = ("calls", "recordings", "recordingstorage", "phonenumbers")

# On-demand sync freshness: snapshots younger than this AND covering
# yesterday are served without a Twilio round-trip.
SYNC_STALENESS_HOURS = 6

# Each sync refreshes a rolling window so late-arriving Twilio records and
# partial current-day data are corrected by the next sync's upsert.
SYNC_WINDOW_DAYS = 30


class TwilioSyncError(Exception):
    """Raised when the Twilio Usage Records API call fails."""


class TwilioNotConfiguredError(Exception):
    """Raised when a sync is requested but Twilio credentials are unset."""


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


def mtd_static_cents(expenses: list[dict], today: date) -> int:
    """
    Month-to-date static cost: recurring expenses prorated by days active in
    the current month up to `today`; one_time expenses counted in full when
    their start_date falls inside [month start, today].
    """
    month_start = today.replace(day=1)
    days_in_month = monthrange(today.year, today.month)[1]
    total = 0

    for row in expenses:
        start = date.fromisoformat(row["start_date"])
        end = date.fromisoformat(row["end_date"]) if row.get("end_date") else None
        amount = row["amount_cents"]

        if row["cadence"] == "one_time":
            if month_start <= start <= today:
                total += amount
            continue

        active_from = max(start, month_start)
        active_to = min(end, today) if end else today
        if active_from > active_to:
            continue

        days_active = (active_to - active_from).days + 1
        monthly = monthly_equivalent_cents(row["cadence"], amount)
        total += int(
            (Decimal(monthly) * days_active / days_in_month).quantize(
                Decimal("1"), rounding=ROUND_HALF_UP
            )
        )

    return total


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


class BillingService:
    def __init__(self, db, twilio: TwilioService | None = None):
        self.db = db
        # Lazy: constructing TwilioService must not be able to break billing
        # reads. The configured-ness gate is is_configured(); the try/except
        # is defense-in-depth for twilio.rest.Client versions that raise when
        # credentials are unset (current versions construct fine).
        self._twilio = twilio if twilio is not None else _UNSET

    def _get_twilio(self) -> TwilioService | None:
        if self._twilio is _UNSET:
            try:
                self._twilio = get_twilio_service()
            except Exception:
                self._twilio = None
        return self._twilio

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
            "monthly_equivalent": monthly_equivalent_cents(row["cadence"], row["amount_cents"]),
            "created_at": row["created_at"],
            "updated_at": row["updated_at"],
        }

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

    async def create_expense(self, organization_id: str | None, data: dict) -> dict:
        """Insert one expense. `data["amount"]` is already integer cents."""
        now = datetime.now(timezone.utc).isoformat()
        expense_id = str(uuid.uuid4())

        await self.db.execute(
            """
            INSERT INTO expense_items (
                id, organization_id, name, vendor, amount_cents, cadence,
                start_date, end_date, notes, created_at, updated_at, deleted_at
            )
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $10, NULL)
            """,
            expense_id, organization_id, data["name"], data["vendor"],
            data["amount"], data["cadence"], data["start_date"],
            data.get("end_date"), data.get("notes"), now,
        )

        row = await self.db.fetchrow("SELECT * FROM expense_items WHERE id = $1", expense_id)
        return self._row_to_response(dict(row))

    async def update_expense(
        self,
        expense_id: str,
        organization_id: str | None,
        fields: dict,
    ) -> dict | None:
        """
        Apply a partial update (exclude_unset semantics: omitted fields are
        untouched, explicit nulls clear). Returns None when the expense does
        not exist in scope — the router raises 404.
        """
        if "amount" in fields:
            fields["amount_cents"] = fields.pop("amount")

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
        return self._row_to_response(dict(row)) if row else None

    async def delete_expense(self, expense_id: str, organization_id: str | None) -> bool:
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
        return int(result.split()[-1]) != 0

    # ── Summary ───────────────────────────────────────────────────────────

    async def get_summary(self, organization_id: str | None) -> dict:
        meta = await self._ensure_fresh_snapshots()

        params: list = []
        org_clause = ""
        if organization_id:
            org_clause = " AND organization_id = $1"
            params.append(organization_id)

        rows = await self.db.fetch(
            f"SELECT * FROM expense_items WHERE deleted_at IS NULL{org_clause}",
            *params,
        )
        expenses = [dict(row) for row in rows]

        today = datetime.now(timezone.utc).date()
        monthly_run_rate = run_rate_cents(expenses, today)
        mtd_static = mtd_static_cents(expenses, today)

        month_start = today.replace(day=1).isoformat()
        mtd_twilio = await self.db.fetchval(
            "SELECT COALESCE(SUM(price_cents), 0) FROM twilio_usage_snapshots "
            "WHERE usage_date >= $1 AND usage_date <= $2",
            month_start, today.isoformat(),
        )
        mtd_twilio = mtd_twilio or 0

        active_count = sum(
            1
            for row in expenses
            if row["cadence"] != "one_time"
            and date.fromisoformat(row["start_date"]) <= today
            and (not row.get("end_date") or date.fromisoformat(row["end_date"]) >= today)
        )

        return {
            "monthly_run_rate": monthly_run_rate,
            "mtd_static": mtd_static,
            "mtd_twilio": mtd_twilio,
            "mtd_total": mtd_static + mtd_twilio,
            "active_expense_count": active_count,
            "twilio_configured": meta["configured"],
            "twilio_stale": meta["stale"],
            "twilio_synced_at": meta["synced_at"],
        }

    # ── Twilio usage ──────────────────────────────────────────────────────

    async def get_twilio_usage(self, days: int) -> dict:
        meta = await self._ensure_fresh_snapshots()

        days = min(max(1, days), 365)
        today = datetime.now(timezone.utc).date()
        start = today - timedelta(days=days - 1)

        rows = await self.db.fetch(
            "SELECT * FROM twilio_usage_snapshots "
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

    async def sync_twilio_usage(self, days_back: int = SYNC_WINDOW_DAYS) -> dict:
        """
        Pull daily usage records for every tracked category and upsert them
        into twilio_usage_snapshots. Idempotent: the (category, usage_date)
        unique constraint makes re-syncs safe.
        """
        twilio = self._get_twilio()
        if twilio is None or not twilio.is_configured():
            raise TwilioNotConfiguredError()

        end = datetime.now(timezone.utc).date()
        start = end - timedelta(days=days_back)
        synced_at = datetime.now(timezone.utc).isoformat()

        upserted = 0
        try:
            for category in TWILIO_USAGE_CATEGORIES:
                records = await twilio.fetch_usage_records(
                    category, start.isoformat(), end.isoformat()
                )
                for record in records:
                    if not record.get("usage_date"):
                        continue  # defensive: never persist a rowless date
                    await self.db.execute(
                        _UPSERT_SNAPSHOT_SQL,
                        str(uuid.uuid4()),
                        record["category"],
                        record["usage_date"],
                        record.get("usage_quantity"),
                        record.get("usage_unit"),
                        record.get("usage_count"),
                        record["price_cents"],
                        record.get("description"),
                        synced_at,
                    )
                    upserted += 1
        except httpx.HTTPError as e:
            # Log the type server-side only; the upstream body never reaches
            # the client (ASVS V7.4.1) — the router raises a generic 502.
            print(f"[WARNING] Twilio usage sync failed: {type(e).__name__}")
            raise TwilioSyncError() from e

        return {
            "records_upserted": upserted,
            "synced_at": synced_at,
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
                fresh = (now - synced_dt) < timedelta(hours=SYNC_STALENESS_HOURS)
            except ValueError:
                fresh = False  # unparseable stored value -> force a resync

        if fresh:
            return {"configured": True, "stale": False, "synced_at": synced_at}

        try:
            result = await self.sync_twilio_usage()
            return {"configured": True, "stale": False, "synced_at": result["synced_at"]}
        except (TwilioSyncError, TwilioNotConfiguredError) as e:
            print(f"[WARNING] Twilio usage auto-sync failed; serving stale snapshots: {type(e).__name__}")
            return {"configured": True, "stale": True, "synced_at": synced_at}
