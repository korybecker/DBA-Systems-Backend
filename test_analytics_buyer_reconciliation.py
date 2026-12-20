"""
backend/test_analytics_buyer_reconciliation.py

Regression tests for Task 0.5 buyer analytics reconciliation:

  1. Buyer source reporting covers direct CSV imports, migrated historical
     buyer-intent leads, prospect→buyer conversions, website registrations,
     manual additions, Facebook adds and unmigrated buyer-intent leads.
  2. Migrated records are counted once (buyer row) and never double-counted
     from their soft-deleted lead row.
  3. Newly imported buyers are contacts, not qualified buyers; only an explicit
     qualification event (qualified_at) qualifies them.
  4. Qualification survives dialer queue moves because analytics reads
     qualified_at, not current list membership.
  5. Date boundaries are half-open [start, end) and qualification events in the
     period are distinguished from the cohort's qualified status.
  6. Organization isolation and manager/team visibility hold for buyer source
     and team performance metrics, including buyer_dials_count.

Run: pytest backend/test_analytics_buyer_reconciliation.py
"""

from __future__ import annotations

import asyncio
import os
import sys
from datetime import datetime, timezone

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from analytics.service import AnalyticsService

_BAD_DISPOSITIONS = {"No Answer", "No Answer (VM Drop)", "missed", "busy"}


def _is_conversation(call: dict) -> bool:
    return (
        (call.get("duration") or 0) > 30
        and (call.get("disposition") or "") not in _BAD_DISPOSITIONS
    )


def _source_bucket(buyer: dict) -> str:
    origin = (buyer.get("origin_lead_source") or "").strip()
    if origin:
        return origin
    return {
        "public_form": "Website Signup",
        "manual": "Manual",
        "facebook": "Facebook",
        "dialer": "Prospect Conversion",
        "import": "Buyer Import",
    }.get(buyer.get("source") or "", "Other")


class BuyerAnalyticsDB:
    """Answer-by-shape stand-in emulating the buyer analytics SQL."""

    def __init__(self):
        self.buyers: dict[str, dict] = {}
        self.leads: dict[str, dict] = {}
        self.lists: dict[str, dict] = {}
        self.calls: list[dict] = []

    # ── seed helpers ────────────────────────────────────────────────────────
    def add_buyer(self, buyer_id, **fields):
        row = {
            "id": buyer_id,
            "organization_id": "org-1",
            "source": "import",
            "origin_lead_id": None,
            "origin_lead_source": None,
            "list_id": "buyer-active-deals-list",
            "created_at": "2026-01-05T10:00:00Z",
            "qualified_at": None,
            "qualification_source": None,
            "deleted_at": None,
        }
        row.update(fields)
        self.buyers[buyer_id] = row

    def add_lead(self, lead_id, **fields):
        row = {
            "id": lead_id,
            "organization_id": "org-1",
            "lead_source": "Propwire Buyer",
            "buyer_intent": 1,
            "list_id": None,
            "created_at": "2026-01-05T10:00:00Z",
            "deleted_at": None,
        }
        row.update(fields)
        self.leads[lead_id] = row

    def add_list(self, list_id, **fields):
        row = {"id": list_id, "is_buyer_list": 1, "list_type": "BUYER"}
        row.update(fields)
        self.lists[list_id] = row

    def add_call(self, **fields):
        row = {
            "id": f"call-{len(self.calls)}",
            "buyer_id": None,
            "lead_id": None,
            "direction": "outbound",
            "duration": 0,
            "disposition": None,
            "created_at": "2026-01-10T10:00:00Z",
        }
        row.update(fields)
        self.calls.append(row)

    # ── query emulation ─────────────────────────────────────────────────────
    async def fetch(self, query, *params):
        q = " ".join(query.split())
        if "AS population" in q:
            return []
        if "AS buyer_contacts" in q and "LEFT JOIN call_logs c ON c.buyer_id" in q:
            start, end = params[0], params[1]
            org = params[2] if len(params) > 2 else None
            grouped: dict[str, dict] = {}
            for buyer in self.buyers.values():
                if not (start <= buyer["created_at"] < end):
                    continue
                if org is not None and buyer.get("organization_id") != org:
                    continue
                bucket = grouped.setdefault(_source_bucket(buyer), {
                    "lead_source": _source_bucket(buyer),
                    "buyer_ids": set(),
                    "qualified_ids": set(),
                    "dials": 0,
                    "inbound_calls": 0,
                    "conversations": 0,
                })
                bucket["buyer_ids"].add(buyer["id"])
                if buyer.get("qualified_at"):
                    bucket["qualified_ids"].add(buyer["id"])
            for call in self.calls:
                if not (start <= call["created_at"] < end):
                    continue
                if not call.get("buyer_id"):
                    continue
                buyer = self.buyers.get(call["buyer_id"])
                if not buyer:
                    continue
                if org is not None and buyer.get("organization_id") != org:
                    continue
                if not (start <= buyer["created_at"] < end):
                    continue
                bucket = grouped.get(_source_bucket(buyer))
                if bucket is None:
                    continue
                if call["direction"] == "outbound":
                    bucket["dials"] += 1
                elif call["direction"] == "inbound":
                    bucket["inbound_calls"] += 1
                if call["direction"] in ("outbound", "inbound") and _is_conversation(call):
                    bucket["conversations"] += 1
            return [
                {
                    "lead_source": b["lead_source"],
                    "buyer_contacts": len(b["buyer_ids"]),
                    "qualified_buyers": len(b["qualified_ids"]),
                    "dials": b["dials"],
                    "inbound_calls": b["inbound_calls"],
                    "conversations": b["conversations"],
                }
                for b in grouped.values()
            ]
        if "FROM leads l" in q and "NOT EXISTS" in q:
            start, end = params[0], params[1]
            org = params[2] if len(params) > 2 else None
            buyer_origin_ids = {
                b.get("origin_lead_id") for b in self.buyers.values()
                if b.get("origin_lead_id")
            }
            grouped: dict[str, dict] = {}
            for lead in self.leads.values():
                if not (start <= lead["created_at"] < end):
                    continue
                if lead.get("deleted_at") is not None:
                    continue
                if org is not None and lead.get("organization_id") != org:
                    continue
                if lead.get("id") in buyer_origin_ids:
                    continue
                is_buyer_lead = (
                    lead.get("buyer_intent") == 1
                    or (self.lists.get(lead.get("list_id")) or {}).get("is_buyer_list") == 1
                )
                if not is_buyer_lead:
                    continue
                source = (lead.get("lead_source") or "").strip() or "Buyers"
                bucket = grouped.setdefault(source, {
                    "lead_source": source, "lead_ids": set(),
                    "dials": 0, "inbound_calls": 0, "conversations": 0,
                })
                bucket["lead_ids"].add(lead["id"])
            for call in self.calls:
                if not (start <= call["created_at"] < end):
                    continue
                if not call.get("lead_id"):
                    continue
                lead = self.leads.get(call["lead_id"])
                if not lead:
                    continue
                if org is not None and lead.get("organization_id") != org:
                    continue
                if not (start <= lead["created_at"] < end):
                    continue
                source = (lead.get("lead_source") or "").strip() or "Buyers"
                bucket = grouped.get(source)
                if bucket is None:
                    continue
                if call["direction"] == "outbound":
                    bucket["dials"] += 1
                elif call["direction"] == "inbound":
                    bucket["inbound_calls"] += 1
                if call["direction"] in ("outbound", "inbound") and _is_conversation(call):
                    bucket["conversations"] += 1
            return [
                {
                    "lead_source": b["lead_source"],
                    "buyer_contacts": len(b["lead_ids"]),
                    "dials": b["dials"],
                    "inbound_calls": b["inbound_calls"],
                    "conversations": b["conversations"],
                }
                for b in grouped.values()
            ]
        if "AS qualified_in_period" in q and "FROM buyers b" in q:
            start, end = params[0], params[1]
            org = params[2] if len(params) > 2 else None
            grouped: dict[str, int] = {}
            for buyer in self.buyers.values():
                if org is not None and buyer.get("organization_id") != org:
                    continue
                qa = buyer.get("qualified_at")
                if qa and start <= qa < end:
                    source = _source_bucket(buyer)
                    grouped[source] = grouped.get(source, 0) + 1
            return [
                {"lead_source": source, "qualified_in_period": count}
                for source, count in grouped.items()
            ]
        if "COALESCE(a.source, 'Unknown')" in q:
            return []
        raise AssertionError(f"Unexpected fetch: {q}")

    async def fetchrow(self, query, *params):
        q = " ".join(query.split())
        if "AS total_buyers" in q:
            start, end = params[0], params[1]
            org = params[2] if len(params) > 2 else None
            buyers = [
                b for b in self.buyers.values()
                if org is None or b.get("organization_id") == org
            ]
            active = [b for b in buyers if b.get("deleted_at") is None]
            qualified_active = [b for b in active if b.get("qualified_at")]
            qualified_in_period = [
                b for b in buyers
                if b.get("qualified_at")
                and start <= b["qualified_at"] < end
            ]
            return {
                "total_buyers": len(active),
                "qualified_buyers": len(qualified_active),
                "qualified_in_period": len(qualified_in_period),
            }
        raise AssertionError(f"Unexpected fetchrow: {q}")


PERIOD_START = "2026-01-01T00:00:00Z"
PERIOD_END = "2026-02-01T00:00:00Z"


def _sources(db: BuyerAnalyticsDB, org: str | None = "org-1") -> dict:
    service = AnalyticsService(db)
    return asyncio.run(service.get_sources(PERIOD_START, PERIOD_END, organization_id=org))


def _by_source(result: dict) -> dict[str, dict]:
    return {r["lead_source"]: r for r in result["buyer_sources"]}


# ─────────────────────────────────────────────────────────────────────────────
# 1. All acquisition paths, no double counting, imports != qualified
# ─────────────────────────────────────────────────────────────────────────────

def test_buyer_sources_cover_all_paths_without_double_counting():
    db = BuyerAnalyticsDB()

    # Direct CSV import (source=import, vendor source preserved): contact only.
    db.add_buyer("b-import", source="import", origin_lead_source="Propwire Buyer",
                 created_at="2026-01-05T10:00:00Z")
    db.add_call(buyer_id="b-import", direction="outbound", duration=61,
                disposition="Answered", created_at="2026-01-10T10:00:00Z")

    # Historical buyer-intent lead migrated by 073: soft-deleted lead row plus
    # buyer row (created_at preserved). Must count ONCE as a contact.
    db.add_lead("lead-migrated", lead_source="Propwire Buyer", buyer_intent=1,
                created_at="2026-01-03T10:00:00Z",
                deleted_at="2026-12-10T00:00:00Z")
    db.add_buyer("b-migrated", source="import", origin_lead_id="lead-migrated",
                 origin_lead_source="Propwire Buyer",
                 created_at="2026-01-03T10:00:00Z")
    # Migrated call log retains lead_id and gains buyer_id; buyer query owns it.
    db.add_call(buyer_id="b-migrated", lead_id="lead-migrated",
                direction="outbound", duration=0, disposition="No Answer",
                created_at="2026-01-11T10:00:00Z")

    # Prospect→buyer conversion: explicit qualification at conversion time.
    db.add_lead("lead-converted", lead_source="Propwire Buyer", buyer_intent=1,
                created_at="2026-01-08T10:00:00Z",
                deleted_at="2026-01-12T10:00:00Z")
    db.add_buyer("b-converted", source="dialer", origin_lead_id="lead-converted",
                 origin_lead_source="Propwire Buyer",
                 created_at="2026-01-12T10:00:00Z",
                 qualified_at="2026-01-12T10:00:00Z",
                 qualification_source="dialer")

    # Website self-registration: qualified at creation.
    db.add_buyer("b-site", source="public_form",
                 created_at="2026-01-15T10:00:00Z",
                 qualified_at="2026-01-15T10:00:00Z",
                 qualification_source="public_form")

    # Manual addition and Facebook add: qualified at creation.
    db.add_buyer("b-manual", source="manual",
                 created_at="2026-01-16T10:00:00Z",
                 qualified_at="2026-01-16T10:00:00Z",
                 qualification_source="manual")
    db.add_buyer("b-fb", source="facebook",
                 created_at="2026-01-17T10:00:00Z",
                 qualified_at="2026-01-17T10:00:00Z",
                 qualification_source="facebook")

    # Import with no vendor source → 'Buyer Import' bucket, still unqualified.
    db.add_buyer("b-import-plain", source="import",
                 created_at="2026-01-18T10:00:00Z")

    # Unmigrated buyer-intent lead still in leads: contact only, never qualified.
    db.add_lead("lead-live", lead_source="Facebook Ads", buyer_intent=1,
                created_at="2026-01-20T10:00:00Z")
    db.add_call(lead_id="lead-live", direction="outbound", duration=65,
                disposition="Answered", created_at="2026-01-21T10:00:00Z")

    # Buyer acquired in December, explicitly qualified in January after moving
    # into Active Deals; later moved to Nurture. Qualification stays measurable.
    db.add_buyer("b-old", source="import",
                 created_at="2025-12-15T10:00:00Z",
                 qualified_at="2026-01-25T10:00:00Z",
                 qualification_source="active_deals_move",
                 list_id="buyer-nurture-list")

    # Buyer qualified in January, then queue-changed to Nurture afterwards.
    db.add_buyer("b-queue", source="manual",
                 created_at="2026-01-22T10:00:00Z",
                 qualified_at="2026-01-23T10:00:00Z",
                 qualification_source="active_deals_move",
                 list_id="buyer-no-answer-list")

    result = _sources(db)
    by_source = _by_source(result)

    propwire = by_source["Propwire Buyer"]
    # 3 contacts: direct import + migrated lead contact + conversion.
    assert propwire["buyer_contacts"] == 3
    assert propwire["qualified_buyers"] == 1           # only the conversion
    assert propwire["qualified_in_period"] == 1
    assert propwire["dials"] == 2                      # import + migrated dial
    assert propwire["conversations"] == 1              # import answered
    assert propwire["qualification_rate"] == 1 / 3

    assert by_source["Website Signup"]["buyer_contacts"] == 1
    assert by_source["Website Signup"]["qualified_buyers"] == 1
    assert by_source["Facebook"]["buyer_contacts"] == 1
    assert by_source["Facebook"]["qualified_buyers"] == 1

    manual = by_source["Manual"]
    assert manual["buyer_contacts"] == 2               # b-manual + b-queue
    assert manual["qualified_buyers"] == 2             # queue move preserved
    assert manual["qualified_in_period"] == 2

    # b-old is outside the acquisition cohort but its January qualification still
    # shows up as a period event on the Buyer Import bucket.
    plain_import = by_source["Buyer Import"]
    assert plain_import["buyer_contacts"] == 1
    assert plain_import["qualified_buyers"] == 0
    assert plain_import["qualified_in_period"] == 1

    # Unmigrated lead is a contact only, excluded from qualification counts.
    lead_row = by_source["Facebook Ads"]
    assert lead_row["buyer_contacts"] == 1
    assert lead_row["qualified_buyers"] == 0
    assert lead_row["dials"] == 1
    assert lead_row["conversations"] == 1

    # Total contacts = 3 Propwire + 1 Website + 1 Manual(initial) + 1 FB
    # + 1 plain import + 1 unmigrated lead + 1 queue buyer = 9; migrated record
    # appears exactly once.
    total_contacts = sum(r["buyer_contacts"] for r in result["buyer_sources"])
    assert total_contacts == 9

    # Current inventory vs period events.
    pipeline = result["buyer_pipeline"]
    assert pipeline["total_buyers"] == 9
    assert pipeline["qualified_buyers"] == 6
    assert pipeline["unqualified_buyers"] == 3
    assert pipeline["qualified_in_period"] == 6


def test_zero_activity_period_has_zero_rates():
    db = BuyerAnalyticsDB()
    db.add_buyer("b-1", source="manual", created_at="2026-01-05T00:00:00Z")
    result = _sources(db)
    row = _by_source(result)["Manual"]
    assert row["buyer_contacts"] == 1
    assert row["dials"] == 0
    assert row["inbound_calls"] == 0
    assert row["conversations"] == 0
    assert row["contact_rate"] == 0.0
    assert result["buyer_pipeline"]["unqualified_buyers"] == 1

    empty = _sources(BuyerAnalyticsDB())
    assert empty["buyer_sources"] == []
    assert empty["buyer_pipeline"] == {
        "total_buyers": 0,
        "qualified_buyers": 0,
        "unqualified_buyers": 0,
        "qualified_in_period": 0,
    }


def test_date_boundaries_are_half_open_for_acquisition_and_qualification():
    db = BuyerAnalyticsDB()
    db.add_buyer("b-start", source="manual",
                 created_at=PERIOD_START,
                 qualified_at=PERIOD_START,
                 qualification_source="manual")
    # Exactly at the exclusive end: excluded from cohort and from period events.
    db.add_buyer("b-end", source="manual",
                 created_at=PERIOD_END,
                 qualified_at=PERIOD_END,
                 qualification_source="manual")
    # Created before the period, qualified exactly at start → included event.
    db.add_buyer("b-old-start", source="import",
                 created_at="2025-12-31T23:59:59Z",
                 qualified_at=PERIOD_START,
                 qualification_source="active_deals_move")
    # Created inside period, qualified exactly at exclusive end → cohort
    # contact and currently qualified inventory, but not a period event.
    db.add_buyer("b-qual-end", source="manual",
                 created_at="2026-01-10T00:00:00Z",
                 qualified_at=PERIOD_END,
                 qualification_source="active_deals_move")

    result = _sources(db)
    by_source = _by_source(result)

    assert by_source["Manual"]["buyer_contacts"] == 2  # b-start + b-qual-end
    assert by_source["Manual"]["qualified_buyers"] == 2
    assert by_source["Manual"]["qualified_in_period"] == 1  # only b-start
    assert by_source["Buyer Import"]["buyer_contacts"] == 0
    assert by_source["Buyer Import"]["qualified_in_period"] == 1

    pipeline = result["buyer_pipeline"]
    # Inventory is all-time (not date-filtered): all four active buyers.
    assert pipeline["total_buyers"] == 4
    assert pipeline["qualified_buyers"] == 4
    assert pipeline["qualified_in_period"] == 2  # b-start + b-old-start


def test_organization_isolation_filters_buyers_and_qualifications():
    db = BuyerAnalyticsDB()
    db.add_buyer("b-org1", source="manual", organization_id="org-1",
                 created_at="2026-01-05T00:00:00Z",
                 qualified_at="2026-01-06T00:00:00Z",
                 qualification_source="manual")
    db.add_buyer("b-org2", source="manual", organization_id="org-2",
                 created_at="2026-01-05T00:00:00Z",
                 qualified_at="2026-01-06T00:00:00Z",
                 qualification_source="manual")

    org1 = _sources(db, org="org-1")
    org2 = _sources(db, org="org-2")
    unscoped = _sources(db, org=None)

    assert sum(r["buyer_contacts"] for r in org1["buyer_sources"]) == 1
    assert org1["buyer_pipeline"]["total_buyers"] == 1
    assert sum(r["buyer_contacts"] for r in org2["buyer_sources"]) == 1
    assert org2["buyer_pipeline"]["total_buyers"] == 1
    assert sum(r["buyer_contacts"] for r in unscoped["buyer_sources"]) == 2


# ─────────────────────────────────────────────────────────────────────────────
# 2. Manager/team visibility & operator attribution of buyer dials
# ─────────────────────────────────────────────────────────────────────────────

class TeamDB:
    """Minimal stand-in for get_team_stats operator/team scoping."""

    def __init__(self):
        self.operators = [
            {"id": "op-mgr", "username": "manager", "first_name": "Mia",
             "last_name": "Manager", "organization_id": "org-1",
             "deleted_at": None, "is_active": 1},
            {"id": "op-rep", "username": "rep", "first_name": "Riley",
             "last_name": "Rep", "organization_id": "org-1",
             "deleted_at": None, "is_active": 1},
            {"id": "op-other", "username": "other", "first_name": "Owen",
             "last_name": "Other", "organization_id": "org-1",
             "deleted_at": None, "is_active": 1},
            {"id": "op-org2", "username": "org2user", "first_name": "Zed",
             "last_name": "Org2", "organization_id": "org-2",
             "deleted_at": None, "is_active": 1},
        ]
        self.calls = [
            {"operator_id": "manager", "direction": "outbound", "buyer_id": None,
             "duration": 45, "created_at": "2026-01-10T10:00:00Z"},
            {"operator_id": "rep", "direction": "outbound", "buyer_id": "b-1",
             "duration": 70, "created_at": "2026-01-10T10:00:00Z"},
            {"operator_id": "rep", "direction": "outbound", "buyer_id": "b-1",
             "duration": 20, "created_at": "2026-01-10T11:00:00Z"},
            {"operator_id": "other", "direction": "outbound", "buyer_id": "b-1",
             "duration": 60, "created_at": "2026-01-10T12:00:00Z"},
            {"operator_id": "org2user", "direction": "outbound", "buyer_id": "b-2",
             "duration": 60, "created_at": "2026-01-10T12:00:00Z"},
        ]

    async def fetch(self, query, *params):
        q = " ".join(query.split())
        if "FROM operators" in q and "SELECT id, username, first_name, last_name" in q:
            if "id = ANY($1)" in q:
                wanted = set(params[0] or [])
                return [o for o in self.operators if o["id"] in wanted
                        and o["deleted_at"] is None and o["is_active"] == 1]
            org = params[0]
            return [o for o in self.operators
                    if o["deleted_at"] is None and o["is_active"] == 1
                    and (org is None or o["organization_id"] == org)]
        if "COUNT(*) AS dials_count" in q:
            start, end, usernames = params[0], params[1], set(params[2] or [])
            grouped: dict[str, dict] = {}
            for call in self.calls:
                if call["operator_id"] not in usernames:
                    continue
                if call["direction"] != "outbound":
                    continue
                if not (start <= call["created_at"] < end):
                    continue
                entry = grouped.setdefault(call["operator_id"], {
                    "operator_id": call["operator_id"],
                    "dials_count": 0, "buyer_dials_count": 0,
                    "talk_time_seconds": 0,
                })
                entry["dials_count"] += 1
                if call.get("buyer_id"):
                    entry["buyer_dials_count"] += 1
                entry["talk_time_seconds"] += call.get("duration") or 0
            return list(grouped.values())
        if "leads_converted" in q or "leads_claimed" in q:
            return []
        raise AssertionError(f"Unexpected fetch: {q}")


def test_team_stats_manager_scope_and_buyer_dial_attribution():
    service = AnalyticsService(TeamDB())
    start, end = PERIOD_START, PERIOD_END

    # Manager sees self + direct report only; org-mate and org2 are excluded.
    scoped = asyncio.run(service.get_team_stats(
        start, end, organization_id="org-1",
        operator_ids=["op-mgr", "op-rep"],
    ))
    by_id = {row["operator_id"]: row for row in scoped}
    assert set(by_id) == {"op-mgr", "op-rep"}
    assert by_id["op-rep"]["dials_count"] == 2
    assert by_id["op-rep"]["buyer_dials_count"] == 2
    assert by_id["op-mgr"]["dials_count"] == 1
    assert by_id["op-mgr"]["buyer_dials_count"] == 0

    # Admin sees every active operator in the org, with buyer dials attributed.
    admin = asyncio.run(service.get_team_stats(
        start, end, organization_id="org-1", operator_ids=None,
    ))
    admin_by_id = {row["operator_id"]: row for row in admin}
    assert set(admin_by_id) == {"op-mgr", "op-rep", "op-other"}
    assert admin_by_id["op-other"]["buyer_dials_count"] == 1
    assert "op-org2" not in admin_by_id
