"""
backend/test_buyer_list_import.py

Tests for the buyer-list batch import + power-dialer "Qualify to Buyer" flow:

  1. BulkImportRequest adapter maps the Propwire cash-buyers CSV format
     (Buyer First/Last Name, Mailing Address, Phone 1-3, Email, Profile URL)
     onto canonical lead fields, keeps DNC-flagged numbers for buyer lists, and
     drops litigator/TCPA phones.
  2. LeadService.bulk_import works without a unique leads.address constraint
     (the old `ON CONFLICT (address)` raised InvalidColumnReferenceError and
     failed every upload), flags the created list as a buyer list, persists
     owner_email, and dedups by non-deleted address.
  3. BuyerService.create_buyer_from_lead upgrades a prospect into a buyer
     (market derived from the address), is idempotent on an existing buyer
     email, soft-deletes the prospect lead, succeeds without an email, and
     raises BuyerLeadIncompleteError when the lead lacks a name/phone.
  4. Router handler returns 201 / 404 / 422 RFC 7807 shapes.

Sync wrappers over asyncio.run so the suite runs under plain pytest.

Run: pytest backend/test_buyer_list_import.py
"""
import asyncio
import json
import os
import re
import sys
from types import SimpleNamespace

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

os.environ.setdefault("TWILIO_ACCOUNT_SID", "ACdummy")
os.environ.setdefault("TWILIO_AUTH_TOKEN", "dummy")
os.environ.setdefault("TWILIO_API_KEY", "dummy")
os.environ.setdefault("TWILIO_API_SECRET", "dummy")
os.environ.setdefault("TWILIO_TWIML_APP_SID", "dummy")

import pytest
from fastapi import HTTPException

from buyers.router import create_buyer_from_lead as router_create_buyer_from_lead
from buyers.service import BuyerLeadIncompleteError, BuyerService
from leads.schemas import BulkImportRequest, BulkLeadItem
from leads.service import LeadService
from prospects.schemas import CampaignListResponse


def _now() -> str:
    from datetime import datetime, timezone

    return datetime.now(timezone.utc).isoformat()


# ─────────────────────────────────────────────────────────────────────────────
# In-memory asyncpg stand-in
# ─────────────────────────────────────────────────────────────────────────────

class FakeDB:
    def __init__(self):
        self.campaign_lists = {}
        self.leads = {}
        self.buyers = {}
        self.buyer_markets = {}
        self.buyer_market_observations = {}
        self.campaign_list_markets = {}
        self.buyer_intelligence = {}

    def add_lead(self, lead_id, *, org_id="org-1", address="123 Main St, Nashville, TN 37201",
                 owner_name="Jane Buyer", owner_phone="555-0100", owner_email="jane@example.com",
                 potential_contacts=None, deleted_at=None):
        self.leads[lead_id] = {
            "id": lead_id, "organization_id": org_id, "address": address,
            "owner_name": owner_name, "owner_phone": owner_phone,
            "owner_email": owner_email, "potential_contacts": potential_contacts,
            "kanban_stage": "Prospect", "list_id": None, "deleted_at": deleted_at,
            "created_at": _now(), "updated_at": _now(),
        }

    def add_buyer(self, buyer_id, *, email, org_id="org-1", full_name="Existing Buyer",
                  phone="555-0199", source="manual", buyer_type="buyer",
                  is_nationwide=0, deleted_at=None, notes=None,
                  qualified_at=None, qualification_source=None):
        self.buyers[buyer_id] = {
            "id": buyer_id, "organization_id": org_id, "full_name": full_name,
            "phone": phone, "email": email, "source": source,
            "buyer_type": buyer_type, "is_nationwide": is_nationwide,
            "list_id": "buyer-active-deals-list", "no_answer_count": 0,
            "last_contacted_at": None, "assigned_caller_id": None,
            "origin_lead_id": None, "origin_lead_source": None,
            "phone_key": re.sub(r"\D", "", phone or "")[-10:] or None,
            "notes": notes,
            "mailing_address": None, "mailing_city": None,
            "mailing_state": None, "mailing_zip": None,
            "qualified_at": qualified_at,
            "qualification_source": qualification_source,
            "call_count": 0, "answered_count": 0, "last_inbound_call_at": None,
            "created_at": _now(), "updated_at": _now(), "deleted_at": deleted_at,
        }

    def _normalize(self, query: str) -> str:
        return " ".join(query.split())

    async def fetchrow(self, query, *params):
        q = self._normalize(query)
        if "WITH call_stats AS" in q:
            row = self.buyers.get(params[0])
            if not row or row.get("deleted_at") is not None:
                return None
            if len(params) > 1 and row.get("organization_id") not in (None, params[1]):
                return None
            merged = dict(row)
            merged.setdefault("call_count", 0)
            merged.setdefault("answered_count", 0)
            merged.setdefault("last_inbound_call_at", None)
            return merged
        if "SELECT * FROM leads WHERE id = $1" in q and "deleted_at IS NULL" in q:
            row = self.leads.get(params[0])
            if not row or row.get("deleted_at") is not None:
                return None
            if len(params) > 1 and row.get("organization_id") != params[1]:
                return None
            return dict(row)
        if "SELECT * FROM buyers WHERE id = $1" in q and "deleted_at IS NULL" in q:
            row = self.buyers.get(params[0])
            if not row or row.get("deleted_at") is not None:
                return None
            if len(params) > 1 and row.get("organization_id") not in (None, params[1]):
                return None
            return dict(row)
        if "SELECT * FROM buyers WHERE LOWER(email) = LOWER($1)" in q:
            for row in self.buyers.values():
                if (row["email"] or "").lower() == (params[0] or "").lower():
                    return dict(row)
            return None
        if q.startswith("SELECT id FROM campaign_lists WHERE import_request_id"):
            for row in self.campaign_lists.values():
                if row.get("import_request_id") == params[0] and row.get("deleted_at") is None:
                    return {"id": row["id"]}
            return None
        if q.startswith("SELECT id, name, list_type, is_buyer_list FROM campaign_lists WHERE import_request_id"):
            for row in self.campaign_lists.values():
                if row.get("import_request_id") == params[0] and row.get("deleted_at") is None:
                    if len(params) > 1 and row.get("organization_id") not in (None, params[1]):
                        return None
                    return {
                        "id": row["id"], "name": row["name"],
                        "list_type": row.get("list_type"),
                        "is_buyer_list": row.get("is_buyer_list"),
                    }
            return None
        raise AssertionError(f"Unexpected fetchrow: {q}")

    async def fetchval(self, query, *params):
        q = self._normalize(query)
        if q.startswith("SELECT COUNT(*) FROM buyers WHERE list_id = $1"):
            return sum(
                1 for r in self.buyers.values()
                if r.get("list_id") == params[0] and r.get("deleted_at") is None
            )
        if q.startswith("SELECT COUNT(*) FROM leads WHERE list_id = $1"):
            return sum(
                1 for r in self.leads.values()
                if r.get("list_id") == params[0] and r.get("deleted_at") is None
            )
        if "phone_key = $1" in q:
            return None
        if "LOWER(email) = LOWER($1)" in q:
            return None
        raise AssertionError(f"Unexpected fetchval: {q}")

    async def fetch(self, query, *params):
        q = self._normalize(query)
        if "SELECT id FROM leads WHERE id = ANY" in q:
            wanted = params[0]
            return [{"id": i} for i in wanted if i in self.leads]
        if q.startswith("SELECT id FROM leads WHERE list_id = $1"):
            return [
                {"id": r["id"]} for r in self.leads.values()
                if r.get("list_id") == params[0] and r.get("deleted_at") is None
            ]
        if q.startswith("SELECT id, phone_key, organization_id FROM buyers"):
            wanted = set(params[0] or [])
            org = params[1] if len(params) > 1 else None
            rows = [
                {
                    "id": r["id"],
                    "phone_key": r["phone_key"],
                    "organization_id": r.get("organization_id"),
                    "created_at": r.get("created_at"),
                }
                for r in self.buyers.values()
                if r.get("phone_key") in wanted
                and r.get("deleted_at") is None
                and (org is None or r.get("organization_id") == org)
            ]
            rows.sort(key=lambda r: (r.get("created_at") or "", r["id"]))
            return rows
        if q.startswith("SELECT * FROM buyer_intelligence WHERE buyer_id = ANY"):
            wanted = set(params[0] or [])
            return [
                dict(r) for r in self.buyer_intelligence.values()
                if r.get("buyer_id") in wanted and r.get("deleted_at") is None
            ]
        if q.startswith("SELECT LOWER(email) AS email FROM buyers"):
            wanted = {e.lower() for e in (params[0] or []) if e}
            out = []
            for r in self.buyers.values():
                email = (r.get("email") or "").lower()
                if email and email in wanted:
                    out.append({"email": email})
            return out
        if "FROM buyer_markets WHERE buyer_id = ANY" in q:
            wanted = set(params[0])
            return [
                {
                    "id": m["id"], "buyer_id": m["buyer_id"], "city": m["city"],
                    "state": m["state"],
                    "provenance": m.get("provenance", "legacy_inference"),
                    "campaign_list_id": m.get("campaign_list_id"),
                    "created_at": m.get("created_at"),
                }
                for m in self.buyer_markets.values()
                if m["buyer_id"] in wanted
            ]
        if "FROM buyer_market_observations WHERE buyer_id = ANY" in q:
            wanted = set(params[0])
            rows = [
                dict(m) for m in self.buyer_market_observations.values()
                if m["buyer_id"] in wanted and m.get("deleted_at") is None
            ]
            rows.sort(key=lambda r: (r.get("observed_at") or "", r.get("id") or ""), reverse=True)
            return rows
        if "FROM buyer_intelligence WHERE buyer_id = ANY" in q:
            wanted = set(params[0])
            rows = [
                dict(r) for r in self.buyer_intelligence.values()
                if r.get("buyer_id") in wanted and r.get("deleted_at") is None
            ]
            rows.sort(
                key=lambda r: (r.get("last_imported_at") or "", r.get("id") or ""),
                reverse=True,
            )
            return rows
        # Structured investor profile hydration (migration 084): no fixtures.
        if "FROM buyer_investment_strategies" in q and "buyer_id = ANY($1::TEXT[])" in q:
            return []
        if "FROM buyer_funding_methods" in q and "buyer_id = ANY($1::TEXT[])" in q:
            return []
        if "FROM operators" in q and "id = ANY($1::TEXT[])" in q:
            return []
        raise AssertionError(f"Unexpected fetch: {q}")

    async def executemany(self, query, args_list):
        for args in args_list:
            await self.execute(query, *args)

    async def execute(self, query, *params):
        q = self._normalize(query)
        if "INSERT INTO lead_stage_history" in q:
            return "INSERT 0 1"
        if q.startswith("SELECT pg_advisory_xact_lock"):
            return "SELECT 1"
        if q.startswith("INSERT INTO campaign_lists"):
            if "'BUYER'" in q:
                # _import_buyers_with_conn: id, name, org, market_city,
                # market_state, created_at[, import_request_id]
                self.campaign_lists[params[0]] = {
                    "id": params[0], "name": params[1],
                    "organization_id": params[2],
                    "market_city": params[3], "market_state": params[4],
                    "created_at": params[5], "is_buyer_list": 1,
                    "list_type": "BUYER",
                    "import_request_id": params[6] if len(params) > 6 else None,
                    "deleted_at": None,
                }
            else:
                self.campaign_lists[params[0]] = {
                    "id": params[0], "name": params[1], "created_at": params[2],
                    "organization_id": params[3], "is_buyer_list": params[4],
                    "list_type": params[5] if len(params) > 5 else "PROSPECT",
                    "import_request_id": params[6] if len(params) > 6 else None,
                    "deleted_at": None,
                }
            return "INSERT 0 1"
        if q.startswith("INSERT INTO campaign_list_markets"):
            self.campaign_list_markets[params[0]] = {
                "id": params[0], "campaign_list_id": params[1],
                "city": params[2], "state": params[3], "created_at": params[4],
                "deleted_at": None,
            }
            return "INSERT 0 1"
        if "INSERT INTO buyer_market_observations" in q:
            self.buyer_market_observations[params[0]] = {
                "id": params[0], "buyer_id": params[1],
                "organization_id": params[2], "city": params[3],
                "state": params[4], "postal_code": params[5],
                "address": params[6], "county": params[7],
                "observed_at": params[8], "source": params[9],
                "source_detail": params[10], "provenance": params[11],
                "created_at": params[12], "updated_at": params[12],
                "deleted_at": None,
            }
            return "INSERT 0 1"
        if q.startswith("INSERT INTO leads"):
            # params: id, source_url, address, listed_price, owner_name,
            # owner_phone, potential_contacts, lead_source, beds, baths, sqft,
            # year_built, dom, raw_description, kanban_stage, list_id, agent_id,
            # created_at, updated_at, organization_id, owner_email, buyer_intent
            address = params[2]
            duplicate = any(
                r["address"] == address and r.get("deleted_at") is None
                for r in self.leads.values()
            )
            if duplicate:
                return "INSERT 0 0"
            self.leads[params[0]] = {
                "id": params[0], "source_url": params[1], "address": address,
                "listed_price": params[3], "owner_name": params[4],
                "owner_phone": params[5], "potential_contacts": params[6],
                "lead_source": params[7], "beds": params[8], "baths": params[9],
                "sqft": params[10], "year_built": params[11], "dom": params[12],
                "raw_description": params[13], "kanban_stage": params[14],
                "list_id": params[15], "agent_id": params[16],
                "created_at": params[17], "updated_at": params[18],
                "organization_id": params[19], "owner_email": params[20],
                "buyer_intent": params[21] if len(params) > 21 else 0,
                "city": params[22] if len(params) > 22 else None,
                "state": params[23] if len(params) > 23 else None,
                "deleted_at": None,
            }
            return "INSERT 0 1"
        if q.startswith("INSERT INTO buyers"):
            if "'import'" in q:
                self.buyers[params[0]] = {
                    "id": params[0], "organization_id": params[1],
                    "full_name": params[2], "phone": params[3], "email": params[4],
                    "phone_key": re.sub(r"\D", "", params[3] or "")[-10:] or None,
                    "source": "import", "buyer_type": "buyer",
                    "is_nationwide": 0, "list_id": params[5],
                    "origin_lead_source": params[6],
                    "notes": None,
                    "no_answer_count": 0, "last_contacted_at": None,
                    "assigned_caller_id": None,
                    "origin_lead_id": None,
                    "call_count": 0, "answered_count": 0,
                    "last_inbound_call_at": None,
                    "created_at": params[7], "updated_at": params[7],
                    "mailing_address": params[8] if len(params) > 8 else None,
                    "mailing_city": params[9] if len(params) > 9 else None,
                    "mailing_state": params[10] if len(params) > 10 else None,
                    "mailing_zip": params[11] if len(params) > 11 else None,
                    "qualified_at": None, "qualification_source": None,
                    "qualification_status": "unqualified",
                    "purchasing_availability": "unknown",
                    "proof_of_funds_status": "unknown",
                    "proof_of_funds_verified_at": None,
                    "deleted_at": None,
                }
            else:
                self.buyers[params[0]] = {
                    "id": params[0], "organization_id": params[1],
                    "full_name": params[2], "phone": params[3], "email": params[4],
                    "phone_key": re.sub(r"\D", "", params[3] or "")[-10:] or None,
                    "source": params[5], "buyer_type": params[6],
                    "is_nationwide": params[7], "list_id": params[8],
                    "no_answer_count": 0, "last_contacted_at": None,
                    "assigned_caller_id": None,
                    "created_at": params[9], "updated_at": params[9],
                    "facebook_url": params[10] if len(params) > 10 else None,
                    "origin_lead_id": params[11] if len(params) > 11 else None,
                    "origin_lead_source": params[12] if len(params) > 12 else None,
                    "mailing_address": params[13] if len(params) > 13 else None,
                    "mailing_city": params[14] if len(params) > 14 else None,
                    "mailing_state": params[15] if len(params) > 15 else None,
                    "mailing_zip": params[16] if len(params) > 16 else None,
                    "qualified_at": params[17] if len(params) > 17 else None,
                    "qualification_source": params[18] if len(params) > 18 else None,
                    "qualification_status": (
                        params[19] if len(params) > 19 and params[19]
                        else ("qualified" if len(params) > 17 and params[17] else "unqualified")
                    ),
                    "purchasing_availability": "unknown",
                    "proof_of_funds_status": "unknown",
                    "proof_of_funds_verified_at": None,
                    "notes": None,
                    "call_count": 0, "answered_count": 0,
                    "last_inbound_call_at": None,
                    "deleted_at": None,
                }
            return "INSERT 0 1"
        if q.startswith("INSERT INTO buyer_intelligence"):
            # params: id, buyer_id, organization_id, provider, source_buyer_type,
            # total_transactions, avg_sale_price_cents, properties_owned, county,
            # last_transaction_date, contact_name, source_profile_url,
            # source_metadata, now
            incoming = {
                "source_buyer_type": params[4],
                "total_transactions": params[5],
                "avg_sale_price_cents": params[6],
                "properties_owned": params[7],
                "county": params[8],
                "last_transaction_date": params[9],
                "contact_name": params[10],
                "source_profile_url": params[11],
                "source_metadata": params[12],
            }
            existing = next(
                (
                    r for r in self.buyer_intelligence.values()
                    if r["buyer_id"] == params[1]
                    and r["provider"] == params[3]
                    and r.get("deleted_at") is None
                ),
                None,
            )
            if existing is not None:
                for key, value in incoming.items():
                    if value is not None:
                        existing[key] = value
                existing["last_imported_at"] = params[13]
                existing["updated_at"] = params[13]
                existing["import_count"] = int(existing.get("import_count") or 1) + 1
            else:
                self.buyer_intelligence[params[0]] = {
                    "id": params[0], "buyer_id": params[1],
                    "organization_id": params[2], "provider": params[3],
                    **incoming,
                    "first_imported_at": params[13],
                    "last_imported_at": params[13],
                    "import_count": 1,
                    "created_at": params[13], "updated_at": params[13],
                    "deleted_at": None,
                }
            return "INSERT 0 1"
        if q.startswith("INSERT INTO buyer_markets"):
            self.buyer_markets[params[0]] = {
                "id": params[0], "buyer_id": params[1], "city": params[2],
                "state": params[3], "created_at": params[4],
                "provenance": params[5] if len(params) > 5 else "legacy_inference",
                "campaign_list_id": params[6] if len(params) > 6 else None,
            }
            return "INSERT 0 1"
        if q.startswith("UPDATE campaign_lists SET market_city"):
            row = self.campaign_lists.get(params[2])
            if row is not None:
                row["market_city"] = params[0]
                row["market_state"] = params[1]
                return "UPDATE 1"
            return "UPDATE 0"
        if q.startswith("UPDATE buyers SET origin_lead_id"):
            # Attribution backfill when the same buyer already existed.
            row = self.buyers.get(params[2])
            if row is not None:
                row["origin_lead_id"] = row.get("origin_lead_id") or params[0]
                row["origin_lead_source"] = row.get("origin_lead_source") or params[1]
                return "UPDATE 1"
            return "UPDATE 0"
        if q.startswith("UPDATE buyers SET qualified_at = COALESCE"):
            row = self.buyers.get(params[2])
            if row is not None and not row.get("qualified_at"):
                row["qualified_at"] = params[0]
                row["qualification_source"] = params[1]
                return "UPDATE 1"
            return "UPDATE 0"
        if q.startswith("UPDATE leads SET deleted_at"):
            row = self.leads.get(params[2])
            if not row or row.get("deleted_at") is not None:
                return "UPDATE 0"
            if len(params) > 3 and row.get("organization_id") != params[3]:
                return "UPDATE 0"
            row["deleted_at"] = params[0]
            row["updated_at"] = params[1]
            return "UPDATE 1"
        raise AssertionError(f"Unexpected execute: {q}")

    async def __aenter__(self):
        return self

    async def __aexit__(self, exc_type, exc, tb):
        return False

    def acquire(self):
        return self

    def transaction(self):
        return self


# ─────────────────────────────────────────────────────────────────────────────
# 1. Propwire cash-buyers adapter
# ─────────────────────────────────────────────────────────────────────────────

BUYER_ROW = {
    "Buyer First Name": "MOHAMMED",
    "Buyer Last Name": "NASER",
    "Buyer Type": "Flipper",
    "Last Transaction Date": "2026-02-12",
    "Total Transactions #": "5",
    "Avg Sale $": "311150",
    "Properties Owned": "4",
    "Mailing Address": "710 W OLD HICKORY BLVD",
    "City": "MADISON",
    "State": "TN",
    "Zip": "37115",
    "County": "DAVIDSON",
    "Name 1": "Fayzeh Mahmoud",
    "Litigator": "",
    "Do Not 1 Call": "",
    "Phone 1": "6153060659",
    "Phone 1 Type": "Mobile",
    "Do Not 2 Call": "dnc",
    "Phone 2": "6156123878",
    "Phone 2 Type": "Land Line",
    "Do Not 3 Call": "dnc",
    "Phone 3": "6152484949",
    "Phone 3 Type": "Land Line",
    "Email": "Nora_MC1@hotmail.com",
    "Age": "",
    "Profile URL": "https://propwire.com/cash-buyers/abc123",
}


def test_buyer_csv_adapter_maps_canonical_fields():
    req = BulkImportRequest(list_name="Propwire Buyers", is_buyer_list=True, leads=[dict(BUYER_ROW)])

    assert req.is_buyer_list is True
    # Buyer-list imports keep every valid phone slot, including DNC-flagged
    # Phone 2 / Phone 3.
    assert len(req.leads) == 3
    by_phone = {lead.owner_phone: lead for lead in req.leads}
    assert set(by_phone) == {"6153060659", "6156123878", "6152484949"}
    lead = by_phone["6153060659"]
    assert lead.owner_name == "MOHAMMED NASER"
    assert lead.owner_phone == "6153060659"
    assert lead.owner_email == "nora_mc1@hotmail.com"
    assert lead.address == "710 W OLD HICKORY BLVD, MADISON, TN 37115"
    assert lead.lead_source == "Propwire Buyer"
    assert lead.source_url == "https://propwire.com/cash-buyers/abc123"
    assert lead.raw_description and "Buyer Type: Flipper" in lead.raw_description
    assert "5 transactions" in lead.raw_description


def test_buyer_csv_adapter_expands_multiple_non_dnc_phones():
    row = dict(BUYER_ROW)
    row["Do Not 2 Call"] = ""
    row["Do Not 3 Call"] = ""
    req = BulkImportRequest(list_name="Buyers", is_buyer_list=True, leads=[row])

    # Every unique phone slot expands into its own row.
    assert {lead.owner_phone for lead in req.leads} == {"6153060659", "6156123878", "6152484949"}


def test_buyer_csv_adapter_falls_back_to_name_1():
    row = dict(BUYER_ROW)
    row["Buyer First Name"] = ""
    row["Buyer Last Name"] = ""
    req = BulkImportRequest(list_name="Buyers", leads=[row])

    assert req.leads[0].owner_name == "Fayzeh Mahmoud"


# ─────────────────────────────────────────────────────────────────────────────
# 2. bulk_import
# ─────────────────────────────────────────────────────────────────────────────

def test_bulk_import_creates_buyer_list_and_buyers():
    async def run():
        db = FakeDB()
        svc = LeadService(db)
        leads = [
            BulkLeadItem(
                address="710 W Old Hickory Blvd, Madison, TN 37115",
                owner_name="MOHAMMED NASER",
                owner_phone="6153060659",
                owner_email="nora_mc1@hotmail.com",
                lead_source="Propwire Buyer",
            )
        ]

        result = await svc.bulk_import(
            "Propwire Buyers", leads, organization_id="org-1", is_buyer_list=True
        )

        assert result["imported_count"] == 1
        assert result["lead_ids"] == []
        # Buyer imports now create a BUYER campaign list, not a PROSPECT list.
        assert db.campaign_lists[result["list_id"]]["is_buyer_list"] == 1
        assert db.campaign_lists[result["list_id"]]["list_type"] == "BUYER"
        assert not db.leads, "buyer imports must not create seller leads"

        buyer = list(db.buyers.values())[0]
        assert buyer["full_name"] == "MOHAMMED NASER"
        assert buyer["phone"] == "6153060659"
        assert buyer["email"] == "nora_mc1@hotmail.com"
        assert buyer["source"] == "import"
        assert buyer["list_id"] == result["list_id"]
        assert buyer["origin_lead_source"] == "Propwire Buyer"
        # Task 0.4: mailing address is stored separately and the buyer remains
        # unclassified until explicit investment markets are provided.
        assert buyer["mailing_city"] == "Madison"
        assert buyer["mailing_state"] == "TN"
        assert buyer["mailing_zip"] == "37115"
        assert db.buyer_markets == {}

    asyncio.run(run())


def test_bulk_import_dedups_by_non_deleted_address():
    async def run():
        db = FakeDB()
        svc = LeadService(db)
        leads = [BulkLeadItem(address="1 Dupe St, Nashville, TN 37201", owner_email="a@x.com")]

        first = await svc.bulk_import("List A", leads, organization_id="org-1")
        assert first["imported_count"] == 1

        # Same address again → skipped, not an error (the old ON CONFLICT
        # clause crashed the whole request).
        second = await svc.bulk_import("List B", leads, organization_id="org-1")
        assert second["imported_count"] == 0
        assert second["lead_ids"] == []

    asyncio.run(run())


# ─────────────────────────────────────────────────────────────────────────────
# 3. create_buyer_from_lead
# ─────────────────────────────────────────────────────────────────────────────

def test_create_buyer_from_lead_creates_buyer_and_trashes_lead():
    async def run():
        db = FakeDB()
        db.add_lead("lead-1", owner_name="Jane Buyer", owner_phone="555-0100",
                    owner_email="jane@example.com")
        svc = BuyerService(db)

        buyer = await svc.create_buyer_from_lead("lead-1", organization_id="org-1")

        assert buyer["full_name"] == "Jane Buyer"
        assert buyer["source"] == "dialer"
        # Prospect→buyer conversion is an explicit qualification event.
        assert buyer["qualified_at"]
        assert buyer["qualification_source"] == "dialer"
        # Task 0.4: the lead address becomes the mailing address only; no
        # investment market is inferred from it.
        assert buyer["mailing_city"] == "Nashville"
        assert buyer["mailing_state"] == "TN"
        assert buyer["markets"] == []
        # The prospect leaves the prospect pool via soft-delete.
        assert db.leads["lead-1"]["deleted_at"] is not None

    asyncio.run(run())


def test_create_buyer_from_lead_uses_potential_contacts_fallback():
    async def run():
        db = FakeDB()
        db.add_lead(
            "lead-2", owner_name=None, owner_phone=None, owner_email="x@y.com",
            potential_contacts=json.dumps([{"name": "Contact A", "phones": ["555-2222"]}]),
        )
        svc = BuyerService(db)

        buyer = await svc.create_buyer_from_lead("lead-2", organization_id="org-1")
        assert buyer["full_name"] == "Contact A"
        assert buyer["phone"] == "555-2222"

    asyncio.run(run())


def test_create_buyer_from_lead_is_idempotent_on_existing_email():
    async def run():
        db = FakeDB()
        db.add_lead("lead-3", owner_email="dup@example.com")
        db.add_buyer("b-1", email="dup@example.com", full_name="Already Buyer")
        svc = BuyerService(db)

        buyer = await svc.create_buyer_from_lead("lead-3", organization_id="org-1")

        assert buyer["id"] == "b-1"
        assert len(db.buyers) == 1  # no duplicate inserted
        assert db.leads["lead-3"]["deleted_at"] is not None

    asyncio.run(run())


def test_create_buyer_from_lead_without_email_succeeds():
    async def run():
        db = FakeDB()
        # A buyer-list prospect frequently has only a name and phone.
        db.add_lead("lead-4", owner_name="No Email", owner_phone="555-0100", owner_email=None)
        svc = BuyerService(db)

        buyer = await svc.create_buyer_from_lead("lead-4", organization_id="org-1")

        assert buyer["full_name"] == "No Email"
        assert buyer["email"] is None
        assert buyer["source"] == "dialer"
        # The upgrade still moves the prospect out of the prospect pool.
        assert db.leads["lead-4"]["deleted_at"] is not None

    asyncio.run(run())


def test_create_buyer_from_lead_missing_name_and_phone_raises():
    async def run():
        db = FakeDB()
        db.add_lead("lead-5", owner_name=None, owner_phone=None,
                    owner_email="x@y.com", potential_contacts=None)
        svc = BuyerService(db)

        with pytest.raises(BuyerLeadIncompleteError) as exc:
            await svc.create_buyer_from_lead("lead-5", organization_id="org-1")
        assert set(exc.value.missing) == {"name", "phone"}
        assert "email" not in exc.value.missing
        # The lead is untouched when the upgrade cannot proceed.
        assert db.leads["lead-5"]["deleted_at"] is None

    asyncio.run(run())


def test_create_buyer_from_lead_missing_lead_returns_none():
    async def run():
        svc = BuyerService(FakeDB())
        assert await svc.create_buyer_from_lead("nope", organization_id="org-1") is None

    asyncio.run(run())


# ─────────────────────────────────────────────────────────────────────────────
# 4. Router handler (RFC 7807 shapes)
# ─────────────────────────────────────────────────────────────────────────────

def _request(db, path="/api/buyers/from-lead/lead-1"):
    return SimpleNamespace(
        url=SimpleNamespace(path=path),
        app=SimpleNamespace(state=SimpleNamespace(db=db)),
    )


def _user(org="org-1"):
    return {"role": "admin", "organization_id": org, "sub": "admin"}


def test_router_create_buyer_from_lead_201():
    async def run():
        db = FakeDB()
        db.add_lead("lead-1", owner_email="jane@example.com")
        result = await router_create_buyer_from_lead(_request(db), "lead-1", _user())
        assert result.full_name == "Jane Buyer"
        assert result.source == "dialer"

    asyncio.run(run())


def test_router_create_buyer_from_lead_404_rfc7807():
    async def run():
        try:
            await router_create_buyer_from_lead(_request(FakeDB()), "missing", _user())
            raise AssertionError("expected HTTPException")
        except HTTPException as e:
            assert e.status_code == 404
            assert e.detail["type"] == "https://dba-system.example.com/errors/not-found"
            assert e.detail["status"] == 404

    asyncio.run(run())


def test_router_create_buyer_from_lead_422_rfc7807():
    async def run():
        db = FakeDB()
        db.add_lead("lead-1", owner_name=None, owner_phone=None,
                    potential_contacts=None)
        try:
            await router_create_buyer_from_lead(_request(db), "lead-1", _user())
            raise AssertionError("expected HTTPException")
        except HTTPException as e:
            assert e.status_code == 422
            assert e.detail["type"] == "https://dba-system.example.com/errors/validation"
            assert "name" in e.detail["detail"]

    asyncio.run(run())


# ─────────────────────────────────────────────────────────────────────────────
# 5. CampaignListResponse buyer flag coercion
# ─────────────────────────────────────────────────────────────────────────────

def test_campaign_list_response_coerces_buyer_flag():
    resp = CampaignListResponse(id="l-1", name="Buyers", created_at="t", is_buyer_list=1)
    assert resp.is_buyer_list is True
    resp2 = CampaignListResponse(id="l-2", name="Sellers", created_at="t")
    assert resp2.is_buyer_list is False

def test_propwire_buyer_csv_import_creates_buyers_not_leads():
    """The Buyers-page import path: raw Propwire cash-buyers columns in,
    first-class buyer rows + buyer list out (never seller leads)."""

    async def run():
        db = FakeDB()
        svc = LeadService(db)
        req = BulkImportRequest(
            list_name="Propwire Cash Buyers",
            is_buyer_list=True,
            leads=[dict(BUYER_ROW)],
        )

        result = await svc.bulk_import(
            req.list_name,
            req.leads,
            organization_id="org-1",
            is_buyer_list=req.is_buyer_list,
        )

        assert result["imported_count"] == 3
        assert result["lead_ids"] == []
        assert db.leads == {}
        assert db.campaign_lists[result["list_id"]]["list_type"] == "BUYER"

        by_phone = {b["phone"]: b for b in db.buyers.values()}
        assert set(by_phone) == {"6153060659", "6156123878", "6152484949"}
        buyer = by_phone["6153060659"]
        assert buyer["full_name"] == "MOHAMMED NASER"
        assert buyer["email"] == "nora_mc1@hotmail.com"
        assert buyer["origin_lead_source"] == "Propwire Buyer"
        assert buyer["list_id"] == result["list_id"]
        # The shared email is kept on the first buyer only (in-batch dedupe).
        assert by_phone["6156123878"]["email"] is None
        # A newly imported buyer is a contact, NOT a qualified buyer.
        assert buyer.get("qualified_at") is None
        assert buyer.get("qualification_source") is None
        # Mailing location is preserved on the buyer, not inferred as a market.
        assert buyer["mailing_city"] == "Madison"
        assert buyer["mailing_state"] == "TN"
        assert db.buyer_markets == {}

    asyncio.run(run())


# ─────────────────────────────────────────────────────────────────────────────
# 6. Import hardening: batch dedupe, skipped counts, idempotency, error surfacing
# ─────────────────────────────────────────────────────────────────────────────

def test_bulk_import_buyer_batch_dedupes_and_reports_skipped():
    async def run():
        db = FakeDB()
        svc = LeadService(db)
        leads = [
            BulkLeadItem(
                address="1 A St, Nashville, TN 37201", owner_name="A",
                owner_phone="6155550001", owner_email="a@x.com",
            ),
            BulkLeadItem(
                address="2 B St, Nashville, TN 37201", owner_name="B",
                owner_phone="(615) 555-0001", owner_email="b@x.com",
            ),
            BulkLeadItem(
                address="3 C St, Nashville, TN 37201", owner_name="C",
                owner_phone=None, owner_email="c@x.com",
            ),
            BulkLeadItem(
                address="4 D St, Nashville, TN 37201", owner_name="D",
                owner_phone="6155550004", owner_email="a@x.com",
            ),
        ]

        result = await svc.bulk_import(
            "Batch Buyers", leads, organization_id="org-1", is_buyer_list=True
        )

        assert result["imported_count"] == 2
        assert result["skipped_count"] == 2
        by_name = {b["full_name"]: b for b in db.buyers.values()}
        assert set(by_name) == {"A", "D"}
        assert by_name["A"]["email"] == "a@x.com"
        # In-batch duplicate email: row is kept, email dropped so UNIQUE holds.
        assert by_name["D"]["email"] is None

    asyncio.run(run())


def test_bulk_import_buyer_skips_existing_phone_and_clears_existing_email():
    async def run():
        db = FakeDB()
        db.add_buyer(
            "existing", email="taken@x.com", phone="6155551111", org_id="org-1"
        )
        svc = LeadService(db)
        leads = [
            BulkLeadItem(
                address="1 A St, Nashville, TN 37201", owner_name="A",
                owner_phone="6155551111", owner_email="new@x.com",
            ),
            BulkLeadItem(
                address="2 B St, Nashville, TN 37201", owner_name="B",
                owner_phone="6155552222", owner_email="TAKEN@x.com",
            ),
        ]

        result = await svc.bulk_import(
            "Batch Buyers", leads, organization_id="org-1", is_buyer_list=True
        )

        assert result["imported_count"] == 1
        assert result["skipped_count"] == 1
        imported = [b for b in db.buyers.values() if b["source"] == "import"]
        assert len(imported) == 1
        assert imported[0]["full_name"] == "B"
        assert imported[0]["email"] is None

    asyncio.run(run())


def test_bulk_import_idempotent_with_request_id_and_status_lookup():
    async def run():
        db = FakeDB()
        svc = LeadService(db)
        leads = [
            BulkLeadItem(
                address="1 A St, Nashville, TN 37201", owner_name="A",
                owner_phone="6155550001",
            )
        ]

        first = await svc.bulk_import(
            "Buyers", leads, organization_id="org-1",
            is_buyer_list=True, request_id="req-123",
        )
        assert first["request_id"] == "req-123"
        assert db.campaign_lists[first["list_id"]]["import_request_id"] == "req-123"

        second = await svc.bulk_import(
            "Buyers", leads, organization_id="org-1",
            is_buyer_list=True, request_id="req-123",
        )
        assert second["list_id"] == first["list_id"]
        assert second["imported_count"] == first["imported_count"] == 1
        assert len(db.campaign_lists) == 1
        assert len(db.buyers) == 1

        status = await svc.get_import_status("req-123", organization_id="org-1")
        assert status["status"] == "completed"
        assert status["list_id"] == first["list_id"]
        assert status["imported_count"] == 1
        assert status["is_buyer_list"] is True

        assert await svc.get_import_status("req-missing", organization_id="org-1") == {
            "status": "pending"
        }
        # Org isolation: another org cannot observe this import.
        assert await svc.get_import_status("req-123", organization_id="org-2") == {
            "status": "pending"
        }

    asyncio.run(run())


def test_bulk_import_lead_request_id_is_idempotent():
    async def run():
        db = FakeDB()
        svc = LeadService(db)
        leads = [BulkLeadItem(address="1 A St, Nashville, TN 37201", owner_name="A")]

        first = await svc.bulk_import(
            "Leads", leads, organization_id="org-1", request_id="req-leads"
        )
        assert first["imported_count"] == 1
        assert db.campaign_lists[first["list_id"]]["import_request_id"] == "req-leads"

        second = await svc.bulk_import(
            "Leads", leads, organization_id="org-1", request_id="req-leads"
        )
        assert second["list_id"] == first["list_id"]
        assert second["lead_ids"] == first["lead_ids"]
        assert len(db.campaign_lists) == 1

        status = await svc.get_import_status("req-leads", organization_id="org-1")
        assert status["status"] == "completed"
        assert status["is_buyer_list"] is False
        assert status["imported_count"] == 1

    asyncio.run(run())


def test_router_bulk_import_failure_is_rfc7807_500_without_leaking():
    async def run():
        from leads.router import bulk_import_leads

        class BoomDB(FakeDB):
            def acquire(self):
                raise RuntimeError("pg: relation secret_detail does not exist")

        data = BulkImportRequest(
            list_name="L",
            leads=[{"address": "1 A St, Nashville, TN 37201"}],
        )
        try:
            await bulk_import_leads(_request(BoomDB()), data, _user())
            raise AssertionError("expected HTTPException")
        except HTTPException as e:
            assert e.status_code == 500
            assert e.detail["type"] == "https://dba-system.example.com/errors/internal"
            assert e.detail["status"] == 500
            assert "secret_detail" not in e.detail["detail"]

    asyncio.run(run())


def test_router_bulk_import_status_completed_and_pending():
    async def run():
        from leads.router import bulk_import_status

        db = FakeDB()
        svc = LeadService(db)
        leads = [
            BulkLeadItem(
                address="1 A St, Nashville, TN 37201", owner_name="A",
                owner_phone="6155550001",
            )
        ]
        result = await svc.bulk_import(
            "Buyers", leads, organization_id="org-1",
            is_buyer_list=True, request_id="req-status",
        )

        completed = await bulk_import_status(
            _request(db), request_id="req-status", current_user=_user()
        )
        assert completed.status == "completed"
        assert completed.list_id == result["list_id"]
        assert completed.imported_count == 1
        assert completed.is_buyer_list is True

        pending = await bulk_import_status(
            _request(db), request_id="req-other", current_user=_user()
        )
        assert pending.status == "pending"
        assert pending.list_id is None

    asyncio.run(run())

# ─────────────────────────────────────────────────────────────────────────────
# 7. Structured vendor buyer intelligence (migration 078 / Task 0.3)
# ─────────────────────────────────────────────────────────────────────────────

def _propwire_row(**overrides):
    row = dict(BUYER_ROW)
    row.update({
        "Total Transactions #": "12",
        "Properties Owned": "8",
        "Avg Sale $": "165000",
    })
    row.update(overrides)
    return row


def test_buyer_csv_adapter_preserves_structured_intelligence():
    req = BulkImportRequest(
        list_name="Propwire Buyers", is_buyer_list=True, leads=[_propwire_row()]
    )

    assert len(req.leads) == 3
    assert {lead.owner_phone for lead in req.leads} == {
        "6153060659", "6156123878", "6152484949",
    }
    lead = next(lead for lead in req.leads if lead.owner_phone == "6153060659")
    intel = lead.intelligence
    assert intel is not None
    assert intel.provider == "propwire"
    assert intel.source_buyer_type == "Flipper"
    assert intel.total_transactions == 12
    assert intel.properties_owned == 8
    # dollars on input -> integer cents in the canonical model
    assert int(round(intel.avg_sale_price)) == 16500000
    assert intel.county == "DAVIDSON"
    assert intel.source_profile_url == "https://propwire.com/cash-buyers/abc123"
    assert intel.last_transaction_date == "2026-02-12"
    assert intel.contact_name == "Fayzeh Mahmoud"

    metadata = intel.source_metadata or {}
    slots = metadata.get("phone_slots") or []
    assert [s["slot"] for s in slots] == [1, 2, 3]
    assert slots[0]["dialable"] is True and slots[0]["phone_type"] == "Mobile"
    assert slots[1]["dnc"] is True and slots[1]["dialable"] is False
    assert slots[2]["dnc"] is True and slots[2]["dialable"] is False


def test_buyer_csv_adapter_missing_intelligence_stays_unknown_not_zero():
    row = _propwire_row(**{
        "Total Transactions #": "",
        "Properties Owned": "",
        "Avg Sale $": "",
        "County": "",
        "Profile URL": "",
    })
    req = BulkImportRequest(list_name="Buyers", is_buyer_list=True, leads=[row])

    intel = req.leads[0].intelligence
    assert intel is not None
    assert intel.total_transactions is None
    assert intel.properties_owned is None
    assert intel.avg_sale_price is None
    assert intel.county is None
    assert intel.source_profile_url is None


def test_propwire_buyer_import_persists_structured_intelligence():
    from buyers.schemas import BuyerResponse

    async def run():
        db = FakeDB()
        svc = LeadService(db)
        req = BulkImportRequest(
            list_name="Propwire Buyers", is_buyer_list=True, leads=[_propwire_row()]
        )

        result = await svc.bulk_import(
            req.list_name, req.leads,
            organization_id="org-1", is_buyer_list=True,
        )

        assert result["imported_count"] == 3
        assert result["created_count"] == 3
        assert result["enriched_count"] == 0
        assert result["duplicate_count"] == 0
        buyers = list(db.buyers.values())
        assert len(buyers) == 3
        buyer = next(b for b in buyers if b["phone"] == "6153060659")
        # Vendor classification must NOT leak into verified buyer_type.
        assert buyer["buyer_type"] == "buyer"
        assert buyer["origin_lead_source"] == "Propwire Buyer"

        intel_rows = list(db.buyer_intelligence.values())
        assert len(intel_rows) == 3
        assert {row["buyer_id"] for row in intel_rows} == {b["id"] for b in buyers}
        intel = next(row for row in intel_rows if row["buyer_id"] == buyer["id"])
        assert intel["provider"] == "propwire"
        assert intel["source_buyer_type"] == "Flipper"
        assert intel["total_transactions"] == 12
        assert intel["properties_owned"] == 8
        assert intel["avg_sale_price_cents"] == 16500000
        assert intel["county"] == "DAVIDSON"
        assert intel["source_profile_url"] == "https://propwire.com/cash-buyers/abc123"
        assert intel["first_imported_at"] and intel["last_imported_at"]
        metadata = json.loads(intel["source_metadata"])
        assert len(metadata["phone_slots"]) == 3

        # Reopening the buyer profile returns the preserved values in dollars.
        buyer_record = await BuyerService(db).get_buyer_by_id(
            buyer["id"], organization_id="org-1"
        )
        response = BuyerResponse(**buyer_record)
        assert len(response.intelligence) == 1
        wire = response.intelligence[0]
        assert wire.total_transactions == 12
        assert wire.properties_owned == 8
        assert wire.avg_sale_price == 165000.0
        assert wire.source_buyer_type == "Flipper"
        assert wire.county == "DAVIDSON"

    asyncio.run(run())


def test_propwire_buyer_import_supports_avg_sale_price_above_int32_cents():
    """Institutional $46M avg sale = 4,600,000,000 cents (beyond int32)."""
    from buyers.schemas import BuyerResponse

    async def run():
        db = FakeDB()
        svc = LeadService(db)
        req = BulkImportRequest(
            list_name="Tuscaloosa AL",
            is_buyer_list=True,
            leads=[_propwire_row(**{
                "Buyer First Name": "EMRES III LOFTS LLC",
                "Buyer Last Name": "",
                "Avg Sale $": "46000000",
                "Total Transactions #": "1",
                "Properties Owned": "1",
            })],
        )

        assert int(round(req.leads[0].intelligence.avg_sale_price)) == 4600000000

        result = await svc.bulk_import(
            req.list_name, req.leads,
            organization_id="org-1", is_buyer_list=True,
        )

        assert result["created_count"] == 3
        intel_rows = list(db.buyer_intelligence.values())
        assert len(intel_rows) == 3
        assert all(row["avg_sale_price_cents"] == 4600000000 for row in intel_rows)
        buyer = list(db.buyers.values())[0]
        buyer_record = await BuyerService(db).get_buyer_by_id(
            buyer["id"], organization_id="org-1"
        )
        response = BuyerResponse(**buyer_record)
        assert response.intelligence[0].avg_sale_price == 46000000.0

    asyncio.run(run())


def test_propwire_reimport_skips_duplicate_then_enriches_confident_match():
    async def run():
        db = FakeDB()
        svc = LeadService(db)
        first_req = BulkImportRequest(
            list_name="Propwire Buyers", is_buyer_list=True, leads=[_propwire_row()]
        )
        first = await svc.bulk_import(
            first_req.list_name, first_req.leads,
            organization_id="org-1", is_buyer_list=True,
        )
        assert first["created_count"] == 3
        buyers = list(db.buyers.values())
        assert len(buyers) == 3
        intels = list(db.buyer_intelligence.values())
        assert len(intels) == 3
        assert all(intel["import_count"] == 1 for intel in intels)
        first_imported_at = intels[0]["first_imported_at"]

        # Exact repeat -> no new contact, no intelligence change -> duplicate.
        second_req = BulkImportRequest(
            list_name="Propwire Buyers Copy", is_buyer_list=True, leads=[_propwire_row()]
        )
        second = await svc.bulk_import(
            second_req.list_name, second_req.leads,
            organization_id="org-1", is_buyer_list=True,
        )
        assert second["imported_count"] == 0
        assert second["created_count"] == 0
        assert second["enriched_count"] == 0
        assert second["duplicate_count"] == 3
        assert len(db.buyers) == 3
        assert all(
            intel["total_transactions"] == 12
            for intel in db.buyer_intelligence.values()
        )

        # Updated vendor counts on the same phones -> enrich existing buyers in place.
        third_req = BulkImportRequest(
            list_name="Propwire Buyers Updated",
            is_buyer_list=True,
            leads=[_propwire_row(**{
                "Total Transactions #": "15",
                "Properties Owned": "",
                "Avg Sale $": "",
            })],
        )
        third = await svc.bulk_import(
            third_req.list_name, third_req.leads,
            organization_id="org-1", is_buyer_list=True,
        )
        assert third["created_count"] == 0
        assert third["enriched_count"] == 3
        assert third["duplicate_count"] == 0
        assert len(db.buyers) == 3
        for enriched in db.buyer_intelligence.values():
            assert enriched["buyer_id"] in {b["id"] for b in buyers}
            assert enriched["total_transactions"] == 15
            # Blank incoming cells never wipe previously stored vendor values.
            assert enriched["properties_owned"] == 8
            assert enriched["avg_sale_price_cents"] == 16500000
            assert enriched["import_count"] == 2
            assert enriched["first_imported_at"] == first_imported_at

    asyncio.run(run())


def test_propwire_reimport_enriches_existing_manual_buyer_without_overwriting():
    async def run():
        db = FakeDB()
        db.add_buyer(
            "manual-1", email="manual@x.com", phone="(615) 306-0659",
            full_name="Manually Verified Name", buyer_type="developer",
            notes="Call only after 5pm", source="manual", org_id="org-1",
        )
        svc = LeadService(db)
        req = BulkImportRequest(
            list_name="Propwire Buyers",
            is_buyer_list=True,
            leads=[_propwire_row(**{
                "Phone 2": "", "Phone 3": "",
                "Do Not 2 Call": "", "Do Not 3 Call": "",
            })],
        )

        result = await svc.bulk_import(
            req.list_name, req.leads,
            organization_id="org-1", is_buyer_list=True,
        )

        assert result["created_count"] == 0
        assert result["enriched_count"] == 1
        assert result["duplicate_count"] == 0
        assert list(db.buyers) == ["manual-1"]
        buyer = db.buyers["manual-1"]
        assert buyer["full_name"] == "Manually Verified Name"
        assert buyer["buyer_type"] == "developer"
        assert buyer["notes"] == "Call only after 5pm"
        assert buyer["email"] == "manual@x.com"
        intel_rows = list(db.buyer_intelligence.values())
        assert len(intel_rows) == 1
        assert intel_rows[0]["buyer_id"] == "manual-1"
        assert intel_rows[0]["total_transactions"] == 12

    asyncio.run(run())


def test_propwire_multi_phone_csv_keeps_contact_handling_and_attribution():
    async def run():
        db = FakeDB()
        svc = LeadService(db)
        row = _propwire_row(**{
            "Do Not 2 Call": "",
            "Do Not 3 Call": "",
        })
        req = BulkImportRequest(
            list_name="Propwire Buyers", is_buyer_list=True, leads=[row]
        )
        assert {lead.owner_phone for lead in req.leads} == {
            "6153060659", "6156123878", "6152484949",
        }
        assert all(lead.lead_source == "Propwire Buyer" for lead in req.leads)
        assert all(lead.intelligence is not None for lead in req.leads)

        result = await svc.bulk_import(
            req.list_name, req.leads,
            organization_id="org-1", is_buyer_list=True,
        )
        assert result["created_count"] == 3
        assert result["enriched_count"] == 0
        assert len(db.buyers) == 3
        assert all(b["origin_lead_source"] == "Propwire Buyer" for b in db.buyers.values())
        # Each created contact carries the vendor observation; the full CSV
        # phone-slot context (including DNC slots) is attributed on each.
        assert len(db.buyer_intelligence) == 3
        for intel in db.buyer_intelligence.values():
            assert intel["provider"] == "propwire"
            assert intel["total_transactions"] == 12
            metadata = json.loads(intel["source_metadata"])
            assert len(metadata["phone_slots"]) == 3

    asyncio.run(run())


def test_legacy_buyer_csv_without_propwire_columns_imports_unchanged():
    async def run():
        db = FakeDB()
        svc = LeadService(db)
        req = BulkImportRequest(
            list_name="Legacy Buyers",
            is_buyer_list=True,
            leads=[{
                "Buyer First Name": "LEGACY",
                "Buyer Last Name": "BUYER",
                "Mailing Address": "1 Main St",
                "City": "Nashville",
                "State": "TN",
                "Zip": "37201",
                "Phone 1": "6155550100",
                "Email": "legacy@x.com",
            }],
        )
        result = await svc.bulk_import(
            req.list_name, req.leads,
            organization_id="org-1", is_buyer_list=True,
        )
        assert result["created_count"] == 1
        assert len(db.buyers) == 1
        assert db.buyer_intelligence == {}

    asyncio.run(run())


def test_seller_import_unaffected_and_reports_new_counts():
    async def run():
        db = FakeDB()
        svc = LeadService(db)
        leads = [BulkLeadItem(
            address="1 Main St, Nashville, TN 37201",
            owner_name="Seller", owner_phone="6155559999",
            lead_source="Propwire",
        )]
        result = await svc.bulk_import(
            "Sellers", leads, organization_id="org-1", is_buyer_list=False
        )
        assert result["imported_count"] == 1
        assert result["created_count"] == 1
        assert result["enriched_count"] == 0
        assert result["duplicate_count"] == 0
        assert result["invalid_count"] == 0
        assert len(db.leads) == 1
        assert db.buyers == {}
        assert db.buyer_intelligence == {}

    asyncio.run(run())


# -----------------------------------------------------------------------------
# Task 0.4: mailing address vs investment markets
# -----------------------------------------------------------------------------

def test_out_of_state_buyer_imported_into_nashville_campaign_is_not_california_investor():
    async def run():
        db = FakeDB()
        svc = LeadService(db)
        row = _propwire_row(**{
            "Buyer First Name": "LOSANGELES",
            "Mailing Address": "1 Sunset Blvd",
            "City": "LOS ANGELES",
            "State": "CA",
            "Zip": "90028",
            "Phone 1": "2135550100",
            "Phone 2": "", "Phone 3": "",
            "Do Not 2 Call": "", "Do Not 3 Call": "",
            "Email": "la.buyer@example.com",
        })
        req = BulkImportRequest(
            list_name="Nashville Investment Campaign",
            is_buyer_list=True,
            leads=[row],
            investment_markets=[{"city": "Nashville", "state": "TN"}],
        )
        result = await svc.bulk_import(
            req.list_name, req.leads,
            organization_id="org-1",
            is_buyer_list=True,
            investment_markets=[m.model_dump() for m in req.investment_markets],
        )

        assert result["created_count"] == 1
        buyer = list(db.buyers.values())[0]
        assert buyer["mailing_city"] == "Los Angeles"
        assert buyer["mailing_state"] == "CA"
        assert buyer["mailing_zip"] == "90028"
        markets = list(db.buyer_markets.values())
        assert len(markets) == 1
        assert markets[0]["city"] == "Nashville"
        assert markets[0]["state"] == "TN"
        assert markets[0]["provenance"] == "campaign_import"
        assert markets[0]["campaign_list_id"] == result["list_id"]
        campaign_markets = list(db.campaign_list_markets.values())
        assert len(campaign_markets) == 1
        assert campaign_markets[0]["campaign_list_id"] == result["list_id"]
        assert campaign_markets[0]["state"] == "TN"

    asyncio.run(run())


def test_campaign_import_supports_multiple_investment_markets():
    async def run():
        db = FakeDB()
        svc = LeadService(db)
        row = _propwire_row(**{
            "Buyer First Name": "MULTI",
            "Mailing Address": "9 Beach Rd",
            "City": "MIAMI",
            "State": "FL",
            "Zip": "33101",
            "Phone 1": "3055550111",
            "Phone 2": "", "Phone 3": "",
            "Do Not 2 Call": "", "Do Not 3 Call": "",
            "Email": "multi@example.com",
        })
        req = BulkImportRequest(
            list_name="Southeast Campaign",
            is_buyer_list=True,
            leads=[row],
            investment_markets=[
                {"state": "TN"},
                {"city": "Huntsville", "state": "AL"},
                {"city": "Macon", "state": "GA"},
            ],
        )
        result = await svc.bulk_import(
            req.list_name, req.leads,
            organization_id="org-1",
            is_buyer_list=True,
            investment_markets=[m.model_dump() for m in req.investment_markets],
        )
        assert result["created_count"] == 1
        markets = sorted(
            (m["state"], m["city"], m["provenance"]) for m in db.buyer_markets.values()
        )
        assert markets == [
            ("AL", "Huntsville", "campaign_import"),
            ("GA", "Macon", "campaign_import"),
            ("TN", None, "campaign_import"),
        ]
        assert len(db.campaign_list_markets) == 3

    asyncio.run(run())


def test_buyer_import_malformed_and_missing_location_stays_unclassified():
    async def run():
        db = FakeDB()
        svc = LeadService(db)
        req = BulkImportRequest(
            list_name="No Location Buyers",
            is_buyer_list=True,
            leads=[
                {
                    "owner_name": "Missing Location",
                    "owner_phone": "6155550301",
                    "address": "",
                },
                {
                    "owner_name": "Malformed Address",
                    "owner_phone": "6155550302",
                    "address": "not a real address",
                },
                {
                    "owner_name": "Bad State",
                    "owner_phone": "6155550303",
                    "address": "5 Main St",
                    "mailing_city": "Nowhere",
                    "mailing_state": "ZZZ",
                },
            ],
        )
        result = await svc.bulk_import(
            req.list_name, req.leads,
            organization_id="org-1", is_buyer_list=True,
        )
        assert result["created_count"] == 3
        assert db.buyer_markets == {}
        by_name = {b["full_name"]: b for b in db.buyers.values()}
        assert by_name["Missing Location"]["mailing_city"] is None
        assert by_name["Missing Location"]["mailing_state"] is None
        assert by_name["Malformed Address"]["mailing_address"] == "not a real address"
        assert by_name["Malformed Address"]["mailing_state"] is None
        assert by_name["Bad State"]["mailing_state"] is None

    asyncio.run(run())


def test_property_transaction_location_is_observed_activity_not_a_market():
    async def run():
        db = FakeDB()
        svc = LeadService(db)
        req = BulkImportRequest(
            list_name="Observed Location Buyers",
            is_buyer_list=True,
            leads=[{
                "owner_name": "Out of State Investor",
                "owner_phone": "6155550401",
                "email": "investor@example.com",
                "mailing_address": "1 Sunset Blvd, Los Angeles, CA 90028",
                "property_address": "55 Music Row",
                "property_city": "Nashville",
                "property_state": "TN",
                "property_zip": "37203",
            }],
        )
        result = await svc.bulk_import(
            req.list_name, req.leads,
            organization_id="org-1", is_buyer_list=True,
        )
        assert result["created_count"] == 1
        buyer = list(db.buyers.values())[0]
        assert buyer["mailing_city"] == "Los Angeles"
        assert buyer["mailing_state"] == "CA"
        # Observed transaction evidence lives in its own table and is not
        # promoted to a contactable buyer_markets row.
        assert db.buyer_markets == {}
        observations = list(db.buyer_market_observations.values())
        assert len(observations) == 1
        assert observations[0]["city"] == "Nashville"
        assert observations[0]["state"] == "TN"
        assert observations[0]["provenance"] == "historical_transaction"
        assert observations[0]["address"] == "55 Music Row"

    asyncio.run(run())


def test_buyer_import_includes_dnc_phones_and_only_skips_phoneless_rows():
    async def run():
        db = FakeDB()
        svc = LeadService(db)
        base = {
            "Buyer Last Name": "",
            "Mailing Address": "15 Buyer Way",
            "City": "Macon",
            "State": "GA",
            "Zip": "31201",
            "Litigator": "",
        }
        rows = [
            {
                **base,
                "Buyer First Name": "DNC ONLY LLC",
                "Phone 1": "4785550001", "Do Not 1 Call": "dnc",
                "Phone 2": "4785550002", "Do Not 2 Call": "dnc",
            },
            {
                **base,
                "Buyer First Name": "MIXED DNC LLC",
                "Phone 1": "4785550003", "Do Not 1 Call": "",
                "Phone 2": "4785550004", "Do Not 2 Call": "dnc",
            },
            {
                **base,
                "Buyer First Name": "NO PHONE LLC",
            },
            {
                **base,
                "Buyer First Name": "LITIGATOR LLC",
                "Litigator": "tcpa",
                "Phone 1": "4785550005", "Do Not 1 Call": "",
            },
        ]
        req = BulkImportRequest(list_name="Macon GA", is_buyer_list=True, leads=rows)

        result = await svc.bulk_import(
            req.list_name, req.leads,
            organization_id="org-1", is_buyer_list=True,
        )

        assert result["created_count"] == 4
        assert result["invalid_count"] == 2
        assert result["duplicate_count"] == 0
        assert {b["phone"] for b in db.buyers.values()} == {
            "4785550001", "4785550002", "4785550003", "4785550004",
        }
        assert all(b["list_id"] == result["list_id"] for b in db.buyers.values())
        # Vendor DNC flags remain recorded in the intelligence metadata even
        # though the numbers are imported as contacts.
        assert len(db.buyer_intelligence) == 4
        for intel in db.buyer_intelligence.values():
            metadata = json.loads(intel["source_metadata"])
            assert any(slot["dnc"] for slot in metadata["phone_slots"])

    asyncio.run(run())


def test_reimport_preserves_manual_market_and_adds_campaign_market():
    async def run():
        db = FakeDB()
        db.add_buyer(
            "existing-1",
            email="existing@example.com",
            full_name="Existing Buyer",
            phone="6153060659",
        )
        db.buyer_markets["m-manual"] = {
            "id": "m-manual", "buyer_id": "existing-1",
            "city": "Los Angeles", "state": "CA",
            "created_at": _now(),
            "provenance": "manual_confirmation",
            "campaign_list_id": None,
        }
        svc = LeadService(db)
        row = _propwire_row(**{
            "Phone 2": "", "Phone 3": "",
            "Do Not 2 Call": "", "Do Not 3 Call": "",
        })
        req = BulkImportRequest(
            list_name="Nashville Campaign",
            is_buyer_list=True,
            leads=[row],
            investment_markets=[{"city": "Nashville", "state": "TN"}],
        )
        result = await svc.bulk_import(
            req.list_name, req.leads,
            organization_id="org-1", is_buyer_list=True,
            investment_markets=[m.model_dump() for m in req.investment_markets],
        )
        assert result["created_count"] == 0
        assert result["enriched_count"] == 1
        manual = db.buyer_markets.get("m-manual")
        assert manual is not None
        assert manual["provenance"] == "manual_confirmation"
        assert manual["city"] == "Los Angeles"
        campaign_rows = [
            m for m in db.buyer_markets.values()
            if m.get("provenance") == "campaign_import"
        ]
        assert len(campaign_rows) == 1
        assert campaign_rows[0]["city"] == "Nashville"
        assert campaign_rows[0]["state"] == "TN"

        # Replaying the same campaign import is idempotent for markets.
        again = await svc.bulk_import(
            "Nashville Campaign 2", req.leads,
            organization_id="org-1", is_buyer_list=True,
            investment_markets=[{"city": "Nashville", "state": "TN"}],
        )
        assert again["duplicate_count"] == 1
        assert len([
            m for m in db.buyer_markets.values()
            if m.get("provenance") == "campaign_import"
        ]) == 1

    asyncio.run(run())
