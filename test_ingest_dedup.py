"""
Regression tests for Zillow agent conflict resolution in POST /api/webhook/ingest.

Guarantees the same scraped agent is never duplicated in the agents table:
every scraped listing links to ONE agent record, so all of an agent's
listings appear together in agent details and the agent power dialer.

Exercises the real ingest_lead route handler with a mocked asyncpg connection:
  1. First scrape of an agent -> creates agent, links lead
  2. Second scrape (same deterministic email) -> links to existing agent
  3. Legacy zpid-suffixed email, same phone -> phone match links to existing
  4. No usable phone -> scraped-name match links to existing
  5. Re-scrape of a trashed agent -> restores + links (no UNIQUE email crash)

Run: pytest backend/test_ingest_dedup.py   (or: python test_ingest_dedup.py)
"""
import asyncio
import os
import sys
from types import SimpleNamespace

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from dotenv import load_dotenv
load_dotenv()
os.environ.setdefault("TWILIO_ACCOUNT_SID", "ACdummy")
os.environ.setdefault("TWILIO_AUTH_TOKEN", "dummy")

from leads.router import ingest_lead
from leads.schemas import WebhookIngestRequest
from leads.service import LeadService


def digits10(phone):
    d = "".join(c for c in (phone or "") if c.isdigit())
    return d[-10:] if len(d) >= 10 else None


class MockDB:
    """Minimal asyncpg stand-in backed by in-memory tables."""

    def __init__(self):
        self.agents = {}          # id -> row dict
        self.leads = {}           # id -> row dict
        self.campaign_lists = {}  # id -> row dict
        self.inserted_agent_ids = []

    async def fetchrow(self, query, *params):
        include_deleted = "deleted_at IS NULL" not in query
        if "FROM agents WHERE email = $1" in query:
            email = params[0]
            for row in self.agents.values():
                if (row.get("email") == email
                        and (include_deleted or row["deleted_at"] is None)):
                    return row
            return None
        if "phone_key = $1" in query and "FROM agents" in query:
            key = params[0]
            exclude_broker = "COALESCE(phone_type, '') <> 'broker'" in query
            for row in sorted(self.agents.values(), key=lambda r: r["created_at"]):
                if row["deleted_at"] is not None and not include_deleted:
                    continue
                if exclude_broker and (row.get("phone_type") or "") == "broker":
                    continue
                if digits10(row["phone"]) == key:
                    return row
            return None
        if "license_number = $1" in query and "FROM agents" in query:
            lic = params[0]
            for row in sorted(self.agents.values(), key=lambda r: r["created_at"]):
                if row["deleted_at"] is not None and not include_deleted:
                    continue
                if (row.get("license_number") or "") == lic:
                    return row
            return None
        if "lower(btrim(full_name)) = $1" in query:
            name = params[0]
            brokerage = params[1] if "LIKE '%' || $2 || '%'" in query else None
            for row in sorted(self.agents.values(), key=lambda r: r["created_at"]):
                if row["deleted_at"] is not None and not include_deleted:
                    continue
                if not (row.get("is_scraped") == 1
                        or (row.get("email") or "").endswith("@scraped.com")):
                    continue
                if row["full_name"].strip().lower() != name:
                    continue
                if brokerage is not None and brokerage not in (row.get("brokerage") or "").lower():
                    continue
                return row
            return None
        if "FROM agents WHERE id = $1" in query:
            row = self.agents.get(params[0])
            if row and row["deleted_at"] is None:
                return row
            return None
        # ingest-key idempotent lead insert (ON CONFLICT ... DO NOTHING)
        if "INSERT INTO leads" in query and "ingest_key" in query:
            ingest_key = params[-1]
            organization_id = params[-2]
            for row in self.leads.values():
                if (row.get("ingest_key") == ingest_key
                        and row.get("organization_id") == organization_id):
                    return None  # conflict -> no row returned
            self.leads[params[0]] = {
                "id": params[0], "agent_id": params[8],
                "address": params[2], "source_url": params[1],
                "lead_source": params[7], "kanban_stage": params[17],
                "organization_id": organization_id,
                "ingest_key": ingest_key,
            }
            return {"id": params[0]}
        if "FROM leads WHERE organization_id = $1 AND ingest_key = $2" in query:
            organization_id, ingest_key = params[0], params[1]
            for row in self.leads.values():
                if (row.get("ingest_key") == ingest_key
                        and row.get("organization_id") == organization_id):
                    return {
                        "id": row["id"],
                        "kanban_stage": row.get("kanban_stage"),
                        "lead_source": row.get("lead_source"),
                        "agent_id": row.get("agent_id"),
                    }
            return None
        # advisory-locked AGENT campaign-list lookup (live + revive-by-name)
        if "FROM campaign_lists" in query and "name = $1" in query:
            for row in self.campaign_lists.values():
                if row["name"] != params[0]:
                    continue
                if "deleted_at IS NOT NULL" in query:
                    if not row.get("deleted_at"):
                        continue
                    if "auto_prune = 1" in query and row.get("auto_prune") != 1:
                        continue
                elif row.get("deleted_at"):
                    continue
                return {"id": row["id"], "auto_prune": row.get("auto_prune")}
            return None
        raise AssertionError(f"Unexpected fetchrow: {query}")

    async def fetchval(self, query, *params):
        if "FROM campaign_lists WHERE name = $1" in query:
            for row in self.campaign_lists.values():
                if row["name"] == params[0]:
                    return row["id"]
            return None
        raise AssertionError(f"Unexpected fetchval: {query}")

    async def execute(self, query, *params):
        if "INSERT INTO lead_stage_history" in query:
            return "INSERT 0 1"
        if "pg_advisory_xact_lock" in query:
            return "SELECT 1"
        if query.strip().startswith("INSERT INTO agents"):
            row = {
                "id": params[0], "full_name": params[1], "phone": params[2],
                "email": params[3], "state_licensed": params[4],
                "license_number": params[5], "connection_status": params[6],
                "last_contacted_at": params[7], "created_at": params[8],
                "updated_at": params[9], "list_id": params[10],
                "source": params[13],
                "phone_key": digits10(params[2]),
                "phone_type": params[16],
                "brokerage": params[17],
                "email_status": params[18],
                "is_scraped": params[19],
                "deleted_at": None,
            }
            # Emulate UNIQUE(email) across ALL rows incl. soft-deleted; NULLs
            # are distinct in Postgres and must not collide.
            if row["email"] is not None:
                for existing in self.agents.values():
                    if existing.get("email") == row["email"]:
                        raise Exception("duplicate key value violates unique constraint (email)")
            self.agents[row["id"]] = row
            self.inserted_agent_ids.append(row["id"])
            return "INSERT 0 1"
        if query.strip().startswith("INSERT INTO campaign_lists"):
            self.campaign_lists[params[0]] = {
                "id": params[0], "name": params[1], "created_at": params[2],
                "auto_prune": 1, "deleted_at": None,
            }
            return "INSERT 0 1"
        if query.strip().startswith("INSERT INTO leads"):
            self.leads[params[0]] = {"id": params[0], "agent_id": params[8]}
            return "INSERT 0 1"
        if "UPDATE agents SET deleted_at = NULL" in query:
            self.agents[params[1]]["deleted_at"] = None
            return "UPDATE 1"
        if query.strip().startswith("UPDATE agents") and "WHERE id =" in query:
            import re
            id_match = re.search(r"WHERE id = \$(\d+)", query)
            set_part = query.split("WHERE", 1)[0]
            agent_id = params[int(id_match.group(1)) - 1]
            row = self.agents[agent_id]
            for field, idx in re.findall(r"(\w+)\s*=\s*\$(\d+)", set_part):
                row[field] = params[int(idx) - 1]
            if "phone" in row:
                row["phone_key"] = digits10(row["phone"])
            return "UPDATE 1"
        # A live market list found by name is adopted into the prune lifecycle.
        if "UPDATE campaign_lists" in query and "SET auto_prune = 1" in query:
            if params[0] in self.campaign_lists:
                self.campaign_lists[params[0]]["auto_prune"] = 1
            return "UPDATE 1"
        # Restore revives the agent's auto-pruned market list (AgentService
        # ._revive_list_for_restored_agents) so the agent is not stranded; the
        # ingest helper also revives one auto-pruned market list by id.
        if "UPDATE campaign_lists" in query and "SET deleted_at = NULL" in query:
            target = params[0]
            if isinstance(target, (list, tuple)):
                for aid in target:
                    agent_row = self.agents.get(aid)
                    if agent_row and agent_row.get("list_id") in self.campaign_lists:
                        self.campaign_lists[agent_row["list_id"]]["deleted_at"] = None
            elif target in self.campaign_lists:
                self.campaign_lists[target]["deleted_at"] = None
            return "UPDATE 1"
        raise AssertionError(f"Unexpected execute: {query}")


def make_request(db):
    return SimpleNamespace(
        app=SimpleNamespace(state=SimpleNamespace(db=db)),
        url=SimpleNamespace(path="/api/webhook/ingest"),
    )


INGEST_IDENTITY = {
    "operator_id": "op-test",
    "username": "tester",
    "role": "employee",
    "organization_id": "org-test",
    "agent_dialer_access": True,
    "prospect_dialer_access": False,
}


def payload(address, name, email, phone):
    return WebhookIngestRequest(
        source_url="https://www.zillow.com/homedetails/x",
        address=address,
        listed_price=250000.0,
        kanban_stage="Agent Listing",
        agent_name=name,
        agent_email=email,
        agent_phone=phone,
    )


def make_agent_row(agent_id, name, email, phone, deleted_at=None, created_at="2020-01-01",
                   is_scraped=None, license_number=None, brokerage=None, phone_type=None,
                   email_status="unverified"):
    return {
        "id": agent_id, "full_name": name, "phone": phone, "email": email,
        "email_status": email_status,
        "state_licensed": 0, "license_number": license_number, "connection_status": "Cold",
        "last_contacted_at": None, "created_at": created_at, "updated_at": created_at,
        "list_id": None, "deleted_at": deleted_at,
        # Legacy rows with placeholder emails are scraped by definition unless
        # the test says otherwise.
        "is_scraped": (1 if is_scraped is None and (email or "").endswith("@scraped.com")
                       else int(bool(is_scraped))),
        "phone_key": digits10(phone), "phone_type": phone_type, "brokerage": brokerage,
    }


async def _first_scrape_creates_agent_and_links_lead():
    db = MockDB()
    r = await ingest_lead(make_request(db), identity=INGEST_IDENTITY, data=payload(
        "123 Main St, Saint Louis, MO 63111", "Jane Agent",
        "jane.agent.3145551234@scraped.com", "314-555-1234"))
    assert len(db.inserted_agent_ids) == 1
    assert db.leads[r.lead_id]["agent_id"] == db.inserted_agent_ids[0]
    assert r.lead_created is True
    assert r.agent_created is True
    assert r.phone_type == "direct"


async def _second_scrape_links_to_existing_agent_no_duplicate():
    db = MockDB()
    r1 = await ingest_lead(make_request(db), identity=INGEST_IDENTITY, data=payload(
        "123 Main St, Saint Louis, MO 63111", "Jane Agent",
        "jane.agent.3145551234@scraped.com", "314-555-1234"))
    r2 = await ingest_lead(make_request(db), identity=INGEST_IDENTITY, data=payload(
        "456 Oak Ave, Saint Louis, MO 63111", "Jane Agent",
        "jane.agent.3145551234@scraped.com", "(314) 555-1234"))
    assert len(db.inserted_agent_ids) == 1, "duplicate agent created"
    agent_id = db.inserted_agent_ids[0]
    assert db.leads[r1.lead_id]["agent_id"] == agent_id
    assert db.leads[r2.lead_id]["agent_id"] == agent_id, "second listing not linked to same agent"
    assert r2.agent_created is False
    assert r2.lead_created is True


async def _legacy_zpid_email_matched_by_phone():
    db = MockDB()
    db.agents["legacy-jane"] = make_agent_row(
        "legacy-jane", "Jane Agent", "jane.agent.111@scraped.com", "+1 314 555 1234")
    r = await ingest_lead(make_request(db), identity=INGEST_IDENTITY, data=payload(
        "789 Pine Rd, Saint Louis, MO 63111", "Jane Agent",
        "jane.agent.3145551234@scraped.com", "314.555.1234"))
    assert len(db.inserted_agent_ids) == 0, "duplicate agent created"
    assert db.leads[r.lead_id]["agent_id"] == "legacy-jane"


async def _no_phone_scrape_matched_by_scraped_name():
    db = MockDB()
    db.agents["np-jane"] = make_agent_row(
        "np-jane", "  Jane Agent ", "jane.agent.99999@scraped.com", "N/A")
    r = await ingest_lead(make_request(db), identity=INGEST_IDENTITY, data=payload(
        "321 Elm St, Saint Louis, MO 63111", "Jane Agent",
        "jane.agent@scraped.com", "N/A"))
    assert len(db.inserted_agent_ids) == 0, "duplicate agent created"
    assert db.leads[r.lead_id]["agent_id"] == "np-jane"


async def _trashed_agent_rescrape_restores_and_links():
    db = MockDB()
    db.agents["trashed-jane"] = make_agent_row(
        "trashed-jane", "Jane Agent", "jane.agent.3145551234@scraped.com",
        "314-555-1234", deleted_at="2026-01-01T00:00:00")
    r = await ingest_lead(make_request(db), identity=INGEST_IDENTITY, data=payload(
        "999 New St, Saint Louis, MO 63111", "Jane Agent",
        "jane.agent.3145551234@scraped.com", "314-555-1234"))
    assert len(db.inserted_agent_ids) == 0, "duplicate agent created (UNIQUE email crash path)"
    assert db.leads[r.lead_id]["agent_id"] == "trashed-jane"
    assert db.agents["trashed-jane"]["deleted_at"] is None, "agent not restored from trash"


async def _identical_post_twice_yields_one_lead():
    db = MockDB()
    first = await ingest_lead(make_request(db), identity=INGEST_IDENTITY, data=payload(
        "123 Main St, Saint Louis, MO 63111", "Jane Agent",
        "jane.agent.3145551234@scraped.com", "314-555-1234"))
    # A re-delivered bookmarklet POST (same normalized address + source_url)
    # conflicts on the ingest_key partial unique index and echoes the original.
    second = await ingest_lead(make_request(db), identity=INGEST_IDENTITY, data=payload(
        "123 Main St, Saint Louis, MO 63111", "Jane Agent",
        "jane.agent.3145551234@scraped.com", "314-555-1234"))
    assert len(db.leads) == 1, "duplicate lead created on re-delivered ingest"
    assert second.lead_id == first.lead_id


# Sync wrappers so the tests run under plain pytest (no pytest-asyncio dependency)
def test_first_scrape_creates_agent_and_links_lead():
    asyncio.run(_first_scrape_creates_agent_and_links_lead())


def test_second_scrape_links_to_existing_agent_no_duplicate():
    asyncio.run(_second_scrape_links_to_existing_agent_no_duplicate())


def test_legacy_zpid_email_matched_by_phone():
    asyncio.run(_legacy_zpid_email_matched_by_phone())


def test_no_phone_scrape_matched_by_scraped_name():
    asyncio.run(_no_phone_scrape_matched_by_scraped_name())


def test_trashed_agent_rescrape_restores_and_links():
    asyncio.run(_trashed_agent_rescrape_restores_and_links())


def test_identical_post_twice_yields_one_lead():
    asyncio.run(_identical_post_twice_yields_one_lead())


async def _broker_only_phone_is_labelled_and_not_an_identity_key():
    db = MockDB()
    first = WebhookIngestRequest(
        source_url="https://www.realtor.com/realestateandhomes-detail/a",
        address="1 Realtor Way, Nashville, TN 37218",
        listed_price=250000.0,
        kanban_stage="Agent Listing",
        source="Realtor.com",
        lead_source="Realtor.com",
        agent_name="Broker Phone Agent",
        agent_broker_phone="615-425-3600",
        agent_broker="Keller Williams Realty",
        agent_email="broker.phone.agent.6154253600@scraped.com",
    )
    r1 = await ingest_lead(make_request(db), first, identity=INGEST_IDENTITY)
    assert r1.agent_created is True
    assert r1.phone_type == "broker", "broker phone must be labelled, not called direct"
    created = db.agents[db.inserted_agent_ids[0]]
    assert created["phone"] == "615-425-3600"

    # Same office line, different agent name: broker phone alone must NOT merge
    # the two agents (shared brokerage line hazard).
    second = WebhookIngestRequest(
        source_url="https://www.realtor.com/realestateandhomes-detail/b",
        address="2 Realtor Way, Nashville, TN 37218",
        listed_price=250000.0,
        kanban_stage="Agent Listing",
        source="Realtor.com",
        lead_source="Realtor.com",
        agent_name="Second Broker Agent",
        agent_broker_phone="615-425-3600",
        agent_broker="Keller Williams Realty",
        agent_email="second.broker.agent.6154253600@scraped.com",
    )
    r2 = await ingest_lead(make_request(db), second, identity=INGEST_IDENTITY)
    assert r2.agent_created is True
    assert len(db.inserted_agent_ids) == 2


def test_broker_only_phone_is_labelled_and_not_an_identity_key():
    asyncio.run(_broker_only_phone_is_labelled_and_not_an_identity_key())


# ─────────────────────────────────────────────────────────────────────────────
# Market-list auto-prune lifecycle
# ─────────────────────────────────────────────────────────────────────────────

def _market_list_row(list_id, name, auto_prune, deleted_at=None):
    return {
        "id": list_id, "name": name, "created_at": "2025-01-01T00:00:00+00:00",
        "auto_prune": auto_prune, "deleted_at": deleted_at,
    }


def test_existing_market_list_is_adopted_into_auto_prune():
    db = MockDB()
    db.campaign_lists["legacy-city"] = _market_list_row(
        "legacy-city", "Nashville, TN", auto_prune=0
    )
    list_id = asyncio.run(
        LeadService(db).get_or_create_agent_campaign_list("Nashville, TN", "org-1")
    )
    assert list_id == "legacy-city"
    assert db.campaign_lists["legacy-city"]["auto_prune"] == 1, (
        "a pre-058 market list must be adopted into the prune lifecycle"
    )


def test_only_auto_prunable_market_lists_are_revived():
    db = MockDB()
    db.campaign_lists["hand-deleted"] = _market_list_row(
        "hand-deleted", "Nashville, TN", auto_prune=0,
        deleted_at="2025-02-01T00:00:00+00:00",
    )
    list_id = asyncio.run(
        LeadService(db).get_or_create_agent_campaign_list("Nashville, TN", "org-1")
    )
    assert list_id != "hand-deleted"
    assert db.campaign_lists["hand-deleted"]["deleted_at"] is not None, (
        "an explicitly deleted hand-made list must not be resurrected"
    )
    assert db.campaign_lists[list_id]["auto_prune"] == 1


def test_pruned_market_list_is_revived():
    db = MockDB()
    db.campaign_lists["pruned-city"] = _market_list_row(
        "pruned-city", "Nashville, TN", auto_prune=1,
        deleted_at="2025-02-01T00:00:00+00:00",
    )
    list_id = asyncio.run(
        LeadService(db).get_or_create_agent_campaign_list("Nashville, TN", "org-1")
    )
    assert list_id == "pruned-city"
    assert db.campaign_lists["pruned-city"]["deleted_at"] is None


if __name__ == "__main__":
    tests = [v for k, v in sorted(globals().items()) if k.startswith("test_")]
    for t in tests:
        t()
        print(f"PASS: {t.__name__}")
    print("\nALL CONFLICT-RESOLUTION SCENARIOS PASSED")
