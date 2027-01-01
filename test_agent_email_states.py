"""
backend/test_agent_email_states.py

Task 0.7 acceptance tests: agents can exist without an email address, email
availability/verification states are explicit, legacy @scraped.com placeholders
are ignored on ingest and rejected on every outbound path, and operators can
update an existing agent with a real email without creating a duplicate.
"""

from __future__ import annotations

import asyncio
import os

import pytest
from pydantic import ValidationError

for _paid in (
    "RESEND_API_KEY",
    "TWILIO_ACCOUNT_SID",
    "TWILIO_AUTH_TOKEN",
    "TWILIO_MESSAGING_SERVICE_SID",
):
    os.environ[_paid] = ""

from agents.schemas import (
    AgentCreateRequest,
    AgentResponse,
    AgentSignupRequest,
    AgentUpdateRequest,
)
from agents.service import AgentService, AgentValidationError
from communications.eligibility import (
    CHANNEL_EMAIL,
    PURPOSE_INTERNAL,
    PURPOSE_PROMOTIONAL,
    REASON_BOUNCED,
    REASON_NO_CONTACT,
    REASON_SYNTHETIC_EMAIL,
    CommunicationEligibilityService,
)
from core.email import (
    AGENT_EMAIL_STATUS_BOUNCED,
    AGENT_EMAIL_STATUS_UNKNOWN,
    AGENT_EMAIL_STATUS_UNVERIFIED,
    AGENT_EMAIL_STATUS_VERIFIED,
    is_confidently_generated_placeholder_email,
    is_synthetic_placeholder_email,
    normalize_email_value,
    validate_email_status_pair,
)
from documenso.schemas import DraftOfferRequest, SendOfferRequest
from documenso.service import DocumensoService, _real_email_or_none
from leads.schemas import WebhookIngestRequest
from marketing.schemas import MarketingTestSendRequest
from marketing.service import MarketingService, MarketingValidationError
from resend.service import ResendService
from test_ingest_dedup import INGEST_IDENTITY, MockDB, make_request, make_agent_row
from test_marketing import FakeDB as MarketingFakeDB, _run


def _run_async(coro):
    return asyncio.run(coro)


# ─────────────────────────────────────────────────────────────────────────────
# Core classifier + vocabulary
# ─────────────────────────────────────────────────────────────────────────────

def test_core_email_placeholder_classification():
    assert is_synthetic_placeholder_email("Jane.Doe.3145551234@scraped.com") is True
    assert is_synthetic_placeholder_email("jane@SCRAPED.COM") is True
    assert is_synthetic_placeholder_email("jane@example.com") is False
    assert is_synthetic_placeholder_email(None) is False
    assert is_synthetic_placeholder_email("") is False

    assert is_confidently_generated_placeholder_email("jane.doe.3145551234@scraped.com")
    assert is_confidently_generated_placeholder_email("jane.doe@scraped.com")
    # Unusual @scraped.com shapes are synthetic for outbound/sending purposes
    # but NOT "confident placeholders" (migration preserves them for review).
    assert is_synthetic_placeholder_email("not a generated!shape@scraped.com")
    assert not is_confidently_generated_placeholder_email("not a generated!shape@scraped.com")

    assert normalize_email_value("  Jane@Example.COM ") == "jane@example.com"
    assert normalize_email_value("   ") is None


def test_email_status_pair_vocabulary():
    assert validate_email_status_pair(None, None) == AGENT_EMAIL_STATUS_UNKNOWN
    assert validate_email_status_pair("", None) == AGENT_EMAIL_STATUS_UNKNOWN
    assert validate_email_status_pair("a@b.com", None) == AGENT_EMAIL_STATUS_UNVERIFIED
    assert validate_email_status_pair("a@b.com", "verified") == AGENT_EMAIL_STATUS_VERIFIED
    assert validate_email_status_pair("a@b.com", "bounced") == AGENT_EMAIL_STATUS_BOUNCED
    with pytest.raises(ValueError):
        validate_email_status_pair(None, "verified")
    with pytest.raises(ValueError):
        validate_email_status_pair("a@b.com", "unknown")
    with pytest.raises(ValueError):
        validate_email_status_pair("a@b.com", "not-a-state")


# ─────────────────────────────────────────────────────────────────────────────
# Schemas: optional email + explicit state, synthetic rejected on explicit writes
# ─────────────────────────────────────────────────────────────────────────────

def test_agent_create_request_allows_missing_email_and_derives_state():
    no_email = AgentCreateRequest(full_name="Jane Doe", phone="+13145551234")
    assert no_email.email is None
    assert no_email.email_status == "unknown"

    with_email = AgentCreateRequest(
        full_name="Jane Doe", phone="+13145551234", email="Jane@Example.com"
    )
    assert with_email.email == "jane@example.com"
    assert with_email.email_status == "unverified"

    verified = AgentCreateRequest(
        full_name="Jane Doe", phone="+13145551234",
        email="jane@example.com", email_status="verified",
    )
    assert verified.email_status == "verified"


def test_agent_create_and_update_reject_synthetic_and_inconsistent_status():
    with pytest.raises(ValidationError):
        AgentCreateRequest(
            full_name="Jane Doe", phone="+13145551234",
            email="jane.doe.3145551234@scraped.com",
        )
    with pytest.raises(ValidationError):
        AgentCreateRequest(
            full_name="Jane Doe", phone="+13145551234", email_status="verified"
        )
    with pytest.raises(ValidationError):
        AgentUpdateRequest(email="jane.doe.3145551234@scraped.com")
    # Clearing an email with a conflicting status is rejected.
    with pytest.raises(ValidationError):
        AgentUpdateRequest(email=None, email_status="verified")
    # Explicit null email is allowed.
    cleared = AgentUpdateRequest(email=None)
    assert cleared.email is None and "email" in cleared.model_fields_set
    with pytest.raises(ValidationError):
        AgentSignupRequest(
            full_name="Jane Doe", email="jane@scraped.com", phone="+13145551234"
        )


def test_agent_response_tolerates_nullable_email_and_infers_status():
    base = {
        "id": "a1", "full_name": "Jane", "phone": "+13145551234",
        "state_licensed": False, "license_number": None,
        "connection_status": "Cold", "last_contacted_at": None,
        "created_at": "2026-01-01", "updated_at": "2026-01-01",
    }
    with_email = AgentResponse(**{**base, "email": "jane@example.com"})
    assert with_email.email == "jane@example.com"
    assert with_email.email_status == "unverified"
    without_email = AgentResponse(**{**base, "email": None})
    assert without_email.email is None
    assert without_email.email_status == "unknown"


# ─────────────────────────────────────────────────────────────────────────────
# AgentService create/update behavior
# ─────────────────────────────────────────────────────────────────────────────

class RecordingDB:
    def __init__(self, existing=None):
        self.existing = dict(existing) if existing else None
        self.executed: list[tuple[str, tuple]] = []

    async def execute(self, query, *params):
        self.executed.append((query, params))
        return "UPDATE 1"

    async def fetchrow(self, query, *params):
        if "SELECT * FROM agents WHERE id = $1" in query and self.existing:
            return dict(self.existing)
        if "SELECT * FROM agents WHERE email = $1" in query:
            return None
        return None


def test_create_agent_without_email_stores_null_unknown_and_never_stores_placeholder():
    db = RecordingDB()
    svc = AgentService(db)
    _run_async(svc.create_agent({
        "full_name": "Jane", "phone": "+13145551234",
        "email": "jane.doe.3145551234@scraped.com", "is_scraped": 1,
    }))
    query, params = next(
        (q, p) for q, p in reversed(db.executed) if "INSERT INTO agents" in q
    )
    assert "email_status" in query and "is_scraped" in query
    assert params[3] is None                 # synthetic placeholder stripped
    assert params[18] == AGENT_EMAIL_STATUS_UNKNOWN
    assert params[19] == 1

    _run_async(svc.create_agent({
        "full_name": "Real", "phone": "+13145551235",
        "email": "Real@Example.com",
    }))
    _, params = next(
        (q, p) for q, p in reversed(db.executed) if "INSERT INTO agents" in q
    )
    assert params[3] == "real@example.com"
    assert params[18] == AGENT_EMAIL_STATUS_UNVERIFIED
    assert params[19] == 0


def test_update_agent_records_real_email_without_duplicate_and_tracks_state():
    existing = {
        "id": "a1", "full_name": "Jane", "phone": "+13145551234",
        "email": None, "email_status": "unknown", "organization_id": None,
        "deleted_at": None,
    }
    db = RecordingDB(existing=existing)
    svc = AgentService(db)

    _run_async(svc.update_agent("a1", {"email": "jane@realty.com"}))
    query, params = db.executed[-1]
    assert "email = $1" in query and "email_status = $2" in query
    assert params[0] == "jane@realty.com"
    assert params[1] == AGENT_EMAIL_STATUS_UNVERIFIED

    # Marking the stored address verified is allowed.
    db.existing = {**existing, "email": "jane@realty.com", "email_status": "unverified"}
    _run_async(svc.update_agent("a1", {"email_status": "verified"}))
    query, params = db.executed[-1]
    assert "email_status = $1" in query and params[0] == AGENT_EMAIL_STATUS_VERIFIED

    # A new address resets the state unless explicitly supplied.
    _run_async(svc.update_agent("a1", {"email": "jane@new.com"}))
    _, params = db.executed[-1]
    assert params[0] == "jane@new.com" and params[1] == AGENT_EMAIL_STATUS_UNVERIFIED

    # Explicit null clears the address and returns to unknown.
    _run_async(svc.update_agent("a1", {"email": None}))
    _, params = db.executed[-1]
    assert params[0] is None and params[1] == AGENT_EMAIL_STATUS_UNKNOWN

    # Synthetic placeholders are rejected on operator updates.
    with pytest.raises(AgentValidationError):
        _run_async(svc.update_agent("a1", {"email": "jane.doe.3145551234@scraped.com"}))

    # Verified/bounced require an address.
    db.existing = {**existing, "email": None, "email_status": "unknown"}
    with pytest.raises(AgentValidationError):
        _run_async(svc.update_agent("a1", {"email_status": "verified"}))


def test_email_lookup_and_phone_identity_guards():
    db = RecordingDB()
    svc = AgentService(db)
    assert _run_async(svc.get_agent_by_email("jane.doe.3145551234@scraped.com")) is None
    assert _run_async(svc.email_exists("jane.doe.3145551234@scraped.com")) is False

    class QueryDB(RecordingDB):
        def __init__(self):
            super().__init__()
            self.queries = []

        async def fetchrow(self, query, *params):
            self.queries.append(" ".join(query.split()))
            return None

    qdb = QueryDB()
    qsvc = AgentService(qdb)
    _run_async(qsvc.get_agent_by_phone("314-555-1234"))
    assert "COALESCE(phone_type, '') <> 'broker'" in qdb.queries[-1]
    _run_async(qsvc.get_scraped_agent_by_name("Jane Agent"))
    assert "is_scraped = 1" in qdb.queries[-1]


# ─────────────────────────────────────────────────────────────────────────────
# Ingest + identity resolution (Task 0.7 acceptance)
# ─────────────────────────────────────────────────────────────────────────────

async def _no_email_scrape_creates_null_and_repeat_scrape_reuses_agent():
    db = MockDB()
    r1 = await _ingest(db, "123 Main St, Saint Louis, MO 63111", "Jane Agent", None, "314-555-1234")
    assert r1.agent_created is True and r1.email_filled is False
    agent = db.agents[db.inserted_agent_ids[0]]
    assert agent["email"] is None
    assert agent["email_status"] == "unknown"
    assert agent["is_scraped"] == 1

    r2 = await _ingest(db, "456 Oak Ave, Saint Louis, MO 63111", "Jane Agent", None, "(314) 555-1234")
    assert r2.agent_created is False and r2.email_filled is False
    assert len(db.inserted_agent_ids) == 1


async def _legacy_bookmarklet_placeholder_ignored_and_real_email_preserved():
    db = MockDB()
    # Old installed bookmarklet still submits a synthetic placeholder.
    r1 = await _ingest(
        db, "123 Main St, Saint Louis, MO 63111", "Jane Agent",
        "jane.agent.3145551234@scraped.com", "314-555-1234",
    )
    assert r1.agent_created is True and r1.email_filled is False
    agent_id = db.inserted_agent_ids[0]
    assert db.agents[agent_id]["email"] is None
    assert db.agents[agent_id]["email_status"] == "unknown"

    # Operator later records a real address on the SAME agent (no duplicate).
    await AgentService(db).update_agent(agent_id, {"email": "jane@realty.com"})
    assert db.agents[agent_id]["email"] == "jane@realty.com"
    assert db.agents[agent_id]["email_status"] == "unverified"
    assert len(db.agents) == 1

    # A later legacy re-scrape must keep the real address intact.
    r3 = await _ingest(
        db, "789 Pine Rd, Saint Louis, MO 63111", "Jane Agent",
        "jane.agent.3145551234@scraped.com", "314-555-1234",
    )
    assert r3.agent_created is False and r3.email_filled is False
    assert db.agents[agent_id]["email"] == "jane@realty.com"
    assert len(db.agents) == 1


async def _scrape_with_real_email_fills_missing_email_on_existing_agent():
    db = MockDB()
    r1 = await _ingest(db, "123 Main St, Saint Louis, MO 63111", "Jane Agent", None, "314-555-1234")
    agent_id = db.inserted_agent_ids[0]
    assert r1.agent_created is True and db.agents[agent_id]["email"] is None

    r2 = await _ingest(
        db, "456 Oak Ave, Saint Louis, MO 63111", "Jane Agent",
        "Jane@Realty.com", "(314) 555-1234",
    )
    assert r2.agent_created is False and r2.email_filled is True
    assert len(db.inserted_agent_ids) == 1
    assert db.agents[agent_id]["email"] == "jane@realty.com"
    assert db.agents[agent_id]["email_status"] == "unverified"


def test_scrape_with_real_email_fills_missing_email_on_existing_agent():
    _run_async(_scrape_with_real_email_fills_missing_email_on_existing_agent())


async def _license_matches_when_phone_and_email_missing():
    db = MockDB()
    db.agents["lic-jane"] = make_agent_row(
        "lic-jane", "Jane Agent", None, "N/A",
        license_number="TN-123456", is_scraped=1, email_status="unknown",
    )
    req = WebhookIngestRequest(
        source_url="https://www.zillow.com/homedetails/x",
        address="789 Pine Rd, Saint Louis, MO 63111",
        listed_price=250000.0,
        kanban_stage="Agent Listing",
        agent_name="Jane Agent",
        agent_phone="N/A",
        agent_license="TN-123456",
    )
    r = await _ingest_request(db, req)
    assert r.agent_created is False
    assert db.leads[r.lead_id]["agent_id"] == "lic-jane"
    assert len(db.inserted_agent_ids) == 0


async def _ingest(db, address, name, email, phone):
    req = WebhookIngestRequest(
        source_url=f"https://www.zillow.com/homedetails/{address[:4]}",
        address=address,
        listed_price=250000.0,
        kanban_stage="Agent Listing",
        agent_name=name,
        agent_email=email,
        agent_phone=phone,
    )
    return await _ingest_request(db, req)


async def _ingest_request(db, req):
    from leads.router import ingest_lead
    return await ingest_lead(make_request(db), req, identity=INGEST_IDENTITY)


def test_no_email_scrape_creates_null_and_repeat_scrape_reuses_agent():
    _run_async(_no_email_scrape_creates_null_and_repeat_scrape_reuses_agent())


def test_legacy_bookmarklet_placeholder_ignored_and_real_email_preserved():
    _run_async(_legacy_bookmarklet_placeholder_ignored_and_real_email_preserved())


def test_license_matches_when_phone_and_email_missing():
    _run_async(_license_matches_when_phone_and_email_missing())


# ─────────────────────────────────────────────────────────────────────────────
# Outbound guards across every email workflow
# ─────────────────────────────────────────────────────────────────────────────

def test_eligibility_rejects_synthetic_and_bounced_but_allows_missing_status():
    svc = CommunicationEligibilityService(object())
    synthetic = _run_async(svc.evaluate(
        channel=CHANNEL_EMAIL, purpose=PURPOSE_INTERNAL,
        entity_type="agent", entity_id="a1",
        entity={"id": "a1", "email": "jane.doe.3145551234@scraped.com"},
    ))
    assert synthetic.eligible is False
    assert synthetic.reason == REASON_SYNTHETIC_EMAIL

    # Internal/test purposes bypass suppression, never address validity.
    synthetic_promo = _run_async(svc.evaluate(
        channel=CHANNEL_EMAIL, purpose=PURPOSE_PROMOTIONAL,
        entity_type="agent", entity_id="a1",
        entity={"id": "a1", "email": "jane@scraped.com", "email_status": "unverified"},
    ))
    assert synthetic_promo.eligible is False
    assert synthetic_promo.reason == REASON_SYNTHETIC_EMAIL

    bounced = _run_async(svc.evaluate(
        channel=CHANNEL_EMAIL, purpose=PURPOSE_INTERNAL,
        entity_type="agent", entity_id="a1",
        entity={"id": "a1", "email": "real@example.com", "email_status": "bounced"},
    ))
    assert bounced.eligible is False and bounced.reason == REASON_BOUNCED

    missing = _run_async(svc.evaluate(
        channel=CHANNEL_EMAIL, purpose=PURPOSE_INTERNAL,
        entity_type="agent", entity_id="a1",
        entity={"id": "a1", "email": None, "email_status": "unknown"},
    ))
    assert missing.eligible is False and missing.reason == REASON_NO_CONTACT


def test_resend_guard_rejects_synthetic_placeholders_even_in_mock_mode():
    svc = ResendService()
    svc.api_key = ""
    with pytest.raises(ValueError):
        _run_async(svc.send_html(
            to_email="jane.doe.3145551234@scraped.com",
            subject="Hi", html_body="<p>x</p>",
        ))
    with pytest.raises(ValueError):
        _run_async(svc.send_draft_pdf(
            to_email="jane.doe.3145551234@scraped.com",
            subject="Draft", html_body="<p>x</p>",
            pdf_bytes=b"%PDF", filename="draft.pdf",
        ))


def test_marketing_queue_skips_missing_synthetic_and_bounced_agents():
    db = MarketingFakeDB()
    db.add_agent("missing", full_name="Missing Email", email=None)
    db.add_agent("synthetic", full_name="Fake Email",
                 email="fake.email.3145551234@scraped.com")
    db.add_agent("bounced", full_name="Bounced Email", email="bounced@example.com",
                 email_status="bounced")
    svc = MarketingService(db)

    for agent_id, expected in (
        ("missing", "no_email"),
        ("synthetic", "invalid_email"),
        ("bounced", "bounced"),
    ):
        entry = _run(svc.create_entry(
            "agent_offer", organization_id="org-1", agent_id=agent_id
        ))
        _run(svc.store_document(entry["id"], "offer.pdf", "application/pdf",
                                b"%PDF x", "org-1"))
        result = _run(svc.queue_send(entry["id"], "agent", organization_id="org-1"))
        assert result["queued_count"] == 0
        assert result["skipped"][0]["reason"] == expected


def test_marketing_test_send_rejects_placeholder_in_service_and_schema(monkeypatch):
    db = MarketingFakeDB()
    svc = MarketingService(db)
    entry = _run(svc.create_entry("buyer_broadcast", organization_id="org-1", title="A"))
    _run(svc.store_document(entry["id"], "f.pdf", "application/pdf", b"%PDF x", "org-1"))
    monkeypatch.setenv("MARKETING_TEST_MODE", "1")
    with pytest.raises(MarketingValidationError):
        _run(svc.queue_test_send(
            entry["id"], recipient_email="jane.doe.3145551234@scraped.com",
            organization_id="org-1",
        ))
    with pytest.raises(ValidationError):
        MarketingTestSendRequest(recipient_email="jane.doe.3145551234@scraped.com")


def test_documenso_request_validation_and_service_helpers_reject_placeholders():
    with pytest.raises(ValidationError):
        DraftOfferRequest(
            purchase_price=200000, agent_email="jane.doe.3145551234@scraped.com"
        )
    with pytest.raises(ValidationError):
        SendOfferRequest(
            purchase_price=200000,
            seller_name="Seller",
            seller_email="seller@example.com",
            agent_email="jane.doe.3145551234@scraped.com",
        )
    with pytest.raises(ValidationError):
        SendOfferRequest(
            purchase_price=200000,
            seller_name="Seller",
            seller_email="seller.name.3145551234@scraped.com",
        )
    assert _real_email_or_none("jane.doe.3145551234@scraped.com") is None
    assert _real_email_or_none("jane@example.com") == "jane@example.com"
    svc = DocumensoService()
    with pytest.raises(ValueError):
        _run_async(svc.send_contract_for_signature(
            pdf_bytes=b"%PDF", lead_id="lead-1", seller_name="Seller",
            seller_email="seller.name.3145551234@scraped.com",
        ))


# ─────────────────────────────────────────────────────────────────────────────
# Migration 082 contract
# ─────────────────────────────────────────────────────────────────────────────

def test_migration_082_declares_nullable_email_states_and_archive():
    import importlib.util

    path = os.path.join(os.path.dirname(__file__), "db", "migrations", "082_agent_email_states.py")
    spec = importlib.util.spec_from_file_location("m082", path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    assert mod.MIGRATION_VERSION == 82
    sql = "\n".join(mod.get_migration_sql())
    assert "ALTER TABLE agents ALTER COLUMN email DROP NOT NULL" in sql
    assert "email_status" in sql
    assert "'unknown', 'unverified', 'verified', 'bounced'" in sql
    assert "agent_email_placeholder_archive" in sql
    assert "migrated_placeholder" in sql and "needs_review" in sql
    assert "is_scraped" in sql
    assert "@scraped.com" in sql
