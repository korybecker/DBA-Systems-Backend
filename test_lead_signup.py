"""
backend/test_lead_signup.py

Tests for POST /api/leads/signup — the public website cash-offer form that
completes the two-step Meta ad funnel.

The Meta Instant Form (housing special ad category) cannot ask for a street
address, so it creates a lead with the `[Address Pending - Meta Lead]` sentinel
and captures name + phone. The seller then completes the property address on the
website, which posts here. These tests pin the merge contract:

  - a phone match fills the sentinel address + empty email and appends an audit
    note, without touching list_id / stage / lead_source;
  - a real (operator/verified) address is never clobbered — a "differs" note is
    recorded instead;
  - an exact replay is idempotent (no second note, no second notification);
  - no phone match creates a new 'Ingested' Website lead;
  - the inbound organization resolver is shared with the Meta ingest.

Uses the in-memory fake DB pattern from test_facebook_leads.py.
"""

from __future__ import annotations

import contextlib
import json
import os
from datetime import datetime, timezone
from types import SimpleNamespace

from core.models import ADDRESS_FALLBACK, DEFAULT_ORG_ID
from facebook_leads import schemas as facebook_schemas
from facebook_leads.service import resolve_organization_id as facebook_resolve_org
from leads.router import signup_lead
from leads.schemas import LeadSignupRequest
from leads.service import LeadService

ORG = "org-1"
PHONE = "(314) 555-1234"


@contextlib.contextmanager
def env(overrides):
    saved = {k: os.environ.get(k) for k in overrides}
    try:
        for key, value in overrides.items():
            if value is None:
                os.environ.pop(key, None)
            else:
                os.environ[key] = value
        yield
    finally:
        for key, value in saved.items():
            if value is None:
                os.environ.pop(key, None)
            else:
                os.environ[key] = value


# ═════════════════════════════════════════════════════════════════════════════
# In-memory fake DB
# ═════════════════════════════════════════════════════════════════════════════


class FakeDB:
    def __init__(self):
        self.leads: dict[str, dict] = {}
        self.notifications: list[dict] = []
        self.operators: dict[str, dict] = {}
        # organizations.facebook_lead_sms_numbers (migration 041).
        self.org_sms_numbers = "[]"

    def add_operator(self, op_id, *, org=ORG, role="admin", active=True):
        self.operators[op_id] = {
            "id": op_id, "organization_id": org, "role": role,
            "is_active": 1 if active else 0, "deleted_at": None,
        }

    def add_lead(self, lead_id, **fields):
        row = {
            "id": lead_id, "address": ADDRESS_FALLBACK, "owner_name": "Jane Seller",
            "owner_phone": PHONE, "owner_email": None, "notes": None,
            "list_id": "prospect-facebook-list", "kanban_stage": "Ingested",
            "lead_source": "Facebook", "facebook_lead_id": "lg-1",
            "facebook_form_id": "form-1", "facebook_ad_id": "ad-1",
            "facebook_field_data": None, "deleted_at": None,
            "organization_id": ORG,
            "created_at": datetime.now(timezone.utc).isoformat(),
        }
        row.update(fields)
        self.leads[lead_id] = row

    @staticmethod
    def _digits(value):
        return "".join(ch for ch in (value or "") if ch.isdigit())

    async def fetchrow(self, query, *params):
        q = " ".join(query.split())
        if "owner_phone_key = $1" in q:
            phone_key = params[0]
            org = params[1] if len(params) > 1 else None
            matches = [
                row for row in self.leads.values()
                if row.get("deleted_at") is None
                and self._digits(row.get("owner_phone"))[-10:] == phone_key
                and (org is None or row.get("organization_id") == org)
            ]
            if not matches:
                return None
            matches.sort(key=lambda r: r["created_at"], reverse=True)
            return dict(matches[0])
        if "FROM notification_preferences WHERE organization_id = $1" in q \
                and "recipient_operator_id IS NULL" in q:
            return None  # missing row = mandatory event enabled
        if "SELECT facebook_lead_sms_numbers FROM organizations WHERE id = $1" in q:
            return {"facebook_lead_sms_numbers": self.org_sms_numbers}
        raise AssertionError(f"Unexpected fetchrow: {q}")

    async def fetch(self, query, *params):
        q = " ".join(query.split())
        if "SELECT id FROM operators WHERE deleted_at IS NULL AND is_active = 1" in q:
            org = params[0]
            return [
                {"id": op["id"]} for op in self.operators.values()
                if op["organization_id"] == org and op["is_active"] == 1
                and op["deleted_at"] is None
            ]
        if "SELECT recipient_operator_id FROM notification_preferences" in q:
            return []  # no per-user opt-outs
        raise AssertionError(f"Unexpected fetch: {q}")

    async def fetchval(self, query, *params):
        raise AssertionError(f"Unexpected fetchval: {query}")

    async def execute(self, query, *params):
        q = " ".join(query.split())
        if "INSERT INTO lead_stage_history" in q:
            return "INSERT 0 1"
        if q.startswith("INSERT INTO leads"):
            (
                lead_id, source_url, address, listed_price, arv_override,
                owner_name, owner_phone, lead_source, agent_id, beds, baths,
                sqft, year_built, dom, price_cuts, raw_description,
                kanban_stage, created_at, updated_at, organization_id,
            ) = params
            self.leads[lead_id] = {
                "id": lead_id, "source_url": source_url, "address": address,
                "listed_price": listed_price, "arv_override": arv_override,
                "owner_name": owner_name, "owner_phone": owner_phone,
                "owner_email": None, "lead_source": lead_source,
                "agent_id": agent_id, "beds": beds, "baths": baths, "sqft": sqft,
                "year_built": year_built, "dom": dom, "price_cuts": price_cuts,
                "raw_description": raw_description, "kanban_stage": kanban_stage,
                "created_at": created_at, "updated_at": updated_at,
                "organization_id": organization_id, "deleted_at": None,
                "notes": None, "list_id": None, "facebook_lead_id": None,
                "facebook_form_id": None, "facebook_ad_id": None,
                "facebook_field_data": None,
            }
            return "INSERT 0 1"
        if "SET address = $1" in q:
            address, owner_email, owner_name, notes, now, lead_id = params
            row = self.leads[lead_id]
            row.update({
                "address": address, "owner_email": owner_email,
                "owner_name": owner_name, "notes": notes, "updated_at": now,
            })
            return "UPDATE 1"
        if "SET owner_email = $1, notes = $2" in q:
            owner_email, notes, now, lead_id = params
            row = self.leads[lead_id]
            row.update({"owner_email": owner_email, "notes": notes, "updated_at": now})
            return "UPDATE 1"
        raise AssertionError(f"Unexpected execute: {q}")

    async def executemany(self, query, args):
        q = " ".join(query.split())
        if "INSERT INTO notifications" in q and "ON CONFLICT (dedupe_key)" in q:
            inserted = 0
            for row in args:
                (nid, org, recipient, event_type, title, body,
                 entity_type, entity_id, link, dedupe_key, created_at) = row
                if dedupe_key and any(
                    n["dedupe_key"] == dedupe_key for n in self.notifications
                ):
                    continue
                self.notifications.append({
                    "id": nid, "organization_id": org,
                    "recipient_operator_id": recipient, "event_type": event_type,
                    "title": title, "body": body, "entity_type": entity_type,
                    "entity_id": entity_id, "link": link, "dedupe_key": dedupe_key,
                    "read_at": None, "created_at": created_at, "deleted_at": None,
                })
                inserted += 1
            return inserted
        raise AssertionError(f"Unexpected executemany: {q}")


class FakeRequest:
    def __init__(self, db, path="/api/leads/signup"):
        self.app = SimpleNamespace(state=SimpleNamespace(db=db))
        self.url = SimpleNamespace(path=path)


def make_db_with_operator():
    db = FakeDB()
    db.add_operator("op-1", org=ORG)
    return db


# ═════════════════════════════════════════════════════════════════════════════
# Shared vocabulary / org resolver
# ═════════════════════════════════════════════════════════════════════════════


def test_address_fallback_is_shared():
    assert facebook_schemas.ADDRESS_FALLBACK == ADDRESS_FALLBACK


def test_inbound_org_resolver_matches_facebook():
    with env({"FACEBOOK_ORGANIZATION_ID": None}):
        assert facebook_resolve_org() == DEFAULT_ORG_ID
    with env({"FACEBOOK_ORGANIZATION_ID": ORG}):
        assert facebook_resolve_org() == ORG


# ═════════════════════════════════════════════════════════════════════════════
# Merge onto the existing lead
# ═════════════════════════════════════════════════════════════════════════════


async def _phone_match_fills_sentinel_address():
    db = make_db_with_operator()
    db.add_lead("lead-1", notes="Condition: Needs work")
    service = LeadService(db)

    result = await service.signup_lead(
        full_name="Jane Seller",
        phone=PHONE,
        address="123 Main St, Saint Louis, MO",
        email="JANE@Example.com",
        notes="Call after 5pm",
        organization_id=ORG,
    )

    lead = db.leads["lead-1"]
    assert result == {
        "lead_id": "lead-1", "matched": True,
        "address": "123 Main St, Saint Louis, MO", "kanban_stage": "Ingested",
    }
    assert lead["address"] == "123 Main St, Saint Louis, MO"
    assert lead["owner_email"] == "jane@example.com"
    assert "Condition: Needs work" in lead["notes"]
    assert "Website cash-offer form submitted" in lead["notes"]
    assert "Call after 5pm" in lead["notes"]
    # Completion must not disturb queue routing or pipeline state.
    assert lead["list_id"] == "prospect-facebook-list"
    assert lead["kanban_stage"] == "Ingested"
    assert lead["lead_source"] == "Facebook"
    # Mandatory-tier completion alert, deduped per lead.
    assert len(db.notifications) == 1
    assert db.notifications[0]["event_type"] == "lead.property_completed"
    assert db.notifications[0]["entity_id"] == "lead-1"


async def _real_address_is_never_clobbered():
    db = make_db_with_operator()
    db.add_lead("lead-1", address="1 Existing St", owner_email="old@example.com")
    service = LeadService(db)

    result = await service.signup_lead(
        full_name="Jane Seller",
        phone=PHONE,
        address="2 Other Ave",
        organization_id=ORG,
    )

    lead = db.leads["lead-1"]
    assert result["matched"] is True
    assert lead["address"] == "1 Existing St"  # verified value kept
    assert lead["owner_email"] == "old@example.com"  # existing email kept
    assert "Website-submitted address differs from record: 2 Other Ave" in lead["notes"]
    assert len(db.notifications) == 1


async def _replay_is_idempotent():
    db = make_db_with_operator()
    db.add_lead("lead-1")
    service = LeadService(db)

    await service.signup_lead(
        full_name="Jane Seller", phone=PHONE,
        address="123 Main St", email="jane@example.com", organization_id=ORG,
    )
    notes_after_first = db.leads["lead-1"]["notes"]

    result = await service.signup_lead(
        full_name="Jane Seller", phone=PHONE,
        address="123 Main St", email="jane@example.com", organization_id=ORG,
    )

    assert result["matched"] is True
    assert db.leads["lead-1"]["notes"] == notes_after_first  # no duplicate note
    assert len(db.notifications) == 1  # dedupe key suppressed the replay


async def _short_phone_cannot_match_is_treated_as_new():
    db = make_db_with_operator()
    db.add_lead("lead-1", owner_phone="123")  # <10 digits, unmatchable
    service = LeadService(db)

    result = await service.signup_lead(
        full_name="Jane Seller", phone="(314) 555-9999",
        address="9 New Rd", organization_id=ORG,
    )

    assert result["matched"] is False
    assert db.leads["lead-1"]["address"] == ADDRESS_FALLBACK


# ═════════════════════════════════════════════════════════════════════════════
# No match -> new Website lead
# ═════════════════════════════════════════════════════════════════════════════


async def _no_match_creates_website_lead():
    db = make_db_with_operator()
    service = LeadService(db)

    result = await service.signup_lead(
        full_name="  Jane Seller  ",
        phone=PHONE,
        address="123 Main St",
        email="JANE@Example.com",
        notes="Roof needs work",
        organization_id=ORG,
    )

    assert result["matched"] is False
    assert result["kanban_stage"] == "Ingested"
    lead = db.leads[result["lead_id"]]
    assert lead["address"] == "123 Main St"
    assert lead["owner_name"] == "Jane Seller"
    assert lead["owner_phone"] == PHONE
    assert lead["owner_email"] == "jane@example.com"
    assert lead["lead_source"] == "Website"
    assert lead["kanban_stage"] == "Ingested"
    assert lead["notes"] == "Roof needs work"
    assert lead["organization_id"] == ORG
    # Optional-tier catch-all alert.
    assert [n["event_type"] for n in db.notifications] == ["lead.ingested"]


# ═════════════════════════════════════════════════════════════════════════════
# Second SMS alert: address completion for a Meta lead
# ═════════════════════════════════════════════════════════════════════════════


class _FakeTwilio:
    """Captures send_sms_async calls without touching the network."""

    def __init__(self):
        self.sent: list[tuple[str, str]] = []

    async def send_sms_async(self, *, to, body, client=None):
        self.sent.append((to, body))
        return f"SM_{len(self.sent)}"


def _patch_twilio(monkey_module):
    """Install a capturing Twilio service; returns (fake, restore)."""
    fake = _FakeTwilio()
    original = monkey_module.get_twilio_service
    monkey_module.get_twilio_service = lambda: fake
    return fake, (lambda: setattr(monkey_module, "get_twilio_service", original))


async def _completion_texts_address_to_configured_numbers():
    from facebook_leads import alerts as alerts_module

    db = make_db_with_operator()
    db.add_lead("lead-1", notes="Condition: Needs work")
    db.org_sms_numbers = json.dumps(["5555555555"])
    service = LeadService(db)

    fake, restore = _patch_twilio(alerts_module)
    try:
        await service.signup_lead(
            full_name="Jane Seller", phone=PHONE,
            address="123 Main St, Saint Louis, MO", organization_id=ORG,
        )
    finally:
        restore()

    assert [to for to, _ in fake.sent] == ["5555555555"]
    body = fake.sent[0][1]
    assert body.startswith("Facebook Lead Address Received")
    assert "Name: Jane Seller" in body
    assert "Address: 123 Main St, Saint Louis, MO" in body


async def _replayed_completion_sends_no_second_text():
    from facebook_leads import alerts as alerts_module

    db = make_db_with_operator()
    db.add_lead("lead-1")
    db.org_sms_numbers = json.dumps(["5555555555"])
    service = LeadService(db)

    fake, restore = _patch_twilio(alerts_module)
    try:
        await service.signup_lead(
            full_name="Jane Seller", phone=PHONE,
            address="123 Main St", organization_id=ORG,
        )
        await service.signup_lead(
            full_name="Jane Seller", phone=PHONE,
            address="123 Main St", organization_id=ORG,
        )
    finally:
        restore()

    # The replay short-circuits before the SMS path: exactly one text.
    assert len(fake.sent) == 1


async def _non_facebook_match_sends_no_address_text():
    from facebook_leads import alerts as alerts_module

    db = make_db_with_operator()
    db.add_lead("lead-1", facebook_lead_id=None, lead_source="Zillow")
    db.org_sms_numbers = json.dumps(["5555555555"])
    service = LeadService(db)

    fake, restore = _patch_twilio(alerts_module)
    try:
        await service.signup_lead(
            full_name="Jane Seller", phone=PHONE,
            address="123 Main St", organization_id=ORG,
        )
    finally:
        restore()

    assert fake.sent == []


# ═════════════════════════════════════════════════════════════════════════════
# Router surface
# ═════════════════════════════════════════════════════════════════════════════


async def _router_returns_201_response_model():
    db = make_db_with_operator()
    db.add_lead("lead-1", notes="Condition: Needs work")
    request = FakeRequest(db)

    with env({"FACEBOOK_ORGANIZATION_ID": ORG}):
        response = await signup_lead(
            request,
            LeadSignupRequest(
                full_name="Jane Seller",
                phone=PHONE,
                address="123 Main St",
                email="jane@example.com",
            ),
            _limited=None,
        )

    assert response.matched is True
    assert response.lead_id == "lead-1"
    assert response.address == "123 Main St"
    assert response.kanban_stage == "Ingested"


async def _schema_normalizes_and_rejects_missing_address():
    data = LeadSignupRequest(
        full_name="  Jane  ", phone=" 314-555-1234 ",
        address=" 123 Main St ", email=" A@B.com ",
    )
    assert data.full_name == "Jane"
    assert data.phone == "314-555-1234"
    assert data.address == "123 Main St"
    assert data.email == "a@b.com"

    try:
        LeadSignupRequest(full_name="Jane", phone="3145551234", address="")
    except Exception:
        return
    raise AssertionError("expected validation error for a blank address")


# ═════════════════════════════════════════════════════════════════════════════
# Sync wrappers (pytest.ini runs asyncio_mode=auto)
# ═════════════════════════════════════════════════════════════════════════════


def test_phone_match_fills_sentinel_address():
    import asyncio

    asyncio.run(_phone_match_fills_sentinel_address())


def test_real_address_is_never_clobbered():
    import asyncio

    asyncio.run(_real_address_is_never_clobbered())


def test_replay_is_idempotent():
    import asyncio

    asyncio.run(_replay_is_idempotent())


def test_short_phone_cannot_match_is_treated_as_new():
    import asyncio

    asyncio.run(_short_phone_cannot_match_is_treated_as_new())


def test_no_match_creates_website_lead():
    import asyncio

    asyncio.run(_no_match_creates_website_lead())


def test_completion_texts_address_to_configured_numbers():
    import asyncio

    asyncio.run(_completion_texts_address_to_configured_numbers())


def test_replayed_completion_sends_no_second_text():
    import asyncio

    asyncio.run(_replayed_completion_sends_no_second_text())


def test_non_facebook_match_sends_no_address_text():
    import asyncio

    asyncio.run(_non_facebook_match_sends_no_address_text())


def test_router_returns_201_response_model():
    import asyncio

    asyncio.run(_router_returns_201_response_model())


def test_schema_normalizes_and_rejects_missing_address():
    import asyncio

    asyncio.run(_schema_normalizes_and_rejects_missing_address())
