"""
backend/test_facebook_leads.py

Tests for the Meta/Facebook Lead Ads webhook ingress (A3):

- GET handshake: exact-body hub.challenge echo, 403 on bad mode/token, 500
  (fail-closed) when FACEBOOK_VERIFY_TOKEN is unset.
- POST signature: valid HMAC -> ACK, tampered body / bad header -> 403,
  secret unset -> ACK still happens (dev/mock mode).
- Field mapping: new lead columns, address fallback, unmatched answers kept in
  facebook_field_data, notes qualification lines.
- Idempotency: replays create one row and one notification.
- Duplicate re-engagement: no contact overwrite, notes appended, requeued to
  the speed-to-lead list, re-engagement notification with a leadgen-scoped
  entity_id.
- Tenant scope: get_lead_by_phone never merges across organizations.
- Batch resilience: one Graph failure does not block the other entries; the
  ACK is unaffected.
- Mock mode: no token -> no network call, no DB write.

Runs against the in-memory fake DB (repo convention: pytest-style at the
backend root, no live Postgres) and an injected fake Graph fetcher.
"""

import asyncio
import hashlib
import hmac
import json
import os
from contextlib import contextmanager
from datetime import datetime, timezone
from types import SimpleNamespace

from fastapi import HTTPException

from facebook_leads import service as service_module
from facebook_leads.schemas import (
    ADDRESS_FALLBACK,
    FACEBOOK_LIST_ID,
    FACEBOOK_SOURCE,
)
from facebook_leads.router import receive_webhook, verify_webhook
from facebook_leads.service import (
    FacebookLeadService,
    resolve_organization_id,
)
from leads.service import LeadService

# test_apikeys.py calls load_dotenv(), which pulls production-side Facebook
# credentials out of backend/.env during collection. Make the Facebook tests
# hermetic: no token unless a test explicitly sets one.
for _var in (
    "FACEBOOK_ACCESS_TOKEN",
    "FACEBOOK_APP_SECRET",
    "FACEBOOK_VERIFY_TOKEN",
    "FACEBOOK_PAGE_ID",
    "FACEBOOK_ORGANIZATION_ID",
):
    os.environ.pop(_var, None)

ORG = "org-1"
PHONE = "(314) 555-1234"


# ═════════════════════════════════════════════════════════════════════════════
# Embedded field_data samples (mirrors Meta's form-generated question slugs)
# ═════════════════════════════════════════════════════════════════════════════

BASIC_FIELDS = [
    {"name": "full_name", "values": ["Jane Seller"]},
    {"name": "phone_number", "values": [PHONE]},
    {"name": "email", "values": ["jane@example.com"]},
    {"name": "property_address", "values": ["123 Main St, Saint Louis, MO"]},
    {"name": "condition_question", "values": ["Needs work"]},
    {"name": "selling_timeline", "values": ["30 days"]},
    {"name": "is_the_property_occupied", "values": ["Tenant occupied"]},
]


def graph_lead(
    leadgen_id, *, fields=None, form_id="form-1", ad_id="ad-1",
    adset_id="adset-1", adset_name="AL/GA Ad Set 1", ad_name="stress_1",
):
    return {
        "id": leadgen_id,
        "created_time": "2026-09-15T12:00:00+0000",
        "ad_id": ad_id,
        "ad_name": ad_name,
        "adset_id": adset_id,
        "adset_name": adset_name,
        "form_id": form_id,
        "field_data": fields if fields is not None else list(BASIC_FIELDS),
    }


def entry(leadgen_id, **overrides):
    value = {
        "leadgen_id": leadgen_id,
        "page_id": "page-1",
        "form_id": "form-1",
        "ad_id": "ad-1",
        "adgroup_id": "adset-1",
        "created_time": 1757937600,
    }
    value.update(overrides)
    return value


def payload(*entries):
    return {"object": "page", "entry": [{"id": "page-1", "changes": [
        {"field": "leadgen", "value": e} for e in entries
    ]}]}


@contextmanager
def env(**overrides):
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


class _NullTransaction:
    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        return False


class FakeDB:
    def __init__(self):
        self.leads: dict[str, dict] = {}
        self.notifications: list[dict] = []
        self.operators: dict[str, dict] = {}
        self.prefs: dict[tuple, int] = {}
        # organizations.facebook_lead_sms_numbers (migration 041). Empty by
        # default so SMS alerts stay off unless a test opts in.
        self.org_sms_numbers = "[]"

    # ── fixtures ────────────────────────────────────────────────────────────

    def add_operator(self, op_id, *, org=ORG, role="admin", active=True):
        self.operators[op_id] = {
            "id": op_id, "organization_id": org, "role": role,
            "is_active": 1 if active else 0, "deleted_at": None,
        }

    def add_lead(self, lead_id, **fields):
        row = {
            "id": lead_id, "address": "1 Existing St", "owner_name": None,
            "owner_phone": None, "owner_email": None, "notes": None,
            "list_id": "prospect-no-answer-list", "kanban_stage": "Prospect",
            "lead_source": "Zillow", "facebook_lead_id": None,
            "facebook_form_id": None, "facebook_ad_id": None,
            "facebook_adset_id": None, "facebook_adset_name": None,
            "facebook_ad_name": None, "facebook_field_data": None,
            "deleted_at": None,
            "organization_id": ORG,
            "created_at": datetime.now(timezone.utc).isoformat(),
        }
        row.update(fields)
        self.leads[lead_id] = row

    # ── helpers ─────────────────────────────────────────────────────────────

    @staticmethod
    def _digits(value):
        return "".join(ch for ch in (value or "") if ch.isdigit())

    def _find_lead(self, lead_id):
        return self.leads.get(lead_id)

    # ── asyncpg surface ─────────────────────────────────────────────────────

    async def fetchrow(self, query, *params):
        q = " ".join(query.split())
        if "SELECT id FROM leads WHERE facebook_lead_id = $1" in q:
            for row in self.leads.values():
                if row.get("facebook_lead_id") == params[0]:
                    return {"id": row["id"]}
            return None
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
            key = (None, params[1])
            if key in self.prefs:
                return {"enabled": self.prefs[key]}
            return None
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
        raise AssertionError(f"Unexpected fetch: {q}")

    async def fetchval(self, query, *params):
        raise AssertionError(f"Unexpected fetchval: {query}")

    async def execute(self, query, *params):
        q = " ".join(query.split())
        if "INSERT INTO lead_stage_history" in q:
            # Creation-time funnel row (migration 060); not asserted here.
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
                "facebook_adset_id": None, "facebook_adset_name": None,
                "facebook_ad_name": None, "facebook_field_data": None,
            }
            return "INSERT 0 1"
        if "facebook_field_data = $8" in q:
            (
                notes, fb_id, form_id, ad_id, adset_id, adset_name, ad_name,
                field_data, list_id, owner_email, now, lead_id,
            ) = params
            row = self._find_lead(lead_id)
            row.update({
                "notes": notes, "facebook_lead_id": fb_id,
                "facebook_form_id": form_id, "facebook_ad_id": ad_id,
                "facebook_adset_id": adset_id, "facebook_adset_name": adset_name,
                "facebook_ad_name": ad_name,
                "facebook_field_data": field_data, "list_id": list_id,
                "owner_email": owner_email if owner_email else row.get("owner_email"),
                "updated_at": now,
            })
            return "UPDATE 1"
        if "COALESCE(facebook_form_id, $3)" in q:
            (
                notes, fb_id, form_id, ad_id, adset_id, adset_name, ad_name,
                list_id, now, lead_id,
            ) = params
            row = self._find_lead(lead_id)
            row.update({
                "notes": notes, "facebook_lead_id": fb_id,
                "list_id": list_id, "updated_at": now,
            })
            if not row.get("facebook_form_id"):
                row["facebook_form_id"] = form_id
            if not row.get("facebook_ad_id"):
                row["facebook_ad_id"] = ad_id
            if not row.get("facebook_adset_id"):
                row["facebook_adset_id"] = adset_id
            if not row.get("facebook_adset_name"):
                row["facebook_adset_name"] = adset_name
            if not row.get("facebook_ad_name"):
                row["facebook_ad_name"] = ad_name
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

    def acquire(self):
        return self

    def transaction(self):
        return _NullTransaction()

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        return False


class FakeRequest:
    def __init__(self, db, *, body=b"", headers=None, path="/api/facebook/webhooks/leads"):
        self.app = SimpleNamespace(state=SimpleNamespace(db=db))
        self._body = body
        self.headers = headers or {}
        self.url = SimpleNamespace(path=path)

    async def body(self):
        return self._body


def make_service(db, leads=None):
    async def fetcher(leadgen_id):
        return (leads or {}).get(leadgen_id)

    return FacebookLeadService(db, fetcher=fetcher)


def make_db_with_operator():
    db = FakeDB()
    db.add_operator("op-1", org=ORG)
    return db


# ═════════════════════════════════════════════════════════════════════════════
# 1. GET handshake
# ═════════════════════════════════════════════════════════════════════════════


async def _handshake_success_echoes_challenge():
    request = FakeRequest(FakeDB())
    with env(FACEBOOK_VERIFY_TOKEN="verify-me"):
        response = await verify_webhook(
            request, hub_mode="subscribe", hub_verify_token="verify-me",
            hub_challenge="99887766",
        )
    assert response.status_code == 200
    assert response.body == b"99887766"


async def _handshake_wrong_token_is_403_problem():
    request = FakeRequest(FakeDB())
    with env(FACEBOOK_VERIFY_TOKEN="verify-me"):
        try:
            await verify_webhook(
                request, hub_mode="subscribe", hub_verify_token="nope",
                hub_challenge="1",
            )
        except HTTPException as exc:
            assert exc.status_code == 403
            assert exc.detail["type"] == "https://dba-system.example.com/errors/forbidden"
            assert exc.detail["status"] == 403 and exc.detail["title"]
            return
    raise AssertionError("expected 403 for a wrong verify token")


async def _handshake_unset_token_is_500_internal():
    request = FakeRequest(FakeDB())
    with env(FACEBOOK_VERIFY_TOKEN=None):
        try:
            await verify_webhook(
                request, hub_mode="subscribe", hub_verify_token="anything",
                hub_challenge="1",
            )
        except HTTPException as exc:
            assert exc.status_code == 500
            assert exc.detail["type"] == "https://dba-system.example.com/errors/internal"
            assert exc.detail["status"] == 500
            return
    raise AssertionError("expected a fail-closed 500 when the verify token is unset")


# ═════════════════════════════════════════════════════════════════════════════
# 2. POST signature
# ═════════════════════════════════════════════════════════════════════════════


def _signed(body: bytes, secret: str) -> str:
    return "sha256=" + hmac.new(secret.encode(), body, hashlib.sha256).hexdigest()


async def _valid_signature_acks():
    from starlette.background import BackgroundTasks

    class _FakeResponse:
        def __init__(self, data):
            self._data = data

        def raise_for_status(self):
            pass

        def json(self):
            return self._data

    class _FakeAsyncClient:
        def __init__(self, *args, **kwargs):
            pass

        async def __aenter__(self):
            return self

        async def __aexit__(self, *exc):
            return False

        async def get(self, url, params=None):
            return _FakeResponse(graph_lead(url.rsplit("/", 1)[-1]))

    db = make_db_with_operator()
    body = json.dumps(payload(entry("lg-1"))).encode()
    request = FakeRequest(
        db, body=body,
        headers={"x-hub-signature-256": _signed(body, "app-secret")},
    )
    original = service_module.httpx.AsyncClient
    service_module.httpx.AsyncClient = _FakeAsyncClient
    try:
        with env(
            FACEBOOK_APP_SECRET="app-secret",
            FACEBOOK_ACCESS_TOKEN="test-token",
            FACEBOOK_ORGANIZATION_ID=ORG,
        ):
            tasks = BackgroundTasks()
            ack = await receive_webhook(request, tasks)
            assert ack.status == "ok"
            await tasks()
    finally:
        service_module.httpx.AsyncClient = original
    assert any(lead["facebook_lead_id"] == "lg-1" for lead in db.leads.values())


async def _tampered_body_is_403_problem():
    db = make_db_with_operator()
    body = json.dumps(payload(entry("lg-1"))).encode()
    request = FakeRequest(
        db, body=body,
        headers={"x-hub-signature-256": _signed(b"different", "app-secret")},
    )
    with env(FACEBOOK_APP_SECRET="app-secret"):
        try:
            await receive_webhook(request, _BgTasks())
        except HTTPException as exc:
            assert exc.status_code == 403
            assert exc.detail["type"] == "https://dba-system.example.com/errors/forbidden"
            return
    raise AssertionError("expected 403 for a tampered body")


async def _secret_unset_still_acks():
    from starlette.background import BackgroundTasks

    db = make_db_with_operator()
    body = json.dumps(payload(entry("lg-1"))).encode()
    request = FakeRequest(db, body=body)  # no signature header at all
    with env(
        FACEBOOK_APP_SECRET=None,
        FACEBOOK_ACCESS_TOKEN=None,
        FACEBOOK_ORGANIZATION_ID=ORG,
    ):
        tasks = BackgroundTasks()
        ack = await receive_webhook(request, tasks)
        assert ack.status == "ok"
        # Dev/mock mode: no token, so the background task mock-skips without
        # a DB write or a raised exception.
        await tasks()
    assert db.leads == {}


class _BgTasks:
    """Minimal BackgroundTasks stand-in for error-path tests."""

    def __init__(self):
        self.tasks = []

    def add_task(self, fn, *args, **kwargs):
        self.tasks.append((fn, args, kwargs))


# ═════════════════════════════════════════════════════════════════════════════
# 3. Batch processing
# ═════════════════════════════════════════════════════════════════════════════


async def _two_entries_in_one_post_are_both_processed():
    db = make_db_with_operator()
    service = make_service(db, {
        "lg-1": graph_lead("lg-1"),
        "lg-2": graph_lead("lg-2", form_id="form-2", ad_id="ad-2",
                           fields=[{"name": "phone_number", "values": ["(314) 555-9999"]}]),
    })
    with env(FACEBOOK_ORGANIZATION_ID=ORG):
        await service.process_notification(payload(entry("lg-1"), entry("lg-2")))

    stored = {lead["facebook_lead_id"] for lead in db.leads.values()}
    assert stored == {"lg-1", "lg-2"}
    assert len(db.notifications) == 2


# ═════════════════════════════════════════════════════════════════════════════
# 4. New lead mapping
# ═════════════════════════════════════════════════════════════════════════════


async def _new_lead_lands_in_ingested_facebook_list():
    db = make_db_with_operator()
    service = make_service(db, {"lg-1": graph_lead("lg-1")})
    with env(FACEBOOK_ORGANIZATION_ID=ORG):
        lead_id = await service.ingest_entry(entry("lg-1"), ORG)

    lead = db.leads[lead_id]
    assert lead["kanban_stage"] == "Ingested"
    assert lead["lead_source"] == FACEBOOK_SOURCE
    assert lead["list_id"] == FACEBOOK_LIST_ID
    assert lead["facebook_lead_id"] == "lg-1"
    assert lead["facebook_form_id"] == "form-1"
    assert lead["facebook_ad_id"] == "ad-1"
    assert lead["facebook_adset_id"] == "adset-1"
    assert lead["facebook_adset_name"] == "AL/GA Ad Set 1"
    assert lead["facebook_ad_name"] == "stress_1"
    assert lead["owner_name"] == "Jane Seller"
    assert lead["owner_phone"] == PHONE
    assert lead["owner_email"] == "jane@example.com"
    assert lead["address"] == "123 Main St, Saint Louis, MO"
    assert "Condition: Needs work" in lead["notes"]
    assert "Timeline: 30 days" in lead["notes"]
    assert "Occupancy: Tenant occupied" in lead["notes"]
    raw = json.loads(lead["facebook_field_data"])
    assert {f["name"] for f in raw} == {f["name"] for f in BASIC_FIELDS}
    assert len(db.notifications) == 1
    note = db.notifications[0]
    assert note["event_type"] == "lead.facebook_ingested"
    assert note["entity_type"] == "lead" and note["entity_id"] == lead_id


async def _missing_address_uses_fallback():
    db = make_db_with_operator()
    fields = [{"name": "phone_number", "values": [PHONE]}]
    service = make_service(db, {"lg-1": graph_lead("lg-1", fields=fields)})
    lead_id = await service.ingest_entry(entry("lg-1"), ORG)
    assert db.leads[lead_id]["address"] == ADDRESS_FALLBACK


async def _looking_to_sell_maps_to_timeline():
    db = make_db_with_operator()
    fields = [
        {"name": "phone_number", "values": [PHONE]},
        {"name": "how_soon_are_you_looking_to_sell", "values": ["ASAP"]},
    ]
    service = make_service(db, {"lg-1": graph_lead("lg-1", fields=fields)})
    lead_id = await service.ingest_entry(entry("lg-1"), ORG)
    assert "Timeline: ASAP" in db.leads[lead_id]["notes"]


async def _unmapped_answer_is_retained_in_field_data():
    db = make_db_with_operator()
    fields = list(BASIC_FIELDS) + [
        {"name": "totally_custom_question_xyz", "values": ["custom answer"]}
    ]
    service = make_service(db, {"lg-1": graph_lead("lg-1", fields=fields)})
    lead_id = await service.ingest_entry(entry("lg-1"), ORG)
    raw = json.loads(db.leads[lead_id]["facebook_field_data"])
    assert {"name": "totally_custom_question_xyz", "values": ["custom answer"]} in raw


# ═════════════════════════════════════════════════════════════════════════════
# 5. Replay idempotency
# ═════════════════════════════════════════════════════════════════════════════


async def _replay_produces_one_row_and_one_notification():
    db = make_db_with_operator()
    service = make_service(db, {"lg-1": graph_lead("lg-1")})
    with env(FACEBOOK_ORGANIZATION_ID=ORG):
        first = await service.ingest_entry(entry("lg-1"), ORG)
        second = await service.ingest_entry(entry("lg-1"), ORG)
    assert first == second
    assert len(db.leads) == 1
    assert len(db.notifications) == 1


# ═════════════════════════════════════════════════════════════════════════════
# 6. Duplicate re-engagement
# ═════════════════════════════════════════════════════════════════════════════


async def _duplicate_phone_merges_and_requeues():
    db = make_db_with_operator()
    db.add_lead(
        "lead-existing", owner_name="Original Name", owner_phone=PHONE,
        owner_email="old@example.com", address="9 Old Rd",
        list_id="prospect-no-answer-list", notes="existing note",
    )
    service = make_service(db, {"lg-2": graph_lead("lg-2", form_id="form-2")})
    lead_id = await service.ingest_entry(entry("lg-2"), ORG)

    assert lead_id == "lead-existing"
    assert len(db.leads) == 1
    lead = db.leads["lead-existing"]
    # Contact/property fields are never overwritten by a duplicate.
    assert lead["owner_name"] == "Original Name"
    assert lead["owner_email"] == "old@example.com"
    assert lead["address"] == "9 Old Rd"
    # Notes appended, provenance stamped, requeued off the No-Answer list.
    assert lead["notes"].startswith("existing note\n")
    assert "Duplicate Meta Ad submission on" in lead["notes"]
    assert "from form form-2" in lead["notes"]
    assert lead["facebook_lead_id"] == "lg-2"
    assert lead["facebook_form_id"] == "form-2"
    assert lead["list_id"] == FACEBOOK_LIST_ID
    # Re-engagement notification with a leadgen-scoped entity id.
    assert len(db.notifications) == 1
    note = db.notifications[0]
    assert note["title"] == "Facebook seller re-engaged"
    assert note["entity_id"] == f"lead-existing:reengage:lg-2"


async def _replayed_duplicate_does_not_double_notify():
    db = make_db_with_operator()
    db.add_lead("lead-existing", owner_phone=PHONE)
    service = make_service(db, {"lg-2": graph_lead("lg-2")})
    await service.ingest_entry(entry("lg-2"), ORG)
    # A replayed POST for the same leadgen id is absorbed by the lead-level
    # replay guard before it reaches the notification path.
    await service.ingest_entry(entry("lg-2"), ORG)
    assert len(db.notifications) == 1


# ═════════════════════════════════════════════════════════════════════════════
# 7. Tenant scope
# ═════════════════════════════════════════════════════════════════════════════


async def _get_lead_by_phone_is_org_scoped():
    db = FakeDB()
    db.add_lead("lead-a", owner_phone="(314) 555-1234", organization_id="org-1")
    db.add_lead("lead-b", owner_phone="314-555-1234", organization_id="org-2")
    service = LeadService(db)

    assert (await service.get_lead_by_phone("3145551234", organization_id="org-1"))["id"] == "lead-a"
    assert (await service.get_lead_by_phone("3145551234", organization_id="org-2"))["id"] == "lead-b"
    # Unscoped legacy callers keep matching anything (backwards compatible).
    assert await service.get_lead_by_phone("3145551234") is not None


async def _same_phone_in_another_org_is_not_merged():
    db = make_db_with_operator()
    db.add_lead(
        "lead-other-org", owner_phone=PHONE, organization_id="org-2",
        address="Other Org Address",
    )
    service = make_service(db, {"lg-1": graph_lead("lg-1")})
    lead_id = await service.ingest_entry(entry("lg-1"), ORG)

    assert lead_id != "lead-other-org"
    assert db.leads["lead-other-org"]["facebook_lead_id"] is None
    assert db.leads["lead-other-org"]["notes"] is None
    assert db.leads[lead_id]["organization_id"] == ORG


# ═════════════════════════════════════════════════════════════════════════════
# 8. Batch resilience + mock mode
# ═════════════════════════════════════════════════════════════════════════════


async def _graph_failure_does_not_block_other_entries():
    db = make_db_with_operator()
    service = make_service(db, {"lg-2": graph_lead("lg-2")})  # lg-1 missing
    await service.process_notification(payload(entry("lg-1"), entry("lg-2")), ORG)

    stored = {lead["facebook_lead_id"] for lead in db.leads.values()}
    assert stored == {"lg-2"}


async def _ack_unaffected_by_graph_failure():
    from starlette.background import BackgroundTasks

    db = make_db_with_operator()
    body = json.dumps(payload(entry("lg-1"))).encode()
    request = FakeRequest(db, body=body)
    with env(FACEBOOK_APP_SECRET=None, FACEBOOK_ORGANIZATION_ID=ORG):
        tasks = BackgroundTasks()
        ack = await receive_webhook(request, tasks)
        assert ack.status == "ok"
        await tasks()  # no exception escapes into the ACK path
    assert db.leads == {}


async def _unset_token_is_mock_mode_no_network_no_write():
    db = make_db_with_operator()

    class _BoomClient:
        def __init__(self, *args, **kwargs):
            raise AssertionError("network call attempted in mock mode")

    original = service_module.httpx.AsyncClient
    service_module.httpx.AsyncClient = _BoomClient
    try:
        service = FacebookLeadService(db)  # default Graph fetcher
        with env(FACEBOOK_ACCESS_TOKEN=None):
            result = await service.ingest_entry(entry("lg-1"), ORG)
    finally:
        service_module.httpx.AsyncClient = original

    assert result is None
    assert db.leads == {}
    assert db.notifications == []


# ═════════════════════════════════════════════════════════════════════════════
# 9. Outbound SMS alerts (Settings -> Organization)
# ═════════════════════════════════════════════════════════════════════════════


class _FakeTwilio:
    """Captures send_sms_async calls without touching the network."""

    def __init__(self):
        self.sent: list[tuple[str, str]] = []

    async def send_sms_async(self, *, to, body, client=None):
        self.sent.append((to, body))
        return f"SM_{len(self.sent)}"


async def _new_lead_texts_every_configured_number():
    from facebook_leads import alerts as alerts_module

    db = make_db_with_operator()
    db.org_sms_numbers = json.dumps(["5555555555", "4444444444"])
    service = make_service(db, {"lg-1": graph_lead("lg-1")})

    fake = _FakeTwilio()
    original = alerts_module.get_twilio_service
    alerts_module.get_twilio_service = lambda: fake
    try:
        await service.ingest_entry(entry("lg-1"), ORG)
    finally:
        alerts_module.get_twilio_service = original

    assert [to for to, _ in fake.sent] == ["5555555555", "4444444444"]
    body = fake.sent[0][1]
    assert body.startswith("New Facebook Lead")
    # The Instant Form answers are texted (form slugs rendered readably).
    assert "full name: Jane Seller" in body
    assert "phone number: (314) 555-1234" in body
    assert "Form: form-1" in body


async def _no_configured_numbers_sends_nothing():
    from facebook_leads import alerts as alerts_module

    db = make_db_with_operator()  # org_sms_numbers defaults to "[]"
    service = make_service(db, {"lg-1": graph_lead("lg-1")})

    fake = _FakeTwilio()
    original = alerts_module.get_twilio_service
    alerts_module.get_twilio_service = lambda: fake
    try:
        await service.ingest_entry(entry("lg-1"), ORG)
    finally:
        alerts_module.get_twilio_service = original

    assert fake.sent == []


# ═════════════════════════════════════════════════════════════════════════════
# Misc: defensive payload walking + org resolution
# ═════════════════════════════════════════════════════════════════════════════


async def _iter_entries_ignores_foreign_pages_and_malformed_nodes():
    service = FacebookLeadService(FakeDB())
    with env(FACEBOOK_PAGE_ID="page-1"):
        good = service.iter_leadgen_entries(payload(entry("lg-1")))
        foreign = service.iter_leadgen_entries(payload(entry("lg-2", page_id="page-9")))
        wrong_object = service.iter_leadgen_entries({"object": "user", "entry": []})
        malformed = service.iter_leadgen_entries({"object": "page", "entry": [None, 5]})
    assert [e["leadgen_id"] for e in good] == ["lg-1"]
    assert foreign == []
    assert wrong_object == []
    assert malformed == []


def test_resolve_organization_id_defaults_and_override():
    with env(FACEBOOK_ORGANIZATION_ID=None):
        assert resolve_organization_id() == "org-driven-by-assets"
    with env(FACEBOOK_ORGANIZATION_ID="org-x"):
        assert resolve_organization_id() == "org-x"


# ═════════════════════════════════════════════════════════════════════════════
# Sync wrappers (plain pytest, mirrors test_apikeys.py)
# ═════════════════════════════════════════════════════════════════════════════


def test_handshake_success_echoes_challenge():
    asyncio.run(_handshake_success_echoes_challenge())


def test_handshake_wrong_token_is_403_problem():
    asyncio.run(_handshake_wrong_token_is_403_problem())


def test_handshake_unset_token_is_500_internal():
    asyncio.run(_handshake_unset_token_is_500_internal())


def test_valid_signature_acks():
    asyncio.run(_valid_signature_acks())


def test_tampered_body_is_403_problem():
    asyncio.run(_tampered_body_is_403_problem())


def test_secret_unset_still_acks():
    asyncio.run(_secret_unset_still_acks())


def test_two_entries_in_one_post_are_both_processed():
    asyncio.run(_two_entries_in_one_post_are_both_processed())


def test_new_lead_lands_in_ingested_facebook_list():
    asyncio.run(_new_lead_lands_in_ingested_facebook_list())


def test_missing_address_uses_fallback():
    asyncio.run(_missing_address_uses_fallback())


def test_unmapped_answer_is_retained_in_field_data():
    asyncio.run(_unmapped_answer_is_retained_in_field_data())


def test_looking_to_sell_maps_to_timeline():
    asyncio.run(_looking_to_sell_maps_to_timeline())


def test_replay_produces_one_row_and_one_notification():
    asyncio.run(_replay_produces_one_row_and_one_notification())


def test_duplicate_phone_merges_and_requeues():
    asyncio.run(_duplicate_phone_merges_and_requeues())


def test_replayed_duplicate_does_not_double_notify():
    asyncio.run(_replayed_duplicate_does_not_double_notify())


def test_get_lead_by_phone_is_org_scoped():
    asyncio.run(_get_lead_by_phone_is_org_scoped())


def test_same_phone_in_another_org_is_not_merged():
    asyncio.run(_same_phone_in_another_org_is_not_merged())


def test_graph_failure_does_not_block_other_entries():
    asyncio.run(_graph_failure_does_not_block_other_entries())


def test_ack_unaffected_by_graph_failure():
    asyncio.run(_ack_unaffected_by_graph_failure())


def test_unset_token_is_mock_mode_no_network_no_write():
    asyncio.run(_unset_token_is_mock_mode_no_network_no_write())


def test_iter_entries_ignores_foreign_pages_and_malformed_nodes():
    asyncio.run(_iter_entries_ignores_foreign_pages_and_malformed_nodes())


def test_new_lead_texts_every_configured_number():
    asyncio.run(_new_lead_texts_every_configured_number())


def test_no_configured_numbers_sends_nothing():
    asyncio.run(_no_configured_numbers_sends_nothing())


if __name__ == "__main__":
    for name, value in sorted(globals().items()):
        if name.startswith("test_") and callable(value):
            value()
            print(f"PASS: {name}")
    print("\nALL FACEBOOK LEAD SCENARIOS PASSED")
