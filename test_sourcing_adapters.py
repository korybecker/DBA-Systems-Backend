"""
backend/test_sourcing_adapters.py

Adapter unit tests (S1 §5): every adapter is exercised against a saved fixture
payload — no live network. Asserts normalization, ZIP filtering at the source,
phone extraction, and the AdapterUnavailable contract for UI-only sources.
"""

from __future__ import annotations

import asyncio
import json
from pathlib import Path

import httpx
import pytest

from core.phone import phone_key
from sourcing.adapters.al_genconbd import AlGenconbdAdapter, parse_roster_csv
from sourcing.adapters.base import AdapterUnavailable, Market, SourcedContact, synthetic_address
from sourcing.adapters.ga_agr_licenses import GaAgrLicensesAdapter, parse_export_csv
from sourcing.adapters.nashville_permits import NashvillePermitsAdapter, extract_phone
from sourcing.adapters.oh_ocilb_rosters import OhOcilbRostersAdapter, parse_roster_csv as parse_oh_roster

FIXTURES = Path(__file__).parent / "sourcing" / "adapters" / "fixtures"


def _fixture_text(name: str) -> str:
    return (FIXTURES / name).read_text(encoding="utf-8")


def _client(handler) -> httpx.AsyncClient:
    return httpx.AsyncClient(transport=httpx.MockTransport(handler))


def _run(coro):
    return asyncio.run(coro)


# ─────────────────────────────────────────────────────────────────────────────
# Nashville permits (ArcGIS)
# ─────────────────────────────────────────────────────────────────────────────


def test_nashville_fixture_extracts_poc_phone():
    payload = json.loads(_fixture_text("nashville_permits.json"))

    async def run():
        async with _client(lambda request: httpx.Response(200, json=payload)) as client:
            return await NashvillePermitsAdapter().fetch(
                Market(city="Nashville", state="TN"), zip_codes=None, client=client
            )

    contacts = _run(run())
    assert len(contacts) == 3
    assert [contact.phone for contact in contacts] == [
        "615-687-4165",
        "615-969-1432",
        None,
    ]
    assert contacts[0].business_name == "TRI STAR TRANSPORT LLC"
    assert contacts[0].street == "4501 HARDING PIKE"
    assert contacts[0].zip_code == "37205"
    assert contacts[0].lead_source == "Permit"
    assert contacts[0].kind == "business"
    assert contacts[0].source_slug == "nashville_permits"


def test_nashville_zip_filter_is_applied_at_the_source():
    payload = json.loads(_fixture_text("nashville_permits.json"))
    seen_where: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        where = request.url.params.get("where", "")
        seen_where.append(where)
        features = [
            feature
            for feature in payload["features"]
            if feature["attributes"]["ZIP"] == "37205"
        ]
        return httpx.Response(200, json={"features": features})

    async def run():
        async with _client(handler) as client:
            return await NashvillePermitsAdapter().fetch(
                Market(city="Nashville", state="TN"),
                zip_codes={"37205"},
                client=client,
            )

    contacts = _run(run())
    assert len(contacts) == 1
    assert contacts[0].zip_code == "37205"
    assert seen_where and "ZIP IN ('37205')" in seen_where[0]


def test_nashville_pages_until_a_short_page():
    offsets: list[int] = []

    def handler(request: httpx.Request) -> httpx.Response:
        offset = int(request.url.params.get("resultOffset", "0"))
        offsets.append(offset)
        count = 1000 if offset == 0 else 1
        start = offset
        features = [
            {
                "attributes": {
                    "Address": f"{index} PAGE ST",
                    "City": "NASHVILLE",
                    "State": "TN",
                    "ZIP": "37201",
                    "Contact": f"BIZ {index}",
                    "Purpose": "no phone here",
                }
            }
            for index in range(start, start + count)
        ]
        return httpx.Response(200, json={"features": features, "exceededTransferLimit": offset == 0})

    async def run():
        async with _client(handler) as client:
            return await NashvillePermitsAdapter().fetch(
                Market(city="Nashville", state="TN"), zip_codes=None, client=client
            )

    contacts = _run(run())
    assert len(contacts) == 1001
    assert offsets == [0, 1000]


def test_nashville_unreadable_payload_raises_unavailable():
    async def run():
        async with _client(lambda request: httpx.Response(200, json={"error": {"code": 500}})) as client:
            await NashvillePermitsAdapter().fetch(
                Market(city="Nashville", state="TN"), zip_codes=None, client=client
            )

    with pytest.raises(AdapterUnavailable):
        _run(run())


def test_nashville_http_failure_raises_unavailable():
    async def run():
        async with _client(lambda request: httpx.Response(503, text="down")) as client:
            await NashvillePermitsAdapter().fetch(
                Market(city="Nashville", state="TN"), zip_codes=None, client=client
            )

    with pytest.raises(AdapterUnavailable):
        _run(run())


def test_nashville_network_error_raises_unavailable():
    def handler(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("boom", request=request)

    async def run():
        async with _client(handler) as client:
            await NashvillePermitsAdapter().fetch(
                Market(city="Nashville", state="TN"), zip_codes=None, client=client
            )

    with pytest.raises(AdapterUnavailable):
        _run(run())


def test_extract_phone_ignores_long_digit_runs():
    assert extract_phone("POC: Joel Carden 615-969-1432") == "615-969-1432"
    assert extract_phone("Permit 2023074927 has no contact") is None
    assert extract_phone("email only, no number") is None


# ─────────────────────────────────────────────────────────────────────────────
# Alabama general contractors roster (CSV)
# ─────────────────────────────────────────────────────────────────────────────


def test_alabama_fixture_filters_to_alabama_rows():
    contacts = parse_roster_csv(
        _fixture_text("al_genconbd.csv"),
        market=Market(city=None, state="AL"),
        zip_codes=None,
    )
    assert [contact.business_name for contact in contacts] == [
        "#1 SOUTHEAST PLUMBING LLC",
        "HUNTSVILLE BUILDERS LLC",
        "MONTGOMERY GC INC",
    ]
    assert contacts[0].lead_source == "GC License"
    assert contacts[0].state == "AL"
    assert contacts[0].zip_code == "36360"
    # The blank-phone placeholder must not produce a dialable number.
    assert phone_key(contacts[2].phone) is None


def test_alabama_city_filter():
    contacts = parse_roster_csv(
        _fixture_text("al_genconbd.csv"),
        market=Market(city="Huntsville", state="AL"),
        zip_codes=None,
    )
    assert [contact.business_name for contact in contacts] == ["HUNTSVILLE BUILDERS LLC"]


def test_alabama_zip_filter():
    contacts = parse_roster_csv(
        _fixture_text("al_genconbd.csv"),
        market=Market(city=None, state="AL"),
        zip_codes={"35801"},
    )
    assert [contact.business_name for contact in contacts] == ["HUNTSVILLE BUILDERS LLC"]


def test_alabama_bom_is_tolerated():
    contacts = parse_roster_csv(
        "\ufeff" + _fixture_text("al_genconbd.csv"),
        market=Market(city=None, state="AL"),
        zip_codes=None,
    )
    assert len(contacts) == 3


def test_alabama_fetch_decodes_bom_bytes():
    body = _fixture_text("al_genconbd.csv").encode("utf-8-sig")

    async def run():
        async with _client(lambda request: httpx.Response(200, content=body)) as client:
            return await AlGenconbdAdapter().fetch(
                Market(city=None, state="AL"), zip_codes=None, client=client
            )

    contacts = _run(run())
    assert len(contacts) == 3


def test_alabama_http_failure_raises_unavailable():
    async def run():
        async with _client(lambda request: httpx.Response(500, text="down")) as client:
            await AlGenconbdAdapter().fetch(
                Market(city=None, state="AL"), zip_codes=None, client=client
            )

    with pytest.raises(AdapterUnavailable):
        _run(run())


# ─────────────────────────────────────────────────────────────────────────────
# Georgia agriculture (UI-only export)
# ─────────────────────────────────────────────────────────────────────────────


def test_georgia_fixture_parses_export_rows():
    contacts = parse_export_csv(
        _fixture_text("ga_agr_licenses.csv"),
        market=Market(city=None, state="GA"),
        zip_codes=None,
    )
    assert [contact.business_name for contact in contacts] == [
        "PEACHTREE BUILDERS LLC",
        "SAVANNAH HOMES INC",
    ]
    assert phone_key(contacts[0].phone) == "4045550142"
    assert contacts[0].lead_source == "Contractor License"


def test_georgia_fetch_reports_ui_only_export_as_unavailable():
    async def run():
        async with _client(lambda request: httpx.Response(200, text="")) as client:
            await GaAgrLicensesAdapter().fetch(
                Market(city=None, state="GA"), zip_codes=None, client=client
            )

    with pytest.raises(AdapterUnavailable):
        _run(run())


# ─────────────────────────────────────────────────────────────────────────────
# Ohio OCILB (UI-only postback, unverified phone column)
# ─────────────────────────────────────────────────────────────────────────────


def test_ohio_fixture_parses_roster_rows():
    contacts = parse_oh_roster(
        _fixture_text("oh_ocilb_rosters.csv"),
        market=Market(city=None, state="OH"),
        zip_codes=None,
    )
    assert [contact.business_name for contact in contacts] == [
        "COLUMBUS ELECTRIC LLC",
        "AKRON PLUMBING CO",
    ]
    assert contacts[0].city == "COLUMBUS"


def test_ohio_fetch_reports_postback_flow_as_unavailable():
    async def run():
        async with _client(lambda request: httpx.Response(200, text="")) as client:
            await OhOcilbRostersAdapter().fetch(
                Market(city=None, state="OH"), zip_codes=None, client=client
            )

    with pytest.raises(AdapterUnavailable):
        _run(run())


def test_ohio_adapter_does_not_claim_phone_completeness():
    assert OhOcilbRostersAdapter.includes_phone is False


# ─────────────────────────────────────────────────────────────────────────────
# Synthetic address
# ─────────────────────────────────────────────────────────────────────────────


def _contact(**overrides) -> SourcedContact:
    values = {
        "business_name": "ACME LLC",
        "owner_name": None,
        "phone": None,
        "email": None,
        "street": None,
        "city": "Nashville",
        "state": "TN",
        "zip_code": "37201",
        "source_slug": "test",
        "source_url": None,
        "lead_source": "Permit",
        "kind": "business",
    }
    values.update(overrides)
    return SourcedContact(**values)


def test_synthetic_address_composes_street():
    contact = _contact(street="123 Main St")
    assert synthetic_address(contact) == "123 Main St, Nashville, TN 37201"


def test_synthetic_address_falls_back_to_name_and_city():
    assert synthetic_address(_contact()) == "ACME LLC, Nashville, TN 37201"


def test_synthetic_address_is_never_empty():
    empty = _contact(business_name=None)
    assert synthetic_address(empty) == "Nashville, TN 37201"
