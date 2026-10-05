"""
backend/test_ad_creatives.py

Tests for the Meta ad-creative attribution resolver and the Lead Detail
ad-creative streaming endpoint.

- Resolver: video ad sets by Meta id and by name; static default and the
  ad-name-keyword variants; no attribution -> None; content types.
- LeadResponse: a Facebook lead's stored attribution is resolved into
  ad_creative_media_type/label; non-Facebook and unattributed leads stay None.
- Endpoint: streams the resolved asset with the right media type, and returns
  RFC 7807 404 for a non-Facebook lead or a missing object.

Runs against an inline fake DB (repo convention: pytest-style at the backend
root, no live Postgres) and the in-memory R2 mock store.
"""

import asyncio
import importlib
from types import SimpleNamespace

import pytest
from fastapi import HTTPException

from core.storage import R2Storage
from facebook_leads.ad_creatives import AdCreative, resolve_ad_creative
from leads.router import get_lead_ad_creative
from leads.schemas import LeadResponse

# `leads/__init__.py` re-exports the APIRouter as `router`, so
# `import leads.router as m` would bind the router object, not the module.
leads_router = importlib.import_module("leads.router")

SWIFTLY_ID = "1639231707800150"
DIVORCE_ID = "1125080193197808"


# ═════════════════════════════════════════════════════════════════════════════
# Resolver
# ═════════════════════════════════════════════════════════════════════════════


def test_none_when_no_attribution():
    assert resolve_ad_creative() is None
    assert resolve_ad_creative(ad_name="", adset_name="  ") is None


def test_video_ad_set_by_id():
    resolved = resolve_ad_creative(adset_id=SWIFTLY_ID)
    assert resolved == AdCreative(
        r2_key="v_SwiftlyWWGeneral.mp4", media_type="video", label="Video ad"
    )
    assert resolved.content_type == "video/mp4"

    divorce = resolve_ad_creative(adset_id=DIVORCE_ID)
    assert divorce.r2_key == "v_DivorceWW.mp4"
    assert divorce.media_type == "video"


def test_video_ad_set_by_name_when_id_absent():
    resolved = resolve_ad_creative(adset_name="AL/GA Videos - DivWW")
    assert resolved.r2_key == "v_DivorceWW.mp4"
    assert resolved.media_type == "video"


def test_video_ad_set_label_uses_display_names():
    resolved = resolve_ad_creative(
        adset_id=SWIFTLY_ID, adset_name="AL/GA Videos - WW General", ad_name="WW Gen A"
    )
    assert resolved.label == "WW Gen A · AL/GA Videos - WW General"


def test_static_variant_by_ad_name_keyword():
    for keyword, key in (
        ("complex", "meta_4x5_ad_complex_1.png"),
        ("headache", "meta_4x5_ad_headache_1.png"),
        ("inherited", "meta_4x5_ad_inherited_1.png"),
        ("divorce", "meta_4x5_ad_divorce_1.png"),
    ):
        resolved = resolve_ad_creative(ad_name=f"4x5 - {keyword} angle")
        assert resolved.r2_key == key, keyword
        assert resolved.media_type == "image"
        assert resolved.content_type == "image/png"


def test_static_default_for_ad_set_one():
    resolved = resolve_ad_creative(adset_name="AL/GA Ad Set 1")
    assert resolved.r2_key == "meta_4x5_ad_stress_1.png"
    assert resolved.media_type == "image"


def test_static_default_for_unknown_ad_set_with_ad_name():
    resolved = resolve_ad_creative(adset_name="Some New Ad Set", ad_name="My Static Ad")
    assert resolved.r2_key == "meta_4x5_ad_stress_1.png"


def test_unknown_nonvideo_ad_set_defaults_to_static():
    resolved = resolve_ad_creative(adset_id="999999", adset_name="Mystery Set")
    assert resolved.r2_key == "meta_4x5_ad_stress_1.png"
    assert resolved.media_type == "image"


# ═════════════════════════════════════════════════════════════════════════════
# LeadResponse resolution
# ═════════════════════════════════════════════════════════════════════════════


def _lead_row(**overrides):
    row = {
        "id": "lead-1",
        "address": "[Address Pending - Meta Lead]",
        "kanban_stage": "Ingested",
        "lead_source": "Facebook",
        "facebook_adset_id": SWIFTLY_ID,
        "facebook_adset_name": "AL/GA Videos - WW General",
        "facebook_ad_name": "WW Gen A",
        "created_at": "2026-09-15T00:00:00+00:00",
        "updated_at": "2026-09-15T00:00:00+00:00",
    }
    row.update(overrides)
    return row


def test_lead_response_resolves_video_creative():
    response = LeadResponse(**_lead_row())
    assert response.ad_creative_media_type == "video"
    assert response.ad_creative_label == "WW Gen A · AL/GA Videos - WW General"


def test_lead_response_static_variant():
    response = LeadResponse(
        **_lead_row(facebook_adset_id=None, facebook_adset_name="AL/GA Ad Set 1",
                    facebook_ad_name="4x5 complex")
    )
    assert response.ad_creative_media_type == "image"


def test_lead_response_none_for_non_facebook():
    response = LeadResponse(
        **_lead_row(lead_source="Zillow", facebook_adset_id=None,
                    facebook_adset_name=None, facebook_ad_name=None)
    )
    assert response.ad_creative_media_type is None
    assert response.ad_creative_label is None


def test_lead_response_none_for_unattributed_facebook():
    response = LeadResponse(
        **_lead_row(facebook_adset_id=None, facebook_adset_name=None,
                    facebook_ad_name=None)
    )
    assert response.ad_creative_media_type is None


# ═════════════════════════════════════════════════════════════════════════════
# Streaming endpoint
# ═════════════════════════════════════════════════════════════════════════════


class _LeadDB:
    def __init__(self, lead):
        self._lead = lead

    async def fetchrow(self, query, *params):
        q = " ".join(query.split())
        if "FROM leads WHERE id = $1" in q:
            return self._lead
        raise AssertionError(f"Unexpected fetchrow: {q}")


class _FakeRequest:
    def __init__(self, db):
        self.app = SimpleNamespace(state=SimpleNamespace(db=db))


def _mock_ad_storage(*keys):
    storage = R2Storage(force_mock=True, bucket="ad-test")
    for key in keys:
        storage._memory[key] = b"asset-bytes"
    return storage


def test_endpoint_streams_resolved_asset(monkeypatch):
    storage = _mock_ad_storage("v_SwiftlyWWGeneral.mp4")
    monkeypatch.setattr(leads_router, "get_ad_storage", lambda: storage)
    request = _FakeRequest(_LeadDB(_lead_row()))

    response = asyncio.run(
        get_lead_ad_creative(request, "lead-1", current_user={"organization_id": None})
    )
    assert response.status_code == 200
    assert response.media_type == "video/mp4"
    assert response.body == b"asset-bytes"


def test_endpoint_404_for_non_facebook_lead(monkeypatch):
    storage = _mock_ad_storage("v_SwiftlyWWGeneral.mp4")
    monkeypatch.setattr(leads_router, "get_ad_storage", lambda: storage)
    request = _FakeRequest(_LeadDB(_lead_row(lead_source="Zillow")))

    with pytest.raises(HTTPException) as exc:
        asyncio.run(
            get_lead_ad_creative(request, "lead-1", current_user={"organization_id": None})
        )
    assert exc.value.status_code == 404


def test_endpoint_404_when_asset_missing(monkeypatch):
    storage = _mock_ad_storage()  # object never written
    monkeypatch.setattr(leads_router, "get_ad_storage", lambda: storage)
    request = _FakeRequest(_LeadDB(_lead_row()))

    with pytest.raises(HTTPException) as exc:
        asyncio.run(
            get_lead_ad_creative(request, "lead-1", current_user={"organization_id": None})
        )
    assert exc.value.status_code == 404
