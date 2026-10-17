"""
backend/test_sourcing_registry.py

Registry eligibility (S1 §4 + Fix 1): state/city/destination matching and the
`includes_phone or include_paid` rule that keeps phoneless adapters unscraped in
free-only mode.
"""

from __future__ import annotations

import unittest

from sourcing.adapters.base import Market
from sourcing.adapters.registry import REGISTRY, eligible_adapters
from sourcing.service import eligible_adapter_infos


def _slugs(market: Market, destination: str = "buyer", include_paid: bool = False):
    return [adapter.slug for adapter in eligible_adapters(market, destination, include_paid)]


class RegistryEligibilityTests(unittest.TestCase):
    def test_v1_registry_contains_the_four_adapters(self):
        assert set(REGISTRY) == {
            "al_genconbd",
            "ga_agr_licenses",
            "oh_ocilb_rosters",
            "nashville_permits",
        }

    def test_adapter_contract_fields_are_declared(self):
        for slug, adapter in REGISTRY.items():
            assert adapter.slug == slug
            assert adapter.tier in ("free", "paid")
            assert adapter.states
            assert isinstance(adapter.has_zip, bool)
            assert isinstance(adapter.includes_phone, bool)
            assert adapter.destinations
            assert adapter.destinations <= {"prospect", "buyer", "agent"}

    def test_nashville_matches_only_the_city_scoped_tn_adapter(self):
        assert _slugs(Market(city="Nashville", state="TN")) == ["nashville_permits"]

    def test_tn_whole_state_has_no_adapter(self):
        # nashville_permits is city-scoped; a cityless TN market cannot use it.
        assert _slugs(Market(city=None, state="TN")) == []

    def test_city_is_case_insensitive(self):
        assert _slugs(Market(city="nashville", state="tn")) == ["nashville_permits"]

    def test_alabama_statewide(self):
        assert _slugs(Market(city=None, state="AL")) == ["al_genconbd"]

    def test_georgia_statewide(self):
        assert _slugs(Market(city=None, state="GA")) == ["ga_agr_licenses"]

    def test_ohio_is_included_in_free_only_mode(self):
        # Verified live: the OCILB roster CSV carries Company Phone
        # (6,783 / 10,416 rows), so the adapter declares includes_phone=True.
        assert _slugs(Market(city=None, state="OH")) == ["oh_ocilb_rosters"]

    def test_ohio_is_included_when_paid_enrichment_is_enabled(self):
        assert _slugs(Market(city=None, state="OH"), include_paid=True) == [
            "oh_ocilb_rosters"
        ]

    def test_destination_must_be_supported(self):
        assert _slugs(Market(city="Nashville", state="TN"), destination="prospect") == []
        assert _slugs(Market(city="Nashville", state="TN"), destination="agent") == []

    def test_unknown_market_has_no_adapters(self):
        assert _slugs(Market(city=None, state="CA")) == []

    def test_adapter_info_projection_is_registry_only(self):
        infos = eligible_adapter_infos("TN", "Nashville", "buyer", False)
        assert infos == [
            {
                "slug": "nashville_permits",
                "tier": "free",
                "includes_phone": True,
                "has_zip": True,
            }
        ]

    def test_adapter_info_projection_normalizes_state(self):
        infos = eligible_adapter_infos("al", None, "buyer", False)
        assert [info["slug"] for info in infos] == ["al_genconbd"]
