"""
backend/test_sourcing_schemas.py

Sourcing request validation (S1 §7.2): state normalization, ZIP parsing (so no
adapter ever has to defend its query string), destination vocabulary, and the
list-name/paid-limit guards.
"""

from __future__ import annotations

import pytest
from pydantic import ValidationError

from sourcing.schemas import SourcingJobCreateRequest


def _request(**overrides) -> SourcingJobCreateRequest:
    values = {
        "market_state": "TN",
        "market_city": "Nashville",
        "destination": "buyer",
        "list_name": "Nashville Sourced",
    }
    values.update(overrides)
    return SourcingJobCreateRequest(**values)


def test_state_is_trimmed_and_uppercased():
    assert _request(market_state=" tn ").market_state == "TN"


@pytest.mark.parametrize("bad_state", ["TEN", "T", "1N", "T1", ""])
def test_invalid_states_are_rejected(bad_state):
    with pytest.raises(ValidationError):
        _request(market_state=bad_state)


def test_zip_codes_accept_a_comma_or_space_separated_string():
    data = _request(zip_codes="37201, 37203 37201")
    assert data.zip_codes == ["37201", "37203"]


def test_zip_codes_accept_a_list_and_drop_duplicates():
    data = _request(zip_codes=["37201", "37203", "37201"])
    assert data.zip_codes == ["37201", "37203"]


@pytest.mark.parametrize("bad_zip", ["3720", "372011", "ABC12"])
def test_invalid_zip_codes_are_rejected(bad_zip):
    with pytest.raises(ValidationError):
        _request(zip_codes=[bad_zip])


def test_blank_city_becomes_none():
    assert _request(market_city="   ").market_city is None


def test_blank_list_name_is_rejected():
    with pytest.raises(ValidationError):
        _request(list_name="   ")


def test_destination_only_accepts_the_vocabulary():
    for destination in ("prospect", "buyer", "agent"):
        assert _request(destination=destination).destination == destination
    with pytest.raises(ValidationError):
        _request(destination="seller")


def test_negative_enrich_limit_is_rejected():
    with pytest.raises(ValidationError):
        _request(max_enrich_limit=-1)


def test_include_paid_defaults_to_false():
    assert _request().include_paid is False
