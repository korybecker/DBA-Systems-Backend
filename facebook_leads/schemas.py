"""
backend/facebook_leads/schemas.py

Constants and Pydantic models for Meta/Facebook Lead Ads intake.

Implements the A3 phase of the A-series
(.kilo/tasks/A3-facebook-leadgen-webhook-ingress.md), which follows the Meta
leadgen webhook contract documented in that task's §2 and the product
decisions locked by the A0 overview (leads land in `Ingested` +
`prospect-facebook-list`; duplicates merge rather than overwrite; notes live
in `leads.notes`).

Vocabulary rule (root AGENTS.md): the well-known list id
`FACEBOOK_LIST_ID` mirrors the seed in backend/db/connection.py,
backend/db/seed.py, and the frontend's `client.ts` constant. Change them
together.
"""

from __future__ import annotations

from typing import Optional

from pydantic import BaseModel, Field

from core.models import ADDRESS_FALLBACK as ADDRESS_FALLBACK

# Graph API version — bump deliberately, never implicitly. A version bump is a
# contract change for the leadgen field retrieval endpoint.
GRAPH_API_VERSION = "v26.0"

# Attribution written to leads.lead_source (free text; drives the Source column
# and analytics). Mirrors frontend LEAD_SOURCES (A1).
FACEBOOK_SOURCE = "Facebook"

# Speed-to-lead drop point (A0 locked decision 1). Mirrors the seeded system
# list and the frontend FACEBOOK_LIST_ID constant.
FACEBOOK_LIST_ID = "prospect-facebook-list"


class GraphLeadField(BaseModel):
    """One `field_data` entry returned by the Graph lead endpoint."""

    name: str = Field(..., description="Form-generated question slug (not a stable label)")
    values: list[str] = Field(default_factory=list, description="Answer values; first is used")


class GraphLead(BaseModel):
    """
    The Graph `GET /{leadgen_id}` response, parsed defensively.

    Meta omits keys for questions/settings the form does not use, so every
    optional field defaults to None. The raw dict is what the service persists
    into `leads.facebook_field_data` (unmatched answers must never be lost).
    """

    id: str = Field(..., description="Meta leadgen id")
    created_time: Optional[str] = Field(None, description="Submission time (ISO 8601, Meta-supplied)")
    ad_id: Optional[str] = Field(None, description="Originating Meta ad id")
    ad_name: Optional[str] = Field(None, description="Originating Meta ad name (human-readable ad copy label)")
    adset_id: Optional[str] = Field(None, description="Originating Meta ad set id")
    adset_name: Optional[str] = Field(None, description="Originating Meta ad set name")
    form_id: Optional[str] = Field(None, description="Originating Meta lead form id")
    field_data: list[GraphLeadField] = Field(
        default_factory=list, description="Form answers as name/value pairs"
    )


class MappedLeadFields(BaseModel):
    """
    Form answers mapped onto lead columns, plus the retained raw field_data.

    Normalized-name substring matching (A3 §3.2d) maps form-generated question
    slugs onto these targets. Unmatched answers survive in `field_data`.
    """

    address: Optional[str] = Field(None, description="Physical/street/property address answer")
    owner_name: Optional[str] = Field(None, description="Full seller name (leads have no first/last split)")
    owner_phone: Optional[str] = Field(None, description="Phone or mobile answer")
    owner_email: Optional[str] = Field(None, description="Email answer")
    condition: Optional[str] = Field(None, description="Property condition answer")
    timeline: Optional[str] = Field(None, description="Closing timeline / selling urgency answer")
    occupancy: Optional[str] = Field(None, description="Occupancy / tenant answer")
    field_data: list[dict] = Field(
        default_factory=list, description="Raw Graph field_data, persisted verbatim"
    )


class WebhookAck(BaseModel):
    """Fast ACK returned to Meta; a non-2xx (or slow) response triggers retries."""

    status: str = Field("ok", description="Always 'ok' — the ACK is unconditional")
