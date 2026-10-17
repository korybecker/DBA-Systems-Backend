"""
backend/sourcing/schemas.py

Pydantic v2 request/response models for the sourcing vertical slice (S1 §7).

Wire conventions mirror the rest of the API:
- `{items, total, page, per_page, pages}` pagination envelope for candidates;
- enum-like values are `Literal`s mirrored by the DB CHECK constraint;
- every field carries a description; ZIP input is normalized/validated here so
  no adapter ever has to defend its query strings against user input.
"""

from __future__ import annotations

from typing import Literal, Optional

from pydantic import BaseModel, Field, field_validator

Destination = Literal["prospect", "buyer", "agent"]
VALID_DESTINATIONS: tuple[str, ...] = ("prospect", "buyer", "agent")

JobStatus = Literal[
    "pending", "running", "enriching", "completed", "failed", "discarded", "committed"
]


def _normalize_zip_tokens(value: object) -> Optional[list[str]]:
    """Accept a list OR a comma/space-separated string; keep order, drop dups."""
    if value is None:
        return None
    if isinstance(value, str):
        tokens = value.replace(",", " ").split()
    elif isinstance(value, (list, tuple, set)):
        tokens = []
        for item in value:
            tokens.extend(str(item or "").replace(",", " ").split())
    else:
        raise ValueError("zip_codes must be a list or a comma-separated string")

    cleaned: list[str] = []
    for token in tokens:
        text = str(token or "").strip()
        if not text:
            continue
        if len(text) != 5 or not text.isdigit():
            raise ValueError("zip_codes must contain 5-digit ZIP codes")
        if text not in cleaned:
            cleaned.append(text)
    return cleaned or None


class SourcingJobCreateRequest(BaseModel):
    """POST /api/sourcing/jobs body — one sourcing submission."""

    market_state: str = Field(..., description="Two-letter market state (e.g. TN)")
    market_city: Optional[str] = Field(
        None, max_length=100, description="Optional city; omitted sources the whole state"
    )
    zip_codes: Optional[list[str]] = Field(
        None, description="Optional 5-digit ZIP filters, applied at the source where possible"
    )
    destination: Destination = Field(
        "buyer", description="Where the committed contacts land: prospect, buyer, or agent"
    )
    include_paid: bool = Field(
        False, description="Allow paid phone enrichment (inert until v1.1/v1.2)"
    )
    max_enrich_limit: Optional[int] = Field(
        None, ge=0, le=100_000, description="Hard cap on paid enrichment spend (v1.1+)"
    )
    list_name: str = Field(..., min_length=1, max_length=200, description="Commit-time list name")

    @field_validator("market_state")
    @classmethod
    def _normalize_state(cls, value: str) -> str:
        state = str(value or "").strip().upper()
        if len(state) != 2 or not state.isalpha():
            raise ValueError("market_state must be a two-letter state code")
        return state

    @field_validator("market_city")
    @classmethod
    def _normalize_city(cls, value: Optional[str]) -> Optional[str]:
        city = str(value or "").strip()
        return city or None

    @field_validator("list_name")
    @classmethod
    def _normalize_list_name(cls, value: str) -> str:
        name = str(value or "").strip()
        if not name:
            raise ValueError("list_name must not be blank")
        return name

    @field_validator("zip_codes", mode="before")
    @classmethod
    def _normalize_zips(cls, value: object) -> Optional[list[str]]:
        return _normalize_zip_tokens(value)


class SourcingAdapterInfo(BaseModel):
    """One eligible adapter in the modal's live preview."""

    slug: str = Field(..., description="Registry slug")
    tier: str = Field(..., description="'free' or 'paid'")
    includes_phone: bool = Field(..., description="The source carries phone numbers")
    has_zip: bool = Field(..., description="The source can filter by ZIP at fetch time")


class SourcingSourceProgress(BaseModel):
    """Per-source progress entry stored in sourcing_jobs.sources_json."""

    slug: str = Field(..., description="Registry slug")
    tier: str = Field("free", description="'free' or 'paid'")
    status: str = Field("pending", description="pending | done | skipped | failed")
    found: int = Field(0, description="Rows this source contributed to the candidate table")
    phones: int = Field(0, description="Rows from this source that carry a phone")
    error: Optional[str] = Field(None, description="Failure/skip reason (client-safe)")
    note: Optional[str] = Field(None, description="Non-fatal source note (e.g. ZIP fallback)")


class SourcingJobResponse(BaseModel):
    """GET /api/sourcing/jobs/{id} — the modal's polling payload."""

    id: str = Field(..., description="Job id")
    status: JobStatus = Field(..., description="Job lifecycle status")
    market_city: Optional[str] = Field(None, description="Market city, when city-scoped")
    market_state: str = Field(..., description="Two-letter market state")
    zip_codes: list[str] = Field(default_factory=list, description="ZIP filters")
    destination: Destination = Field(..., description="prospect | buyer | agent")
    include_paid: bool = Field(False, description="Paid enrichment enabled")
    max_enrich_limit: Optional[int] = Field(None, description="Paid-enrichment budget cap")
    list_name: Optional[str] = Field(None, description="Name the committed list will use")
    found_count: int = Field(0, description="Derived candidate count")
    phone_count: int = Field(0, description="Derived phone-bearing candidate count")
    enriched_count: int = Field(0, description="Derived enriched count (v1.1+)")
    sources: list[SourcingSourceProgress] = Field(
        default_factory=list, description="Per-source progress"
    )
    error: Optional[str] = Field(None, description="Job-level failure message")
    committed_list_id: Optional[str] = Field(None, description="Created campaign list id")
    created_at: str = Field(..., description="ISO-8601 UTC creation time")
    updated_at: str = Field(..., description="ISO-8601 UTC last update")
    started_at: Optional[str] = Field(None, description="ISO-8601 UTC claim time")
    completed_at: Optional[str] = Field(None, description="ISO-8601 UTC completion time")


class SourcingJobCreatedResponse(BaseModel):
    """202 response for POST /api/sourcing/jobs."""

    job_id: str = Field(..., description="Created job id (poll GET /jobs/{id})")


class SourcingCandidateResponse(BaseModel):
    """One normalized candidate row (internal keys are not exposed)."""

    id: str = Field(..., description="Candidate id")
    business_name: Optional[str] = Field(None, description="Source business name")
    owner_name: Optional[str] = Field(None, description="Source owner/contact name")
    phone: Optional[str] = Field(None, description="Phone as emitted by the source")
    email: Optional[str] = Field(None, description="Email when the source carries one")
    address: str = Field(..., description="Never-empty normalized address")
    city: Optional[str] = Field(None, description="City")
    state: Optional[str] = Field(None, description="Two-letter state")
    zip_code: Optional[str] = Field(None, description="5-digit ZIP")
    source_slug: str = Field(..., description="Adapter slug that produced the row")
    source_url: Optional[str] = Field(None, description="Deep link when available")
    lead_source: str = Field(..., description="Lead-source vocabulary value")
    kind: str = Field(..., description="business | owner | buyer")
    has_phone: bool = Field(False, description="A valid 10-digit phone key exists")
    created_at: str = Field(..., description="ISO-8601 UTC row creation time")


class SourcingCandidateListResponse(BaseModel):
    """Paged candidate preview envelope."""

    items: list[SourcingCandidateResponse] = Field(default_factory=list)
    total: int = Field(0)
    page: int = Field(1)
    per_page: int = Field(50)
    pages: int = Field(0)


class SourcingCommitRequest(BaseModel):
    """POST /api/sourcing/jobs/{id}/commit body (optional override)."""

    list_name: Optional[str] = Field(
        None, max_length=200, description="Override the list name stored on the job"
    )


class SourcingCommitResponse(BaseModel):
    """Commit result — idempotent for an already-committed job."""

    list_id: str = Field(..., description="Created (or existing) campaign list id")
    list_name: str = Field(..., description="Campaign list name")
    imported_count: int = Field(0, description="Leads actually inserted (deduped)")


class SourcingDiscardResponse(BaseModel):
    """Discard result."""

    status: str = Field("discarded", description="Job status after discard")
