"""
backend/analytics/schemas.py

Pydantic response models for the analytics endpoints.

Metric dictionary (Task 0.5 — numerator / denominator / qualification):
- Outbound dials: call_logs.direction = 'outbound'; split into three mutually
  exclusive categories: buyer_dials (buyer_id set), agent_dials (buyer_id NULL,
  agent_id set), prospect_dials (both NULL). Their sum equals total_dials.
- Inbound calls: call_logs.direction = 'inbound'.
- Combined calls: total_dials + inbound_calls.
- Qualifying conversation: call in either direction with duration > 30s AND
  disposition NOT IN ('No Answer', 'No Answer (VM Drop)', 'missed', 'busy').
  This is a duration-and-disposition based estimate (call duration is recorded
  by Twilio callbacks and is not a perfect proxy for a live conversation).
- Outbound contact rate: outbound qualifying conversations / total_dials.
- Inbound answer rate: inbound calls with duration > 0 and not missed/busy /
  inbound_calls.
- Combined conversation rate: qualifying conversations / combined_calls.
  `contact_rate` is kept as the legacy alias of this combined rate.
- Average conversation duration: mean duration of qualifying conversations.
- Qualified buyer: buyers.qualified_at IS NOT NULL (first explicit
  qualification event, migration 080). CSV imports and migrated buyer-intent
  leads start unqualified; moving into the Active Deals pool qualifies them.
"""

from __future__ import annotations

from typing import Any, Optional
from pydantic import BaseModel, ConfigDict, Field


# ==============================================================================
# /api/analytics/activity
# ==============================================================================

class CallActivity(BaseModel):
    prospect_dials: int                    # outbound to leads (no agent, no buyer)
    agent_dials: int                       # outbound to agents (buyer_id NULL)
    buyer_dials: int                       # outbound to buyers (buyer_id set)
    total_dials: int                       # all outbound dials (sum of the 3 above)
    total_outbound_dials: int              # explicit alias of total_dials
    inbound_calls: int
    combined_calls: int                    # total_dials + inbound_calls
    outbound_conversations: int
    inbound_conversations: int
    conversations: int                     # combined qualifying conversations
    inbound_answered: int                  # inbound calls with duration > 0, not missed/busy
    # Legacy combined rate: conversations / (total_dials + inbound_calls) (0-1)
    contact_rate: float
    outbound_contact_rate: float           # outbound_conversations / total_dials (0-1)
    inbound_answer_rate: float             # inbound_answered / inbound_calls (0-1)
    combined_conversation_rate: float      # conversations / combined_calls (0-1)
    avg_conversation_seconds: float        # duration-based estimate over qualifying calls
    conversation_metric_basis: str         # "duration_and_disposition_estimate"
    missed_inbound: int
    vm_drops: int


class OfferActivity(BaseModel):
    drafts_sent: int
    offers_sent: int                       # official Documenso envelopes dispatched
    offers_submitted: int
    contracts_signed: int
    verbal_offers_given: int               # pipeline-neutral verbal offers recorded


class SchedulingActivity(BaseModel):
    followups_scheduled: int
    followups_completed: int
    followups_canceled: int
    followups_overdue: int                 # Pending and event_time < now


class SourcingActivity(BaseModel):
    agents_scraped: int
    prospects_imported: int
    sms_sent: int
    sms_failed: int


class ActivityResponse(BaseModel):
    period: str                            # daily | weekly | monthly | yearly | all
    period_start: str
    period_end: str
    calls: CallActivity
    offers: OfferActivity
    scheduling: SchedulingActivity
    sourcing: SourcingActivity


# ==============================================================================
# /api/analytics/funnel
# ==============================================================================

class FunnelStage(BaseModel):
    stage: str
    entries: int                           # cohort leads (created in period) that reached this stage
    unique_leads: int                      # distinct cohort leads that reached this stage
    current_count: int                     # CURRENT INVENTORY: all leads sitting in this stage now


class FunnelTransition(BaseModel):
    lane: str                              # "Direct / Off-Market", "Agent / On-Market", ...
    from_stage: str
    to_stage: str
    base: int                              # cohort leads that reached from_stage
    converted: int                         # cohort leads that took this exact edge
    rate: float                            # converted / base (0-1)
    skips_stage: bool                      # true for the Prospect→Offer shortcut


class AgentFunnelStage(BaseModel):
    status: str
    current_count: int                     # current inventory snapshot
    transitions_in: int                    # events during the selected period


class SpeedMetrics(BaseModel):
    median_hours_to_first_call: Optional[float]
    median_days_to_draft: Optional[float]          # created → first Draft Sent
    median_days_draft_to_offer: Optional[float]    # first Draft Sent → Offer Submitted
    median_days_to_offer: Optional[float]          # created → Offer Submitted (total)
    median_days_offer_to_contract: Optional[float]


class FunnelResponse(BaseModel):
    period: str                            # daily | weekly | monthly | yearly | all
    period_start: str
    period_end: str
    lead_funnel: list[FunnelStage]
    lead_transitions: list[FunnelTransition]
    agent_funnel: list[AgentFunnelStage]
    pocket_listings_per_active_agent: float
    speed: SpeedMetrics


# ==============================================================================
# /api/analytics/sources
# ==============================================================================

class SellerSourceRow(BaseModel):
    """Off-market / inbound seller sources — the only population that receives
    offers without a listing agent. Dial metrics are meaningful here."""
    lead_source: str
    leads: int
    dials: int                             # outbound dials in period to cohort leads
    inbound_calls: int = 0
    conversations: int
    contact_rate: float                    # conversations / (dials + inbound_calls) (0-1)
    drafts: int
    offers: int
    offer_rate: float                      # offers / leads
    contracts: int
    contract_rate: float                   # contracts / leads
    avg_days_to_offer: Optional[float]


class ListingSourceRow(BaseModel):
    """Agent pocket-listing sources. Calls to these leads are logged against
    the AGENT dialer (agent_id), so there is deliberately no dials column."""
    lead_source: str
    listings: int
    drafts: int
    draft_rate: float                      # drafts / listings
    offers: int
    draft_to_offer_rate: float             # offers that followed a draft / drafts
    contracts: int
    contract_rate: float                   # contracts / listings
    avg_days_listing_to_draft: Optional[float]
    avg_days_draft_to_offer: Optional[float]


class BuyerSourceRow(BaseModel):
    """Buyer acquisition sources (period cohort + qualification events).

    buyer_contacts = buyer records acquired during the period (buyers.created_at
    in period, including direct CSV imports, migrated buyer-intent leads,
    prospect→buyer conversions, website signups and manual adds, plus any
    unmigrated buyer-intent leads created in period and not linked to a buyer).
    qualified_buyers = cohort contacts with qualified_at IS NOT NULL.
    qualified_in_period = first-qualification events whose qualified_at falls
    inside the selected period (across all contacts from this source, even if
    acquired earlier). qualification_rate = qualified_buyers / buyer_contacts.
    """
    lead_source: str
    buyer_contacts: int
    dials: int                             # outbound dials in period to cohort contacts
    inbound_calls: int = 0
    conversations: int
    contact_rate: float                    # conversations / (dials + inbound_calls) (0-1)
    qualified_buyers: int
    qualified_in_period: int = 0
    qualification_rate: float              # qualified_buyers / buyer_contacts


class BuyerPipelineSnapshot(BaseModel):
    """Current buyer inventory vs qualifications occurring in the period."""
    total_buyers: int                      # active buyers (deleted_at IS NULL), all-time inventory
    qualified_buyers: int                  # active buyers with qualified_at set
    unqualified_buyers: int                # active contacts not yet explicitly qualified
    qualified_in_period: int               # qualifications (qualified_at) inside the selected period


class AgentSourceRow(BaseModel):
    source: str
    agents: int
    dials: int
    conversations: int
    contact_rate: float                    # conversations / (dials + inbound_calls) (0-1)
    nurtured: int
    active_deals: int
    conversion_rate: float                 # active_deals / agents


class SourcesResponse(BaseModel):
    period: str
    period_start: str
    period_end: str
    seller_sources: list[SellerSourceRow]
    listing_sources: list[ListingSourceRow]
    buyer_sources: list[BuyerSourceRow]
    agent_sources: list[AgentSourceRow] = []   # default keeps older clients valid
    buyer_pipeline: Optional[BuyerPipelineSnapshot] = None


# ==============================================================================
# /api/analytics/operators
# ==============================================================================

class OperatorRow(BaseModel):
    operator_id: str
    dials: int                             # total outbound dials
    prospect_dials: int = 0
    agent_dials: int = 0
    buyer_dials: int = 0
    inbound_calls: int = 0
    conversations: int                     # combined qualifying conversations
    outbound_conversations: int = 0
    inbound_conversations: int = 0
    contact_rate: float                    # legacy alias = combined_conversation_rate
    outbound_contact_rate: float = 0.0
    inbound_answer_rate: float = 0.0
    combined_conversation_rate: float = 0.0
    avg_conversation_seconds: float
    followups_scheduled: int
    offers_submitted: int
    contracts_signed: int


class OperatorsResponse(BaseModel):
    period: str
    period_start: str
    period_end: str
    operators: list[OperatorRow]


# ==============================================================================
# /api/analytics/team (manager/admin team-performance leaderboard)
# ==============================================================================

class TeamOperatorRow(BaseModel):
    operator_id: str
    operator_name: str
    dials_count: int                       # all outbound dials
    buyer_dials_count: int = 0             # outbound dials where buyer_id is set
    talk_time_seconds: int
    leads_claimed: int
    leads_converted: int


class TeamMetricsResponse(BaseModel):
    days: int
    period_start: str
    period_end: str
    operators: list[TeamOperatorRow]


# ==============================================================================
# /api/analytics/outcomes (Phase 2D foundational post-call outcome metrics)
# ==============================================================================

class OutcomeMetricTotals(BaseModel):
    outbound_attempts: int = 0
    human_contacts: int = 0
    productive_conversations: int = 0
    meaningful_interactions: int = 0
    requested_callbacks: int = 0
    successful_callbacks: int = 0
    appointments_booked: int = 0
    appointments_assigned: int = 0
    appointments_completed: int = 0
    appointment_no_shows: int = 0
    dnc_requests: int = 0
    wrong_numbers: int = 0
    outstanding_required_outcomes: int = 0


class OutcomeMetricsResponse(BaseModel):
    period_start: str
    period_end: str
    totals: OutcomeMetricTotals
    by_employee: list[dict] = Field(default_factory=list)
    by_relationship_owner: list[dict] = Field(default_factory=list)
    by_contact_type: list[dict] = Field(default_factory=list)
    by_responsibility: list[dict] = Field(default_factory=list)


class MessagesMetricsResponse(BaseModel):
    """Phase 2E foundational messaging metrics (flexible additive sections)."""

    model_config = ConfigDict(extra="allow")

    period: str
    period_start: str
    period_end: str
    activity: dict[str, Any]
    delivery: dict[str, Any]
    responses: dict[str, Any]
    relationship: dict[str, Any]
    business_results: dict[str, Any]
    safety: dict[str, Any]
    campaigns: list[dict[str, Any]]
    definitions: dict[str, str]
    historical_notes: list[str]
