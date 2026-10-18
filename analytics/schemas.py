"""
backend/analytics/schemas.py

Pydantic response models for the analytics endpoints.
"""

from __future__ import annotations

from typing import Optional
from pydantic import BaseModel


# ==============================================================================
# /api/analytics/activity
# ==============================================================================

class CallActivity(BaseModel):
    prospect_dials: int
    agent_dials: int
    total_dials: int
    conversations: int
    contact_rate: float                    # conversations / (total_dials + inbound_calls) (0-1)
    avg_conversation_seconds: float
    inbound_calls: int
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
    period: str                            # daily | weekly | monthly | yearly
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
    entries: int                           # transitions INTO this stage
    unique_leads: int
    current_count: int                     # leads currently sitting in this stage


class FunnelConversion(BaseModel):
    from_stage: str
    to_stage: str
    converted: int
    rate: float                            # 0-1; unique leads reaching to_stage / from_stage


class AgentFunnelStage(BaseModel):
    status: str
    current_count: int
    transitions_in: int


class SpeedMetrics(BaseModel):
    median_hours_to_first_call: Optional[float]
    median_days_to_offer: Optional[float]
    median_days_offer_to_contract: Optional[float]


class FunnelResponse(BaseModel):
    days: int
    lead_funnel: list[FunnelStage]
    lead_conversions: list[FunnelConversion]
    agent_funnel: list[AgentFunnelStage]
    pocket_listings_per_active_agent: float
    speed: SpeedMetrics


# ==============================================================================
# /api/analytics/sources
# ==============================================================================

class SourceRow(BaseModel):
    lead_source: str
    leads: int
    dials: int
    conversations: int
    contact_rate: float                    # conversations / (dials + inbound_calls) (0-1)
    offers: int
    contracts: int
    offer_rate: float                      # offers / leads
    contract_rate: float                   # contracts / leads
    avg_days_to_offer: Optional[float]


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
    days: int
    sources: list[SourceRow]
    agent_sources: list[AgentSourceRow] = []   # default keeps older clients valid


# ==============================================================================
# /api/analytics/operators
# ==============================================================================

class OperatorRow(BaseModel):
    operator_id: str
    dials: int
    conversations: int
    contact_rate: float                    # conversations / (dials + inbound_calls) (0-1)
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
    dials_count: int
    talk_time_seconds: int
    leads_claimed: int
    leads_converted: int


class TeamMetricsResponse(BaseModel):
    days: int
    period_start: str
    period_end: str
    operators: list[TeamOperatorRow]
