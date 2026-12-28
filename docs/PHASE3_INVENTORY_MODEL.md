# Phase 3 Clarified Direction — Shared Inventory & Personal Queues

This document captures the business clarification established during the Phase 2E correction pass. It is directional guidance for Phase 3; no Phase 3 allocation/queue features were implemented in Phase 2E corrections.

## Inventory model

- Initial import campaigns are **shared, unworked inventory**. Examples:
  - Zillow listing-agent campaigns
  - Homes.com directory-agent campaigns
  - PropWire buyer campaigns
  - PropWire seller-prospect campaigns
  - Other imported agent, buyer, and seller-prospect campaigns
- Shared inventory is expected to **progressively empty** as representatives take responsibility for contacts and pull batches into their personal work queues.
- **Historical campaign membership and acquisition attribution must remain preserved independently of operational queue placement.** Campaign/list membership is provenance and reporting history, not the authoritative ownership/queue pointer.
- Established **relationship ownership** (who owns the relationship) and **outreach responsibility** (who is currently responsible for the next action / queue placement) are logically distinct concepts. Initially they will use the same functional assignment infrastructure; do not create separate ownership systems, assignment expiry semantics, bulk allocation, or dynamic work queues until Phase 3.

## Guardrails carried into Phase 3

- Do **not** expand original import campaigns to make established Active/Nurture relationships dialable through those campaigns.
- Preserve Shared Queue eligibility protections implemented in Phase 2E corrections:
  - Shared Queue only includes unassigned Cold relationships.
  - Owned or established relationships remain with their owner/My Queue/Coverage and are never made eligible by widening the original campaign.
  - Directory-agent cold unassigned contacts remain the canonical eligible shared-inventory example.
- Incoming communication events (SMS replies, calls, dispositions) must not overwrite durable campaign membership or use legacy `list_id` as authoritative response/queue logic.
- Phase 3 allocation should preserve:
  - campaign/acquisition provenance,
  - per-contact relationship ownership history,
  - current outreach responsibility/assignment audit,
  - organization, market, DNC/suppression, eligibility, and reservation protections.
