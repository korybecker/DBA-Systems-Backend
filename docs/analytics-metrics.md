# Analytics & Dashboard Metric Dictionary (Task 0.5)

All rates are returned as 0–1 fractions and rendered as percentages in the UI.
All period filters are half-open UTC ranges: `created_at >= period_start AND created_at < period_end`.
`organization_id` scoping is applied to every metric when a request is org-scoped.

## Call activity (`GET /api/analytics/activity`)

| Metric | Definition — numerator / denominator | Notes |
|---|---|---|
| **Total outbound dials** (`total_dials`, alias `total_outbound_dials`) | Count of `call_logs` rows with `direction = 'outbound'` in the period. | Equals `prospect_dials + agent_dials + buyer_dials`. |
| **Prospect dials** (`prospect_dials`) | Outbound calls where `buyer_id IS NULL AND agent_id IS NULL`. | Mutually exclusive category. |
| **Agent dials** (`agent_dials`) | Outbound calls where `buyer_id IS NULL AND agent_id IS NOT NULL`. | Mutually exclusive; buyer attribution wins when both IDs are present. |
| **Buyer dials** (`buyer_dials`) | Outbound calls where `buyer_id IS NOT NULL`. | Mutually exclusive; first-class buyer rows since migration 073. |
| **Inbound calls** (`inbound_calls`) | Count of `call_logs` rows with `direction = 'inbound'` in the period. | |
| **Combined calls** (`combined_calls`) | `total_dials + inbound_calls`. | |
| **Qualifying conversation** (`conversations`, `outbound_conversations`, `inbound_conversations`) | Call in the direction(s) shown where `COALESCE(duration, 0) > 30` **and** `COALESCE(disposition, '') NOT IN ('No Answer', 'No Answer (VM Drop)', 'missed', 'busy')`. | Duration-based estimate (`conversation_metric_basis = 'duration_and_disposition_estimate'`). A short answered call (<30s) is excluded and a >30s voicemail mis-dispositioned as answered would be included; historical metrics retain this definition for comparability. |
| **Outbound contact rate** (`outbound_contact_rate`) | `outbound_conversations / total_dials`. | 0 when there are no outbound dials. |
| **Inbound answer rate** (`inbound_answer_rate`) | `inbound_answered / inbound_calls`, where `inbound_answered` = inbound calls with `COALESCE(duration,0) > 0` and disposition not in No Answer/VM Drop/missed/busy. | 0 when there are no inbound calls. |
| **Combined conversation rate** (`combined_conversation_rate`) | `conversations / combined_calls`. | Legacy field `contact_rate` is kept as an alias of this value for API compatibility. |
| **Average conversation duration** (`avg_conversation_seconds`) | Mean `duration` over calls matching the qualifying-conversation definition (both directions). | 0 when no qualifying calls; a duration-based estimate, not operator-reported talk time. |
| **Missed inbound** (`missed_inbound`) | Inbound calls with disposition `'missed'` or `'busy'`. | |
| **VM drops** (`vm_drops`) | Calls with disposition `'No Answer (VM Drop)'`. | |

## Buyer qualification

- **Qualified buyer**: a `buyers` row with a non-empty `qualified_at` (migration 080). `qualified_at` is the **first** explicit qualification event and is never overwritten by later queue moves. `qualification_source` records the event: `dialer` (prospect→buyer conversion), `manual`, `public_form`, `facebook`, or `active_deals_move` (first move into `buyer-active-deals-list`).
- **Not automatically qualified**: CSV-imported buyers (`source = 'import'`, direct imports and buyer-intent leads migrated by migration 073) start with `qualified_at = NULL`.
- **Historical backfill (migration 080)**: pre-existing buyers with `source IN ('dialer','manual','public_form','facebook')` use their recorded `created_at` as `qualified_at` (real historical timestamp, no invented dates). Imported/migrated contacts stay unqualified; migration 073's default Active Deals list membership is not treated as qualification evidence.
- **Queue moves**: moving an unqualified buyer to a non-Active-Deals queue does not qualify them; moving into `buyer-active-deals-list` stamps `qualified_at` once; moving to Nurture/No Answer/Call Again preserves the timestamp.

## Buyer sources (`GET /api/analytics/sources` → `buyer_sources`)

Source bucket: `origin_lead_source` when non-empty (vendor/lead source, e.g. `Propwire Buyer`); otherwise mapped from `buyers.source`: `public_form → Website Signup`, `manual → Manual`, `facebook → Facebook`, `dialer → Prospect Conversion`, `import → Buyer Import`, any other → `Other`.

| Metric | Definition — numerator / denominator | Notes |
|---|---|---|
| **Buyer contacts** (`buyer_contacts`) | Count of buyer records with `created_at` in the period, plus unmigrated buyer-intent leads (`deleted_at IS NULL`, `buyer_intent = 1` or buyer-list membership, no linked buyer row) created in the period. | Acquisition cohort. Migrated buyer-intent leads appear once via their buyer row (`created_at` preserved from the lead); their soft-deleted lead row is excluded. |
| **Dials** (`dials`) | Outbound calls in the period linked to cohort contacts (`buyer_id` for buyer rows, `lead_id` for unmigrated leads). | |
| **Inbound calls** (`inbound_calls`) | Inbound calls in the period linked to cohort contacts. | |
| **Conversations** (`conversations`) | Qualifying conversations (same definition as activity) on cohort contacts' calls in the period. | |
| **Contact rate** (`contact_rate`) | `conversations / (dials + inbound_calls)`. | 0 when no calls. |
| **Qualified buyers** (`qualified_buyers`) | Cohort contacts with `qualified_at IS NOT NULL` at any time. | Cohort outcome, not limited to the period. |
| **Qualified in period** (`qualified_in_period`) | Count of buyers from this source whose `qualified_at` falls inside the selected period, regardless of acquisition date. | Event occurring during period; rows can exist with `buyer_contacts = 0`. |
| **Qualification rate** (`qualification_rate`) | `qualified_buyers / buyer_contacts`. | 0 when `buyer_contacts = 0`. |

### Buyer pipeline snapshot (`buyer_pipeline`)

| Field | Definition |
|---|---|
| `total_buyers` | Active buyers (`deleted_at IS NULL`) in scope — **current inventory**, not date-filtered. |
| `qualified_buyers` | Active buyers with non-empty `qualified_at` — current qualified inventory. |
| `unqualified_buyers` | `total_buyers - qualified_buyers`. |
| `qualified_in_period` | First-qualification events (`qualified_at` in `[start, end)`) in scope — **events of the period**. |

## Seller / listing / agent sources

- **Seller & agent dials**: outbound calls in the period linked to the cohort lead/agent.
- **Contact rate**: `conversations / (dials + inbound_calls)` for the cohort, both directions.
- **Seller offer rate**: `offers / leads`; **contract rate**: `contracts / leads`. These are conversion rates (formerly mislabeled "ROI" in the UI); no financial return is modeled.
- **Listing draft rate**: `drafts / listings`; **draft → offer**: offers that followed a draft / drafts; **contract rate**: `contracts / listings`.
- **Agent conversion rate**: `active_deals / agents`.
- All source cohort tables include leads/agents/buyers acquired in the period (including soft-deleted/trashed acquisition records, consistent with acquisition-cost reporting), except buyer qualification counts which require a recorded qualification timestamp.

## Operator performance (`GET /api/analytics/operators` and `/api/analytics/team`)

- **Dials** (`dials`, team `dials_count`): outbound calls attributed to the operator (total across the three mutually exclusive categories).
- **Prospect / agent / buyer dials** (`prospect_dials`, `agent_dials`, `buyer_dials`, team `buyer_dials_count`): same category rules as activity.
- **Conversations** (`conversations`): combined qualifying conversations credited to the operator; split into `outbound_conversations` and `inbound_conversations`.
- **Contact rate** (`contact_rate`): legacy alias of `combined_conversation_rate` = `conversations / (dials + inbound_calls)`.
- **Outbound contact rate**: `outbound_conversations / dials`. **Inbound answer rate**: `inbound_answered / inbound_calls`.
- **Avg conversation duration**: mean duration of qualifying calls, duration-based estimate.
- **Follow-ups / offers / contracts**: events attributed to the operator in the period.
- **Team metrics**: `GET /api/analytics/team?days=N` honors `operator_ids` scoping from `get_scoped_operator_ids` (admin: all active org operators; manager: self + direct reports; employee role-gated) and returns `buyer_dials_count` per operator. Weekly Team Performance report includes the Buyer Dials column.

## Funnel inventory vs period events

- **Currently In Stage** (`current_count`): live, all-time inventory of leads currently in that stage (not date-filtered).
- **Entries (period)** (`entries`, `unique_leads`): cohort leads acquired in the selected period that reached the stage; `unique_leads` is distinct cohort leads.
- **Agent funnel** (`current_count` vs `transitions_in`): current agent inventory vs status transitions during the period.
