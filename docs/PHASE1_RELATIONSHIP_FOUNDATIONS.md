# Phase 1 — Relationship Management, Ownership and Campaign Foundations

Post-Phase-1 correction migration: `backend/db/migrations/093_meaningful_interactions.py` adds the
`contact_meaningful_interactions` record table (source_type `call`/`sms`/`manual_conversation`,
optional source_id reference, partial unique index on (source_type, source_id) for dedupe, entity and
org indexes). Existing databases need migration 093 applied.
Code-level source of truth: `core/relationships.py`, `core/acquisition.py`,
`core/departments.py`, `core/ownership.py`, `lists/memberships.py`.

## Independent business dimensions

| Concept | Authoritative store |
|---|---|
| Contact identity | `agents` / `buyers` / `leads` row |
| Original acquisition | `acquisition_method/source/acquired_by_operator_id/acquired_at/acquisition_metadata/referring_*` + append-only `contact_acquisition_events` |
| Campaign membership | `campaign_memberships` (active rows; `removed_at` preserves history) |
| Relationship status | `agents.connection_status` and `buyers.relationship_status` (canonical: Cold, Nurture, Active, Dormant, Disqualified) |
| Relationship ownership | `agents.owner_operator_id`, `buyers.assigned_representative_id`, `leads.assigned_representative_id` + `relationship_ownership_history` (`entity_type` includes `lead`) |
| Relationship audit | `relationship_status_history` (canonical), mirrored to `agent_status_history` for agents |
| Maintenance | Derived from status intervals + `last_meaningful_interaction_at`/`relationship_established_at` + explicit `next_check_in_at` override + pending scheduled commitments classified as overdue vs upcoming (`pending_commitments`, `overdue_commitment_count`, `upcoming_commitment_count`, `next_commitment_at` = earliest upcoming only, `next_overdue_commitment_at`) |
| Meaningful interactions | `contact_meaningful_interactions` rows referencing originating call (`call_sid`), SMS message id, or manual conversation; unique per source event; advances `last_meaningful_interaction_at` only when new and newer |
| Operational queue / legacy pointer | legacy scalar `list_id` (kept as compatibility mechanism) |
| Operational responsibilities | `operators.primary_department`, `operator_departments`, `operator_responsibilities` (fixed catalog mirrored in `departments`/`responsibilities`) |

Changing one dimension never implicitly changes another except the documented
one-way compatibility mirror below.

## Relationship lifecycle rules

- **Statuses**: `Cold`, `Nurture`, `Active`, `Dormant`, `Disqualified`. `'Active Deals'` is accepted as a
  one-release legacy input alias and normalized to `Active`.
- **Explicit actions only**: relationship status changes flow through the relationship service
  (`PATCH /api/agents/{id}/relationship`, `PATCH /api/buyers/{id}/relationship`). Buying/seller
  qualification, dialing outcomes, follow-ups, imports, notes and campaign moves never change status.
- **Auto-ownership**: only explicit establishment of an *unowned* relationship as `Nurture` or `Active`
  assigns the acting representative atomically. Explicit assign/self-assign remain independent.
  Follow-up create/assign/complete/reschedule NEVER establish or transfer ownership.
- **Reasons**: Disqualification requires a structured reason; free-text notes optional.
- **Legacy list sync**: the relationship service mirrors `Nurture`/`Active` into the legacy system lists
  (`agent-nurture-list`, `agent-active-deals-list`, `buyer-nurture-list`, `buyer-active-deals-list`)
  one-way (status -> list). The reverse never happens; generic list moves have no lifecycle side effects.
- **Disqualification**: excluded from proactive dialing (shared/mine/coverage) across every queue and
  campaign; records remain available for history/dedup/review; DNC restrictions stay independent.
- **Maintenance defaults** (centralized in `core/relationships.py`, exposed at
  `GET /api/relationships/config`): Cold none, Nurture 45d, Active 21d, Dormant 90d, Disqualified none.
  Overrides persist across Nurture/Active/Dormant and clear on Cold/Disqualified (previous override
  recorded in `relationship_status_history.previous_next_check_in_at`).
  A future pending event on the contact (any assignee) suppresses duplicate maintenance reminders and
  shared-dialer eligibility; overdue explicit commitments remain visible.
- **Meaningful interaction**: explicit `POST /api/{agents|buyers}/{id}/meaningful-interaction` (optional
  `call_sid`, `sms_message_id`, or `source_type`+`source_id` references; otherwise manually logged
  conversation) or substantive non-keyword inbound SMS (recorded with the SMS message id). Duplicate
  records from the same underlying call/SMS event are ignored and do not move maintenance timestamps.
  No Answer / voicemail / failed call / unanswered outbound do NOT count and never downgrade status.
- **Shared dialer eligibility**: shared mode only ever exposes unassigned **Cold** contacts (agents and
  buyers). Unassigned Nurture/Active/Dormant relationships stay discoverable/filterable and are
  available via deliberate reassignment, Mine/Coverage or reactivation; ownership removal never changes
  relationship status. Seller prospects (leads) have no relationship lifecycle and keep
  `assigned_representative_id IS NULL` shared eligibility.
- **Concurrency**: dialer queue selection never checks list-claim ownership; two representatives can
  work the same campaign concurrently (claims remain administrative metadata). Contact-level
  reservations, pending commitments, retry windows, DNC, disqualification and ownership filters apply
  across overlapping campaign memberships.

## Campaign membership

- Durable membership applies only to custom, market, directory and source-based contact campaigns
  (`campaign_memberships`; polymorphic `agent`/`buyer`/`lead`).
- Relationship-derived lists (`Nurture`, `Active Relationships`, `Dormant`) and operational queues
  (`No Answer`, `Call Again`, `Callbacks`, `Callbacks Unknown`, `Texted Back`, `Facebook Inbound`,
  `Facebook No Answer`) are NEVER durable membership rows (see `NON_MEMBERSHIP_SYSTEM_LISTS`).
- Legacy `list_id` remains the current operational pointer and a compatibility filter. Contact reads and
  the dialer use `list_id OR active membership` for durable campaigns (`membership_queue_condition`).
- Contact-level `contact_reservations` keep duplicate prevention across campaigns/memberships; retry
  windows, attempt caps, DNC, pending commitments and disqualification remain global.
- Deleting a campaign soft-deletes the list, deactivates membership rows (history retained), clears
  `list_id` pointers that referenced it, and NEVER deletes contacts/relationships/ownership/history.
- Auto-prune (`auto_prune=1`, ingestion-created only) checks active memberships + remaining list_id
  pointers across all three contact tables + buyer markets.

## API additions

- `GET /api/relationships/config`
- `PATCH /api/agents/{id}/relationship`, `GET /api/agents/{id}/relationship-history`,
  `POST /api/agents/{id}/meaningful-interaction` (now accepts `call_sid`, `sms_message_id`,
  `source_type`, `source_id`, `occurred_at`; response includes `meaningful_interactions`,
  `pending_commitments`, over/upcoming commitment counts and next upcoming/next overdue fields)
- `PATCH /api/buyers/{id}/relationship`, `GET /api/buyers/{id}/relationship-history`,
  `POST /api/buyers/{id}/meaningful-interaction`
- `PUT /api/leads/{id}/assigned-representative`, `POST /api/leads/bulk-assignment`,
  `GET /api/leads/{id}/assignment-history`
- `GET /api/lists/durable-campaigns`, `GET/POST /api/campaign-memberships`,
  `DELETE /api/campaign-memberships/{entity_type}/{entity_id}/{campaign_list_id}`
- `GET /api/admin/team/catalog`, `GET /api/admin/team/{employee_id}/deactivation-impact`
- Filter additions: agents `acquisition_method`; buyers `relationship_status`, `acquisition_method`;
  leads `assigned_representative`, `acquisition_method`; owner filters accept `inactive`.
- Ownership PUT/bulk endpoints accept `reason`; transfers/removals of existing ownership require it.

## Departments & responsibilities (descriptive metadata in Phase 1)

- Fixed catalogs: departments `acquisitions`, `dispositions`, `transaction_coordination`,
  `administration`; 19 responsibilities grouped by department; 5 built-in presets
  (`acquisitions_appointment_setter`, `full_cycle_acquisitions_representative`,
  `dispositions_representative`, `transaction_coordinator`, `administrator`).
- Existing operators stay unconfigured and keep all existing access. New operators require a primary
  department (directly or via preset). Administrators retain authority regardless of configuration.
- Preset changes replacing customized responsibilities require `confirm_preset_change=true` (409 otherwise).
- No authorization gate currently reads these fields (existing roles/scopes/Academy/org isolation unchanged).

## Acquisition attribution

- Methods: `listing_scrape`, `directory_scrape`, `csv_import`, `website_registration`, `referral`,
  `inbound`, `manual_entry`, `prospect_conversion`, `other`, `unknown`.
- Original fields are immutable during routine operations; rediscovery appends
  `contact_acquisition_events` with evidence keys (`ON CONFLICT DO NOTHING` idempotency).
- Wired ingestion paths: manual agent/buyer/lead create, agent/buyer website signup, bookmarklet listing
  ingest + scraped-agent resolve, Homes.com directory ingest, CSV lead/buyer import, sourcing commit,
  lead signup form, Facebook leadgen webhook, missed-call unknown lead creation.
- Directory agents are identified durably by `acquisition_method='directory_scrape'` (legacy `phone_type`
  and `is_directory` list markers remain accepted during the transition). A directory agent later seen in
  a listing scrape keeps the original origin, receives supplementary listing evidence and a listing
  campaign membership, and remains one row.

## Legacy compatibility & retirement plan

| Legacy mechanism | Phase 1 behavior | Retire in |
|---|---|---|
| Scalar `list_id` pointers | Still written/read for operational queues and current pointer; reads/dialer also consider memberships | Phase 2/3 dynamic queues (remove from contact tables after writers migrated) |
| `agent-nurture-list` / `agent-active-deals-list` (and buyer equivalents) | Mirrored one-way from relationship status; still dialable/listable; user-facing renamed "Active Relationships" (IDs preserved) | Phase 2+ once relationship views replace list tabs |
| `connection_status` on agents | Canonical relationship status (in place) | Never (renamed conceptually) |
| `agent_status_history` | Mirror-written for agents by the relationship service | Future analytics migration to `relationship_status_history` |
| `agent_status_history.to_status = 'Active Deals'` historical rows | Preserved verbatim; analytics canonicalizes at read time | Analytics phase normalization |
| `'Active Deals'` API input alias | Accepted and normalized to `Active` | One release after Phase 1 |
| `phone_type='directory'` / `is_directory` lists | Accepted as legacy directory markers alongside durable acquisition method | After all directory agents have attribution |
| `buyers.qualified_at` / `qualification_source='active_deals_move'` historical rows | Preserved; no new writes from list moves | Analytics phase cleanup |
| `relationship_ownership_history` username/operator mix | Existing rows untouched; new ownership/assignment/history fields use operator UUIDs | Future analytics standardization |
| `event_assignment_history` | Reused for follow-up reassignment audit (initial assignment now recorded too) | Keep |
| Marketing/document/offer campaigns | Out of scope for contact membership (untouched) | n/a |

## Local QA data

`backend/scripts/seed_phase1_qa.py` seeds an idempotent, clearly-prefixed (`phase1-qa-`) dataset in the dev
database for manual testing: multi-campaign agents/buyers/prospects, directory-origin agent rediscovered
through a listing, Nurture/Active/Dormant/Disqualified relationships, buyer Active + unqualified +
temporarily paused, disqualified unowned buyer, assigned/unassigned/pipeline leads, pending follow-up
owned by a different representative, and configured operators with departments/responsibilities.
`backend/scripts/report_phase1_backfill.py` prints the migration classification counts.
