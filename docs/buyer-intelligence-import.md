# PropWire Buyer Intelligence Import (Task 0.3)

Structured investor attributes from PropWire cash-buyer CSV exports are now
preserved end-to-end instead of being reduced to a free-text description.

## What is preserved

For each PropWire buyer row the CSV adapter builds a vendor observation stored
in the dedicated `buyer_intelligence` table (migration 078), keyed by
`(buyer_id, provider)`:

- `provider` — original data provider (`propwire`)
- `source_buyer_type` — vendor's original buyer classification (e.g. `Flipper`)
- `total_transactions` — integer (`Total Transactions #`)
- `avg_sale_price_cents` — integer cents (`Avg Sale $`), stored as BIGINT
  since migration 087 so institutional prices above $21.47M do not overflow;
  exposed in dollars on the API as `avg_sale_price`
- `properties_owned` — integer (`Properties Owned`)
- `county`
- `last_transaction_date` (`Last Transaction Date`)
- `contact_name` (`Name 1`)
- `source_profile_url` (`Profile URL`)
- `source_metadata` — JSON with recognized raw context: phone slot numbers,
  phone types, DNC flags and dialability, litigator block flag, age
- `first_imported_at`, `last_imported_at`, `import_count` — import timestamps

Missing CSV cells are stored as `NULL` (unknown), never as `0`.

## Vendor data vs manually verified buyer data

`buyer_intelligence` is separate from `buyers`. A vendor classification of
`Flipper` never changes `buyers.buyer_type` (which stays `buyer` / `developer`
for buyer and developer workflows), never marks a buyer as a verified active
flipper, and never overwrites contact details, notes, or markets. The Buyers
directory, Buyer Details modal, and buyer power dialer label these fields as
vendor-provided/unverified.

## Reimport and enrichment rules

- Phone normalization, in-batch dedupe, email conflict clearing, bulk
  `executemany` writes, and request-id idempotency are unchanged.
- Buyer-list imports keep vendor DNC-flagged numbers: PropWire marks most
  business-buyer phones as DNC, so buyer CSV imports include every valid phone
  slot (the per-phone `dnc`/`dialable` flags remain in
  `source_metadata.phone_slots`). Seller/generic lead imports keep the DNC skip.
  Row-level `Litigator=tcpa` suppression still removes every phone on that row.
- Conflict checks remain batched (`SELECT ... WHERE phone_key = ANY(...)` plus
  one intelligence lookup) — no per-row query loops.
- An existing live buyer matched by normalized phone (`phone_key`, same org
  scope) is enriched in place rather than duplicated:
  - No vendor intelligence on the row -> counted as a duplicate.
  - Intelligence identical to the stored observation -> counted as a duplicate.
  - New/changed non-null vendor values -> existing observation updated and
    `import_count` incremented; the buyer contact is not duplicated or mutated.
- Blank incoming cells never replace stored vendor values. New non-null vendor
  values supersede older vendor values for that provider.
- Import counts returned by `POST /api/leads/import`:
  `created_count`, `enriched_count`, `duplicate_count`, `invalid_count`, plus
  legacy `imported_count` (= created) and `skipped_count`
  (= invalid + duplicate).

## Directory filtering and sorting

`GET /api/buyers` accepts numeric bounds against the buyer's latest
intelligence observation: `min_transactions`, `max_transactions`,
`min_properties_owned`, `max_properties_owned`, `min_avg_sale_price` /
`max_avg_sale_price` (dollars), and `sort_by` (`total_transactions`,
`properties_owned`, `avg_sale_price`) with `sort_dir` (`asc`/`desc`, NULLS
LAST). Buyers with unknown (NULL) values never match numeric bounds and sort
last. The Buyers page exposes matching controls; the buyer power dialer shows
a compact vendor summary and carries the numeric filters through ad-hoc
queues.

## Historical data that cannot be recovered

Buyers imported before migration 078 have no row in `buyer_intelligence`, and
the old buyer import branch discarded structured PropWire attributes before
insertion. The following cannot be reconstructed from existing database records
and require reimporting the original CSV export files:

- Total transactions, properties owned, and average sale price as structured
  numeric values (they were only ever concatenated into a free-text summary
  that was not stored on `buyers`).
- Original vendor buyer classification kept separately from verified
  `buyer_type`.
- County, source profile URL, last transaction date, and source `Name 1`.
- Phone slot metadata (slot number, phone type, DNC flag) and litigator status
  for the original CSV row.
- Provider attribution (`propwire`) and original import timestamps for the
  vendor data.

Partial exception: legacy buyer-intent records that still exist as soft-deleted
`leads` rows referenced by `buyers.origin_lead_id` may retain the old
`raw_description` summary string (e.g. `Buyer Type: Flipper · 12 transactions ·
Avg Sale $165000 · 8 properties owned · County: DAVIDSON`). That text is
unstructured and rounded, lacks profile URL/phone-slot/provider/timestamp
metadata, and is not backfilled by migration 078. Reimporting the original
PropWire CSV is the reliable path: the importer matches existing buyers by
normalized phone and enriches them in place without creating duplicates.
