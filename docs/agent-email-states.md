# Agent Email Availability, Verification States & Deployment Sequence (Task 0.7)

## Why

Older bookmarklet builds fabricated deterministic placeholder addresses of the
form `jane.doe.3145551234@scraped.com` whenever a listing exposed no real email,
because `agents.email` was `NOT NULL UNIQUE`. Those values were shown to users as
real contact data and could be used by identity/dedup logic.

Agents now support having **no known email address**.

## Data model

- `agents.email` is nullable (`UNIQUE(email)` remains; Postgres allows multiple
  `NULL`s).
- `agents.email_status` (NOT NULL, `CHECK` constraint) is one of:
  - `unknown` — no email address on file (the only valid state when `email IS NULL`);
  - `unverified` — an address was recorded but not verified (default when a real
    address is stored);
  - `verified` — an operator/system confirmed the address;
  - `bounced` — the address previously bounced and cannot be emailed.
- `agents.is_scraped` marks agents created by scrapers/directory imports so
  name-based dedup stays scoped to scraped agents after placeholders disappear.
- Unsubscribe/suppression state remains completely independent in
  `email_unsubscribes` / `communication_suppressions` — it is never folded into
  `email_status`.

### Migration 082 (`db/migrations/082_agent_email_states.py`)

- Drops `agents.email NOT NULL`, adds `email_status` and `is_scraped`.
- Creates `agent_email_placeholder_archive` (`id`, `agent_id`, `previous_email`,
  `classification`, `migrated_at`).
- Confidently generated legacy placeholders (lowercased address matching
  `^[a-z0-9]+(\.[a-z0-9]+)*(\.[0-9]{10})?@scraped\.com$`) are archived with
  `classification='migrated_placeholder'`, then cleared to
  `email = NULL, email_status = 'unknown'`.
- Any remaining `@scraped.com` address that does not match the exact generator
  shape is **never erased**: it is preserved on the agent and archived with
  `classification='needs_review'` for operator review.
- Legitimate emails are left intact (`email_status='unverified'` by default).
- Listing relationships (`leads.agent_id`) and `agents.list_id` campaign
  memberships are untouched; agent ids are unchanged. Migration is idempotent.

## Identity & backward compatibility

- Identity resolution order for scraped agents: real email → license number →
  digit-normalized **direct** phone → normalized name + brokerage → normalized
  name (scraped agents only). Brokerage/office phone numbers are never an
  identity key (`get_agent_by_phone` excludes `phone_type='broker'`, and
  broker-only scrapes don't provide a direct identity key), so two distinct
  agents sharing a brokerage line are never auto-merged.
- Older installed bookmarklets that still submit `*@scraped.com` keep working:
  the ingest layer recognizes the synthetic domain, treats it as absent, and
  resolves/dedups the agent via the non-email identifiers above. The placeholder
  is never stored.
- A repeated scrape of an agent that already has a real manually-entered email
  never overwrites it with a placeholder or a different scraped address.
- Operators add/update a genuine email against the existing agent id
  (`PATCH /api/agents/{id}`) with no duplicate agent creation.
- Known `@scraped.com` addresses are rejected at every outbound boundary:
  communication eligibility (including internal/test sends), marketing queue and
  test-send paths, Resend `send_html`/`send_draft_pdf`, and Documenso draft/send
  request validation + dispatch guard. Bounced addresses are also ineligible for
  email. Only body-less previews (no send) are unaffected.

## Safe deployment sequence (old/new frontend & backend compatibility)

Deploy in this order — **backend first, frontend second, bookmarklet artifacts
last**. No downtime is required.

1. **Deploy backend** (includes migration 082 + API changes).
   - Startup runs migration 082 automatically; verify `_migrations` has version
     82, `agents.email` is nullable, and `agent_email_placeholder_archive`
     contains the expected rows.
   - The new backend is backward compatible with the currently deployed
     frontend and with older installed bookmarklets: payloads with placeholder
     emails are accepted and ignored, and responses still include all previously
     returned fields (plus `email_status`).
2. **Verify backend** (`GET /api/agents` returns `email: null, email_status:
   "unknown"` for migrated no-email agents; an old-bookmarklet webhook with an
   `@scraped.com` address creates/reuses an agent with `email: null`).
3. **Deploy frontend**. It displays “Email not provided” with an Add email
   action, hides/clears any legacy `@scraped.com` value, permits optional email
   on agent creation, and allows recording a genuine email on existing agents.
4. **Publish/regenerate the bookmarklet** (`node src/bookmarklet/build.mjs` from
   `frontend/`, which rebuilds `src/bookmarklet/INSTALL.md`) and have users
   reinstall the bookmarklet snippet. Old snippets continue to work indefinitely
   via step 1's compatibility handling, but only the new snippet stops sending
   synthetic addresses.

**Do not deploy the new frontend before the new backend**: agent create/save
now sends `email: null` for agents without an address, which the old backend
(`AgentCreateRequest.email: str`, NOT NULL column) would reject.

**Rollback guidance**: the previous frontend can run against the new backend
(old UI tolerates nullable emails; it simply renders blank instead of the
“Email not provided” label). Do **not** roll back the backend to a pre-082
build while no-email agents exist or after placeholders were archived — old
code cannot accept/insert `NULL` emails. If rollback is unavoidable, restore
placeholder rows from `agent_email_placeholder_archive` (for recovery) or
ensure every agent has a non-null address before rolling back, and keep the
archive table for audit.

## Verification

- Backend: `pytest` (includes `test_agent_email_states.py`,
  `test_ingest_dedup.py`, `test_directory_agents.py`, marketing/eligibility/
  documenso/resend guard tests).
- Frontend: `npx tsc --noEmit --pretty false`, `npm run test:run`, `npm run build`.
- Migration integration tested against the Docker Postgres `testdb` (legacy
  placeholder migration, uncertain-address preservation, NULL uniqueness,
  re-run idempotency, and full fresh `init_database()`).
