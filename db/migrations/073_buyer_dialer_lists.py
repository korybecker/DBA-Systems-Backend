"""
backend/db/migrations/073_buyer_dialer_lists.py

Migration 073: Buyers become first-class power-dialer entities.

Why:
- Buyer intent currently lives on `leads`; buyer lists are PROSPECT lists that
  render on the Prospects page. Sellers and buyers share Nurture / No Answer /
  Call Again queues, so the two populations cannot be dialed separately.
- The Buyers page is now the buyer dialer (Active Deals, Nurture, No Answer,
  Call Again, Texted Back, Callbacks) and must own its queues end to end.

What this migration does:
- Adds list membership + attempt/contact fields to `buyers`
  (`list_id`, `no_answer_count`, `last_contacted_at`, `assigned_caller_id`).
- Adds `call_logs.buyer_id` and `active_call_sessions.buyer_id` so recordings,
  dispositions, call history, and live coaching work for buyers.
- Adds `BUYER` to `campaign_lists.list_type` and converts existing buyer lists
  (`is_buyer_list = 1`) from PROSPECT to BUYER.
- Seeds the buyer system lists (Active Deals, Nurture, No Answer, Call Again,
  Texted Back, Callbacks).
- Persists `city`/`state` on leads (decision: persist at import/sourcing, parse
  the address as a fallback) and backfills from the address shape.
- Moves every existing buyer-intent lead (and every lead still sitting on a
  buyer list) into `buyers`, preserving its queue and call history. The lead
  row is soft-deleted, never hard-deleted.

Every statement is idempotent per the migration contract. Head: 072.
"""

from __future__ import annotations

MIGRATION_VERSION = 73
MIGRATION_NAME = "073_buyer_dialer_lists"

BUYER_SYSTEM_LISTS = (
    ("buyer-active-deals-list", "Active Deals"),
    ("buyer-nurture-list", "Nurture"),
    ("buyer-no-answer-list", "No Answer"),
    ("buyer-call-again-list", "Call Again"),
    ("buyer-texted-back-list", "Texted Back"),
    ("buyer-callbacks-list", "Callbacks"),
)


def get_migration_sql() -> list[str]:
    statements = [
        # ── Lead market persistence (decision 3) ──────────────────
        "ALTER TABLE leads ADD COLUMN IF NOT EXISTS city TEXT",
        "ALTER TABLE leads ADD COLUMN IF NOT EXISTS state TEXT",
        # Backfill "street, City, ST [ZIP]" addresses. The parser mirrors the
        # Python fallback in core/address.py; unparseable addresses stay NULL.
        """
        UPDATE leads
        SET city = BTRIM((regexp_match(
                address,
                ',\\s*([^,]+),\\s*([A-Za-z]{2})(?:\\s+\\d{5}(?:-\\d{4})?)?\\s*$'
            ))[1]),
            state = UPPER((regexp_match(
                address,
                ',\\s*([^,]+),\\s*([A-Za-z]{2})(?:\\s+\\d{5}(?:-\\d{4})?)?\\s*$'
            ))[2])
        WHERE city IS NULL
          AND address IS NOT NULL
          AND address ~ ',\\s*[^,]+,\\s*[A-Za-z]{2}(?:\\s+\\d{5}(?:-\\d{4})?)?\\s*$'
        """,
        # ── Campaign list typing ─────────────────────────────────
        "ALTER TABLE campaign_lists ADD COLUMN IF NOT EXISTS market_city TEXT",
        "ALTER TABLE campaign_lists ADD COLUMN IF NOT EXISTS market_state TEXT",
        "ALTER TABLE campaign_lists DROP CONSTRAINT IF EXISTS campaign_lists_list_type_check",
        "ALTER TABLE campaign_lists ADD CONSTRAINT campaign_lists_list_type_check "
        "CHECK (list_type IN ('PROSPECT', 'AGENT', 'BUYER'))",
        # Existing buyer lists become BUYER lists so they leave Prospects.
        "UPDATE campaign_lists SET list_type = 'BUYER' "
        "WHERE is_buyer_list = 1 AND list_type = 'PROSPECT'",
        # ── Buyer dialing columns ────────────────────────────────
        "ALTER TABLE buyers ADD COLUMN IF NOT EXISTS list_id TEXT",
        "ALTER TABLE buyers ADD COLUMN IF NOT EXISTS no_answer_count INTEGER NOT NULL DEFAULT 0",
        "ALTER TABLE buyers ADD COLUMN IF NOT EXISTS last_contacted_at TEXT",
        "ALTER TABLE buyers ADD COLUMN IF NOT EXISTS assigned_caller_id TEXT",
        "CREATE INDEX IF NOT EXISTS idx_buyers_list_id ON buyers(list_id)",
        "CREATE INDEX IF NOT EXISTS idx_buyers_no_answer_count ON buyers(no_answer_count)",
        "CREATE INDEX IF NOT EXISTS idx_buyers_last_contacted_at ON buyers(last_contacted_at)",
        # Buyer imports are stored directly in the buyers table from now on.
        "ALTER TABLE buyers DROP CONSTRAINT IF EXISTS buyers_source_check",
        "ALTER TABLE buyers ADD CONSTRAINT buyers_source_check "
        "CHECK (source IN ('manual', 'public_form', 'dialer', 'facebook', 'import'))",
        # ── Telephony attribution ────────────────────────────────
        "ALTER TABLE call_logs ADD COLUMN IF NOT EXISTS buyer_id TEXT",
        "CREATE INDEX IF NOT EXISTS idx_call_logs_buyer_dir_created "
        "ON call_logs(buyer_id, direction, created_at)",
        "ALTER TABLE active_call_sessions ADD COLUMN IF NOT EXISTS buyer_id TEXT",
        "ALTER TABLE active_call_sessions DROP CONSTRAINT IF EXISTS active_call_sessions_lead_type_check",
        "ALTER TABLE active_call_sessions ADD CONSTRAINT active_call_sessions_lead_type_check "
        "CHECK (lead_type IN ('prospect', 'agent', 'buyer'))",
    ]

    # ── Buyer system lists ───────────────────────────────────────
    # Inserted here (not only in db/system_lists.py) because bootstrap seeding
    # runs before migrations on an existing database. ON CONFLICT keeps a
    # fresh database's later seed pass idempotent.
    for list_id, name in BUYER_SYSTEM_LISTS:
        statements.append(
            f"""
            INSERT INTO campaign_lists
                (id, name, list_type, is_buyer_list, created_at)
            VALUES
                ('{list_id}', '{name}', 'BUYER', 1, '2026-12-10T00:00:00+00:00')
            ON CONFLICT (id) DO NOTHING
            """
        )

    # Existing buyers belong to Active Deals until they are dispositioned.
    statements.append(
        "UPDATE buyers SET list_id = 'buyer-active-deals-list' WHERE list_id IS NULL"
    )

    # ── Move buyer leads into the buyers table ──────────────────
    # Pure SQL (no Python migration phase): a DO block resolves the contact,
    # preserves the source queue, maps prospect system lists to their buyer
    # equivalents, carries call history across, and soft-deletes the lead.
    statements.append(
        """
        DO $$
        DECLARE
            r RECORD;
            v_name TEXT;
            v_phone TEXT;
            v_email TEXT;
            v_city TEXT;
            v_state TEXT;
            v_phone_key TEXT;
            v_buyer_id TEXT;
            v_list_id TEXT;
            v_now TEXT := to_char(now() AT TIME ZONE 'utc', 'YYYY-MM-DD"T"HH24:MI:SS.US') || '+00:00';
        BEGIN
            FOR r IN
                SELECT l.*,
                       COALESCE(l.city, (regexp_match(
                           l.address,
                           ',\\s*([^,]+),\\s*([A-Za-z]{2})(?:\\s+\\d{5}(?:-\\d{4})?)?\\s*$'
                       ))[1]) AS resolved_city,
                       COALESCE(l.state, UPPER((regexp_match(
                           l.address,
                           ',\\s*([^,]+),\\s*([A-Za-z]{2})(?:\\s+\\d{5}(?:-\\d{4})?)?\\s*$'
                       ))[2])) AS resolved_state,
                       CASE
                           WHEN l.list_id = 'prospect-nurture-list' THEN 'buyer-nurture-list'
                           WHEN l.list_id = 'prospect-no-answer-list' THEN 'buyer-no-answer-list'
                           WHEN l.list_id = 'prospect-call-again-list' THEN 'buyer-call-again-list'
                           WHEN l.list_id = 'prospect-texted-back-list' THEN 'buyer-texted-back-list'
                           WHEN l.list_id = 'prospect-callbacks-list' THEN 'buyer-callbacks-list'
                           WHEN cl.is_buyer_list = 1 THEN cl.id
                           ELSE 'buyer-active-deals-list'
                       END AS resolved_list_id
                FROM leads l
                LEFT JOIN campaign_lists cl ON cl.id = l.list_id
                WHERE l.deleted_at IS NULL
                  AND (l.buyer_intent = 1 OR cl.is_buyer_list = 1)
            LOOP
                v_name := NULLIF(BTRIM(COALESCE(
                    r.owner_name,
                    CASE WHEN r.potential_contacts ~ '^\\s*\\['
                         THEN r.potential_contacts::jsonb -> 0 ->> 'name' END
                )), '');
                v_phone := NULLIF(BTRIM(COALESCE(
                    r.owner_phone,
                    CASE WHEN r.potential_contacts ~ '^\\s*\\['
                         THEN r.potential_contacts::jsonb -> 0 -> 'phones' ->> 0 END
                )), '');
                v_email := NULLIF(BTRIM(r.owner_email), '');
                v_city := NULLIF(BTRIM(r.resolved_city), '');
                v_state := NULLIF(BTRIM(r.resolved_state), '');
                v_list_id := r.resolved_list_id;

                -- Incomplete contacts cannot be dialed; retire the lead rather
                -- than leaving a buyer row with no phone.
                IF v_name IS NULL OR v_phone IS NULL THEN
                    UPDATE leads
                    SET deleted_at = v_now, updated_at = v_now
                    WHERE id = r.id;
                    CONTINUE;
                END IF;

                v_phone_key := RIGHT(regexp_replace(v_phone, '\\D', '', 'g'), 10);
                IF LENGTH(v_phone_key) < 10 THEN
                    v_phone_key := NULL;
                END IF;

                v_buyer_id := NULL;
                IF v_phone_key IS NOT NULL THEN
                    SELECT id INTO v_buyer_id
                    FROM buyers
                    WHERE phone_key = v_phone_key AND deleted_at IS NULL
                    LIMIT 1;
                END IF;

                IF v_buyer_id IS NULL THEN
                    v_buyer_id := gen_random_uuid()::text;
                    BEGIN
                        INSERT INTO buyers (
                            id, organization_id, full_name, phone,
                            email, source, buyer_type, is_nationwide, list_id,
                            no_answer_count, last_contacted_at,
                            origin_lead_id, origin_lead_source,
                            created_at, updated_at
                        ) VALUES (
                            v_buyer_id, r.organization_id, v_name, v_phone,
                            v_email, 'import', 'buyer', 0, v_list_id,
                            0, (SELECT MAX(created_at) FROM call_logs WHERE lead_id = r.id), r.id, r.lead_source,
                            COALESCE(r.created_at, v_now), COALESCE(r.updated_at, v_now)
                        );
                    EXCEPTION WHEN unique_violation THEN
                        -- Another buyer already owns this email; keep the
                        -- contact and drop only the duplicate identifier.
                        INSERT INTO buyers (
                            id, organization_id, full_name, phone,
                            email, source, buyer_type, is_nationwide, list_id,
                            no_answer_count, last_contacted_at,
                            origin_lead_id, origin_lead_source,
                            created_at, updated_at
                        ) VALUES (
                            v_buyer_id, r.organization_id, v_name, v_phone,
                            NULL, 'import', 'buyer', 0, v_list_id,
                            0, (SELECT MAX(created_at) FROM call_logs WHERE lead_id = r.id), r.id, r.lead_source,
                            COALESCE(r.created_at, v_now), COALESCE(r.updated_at, v_now)
                        );
                    END;

                    IF v_city IS NOT NULL AND v_state IS NOT NULL
                       AND v_state ~ '^[A-Z]{2}$' THEN
                        INSERT INTO buyer_markets (id, buyer_id, city, state, created_at)
                        SELECT gen_random_uuid()::text, v_buyer_id, v_city, v_state, v_now
                        WHERE NOT EXISTS (
                            SELECT 1 FROM buyer_markets
                            WHERE buyer_id = v_buyer_id
                              AND COALESCE(city, '') = COALESCE(v_city, '')
                              AND state = v_state
                        );
                    END IF;
                ELSE
                    -- Known phone: keep their existing queue, add the market.
                    IF v_city IS NOT NULL AND v_state IS NOT NULL
                       AND v_state ~ '^[A-Z]{2}$' THEN
                        INSERT INTO buyer_markets (id, buyer_id, city, state, created_at)
                        SELECT gen_random_uuid()::text, v_buyer_id, v_city, v_state, v_now
                        WHERE NOT EXISTS (
                            SELECT 1 FROM buyer_markets
                            WHERE buyer_id = v_buyer_id
                              AND COALESCE(city, '') = COALESCE(v_city, '')
                              AND state = v_state
                        );
                    END IF;
                END IF;

                UPDATE call_logs
                SET buyer_id = v_buyer_id
                WHERE lead_id = r.id AND buyer_id IS NULL;

                UPDATE leads
                SET deleted_at = v_now, updated_at = v_now
                WHERE id = r.id;
            END LOOP;
        END $$;
        """
    )

    return statements
