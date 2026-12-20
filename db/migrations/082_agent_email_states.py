"""
backend/db/migrations/082_agent_email_states.py

Task 0.7 — replace synthetic agent emails with explicit availability and
verification states.

Background: the bookmarklet (and directory importer) fabricated deterministic
`<slug>.<last10>@scraped.com` addresses whenever a listing exposed no real
email, because `agents.email` was NOT NULL UNIQUE. This migration:

  1. Makes `agents.email` nullable (UNIQUE still allows multiple NULLs).
  2. Adds `email_status` with the vocabulary unknown / unverified / verified /
     bounced. Existing rows with an address default to 'unverified'.
  3. Adds `is_scraped` so name-based dedup can stay scoped to scraped agents
     after placeholders disappear from the email column.
  4. Creates `agent_email_placeholder_archive` for recovery/review, archives
     confidently generated placeholders, clears them to email=NULL /
     status='unknown', and preserves any uncertain @scraped.com address
     untouched (flagged `needs_review`) rather than erasing it.

Listing relationships, campaign list memberships, and agent ids are never
touched. All statements are safely re-runnable.
"""

MIGRATION_VERSION = 82
MIGRATION_NAME = "agent_email_states"

_GENERATED_PLACEHOLDER_REGEX = (
    r"^[a-z0-9]+(\.[a-z0-9]+)*(\.[0-9]{10})?@scraped\.com$"
)


def get_migration_sql() -> list[str]:
    return [
        "ALTER TABLE agents ALTER COLUMN email DROP NOT NULL",
        (
            "ALTER TABLE agents ADD COLUMN IF NOT EXISTS email_status TEXT "
            "NOT NULL DEFAULT 'unverified'"
        ),
        """
        DO $$
        BEGIN
            ALTER TABLE agents DROP CONSTRAINT IF EXISTS agents_email_status_check;
            ALTER TABLE agents ADD CONSTRAINT agents_email_status_check
                CHECK (email_status IN ('unknown', 'unverified', 'verified', 'bounced'));
        END $$
        """,
        (
            "ALTER TABLE agents ADD COLUMN IF NOT EXISTS is_scraped INTEGER "
            "NOT NULL DEFAULT 0"
        ),
        """
        CREATE TABLE IF NOT EXISTS agent_email_placeholder_archive (
            id TEXT PRIMARY KEY,
            agent_id TEXT NOT NULL,
            previous_email TEXT NOT NULL,
            classification TEXT NOT NULL
                CHECK (classification IN ('migrated_placeholder', 'needs_review')),
            migrated_at TEXT NOT NULL
        )
        """,
        """
        CREATE INDEX IF NOT EXISTS idx_agent_email_placeholder_archive_agent_id
            ON agent_email_placeholder_archive (agent_id)
        """,
        # Scraped-agent marker for name-based dedup: legacy scraped rows carried
        # placeholder emails or a scraper-set phone_type; manual agents have
        # neither. Must run BEFORE placeholders are cleared to NULL. Idempotent.
        """
        UPDATE agents
        SET is_scraped = 1
        WHERE is_scraped = 0
          AND (LOWER(email) LIKE '%@scraped.com' OR phone_type IS NOT NULL)
        """,
        # Confident legacy placeholders: archive full previous address first.
        f"""
        INSERT INTO agent_email_placeholder_archive
            (id, agent_id, previous_email, classification, migrated_at)
        SELECT
            'migrated-placeholder:' || id,
            id,
            email,
            'migrated_placeholder',
            to_char(NOW() AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS"Z"')
        FROM agents
        WHERE email IS NOT NULL
          AND LOWER(BTRIM(email)) LIKE '%@scraped.com'
          AND LOWER(BTRIM(email)) ~ '{_GENERATED_PLACEHOLDER_REGEX}'
        ON CONFLICT (id) DO NOTHING
        """,
        # Clear only the confidently generated placeholders to the new
        # representation (no email, availability unknown).
        f"""
        UPDATE agents
        SET email = NULL,
            email_status = 'unknown'
        WHERE email IS NOT NULL
          AND LOWER(BTRIM(email)) LIKE '%@scraped.com'
          AND LOWER(BTRIM(email)) ~ '{_GENERATED_PLACEHOLDER_REGEX}'
        """,
        # Any remaining @scraped.com address that does not match the generator
        # shape is uncertain: preserve it untouched and flag it for review.
        """
        INSERT INTO agent_email_placeholder_archive
            (id, agent_id, previous_email, classification, migrated_at)
        SELECT
            'review-placeholder:' || id,
            id,
            email,
            'needs_review',
            to_char(NOW() AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS"Z"')
        FROM agents
        WHERE email IS NOT NULL
          AND LOWER(BTRIM(email)) LIKE '%@scraped.com'
        ON CONFLICT (id) DO NOTHING
        """,
        # Defensive invariant normalization for any nullable rows.
        """
        UPDATE agents
        SET email_status = 'unknown'
        WHERE email IS NULL
          AND email_status <> 'unknown'
        """,
    ]
