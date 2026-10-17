"""
backend/db/migrations/059_prospect_sourcing.py

Migration 059: Prospect/Buyer sourcing jobs + normalized candidates (S1).

- `sourcing_jobs` is one row per "Source Prospects" submission. It carries the
  market, destination, paid-enrichment flags (inert until S2/S3), the derived
  counters, the per-source progress JSON the FE polls, and the committed list
  id so /commit is idempotent and `committed` job headers remain as the audit
  trail.
- `sourcing_candidates` holds normalized, pre-commit rows for one job. The
  unique `(job_id, dedupe_key)` index is what makes the runner's
  `ON CONFLICT DO NOTHING` insert safe under concurrent adapters and resumes.
  `dedupe_key` is the last-10-digit phone key when a phone exists, otherwise
  the sha256(name|address) key; `name_addr_key` is always populated so a
  phoneless row can be backfilled from a phone-bearing sibling.

`list_name` is persisted on the job because the completion modal's Commit
action names the created campaign list; the job header is the durable record
of that name (recurring idempotency keys off the durable campaign_lists row).

Every statement is idempotent / re-runnable.
"""

from __future__ import annotations

MIGRATION_VERSION = 59
MIGRATION_NAME = "prospect_sourcing"


def get_migration_sql() -> list[str]:
    return [
        # ── Sourcing jobs: one row per "Source Prospects" submission ──────
        """
        CREATE TABLE IF NOT EXISTS sourcing_jobs (
            id                 TEXT PRIMARY KEY,
            organization_id    TEXT,
            created_by         TEXT,
            market_city        TEXT,
            market_state       TEXT NOT NULL,
            zip_codes          TEXT,
            destination        TEXT NOT NULL
                               CHECK (destination IN ('prospect','buyer','agent')),
            include_paid       INTEGER NOT NULL DEFAULT 0,
            max_enrich_limit   INTEGER,
            external_batch_id  TEXT,
            enrichment_status  TEXT,
            poll_claimed_at    TEXT,
            status             TEXT NOT NULL DEFAULT 'pending'
                               CHECK (status IN ('pending','running','enriching','completed',
                                                 'failed','discarded','committed')),
            sources_json       TEXT NOT NULL DEFAULT '[]',
            found_count        INTEGER NOT NULL DEFAULT 0,
            phone_count        INTEGER NOT NULL DEFAULT 0,
            enriched_count     INTEGER NOT NULL DEFAULT 0,
            list_name          TEXT,
            error              TEXT,
            committed_list_id  TEXT,
            created_at         TEXT NOT NULL,
            updated_at         TEXT NOT NULL,
            started_at         TEXT,
            completed_at       TEXT
        )
        """,
        "ALTER TABLE sourcing_jobs ADD COLUMN IF NOT EXISTS list_name TEXT",
        "CREATE INDEX IF NOT EXISTS idx_sourcing_jobs_status ON sourcing_jobs(status)",
        "CREATE INDEX IF NOT EXISTS idx_sourcing_jobs_org ON sourcing_jobs(organization_id)",
        # ── Candidates: normalized, pre-commit rows for one job ───────────
        """
        CREATE TABLE IF NOT EXISTS sourcing_candidates (
            id             TEXT PRIMARY KEY,
            job_id         TEXT NOT NULL REFERENCES sourcing_jobs(id),
            business_name  TEXT,
            owner_name     TEXT,
            phone          TEXT,
            phone_key      TEXT,
            email          TEXT,
            address        TEXT NOT NULL,
            city           TEXT,
            state          TEXT,
            zip_code       TEXT,
            source_slug    TEXT NOT NULL,
            source_url     TEXT,
            lead_source    TEXT,
            kind           TEXT NOT NULL CHECK (kind IN ('business','owner','buyer')),
            has_phone      INTEGER NOT NULL DEFAULT 0,
            dedupe_key     TEXT NOT NULL,
            name_addr_key  TEXT,
            raw            TEXT,
            created_at     TEXT NOT NULL
        )
        """,
        """
        CREATE UNIQUE INDEX IF NOT EXISTS idx_sourcing_candidates_job_dedupe
          ON sourcing_candidates(job_id, dedupe_key)
        """,
        "CREATE INDEX IF NOT EXISTS idx_sourcing_candidates_job ON sourcing_candidates(job_id)",
        """
        CREATE INDEX IF NOT EXISTS idx_sourcing_candidates_name_addr
          ON sourcing_candidates(job_id, name_addr_key)
        """,
        """
        CREATE INDEX IF NOT EXISTS idx_sourcing_candidates_phone
          ON sourcing_candidates(job_id, phone_key)
        """,
        """
        CREATE INDEX IF NOT EXISTS idx_sourcing_candidates_has_phone
          ON sourcing_candidates(job_id, has_phone)
        """,
    ]
