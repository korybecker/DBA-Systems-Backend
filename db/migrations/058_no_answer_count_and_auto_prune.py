"""
backend/db/migrations/058_no_answer_count_and_auto_prune.py

Migration 058: No-Answer attempt counter + campaign-list auto-prune marker.

- agents.no_answer_count records how many times the power dialer has applied
  a "No Answer" disposition to the agent. The agent No-Answer list is a
  min-count rotation queue — only the lowest-count tier is dialable, so a
  pass always completes — and the dialer hides the No Answer action at the
  cap (>= 2), forcing a follow-up or a trash instead of an unbounded re-dial
  loop. The counter is monotonic (never reset) so the queue always terminates.

- campaign_lists.auto_prune marks ingest-created (City/State market) AGENT
  campaign lists: they are silently soft-deleted when they fall empty (every
  member dialed out to a default list or trashed) and revived when a new
  agent in that market is scraped, or an agent trashed from them is restored.
  Hand-made lists keep 0 and are never auto-removed.

Every statement is idempotent / re-runnable.
"""

from __future__ import annotations

MIGRATION_VERSION = 58
MIGRATION_NAME = "no_answer_count_and_auto_prune"


def get_migration_sql() -> list[str]:
    return [
        "ALTER TABLE agents ADD COLUMN IF NOT EXISTS no_answer_count INTEGER NOT NULL DEFAULT 0",
        "ALTER TABLE campaign_lists ADD COLUMN IF NOT EXISTS auto_prune INTEGER NOT NULL DEFAULT 0",
        "CREATE INDEX IF NOT EXISTS idx_agents_no_answer_count ON agents(no_answer_count)",
    ]
