"""
backend/db/migrations/012_operator_api_keys.py

Migration 012: per-operator API keys for the bookmarklet ingest flow.

Replaces the insecure JWT copy-paste bookmarklet flow (and the shared
INGEST_WEBHOOK_SECRET gate) with user-specific, revocable, single-scope
API keys — the production/multi-tenant standard:

- The raw key is shown exactly once at creation; only its SHA-256 hash
  is stored (keys are high-entropy machine secrets, so bcrypt is
  unnecessary — SHA-256 lookup is the industry standard here).
- key_prefix (first characters, e.g. "dba_X9k2") is stored for display
  so operators can tell keys apart without exposing the secret.
- scopes is a JSON array in TEXT (column conventions); only "ingest" is
  honored today, but the column future-proofs additional scopes without
  another migration.
- Revocation is soft (revoked_at): the row is kept for audit, matching
  the repo's no-hard-delete rule. There is no updated_at — keys are
  immutable apart from last_used_at / revoked_at.
"""

MIGRATION_VERSION = 12
MIGRATION_NAME = "012_operator_api_keys"


def get_migration_sql() -> list[str]:
    return [
        """
        CREATE TABLE IF NOT EXISTS operator_api_keys (
            id TEXT PRIMARY KEY,
            operator_id TEXT NOT NULL REFERENCES operators(id),
            name TEXT NOT NULL,
            key_prefix TEXT NOT NULL,
            key_hash TEXT NOT NULL UNIQUE,
            scopes TEXT NOT NULL DEFAULT '["ingest"]',
            created_at TEXT NOT NULL,
            last_used_at TEXT,
            revoked_at TEXT
        )
        """,
        "CREATE INDEX IF NOT EXISTS idx_operator_api_keys_operator_id ON operator_api_keys(operator_id)",
        "CREATE INDEX IF NOT EXISTS idx_operator_api_keys_key_hash ON operator_api_keys(key_hash)",
    ]
