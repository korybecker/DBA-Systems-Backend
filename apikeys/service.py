"""
backend/apikeys/service.py

Per-operator API key service: creation, listing, revocation, and
authentication of ingest-scoped keys.

Design (per the user-specific API key standard):
- Keys are `dba_` + secrets.token_urlsafe(32) — high-entropy machine
  secrets, so SHA-256 hashing (not bcrypt) is the correct storage form;
  the hash is looked up by unique index, never compared iteratively.
- The raw key is returned exactly once by create_key and never logged.
- Revocation is soft (revoked_at) so the audit trail survives; revoked
  and deactivated-operator keys fail authentication closed.
- authenticate_ingest_key returns the same identity-dict shape as
  core.deps.get_current_user so the ingest webhook can attribute rows to
  the operator's organization (replacing the P1-5 default-org fallback
  for authenticated scrapes).
"""

from __future__ import annotations

import hashlib
import json
import logging
import secrets
import uuid
from datetime import datetime, timezone
from typing import Optional

import asyncpg

from core.demo import DEMO_ORG_ID
from core.deps import has_agent_access
from core.training import is_training_org, is_training_restricted

logger = logging.getLogger(__name__)

# Bound on active keys per operator — prevents unbounded key sprawl and
# keeps the Settings UI a simple list rather than a paginated view.
MAX_ACTIVE_KEYS = 5

# Every generated key carries this prefix so secrets are recognizable in
# bookmarklet prompts, logs, and the Settings UI.
KEY_PREFIX = "dba_"

# Scope honored by the ingest webhook today; the scopes column is a JSON
# array so future scopes (e.g. "leads:read") need no migration.
INGEST_SCOPE = "ingest"


class KeyLimitExceededError(Exception):
    """Raised when an operator already has MAX_ACTIVE_KEYS active keys."""


class ApiKeysService:
    """Service class for per-operator API key operations."""

    def __init__(self, db: asyncpg.Connection):
        self.db = db

    # ─── Key generation ─────────────────────────────────────────────────

    @staticmethod
    def _generate_key() -> tuple[str, str, str]:
        """
        Mint a new key. Returns (raw_key, display_prefix, sha256_hash).
        The raw key must be returned to the caller exactly once and never
        persisted or logged.
        """
        raw_key = f"{KEY_PREFIX}{secrets.token_urlsafe(32)}"
        # 12 chars covers 'dba_' + 8 of the secret — enough to distinguish
        # an operator's handful of keys without aiding brute force.
        return raw_key, raw_key[:12], hashlib.sha256(raw_key.encode("utf-8")).hexdigest()

    # ─── Management (JWT-authenticated Settings UI) ─────────────────────

    async def create_key(self, operator_id: str, name: str) -> dict:
        """
        Create a new ingest-scoped key for the operator. Returns the row
        plus the raw key under 'key' — the only time it is ever exposed.

        Raises KeyLimitExceededError when the operator already has
        MAX_ACTIVE_KEYS unrevoked keys.
        """
        active_count = await self.db.fetchval(
            """
            SELECT COUNT(*) FROM operator_api_keys
            WHERE operator_id = $1 AND revoked_at IS NULL
            """,
            operator_id,
        )
        if int(active_count or 0) >= MAX_ACTIVE_KEYS:
            raise KeyLimitExceededError()

        raw_key, prefix, key_hash = self._generate_key()
        key_id = str(uuid.uuid4())
        now = datetime.now(timezone.utc).isoformat()

        await self.db.execute(
            """
            INSERT INTO operator_api_keys (
                id, operator_id, name, key_prefix, key_hash, scopes, created_at
            ) VALUES ($1, $2, $3, $4, $5, $6, $7)
            """,
            key_id, operator_id, name, prefix, key_hash,
            json.dumps([INGEST_SCOPE]), now,
        )

        return {
            "id": key_id,
            "name": name,
            "key_prefix": prefix,
            "key": raw_key,
            "created_at": now,
            "last_used_at": None,
            "revoked_at": None,
        }

    async def list_keys(self, operator_id: str) -> list[dict]:
        """List the operator's keys (newest first), active and revoked."""
        rows = await self.db.fetch(
            """
            SELECT id, name, key_prefix, created_at, last_used_at, revoked_at
            FROM operator_api_keys
            WHERE operator_id = $1
            ORDER BY created_at DESC
            """,
            operator_id,
        )
        return [dict(row) for row in rows]

    async def revoke_key(self, key_id: str, operator_id: str) -> bool:
        """
        Soft-revoke a key owned by the operator. Returns False when no
        matching active key exists (unknown id, another operator's key,
        or already revoked) so the router can answer 404.
        """
        now = datetime.now(timezone.utc).isoformat()
        status = await self.db.execute(
            """
            UPDATE operator_api_keys
            SET revoked_at = $1
            WHERE id = $2 AND operator_id = $3 AND revoked_at IS NULL
            """,
            now, key_id, operator_id,
        )
        return int(status.split()[-1]) > 0

    # ─── Authentication (ingest webhook) ────────────────────────────────

    async def authenticate_ingest_key(self, raw_key: str) -> Optional[dict]:
        """
        Authenticate an ingest API key. Returns the operator identity dict
        (same shape as core.deps.get_current_user) or None when the key is
        unknown, revoked, wrong-scoped, or its operator is deactivated —
        every failure mode fails closed with the same None so the router
        can answer a single generic 401 (no enumeration oracle).
        """
        if not raw_key or not raw_key.startswith(KEY_PREFIX):
            return None

        key_hash = hashlib.sha256(raw_key.encode("utf-8")).hexdigest()
        row = await self.db.fetchrow(
            """
            SELECT k.id AS key_id, k.scopes,
                   o.id AS operator_id, o.username, o.role, o.organization_id,
                   o.is_active,
                   o.prospect_dialer_access, o.agent_dialer_access,
                   o.training_required, o.training_qualified_at,
                   o.training_requalification_required,
                   org.id AS organization_exists_id,
                   org.is_approved AS organization_is_approved,
                   COALESCE(org.is_demo, 0) AS organization_is_demo
            FROM operator_api_keys k
            JOIN operators o ON o.id = k.operator_id
            LEFT JOIN organizations org ON org.id = o.organization_id
            WHERE k.key_hash = $1
              AND k.revoked_at IS NULL
              AND o.deleted_at IS NULL
            """,
            key_hash,
        )
        if not row or not row["is_active"]:
            return None
        # Phase 5F.1A: machine identities fail closed when the key operator
        # has no live, approved organization (same boundary as user sessions).
        if (
            not str(row["organization_id"] or "").strip()
            or not row.get("organization_exists_id")
            or not row.get("organization_is_approved")
        ):
            return None

        # Demo isolation: the read-only demo tenant must not ingest records,
        # even with a key minted before the organization was flagged demo.
        if (
            bool(row.get("organization_is_demo", 0))
            or str(row["organization_id"]).strip() == DEMO_ORG_ID
        ):
            return None

        # Live DBA Academy eligibility: an existing key cannot bypass a later
        # training requirement/requalification restriction or training-sandbox
        # isolation (same live boundary as session authentication).
        if is_training_org(row["organization_id"]):
            return None
        if is_training_restricted(
            row.get("role"),
            bool(row.get("training_required", 0)),
            row.get("training_qualified_at"),
            bool(row.get("training_requalification_required", 0)),
        ):
            return None

        # Defensive parse at the storage boundary; an unparseable scopes
        # column fails closed (no scopes) rather than granting access.
        try:
            scopes = json.loads(row["scopes"] or "[]")
        except (TypeError, ValueError):
            scopes = []
        if INGEST_SCOPE not in scopes:
            return None

        identity = {
            "authenticated": True,
            "sub": row["username"],
            "username": row["username"],
            "operator_id": row["operator_id"],
            "role": row["role"],
            "organization_id": row["organization_id"],
            "prospect_dialer_access": bool(row.get("prospect_dialer_access", 0)),
            "agent_dialer_access": bool(row.get("agent_dialer_access", 0)),
            "is_training_context": False,
        }
        # Live departmental authorization: ingest credentials belong to the
        # agent-acquisition domain. A key minted before the operator lost
        # agent access fails closed on the next request with the same generic
        # None/401 (admins bypass via the canonical helper).
        if not has_agent_access(identity):
            return None

        # Best-effort usage telemetry — a failed touch must not reject an
        # otherwise valid scrape.
        try:
            await self.db.execute(
                "UPDATE operator_api_keys SET last_used_at = $1 WHERE id = $2",
                datetime.now(timezone.utc).isoformat(), row["key_id"],
            )
        except Exception:
            logger.exception("last_used_at touch failed (best-effort)")

        return identity
