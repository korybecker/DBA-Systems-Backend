# backend/db/connection.py

from __future__ import annotations

import os
import asyncpg
from typing import AsyncGenerator, Optional
from contextlib import asynccontextmanager
from dotenv import load_dotenv

from db.system_lists import SYSTEM_LIST_IDS
from db.environment import assert_safe_database_environment, validate_database_environment

load_dotenv(os.getenv("DOTENV_FILE", ".env"))

# Load Supabase connection string from .env
DATABASE_URL = os.getenv("DATABASE_URL")

# P3-5: TLS is required by default (Supabase enforces it server-side);
# set DB_SSL=disable only for a local Postgres without TLS support.
DB_SSL = os.getenv("DB_SSL", "require")


def _safe_dsn(operation: str = "read") -> str:
    """Validate the explicit environment + database target before connecting."""
    validate_database_environment(operation=operation)
    dsn = os.getenv("DATABASE_URL")
    if not dsn:
        # Preserve the legacy module-level override when tests inject it
        # explicitly through the environment (never fall back to a stale
        # production-looking default).
        raise RuntimeError("DATABASE_URL is not set.")
    return dsn


async def get_db() -> AsyncGenerator[asyncpg.Connection, None]:
    """
    FastAPI dependency that provides an asyncpg database connection.
    """
    dsn = _safe_dsn("read")
    conn = await asyncpg.connect(dsn, statement_cache_size=0, ssl=DB_SSL)
    try:
        yield conn
    finally:
        await conn.close()

@asynccontextmanager
async def get_db_context(operation: str = "read") -> AsyncGenerator[asyncpg.Connection, None]:
    """
    Context manager for database connections outside of FastAPI routes.
    """
    dsn = _safe_dsn(operation)
    conn = await asyncpg.connect(dsn, statement_cache_size=0, ssl=DB_SSL)
    try:
        yield conn
    finally:
        await conn.close()

async def init_database(max_migration_version: Optional[int] = None) -> None:
    """
    Initialize the database schema on application startup.

    ``max_migration_version`` is an optional test/CI hook for exercising
    upgrade compatibility from an earlier schema head; production calls use
    the default (apply every migration).
    """
    # Fail closed BEFORE opening a connection: migrations/initialization are
    # production writes and require explicit APP_ENV=production plus
    # ALLOW_PRODUCTION_DATABASE_WRITES=true in production.
    assert_safe_database_environment("migrate")
    async with get_db_context(operation="migrate") as conn:
        # Create operators table (Removed COLLATE NOCASE)
        await conn.execute("""
            CREATE TABLE IF NOT EXISTS operators (
                id TEXT PRIMARY KEY,
                username TEXT NOT NULL UNIQUE,
                password_hash TEXT NOT NULL,
                created_at TEXT NOT NULL,
                deleted_at TEXT
            )
        """)

        # Create campaign_lists table
        await conn.execute("""
            CREATE TABLE IF NOT EXISTS campaign_lists (
                id TEXT PRIMARY KEY,
                name TEXT NOT NULL,
                created_at TEXT NOT NULL
            )
        """)

        # campaign_lists.list_type is filtered by prospects/service.py and
        # coalesced by admin/service.py but was never declared in DDL. Add it
        # to the baseline so a fresh DB can seed typed lists (migration 031
        # then only backfills existing rows).
        await conn.execute("ALTER TABLE campaign_lists ADD COLUMN IF NOT EXISTS list_type TEXT;")

        # Buyer-list flag (migration 037; buyer lists became list_type 'BUYER'
        # in migration 073). Retained for analytics/backfill and SMS template
        # selection; the Buyers page now owns these lists.
        await conn.execute(
            "ALTER TABLE campaign_lists ADD COLUMN IF NOT EXISTS is_buyer_list INTEGER NOT NULL DEFAULT 0;"
        )

        # Create agents table
        await conn.execute("""
            CREATE TABLE IF NOT EXISTS agents (
                id TEXT PRIMARY KEY,
                full_name TEXT NOT NULL,
                phone TEXT NOT NULL,
                email TEXT UNIQUE,
                email_status TEXT NOT NULL DEFAULT 'unverified'
                    CHECK (email_status IN ('unknown', 'unverified', 'verified', 'bounced')),
                is_scraped INTEGER NOT NULL DEFAULT 0,
                state_licensed INTEGER DEFAULT 0,
                license_number TEXT,
                connection_status TEXT NOT NULL DEFAULT 'Cold'
                    CHECK (connection_status IN ('Cold', 'Nurture', 'Active Deals')),
                last_contacted_at TEXT,
                created_at TEXT NOT NULL,
                updated_at TEXT NOT NULL,
                deleted_at TEXT
            )
        """)

        # agents.list_id is written and filtered by agents/service.py and
        # declared in agents/schemas.py, but the column was never created in
        # DDL (migration 024 only mentions the FK in a comment). Add it to the
        # baseline so a fresh DB boots with it before migrations run; the
        # supporting index is created by migration 055.
        await conn.execute(
            "ALTER TABLE agents ADD COLUMN IF NOT EXISTS list_id TEXT REFERENCES campaign_lists(id);"
        )

        # Create leads table
        await conn.execute("""
            CREATE TABLE IF NOT EXISTS leads (
                id TEXT PRIMARY KEY,
                source_url TEXT,
                address TEXT NOT NULL,
                listed_price INTEGER,
                arv_override INTEGER,
                owner_name TEXT,
                owner_phone TEXT,
                potential_contacts TEXT,
                lead_source TEXT,
                beds INTEGER,
                baths INTEGER,
                sqft INTEGER,
                year_built INTEGER,
                dom INTEGER,
                price_cuts TEXT,
                raw_description TEXT,
                kanban_stage TEXT NOT NULL DEFAULT 'Prospect'
                    CHECK (kanban_stage IN (
                        'Prospect', 'Agent Listing', 'Ingested', 'Draft Sent',
                        'Offer Submitted', 'Under Contract', 'Sent to Buyers'
                    )),
                estimated_repairs INTEGER,
                hvac_condition TEXT CHECK (hvac_condition IN ('Good', 'Fair', 'Poor')),
                roof_condition TEXT CHECK (roof_condition IN ('Good', 'Fair', 'Poor')),
                motivation_level TEXT CHECK (motivation_level IN ('High', 'Medium', 'Low')),
                offer_type TEXT CHECK (offer_type IN ('Cash', 'Subject-To', 'Seller Finance')),
                loi_pdf_path TEXT,
                offer_submitted_at TEXT,
                contract_signed_at TEXT,
                next_follow_up_at TEXT,
                created_at TEXT NOT NULL,
                updated_at TEXT NOT NULL,
                deleted_at TEXT,
                agent_id TEXT REFERENCES agents(id),
                list_id TEXT REFERENCES campaign_lists(id),
                buyer_intent INTEGER NOT NULL DEFAULT 0
            )
        """)

        # Create markets table
        await conn.execute("""
            CREATE TABLE IF NOT EXISTS markets (
                id TEXT PRIMARY KEY,
                city TEXT NOT NULL,
                state TEXT NOT NULL,
                median_price INTEGER NOT NULL,
                is_active INTEGER NOT NULL DEFAULT 0,
                created_at TEXT,
                updated_at TEXT,
                deleted_at TEXT
            )
        """)

        # Create loi_templates table
        await conn.execute("""
            CREATE TABLE IF NOT EXISTS loi_templates (
                id TEXT PRIMARY KEY,
                offer_type TEXT NOT NULL
                    CHECK (offer_type IN ('Cash', 'Subject-To', 'Seller Finance')),
                label TEXT,
                config TEXT,
                created_at TEXT NOT NULL,
                deleted_at TEXT
            )
        """)

        # Create events table
        await conn.execute("""
            CREATE TABLE IF NOT EXISTS events (
                id TEXT PRIMARY KEY,
                lead_id TEXT REFERENCES leads(id),
                agent_id TEXT REFERENCES agents(id),
                event_time TEXT NOT NULL,
                outcome_notes TEXT,
                status TEXT NOT NULL DEFAULT 'Pending'
                    CHECK (status IN ('Pending', 'Completed', 'Canceled', 'No Show')),
                created_at TEXT NOT NULL,
                updated_at TEXT NOT NULL
            )
        """)

        # Create call_logs table
        await conn.execute("""
            CREATE TABLE IF NOT EXISTS call_logs (
                id TEXT PRIMARY KEY,
                call_sid TEXT UNIQUE,
                recording_sid TEXT,
                lead_id TEXT REFERENCES leads(id) ON DELETE CASCADE,
                agent_id TEXT REFERENCES agents(id) ON DELETE CASCADE,
                direction TEXT NOT NULL,
                duration INTEGER DEFAULT 0,
                recording_url TEXT,
                disposition TEXT,
                created_at TEXT NOT NULL
            )
        """)

        # Create indexes
        await conn.execute("CREATE INDEX IF NOT EXISTS idx_leads_kanban_stage ON leads(kanban_stage)")
        await conn.execute("CREATE INDEX IF NOT EXISTS idx_leads_offer_submitted_at ON leads(offer_submitted_at)")
        await conn.execute("CREATE INDEX IF NOT EXISTS idx_leads_contract_signed_at ON leads(contract_signed_at)")
        await conn.execute("CREATE INDEX IF NOT EXISTS idx_agents_connection_status ON agents(connection_status)")
        await conn.execute("CREATE INDEX IF NOT EXISTS idx_leads_deleted_at ON leads(deleted_at)")
        await conn.execute("CREATE INDEX IF NOT EXISTS idx_agents_deleted_at ON agents(deleted_at)")
        await conn.execute("CREATE INDEX IF NOT EXISTS idx_leads_list_id ON leads(list_id)")
        await conn.execute("CREATE INDEX IF NOT EXISTS idx_leads_agent_id ON leads(agent_id)")
        await conn.execute("CREATE INDEX IF NOT EXISTS idx_leads_lead_source ON leads(lead_source)")
        # Default/board ordering is created_at DESC; without this the sorted
        # read (and the board query) falls back to a full sort.
        await conn.execute("CREATE INDEX IF NOT EXISTS idx_leads_created_at ON leads(created_at)")
        await conn.execute("CREATE INDEX IF NOT EXISTS idx_events_lead_id ON events(lead_id)")
        await conn.execute("CREATE INDEX IF NOT EXISTS idx_events_agent_id ON events(agent_id)")
        await conn.execute("CREATE INDEX IF NOT EXISTS idx_events_event_time ON events(event_time)")
        await conn.execute("CREATE INDEX IF NOT EXISTS idx_call_logs_lead_id ON call_logs(lead_id)")
        await conn.execute("CREATE INDEX IF NOT EXISTS idx_call_logs_agent_id ON call_logs(agent_id)")

        await conn.execute("ALTER TABLE leads ADD COLUMN IF NOT EXISTS owner_email TEXT;")
        await conn.execute("ALTER TABLE leads ADD COLUMN IF NOT EXISTS documenso_document_id TEXT;")
        await conn.execute("ALTER TABLE leads ADD COLUMN IF NOT EXISTS draft_sent_at TEXT;")
        await conn.execute("ALTER TABLE leads ADD COLUMN IF NOT EXISTS buyer_intent INTEGER NOT NULL DEFAULT 0;")

        await _apply_migrations(conn, max_migration_version=max_migration_version)

        # Seed system campaign lists after migrations: the BUYER list_type
        # needs migration 067/073's CHECK before those rows can be inserted.
        for list_id, list_name, list_type in SYSTEM_LIST_IDS:
            await conn.execute("""
                INSERT INTO campaign_lists (id, name, list_type, created_at)
                VALUES ($1, $2, $3, NOW())
                ON CONFLICT (id) DO NOTHING
            """, list_id, list_name, list_type)


async def _apply_migrations(
    conn: asyncpg.Connection,
    max_migration_version: Optional[int] = None,
) -> None:
    # Ensure migration tracking table exists
    await conn.execute("""
        CREATE TABLE IF NOT EXISTS _migrations (
            version INTEGER PRIMARY KEY,
            name TEXT NOT NULL,
            applied_at TEXT NOT NULL
        )
    """)

    # Apply every migration whose version is not yet recorded — NOT merely those
    # above MAX(version). Feature branches can land a higher-numbered migration
    # before a lower one (e.g. 039 is applied, then 038 merges), and a
    # "> current_version" gate would then skip the lower version forever,
    # silently leaving its schema change unapplied (this is how the
    # buyers.email NOT NULL drop in 038 got skipped). Tracking the applied set
    # and applying any missing version keeps migrations order-independent and
    # re-runnable.
    applied_rows = await conn.fetch("SELECT version FROM _migrations")
    applied_versions = {row["version"] for row in applied_rows}

    import os
    import importlib.util
    from datetime import datetime, timezone

    migrations_dir = os.path.join(os.path.dirname(__file__), "migrations")
    if not os.path.isdir(migrations_dir):
        return

    migration_files = sorted(
        f for f in os.listdir(migrations_dir)
        if f.endswith(".py") and not f.startswith("__")
    )

    for filename in migration_files:
        filepath = os.path.join(migrations_dir, filename)

        spec = importlib.util.spec_from_file_location(
            f"db.migrations.{filename[:-3]}", filepath
        )
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)

        version = getattr(module, "MIGRATION_VERSION", None)
        if version is None or not hasattr(module, "get_migration_sql"):
            continue
        if max_migration_version is not None and version > max_migration_version:
            continue
        if version in applied_versions:
            continue

        sql_statements = module.get_migration_sql()
        for sql in sql_statements:
            await conn.execute(sql)

        now = datetime.now(timezone.utc).isoformat()
        await conn.execute(
            "INSERT INTO _migrations (version, name, applied_at) VALUES ($1, $2, $3)",
            version, module.MIGRATION_NAME, now
        )
        applied_versions.add(version)