"""
backend/db/migrations/015_document_library.py

Migration 015: Document library foundation (Phase 1 — registry + audit).

Adds three tables for the document library spec:

- documents: single registry for both draft PDFs (Resend) and official
  Documenso envelopes. Every render/send is one row — drafts and envelopes
  share the same paginated list, org scoping, and lead timeline queries.
  `kind` distinguishes the path; `status` tracks envelope lifecycle when
  applicable. Tenant-scoped via `organization_id`; lead-scoped via
  `lead_id` / `agent_id` (whichever the source used).

- document_events: append-only audit trail for status transitions and
  webhook callbacks (VIEWED / SIGNED / DECLINED / EXPIRED). One row per
  transition; documents updated events written by the webhook handler
  use `actor = 'system:documenso-webhook'`.

- contract_templates: per-org contract overrides with versioning. When
  `organization_id IS NULL` the row is the global default. Organization-
  scoped rows shadow globals of the same `template_key`. Version is
  managed by the app layer; the migration only creates the table.

All statements are idempotent per the migration contract; reruns reuse
the existing tables/constraints/indexes.
"""

MIGRATION_VERSION = 15
MIGRATION_NAME = "015_document_library"


def get_migration_sql() -> list[str]:
    return [
        """
        CREATE TABLE IF NOT EXISTS documents (
            id TEXT PRIMARY KEY,
            organization_id TEXT,
            lead_id TEXT REFERENCES leads(id) ON DELETE SET NULL,
            agent_id TEXT REFERENCES agents(id) ON DELETE SET NULL,
            kind TEXT NOT NULL
                CHECK (kind IN ('draft', 'envelope')),
            template_key TEXT NOT NULL,
            title TEXT NOT NULL,
            status TEXT NOT NULL
                CHECK (status IN (
                    'draft_sent', 'sent', 'viewed',
                    'completed', 'declined', 'expired', 'voided'
                )),
            documenso_document_id TEXT,
            pdf_storage_key TEXT,
            created_by TEXT,
            payload_json TEXT,
            recipient_json TEXT,
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL,
            viewed_at TEXT,
            completed_at TEXT,
            deleted_at TEXT
        )
        """,
        "CREATE INDEX IF NOT EXISTS idx_documents_organization_id ON documents(organization_id)",
        "CREATE INDEX IF NOT EXISTS idx_documents_lead_id ON documents(lead_id)",
        "CREATE INDEX IF NOT EXISTS idx_documents_agent_id ON documents(agent_id)",
        "CREATE INDEX IF NOT EXISTS idx_documents_kind ON documents(kind)",
        "CREATE INDEX IF NOT EXISTS idx_documents_status ON documents(status)",
        "CREATE INDEX IF NOT EXISTS idx_documents_template_key ON documents(template_key)",
        "CREATE INDEX IF NOT EXISTS idx_documents_created_by ON documents(created_by)",
        "CREATE INDEX IF NOT EXISTS idx_documents_created_at ON documents(created_at)",
        "CREATE INDEX IF NOT EXISTS idx_documents_documenso_document_id ON documents(documenso_document_id)",
        "CREATE INDEX IF NOT EXISTS idx_documents_deleted_at ON documents(deleted_at)",
        """
        CREATE TABLE IF NOT EXISTS document_events (
            id TEXT PRIMARY KEY,
            document_id TEXT NOT NULL REFERENCES documents(id) ON DELETE CASCADE,
            event_type TEXT NOT NULL
                CHECK (event_type IN (
                    'created', 'draft_sent', 'sent', 'viewed',
                    'signed', 'completed', 'declined', 'expired', 'voided', 'webhook'
                )),
            actor TEXT,
            meta_json TEXT,
            created_at TEXT NOT NULL
        )
        """,
        "CREATE INDEX IF NOT EXISTS idx_document_events_document_id ON document_events(document_id)",
        "CREATE INDEX IF NOT EXISTS idx_document_events_event_type ON document_events(event_type)",
        "CREATE INDEX IF NOT EXISTS idx_document_events_created_at ON document_events(created_at)",
        """
        CREATE TABLE IF NOT EXISTS contract_templates (
            id TEXT PRIMARY KEY,
            organization_id TEXT,
            template_key TEXT NOT NULL,
            label TEXT NOT NULL,
            version INTEGER NOT NULL DEFAULT 1,
            html_content TEXT,
            defaults_json TEXT,
            config_json TEXT,
            is_active INTEGER NOT NULL DEFAULT 1,
            created_by TEXT,
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL,
            deleted_at TEXT
        )
        """,
        "CREATE INDEX IF NOT EXISTS idx_contract_templates_organization_id ON contract_templates(organization_id)",
        "CREATE INDEX IF NOT EXISTS idx_contract_templates_template_key ON contract_templates(template_key)",
        "CREATE INDEX IF NOT EXISTS idx_contract_templates_is_active ON contract_templates(is_active)",
        "CREATE INDEX IF NOT EXISTS idx_contract_templates_deleted_at ON contract_templates(deleted_at)",
        # Bootstrap columns added via ALTER so existing installs pick them up.
        "ALTER TABLE leads ADD COLUMN IF NOT EXISTS offer_price INTEGER",
        "ALTER TABLE leads ADD COLUMN IF NOT EXISTS offer_sent_at TEXT",
        # Seed the five canonical contract defaults (global scope) if empty.
        """
        INSERT INTO contract_templates (id, organization_id, template_key, label, version, defaults_json, is_active, created_at, updated_at)
        VALUES
            ('tpl_dts_purchase_agreement', NULL, 'dts_purchase_agreement', 'DTS Purchase Agreement', 1, '{"earnest_money": 1000, "closing_days": 30, "due_diligence_days": 30}', 1, NOW()::text, NOW()::text),
            ('tpl_agent_purchase_agreement', NULL, 'agent_purchase_agreement', 'Agent Purchase Agreement', 1, '{"earnest_money": 1000, "closing_days": 30, "due_diligence_days": 14}', 1, NOW()::text, NOW()::text),
            ('tpl_creative_agent_agreement', NULL, 'creative_agent_agreement', 'Creative (Seller Financing) Agreement', 1, '{"earnest_money": 1000, "closing_days": 30, "due_diligence_days": 14}', 1, NOW()::text, NOW()::text),
            ('tpl_novation_agreement', NULL, 'novation_agreement', 'Novation (Flip) Agreement', 1, '{"earnest_money": 1000, "closing_days": 30, "flip_days": 120}', 1, NOW()::text, NOW()::text),
            ('tpl_cash_purchase_agreement', NULL, 'cash_purchase_agreement', 'Cash Purchase Agreement', 1, '{"earnest_money": 1000, "closing_days": 30, "due_diligence_days": 30}', 1, NOW()::text, NOW()::text)
        ON CONFLICT (id) DO NOTHING
        """,
    ]
