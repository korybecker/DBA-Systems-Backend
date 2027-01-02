"""
backend/scripts/phase5f_reconciliation_audit.py

Read-only Phase 5F.1B.5 legacy-data reconciliation audit and dry-run CLI.

This tool never mutates data. Every mode opens a PostgreSQL read-only
transaction (`BEGIN ... READ ONLY`) and verifies `transaction_read_only = on`
before running a single query, so write attempts fail inside the database
engine itself.

Usage (local/test target):
    DOTENV_FILE=.env.test APP_ENV=test backend/venv/Scripts/python \
        backend/scripts/phase5f_reconciliation_audit.py --mode audit --output-dir out

Usage (production read-only audit; runbook in docs/PHASE5F_PROGRESS.md):
    APP_ENV=production DATABASE_URL=... backend/venv/Scripts/python \
        backend/scripts/phase5f_reconciliation_audit.py --mode audit --output-dir out

Modes:
    audit     Full classification, ambiguity report, worklist, and proposals.
    dry-run   Same read-only manifest (proposal manifest) for reconciliation
              review; writes nothing and is fingerprint/checksum deterministic.

Safety:
    - Uses the shared db.environment guard with operation="read".
    - Uses one REPEATABLE READ READ ONLY transaction per run.
    - Emits a target database fingerprint and canonical manifest checksum.
    - Never derives ownership/contribution/financial/performance attribution
      from activity, notes, list membership, or acquisition credit.
"""

from __future__ import annotations

import argparse
import asyncio
import hashlib
import json
import os
import sys
from collections import defaultdict
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit

import asyncpg
from dotenv import load_dotenv

BACKEND_DIR = Path(__file__).resolve().parents[1]
if str(BACKEND_DIR) not in sys.path:
    sys.path.insert(0, str(BACKEND_DIR))

_env_file = os.getenv("DOTENV_FILE")
if _env_file:
    _env_path = Path(_env_file)
    load_dotenv(_env_path if _env_path.is_absolute() else BACKEND_DIR / _env_path)
else:
    load_dotenv(BACKEND_DIR / ".env")

from core.demo import DEMO_ORG_ID  # noqa: E402
from core.training import is_training_org  # noqa: E402
from db.connection import get_db_context  # noqa: E402
from db.environment import assert_safe_database_environment, resolve_app_env  # noqa: E402
from db.system_lists import SYSTEM_LIST_IDS_SET  # noqa: E402

MANIFEST_SCHEMA_VERSION = 1
TOOL_NAME = "phase5f_reconciliation_audit"
READ_ONLY_MODES = ("audit", "dry-run")

READ_ONLY_SQLSTATE = "25006"

FINGERPRINT_TABLES = (
    "organizations",
    "operators",
    "buyers",
    "agents",
    "leads",
    "events",
    "event_assignment_history",
    "campaign_lists",
    "campaign_memberships",
    "contact_work_state",
    "work_allocations",
    "communication_obligations",
    "relationship_ownership_history",
    "relationship_status_history",
    "contact_acquisition_events",
    "relationship_contributions",
    "contact_meaningful_interactions",
    "contact_reservations",
    "call_logs",
    "documents",
    "sms_conversations",
    "sms_messages",
    "sms_conversation_commitments",
    "deals",
    "deal_responsibilities",
    "deal_responsibility_history",
    "deal_handoffs",
    "deal_tasks",
    "lead_opportunity_responsibility_history",
    "opportunity_handoffs",
    "buyer_qualification_history",
)

RELATIONSHIP_STATUSES = ("Nurture", "Active", "Dormant")

NO_ANSWER_LISTS = frozenset(
    {
        "agent-no-answer-list",
        "buyer-no-answer-list",
        "prospect-no-answer-list",
        "prospect-facebook-no-answer-list",
    }
)
CALLBACK_LISTS = frozenset(
    {
        "agent-callbacks-list",
        "buyer-callbacks-list",
        "prospect-callbacks-list",
        "prospect-callbacks-unknown-list",
    }
)
TEXTED_BACK_LISTS = frozenset(
    {
        "agent-texted-back-list",
        "buyer-texted-back-list",
        "prospect-texted-back-list",
    }
)
RELATIONSHIP_LISTS = {
    "agent": frozenset({"agent-nurture-list", "agent-active-deals-list"}),
    "buyer": frozenset({"buyer-nurture-list", "buyer-active-deals-list"}),
}
ORDINARY_DIALING_LISTS = frozenset(
    {
        "agent-call-again-list",
        "buyer-call-again-list",
        "prospect-call-again-list",
        "prospect-facebook-list",
    }
)
ACTIVE_OPPORTUNITY_STAGES = frozenset(
    {"Ingested", "Draft Sent", "Offer Submitted", "Under Contract", "Sent to Buyers"}
)
OPEN_CALLBACK_STATES = frozenset({"needs_callback", "scheduled"})
OPEN_MESSAGE_STATES = frozenset({"needs_response", "awaiting_reply"})
OPEN_COMMITMENT_STATES = frozenset({"pending", "overdue", "open"})
ACTIVE_DEAL_STAGES = frozenset(
    {"buyer_interest", "negotiating", "assignment_pending", "assignment_signed", "pending_closing"}
)
POST_CONTRACT_DEAL_STAGES = frozenset(
    {"assignment_pending", "assignment_signed", "pending_closing"}
)

RULE_CATALOG = [
    {
        "code": "A_PRESERVE_UNTOUCHED",
        "category": "A",
        "description": "Untouched contacts without work evidence; preserve unchanged.",
    },
    {
        "code": "A_PRESERVE_DIALING_INVENTORY",
        "category": "A",
        "description": "Ordinary dialing inventory; preserve records, list provenance and eligibility.",
    },
    {
        "code": "B_PRESERVE_NO_ANSWER",
        "category": "B",
        "description": "No Answer evidence; preserve attempts, retry policy and work-state evidence.",
    },
    {
        "code": "C_RELATIONSHIP_OWNERSHIP",
        "category": "C",
        "description": "Nurture/Active/Dormant contacts: restore only from explicit ownership ledgers, otherwise review.",
    },
    {
        "code": "D_PRESERVE_OBLIGATION",
        "category": "D",
        "description": "Open callbacks/texted-back/SMS obligations; never cold inventory; preserve deadlines and responsibility.",
    },
    {
        "code": "E_OPPORTUNITY_DEAL_RESPONSIBILITY",
        "category": "E",
        "description": "Active opportunities and deals: separate acquisition, disposition and transaction coordination responsibility; preserve agent-linked semantics.",
    },
    {
        "code": "F_CALENDAR_RESPONSIBILITY",
        "category": "F",
        "description": "Calendar events/follow-ups: preserve scheduling, assignees, assignment history and completion evidence.",
    },
    {
        "code": "G_LEGACY_ORGANIZATION",
        "category": "G",
        "description": "Legacy organization records: intentional shared, orphaned, unexplained NULL, cross-organization, unapproved organizations.",
    },
]


class ReadOnlyEnforcementError(RuntimeError):
    """Raised when PostgreSQL does not confirm the read-only transaction."""


@asynccontextmanager
async def read_only_transaction(conn: asyncpg.Connection):
    """Open a database-enforced READ ONLY repeatable-read transaction."""
    async with conn.transaction(isolation="repeatable_read", readonly=True):
        state = await conn.fetchval("SHOW transaction_read_only")
        if str(state).lower() != "on":
            raise ReadOnlyEnforcementError(
                "PostgreSQL did not enable transaction_read_only; refusing to audit."
            )
        yield conn


def _sha256(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def _canonical_json(payload: Any) -> str:
    return json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=True)


def _safe_target_metadata() -> dict[str, Any]:
    url = os.getenv("DATABASE_URL", "")
    parsed = urlsplit(url)
    return {
        "app_env": resolve_app_env(os.environ),
        "host": parsed.hostname or "",
        "port": parsed.port,
        "database": (parsed.path or "").lstrip("/"),
    }


def _row_identifier(table: str, row: dict[str, Any]) -> str:
    if row.get("id"):
        return str(row["id"])
    if table == "contact_work_state":
        return f"{row.get('entity_type')}:{row.get('entity_id')}"
    parts = [
        f"{key}={row.get(key)}"
        for key in sorted(row)
        if row.get(key) is not None
    ]
    return "|".join(parts)[:200] or "unknown"


def _display_name(record: dict[str, Any]) -> str:
    for key in (
        "full_name",
        "address",
        "owner_name",
        "name",
        "contact_name_snapshot",
        "contact_name",
        "title",
        "username",
        "event_time",
    ):
        value = record.get(key)
        if value:
            return str(value)
    return str(record.get("id") or "")


class Collector:
    """Deterministic accumulator for counts, proposals and ambiguities."""

    def __init__(self) -> None:
        self.record_totals: dict[str, int] = defaultdict(int)
        self.by_record_type: dict[str, int] = defaultdict(int)
        self.by_category: dict[str, dict[str, int]] = defaultdict(lambda: defaultdict(int))
        self.by_discrepancy: dict[str, int] = defaultdict(int)
        self.preserved: dict[str, int] = defaultdict(int)
        self.intentional_shared: dict[str, Any] = {
            "shared_system_list_ids": [],
            "confirmed_public_buyer_ids": [],
            "counts": {},
        }
        self.excluded_scopes: dict[str, Any] = {
            "organization_ids": [],
            "record_counts": {},
        }
        self.dialing_provenance: dict[str, dict[str, int]] = defaultdict(lambda: defaultdict(int))
        self.cold_inventory: dict[str, Any] = {
            "eligible_counts": defaultdict(int),
            "excluded_obligation_contact_ids": [],
            "preserved_fields": [
                "list_id",
                "original_campaign_list_id",
                "no_answer_count",
                "last_contacted_at",
                "contact_work_state",
                "work_allocations",
            ],
        }
        self._proposals: dict[tuple, dict[str, Any]] = {}
        self._ambiguities: dict[tuple, dict[str, Any]] = {}

    def count(self, category: str, record_type: str, discrepancy: str, n: int = 1) -> None:
        if n <= 0:
            return
        self.by_record_type[record_type] += n
        self.by_category[category][record_type] += n
        self.by_discrepancy[discrepancy] += n

    def preserve(self, category: str, record_type: str, discrepancy: str, n: int = 1) -> None:
        if n <= 0:
            return
        self.preserved[discrepancy] += n
        self.count(category, record_type, discrepancy, n)

    def add_proposal(
        self,
        *,
        category: str,
        record_type: str,
        record_id: str,
        rule: str,
        discrepancy: str,
        field: str,
        current_value: Any,
        proposed_value: Any,
        evidence: list[dict[str, Any]],
        reason: str,
        requires_management_approval: bool = True,
        display_name: str | None = None,
        organization_id: str | None = None,
    ) -> None:
        key = (record_type, record_id, field)
        if key in self._proposals:
            return
        evidence_sorted = sorted(
            evidence,
            key=lambda item: _canonical_json(item),
        )
        proposal_id = _sha256(
            _canonical_json(
                {
                    "record_type": record_type,
                    "record_id": record_id,
                    "field": field,
                    "proposed_value": proposed_value,
                    "rule": rule,
                }
            )
        )[:16]
        self._proposals[key] = {
            "proposal_id": proposal_id,
            "category": category,
            "record_type": record_type,
            "record_id": record_id,
            "display_name": display_name or record_id,
            "organization_id": organization_id,
            "rule": rule,
            "discrepancy": discrepancy,
            "field": field,
            "current_value": current_value,
            "proposed_value": proposed_value,
            "requires_management_approval": requires_management_approval,
            "reason": reason,
            "evidence": evidence_sorted,
        }
        self.count(category, record_type, discrepancy, 1)

    def add_ambiguity(
        self,
        *,
        category: str,
        record_type: str,
        record_id: str,
        issue_code: str,
        reasons: list[str],
        evidence: Any,
        suggested_action: str,
        priority: str = "medium",
        display_name: str | None = None,
        organization_id: str | None = None,
        classification: str = "management_review_required",
    ) -> None:
        key = (record_type, record_id, issue_code)
        existing = self._ambiguities.get(key)
        cleaned_reasons = sorted({str(r) for r in reasons if r})
        if existing:
            existing["reasons"] = sorted(set(existing["reasons"]) | set(cleaned_reasons))
            existing["priority"] = _max_priority(existing["priority"], priority)
            return
        ambiguity_id = _sha256(
            _canonical_json(
                {
                    "record_type": record_type,
                    "record_id": record_id,
                    "issue_code": issue_code,
                }
            )
        )[:16]
        self._ambiguities[key] = {
            "ambiguity_id": ambiguity_id,
            "category": category,
            "record_type": record_type,
            "record_id": record_id,
            "display_name": display_name or record_id,
            "organization_id": organization_id,
            "issue_code": issue_code,
            "classification": classification,
            "requires_management_review": True,
            "priority": priority,
            "reasons": cleaned_reasons,
            "evidence": evidence,
            "suggested_action": suggested_action,
        }
        self.count(category, record_type, issue_code, 1)

    @property
    def proposals(self) -> list[dict[str, Any]]:
        return sorted(
            self._proposals.values(),
            key=lambda p: (
                p["category"],
                p["record_type"],
                p["record_id"],
                p["field"],
                p["rule"],
            ),
        )

    @property
    def ambiguities(self) -> list[dict[str, Any]]:
        return sorted(
            self._ambiguities.values(),
            key=lambda a: (
                a["category"],
                a["priority"],
                a["record_type"],
                a["record_id"],
                a["issue_code"],
            ),
        )


_PRIORITY_RANK = {"low": 1, "medium": 2, "high": 3}


def _max_priority(a: str, b: str) -> str:
    return a if _PRIORITY_RANK.get(a, 0) >= _PRIORITY_RANK.get(b, 0) else b


async def _count_rows(conn: asyncpg.Connection, sql: str, *params: Any) -> int:
    value = await conn.fetchval(sql, *params)
    return int(value or 0)


async def compute_database_fingerprint(conn: asyncpg.Connection) -> dict[str, Any]:
    table_entries: dict[str, Any] = {}
    for table in FINGERPRINT_TABLES:
        # nosemgrep: python.lang.security.audit.sqli.asyncpg-sqli.asyncpg-sqli
        exists = await conn.fetchval(
            "SELECT to_regclass($1) IS NOT NULL", f"public.{table}"
        )
        if not exists:
            table_entries[table] = {
                "exists": False,
                "row_count": 0,
                "content_digest": "missing",
            }
            continue
        # nosemgrep: python.lang.security.audit.sqli.asyncpg-sqli.asyncpg-sqli
        row = await conn.fetchrow(
            f"""
            SELECT COUNT(*) AS row_count,
                   COALESCE(SUM(('x' || SUBSTR(MD5(t::text), 1, 15))::bit(60)::bigint::numeric), 0)::TEXT AS sum_a,
                   COALESCE(SUM(('x' || SUBSTR(MD5(t::text), 16, 15))::bit(60)::bigint::numeric), 0)::TEXT AS sum_b
            FROM "{table}" t
            """
        )
        row_count = int(row["row_count"] or 0)
        digest = _sha256(f"{row_count}:{row['sum_a']}:{row['sum_b']}")
        table_entries[table] = {
            "exists": True,
            "row_count": row_count,
            "content_digest": digest,
        }
    combined = _sha256(_canonical_json(table_entries))
    return {"tables": table_entries, "combined_sha256": combined}


def _op_review(op: dict[str, Any] | None, organization_id: str | None) -> tuple[bool, str | None]:
    if not op:
        return False, "operator_missing"
    if op.get("deleted_at"):
        return False, "operator_deleted"
    if not op.get("is_active"):
        return False, "operator_inactive"
    if organization_id is not None and op.get("organization_id") != organization_id:
        return False, "operator_belongs_to_other_organization"
    if is_training_org(op.get("organization_id")) or op.get("organization_id") == DEMO_ORG_ID:
        return False, "operator_in_excluded_scope"
    return True, None


async def build_reconciliation_manifest(
    conn: asyncpg.Connection,
    *,
    mode: str = "audit",
    target_metadata: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Build the deterministic reconciliation manifest inside a read-only transaction."""
    if mode not in READ_ONLY_MODES:
        raise ValueError(f"Unsupported mode: {mode}")

    async with read_only_transaction(conn):
        collector = Collector()
        fingerprint = await compute_database_fingerprint(conn)
        migration_head = await conn.fetchval("SELECT MAX(version) FROM _migrations")

        org_rows = await conn.fetch(
            "SELECT id, name, is_approved, is_demo, created_at "
            "FROM organizations ORDER BY id"
        )
        orgs = {r["id"]: dict(r) for r in org_rows}
        excluded_orgs = {
            oid
            for oid, row in orgs.items()
            if is_training_org(oid) or oid == DEMO_ORG_ID or bool(row.get("is_demo"))
        }
        valid_orgs = set(orgs) - excluded_orgs
        collector.excluded_scopes["organization_ids"] = sorted(excluded_orgs)

        op_rows = await conn.fetch(
            """
            SELECT id, username, first_name, last_name, role, organization_id,
                   is_active, deleted_at
            FROM operators
            """
        )
        operators = {r["id"]: dict(r) for r in op_rows}

        # ── Contact inventories ────────────────────────────────────────────
        buyer_rows = await conn.fetch("SELECT * FROM buyers")
        agent_rows = await conn.fetch("SELECT * FROM agents")
        lead_rows = await conn.fetch("SELECT * FROM leads")
        buyers = {r["id"]: dict(r) for r in buyer_rows}
        agents = {r["id"]: dict(r) for r in agent_rows}
        leads = {r["id"]: dict(r) for r in lead_rows}
        contacts_by_type = {"buyer": buyers, "agent": agents, "lead": leads}
        contact_display = {
            "buyer": lambda r: _display_name(r),
            "agent": lambda r: _display_name(r),
            "lead": lambda r: str(r.get("address") or r.get("owner_name") or r["id"]),
        }

        def in_scope_org(org_id: str | None) -> bool:
            return bool(org_id) and org_id in valid_orgs

        scope_contacts_by_type: dict[str, dict[str, dict[str, Any]]] = {
            "buyer": {
                cid: row
                for cid, row in buyers.items()
                if not row.get("deleted_at") and in_scope_org(row.get("organization_id"))
            },
            "agent": {
                cid: row
                for cid, row in agents.items()
                if not row.get("deleted_at") and in_scope_org(row.get("organization_id"))
            },
            "lead": {
                cid: row
                for cid, row in leads.items()
                if not row.get("deleted_at") and in_scope_org(row.get("organization_id"))
            },
        }

        for table, rows in (("buyers", buyers), ("agents", agents), ("leads", leads)):
            collector.record_totals[table] = len(rows)
            collector.excluded_scopes["record_counts"][table] = sum(
                1 for r in rows.values() if r.get("organization_id") in excluded_orgs
            )

        # ── Open obligations and SMS commitments ────────────────────────────
        obligation_rows = await conn.fetch(
            f"""
            SELECT o.*, c.assigned_operator_id AS conversation_assigned_operator_id,
                   c.entity_kind AS conversation_entity_kind,
                   c.entity_id AS conversation_entity_id
            FROM communication_obligations o
            LEFT JOIN sms_conversations c ON c.id = o.conversation_id
            WHERE o.resolved_at IS NULL
              AND o.dismissed_at IS NULL
              AND o.merged_into_obligation_id IS NULL
              AND (
                    (o.kind = 'callback' AND o.state = ANY($1::TEXT[]))
                 OR (o.kind = 'message_response' AND o.state = ANY($2::TEXT[]))
              )
            ORDER BY o.id
            """,
            sorted(OPEN_CALLBACK_STATES),
            sorted(OPEN_MESSAGE_STATES),
        )
        open_obligations = [
            dict(r)
            for r in obligation_rows
            if r["organization_id"] in valid_orgs
        ]
        open_obligation_by_contact: dict[tuple[str, str], list[dict[str, Any]]] = defaultdict(list)
        for ob in open_obligations:
            if ob.get("contact_type") and ob.get("contact_id"):
                open_obligation_by_contact[(ob["contact_type"], ob["contact_id"])].append(ob)

        commitment_rows = await conn.fetch(
            f"""
            SELECT sc.*, c.entity_kind AS conversation_entity_kind,
                   c.entity_id AS conversation_entity_id,
                   c.assigned_operator_id AS conversation_assigned_operator_id
            FROM sms_conversation_commitments sc
            LEFT JOIN sms_conversations c ON c.id = sc.conversation_id
            WHERE sc.status = ANY($1::TEXT[])
            ORDER BY sc.id
            """,
            sorted(OPEN_COMMITMENT_STATES),
        )
        open_commitments = [
            dict(r) for r in commitment_rows if r["organization_id"] in valid_orgs
        ]

        def commitment_contact_key(commitment: dict[str, Any]) -> tuple[str, str] | None:
            kind = commitment.get("conversation_entity_kind")
            eid = commitment.get("conversation_entity_id")
            if kind == "prospect":
                kind = "lead"
            if kind in ("agent", "buyer", "lead") and eid:
                return (kind, eid)
            return None

        for commitment in open_commitments:
            key = commitment_contact_key(commitment)
            if key:
                open_obligation_by_contact[key].append(commitment)

        # ── Work state and no-answer evidence ───────────────────────────────
        work_state_rows = await conn.fetch("SELECT * FROM contact_work_state")
        work_states = {
            (r["entity_type"], r["entity_id"]): dict(r) for r in work_state_rows
        }
        call_evidence_counts: dict[str, int] = defaultdict(int)
        call_evidence_ids: dict[str, set[str]] = defaultdict(set)
        for r in await conn.fetch(
            "SELECT lead_id, agent_id, buyer_id FROM call_logs"
        ):
            for kind, column in (("lead", "lead_id"), ("agent", "agent_id"), ("buyer", "buyer_id")):
                if r[column]:
                    call_evidence_counts[kind] += 1
                    call_evidence_ids[kind].add(r[column])
        sms_evidence_counts: dict[str, int] = defaultdict(int)
        sms_evidence_ids: dict[str, set[str]] = defaultdict(set)
        for r in await conn.fetch(
            "SELECT entity_kind, entity_id FROM sms_conversations WHERE entity_id IS NOT NULL"
        ):
            kind = "lead" if r["entity_kind"] == "prospect" else r["entity_kind"]
            sms_evidence_counts[kind] += 1
            sms_evidence_ids[kind].add(r["entity_id"])
        event_evidence_counts: dict[str, int] = defaultdict(int)
        event_evidence_ids: dict[str, set[str]] = defaultdict(set)
        for r in await conn.fetch(
            """
            SELECT lead_id, agent_id, buyer_id FROM events
            WHERE deleted_at IS NULL
              AND (lead_id IS NOT NULL OR agent_id IS NOT NULL OR buyer_id IS NOT NULL)
            """
        ):
            for kind, column in (("lead", "lead_id"), ("agent", "agent_id"), ("buyer", "buyer_id")):
                if r[column]:
                    event_evidence_counts[kind] += 1
                    event_evidence_ids[kind].add(r[column])
        history_evidence_rows = await conn.fetch(
            """
            SELECT entity_type, entity_id FROM relationship_ownership_history
            UNION ALL
            SELECT entity_type, entity_id FROM relationship_status_history
            """
        )
        history_evidence = {(r["entity_type"], r["entity_id"]) for r in history_evidence_rows}

        def has_open_obligation(entity_type: str, entity_id: str) -> bool:
            return bool(open_obligation_by_contact.get((entity_type, entity_id)))

        def no_answer_evidence(entity_type: str, row: dict[str, Any]) -> bool:
            if int(row.get("no_answer_count") or 0) > 0:
                return True
            if row.get("list_id") in NO_ANSWER_LISTS:
                return True
            ws = work_states.get((entity_type, row["id"]))
            if ws and int(ws.get("no_contact_attempt_count") or 0) > 0:
                return True
            return False

        def relationship_record(entity_type: str, row: dict[str, Any]) -> bool:
            if entity_type == "buyer":
                if (row.get("relationship_status") or "Cold") in RELATIONSHIP_STATUSES:
                    return True
                return row.get("list_id") in RELATIONSHIP_LISTS["buyer"]
            if entity_type == "agent":
                if (row.get("connection_status") or "Cold") in RELATIONSHIP_STATUSES:
                    return True
                return row.get("list_id") in RELATIONSHIP_LISTS["agent"]
            return False

        # ── Ownership and assignment history ────────────────────────────────
        ownership_history_rows = await conn.fetch(
            """
            SELECT id, organization_id, entity_type, entity_id,
                   previous_owner_operator_id, new_owner_operator_id,
                   changed_by_operator_id, action, created_at, reason,
                   assignment_purpose
            FROM relationship_ownership_history
            ORDER BY entity_type, entity_id, created_at DESC, id DESC
            """
        )
        ownership_history: dict[tuple[str, str], list[dict[str, Any]]] = defaultdict(list)
        for r in ownership_history_rows:
            ownership_history[(r["entity_type"], r["entity_id"])].append(dict(r))

        relationship_ledger = {
            "agent": "owner_operator_id",
            "buyer": "assigned_representative_id",
        }

        def latest_ledger_owner(entity_type: str, entity_id: str) -> tuple[dict[str, Any] | None, list[str]]:
            rows = ownership_history.get((entity_type, entity_id), [])
            if not rows:
                return None, ["no_explicit_ownership_ledger_entry"]
            latest = rows[0]
            if len(rows) > 1 and rows[1].get("created_at") == latest.get("created_at"):
                if rows[1].get("new_owner_operator_id") != latest.get("new_owner_operator_id"):
                    return None, ["conflicting_ownership_ledger_entries_at_same_timestamp"]
            return latest, []

        # ── Category B/D/C/A classification for contacts ────────────────────
        for entity_type in ("buyer", "agent", "lead"):
            for cid, row in sorted(scope_contacts_by_type[entity_type].items()):
                org_id = row.get("organization_id")
                display = contact_display[entity_type](row)
                if has_open_obligation(entity_type, cid):
                    collector.preserve(
                        "D", entity_type, "D_PRESERVE_OUTSTANDING_OBLIGATION", 1
                    )
                    collector.cold_inventory["excluded_obligation_contact_ids"].append(cid)
                    continue
                if relationship_record(entity_type, row):
                    continue
                if entity_type == "lead" and row.get("kanban_stage") in ACTIVE_OPPORTUNITY_STAGES:
                    continue
                if no_answer_evidence(entity_type, row):
                    collector.preserve("B", entity_type, "B_PRESERVE_NO_ANSWER", 1)
                    continue
                if row.get("list_id") in CALLBACK_LISTS or row.get("list_id") in TEXTED_BACK_LISTS:
                    # Outstanding legacy callback/texted-back work states remain
                    # obligations; they are never ordinary cold inventory.
                    collector.preserve(
                        "D", entity_type, "D_PRESERVE_LEGACY_OBLIGATION_LIST", 1
                    )
                    collector.cold_inventory["excluded_obligation_contact_ids"].append(cid)
                    continue
                # Category A: untouched contacts and ordinary dialing inventory
                ws = work_states.get((entity_type, cid))
                has_work_evidence = any(
                    [
                        cid in call_evidence_ids.get(entity_type, set()),
                        cid in sms_evidence_ids.get(entity_type, set()),
                        cid in event_evidence_ids.get(entity_type, set()),
                        row.get("last_contacted_at") is not None,
                        row.get("last_meaningful_interaction_at") is not None,
                        ws is not None,
                        (entity_type, cid) in history_evidence,
                        int(row.get("no_answer_count") or 0) > 0,
                    ]
                )
                provenance = row.get("list_id") or "__unassigned__"
                collector.dialing_provenance[entity_type][provenance] += 1
                if not has_work_evidence:
                    collector.preserve("A", entity_type, "A_PRESERVE_UNTOUCHED", 1)
                else:
                    collector.preserve(
                        "A", entity_type, "A_PRESERVE_DIALING_INVENTORY", 1
                    )
                collector.cold_inventory["eligible_counts"][entity_type] += 1

        # ── Category B evidence counts ──────────────────────────────────────
        no_answer_counts = {
            "buyers_with_no_answer_count": await _count_rows(
                conn,
                """
                SELECT COUNT(*) FROM buyers
                WHERE deleted_at IS NULL
                  AND (no_answer_count > 0 OR list_id = ANY($1::TEXT[]))
                """,
                sorted(NO_ANSWER_LISTS),
            ),
            "agents_with_no_answer_count": await _count_rows(
                conn,
                """
                SELECT COUNT(*) FROM agents
                WHERE deleted_at IS NULL
                  AND (no_answer_count > 0 OR list_id = ANY($1::TEXT[]))
                """,
                sorted(NO_ANSWER_LISTS),
            ),
            "leads_with_no_answer_list_or_work_state": await _count_rows(
                conn,
                """
                SELECT COUNT(*) FROM leads l
                WHERE l.deleted_at IS NULL
                  AND (
                    l.list_id = ANY($1::TEXT[])
                    OR EXISTS (
                        SELECT 1 FROM contact_work_state ws
                        WHERE ws.entity_type = 'lead' AND ws.entity_id = l.id
                          AND ws.no_contact_attempt_count > 0
                    )
                  )
                """,
                sorted(NO_ANSWER_LISTS),
            ),
            "contact_work_state_rows": len(work_states),
            "no_contact_attempt_rows": sum(
                1
                for ws in work_states.values()
                if int(ws.get("no_contact_attempt_count") or 0) > 0
            ),
        }
        collector.preserved["B_evidence"] = no_answer_counts

        # ── Category C: relationship ownership ──────────────────────────────
        for entity_type in ("buyer", "agent"):
            owner_field = relationship_ledger[entity_type]
            for cid, row in sorted(scope_contacts_by_type[entity_type].items()):
                if not relationship_record(entity_type, row):
                    continue
                org_id = row.get("organization_id")
                display = contact_display[entity_type](row)
                current_owner = row.get(owner_field)
                collector.count(
                    "C", entity_type, "C_RELATIONSHIP_IN_SCOPE", 1
                )
                if not current_owner:
                    latest, ledger_issues = latest_ledger_owner(entity_type, cid)
                    if latest is not None:
                        action = (latest.get("action") or "").lower()
                        candidate = latest.get("new_owner_operator_id")
                        valid, op_issue = _op_review(operators.get(candidate), org_id)
                        if action in ("removed", "unassigned", "released") or not candidate:
                            collector.add_ambiguity(
                                category="C",
                                record_type=entity_type,
                                record_id=cid,
                                display_name=display,
                                organization_id=org_id,
                                issue_code="missing_relationship_ownership",
                                reasons=[
                                    "relationship_status_in_scope_requires_owner",
                                    "latest_explicit_ownership_ledger_entry_is_release_or_empty",
                                ],
                                evidence={
                                    "relationship_status": row.get("relationship_status")
                                    or row.get("connection_status"),
                                    "list_id": row.get("list_id"),
                                    "latest_ledger": latest,
                                },
                                suggested_action=(
                                    "Review the relationship owner with management and "
                                    "assign an owner explicitly; the ledger's last action "
                                    "did not leave an owner in place."
                                ),
                                priority="high",
                            )
                        elif valid:
                            collector.add_proposal(
                                category="C",
                                record_type=entity_type,
                                record_id=cid,
                                display_name=display,
                                organization_id=org_id,
                                rule="restore_relationship_owner_from_explicit_ledger",
                                discrepancy="missing_ownership_restorable_from_ledger",
                                field=owner_field,
                                current_value=None,
                                proposed_value=candidate,
                                evidence=[
                                    {
                                        "source_table": "relationship_ownership_history",
                                        "source_id": latest.get("id"),
                                        "action": latest.get("action"),
                                        "new_owner_operator_id": candidate,
                                        "created_at": latest.get("created_at"),
                                    },
                                    {
                                        "source_table": entity_type + "s",
                                        "source_id": cid,
                                        "organization_id": org_id,
                                        "relationship_status": row.get("relationship_status")
                                        or row.get("connection_status"),
                                    },
                                ],
                                reason=(
                                    "Relationship is in Nurture/Active/Dormant scope with "
                                    "no current owner; the latest explicit ownership ledger "
                                    "entry names a valid active same-organization operator."
                                ),
                            )
                        else:
                            collector.add_ambiguity(
                                category="C",
                                record_type=entity_type,
                                record_id=cid,
                                display_name=display,
                                organization_id=org_id,
                                issue_code="missing_relationship_ownership",
                                reasons=[
                                    "relationship_status_in_scope_requires_owner",
                                    f"ledger_candidate_rejected:{op_issue or 'invalid'}",
                                ],
                                evidence={
                                    "relationship_status": row.get("relationship_status")
                                    or row.get("connection_status"),
                                    "list_id": row.get("list_id"),
                                    "latest_ledger": latest,
                                },
                                suggested_action=(
                                    "Management must confirm ownership; the explicit "
                                    "ledger candidate is not a valid active same-org operator."
                                ),
                                priority="high",
                            )
                    else:
                        collector.add_ambiguity(
                            category="C",
                            record_type=entity_type,
                            record_id=cid,
                            display_name=display,
                            organization_id=org_id,
                            issue_code="missing_relationship_ownership",
                            reasons=[
                                "relationship_status_in_scope_requires_owner",
                                *ledger_issues,
                            ],
                            evidence={
                                "relationship_status": row.get("relationship_status")
                                or row.get("connection_status"),
                                "list_id": row.get("list_id"),
                                "acquisition_credit_operator_id": row.get(
                                    "acquired_by_operator_id"
                                ),
                                "executed_assignment_operator_id": row.get(
                                    "assigned_representative_id"
                                ),
                            },
                            suggested_action=(
                                "Assign the relationship owner after management review. "
                                "Activity, notes, list membership, and acquisition credit "
                                "are not ownership evidence and were not used as proposals."
                            ),
                            priority="high",
                        )
                else:
                    valid, op_issue = _op_review(operators.get(current_owner), org_id)
                    if not valid:
                        collector.add_ambiguity(
                            category="C",
                            record_type=entity_type,
                            record_id=cid,
                            display_name=display,
                            organization_id=org_id,
                            issue_code="conflicting_relationship_attribution",
                            reasons=[
                                "current_owner_invalid_or_cross_org",
                                op_issue or "invalid_owner",
                            ],
                            evidence={
                                "current_owner_operator_id": current_owner,
                                "relationship_status": row.get("relationship_status")
                                or row.get("connection_status"),
                            },
                            suggested_action=(
                                "Resolve the current owner reference (missing, inactive, "
                                "deleted, or cross-organization) before any reconciliation."
                            ),
                            priority="high",
                        )
                    latest_rows = ownership_history.get((entity_type, cid), [])
                    if latest_rows:
                        latest = latest_rows[0]
                        ledger_candidate = latest.get("new_owner_operator_id")
                        if (
                            ledger_candidate
                            and ledger_candidate != current_owner
                            and (latest.get("action") or "").lower()
                            in ("assigned", "reassigned", "auto_assigned")
                        ):
                            collector.add_ambiguity(
                                category="C",
                                record_type=entity_type,
                                record_id=cid,
                                display_name=display,
                                organization_id=org_id,
                                issue_code="conflicting_ownership_attribution",
                                reasons=[
                                    "current_owner_differs_from_latest_explicit_ownership_ledger"
                                ],
                                evidence={
                                    "current_owner_operator_id": current_owner,
                                    "latest_ledger_new_owner_operator_id": ledger_candidate,
                                    "latest_ledger_id": latest.get("id"),
                                    "latest_ledger_created_at": latest.get("created_at"),
                                },
                                suggested_action=(
                                    "Confirm which owner is authoritative; do not infer "
                                    "from activity or acquisition credit."
                                ),
                                priority="high",
                            )

        # ── Category D: outstanding obligations ─────────────────────────────
        for ob in sorted(open_obligations, key=lambda r: r["id"]):
            kinds = "callback" if ob.get("kind") == "callback" else "message_response"
            collector.preserve("D", "communication_obligation", "D_PRESERVE_OUTSTANDING_OBLIGATION", 1)
            responsibility_ids = [
                ob.get("assigned_operator_id"),
                ob.get("relationship_owner_id"),
                ob.get("scheduled_by_operator_id"),
                ob.get("created_by_operator_id"),
                ob.get("conversation_assigned_operator_id"),
            ]
            if not any(responsibility_ids):
                collector.add_ambiguity(
                    category="D",
                    record_type="communication_obligation",
                    record_id=ob["id"],
                    display_name=str(
                        ob.get("contact_type") or ob.get("phone_key") or ob["id"]
                    ),
                    organization_id=ob.get("organization_id"),
                    issue_code="outstanding_obligation_missing_responsibility",
                    reasons=[
                        "unresolved_obligation_has_no_assigned_relationship_or_creating_responsibility",
                    ],
                    evidence={
                        "kind": ob.get("kind"),
                        "state": ob.get("state"),
                        "scheduled_for": ob.get("scheduled_for"),
                        "scheduled_event_id": ob.get("scheduled_event_id"),
                        "contact_type": ob.get("contact_type"),
                        "contact_id": ob.get("contact_id"),
                        "deadline_or_state_preserved": True,
                    },
                    suggested_action=(
                        "Preserve the obligation and deadline, then assign responsibility "
                        "as part of management review. Do not move the contact to cold inventory."
                    ),
                    priority="high",
                )
            if ob.get("contact_type") and ob.get("contact_id"):
                collector.cold_inventory["excluded_obligation_contact_ids"].append(
                    ob["contact_id"]
                )

        for commitment in sorted(open_commitments, key=lambda r: r["id"]):
            collector.preserve("D", "sms_conversation_commitment", "D_PRESERVE_OUTSTANDING_OBLIGATION", 1)
            if not any(
                [
                    commitment.get("assigned_operator_id"),
                    commitment.get("created_by_operator_id"),
                    commitment.get("conversation_assigned_operator_id"),
                ]
            ):
                collector.add_ambiguity(
                    category="D",
                    record_type="sms_conversation_commitment",
                    record_id=commitment["id"],
                    display_name=str(commitment.get("commitment_type") or commitment["id"]),
                    organization_id=commitment.get("organization_id"),
                    issue_code="outstanding_obligation_missing_responsibility",
                    reasons=["sms_commitment_has_no_assignee_or_creator_responsibility"],
                    evidence={
                        "commitment_type": commitment.get("commitment_type"),
                        "status": commitment.get("status"),
                        "scheduled_for": commitment.get("scheduled_for"),
                        "conversation_id": commitment.get("conversation_id"),
                        "deadline_or_state_preserved": True,
                    },
                    suggested_action=(
                        "Keep the scheduled commitment intact and assign ownership during "
                        "management review."
                    ),
                    priority="high",
                )
        collector.cold_inventory["excluded_obligation_contact_ids"] = sorted(
            set(collector.cold_inventory["excluded_obligation_contact_ids"])
        )
        collector.preserved["D_obligation_state_counts"] = {
            "open_obligations": len(open_obligations),
            "open_sms_commitments": len(open_commitments),
        }

        # ── Category E: active opportunities and deals ──────────────────────
        deal_rows = await conn.fetch("SELECT * FROM deals ORDER BY id")
        deals = {r["id"]: dict(r) for r in deal_rows}
        deal_resp_rows = await conn.fetch("SELECT * FROM deal_responsibilities ORDER BY id")
        deal_responsibilities: dict[tuple[str, str], dict[str, Any]] = {}
        for r in deal_resp_rows:
            deal_responsibilities[(r["deal_id"], r["department"])] = dict(r)
        deal_resp_history_rows = await conn.fetch(
            """
            SELECT * FROM deal_responsibility_history
            ORDER BY deal_id, department, created_at DESC, id DESC
            """
        )
        deal_resp_history: dict[tuple[str, str], list[dict[str, Any]]] = defaultdict(list)
        for r in deal_resp_history_rows:
            deal_resp_history[(r["deal_id"], r["department"])].append(dict(r))
        deal_handoff_rows = await conn.fetch(
            """
            SELECT * FROM deal_handoffs
            WHERE status IN ('pending', 'offered')
            ORDER BY id
            """
        )
        pending_deal_handoffs: dict[tuple[str, str], list[dict[str, Any]]] = defaultdict(list)
        for r in deal_handoff_rows:
            pending_deal_handoffs[(r["deal_id"], r["department"])].append(dict(r))

        lead_opp_history_rows = await conn.fetch(
            """
            SELECT * FROM lead_opportunity_responsibility_history
            ORDER BY lead_id, created_at DESC, id DESC
            """
        )
        lead_opp_history: dict[str, list[dict[str, Any]]] = defaultdict(list)
        for r in lead_opp_history_rows:
            lead_opp_history[r["lead_id"]].append(dict(r))
        opportunity_handoff_rows = await conn.fetch(
            """
            SELECT * FROM opportunity_handoffs
            WHERE status IN ('pending', 'offered')
            ORDER BY id
            """
        )
        pending_opp_handoffs: dict[str, list[dict[str, Any]]] = defaultdict(list)
        for r in opportunity_handoff_rows:
            pending_opp_handoffs[r["lead_id"]].append(dict(r))

        active_seller_leads: set[str] = set()

        def audit_acquisition_responsibility(lead: dict[str, Any]) -> None:
            lead_id = lead["id"]
            org_id = lead.get("organization_id")
            if not in_scope_org(org_id) or lead.get("deleted_at"):
                return
            if lead.get("agent_id"):
                collector.preserve(
                    "E", "lead_opportunity", "E_PRESERVE_AGENT_LINKED_OPPORTUNITY", 1
                )
                return
            collector.count("E", "lead_opportunity", "E_SELLER_OPPORTUNITY_IN_SCOPE", 1)
            active_seller_leads.add(lead_id)
            current_owner = lead.get("opportunity_owner_operator_id")
            if current_owner:
                valid, op_issue = _op_review(operators.get(current_owner), org_id)
                if not valid:
                    collector.add_ambiguity(
                        category="E",
                        record_type="lead_opportunity",
                        record_id=lead_id,
                        display_name=contact_display["lead"](lead),
                        organization_id=org_id,
                        issue_code="acquisition_responsibility_conflict",
                        reasons=["opportunity_owner_invalid_or_cross_org", op_issue or "invalid"],
                        evidence={
                            "opportunity_owner_operator_id": current_owner,
                            "kanban_stage": lead.get("kanban_stage"),
                        },
                        suggested_action=(
                            "Confirm acquisition responsibility; the recorded opportunity "
                            "owner is invalid, inactive, deleted, or cross-organization."
                        ),
                        priority="high",
                    )
                return
            if lead.get("opportunity_reassignment_required"):
                collector.add_ambiguity(
                    category="E",
                    record_type="lead_opportunity",
                    record_id=lead_id,
                    display_name=contact_display["lead"](lead),
                    organization_id=org_id,
                    issue_code="missing_acquisition_responsibility",
                    reasons=["manual_opportunity_reassignment_required"],
                    evidence={
                        "kanban_stage": lead.get("kanban_stage"),
                        "assigned_representative_id": lead.get("assigned_representative_id"),
                        "opportunity_reassignment_required": True,
                    },
                    suggested_action=(
                        "Management must assign acquisition responsibility; the record is "
                        "flagged as requiring manual reassignment."
                    ),
                    priority="high",
                )
                return
            assigned_rep = lead.get("assigned_representative_id")
            if assigned_rep:
                valid, op_issue = _op_review(operators.get(assigned_rep), org_id)
                if valid:
                    collector.add_proposal(
                        category="E",
                        record_type="lead_opportunity",
                        record_id=lead_id,
                        display_name=contact_display["lead"](lead),
                        organization_id=org_id,
                        rule="assign_opportunity_owner_from_assigned_representative",
                        discrepancy="missing_acquisition_responsibility_derivable",
                        field="opportunity_owner_operator_id",
                        current_value=None,
                        proposed_value=assigned_rep,
                        evidence=[
                            {
                                "source_table": "leads",
                                "source_id": lead_id,
                                "field": "assigned_representative_id",
                                "value": assigned_rep,
                                "agent_id": None,
                            }
                        ],
                        reason=(
                            "Non-agent seller opportunity has an explicit valid "
                            "assigned_representative_id; migration 113 treats explicit "
                            "assignment as current responsibility for seller-track leads."
                        ),
                    )
                    return
            history = lead_opp_history.get(lead_id, [])
            if history:
                latest = history[0]
                candidate = latest.get("new_operator_id")
                valid, op_issue = _op_review(operators.get(candidate), org_id)
                if candidate and valid:
                    collector.add_proposal(
                        category="E",
                        record_type="lead_opportunity",
                        record_id=lead_id,
                        display_name=contact_display["lead"](lead),
                        organization_id=org_id,
                        rule="restore_opportunity_owner_from_explicit_ledger",
                        discrepancy="missing_acquisition_responsibility_restorable_from_ledger",
                        field="opportunity_owner_operator_id",
                        current_value=None,
                        proposed_value=candidate,
                        evidence=[
                            {
                                "source_table": "lead_opportunity_responsibility_history",
                                "source_id": latest.get("id"),
                                "change_source": latest.get("change_source"),
                                "new_operator_id": candidate,
                                "created_at": latest.get("created_at"),
                            }
                        ],
                        reason=(
                            "Latest explicit opportunity-responsibility ledger entry "
                            "names a valid active same-organization operator."
                        ),
                    )
                else:
                    collector.add_ambiguity(
                        category="E",
                        record_type="lead_opportunity",
                        record_id=lead_id,
                        display_name=contact_display["lead"](lead),
                        organization_id=org_id,
                        issue_code="missing_acquisition_responsibility",
                        reasons=["opportunity_ledger_candidate_invalid", op_issue or "invalid"],
                        evidence={"latest_ledger": latest},
                        suggested_action=(
                            "Assign acquisition responsibility after management review; "
                            "the ledger candidate cannot be used deterministically."
                        ),
                        priority="high",
                    )
                return
            if lead_id in pending_opp_handoffs:
                collector.add_ambiguity(
                    category="E",
                    record_type="lead_opportunity",
                    record_id=lead_id,
                    display_name=contact_display["lead"](lead),
                    organization_id=org_id,
                    issue_code="acquisition_responsibility_pending_handoff",
                    reasons=["pending_opportunity_handoff_preserved"],
                    evidence={"pending_handoffs": pending_opp_handoffs[lead_id]},
                    suggested_action=(
                        "Preserve the pending opportunity handoff and follow up on "
                        "acceptance; do not discard the existing handoff responsibility."
                    ),
                    priority="high",
                )
                return
            collector.add_ambiguity(
                category="E",
                record_type="lead_opportunity",
                record_id=lead_id,
                display_name=contact_display["lead"](lead),
                organization_id=org_id,
                issue_code="missing_acquisition_responsibility",
                reasons=[
                    "active_seller_opportunity_missing_opportunity_owner",
                    "no_explicit_responsibility_ledger_or_assigned_representative",
                ],
                evidence={
                    "kanban_stage": lead.get("kanban_stage"),
                    "assigned_representative_id": None,
                    "acquisition_credit_operator_id": lead.get("acquired_by_operator_id"),
                },
                suggested_action=(
                    "Assign acquisition responsibility during management review. "
                    "Acquisition credit and activity were not treated as ownership."
                ),
                priority="high",
            )

        for lid, lead in sorted(leads.items()):
            if lead.get("deleted_at") or not in_scope_org(lead.get("organization_id")):
                continue
            if lead.get("kanban_stage") in ACTIVE_OPPORTUNITY_STAGES:
                audit_acquisition_responsibility(lead)
            elif lead.get("agent_id") and lead.get("kanban_stage") == "Agent Listing":
                collector.preserve(
                    "E", "lead_opportunity", "E_PRESERVE_AGENT_LINKED_OPPORTUNITY", 1
                )
            if lead.get("opportunity_owner_operator_id"):
                # A deal may exist on a lead whose stage moved out of the board
                # stage set; still audit explicit opportunity ownership validity.
                if lead["id"] not in active_seller_leads and not lead.get("agent_id"):
                    active_seller_leads.add(lead["id"])
                    audit_acquisition_responsibility(lead)

        def audit_department_responsibility(
            deal: dict[str, Any], department: str, *, require: bool
        ) -> None:
            if not require:
                return
            deal_id = deal["id"]
            org_id = deal.get("organization_id")
            current = deal_responsibilities.get((deal_id, department))
            operator_id = current.get("operator_id") if current else None
            if operator_id:
                valid, op_issue = _op_review(operators.get(operator_id), org_id)
                if not valid:
                    collector.add_ambiguity(
                        category="E",
                        record_type="deal",
                        record_id=deal_id,
                        display_name=str(deal.get("id")),
                        organization_id=org_id,
                        issue_code=f"conflicting_{department}_responsibility",
                        reasons=[
                            "responsible_operator_invalid_or_cross_org",
                            op_issue or "invalid",
                        ],
                        evidence={
                            "department": department,
                            "operator_id": operator_id,
                            "stage": deal.get("stage"),
                        },
                        suggested_action=(
                            f"Resolve conflicting {department} responsibility before "
                            "reconciliation; the assigned operator is not valid in-org."
                        ),
                        priority="high",
                    )
                return
            pending = pending_deal_handoffs.get((deal_id, department), [])
            if pending:
                collector.add_ambiguity(
                    category="E",
                    record_type="deal",
                    record_id=deal_id,
                    display_name=str(deal.get("id")),
                    organization_id=org_id,
                    issue_code=f"missing_{department}_responsibility_pending_handoff",
                    reasons=["pending_department_handoff_preserved"],
                    evidence={
                        "department": department,
                        "stage": deal.get("stage"),
                        "pending_handoffs": pending,
                    },
                    suggested_action=(
                        f"Preserve the pending {department} handoff and follow up on "
                        "acceptance; do not reassign or clear the responsibility."
                    ),
                    priority="high",
                )
                return
            history = deal_resp_history.get((deal_id, department), [])
            for entry in history:
                candidate = entry.get("new_operator_id")
                if entry.get("action") in ("assigned", "reassigned", "auto_assigned") and candidate:
                    valid, _ = _op_review(operators.get(candidate), org_id)
                    if valid:
                        collector.add_proposal(
                            category="E",
                            record_type="deal",
                            record_id=deal_id,
                            display_name=str(deal.get("id")),
                            organization_id=org_id,
                            rule=f"restore_{department}_responsibility_from_explicit_ledger",
                            discrepancy=f"missing_{department}_responsibility_restorable_from_ledger",
                            field=f"deal_responsibilities.{department}.operator_id",
                            current_value=None,
                            proposed_value=candidate,
                            evidence=[
                                {
                                    "source_table": "deal_responsibility_history",
                                    "source_id": entry.get("id"),
                                    "department": department,
                                    "action": entry.get("action"),
                                    "new_operator_id": candidate,
                                    "created_at": entry.get("created_at"),
                                },
                                {
                                    "source_table": "deals",
                                    "source_id": deal_id,
                                    "stage": deal.get("stage"),
                                },
                            ],
                            reason=(
                                f"Active deal is missing {department} responsibility; the "
                                "latest explicit responsibility ledger entry names a valid "
                                "active same-organization operator."
                            ),
                        )
                        return
                    break
            collector.add_ambiguity(
                category="E",
                record_type="deal",
                record_id=deal_id,
                display_name=str(deal.get("id")),
                organization_id=org_id,
                issue_code=f"missing_{department}_responsibility",
                reasons=[
                    f"active_deal_missing_{department}_responsibility",
                    "no_explicit_valid_responsibility_ledger_entry",
                ],
                evidence={
                    "department": department,
                    "stage": deal.get("stage"),
                    "ready_for_dispositions_at": deal.get("ready_for_dispositions_at"),
                    "closing_coordinator_operator_id": deal.get("closing_coordinator_operator_id"),
                },
                suggested_action=(
                    f"Assign {department} responsibility during management review. "
                    "Other department responsibilities are tracked separately."
                ),
                priority="high",
            )

        for deal_id, deal in sorted(deals.items()):
            if not in_scope_org(deal.get("organization_id")):
                continue
            if deal.get("closed_at") or deal.get("fell_through_at"):
                continue
            if deal.get("stage") not in ACTIVE_DEAL_STAGES:
                continue
            collector.count("E", "deal", "E_ACTIVE_DEAL_IN_SCOPE", 1)
            audit_department_responsibility(deal, "dispositions", require=True)
            tc_required = (
                deal.get("stage") in POST_CONTRACT_DEAL_STAGES
                or bool(deal.get("contract_execution_evidence_type"))
                or bool(deal.get("contract_execution_evidence_document_id"))
                or bool(deal.get("contract_execution_evidence_reference"))
                or bool(deal.get("assignment_execution_evidence_type"))
                or bool(deal.get("assignment_execution_evidence_document_id"))
                or bool(deal.get("closing_target_date"))
            )
            audit_department_responsibility(
                deal, "transaction_coordination", require=tc_required
            )

        # ── Category F: calendar events and follow-ups ──────────────────────
        event_rows = await conn.fetch("SELECT * FROM events ORDER BY id")
        events = {r["id"]: dict(r) for r in event_rows}
        event_history_rows = await conn.fetch(
            """
            SELECT * FROM event_assignment_history
            ORDER BY event_id, assigned_at DESC, id DESC
            """
        )
        event_history: dict[str, list[dict[str, Any]]] = defaultdict(list)
        for r in event_history_rows:
            event_history[r["event_id"]].append(dict(r))

        event_status_counts: dict[str, int] = defaultdict(int)
        for event_id, event in sorted(events.items()):
            org_id = event.get("organization_id")
            if not in_scope_org(org_id):
                continue
            status = event.get("status") or "Unknown"
            event_status_counts[status] += 1
            if event.get("deleted_at"):
                continue
            collector.preserve("F", "event", "F_EVENT_PRESERVED", 1)
            if status != "Pending":
                continue
            collector.count("F", "event", "F_PENDING_EVENT_IN_SCOPE", 1)
            assignee = event.get("assigned_operator_id")
            if assignee:
                valid, op_issue = _op_review(operators.get(assignee), org_id)
                if not valid:
                    collector.add_ambiguity(
                        category="F",
                        record_type="event",
                        record_id=event_id,
                        display_name=str(event.get("event_time") or event_id),
                        organization_id=org_id,
                        issue_code="conflicting_event_assignee",
                        reasons=["event_assignee_invalid_or_cross_org", op_issue or "invalid"],
                        evidence={
                            "assigned_operator_id": assignee,
                            "event_time": event.get("event_time"),
                            "status": status,
                        },
                        suggested_action=(
                            "Resolve the event assignee reference before reconciliation; "
                            "keep the scheduled time and completion evidence intact."
                        ),
                        priority="high",
                    )
                continue
            history = event_history.get(event_id, [])
            latest = history[0] if history else None
            candidate = latest.get("new_assignee_operator_id") if latest else None
            valid, _ = _op_review(operators.get(candidate), org_id)
            if latest and candidate and valid:
                collector.add_proposal(
                    category="F",
                    record_type="event",
                    record_id=event_id,
                    display_name=str(event.get("event_time") or event_id),
                    organization_id=org_id,
                    rule="restore_event_assignee_from_assignment_history",
                    discrepancy="missing_event_responsibility_restorable_from_history",
                    field="assigned_operator_id",
                    current_value=None,
                    proposed_value=candidate,
                    evidence=[
                        {
                            "source_table": "event_assignment_history",
                            "source_id": latest.get("id"),
                            "new_assignee_operator_id": candidate,
                            "assigned_at": latest.get("assigned_at"),
                        },
                        {
                            "source_table": "events",
                            "source_id": event_id,
                            "event_time": event.get("event_time"),
                            "status": status,
                        },
                    ],
                    reason=(
                        "Pending event has no assignee; the latest explicit assignment "
                        "history entry names a valid active same-organization operator."
                    ),
                )
            else:
                collector.add_ambiguity(
                    category="F",
                    record_type="event",
                    record_id=event_id,
                    display_name=str(event.get("event_time") or event_id),
                    organization_id=org_id,
                    issue_code="missing_event_responsibility",
                    reasons=[
                        "pending_event_has_no_assigned_operator",
                        "no_explicit_valid_assignment_history",
                    ],
                    evidence={
                        "event_time": event.get("event_time"),
                        "event_purpose": event.get("event_purpose"),
                        "lead_id": event.get("lead_id"),
                        "agent_id": event.get("agent_id"),
                        "buyer_id": event.get("buyer_id"),
                        "created_by_username": event.get("operator_id"),
                        "assigned_by_operator_id": event.get("assigned_by_operator_id"),
                    },
                    suggested_action=(
                        "Assign a responsible operator for this scheduled event. "
                        "Preserve event_time, assignment history, and completion evidence."
                    ),
                    priority="high",
                )
        collector.preserved["F_event_status_counts"] = dict(sorted(event_status_counts.items()))
        collector.preserved["F_assignment_history_rows"] = len(event_history_rows)
        collector.preserved["F_completion_evidence_rows"] = sum(
            1
            for e in events.values()
            if e.get("completion_evidence_type") or e.get("completed_at")
        )

        # ── Category G: legacy organization records ─────────────────────────
        async def add_cross_org_ambiguity(
            *,
            record_type: str,
            record_id: str,
            organization_id: str | None,
            reasons: list[str],
            evidence: Any,
            display_name: str | None = None,
            priority: str = "high",
        ) -> None:
            collector.add_ambiguity(
                category="G",
                record_type=record_type,
                record_id=record_id,
                display_name=display_name or record_id,
                organization_id=organization_id,
                issue_code="cross_organization_inconsistency",
                reasons=sorted(set(reasons)),
                evidence=evidence,
                suggested_action=(
                    "Management review must resolve the conflicting organization "
                    "references; do not blanket-assign to the default organization."
                ),
                priority=priority,
            )

        # Orphan organization references on core tables.
        for table in (
            "operators",
            "buyers",
            "agents",
            "leads",
            "events",
            "campaign_lists",
            "campaign_memberships",
            "communication_obligations",
            "contact_work_state",
            "work_allocations",
            "relationship_ownership_history",
            "relationship_status_history",
            "contact_acquisition_events",
            "relationship_contributions",
            "contact_meaningful_interactions",
            "contact_reservations",
            "call_logs",
            "documents",
            "sms_conversations",
            "sms_conversation_commitments",
            "deals",
            "deal_responsibilities",
            "deal_handoffs",
            "deal_tasks",
            "lead_opportunity_responsibility_history",
            "opportunity_handoffs",
            "buyer_qualification_history",
        ):
            # nosemgrep: python.lang.security.audit.sqli.asyncpg-sqli.asyncpg-sqli
            rows = await conn.fetch(
                f"""
                SELECT t.* FROM "{table}" t
                WHERE t.organization_id IS NOT NULL
                  AND NOT EXISTS (SELECT 1 FROM organizations o WHERE o.id = t.organization_id)
                """
            )
            for row in sorted(
                (dict(r) for r in rows),
                key=lambda r: _row_identifier(table, r),
            ):
                r = row
                record_key = _row_identifier(table, r)
                collector.add_ambiguity(
                    category="G",
                    record_type=table,
                    record_id=record_key,
                    display_name=_display_name(r),
                    organization_id=r.get("organization_id"),
                    issue_code="orphaned_organization_reference",
                    reasons=[
                        "organization_id_references_missing_organization_record",
                    ],
                    evidence={
                        "organization_id": r.get("organization_id"),
                        "row_primary_id": record_key,
                    },
                    suggested_action=(
                        "Management must determine the authoritative organization "
                        "from source records; do not assign the default organization."
                    ),
                    priority="medium",
                )

        # Unapproved organizations remain for management review.
        for org_id, org in sorted(orgs.items()):
            if org_id in excluded_orgs:
                continue
            if not org.get("is_approved"):
                counts = {
                    "operators": sum(
                        1 for op in operators.values() if op.get("organization_id") == org_id
                    ),
                    "buyers": sum(
                        1 for r in buyers.values() if r.get("organization_id") == org_id
                    ),
                    "agents": sum(
                        1 for r in agents.values() if r.get("organization_id") == org_id
                    ),
                    "leads": sum(
                        1 for r in leads.values() if r.get("organization_id") == org_id
                    ),
                }
                collector.add_ambiguity(
                    category="G",
                    record_type="organization",
                    record_id=org_id,
                    display_name=str(org.get("name") or org_id),
                    organization_id=org_id,
                    issue_code="unapproved_organization",
                    reasons=[
                        "organization_is_not_approved",
                        "public_signup_approval_lifecycle_not_supported",
                    ],
                    evidence={"is_approved": 0, "is_demo": bool(org.get("is_demo")), **counts},
                    suggested_action=(
                        "Business owners must decide whether to retain, approve, or "
                        "isolate this organization; no automatic approval is proposed."
                    ),
                    priority="medium",
                )

        # Shared system campaign lists (intentional shared records).
        shared_system_list_ids: list[str] = []
        for list_id, row in sorted(
            ((r["id"], dict(r)) for r in await conn.fetch("SELECT * FROM campaign_lists ORDER BY id"))
        ):
            org_id = row.get("organization_id")
            if org_id in excluded_orgs:
                continue
            if org_id is None:
                if list_id in SYSTEM_LIST_IDS_SET:
                    shared_system_list_ids.append(list_id)
                    collector.preserve(
                        "G", "campaign_list", "G_PRESERVE_SHARED_SYSTEM_LIST", 1
                    )
                else:
                    collector.add_ambiguity(
                        category="G",
                        record_type="campaign_list",
                        record_id=list_id,
                        display_name=str(row.get("name") or list_id),
                        organization_id=None,
                        issue_code="unexplained_null_organization",
                        reasons=["campaign_list_has_null_organization_and_is_not_system_list"],
                        evidence={
                            "list_type": row.get("list_type"),
                            "campaign_role": row.get("campaign_role"),
                            "created_at": row.get("created_at"),
                            "deleted_at": row.get("deleted_at"),
                        },
                        suggested_action=(
                            "Confirm whether this was an intentional shared campaign. "
                            "Never blanket-assign it to the default organization."
                        ),
                        priority="medium",
                    )
        collector.intentional_shared["shared_system_list_ids"] = sorted(
            shared_system_list_ids
        )

        # Confirmed public shared-pool buyers vs ambiguous NULL-org buyers.
        confirmed_public_buyer_ids: list[str] = []
        for buyer_id, row in sorted(buyers.items()):
            org_id = row.get("organization_id")
            if org_id is not None:
                continue
            is_confirmed_public = (
                row.get("source") == "public_form"
                and row.get("acquisition_method") == "website_registration"
                and not row.get("acquired_by_operator_id")
                and not row.get("origin_lead_id")
            )
            if is_confirmed_public:
                confirmed_public_buyer_ids.append(buyer_id)
                collector.preserve(
                    "G", "buyer", "G_PRESERVE_CONFIRMED_PUBLIC_BUYER", 1
                )
            else:
                collector.add_ambiguity(
                    category="G",
                    record_type="buyer",
                    record_id=buyer_id,
                    display_name=_display_name(row),
                    organization_id=None,
                    issue_code="ambiguous_null_organization",
                    reasons=[
                        "buyer_has_null_organization_without_confirmed_public_signup_provenance",
                    ],
                    evidence={
                        "source": row.get("source"),
                        "acquisition_method": row.get("acquisition_method"),
                        "acquisition_source": row.get("acquisition_source"),
                        "acquired_by_operator_id": row.get("acquired_by_operator_id"),
                        "origin_lead_id": row.get("origin_lead_id"),
                        "list_id": row.get("list_id"),
                        "deleted_at": row.get("deleted_at"),
                    },
                    suggested_action=(
                        "Management must confirm whether this is shared-pool inventory "
                        "or a legacy record missing its organization. Public signup "
                        "provenance was not confirmed; no default-org assignment proposed."
                    ),
                    priority="medium",
                )
        collector.intentional_shared["confirmed_public_buyer_ids"] = sorted(
            confirmed_public_buyer_ids
        )

        for agent_id, row in sorted(agents.items()):
            if row.get("organization_id") is not None:
                continue
            collector.add_ambiguity(
                category="G",
                record_type="agent",
                record_id=agent_id,
                display_name=_display_name(row),
                organization_id=None,
                issue_code="unexplained_null_organization",
                reasons=["agent_has_null_organization_with_no_authoritative_parent"],
                evidence={
                    "source": row.get("source"),
                    "list_id": row.get("list_id"),
                    "owner_operator_id": row.get("owner_operator_id"),
                    "deleted_at": row.get("deleted_at"),
                },
                suggested_action=(
                    "Management must identify the owning organization from source "
                    "evidence; list membership and activity are not authoritative."
                ),
                priority="medium",
            )

        for lead_id, row in sorted(leads.items()):
            if row.get("organization_id") is not None:
                continue
            collector.add_ambiguity(
                category="G",
                record_type="lead",
                record_id=lead_id,
                display_name=contact_display["lead"](row),
                organization_id=None,
                issue_code="unexplained_null_organization",
                reasons=["lead_has_null_organization_with_no_authoritative_parent"],
                evidence={
                    "list_id": row.get("list_id"),
                    "kanban_stage": row.get("kanban_stage"),
                    "agent_id": row.get("agent_id"),
                    "deleted_at": row.get("deleted_at"),
                },
                suggested_action=(
                    "Management must identify the owning organization from source "
                    "evidence; list membership and activity are not authoritative."
                ),
                priority="medium",
            )

        for op_id, row in sorted(operators.items()):
            if row.get("organization_id") is not None:
                continue
            collector.add_ambiguity(
                category="G",
                record_type="operator",
                record_id=op_id,
                display_name=str(row.get("username") or op_id),
                organization_id=None,
                issue_code="unexplained_null_organization",
                reasons=["operator_has_null_organization"],
                evidence={
                    "username": row.get("username"),
                    "role": row.get("role"),
                    "is_active": bool(row.get("is_active")),
                    "deleted_at": row.get("deleted_at"),
                },
                suggested_action=(
                    "Management must confirm the operator's organization and whether "
                    "the account should remain active."
                ),
                priority="high" if row.get("role") == "admin" else "medium",
            )

        # Events: deterministic org derivation only from consistent linked contacts.
        for event_id, event in sorted(events.items()):
            org_id = event.get("organization_id")
            linked_orgs: dict[str, str] = {}
            for kind, table in (("lead", leads), ("agent", agents), ("buyer", buyers)):
                linked_id = event.get(f"{kind}_id") if kind != "agent" else event.get("agent_id")
                if linked_id and linked_id in table:
                    linked_orgs[kind] = table[linked_id].get("organization_id")
            non_null_linked = {k: v for k, v in linked_orgs.items() if v}
            if org_id in excluded_orgs:
                continue
            if org_id is None:
                if not linked_orgs:
                    collector.add_ambiguity(
                        category="G",
                        record_type="event",
                        record_id=event_id,
                        display_name=str(event.get("event_time") or event_id),
                        organization_id=None,
                        issue_code="unexplained_null_organization",
                        reasons=["event_has_null_organization_and_no_linked_contact"],
                        evidence={
                            "event_time": event.get("event_time"),
                            "status": event.get("status"),
                        },
                        suggested_action=(
                            "Identify the organization from source calendar/scheduling "
                            "records; do not infer from activity notes."
                        ),
                        priority="medium",
                    )
                elif len(set(non_null_linked.values())) == 1 and all(
                    v in valid_orgs for v in non_null_linked.values()
                ):
                    target_org = next(iter(set(non_null_linked.values())))
                    collector.add_proposal(
                        category="G",
                        record_type="event",
                        record_id=event_id,
                        display_name=str(event.get("event_time") or event_id),
                        organization_id=None,
                        rule="derive_event_organization_from_linked_contact",
                        discrepancy="unexplained_null_organization_derivable",
                        field="organization_id",
                        current_value=None,
                        proposed_value=target_org,
                        evidence=[
                            {
                                "linked_contacts": linked_orgs,
                                "event_time": event.get("event_time"),
                                "status": event.get("status"),
                            }
                        ],
                        reason=(
                            "Event has NULL organization but every linked contact "
                            "belongs to the same authoritative organization."
                        ),
                    )
                else:
                    collector.add_ambiguity(
                        category="G",
                        record_type="event",
                        record_id=event_id,
                        display_name=str(event.get("event_time") or event_id),
                        organization_id=None,
                        issue_code="ambiguous_null_organization",
                        reasons=[
                            "event_linked_contacts_do_not_consistently_identify_organization"
                        ],
                        evidence={
                            "linked_contacts": linked_orgs,
                            "event_time": event.get("event_time"),
                        },
                        suggested_action=(
                            "Resolve the event's organization by checking the linked "
                            "contacts and calendar; no deterministic derivation is safe."
                        ),
                        priority="medium",
                    )
            else:
                for kind, linked_org in sorted(non_null_linked.items()):
                    if linked_org in valid_orgs and linked_org != org_id:
                        await add_cross_org_ambiguity(
                            record_type="event",
                            record_id=event_id,
                            display_name=str(event.get("event_time") or event_id),
                            organization_id=org_id,
                            reasons=[
                                f"event_organization_differs_from_linked_{kind}_organization"
                            ],
                            evidence={
                                "event_organization_id": org_id,
                                "linked_contact_type": kind,
                                "linked_contact_organization_id": linked_org,
                            },
                        )
                        break

        # Campaign memberships: org consistency and deterministic NULL derivation.
        def entity_org(entity_type: str, entity_id: str) -> tuple[dict[str, Any] | None, str | None]:
            table = contacts_by_type.get(entity_type)
            if not table:
                return None, None
            row = table.get(entity_id)
            if not row:
                return None, None
            return row, row.get("organization_id")

        list_rows_all = await conn.fetch("SELECT * FROM campaign_lists")
        campaign_lists_map = {r["id"]: dict(r) for r in list_rows_all}
        membership_rows_all = await conn.fetch(
            "SELECT * FROM campaign_memberships ORDER BY id"
        )
        for r in membership_rows_all:
            m = dict(r)
            cm_org = m.get("organization_id")
            list_row = campaign_lists_map.get(m.get("campaign_list_id"))
            list_org = list_row.get("organization_id") if list_row else None
            entity_row, ent_org = entity_org(m.get("entity_type"), m.get("entity_id"))
            if cm_org in excluded_orgs or list_org in excluded_orgs or ent_org in excluded_orgs:
                continue
            if list_row is None:
                collector.add_ambiguity(
                    category="G",
                    record_type="campaign_membership",
                    record_id=m["id"],
                    display_name=m["id"],
                    organization_id=cm_org,
                    issue_code="orphaned_campaign_membership",
                    reasons=["campaign_membership_references_missing_campaign_list"],
                    evidence={
                        "campaign_list_id": m.get("campaign_list_id"),
                        "entity_type": m.get("entity_type"),
                        "entity_id": m.get("entity_id"),
                    },
                    suggested_action=(
                        "Determine whether this membership references a retired list "
                        "or corrupt key; preserve history until reviewed."
                    ),
                    priority="medium",
                )
                continue
            if entity_row is None:
                collector.add_ambiguity(
                    category="G",
                    record_type="campaign_membership",
                    record_id=m["id"],
                    display_name=m["id"],
                    organization_id=cm_org,
                    issue_code="orphaned_campaign_membership",
                    reasons=["campaign_membership_references_missing_contact"],
                    evidence={
                        "campaign_list_id": m.get("campaign_list_id"),
                        "entity_type": m.get("entity_type"),
                        "entity_id": m.get("entity_id"),
                    },
                    suggested_action=(
                        "Determine whether this membership references a deleted or "
                        "corrupt contact; preserve history until reviewed."
                    ),
                    priority="medium",
                )
                continue
            non_null_orgs = {
                k: v
                for k, v in (
                    ("membership", cm_org),
                    ("campaign_list", list_org),
                    ("contact", ent_org),
                )
                if v
            }
            if len(set(non_null_orgs.values())) > 1:
                await add_cross_org_ambiguity(
                    record_type="campaign_membership",
                    record_id=m["id"],
                    display_name=m["id"],
                    organization_id=cm_org or ent_org or list_org,
                    reasons=[
                        "campaign_membership_organization_references_disagree",
                        *[f"{k}_org={v}" for k, v in sorted(non_null_orgs.items())],
                    ],
                    evidence={
                        "membership_id": m["id"],
                        "organization_references": non_null_orgs,
                        "campaign_list_id": m.get("campaign_list_id"),
                        "entity_type": m.get("entity_type"),
                        "entity_id": m.get("entity_id"),
                    },
                )
                continue
            if cm_org is None:
                if ent_org and list_org and ent_org == list_org and ent_org in valid_orgs:
                    collector.add_proposal(
                        category="G",
                        record_type="campaign_membership",
                        record_id=m["id"],
                        display_name=m["id"],
                        organization_id=ent_org,
                        rule="derive_membership_organization_from_contact_and_list",
                        discrepancy="unexplained_null_organization_derivable",
                        field="organization_id",
                        current_value=None,
                        proposed_value=ent_org,
                        evidence=[
                            {
                                "source_table": "campaign_memberships",
                                "source_id": m["id"],
                                "contact_organization_id": ent_org,
                                "campaign_list_id": m.get("campaign_list_id"),
                                "campaign_list_organization_id": list_org,
                            }
                        ],
                        reason=(
                            "Membership has NULL organization; both the linked contact "
                            "and campaign list belong to the same authoritative organization."
                        ),
                    )
                else:
                    collector.add_ambiguity(
                        category="G",
                        record_type="campaign_membership",
                        record_id=m["id"],
                        display_name=m["id"],
                        organization_id=None,
                        issue_code="ambiguous_null_organization",
                        reasons=[
                            "campaign_membership_has_null_organization_without_consistent_contact_and_list_org"
                        ],
                        evidence={
                            "contact_type": m.get("entity_type"),
                            "contact_id": m.get("entity_id"),
                            "contact_organization_id": ent_org,
                            "campaign_list_id": m.get("campaign_list_id"),
                            "campaign_list_organization_id": list_org,
                        },
                        suggested_action=(
                            "Management must confirm the membership organization from "
                            "source campaign evidence; no blanket assignment proposed."
                        ),
                        priority="medium",
                    )

        # Generic contact-linked legacy records: NULL derivation / cross-org / orphan.
        async def audit_contact_linked_table(
            *,
            table: str,
            entity_type_column: str | None = None,
            entity_id_column: str | None = None,
            contact_links: tuple[tuple[str, str], ...] = (),
            intentional_shared_child: bool = False,
        ) -> None:
            # nosemgrep: python.lang.security.audit.sqli.asyncpg-sqli.asyncpg-sqli
            rows = await conn.fetch(f'SELECT * FROM "{table}"')
            for row in sorted(
                (dict(r) for r in rows),
                key=lambda r: _row_identifier(table, r),
            ):
                record_id = _row_identifier(table, row)
                org_id = row.get("organization_id")
                if org_id in excluded_orgs:
                    continue
                related: list[tuple[str, str, dict[str, Any]]] = []
                if entity_type_column and entity_id_column:
                    etype = row.get(entity_type_column)
                    eid = row.get(entity_id_column)
                    if etype in contacts_by_type and eid:
                        contact = contacts_by_type[etype].get(eid)
                        if contact is None:
                            collector.add_ambiguity(
                                category="G",
                                record_type=table,
                                record_id=str(record_id),
                                display_name=_display_name(row),
                                organization_id=org_id,
                                issue_code="orphaned_record_reference",
                                reasons=["record_references_missing_contact"],
                                evidence={
                                    "contact_type": etype,
                                    "contact_id": eid,
                                },
                                suggested_action=(
                                    "Check whether the contact was permanently deleted "
                                    "or the identifier corrupted; preserve the row until reviewed."
                                ),
                                priority="low",
                            )
                            continue
                        related.append((etype, eid, contact))
                for kind, col in contact_links:
                    eid = row.get(col)
                    if eid and eid in contacts_by_type.get(kind, {}):
                        related.append((kind, eid, contacts_by_type[kind][eid]))
                if any(c.get("organization_id") in excluded_orgs for _, _, c in related):
                    continue
                related_orgs = {
                    kind: c.get("organization_id")
                    for kind, _, c in related
                    if c.get("organization_id") is not None
                }
                if org_id is not None:
                    if org_id not in valid_orgs:
                        continue
                    mismatches = {
                        k: v for k, v in related_orgs.items() if v != org_id
                    }
                    if mismatches:
                        await add_cross_org_ambiguity(
                            record_type=table,
                            record_id=str(record_id),
                            display_name=_display_name(row),
                            organization_id=org_id,
                            reasons=[
                                f"{table}_organization_differs_from_linked_{kind}_organization"
                                for kind in sorted(mismatches)
                            ],
                            evidence={
                                "record_organization_id": org_id,
                                "linked_contact_organizations": related_orgs,
                            },
                            priority="medium",
                        )
                    continue
                # NULL organization row
                if intentional_shared_child and related:
                    if all(
                        c.get("organization_id") is None
                        and c.get("source") == "public_form"
                        and c.get("acquisition_method") == "website_registration"
                        and not c.get("acquired_by_operator_id")
                        for _, _, c in related
                    ) and all(kind == "buyer" for kind, _, _ in related):
                        collector.preserve(
                            "G", table, "G_PRESERVE_SHARED_PUBLIC_PROVENANCE", 1
                        )
                        continue
                distinct = set(related_orgs.values())
                if len(distinct) == 1 and related_orgs and all(v in valid_orgs for v in distinct):
                    target_org = next(iter(distinct))
                    collector.add_proposal(
                        category="G",
                        record_type=table,
                        record_id=str(record_id),
                        display_name=_display_name(row),
                        organization_id=None,
                        rule=f"derive_{table}_organization_from_linked_contact",
                        discrepancy="unexplained_null_organization_derivable",
                        field="organization_id",
                        current_value=None,
                        proposed_value=target_org,
                        evidence=[
                            {
                                "source_table": table,
                                "source_id": record_id,
                                "linked_contacts": {
                                    kind: {"id": eid, "organization_id": c.get("organization_id")}
                                    for kind, eid, c in related
                                },
                            }
                        ],
                        reason=(
                            "Record has NULL organization but all linked contacts "
                            "consistently belong to one authoritative organization."
                        ),
                    )
                elif len(distinct) > 1:
                    await add_cross_org_ambiguity(
                        record_type=table,
                        record_id=str(record_id),
                        display_name=_display_name(row),
                        organization_id=None,
                        reasons=[
                            f"{table}_null_organization_with_conflicting_linked_contact_organizations"
                        ],
                        evidence={"linked_contact_organizations": related_orgs},
                        priority="medium",
                    )
                else:
                    collector.add_ambiguity(
                        category="G",
                        record_type=table,
                        record_id=str(record_id),
                        display_name=_display_name(row),
                        organization_id=None,
                        issue_code="unexplained_null_organization",
                        reasons=[
                            f"{table}_has_null_organization_with_no_consistent_authoritative_parent"
                        ],
                        evidence={
                            "linked_contact_organizations": related_orgs,
                            "linked_contacts": [
                                {"type": k, "id": i, "organization_id": c.get("organization_id")}
                                for k, i, c in related
                            ],
                            "list_id": row.get("list_id") or row.get("context_list_id"),
                        },
                        suggested_action=(
                            "Management must establish the record's organization from "
                            "source evidence; activity, notes, and list membership are "
                            "not treated as authoritative organization evidence."
                        ),
                        priority="medium",
                    )

        await audit_contact_linked_table(
            table="relationship_ownership_history",
            entity_type_column="entity_type",
            entity_id_column="entity_id",
        )
        await audit_contact_linked_table(
            table="relationship_status_history",
            entity_type_column="entity_type",
            entity_id_column="entity_id",
        )
        await audit_contact_linked_table(
            table="contact_work_state",
            entity_type_column="entity_type",
            entity_id_column="entity_id",
        )
        await audit_contact_linked_table(
            table="relationship_contributions",
            entity_type_column="entity_type",
            entity_id_column="entity_id",
        )
        await audit_contact_linked_table(
            table="contact_meaningful_interactions",
            entity_type_column="entity_type",
            entity_id_column="entity_id",
        )
        await audit_contact_linked_table(
            table="contact_reservations",
            entity_type_column="entity_type",
            entity_id_column="entity_id",
        )
        await audit_contact_linked_table(
            table="contact_acquisition_events",
            entity_type_column="entity_type",
            entity_id_column="entity_id",
            intentional_shared_child=True,
        )
        await audit_contact_linked_table(
            table="call_logs",
            contact_links=(("lead", "lead_id"), ("agent", "agent_id"), ("buyer", "buyer_id")),
        )
        await audit_contact_linked_table(
            table="documents",
            contact_links=(("lead", "lead_id"), ("agent", "agent_id")),
        )
        await audit_contact_linked_table(
            table="buyer_qualification_history",
            contact_links=(("buyer", "buyer_id"),),
        )
        await audit_contact_linked_table(
            table="sms_conversations",
            entity_type_column="entity_kind",
            entity_id_column="entity_id",
        )
        # contact_type vocabulary uses lead/buyer/agent directly.
        await audit_contact_linked_table(
            table="communication_obligations",
            entity_type_column="contact_type",
            entity_id_column="contact_id",
        )
        await audit_contact_linked_table(
            table="work_allocations",
            entity_type_column="entity_type",
            entity_id_column="entity_id",
        )

        # Deals and deal coordination tables: cross-org / orphan checks.
        for deal_id, deal in sorted(deals.items()):
            org_id = deal.get("organization_id")
            if org_id in excluded_orgs or not org_id:
                continue
            lead = leads.get(deal.get("lead_id"))
            if deal.get("lead_id") and lead is None:
                collector.add_ambiguity(
                    category="G",
                    record_type="deal",
                    record_id=deal_id,
                    display_name=deal_id,
                    organization_id=org_id,
                    issue_code="orphaned_deal_reference",
                    reasons=["deal_references_missing_lead"],
                    evidence={"lead_id": deal.get("lead_id")},
                    suggested_action=(
                        "Confirm whether the lead was permanently deleted; preserve "
                        "financial/deal history until reviewed."
                    ),
                    priority="medium",
                )
            elif lead and lead.get("organization_id") and lead.get("organization_id") != org_id:
                await add_cross_org_ambiguity(
                    record_type="deal",
                    record_id=deal_id,
                    display_name=deal_id,
                    organization_id=org_id,
                    reasons=["deal_organization_differs_from_lead_organization"],
                    evidence={
                        "deal_organization_id": org_id,
                        "lead_id": deal.get("lead_id"),
                        "lead_organization_id": lead.get("organization_id"),
                    },
                )
            buyer = buyers.get(deal.get("assignment_buyer_id"))
            if deal.get("assignment_buyer_id") and buyer is None:
                collector.add_ambiguity(
                    category="G",
                    record_type="deal",
                    record_id=deal_id,
                    display_name=deal_id,
                    organization_id=org_id,
                    issue_code="orphaned_deal_reference",
                    reasons=["deal_references_missing_assignment_buyer"],
                    evidence={"assignment_buyer_id": deal.get("assignment_buyer_id")},
                    suggested_action=(
                        "Confirm whether the buyer was permanently deleted; preserve "
                        "deal history until reviewed."
                    ),
                    priority="medium",
                )
            elif (
                buyer
                and buyer.get("organization_id")
                and buyer.get("organization_id") in valid_orgs
                and buyer.get("organization_id") != org_id
            ):
                await add_cross_org_ambiguity(
                    record_type="deal",
                    record_id=deal_id,
                    display_name=deal_id,
                    organization_id=org_id,
                    reasons=["deal_organization_differs_from_assignment_buyer_organization"],
                    evidence={
                        "deal_organization_id": org_id,
                        "assignment_buyer_id": deal.get("assignment_buyer_id"),
                        "buyer_organization_id": buyer.get("organization_id"),
                    },
                )

        for table, parent_key in (
            ("deal_responsibilities", "deal_id"),
            ("deal_handoffs", "deal_id"),
            ("deal_tasks", "deal_id"),
        ):
            # nosemgrep: python.lang.security.audit.sqli.asyncpg-sqli.asyncpg-sqli
            rows = await conn.fetch(f'SELECT * FROM "{table}" ORDER BY id')
            for raw in rows:
                row = dict(raw)
                org_id = row.get("organization_id")
                if org_id in excluded_orgs:
                    continue
                deal = deals.get(row.get(parent_key))
                if deal is None:
                    collector.add_ambiguity(
                        category="G",
                        record_type=table,
                        record_id=row["id"],
                        display_name=_display_name(row),
                        organization_id=org_id,
                        issue_code="orphaned_record_reference",
                        reasons=[f"{table}_references_missing_deal"],
                        evidence={parent_key: row.get(parent_key)},
                        suggested_action=(
                            "Preserve the row; confirm whether the deal was permanently "
                            "deleted or the reference is corrupt."
                        ),
                        priority="medium",
                    )
                elif org_id and deal.get("organization_id") in valid_orgs and org_id != deal.get("organization_id"):
                    await add_cross_org_ambiguity(
                        record_type=table,
                        record_id=row["id"],
                        display_name=_display_name(row),
                        organization_id=org_id,
                        reasons=[f"{table}_organization_differs_from_deal_organization"],
                        evidence={
                            "record_organization_id": org_id,
                            "deal_organization_id": deal.get("organization_id"),
                        },
                        priority="medium",
                    )
                responsible = row.get("operator_id") or row.get("responsible_operator_id")
                if responsible and org_id and responsible in operators:
                    op_org = operators[responsible].get("organization_id")
                    if op_org in valid_orgs and op_org != org_id:
                        await add_cross_org_ambiguity(
                            record_type=table,
                            record_id=row["id"],
                            display_name=_display_name(row),
                            organization_id=org_id,
                            reasons=[f"{table}_operator_belongs_to_other_organization"],
                            evidence={
                                "responsible_operator_id": responsible,
                                "operator_organization_id": op_org,
                            },
                            priority="medium",
                        )

        for table in (
            "deal_responsibility_history",
            "lead_opportunity_responsibility_history",
        ):
            # nosemgrep: python.lang.security.audit.sqli.asyncpg-sqli.asyncpg-sqli
            rows = await conn.fetch(f'SELECT * FROM "{table}" ORDER BY id')
            for raw in rows:
                row = dict(raw)
                org_id = row.get("organization_id")
                if org_id in excluded_orgs:
                    continue
                if table == "deal_responsibility_history":
                    parent = deals.get(row.get("deal_id"))
                    parent_org = parent.get("organization_id") if parent else None
                else:
                    parent = leads.get(row.get("lead_id"))
                    parent_org = parent.get("organization_id") if parent else None
                if parent is None and (row.get("deal_id") or row.get("lead_id")):
                    collector.add_ambiguity(
                        category="G",
                        record_type=table,
                        record_id=row["id"],
                        display_name=row["id"],
                        organization_id=org_id,
                        issue_code="orphaned_record_reference",
                        reasons=[f"{table}_references_missing_parent"],
                        evidence={
                            "deal_id": row.get("deal_id"),
                            "lead_id": row.get("lead_id"),
                        },
                        suggested_action=(
                            "Preserve append-only responsibility history; confirm "
                            "parent existence with management."
                        ),
                        priority="medium",
                    )
                elif org_id and parent_org in valid_orgs and org_id != parent_org:
                    await add_cross_org_ambiguity(
                        record_type=table,
                        record_id=row["id"],
                        display_name=row["id"],
                        organization_id=org_id,
                        reasons=[f"{table}_organization_differs_from_parent_organization"],
                        evidence={
                            "record_organization_id": org_id,
                            "parent_organization_id": parent_org,
                        },
                        priority="medium",
                    )

        opportunity_handoff_rows = await conn.fetch("SELECT * FROM opportunity_handoffs ORDER BY id")
        for raw in opportunity_handoff_rows:
            row = dict(raw)
            org_id = row.get("organization_id")
            if org_id in excluded_orgs:
                continue
            lead = leads.get(row.get("lead_id"))
            if lead is None:
                collector.add_ambiguity(
                    category="G",
                    record_type="opportunity_handoff",
                    record_id=row["id"],
                    display_name=row["id"],
                    organization_id=org_id,
                    issue_code="orphaned_record_reference",
                    reasons=["opportunity_handoff_references_missing_lead"],
                    evidence={"lead_id": row.get("lead_id")},
                    suggested_action=(
                        "Preserve handoff history; confirm lead existence with management."
                    ),
                    priority="medium",
                )
            elif org_id and lead.get("organization_id") in valid_orgs and org_id != lead.get("organization_id"):
                await add_cross_org_ambiguity(
                    record_type="opportunity_handoff",
                    record_id=row["id"],
                    display_name=row["id"],
                    organization_id=org_id,
                    reasons=["opportunity_handoff_organization_differs_from_lead_organization"],
                    evidence={
                        "record_organization_id": org_id,
                        "lead_organization_id": lead.get("organization_id"),
                    },
                    priority="medium",
                )

        # Preserved shared/record summaries.
        collector.intentional_shared["counts"] = {
            "shared_system_lists": len(shared_system_list_ids),
            "confirmed_public_buyers": len(confirmed_public_buyer_ids),
        }

        # ── Build worklist ──────────────────────────────────────────────────
        worklist: list[dict[str, Any]] = []
        for ambiguity in collector.ambiguities:
            worklist.append(
                {
                    "worklist_id": "amb:" + ambiguity["ambiguity_id"],
                    "item_kind": "ambiguity",
                    "priority": ambiguity["priority"],
                    "category": ambiguity["category"],
                    "record_type": ambiguity["record_type"],
                    "record_id": ambiguity["record_id"],
                    "display_name": ambiguity["display_name"],
                    "organization_id": ambiguity["organization_id"],
                    "issue_code": ambiguity["issue_code"],
                    "reasons": ambiguity["reasons"],
                    "suggested_action": ambiguity["suggested_action"],
                    "requires_management_approval": ambiguity["requires_management_review"],
                }
            )
        for proposal in collector.proposals:
            worklist.append(
                {
                    "worklist_id": "prop:" + proposal["proposal_id"],
                    "item_kind": "proposal_review",
                    "priority": "medium",
                    "category": proposal["category"],
                    "record_type": proposal["record_type"],
                    "record_id": proposal["record_id"],
                    "display_name": proposal["display_name"],
                    "organization_id": proposal["organization_id"],
                    "issue_code": proposal["discrepancy"],
                    "reasons": [proposal["reason"]],
                    "suggested_action": (
                        f"Review proposed correction {proposal['field']}="
                        f"{proposal['proposed_value']!r} based on explicit evidence; "
                        "approve or reject during management review."
                    ),
                    "requires_management_approval": proposal["requires_management_approval"],
                }
            )
        worklist.sort(
            key=lambda item: (
                -_PRIORITY_RANK.get(item["priority"], 0),
                item["category"],
                item["record_type"],
                item["record_id"],
                item["issue_code"],
                item["worklist_id"],
            )
        )

        # ── Assemble deterministic manifest ─────────────────────────────────
        manifest: dict[str, Any] = {
            "schema_version": MANIFEST_SCHEMA_VERSION,
            "tool": TOOL_NAME,
            "mode": mode,
            "read_only": True,
            "rule_catalog": RULE_CATALOG,
            "target": {
                **(target_metadata or _safe_target_metadata()),
                "migration_head": int(migration_head or 0),
                "fingerprint": fingerprint,
            },
            "excluded_scopes": collector.excluded_scopes,
            "record_totals": dict(sorted(collector.record_totals.items())),
            "intentional_shared": collector.intentional_shared,
            "preserved": dict(sorted(collector.preserved.items())),
            "dialing_provenance": {
                k: dict(sorted(v.items()))
                for k, v in sorted(collector.dialing_provenance.items())
            },
            "cold_inventory": {
                "eligible_counts": dict(sorted(collector.cold_inventory["eligible_counts"].items())),
                "excluded_obligation_contact_ids": collector.cold_inventory[
                    "excluded_obligation_contact_ids"
                ],
                "preserved_fields": collector.cold_inventory["preserved_fields"],
            },
            "counts": {
                "by_record_type": dict(sorted(collector.by_record_type.items())),
                "by_category": {
                    cat: dict(sorted(rows.items()))
                    for cat, rows in sorted(collector.by_category.items())
                },
                "by_discrepancy": dict(sorted(collector.by_discrepancy.items())),
            },
            "proposals": collector.proposals,
            "ambiguities": collector.ambiguities,
            "management_review": {
                "total_items": len(worklist),
                "by_priority": {
                    priority: sum(1 for item in worklist if item["priority"] == priority)
                    for priority in ("high", "medium", "low")
                },
                "by_category": {
                    cat: sum(1 for item in worklist if item["category"] == cat)
                    for cat in ("A", "B", "C", "D", "E", "F", "G")
                },
                "worklist": worklist,
            },
        }
        checksum_payload = dict(manifest)
        manifest["manifest_checksum"] = "sha256:" + _sha256(
            _canonical_json(checksum_payload)
        )
        return manifest


def render_summary(manifest: dict[str, Any]) -> str:
    lines: list[str] = []
    lines.append("Phase 5F.1B.5 Reconciliation Audit (READ-ONLY)")
    lines.append("=" * 58)
    target = manifest.get("target", {})
    lines.append(f"mode: {manifest.get('mode')} (read_only={manifest.get('read_only')})")
    lines.append(f"target: {target.get('app_env')} / {target.get('host')}:{target.get('port')} / {target.get('database')}")
    lines.append(f"migration head: {target.get('migration_head')}")
    fingerprint = target.get("fingerprint", {})
    lines.append(f"database fingerprint: {fingerprint.get('combined_sha256')}")
    lines.append(f"manifest checksum: {manifest.get('manifest_checksum')}")
    lines.append("")
    lines.append("Counts by category / record type:")
    for cat in ("A", "B", "C", "D", "E", "F", "G"):
        rows = manifest.get("counts", {}).get("by_category", {}).get(cat, {})
        total = sum(rows.values())
        detail = ", ".join(f"{k}={v}" for k, v in rows.items()) or "-"
        lines.append(f"  {cat}: total={total} ({detail})")
    lines.append("")
    lines.append("Discrepancy counts:")
    for code, value in manifest.get("counts", {}).get("by_discrepancy", {}).items():
        lines.append(f"  {code}: {value}")
    lines.append("")
    shared = manifest.get("intentional_shared", {}).get("counts", {})
    lines.append(
        "Intentional shared preserved: "
        f"system_lists={shared.get('shared_system_lists', 0)}, "
        f"confirmed_public_buyers={shared.get('confirmed_public_buyers', 0)}"
    )
    lines.append(
        f"Proposals: {len(manifest.get('proposals', []))} "
        "(all require management approval; nothing applied)"
    )
    lines.append(f"Ambiguities: {len(manifest.get('ambiguities', []))}")
    review = manifest.get("management_review", {})
    lines.append(
        "Management worklist: "
        f"total={review.get('total_items', 0)} "
        f"high={review.get('by_priority', {}).get('high', 0)} "
        f"medium={review.get('by_priority', {}).get('medium', 0)} "
        f"low={review.get('by_priority', {}).get('low', 0)}"
    )
    worklist = review.get("worklist", [])
    if worklist:
        lines.append("")
        lines.append("Top management review items:")
        for item in worklist[:15]:
            lines.append(
                f"  [{item['priority'].upper()}] {item['category']} {item['record_type']} "
                f"{item['record_id']} ({item['display_name']}): {item['issue_code']} -> "
                f"{item['suggested_action']}"
            )
    return "\n".join(lines) + "\n"


def render_worklist_markdown(manifest: dict[str, Any]) -> str:
    review = manifest.get("management_review", {})
    lines = [
        "# Phase 5F.1B.5 Management Review Worklist",
        "",
        f"- Mode: `{manifest.get('mode')}` (database-enforced read-only)",
        f"- Manifest checksum: `{manifest.get('manifest_checksum')}`",
        f"- Database fingerprint: `{manifest.get('target', {}).get('fingerprint', {}).get('combined_sha256')}`",
        f"- Items: {review.get('total_items', 0)}",
        "",
        "No data has been changed. Review each item and the proposal manifest before any",
        "future approved reconciliation. Do not use activity, notes, list membership, or",
        "acquisition credit as ownership evidence.",
        "",
    ]
    for item in review.get("worklist", []):
        lines.append(
            f"## [{item['priority'].upper()}] {item['category']} / {item['record_type']} "
            f"`{item['record_id']}`"
        )
        lines.append(f"- Display: {item['display_name']}")
        lines.append(f"- Organization: `{item.get('organization_id') or 'NULL'}`")
        lines.append(f"- Item: {item['item_kind']} / {item['issue_code']}")
        lines.append(f"- Reasons: {'; '.join(item['reasons'])}")
        lines.append(f"- Action: {item['suggested_action']}")
        lines.append("")
    return "\n".join(lines)


async def run_cli(
    *,
    mode: str,
    output_dir: str | None = None,
    print_json: bool = False,
) -> int:
    if mode not in READ_ONLY_MODES:
        print(f"phase5f_reconciliation_audit: unsupported mode '{mode}'.")
        return 2
    assert_safe_database_environment("read")
    metadata = _safe_target_metadata()
    async with get_db_context(operation="read") as conn:
        manifest = await build_reconciliation_manifest(
            conn, mode=mode, target_metadata=metadata
        )
    if print_json:
        print(json.dumps(manifest, sort_keys=True, indent=2, ensure_ascii=True))
    else:
        print(render_summary(manifest), end="")
    if output_dir:
        out = Path(output_dir)
        out.mkdir(parents=True, exist_ok=True)
        (out / "reconciliation_manifest.json").write_text(
            json.dumps(manifest, sort_keys=True, indent=2, ensure_ascii=True) + "\n",
            encoding="utf-8",
        )
        (out / "management_review_worklist.md").write_text(
            render_worklist_markdown(manifest), encoding="utf-8"
        )
        (out / "summary.txt").write_text(render_summary(manifest), encoding="utf-8")
        if not print_json:
            print(f"Wrote audit artifacts to {out}")
    return 0


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=(
            "Read-only Phase 5F.1B.5 legacy-data reconciliation audit. "
            "Both audit and dry-run modes are database-enforced read-only."
        )
    )
    parser.add_argument(
        "--mode",
        choices=READ_ONLY_MODES,
        default="audit",
        help="audit (full report) or dry-run (proposal manifest review); both read-only.",
    )
    parser.add_argument(
        "--output-dir",
        default=None,
        help="Optional directory for manifest JSON, summary, and management worklist.",
    )
    parser.add_argument(
        "--json",
        action="store_true",
        help="Print the deterministic manifest JSON to stdout instead of summary.",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    return asyncio.run(
        run_cli(mode=args.mode, output_dir=args.output_dir, print_json=args.json)
    )


if __name__ == "__main__":
    raise SystemExit(main())
