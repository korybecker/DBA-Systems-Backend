"""
backend/scripts/phase5f_rehearsal_preservation.py

Aggregate-only preservation verification for the isolated Phase 5F rehearsal
environment (Phase 5F.1B.7 safety correction). It never emits individual
customer records, column values, SQL parameters, connection strings, or raw
database errors. Only material table names and row counts are compared.

Modes:
- Library helpers used by the migration-only runner (before/after migration
  material-table row-count preservation checks, accounting for applied
  migration data changes and canonical system-list seeding).
- CLI `compare-restore` used by the PowerShell restore workflow to compare
  aggregate source counts captured immediately before and after the dump with
  restored counts. Source captures may legitimately differ because of
  concurrent production activity; restored counts must fall within the
  observed min/max range for tables whose source counts changed, or exactly
  match when source counts were stable.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import re
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Mapping
from urllib.parse import urlsplit, urlunsplit

BACKEND_DIR = Path(__file__).resolve().parents[1]
if str(BACKEND_DIR) not in sys.path:
    sys.path.insert(0, str(BACKEND_DIR))

MATERIAL_BUSINESS_TABLES: tuple[str, ...] = (
    "organizations",
    "operators",
    "buyers",
    "agents",
    "leads",
    "events",
    "call_logs",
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
    "documents",
    "sms_conversations",
    "sms_messages",
    "sms_conversation_commitments",
    "deals",
    "deal_responsibilities",
    "deal_handoffs",
    "deal_tasks",
    "deal_receipts",
    "deal_events",
    "deal_collaborators",
    "deal_assignment_agreements",
    "deal_buyer_engagements",
    "deal_marketing_cycles",
    "lead_opportunity_responsibility_history",
    "opportunity_handoffs",
    "report_subscriptions",
    "expense_items",
    "communication_suppressions",
    "communication_consents",
    "communication_obligation_events",
    "event_reschedule_history",
    "sms_conversation_assignment_history",
)
_MATERIAL_SET = frozenset(MATERIAL_BUSINESS_TABLES)
_TABLE_IDENT_RE = re.compile(r"^[a-z][a-z0-9_]{0,62}$")
_COUNT_PAIR_RE = re.compile(r"^([a-z][a-z0-9_]{0,62})\|(\d+)$")
LIMITATIONS = (
    "Aggregate row counts are practical preservation evidence only; they do not "
    "prove row contents. Matching schema object counts are not data preservation "
    "proof. The read-only reconciliation audit provides content preservation "
    "counts/fingerprints after migration."
)


def _utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def parse_source_aggregates(path: Path) -> dict[str, int]:
    """Parse aggregate-only `table|count` source capture lines."""
    resolved = path.expanduser().resolve()
    if not resolved.is_file():
        raise ValueError("Source aggregate file not found.")
    counts: dict[str, int] = {}
    for raw in resolved.read_text(encoding="utf-8", errors="strict").splitlines():
        line = raw.strip()
        if not line or line.startswith("#"):
            continue
        if line.startswith("META|"):
            continue
        match = _COUNT_PAIR_RE.match(line)
        if not match:
            raise ValueError(
                "Source aggregate file contains a malformed line; only "
                "table|count aggregate rows are accepted."
            )
        table = match.group(1)
        if table not in _MATERIAL_SET:
            raise ValueError(
                "Source aggregate file contains a table outside the approved "
                "material business table set."
            )
        if table in counts:
            raise ValueError("Source aggregate file contains a duplicate table.")
        counts[table] = int(match.group(2))
    if not counts:
        raise ValueError("Source aggregate file contains no material table counts.")
    return counts


async def collect_material_aggregates(conn) -> dict[str, int]:
    """Collect exact row counts for existing material business tables only."""
    rows = await conn.fetch(
        """
        SELECT table_name
        FROM information_schema.tables
        WHERE table_schema = 'public'
          AND table_type = 'BASE TABLE'
          AND table_name = ANY($1::text[])
        ORDER BY table_name
        """,
        list(MATERIAL_BUSINESS_TABLES),
    )
    existing = [
        str(row["table_name"])
        for row in rows
        if _TABLE_IDENT_RE.match(str(row["table_name"]))
        and str(row["table_name"]) in _MATERIAL_SET
    ]
    if not existing:
        return {}
    query = " UNION ALL ".join(
        f"SELECT '{table}' AS table_name, count(*)::bigint AS row_count "
        f"FROM public.{table}"
        for table in existing
    )
    result = await conn.fetch(query)
    return {str(row["table_name"]): int(row["row_count"]) for row in result}


def compare_restore_aggregates(
    source_before: Mapping[str, int],
    source_after: Mapping[str, int],
    restored: Mapping[str, int],
) -> dict[str, Any]:
    """Compare aggregate source captures with a restored copy."""
    tables = sorted(set(source_before) | set(source_after))
    preserved: list[str] = []
    concurrent: list[dict[str, Any]] = []
    mismatches: list[dict[str, Any]] = []
    for table in tables:
        before = source_before.get(table)
        after = source_after.get(table)
        restored_count = restored.get(table)
        if restored_count is None:
            mismatches.append(
                {
                    "table": table,
                    "reason": "missing_in_restored",
                    "source_before_rows": before,
                    "source_after_rows": after,
                }
            )
            continue
        if before is not None and after is not None:
            if before == after:
                if restored_count == before:
                    preserved.append(table)
                else:
                    mismatches.append(
                        {
                            "table": table,
                            "reason": "row_count_mismatch",
                            "source_before_rows": before,
                            "source_after_rows": after,
                            "restored_rows": restored_count,
                        }
                    )
            else:
                low, high = min(before, after), max(before, after)
                if low <= restored_count <= high:
                    concurrent.append(
                        {
                            "table": table,
                            "source_before_rows": before,
                            "source_after_rows": after,
                            "restored_rows": restored_count,
                            "classification": "concurrent_source_activity_consistent",
                        }
                    )
                else:
                    mismatches.append(
                        {
                            "table": table,
                            "reason": "outside_concurrent_source_range",
                            "source_before_rows": before,
                            "source_after_rows": after,
                            "restored_rows": restored_count,
                        }
                    )
        else:
            expected = before if before is not None else after
            if restored_count == expected:
                preserved.append(table)
            else:
                mismatches.append(
                    {
                        "table": table,
                        "reason": "single_source_mismatch",
                        "source_rows": expected,
                        "restored_rows": restored_count,
                    }
                )
    if not tables:
        status = "failed"
        mismatches.append({"table": None, "reason": "no_material_tables_compared"})
    elif mismatches:
        status = "failed"
    elif concurrent:
        status = "verified_with_concurrent_source_activity"
    else:
        status = "verified"
    return {
        "status": status,
        "tables_checked": len(tables),
        "preserved_tables": preserved,
        "concurrent_source_activity": concurrent,
        "mismatches": mismatches,
        "method": "aggregate_row_counts_only",
        "limitations": LIMITATIONS,
        "generated_at": _utc_now(),
    }


def _migration_affects_table(sql: str, table: str) -> bool:
    pattern = re.compile(
        r"\b(?:INSERT\s+INTO|DELETE\s+FROM|TRUNCATE(?:\s+TABLE)?)\s+"
        r"(?:public\.)?[\"']?" + re.escape(table) + r"\b",
        re.IGNORECASE,
    )
    return bool(pattern.search(sql or ""))


def compare_migration_preservation(
    before: Mapping[str, int],
    after: Mapping[str, int],
    applied_versions: list[int],
    migration_sql_by_version: Mapping[int, str],
    *,
    system_lists_before: int | None = None,
    system_lists_after: int | None = None,
) -> dict[str, Any]:
    """Before/after material table row-count check for migration rehearsal."""
    unchanged: list[str] = []
    changed: list[dict[str, Any]] = []
    unexpected: list[dict[str, Any]] = []
    missing: list[str] = []
    for table in sorted(before):
        before_count = int(before[table])
        if table not in after:
            missing.append(table)
            unexpected.append(
                {
                    "table": table,
                    "reason": "missing_after_migration",
                    "before_rows": before_count,
                }
            )
            continue
        after_count = int(after[table])
        if before_count == after_count:
            unchanged.append(table)
            continue
        matching_versions = sorted(
            int(version)
            for version, sql in migration_sql_by_version.items()
            if _migration_affects_table(sql, table)
        )
        explanations: list[str] = []
        if matching_versions:
            explanations.append("applied_migration_data_statement")
        if (
            table == "campaign_lists"
            and system_lists_before is not None
            and system_lists_after is not None
            and system_lists_after > system_lists_before
        ):
            explanations.append("canonical_system_list_seed")
        entry = {
            "table": table,
            "before_rows": before_count,
            "after_rows": after_count,
            "delta": after_count - before_count,
            "matching_migration_versions": matching_versions,
            "explanations": explanations,
        }
        if explanations:
            entry["classification"] = "expected_migration_or_bootstrap_change"
            changed.append(entry)
        else:
            entry["classification"] = "unexpected_change"
            unexpected.append(entry)
    new_tables = sorted(table for table in after if table not in before)
    if unexpected:
        status = "failed"
    elif changed:
        status = "verified_with_expected_changes"
    else:
        status = "verified"
    return {
        "status": status,
        "method": "material_table_row_counts_before_after_migration",
        "limitations": LIMITATIONS,
        "applied_versions": sorted(int(version) for version in applied_versions),
        "tables_checked": len(before),
        "unchanged_tables": unchanged,
        "expected_changed_tables": changed,
        "unexpected_changes": unexpected,
        "missing_tables": missing,
        "new_material_tables_created": new_tables,
    }


def _replace_database_in_url(dsn: str, database: str) -> str:
    parsed = urlsplit(dsn)
    return urlunsplit(
        (parsed.scheme, parsed.netloc, "/" + database, parsed.query, parsed.fragment)
    )


async def _run_compare_restore(args: argparse.Namespace) -> int:
    from scripts.phase5f_rehearsal_migrate import (
        RehearsalGuardError,
        _sanitize_error,
        load_rehearsal_env,
        validate_rehearsal_environment,
    )

    output_path = Path(args.output).expanduser().resolve()
    report: dict[str, Any] = {
        "tool": "phase5f_rehearsal_preservation",
        "schema_version": 1,
        "mode": "compare-restore",
        "status": "failed",
        "generated_at": _utc_now(),
        "target": None,
        "aggregate_comparison": None,
        "error": None,
    }
    try:
        values = load_rehearsal_env(Path(args.env_file))
        if args.database:
            values["DATABASE_URL"] = _replace_database_in_url(
                values["DATABASE_URL"], args.database
            )
        target = validate_rehearsal_environment(values)
        report["target"] = target
        source_before = parse_source_aggregates(Path(args.source_before))
        source_after = parse_source_aggregates(Path(args.source_after))
        import asyncpg

        conn = await asyncpg.connect(
            values["DATABASE_URL"], statement_cache_size=0, ssl=False, timeout=10
        )
        try:
            restored = await collect_material_aggregates(conn)
        finally:
            await conn.close()
        comparison = compare_restore_aggregates(source_before, source_after, restored)
        report["aggregate_comparison"] = comparison
        report["status"] = comparison["status"]
        exit_code = 0 if comparison["status"].startswith("verified") else 1
        if comparison["status"] == "failed":
            report["error"] = {
                "type": "PreservationVerificationError",
                "category": "aggregate_preservation_mismatch",
            }
    except RehearsalGuardError as exc:
        report["error"] = _sanitize_error(exc)
        exit_code = 2
    except ValueError as exc:
        report["error"] = {
            "type": "InputValidationError",
            "category": "invalid_source_aggregate_file",
            "message": str(exc)[:300],
        }
        exit_code = 2
    except Exception as exc:
        report["error"] = _sanitize_error(exc)
        exit_code = 1

    output_path.parent.mkdir(parents=True, exist_ok=True)
    output_path.write_text(
        json.dumps(report, indent=2, sort_keys=True, ensure_ascii=True) + "\n",
        encoding="utf-8",
    )
    comparison = report.get("aggregate_comparison") or {}
    print(
        "phase5f_rehearsal_preservation: "
        f"status={report['status']} tables_checked={comparison.get('tables_checked', 0)} "
        f"concurrent={len(comparison.get('concurrent_source_activity', []))} "
        f"mismatches={len(comparison.get('mismatches', []))} report={output_path}"
    )
    if report.get("error"):
        error = report["error"]
        print(
            f"phase5f_rehearsal_preservation: error={error.get('category')} "
            f"type={error.get('type')}",
            file=sys.stderr,
        )
    return exit_code


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Aggregate-only Phase 5F rehearsal preservation verification."
    )
    subparsers = parser.add_subparsers(dest="command", required=True)
    compare = subparsers.add_parser(
        "compare-restore",
        help="Compare source aggregate captures with restored material table counts.",
    )
    compare.add_argument("--env-file", required=True, help="Rehearsal env file.")
    compare.add_argument("--database", default="", help="Rehearsal database override.")
    compare.add_argument("--source-before", required=True, help="Pre-dump aggregate file.")
    compare.add_argument("--source-after", required=True, help="Post-dump aggregate file.")
    compare.add_argument("--output", required=True, help="Restricted JSON report path.")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    if args.command == "compare-restore":
        return asyncio.run(_run_compare_restore(args))
    return 2


if __name__ == "__main__":
    raise SystemExit(main())
