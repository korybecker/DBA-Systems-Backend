"""
backend/scripts/system_owners.py

Controlled out-of-band procedure for provisioning/removing system-owner
designations (Phase 5F.1B.3). There is deliberately no HTTP endpoint for owner
designation; this script requires direct database access, explicit
confirmation, an immutable operator id (never a username), an actor identity
and a recorded reason. All changes are written to the append-only governance
audit log.

Examples:
  python scripts/system_owners.py list
  python scripts/system_owners.py designate \
      --operator-id <operator-uuid> \
      --actor "change-ticket:CHG-123 / ops:alice" \
      --reason "Business owner designation approved by CHG-123" \
      --evidence-reference "CHG-123" --confirm
  python scripts/system_owners.py remove \
      --operator-id <operator-uuid> \
      --actor "change-ticket:CHG-456 / ops:alice" \
      --reason "Ownership ended per CHG-456" --confirm
"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import sys
from pathlib import Path

from dotenv import load_dotenv

BACKEND_DIR = Path(__file__).resolve().parents[1]
load_dotenv(os.getenv("DOTENV_FILE", str(BACKEND_DIR / ".env")))
sys.path.insert(0, str(BACKEND_DIR))

from db.connection import get_db_context  # noqa: E402
from db.environment import assert_safe_database_environment  # noqa: E402
from governance.authority import (  # noqa: E402
    deprovision_system_owner,
    provision_system_owner,
)


async def _guard(operation: str) -> None:
    assert_safe_database_environment(operation)


async def _list() -> dict:
    async with get_db_context(operation="read") as conn:
        rows = await conn.fetch(
            "SELECT id, operator_id, operator_identity, designated_by_identity, "
            "designated_at, reason, evidence_reference, removed_at, "
            "removed_by_identity, removal_reason "
            "FROM system_owner_designations "
            "ORDER BY designated_at DESC, id DESC"
        )
        items = []
        for row in rows:
            item = dict(row)
            item["active"] = item.get("removed_at") is None
            items.append(item)
        return {"items": items, "total": len(items)}


async def _designate(args: argparse.Namespace) -> dict:
    await _guard("write")
    async with get_db_context(operation="write") as conn:
        return await provision_system_owner(
            conn,
            target_operator_id=args.operator_id,
            actor_identity=args.actor,
            reason=args.reason,
            evidence_reference=args.evidence_reference,
        )


async def _remove(args: argparse.Namespace) -> dict:
    await _guard("write")
    async with get_db_context(operation="write") as conn:
        return await deprovision_system_owner(
            conn,
            target_operator_id=args.operator_id,
            actor_identity=args.actor,
            reason=args.reason,
            evidence_reference=args.evidence_reference,
        )


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Out-of-band system-owner provisioning procedure"
    )
    sub = parser.add_subparsers(dest="command", required=True)

    sub.add_parser("list", help="List owner designations")

    for name, help_text in (
        ("designate", "Designate an immutable operator id as a system owner"),
        ("remove", "Remove an active system-owner designation"),
    ):
        cmd = sub.add_parser(name, help=help_text)
        cmd.add_argument("--operator-id", required=True, help="Immutable operators.id value")
        cmd.add_argument("--actor", required=True, help="Operator/change-ticket performing the procedure")
        cmd.add_argument("--reason", required=True, help="Audited reason")
        cmd.add_argument("--evidence-reference", default=None, help="Change ticket/evidence reference")
        cmd.add_argument("--confirm", action="store_true", help="Confirm this governance mutation")

    args = parser.parse_args()
    if args.command in ("designate", "remove") and not args.confirm:
        raise SystemExit("Refusing governance mutation without --confirm.")

    if args.command == "list":
        result = asyncio.run(_list())
    elif args.command == "designate":
        result = asyncio.run(_designate(args))
    else:
        result = asyncio.run(_remove(args))

    print(json.dumps(result, sort_keys=True, default=str))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
