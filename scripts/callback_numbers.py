"""
backend/scripts/callback_numbers.py

Phase 2C receiving-number configuration and deployment readiness check.

Commands:
  validate [--numbers a,b] [--require-ready]   Check mappings/readiness (JSON)
  configure --org-id ORG --phone PHONE [...]   Idempotently map a business number
  configure --org-id ORG --phone PHONE --deactivate

No production IDs or phone numbers are hardcoded. Never calls Twilio.
Uses DATABASE_URL from backend/.env.test (or the configured environment).
"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import sys
import uuid
from pathlib import Path

import asyncpg
from dotenv import load_dotenv

BACKEND_DIR = Path(__file__).resolve().parents[1]
load_dotenv(BACKEND_DIR / ".env.test")
sys.path.insert(0, str(BACKEND_DIR))

from core.phone import phone_key  # noqa: E402
from db.environment import assert_safe_database_environment  # noqa: E402


def _now() -> str:
    from datetime import datetime, timezone

    return datetime.now(timezone.utc).isoformat()


def _env_numbers(cli_numbers: str | None) -> list[str]:
    raw = cli_numbers
    if raw is None:
        raw = os.getenv("TWILIO_CALLER_IDS") or os.getenv("TWILIO_CALLER_ID") or ""
    return [p.strip() for p in raw.split(",") if p.strip()]


def _connect_kwargs() -> dict:
    return {"statement_cache_size": 0}


async def _connect() -> asyncpg.Connection:
    assert_safe_database_environment("write")
    dsn = os.getenv("DATABASE_URL")
    if not dsn:
        raise SystemExit("DATABASE_URL is required")
    kwargs = _connect_kwargs()
    ssl_mode = os.getenv("DB_SSL", "require")
    if ssl_mode == "disable":
        kwargs["ssl"] = False
    return await asyncpg.connect(dsn, **kwargs)


async def validate(conn, *, numbers: list[str], require_ready: bool) -> int:
    rows = await conn.fetch(
        """
        SELECT n.*, o.name AS organization_name
        FROM organization_communication_numbers n
        LEFT JOIN organizations o ON o.id = n.organization_id
        ORDER BY n.phone_key, n.organization_id
        """
    )
    mappings = [dict(r) for r in rows or []]
    issues: list[dict] = []
    warnings: list[dict] = []

    active_by_key: dict[str, list[dict]] = {}
    all_by_key: dict[str, list[dict]] = {}
    for m in mappings:
        pk = m.get("phone_key")
        if not pk:
            issues.append({"code": "missing_phone_key", "id": m.get("id")})
            continue
        all_by_key.setdefault(pk, []).append(m)
        if m.get("deleted_at") is None and int(m.get("is_active") or 0) == 1:
            active_by_key.setdefault(pk, []).append(m)

    for pk, items in all_by_key.items():
        orgs = {m.get("organization_id") for m in items if m.get("deleted_at") is None}
        if len(orgs) > 1:
            issues.append({
                "code": "conflicting_phone_mapping", "phone_key": pk,
                "organizations": sorted(str(o) for o in orgs),
            })
        if any(m.get("deleted_at") for m in items):
            warnings.append({"code": "deleted_mapping_rows_present", "phone_key": pk})
    for pk, items in active_by_key.items():
        if len(items) > 1:
            issues.append({
                "code": "duplicate_active_phone_mapping", "phone_key": pk,
                "mapping_ids": [m.get("id") for m in items],
            })

    configured_keys = []
    for raw in numbers:
        pk = phone_key(raw)
        if not pk or len(pk) != 10:
            issues.append({"code": "invalid_configured_number", "phone": raw})
            continue
        configured_keys.append(pk)
        actives = active_by_key.get(pk, [])
        if not actives:
            inactive = [
                m for m in all_by_key.get(pk, [])
                if int(m.get("is_active") or 0) == 0 or m.get("deleted_at") is not None
            ]
            if inactive:
                issues.append({
                    "code": "inactive_configured_receiving_number", "phone_key": pk,
                    "organization_ids": sorted(
                        {str(m.get("organization_id")) for m in inactive}
                    ),
                })
            else:
                issues.append({"code": "unmapped_receiving_number", "phone_key": pk})
        elif len(actives) > 1:
            issues.append({
                "code": "duplicate_active_receiving_number", "phone_key": pk,
                "organization_ids": [
                    m.get("organization_id") for m in actives
                ],
            })

    # Mappings that point at non-existent organizations are configuration errors.
    for m in mappings:
        if m.get("deleted_at") is None and m.get("organization_name") is None:
            issues.append({
                "code": "mapping_unknown_organization", "id": m.get("id"),
                "organization_id": m.get("organization_id"),
            })

    if require_ready and not configured_keys:
        issues.append({
            "code": "no_configured_receiving_numbers",
            "detail": "TWILIO_CALLER_IDS/TWILIO_CALLER_ID is empty; cannot verify production readiness.",
        })

    report = {
        "ready": len(issues) == 0,
        "configured_numbers": configured_keys,
        "active_mapping_count": sum(len(v) for v in active_by_key.values()),
        "issues": issues,
        "warnings": warnings,
    }
    print(json.dumps(report, indent=2, sort_keys=True))
    return 0 if report["ready"] else 1


async def configure(
    conn,
    *,
    org_id: str,
    phones: list[str],
    label: str | None,
    deactivate: bool,
    dry_run: bool,
) -> int:
    org = await conn.fetchrow("SELECT id, name FROM organizations WHERE id = $1", org_id)
    if org is None:
        print(json.dumps({"ok": False, "error": "organization_not_found"}))
        return 1
    results = []
    now = _now()
    for raw in phones:
        pk = phone_key(raw)
        if not pk or len(pk) != 10:
            results.append({"phone": raw, "ok": False, "error": "invalid_phone"})
            continue
        existing_rows = await conn.fetch(
            """
            SELECT * FROM organization_communication_numbers
            WHERE phone_key = $1
            ORDER BY created_at ASC
            """,
            pk,
        )
        active_other = [
            dict(r) for r in existing_rows or []
            if r.get("organization_id") != org_id
            and r.get("deleted_at") is None
            and int(r.get("is_active") or 0) == 1
        ]
        if active_other and not deactivate:
            results.append({
                "phone_key": pk, "ok": False, "error": "conflicting_active_mapping",
                "organization_ids": [r["organization_id"] for r in active_other],
            })
            continue
        if dry_run:
            results.append({
                "phone_key": pk, "ok": True, "dry_run": True,
                "action": "deactivate" if deactivate else (
                    "update" if any(r.get("organization_id") == org_id for r in existing_rows or []) else "insert"
                ),
            })
            continue
        same_org = [
            dict(r) for r in existing_rows or []
            if r.get("organization_id") == org_id
        ]
        if deactivate:
            for row in same_org:
                await conn.execute(
                    """
                    UPDATE organization_communication_numbers
                    SET is_active = 0, updated_at = $2
                    WHERE id = $1
                    """,
                    row["id"], now,
                )
            results.append({"phone_key": pk, "ok": True, "action": "deactivated"})
            continue
        if same_org:
            target = next(
                (r for r in same_org if r.get("deleted_at") is None), same_org[0]
            )
            await conn.execute(
                """
                UPDATE organization_communication_numbers
                SET phone = $2, label = COALESCE($3, label), is_active = 1,
                    deleted_at = NULL, updated_at = $4
                WHERE id = $1
                """,
                target["id"], raw, label, now,
            )
            results.append({"phone_key": pk, "ok": True, "action": "updated", "id": target["id"]})
        else:
            row_id = f"ocn-{uuid.uuid4().hex}"
            await conn.execute(
                """
                INSERT INTO organization_communication_numbers (
                    id, organization_id, phone, phone_key, label, is_active,
                    created_at, updated_at
                ) VALUES ($1,$2,$3,$4,$5,1,$6,$6)
                """,
                row_id, org_id, raw, pk, label, now,
            )
            results.append({"phone_key": pk, "ok": True, "action": "inserted", "id": row_id})
    ok = all(r.get("ok") for r in results)
    print(json.dumps({"ok": ok, "organization_id": org_id, "results": results}, indent=2))
    return 0 if ok else 1


def main() -> int:
    parser = argparse.ArgumentParser(description="Phase 2C receiving-number configuration/readiness")
    sub = parser.add_subparsers(dest="command", required=True)

    v = sub.add_parser("validate")
    v.add_argument("--numbers", help="Comma-separated receiving numbers (defaults to TWILIO_CALLER_IDS)")
    v.add_argument("--require-ready", action="store_true")

    c = sub.add_parser("configure")
    c.add_argument("--org-id", required=True)
    c.add_argument("--phone", action="append", required=True)
    c.add_argument("--label")
    c.add_argument("--deactivate", action="store_true")
    c.add_argument("--dry-run", action="store_true")

    args = parser.parse_args()

    async def _run() -> int:
        conn = await _connect()
        try:
            if args.command == "validate":
                return await validate(
                    conn, numbers=_env_numbers(args.numbers), require_ready=args.require_ready
                )
            return await configure(
                conn, org_id=args.org_id, phones=args.phone, label=args.label,
                deactivate=args.deactivate, dry_run=args.dry_run,
            )
        finally:
            await conn.close()

    return asyncio.run(_run())


if __name__ == "__main__":
    raise SystemExit(main())
