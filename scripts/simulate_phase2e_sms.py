"""
backend/scripts/simulate_phase2e_sms.py

Safe LOCAL test-database simulator for inbound SMS and delivery status events.
It bypasses Twilio's HTTP signature check only by calling the same SmsService
workflow directly against the isolated testdb (no network/provider calls except
Twilio mock mode when unconfigured). Never runs against production.

Examples (PowerShell):
  $env:APP_ENV='test'; $env:DOTENV_FILE='.env.test'
  backend/venv/Scripts/python backend/scripts/simulate_phase2e_sms.py inbound `
    --from +16155557001 --to +16155559000 --body "Can you call me?" --sid SM-qa-manual-1
  backend/venv/Scripts/python backend/scripts/simulate_phase2e_sms.py status `
    --sid SM-<message_sid_from_db> --status delivered
  ... status --sid SM-xxx --status undelivered --error-code 30005
"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import sys
from pathlib import Path
from urllib.parse import urlparse

import asyncpg

BACKEND_DIR = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(BACKEND_DIR))


def load_env(dsn_override: str | None = None) -> str:
    if os.getenv("APP_ENV") != "test" or os.getenv("DOTENV_FILE") != ".env.test":
        raise SystemExit("Set APP_ENV=test and DOTENV_FILE=.env.test explicitly before running.")
    for line in (BACKEND_DIR / ".env.test").read_text(encoding="utf-8").splitlines():
        if "=" not in line or line.lstrip().startswith("#"):
            continue
        k, v = line.split("=", 1)
        k = k.strip()
        if k not in ("APP_ENV", "DOTENV_FILE"):
            os.environ.setdefault(k, v.strip())
    if os.getenv("ALLOW_PRODUCTION_DATABASE_WRITES", "").lower() in ("1", "true", "yes"):
        raise SystemExit("Refusing: ALLOW_PRODUCTION_DATABASE_WRITES is set.")
    dsn = dsn_override or os.getenv("DATABASE_URL") or ""
    parsed = urlparse(dsn)
    if parsed.hostname not in ("localhost", "127.0.0.1") or "testdb" not in (parsed.path or ""):
        raise SystemExit("Refusing: simulator only targets local testdb.")
    os.environ["DATABASE_URL"] = dsn
    os.environ["SMS_RESPONSE_WORKFLOW_ENABLED"] = "true"
    return dsn


async def main() -> None:
    parser = argparse.ArgumentParser()
    sub = parser.add_subparsers(dest="cmd", required=True)
    p_in = sub.add_parser("inbound", help="Simulate one inbound SMS through SmsService")
    p_in.add_argument("--from", dest="from_number", required=True)
    p_in.add_argument("--to", dest="to_number", default="+16155559000")
    p_in.add_argument("--body", default="")
    p_in.add_argument("--sid", required=True)
    p_in.add_argument("--opt-out-type", default=None, help="Optional Twilio OptOutType (STOP/START/HELP)")
    p_st = sub.add_parser("status", help="Simulate a Twilio delivery status callback")
    p_st.add_argument("--sid", default=None, help="Twilio MessageSid stored on sms_messages")
    p_st.add_argument(
        "--latest-for-conversation", default=None,
        help="Use the newest outbound message_sid in this local QA conversation id",
    )
    p_st.add_argument("--status", required=True, choices=["queued", "accepted", "sent", "delivered", "failed", "undelivered"])
    p_st.add_argument("--error-code", default=None)
    args = parser.parse_args()

    dsn = load_env()
    from db.environment import assert_safe_database_environment
    assert_safe_database_environment("write")
    from sms.service import SmsService

    pool = await asyncpg.create_pool(dsn, min_size=1, max_size=2)
    try:
        svc = SmsService(pool)
        if args.cmd == "inbound":
            await svc.handle_inbound_sms(
                from_number=args.from_number,
                body=args.body,
                message_sid=args.sid,
                to_number=args.to_number,
                opt_out_type=args.opt_out_type,
            )
            async with pool.acquire() as c:
                msg = await c.fetchrow("SELECT id, message_sid, classification, origin FROM sms_messages WHERE message_sid=$1", args.sid)
                conv = None
                ob = None
                if msg:
                    conv = await c.fetchrow("SELECT id, entity_kind, entity_id, organization_id, contact_name FROM sms_conversations WHERE id=(SELECT conversation_id FROM sms_messages WHERE id=$1)", msg["id"])
                    ob = await c.fetchrow("SELECT id, state, cycle_started_at FROM communication_obligations WHERE conversation_id=$1 AND kind='message_response' ORDER BY created_at DESC LIMIT 1", conv["id"])
            print(json.dumps({
                "simulated": "inbound",
                "message_id": msg["id"] if msg else None,
                "duplicate_replay": msg is None,
                "classification": msg["classification"] if msg else None,
                "conversation": dict(conv) if conv else None,
                "obligation": dict(ob) if ob else None,
            }, indent=2, default=str))
        else:
            sid = args.sid
            if not sid and args.latest_for_conversation:
                async with pool.acquire() as c:
                    row = await c.fetchrow(
                        """
                        SELECT message_sid FROM sms_messages
                        WHERE conversation_id = $1 AND direction = 'outbound'
                          AND message_sid IS NOT NULL
                        ORDER BY created_at DESC LIMIT 1
                        """,
                        args.latest_for_conversation,
                    )
                    sid = row["message_sid"] if row else None
            if not sid:
                raise SystemExit("No message_sid found (provide --sid or --latest-for-conversation).")
            result = await svc.update_message_status(sid, args.status, error_code=args.error_code)
            print(json.dumps({
                "simulated": "status",
                "message_sid": sid,
                "updated": bool(result),
                "status": result.get("status") if result else None,
                "provider_status": result.get("provider_status") if result else None,
            }, indent=2))
    finally:
        await pool.close()


if __name__ == "__main__":
    asyncio.run(main())
