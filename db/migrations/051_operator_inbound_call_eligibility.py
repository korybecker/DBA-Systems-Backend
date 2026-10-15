"""
backend/db/migrations/051_operator_inbound_call_eligibility.py

Migration 051: per-operator inbound-call eligibility.

operators.receives_inbound_calls marks whether an operator participates in
inbound call routing. Only operators with this flag set are:
  - rung by an inbound call (CallService._inbound_client_dial_targets), and
  - counted as "online" for the offline call-forwarding decision
    (CallService.has_online_operator).

Defaults to 1 so every existing account keeps its current behaviour until an
admin opts an operator out. This lets an app/ops admin whose browser is online
be excluded without affecting the admins and employees who actually answer
calls (e.g. two admin accounts where only one picks up the phone).

Idempotent per the migration contract.
"""

from __future__ import annotations

MIGRATION_VERSION = 51
MIGRATION_NAME = "operator_inbound_call_eligibility"


def get_migration_sql() -> list[str]:
    return [
        "ALTER TABLE operators ADD COLUMN IF NOT EXISTS receives_inbound_calls INTEGER NOT NULL DEFAULT 1",
    ]
