"""
backend/scripts/seed_academy_sample.py

Development-only CLI for the Phase 2 Academy sample curriculum fixture.

Usage (from backend/):
  DOTENV_FILE=.env.test python -m scripts.seed_academy_sample
  DOTENV_FILE=.env.test python -m scripts.seed_academy_sample --activate-for test-employee
  DOTENV_FILE=.env.test python -m scripts.seed_academy_sample --cleanup

Defaults to creating an unpublished draft sample program that is NOT ready for
qualification and is NOT assigned to anyone. Pass --activate-for <username> to
publish the sample and enroll one explicit test employee for validation; the
sample never becomes qualification-ready and the employee's training
requirement is never changed.
"""

from __future__ import annotations

import argparse
import asyncio
import os
import sys

sys.path.insert(0, ".")

from dotenv import load_dotenv

load_dotenv(os.getenv("DOTENV_FILE", ".env"))

from db.academy_sample import (
    delete_academy_experience_sample,
    seed_academy_experience_sample,
)
from db.connection import get_db_context
from db.environment import assert_safe_database_environment


async def _resolve_organization(db, org_id: str | None, username: str | None) -> str:
    if org_id:
        return org_id
    if username:
        row = await db.fetchrow(
            """
            SELECT organization_id FROM operators
            WHERE username = $1 AND deleted_at IS NULL
            """,
            username,
        )
        if not row:
            raise SystemExit(f"Operator '{username}' not found.")
        return row["organization_id"]
    row = await db.fetchrow(
        """
        SELECT organization_id FROM operators
        WHERE deleted_at IS NULL
        ORDER BY (role = 'admin') DESC, created_at ASC
        LIMIT 1
        """
    )
    if not row:
        raise SystemExit(
            "No operators found — pass --organization-id to target an organization explicitly."
        )
    return row["organization_id"]


async def main() -> None:
    parser = argparse.ArgumentParser(description="Install the Academy Phase 2 sample fixture.")
    parser.add_argument("--organization-id", help="Target organization id.")
    parser.add_argument(
        "--activate-for",
        metavar="USERNAME",
        help="Dev validation: publish the sample and enroll this test employee.",
    )
    parser.add_argument(
        "--cleanup",
        action="store_true",
        help="Remove the sample program and its children from the target organization.",
    )
    args = parser.parse_args()

    assert_safe_database_environment("write")
    async with get_db_context(operation="write") as db:
        organization_id = await _resolve_organization(
            db, args.organization_id, args.activate_for
        )
        if args.cleanup:
            removed = await delete_academy_experience_sample(db, organization_id)
            print(f"Removed sample program rows: {removed} (organization {organization_id})")
            return

        operator_id = None
        if args.activate_for:
            operator = await db.fetchrow(
                """
                SELECT id FROM operators
                WHERE username = $1 AND organization_id = $2 AND deleted_at IS NULL
                """,
                args.activate_for,
                organization_id,
            )
            if not operator:
                raise SystemExit(
                    f"Operator '{args.activate_for}' not found in organization {organization_id}."
                )
            operator_id = operator["id"]

        result = await seed_academy_experience_sample(
            db, organization_id, activate_for_operator_id=operator_id
        )
        print("Academy sample fixture installed:")
        print(f"  Organization: {result['organization_id']}")
        print(f"  Program:      {result['program_id']}")
        print(f"  Unit:         {', '.join(result['unit_ids'])}")
        print(f"  Lessons:      {', '.join(result['lesson_ids'].values())}")
        print(f"  Published:    {result['activated']}")
        print(f"  Qualification ready: {result['is_ready_for_qualification']} (intentionally false)")


if __name__ == "__main__":
    asyncio.run(main())
