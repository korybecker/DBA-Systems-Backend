"""
backend/scripts/run_report.py

Cron/manual entry point for the email report system.

Usage (scheduled fan-out across eligible organizations):
    python scripts/run_report.py --report-type daily_briefing --all-eligible-organizations
    python scripts/run_report.py --report-type monthly_financial_summary --all-eligible-organizations
    python scripts/run_report.py --report-type weekly_team_performance --all-eligible-organizations

Usage (manual execution requires an explicit organization selector):
    python scripts/run_report.py --report-type daily_briefing --organization-id org-driven-by-assets
    python scripts/run_report.py --report-type daily_briefing --organization-id org-driven-by-assets --dry-run

Reads DATABASE_URL (and RESEND_API_KEY, optional — mock/log-only mode
without it) from the environment, opens one connection via get_db_context()
(statement_cache_size=0 for PgBouncer), and dispatches the report. Recipients
come exclusively from explicit report_subscriptions rows — no recipient
secrets in the environment and no NULL-organization global fallback.
"""

from __future__ import annotations

import argparse
import asyncio
import os
import sys

# Make the backend package importable no matter how the workflow invokes the
# script (sys.path[0] is the script's own directory under Python's script
# execution mode, not the repo root — the legacy briefing script relied on
# the workflow's cwd, which silently breaks lazy imports).
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from dotenv import load_dotenv

from db.connection import get_db_context
from db.environment import assert_safe_database_environment
from reports.schemas import REPORT_CATALOG
from reports.tasks import dispatch_report


async def _main(
    report_type: str,
    organization_id: str | None,
    dry_run: bool,
) -> int:
    if report_type not in REPORT_CATALOG:
        print(f"run_report: unknown report type '{report_type}'.")
        return 2
    if organization_id is not None and not organization_id.strip():
        print("run_report: --organization-id must be non-empty.")
        return 2
    if dry_run:
        assert_safe_database_environment("read")
    else:
        assert_safe_database_environment("write")
    database_url = os.getenv("DATABASE_URL")
    if not database_url:
        print("run_report: DATABASE_URL not set — cannot dispatch.")
        return 1

    async with get_db_context(operation="read" if dry_run else "write") as conn:
        summary = await dispatch_report(
            report_type,
            conn,
            organization_id=organization_id,
            dry_run=dry_run,
        )

    mode = "dry-run" if dry_run else "dispatch"
    print(
        f"Report '{summary['report_type']}' ({mode}): {summary['orgs_processed']} org(s) "
        f"processed, {summary.get('orgs_skipped', 0)} org(s) skipped, "
        f"{summary['emails_sent']} email(s) sent, "
        f"{summary.get('emails_would_send', 0)} email(s) would send, "
        f"{len(summary['failures'])} failure(s)."
    )
    for failure in summary["failures"]:
        print(f"  - {failure}")
    return 0


def main() -> None:
    load_dotenv(os.getenv("DOTENV_FILE", ".env"))

    parser = argparse.ArgumentParser(
        description="Dispatch a fixed-schedule email report."
    )
    parser.add_argument(
        "--report-type",
        required=True,
        choices=sorted(REPORT_CATALOG.keys()),
        help="Report type to dispatch (registered in reports/schemas.py REPORT_CATALOG).",
    )
    target = parser.add_mutually_exclusive_group(required=True)
    target.add_argument(
        "--organization-id",
        help="Explicit organization selector for manual execution (required for manual runs).",
    )
    target.add_argument(
        "--all-eligible-organizations",
        action="store_true",
        help="Scheduled system fan-out across all eligible organizations.",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Validate and build content without sends, notifications, timestamp updates or mutations.",
    )
    args = parser.parse_args()

    organization_id = args.organization_id if not args.all_eligible_organizations else None
    raise SystemExit(asyncio.run(_main(args.report_type, organization_id, args.dry_run)))


if __name__ == "__main__":
    main()
