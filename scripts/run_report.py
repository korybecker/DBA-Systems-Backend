"""
backend/scripts/run_report.py

Cron entry point for the email report system — the direct successor of
scripts/daily_briefing.py (which it replaces).

Usage:
    python scripts/run_report.py --report-type daily_briefing
    python scripts/run_report.py --report-type monthly_financial_summary
    python scripts/run_report.py --report-type weekly_team_performance

Reads DATABASE_URL (and RESEND_API_KEY, optional — mock/log-only mode
without it) from the environment, opens one connection via get_db_context()
(statement_cache_size=0 for PgBouncer), and dispatches the report to every
enabled organization subscription. Recipients come from the
report_subscriptions table — no recipient secrets in the environment.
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


async def _main(report_type: str) -> int:
    assert_safe_database_environment("write")
    database_url = os.getenv("DATABASE_URL")
    if not database_url:
        print("run_report: DATABASE_URL not set — cannot dispatch.")
        return 1

    async with get_db_context(operation="write") as conn:
        summary = await dispatch_report(report_type, conn)

    print(
        f"Report '{summary['report_type']}': {summary['orgs_processed']} org(s) "
        f"processed, {summary['emails_sent']} email(s) sent, "
        f"{len(summary['failures'])} failure(s)."
    )
    for failure in summary["failures"]:
        print(f"  - {failure}")
    return 0


def main() -> None:
    load_dotenv(os.getenv("DOTENV_FILE", ".env"))

    parser = argparse.ArgumentParser(description="Dispatch an email report to all subscribers.")
    parser.add_argument(
        "--report-type",
        required=True,
        choices=sorted(REPORT_CATALOG.keys()),
        help="Report type to dispatch (registered in reports/schemas.py REPORT_CATALOG).",
    )
    args = parser.parse_args()

    raise SystemExit(asyncio.run(_main(args.report_type)))


if __name__ == "__main__":
    main()
