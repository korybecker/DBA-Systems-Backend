"""
backend/sourcing/tasks.py

FastAPI BackgroundTasks entry point for a sourcing job (S1 §6).

Thin wrapper: opens its own DB connection via `get_db_context()` (scripts and
background tasks must never reuse the app-state pool) and hands the connection
to `SourcingService.run_job`, which owns the claim/resume, adapter fan-out,
checkpointing, merge, and finalize steps.

The service catches and persists its own failures; this wrapper only guards
connection-level crashes (a job left `running` by such a crash is recovered by
the next worker through the 15-minute stale-reclaim branch).
"""

from __future__ import annotations

import logging

from db.connection import get_db_context
from sourcing.service import SourcingService

logger = logging.getLogger(__name__)


async def run_sourcing_job(job_id: str) -> None:
    """Run one sourcing job on a dedicated connection; never raises."""
    try:
        async with get_db_context() as conn:
            await SourcingService(conn).run_job(job_id)
    except Exception:
        logger.exception("Sourcing job %s crashed before the runner could start", job_id)
