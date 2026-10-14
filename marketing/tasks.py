"""
backend/marketing/tasks.py

In-app background task for the Marketing send queue (FastAPI BackgroundTasks —
the same in-app task queue used by buyers/tasks.py; was previously Celery).

process_marketing_sends(entry_id):
- opens a fresh connection (scripts/tasks use get_db_context, never the
  app-state pool),
- delegates to MarketingService.process_entry_sends, which claims each queued
  marketing_sends row, builds the per-audience email, attaches the entry PDF,
  throttles between sends, and records the outcome.

The service module imports this function at import time, so the MarketingService
import here stays lazy (inside the function) to avoid a circular import.
"""

from __future__ import annotations

import logging

from db.connection import get_db_context

logger = logging.getLogger(__name__)


async def process_marketing_sends(entry_id: str) -> None:
    """Dispatch every queued send for a marketing entry (best-effort, logged)."""
    try:
        from marketing.service import MarketingService

        async with get_db_context() as conn:
            result = await MarketingService(conn).process_entry_sends(entry_id)
            logger.info("Marketing entry %s send complete: %s", entry_id, result)
    except Exception:
        # Never raise: the task runs after the response; a failure is recorded
        # per-row by process_entry_sends and logged here for operators.
        logger.exception("Marketing send task failed for entry %s", entry_id)
