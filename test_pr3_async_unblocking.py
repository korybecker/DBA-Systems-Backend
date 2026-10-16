"""
backend/test_pr3_async_unblocking.py

PR 3 §9 regression tests for the async-unblocking / observability work:

- §2: bulk_permanent_delete issues a BOUNDED number of DB calls regardless of
  batch size and defers the Twilio recording purge to a BackgroundTask.
- §6: the CSV export streams in pages (LIMIT/OFFSET) rather than materializing
  every row, while producing the same rows.
- §8: a previously-swallowed best-effort failure (recording purge) now logs.
"""

from __future__ import annotations

import asyncio
import logging

from fastapi import BackgroundTasks

import leads.service as leads_module
from leads.service import LeadService


# ── §2: batched permanent delete + off-request-path purge ───────────────────

class _BatchTrashDB:
    """Minimal fake pool/connection for the batched cascade."""

    def __init__(self, allowed_ids, sids):
        self.allowed_ids = allowed_ids
        self.sids = sids
        self.db_calls = 0

    def acquire(self):
        return self

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        return False

    def transaction(self):
        return self

    async def fetch(self, query, *params):
        self.db_calls += 1
        q = " ".join(query.split())
        if q.startswith("SELECT id FROM leads"):
            return [{"id": i} for i in self.allowed_ids]
        if q.startswith("SELECT recording_sid FROM call_logs"):
            return [{"recording_sid": s} for s in self.sids]
        raise AssertionError(f"Unexpected fetch: {q}")

    async def execute(self, query, *params):
        self.db_calls += 1
        q = " ".join(query.split())
        if q.startswith("DELETE FROM leads"):
            return f"DELETE {len(self.allowed_ids)}"
        if q.startswith("DELETE FROM call_logs") or q.startswith("DELETE FROM events"):
            return "DELETE 0"
        raise AssertionError(f"Unexpected execute: {q}")


class _RecordingTwilio:
    def __init__(self):
        self.deleted: list[str] = []

    def delete_recording(self, recording_sid):
        self.deleted.append(recording_sid)
        return True


def test_bulk_permanent_delete_batches_and_defers_purge():
    async def run():
        db = _BatchTrashDB(allowed_ids=["l1", "l2", "l3"], sids=["RE1", "RE2"])
        svc = LeadService.__new__(LeadService)
        svc.db = db
        svc.twilio_svc = _RecordingTwilio()

        bg = BackgroundTasks()
        # Four ids requested (one out of scope) — still a bounded DB call count.
        count = await svc.bulk_permanent_delete(
            ["l1", "l2", "l3", "l4"], background_tasks=bg
        )

        assert count == 3
        # 1 allow-list SELECT + 1 sids SELECT + 3 set-based deletes = 5 calls,
        # independent of how many ids were passed (no per-lead round-trip).
        assert db.db_calls == 5
        # The purge is NOT run inline; it is handed to the BackgroundTask.
        assert svc.twilio_svc.deleted == []
        assert len(bg.tasks) == 1

        await bg()
        assert svc.twilio_svc.deleted == ["RE1", "RE2"]

    asyncio.run(run())


# ── §6: streamed CSV export ─────────────────────────────────────────────────

class _CsvPageDB:
    def __init__(self, rows):
        self.rows = rows
        self.pages = 0

    async def fetch(self, query, *params):
        self.pages += 1
        limit, offset = params[-2], params[-1]
        return self.rows[offset:offset + limit]


def test_stream_leads_csv_pages_and_preserves_rows():
    async def run():
        rows = [
            {
                "address": f"{i} Main St", "listed_price": 10000 * i,
                "arv_override": None, "kanban_stage": "Ingested",
                "offer_submitted_at": None, "contract_signed_at": None,
                "estimated_repairs": None, "motivation_level": None,
            }
            for i in range(1, 8)
        ]
        db = _CsvPageDB(rows)
        svc = LeadService.__new__(LeadService)
        svc.db = db

        original_chunk = leads_module.CSV_EXPORT_CHUNK_SIZE
        leads_module.CSV_EXPORT_CHUNK_SIZE = 3
        try:
            chunks = [chunk async for chunk in svc.stream_leads_csv()]
        finally:
            leads_module.CSV_EXPORT_CHUNK_SIZE = original_chunk

        text = "".join(chunks)
        lines = text.strip().splitlines()
        assert lines[0].startswith("address,listed_price")
        # Header + 7 data rows, even though they arrived in 3 pages.
        assert len(lines) == 8
        assert db.pages == 3
        assert "1 Main St" in text and "7 Main St" in text

    asyncio.run(run())


# ── §8: swallowed best-effort failure now logs ──────────────────────────────

class _BoomTwilio:
    def delete_recording(self, recording_sid):
        raise RuntimeError("twilio unavailable")


def test_purge_recordings_logs_failures(caplog):
    svc = LeadService.__new__(LeadService)
    svc.twilio_svc = _BoomTwilio()

    with caplog.at_level(logging.ERROR, logger="leads.service"):
        asyncio.run(svc.purge_recordings(["RE-boom"]))

    assert any("recording purge failed" in r.message for r in caplog.records)
