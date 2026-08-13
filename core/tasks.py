"""
backend/core/tasks.py

Shared Celery application for the whole backend.

Single broker instance so every task module (twilio_integration/tasks.py,
buyers/tasks.py) enqueues through the same Redis connection instead of
spinning up separate Celery objects. Broker comes from REDIS_URL; local
development falls back to the default localhost Redis.

Task modules register tasks against this app:

    from core.tasks import celery_app

    @celery_app.task(name="some_task")
    def some_task(...): ...
"""

from __future__ import annotations

import os

from celery import Celery

celery_app = Celery(
    "dba_system",
    broker=os.getenv("REDIS_URL", "redis://localhost:6379/0"),
)
