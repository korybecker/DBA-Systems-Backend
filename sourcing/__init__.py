"""
backend/sourcing/__init__.py

Prospect/Buyer sourcing vertical slice (S-series, S1).

Turns free, phone-bearing public records for a chosen market into normalized,
server-side-deduplicated candidates, then commits them as a power-dialer-ready
campaign list on the Prospects page. The HTTP surface lives in router.py, SQL
and business rules in service.py, validation in schemas.py, and the
BackgroundTasks entry point in tasks.py; adapters live under adapters/.
"""

from __future__ import annotations
