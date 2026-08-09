"""
backend/core/__init__.py

Shared, cross-cutting building blocks for the backend HTTP layer.

This package centralizes the pieces every router used to duplicate:
- deps.py   — FastAPI dependencies (database pool, JWT auth)
- errors.py — RFC 7807 Problem Details helpers
- models.py — request models shared across routers
"""
