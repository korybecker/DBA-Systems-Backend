"""
backend/facebook_leads/__init__.py

Meta/Facebook Lead Ads inbound lead intake (A-series phase A3).

Vertical slice: the public, signature-verified webhook pair Meta points at,
Graph API retrieval, form-answer field mapping, and the ingestion service
that lands leads in `Ingested` + `prospect-facebook-list`.

See .kilo/tasks/A3-facebook-leadgen-webhook-ingress.md and
.kilo/tasks/A0-series-overview-facebook-inbound-leads.md.
"""

from __future__ import annotations
