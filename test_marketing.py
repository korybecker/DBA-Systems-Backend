"""
backend/test_marketing.py

Tests for the Marketing module (migration 047 + marketing slice):

  Service (marketing/service.py):
  1. unsubscribe tokens: build/verify (tamper -> False)
  2. create_entry derives a title from the lead/agent; agent_offer requires agent
  3. get_entry joins lead address + agent name/email
  4. list_entries filters (kind/status/search) + per-market buyer coverage
  5. update_entry partial fields; soft_delete_entry
  6. store_document rejects non-PDF / empty; round-trips through the R2 mock
  7. match_buyers_for_market: city exact, whole-state, nationwide, no-email,
     do_not_contact and unsubscribed are excluded
  8. markets_to_source aggregates active broadcast markets + coverage
  9. list_recipients annotates last_sent_at
  10. queue_send: buyer bulk, explicit selection (+skips), agent, requires a PDF,
      wrong-kind validation errors
  11. process_entry_sends marks rows sent (mock Resend) and records the PDF
  12. record_unsubscribe is idempotent

  Schemas (marketing/schemas.py):
  13. state normalization, blank->None, params size cap

  Router (marketing/router.py):
  14. create 201; invalid agent_offer -> 422 RFC 7807
  15. get 404 RFC 7807; delete 204; send 202 result; send missing -> 404
  16. unsubscribe: GET invalid 400 HTML, POST invalid 400 RFC 7807, valid records

Sync wrappers over asyncio.run so the suite runs under plain pytest.

Run: pytest backend/test_marketing.py
"""
import asyncio
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

os.environ.setdefault("SECRET_KEY", "test-secret-key-please-change-0123456789")
os.environ.setdefault("ALGORITHM", "HS256")
os.environ.setdefault("DATABASE_URL", "postgres://unused")
# Blank (not pop) paid keys so a developer's plain .env — which db.connection
# loads with override=False — cannot re-enable the real Resend/R2 clients.
# This mirrors the documented CI-like test run.
for _paid in (
    "RESEND_API_KEY",
    "NEXT_PRIVATE_RESEND_API_KEY",
    "R2_ACCESS_KEY_ID",
    "R2_SECRET_ACCESS_KEY",
    "R2_BUCKET",
):
    os.environ[_paid] = ""

import json
from datetime import datetime, timezone
from types import SimpleNamespace

import pytest
from pydantic import ValidationError
from fastapi import BackgroundTasks, HTTPException

from marketing.schemas import (
    MarketingContractGenerateRequest,
    MarketingContractItem,
    MarketingEnvelopeSendRequest,
    MarketingEntryCreateRequest,
    MarketingEntryUpdateRequest,
    MarketingSendRequest,
    MarketingTestSendRequest,
)
from marketing.service import (
    MarketingNotFoundError,
    MarketingService,
    MarketingValidationError,
    build_unsubscribe_token,
    verify_unsubscribe_token,
)
from marketing.router import (
    create_entry as router_create_entry,
    delete_entry as router_delete_entry,
    download_document as router_download_document,
    download_entry_document as router_download_entry_document,
    generate_entry_documents as router_generate_entry_documents,
    get_entry as router_get_entry,
    get_settings as router_get_settings,
    get_subscription as router_get_subscription,
    list_entries as router_list_entries,
    list_entry_documents as router_list_entry_documents,
    list_recipients as router_list_recipients,
    list_sends as router_list_sends,
    markets_to_source as router_markets_to_source,
    resubscribe_post as router_resubscribe_post,
    revert_entry_document as router_revert_entry_document,
    send_entry as router_send_entry,
    send_entry_document_envelope as router_send_entry_document_envelope,
    send_test as router_send_test,
    unsubscribe_get,
    unsubscribe_post,
    update_entry as router_update_entry,
    upload_document as router_upload_document,
)


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()


# ─────────────────────────────────────────────────────────────────────────────
# In-memory asyncpg stand-in
# ─────────────────────────────────────────────────────────────────────────────

class FakeDB:
    def __init__(self):
        self.entries: dict[str, dict] = {}
        self.sends: dict[str, dict] = {}
        self.unsubscribes: dict[str, dict] = {}
        self.leads: dict[str, dict] = {}
        self.agents: dict[str, dict] = {}
        self.buyers: dict[str, dict] = {}
        self.entry_docs: dict[str, dict] = {}
        self.entry_doc_links: dict[tuple[str, str], dict] = {}
        self.communication_suppressions: dict[str, dict] = {}
        self.communication_consents: list[dict] = []

    def _active_suppressions(self, address_key, channel, org):
        rows = []
        for row in self.communication_suppressions.values():
            if row["address_key"] != address_key or row.get("revoked_at"):
                continue
            if row["channel"] not in ("all", channel):
                continue
            row_org = row.get("organization_id")
            if org is None:
                if row_org is not None:
                    continue
            elif row_org is not None and row_org != org:
                continue
            rows.append(dict(row))
        rows.sort(key=lambda r: r.get("created_at") or "", reverse=True)
        return rows

    # ── fixtures ────────────────────────────────────────────────────────────
    def add_lead(self, lead_id, *, address="123 Main St, Nashville, TN 37201", org="org-1"):
        self.leads[lead_id] = {"id": lead_id, "address": address, "organization_id": org, "deleted_at": None}

    def add_agent(self, agent_id, *, full_name="Agent Ann", email="ann@example.com",
                  do_not_contact=0, org="org-1", deleted_at=None,
                  email_status="unverified"):
        self.agents[agent_id] = {
            "id": agent_id, "full_name": full_name, "email": email,
            "email_status": email_status,
            "do_not_contact": do_not_contact, "organization_id": org, "deleted_at": deleted_at,
        }

    def add_buyer(self, buyer_id, *, full_name="Buyer Bob", email="bob@example.com",
                  markets=None, is_nationwide=0, do_not_contact=0, buyer_type="buyer",
                  email_subscribed=1, org="org-1", deleted_at=None):
        self.buyers[buyer_id] = {
            "id": buyer_id, "full_name": full_name, "email": email,
            "markets": markets or [], "is_nationwide": is_nationwide,
            "do_not_contact": do_not_contact, "buyer_type": buyer_type,
            "email_subscribed": email_subscribed,
            "organization_id": org, "deleted_at": deleted_at,
        }

    # ── query emulation ─────────────────────────────────────────────────────
    def _normalize(self, query: str) -> str:
        return " ".join(query.split())

    def _entry_filters(self, q: str, params) -> list[dict]:
        idx = 0
        org = kind = status_f = search = None
        if "e.organization_id IS NULL OR e.organization_id = " in q:
            org = params[idx]; idx += 1
        if "e.kind = " in q:
            kind = params[idx]; idx += 1
        if "e.status = " in q:
            status_f = params[idx]; idx += 1
        if "e.title ILIKE" in q:
            search = str(params[idx]).strip("%").lower(); idx += 1

        out = []
        for e in self.entries.values():
            if e.get("deleted_at") is not None:
                continue
            if org is not None and e.get("organization_id") not in (None, org):
                continue
            if kind and e["kind"] != kind:
                continue
            if status_f and e["status"] != status_f:
                continue
            if search:
                lead = self.leads.get(e.get("lead_id") or "", {})
                agent = self.agents.get(e.get("agent_id") or "", {})
                hay = " ".join(str(x or "") for x in (
                    e.get("title"), e.get("market_city"),
                    lead.get("address"), agent.get("full_name"),
                )).lower()
                if search not in hay:
                    continue
            out.append(e)
        return out

    async def fetchrow(self, query, *params):
        q = self._normalize(query)
        # central communication eligibility
        if q.startswith(
            "SELECT id, organization_id, do_not_contact, deleted_at, "
            "email, phone, email_status FROM agents WHERE id = $1"
        ):
            row = self.agents.get(params[0])
            if not row:
                return None
            return {
                "id": row["id"], "organization_id": row.get("organization_id"),
                "do_not_contact": row.get("do_not_contact", 0),
                "deleted_at": row.get("deleted_at"),
                "email": row.get("email"), "phone": row.get("phone"),
            }
        if q.startswith(
            "SELECT id, organization_id, do_not_contact, email_subscribed, "
            "deleted_at, email, phone FROM buyers WHERE id = $1"
        ):
            row = self.buyers.get(params[0])
            if not row:
                return None
            return {
                "id": row["id"], "organization_id": row.get("organization_id"),
                "do_not_contact": row.get("do_not_contact", 0),
                "email_subscribed": row.get("email_subscribed", 1),
                "deleted_at": row.get("deleted_at"),
                "email": row.get("email"), "phone": row.get("phone"),
            }
        if q.startswith(
            "SELECT id, organization_id, do_not_contact, deleted_at, "
            "owner_email AS email, owner_phone AS phone FROM leads WHERE id = $1"
        ):
            row = self.leads.get(params[0])
            if not row:
                return None
            return {
                "id": row["id"], "organization_id": row.get("organization_id"),
                "do_not_contact": row.get("do_not_contact", 0),
                "deleted_at": row.get("deleted_at"),
                "email": row.get("owner_email"), "phone": row.get("owner_phone"),
            }
        if q.startswith(
            "SELECT id, created_at, source, reason, scope, expires_at, created_by FROM communication_suppressions "
            "WHERE channel = $1 AND address_key = $2 AND organization_scope = $3"
        ):
            for row in self.communication_suppressions.values():
                if (row["channel"] == params[0]
                        and row["address_key"] == params[1]
                        and row.get("organization_scope", "") == params[2]
                        and not row.get("revoked_at")):
                    return dict(row)
            return None
        if q.startswith(
            "SELECT id, organization_id, revoked_at FROM communication_suppressions WHERE id = $1"
        ) or (
            "FROM communication_suppressions" in q and "WHERE id = $1" in q
        ):
            row = self.communication_suppressions.get(params[0])
            return dict(row) if row else None
        if "FROM communication_consents" in q and q.startswith("SELECT id, status"):
            address_key, channel = params[0], params[1]
            org = params[2] if len(params) > 2 else None
            matches = [
                dict(r) for r in self.communication_consents
                if r["address_key"] == address_key and r["channel"] == channel
                and ((org is None and r.get("organization_id") is None)
                     or (org is not None and (r.get("organization_id") is None
                                              or r.get("organization_id") == org)))
            ]
            matches.sort(key=lambda r: r.get("created_at") or "", reverse=True)
            return matches[0] if matches else None
        if "FROM marketing_entry_documents" in q and "lead_id IS NULL" in q and "MAX(version)" in q:
            entry_id = params[0]
            versions = [
                int(d["version"]) for d in self.entry_docs.values()
                if d["entry_id"] == entry_id and d.get("lead_id") is None
                and d.get("deleted_at") is None
            ]
            return {"max_version": max(versions) if versions else None}
        if "FROM marketing_entry_documents" in q and "WHERE id = $1 AND entry_id = $2" in q:
            doc = self.entry_docs.get(params[0])
            if doc and doc["entry_id"] == params[1] and doc.get("deleted_at") is None:
                return dict(doc)
            return None
        if "SELECT address FROM leads WHERE id = $1" in q:
            row = self.leads.get(params[0])
            return row if row and not row.get("deleted_at") else None
        if "SELECT full_name FROM agents WHERE id = $1" in q:
            row = self.agents.get(params[0])
            return row if row and not row.get("deleted_at") else None
        if "SELECT id, full_name, email," in q and "FROM agents WHERE id = $1" in q:
            row = self.agents.get(params[0])
            return dict(row) if row and not row.get("deleted_at") else None
        if "COALESCE(email_subscribed, 1) AS email_subscribed" in q and "FROM buyers" in q:
            target = (params[0] or "").lower()
            for b in self.buyers.values():
                if (b.get("email") or "").lower() == target and b.get("deleted_at") is None:
                    return {
                        "id": b["id"],
                        "full_name": b["full_name"],
                        "email_subscribed": b.get("email_subscribed", 1),
                    }
            return None
        if "SELECT full_name FROM buyers WHERE LOWER(email)" in q:
            target = (params[0] or "").lower()
            for b in self.buyers.values():
                if (b.get("email") or "").lower() == target and b.get("deleted_at") is None:
                    return {"full_name": b["full_name"]}
            return None
        if "SELECT full_name FROM agents WHERE LOWER(email)" in q:
            target = (params[0] or "").lower()
            for a in self.agents.values():
                if (a.get("email") or "").lower() == target and a.get("deleted_at") is None:
                    return {"full_name": a["full_name"]}
            return None
        if "SELECT e.*, l.address AS lead_address" in q and "WHERE e.id = $1" in q:
            row = self.entries.get(params[0])
            if not row or row.get("deleted_at") is not None:
                return None
            if len(params) > 1 and row.get("organization_id") not in (None, params[1]):
                return None
            return self._joined(row)
        if "SELECT * FROM marketing_entries WHERE id = $1" in q:
            row = self.entries.get(params[0])
            return dict(row) if row else None
        # process_entry_sends atomic claim (RETURNING)
        if "UPDATE marketing_sends" in q and "SET claimed_at = $2" in q and "RETURNING" in q:
            send = self.sends.get(params[0])
            if not send or send.get("status") != "queued":
                return None
            claimed_at = send.get("claimed_at")
            if claimed_at is not None and claimed_at >= params[2]:
                return None
            send["claimed_at"] = params[1]
            return dict(send)
        raise AssertionError(f"Unexpected fetchrow: {q}")

    def _joined(self, row: dict) -> dict:
        out = dict(row)
        lead = self.leads.get(row.get("lead_id") or "")
        agent = self.agents.get(row.get("agent_id") or "")
        out["lead_address"] = lead.get("address") if lead else None
        out["agent_name"] = agent.get("full_name") if agent else None
        out["agent_email"] = agent.get("email") if agent else None
        return out

    async def fetch(self, query, *params):
        q = self._normalize(query)
        # central communication eligibility reads
        if (q.startswith("SELECT id, organization_id, channel, scope, reason, source,")
                and "FROM communication_suppressions" in q):
            org = params[2] if len(params) > 2 else None
            return self._active_suppressions(params[0], params[1], org)
        if "FROM leads WHERE LOWER(owner_email) = LOWER($1)" in q:
            return []
        if "FROM agents WHERE LOWER(email) = LOWER($1)" in q:
            return [
                {
                    "id": a["id"], "organization_id": a.get("organization_id"),
                    "do_not_contact": a.get("do_not_contact", 0),
                }
                for a in self.agents.values()
                if a.get("deleted_at") is None
                and (a.get("email") or "").lower() == str(params[0]).lower()
            ]
        if "FROM buyers WHERE LOWER(email) = LOWER($1)" in q:
            return [
                {
                    "id": b["id"], "organization_id": b.get("organization_id"),
                    "do_not_contact": b.get("do_not_contact", 0),
                    "email_subscribed": b.get("email_subscribed", 1),
                }
                for b in self.buyers.values()
                if b.get("deleted_at") is None
                and (b.get("email") or "").lower() == str(params[0]).lower()
            ]
        if "owner_phone_key = $1" in q or "FROM agents WHERE phone_key = $1" in q or "FROM buyers WHERE phone_key = $1" in q:
            return []
        # marketing_entry_document_leads reads (contract coverage)
        if "FROM marketing_entry_document_leads dl" in q:
            doc_ids = {
                d["id"] for d in self.entry_docs.values()
                if d["entry_id"] == params[0] and d.get("deleted_at") is None
                and (("is_current = 1" not in q) or d.get("is_current") == 1)
            }
            rows = [
                {
                    "document_id": link["document_id"],
                    "lead_id": link["lead_id"],
                    "position": link["position"],
                    "address": (self.leads.get(link["lead_id"]) or {}).get("address"),
                }
                for link in self.entry_doc_links.values()
                if link["document_id"] in doc_ids
            ]
            rows.sort(key=lambda r: (r["document_id"], r["position"]))
            return rows
        # _resolve_contract_addresses
        if "SELECT id, address FROM leads WHERE id = ANY($1::text[])" in q:
            ids = set(params[0] or [])
            org = params[1] if len(params) > 1 else None
            return [
                {"id": lead["id"], "address": lead["address"]}
                for lead in self.leads.values()
                if lead["id"] in ids and lead.get("deleted_at") is None
                and (org is None or lead.get("organization_id") in (None, org))
            ]
        # marketing_entry_documents reads (single row / current-only / UI list)
        if "FROM marketing_entry_documents" in q:
            if "covered_lead_id" in q:
                entry_id = params[0]
                docs = [
                    d for d in self.entry_docs.values()
                    if d["entry_id"] == entry_id and d.get("deleted_at") is None
                    and d.get("is_current") == 1
                ]
                docs.sort(key=lambda d: d["created_at"])
                rows = []
                for d in docs:
                    links = [
                        link for link in self.entry_doc_links.values()
                        if link["document_id"] == d["id"]
                    ]
                    links.sort(key=lambda link: link["position"])
                    if links:
                        rows.extend(
                            {"id": d["id"], "lead_id": d["lead_id"],
                             "covered_lead_id": link["lead_id"],
                             "position": link["position"]}
                            for link in links
                        )
                    else:
                        rows.append({"id": d["id"], "lead_id": d["lead_id"],
                                     "covered_lead_id": None, "position": None})
                return rows
            if "MAX(version) AS max_version" in q and "GROUP BY contract_key" in q:
                entry_id = params[0]
                keys = set(params[1] or [])
                ceiling: dict[str, int] = {}
                for d in self.entry_docs.values():
                    if (d["entry_id"] == entry_id and d.get("deleted_at") is None
                            and d.get("contract_key") in keys):
                        key = d["contract_key"]
                        ceiling[key] = max(ceiling.get(key, 0), int(d["version"]))
                return [
                    {"contract_key": k, "max_version": v} for k, v in ceiling.items()
                ]
            if "MAX(version) AS max_version" in q and "GROUP BY lead_id" in q:
                entry_id = params[0]
                keys = set(params[1] or [])
                ceiling: dict[str, int] = {}
                for d in self.entry_docs.values():
                    if (d["entry_id"] == entry_id and d.get("deleted_at") is None
                            and d.get("lead_id") in keys):
                        lid = d["lead_id"]
                        ceiling[lid] = max(ceiling.get(lid, 0), int(d["version"]))
                return [
                    {"lead_id": k, "max_version": v} for k, v in ceiling.items()
                ]
            if "WHERE id = $1 AND entry_id = $2" in q:
                doc = self.entry_docs.get(params[0])
                if doc and doc["entry_id"] == params[1] and doc.get("deleted_at") is None:
                    return dict(doc)
                return None
            entry_id = params[0]
            docs = [
                d for d in self.entry_docs.values()
                if d["entry_id"] == entry_id and d.get("deleted_at") is None
            ]
            if "is_current = 1" in q:
                docs = [d for d in docs if d.get("is_current") == 1]
                docs.sort(key=lambda d: (d.get("lead_id") or "", d["created_at"]))
                # Address lookup (subject/attach streets) selects the joined
                # lead address instead of the storage fields.
                if "lead_address" in q:
                    return [
                        {"id": d["id"], "lead_id": d["lead_id"],
                         "lead_address": (self.leads.get(d.get("lead_id") or "") or {}).get("address")}
                        for d in docs
                    ]
                return [
                    {"id": d["id"], "lead_id": d["lead_id"],
                     "pdf_storage_key": d["pdf_storage_key"], "filename": d["filename"]}
                    for d in docs
                ]
            out = []
            for d in docs:
                row = dict(d)
                lead = self.leads.get(d.get("lead_id") or "")
                row["lead_address"] = lead.get("address") if lead else None
                out.append(row)
            out.sort(key=lambda d: (d.get("contract_key") or "", -int(d["version"])))
            return out
        # get_subscription_status -> buyer markets
        if "SELECT city, state FROM buyer_markets WHERE buyer_id = $1" in q:
            b = self.buyers.get(params[0])
            if not b:
                return []
            return [{"city": m.get("city"), "state": m["state"]} for m in b["markets"]]
        # match_buyers_for_market
        if "SELECT DISTINCT b.id, b.full_name, b.email, b.buyer_type" in q:
            state, city, org = params[0], params[1], params[2]
            unsub = set(self.unsubscribes.keys())
            result = []
            for b in self.buyers.values():
                if b.get("deleted_at") is not None or not b.get("email"):
                    continue
                if b.get("do_not_contact"):
                    continue
                if b.get("email_subscribed", 1) == 0:
                    continue
                if (b["email"] or "").lower() in unsub:
                    continue
                if org is not None and b.get("organization_id") not in (None, org):
                    continue
                matched = bool(b.get("is_nationwide")) or any(
                    m["state"] == state
                    and (city is None or m.get("city") is None or m["city"].lower() == str(city).lower())
                    for m in b["markets"]
                )
                if matched:
                    result.append(dict(b))
            return result
        # markets_to_source
        if "SELECT market_city, market_state FROM marketing_entries" in q:
            org = params[0] if params else None
            rows = []
            for e in self.entries.values():
                if e.get("deleted_at") is not None:
                    continue
                if e["kind"] != "buyer_broadcast" or e["status"] != "active":
                    continue
                if not e.get("market_state"):
                    continue
                if org is not None and e.get("organization_id") not in (None, org):
                    continue
                rows.append({"market_city": e.get("market_city"), "market_state": e["market_state"]})
            return rows
        # list_recipients last_sent
        if "SELECT buyer_id, MAX(sent_at) AS last_sent_at" in q:
            entry_id = params[0]
            latest: dict[str, str] = {}
            for s in self.sends.values():
                if s["entry_id"] == entry_id and s.get("buyer_id"):
                    prev = latest.get(s["buyer_id"])
                    if s.get("sent_at") and (prev is None or s["sent_at"] > prev):
                        latest[s["buyer_id"]] = s["sent_at"]
            return [{"buyer_id": b, "last_sent_at": t} for b, t in latest.items()]
        # _load_buyers_by_ids
        if "FROM buyers WHERE id = ANY($1::TEXT[])" in q:
            ids = set(params[0])
            org = params[1] if len(params) > 1 else None
            return [
                {
                    "id": b["id"], "full_name": b["full_name"], "email": b["email"],
                    "buyer_type": b["buyer_type"], "is_nationwide": b["is_nationwide"],
                    "do_not_contact": b["do_not_contact"],
                    "email_subscribed": b.get("email_subscribed", 1),
                    "organization_id": b["organization_id"],
                }
                for b in self.buyers.values()
                if b["id"] in ids and b.get("deleted_at") is None
                and (org is None or b.get("organization_id") in (None, org))
            ]
        # process_entry_sends queued rows
        if "SELECT id, audience, recipient_email, recipient_name, unsubscribe_token" in q and "status = 'queued'" in q:
            return [
                dict(s) for s in self.sends.values()
                if s["entry_id"] == params[0] and s["status"] == "queued"
            ]
        # list_entries page
        if "SELECT e.*, l.address AS lead_address" in q and "ORDER BY e.created_at DESC" in q:
            rows = self._entry_filters(q, params[:-2])
            rows.sort(key=lambda r: r["created_at"], reverse=True)
            per_page, offset = params[-2], params[-1]
            return [self._joined(r) for r in rows[offset:offset + per_page]]
        # list_sends page
        if "FROM marketing_sends WHERE" in q and "ORDER BY created_at DESC" in q:
            org = None
            idx = 0
            if "organization_id IS NULL OR organization_id = " in q:
                org = params[idx]; idx += 1
            entry_id = None
            if "entry_id = $" in q:
                entry_id = params[idx]; idx += 1
            rows = [
                dict(s) for s in self.sends.values()
                if (org is None or s.get("organization_id") in (None, org))
                and (entry_id is None or s["entry_id"] == entry_id)
            ]
            rows.sort(key=lambda r: r["created_at"], reverse=True)
            per_page, offset = params[-2], params[-1]
            return rows[offset:offset + per_page]
        # O-3 one-shot unsubscribe set.
        if "SELECT LOWER(email) AS email FROM email_unsubscribes WHERE LOWER(email) = ANY" in q:
            wanted = {(e or "").lower() for e in (params[0] or [])}
            return [{"email": e} for e in self.unsubscribes if e.lower() in wanted]
        raise AssertionError(f"Unexpected fetch: {q}")

    async def fetchval(self, query, *params):
        q = self._normalize(query)
        if "SELECT MAX(version) FROM marketing_entry_documents" in q:
            entry_id, lead_id = params[0], params[1]
            versions = [
                int(d["version"]) for d in self.entry_docs.values()
                if d["entry_id"] == entry_id and d.get("lead_id") == lead_id
                and d.get("deleted_at") is None
            ]
            return max(versions) if versions else None
        if "SELECT COUNT(*) FROM marketing_entries e" in q:
            return len(self._entry_filters(q, params))
        if "SELECT 1 FROM email_unsubscribes WHERE LOWER(email) = LOWER($1)" in q:
            return 1 if (params[0] or "").lower() in self.unsubscribes else None
        if "SELECT COUNT(*) FROM marketing_sends WHERE" in q:
            org = None
            idx = 0
            if "organization_id IS NULL OR organization_id = " in q:
                org = params[idx]; idx += 1
            entry_id = None
            if "entry_id = $" in q:
                entry_id = params[idx]; idx += 1
            return sum(
                1 for s in self.sends.values()
                if (org is None or s.get("organization_id") in (None, org))
                and (entry_id is None or s["entry_id"] == entry_id)
            )
        raise AssertionError(f"Unexpected fetchval: {q}")

    async def execute(self, query, *params):
        q = self._normalize(query)
        if q.startswith("INSERT INTO marketing_entry_documents"):
            self.entry_docs[params[0]] = {
                "id": params[0], "entry_id": params[1], "lead_id": params[2],
                "contract_key": params[3], "version": params[4], "is_current": 1,
                "pdf_storage_key": params[5], "filename": params[6],
                "title": params[7], "source": "generated", "created_by": params[8],
                "created_at": params[9], "updated_at": params[9],
                "contract_options_json": params[10] if len(params) > 10 else None,
                "render_terms_json": params[11] if len(params) > 11 else None,
                "purchase_price_cents": params[12] if len(params) > 12 else None,
                "custom_html": params[13] if len(params) > 13 else None,
                "deleted_at": None,
            }
            return "INSERT 0 1"
        if q.startswith("INSERT INTO marketing_entry_document_leads"):
            self.entry_doc_links[(params[0], params[1])] = {
                "document_id": params[0], "lead_id": params[1], "position": params[2],
            }
            return "INSERT 0 1"
        if q.startswith("UPDATE marketing_entry_documents SET is_current = 0"):
            now, entry_id, contract_keys = params[0], params[1], params[2]
            keys = set(contract_keys if isinstance(contract_keys, (list, tuple, set)) else [contract_keys])
            for d in self.entry_docs.values():
                if d["entry_id"] != entry_id or d.get("is_current") != 1:
                    continue
                if d.get("contract_key") in keys:
                    d["is_current"] = 0
                    d["updated_at"] = now
            return "UPDATE 1"
        if q.startswith("UPDATE marketing_entry_documents SET is_current = 1"):
            now, doc_id, entry_id = params[0], params[1], params[2]
            d = self.entry_docs.get(doc_id)
            if d and d["entry_id"] == entry_id and d.get("deleted_at") is None:
                d["is_current"] = 1
                d["updated_at"] = now
                return "UPDATE 1"
            return "UPDATE 0"
        if q.startswith("INSERT INTO marketing_entries"):
            self.entries[params[0]] = {
                "id": params[0], "organization_id": params[1], "kind": params[2],
                "title": params[3], "lead_id": params[4], "agent_id": params[5],
                "market_city": params[6], "market_state": params[7], "market_id": params[8],
                "offer_type": params[9], "params_json": params[10], "status": params[11],
                "created_by": params[12], "created_at": params[13], "updated_at": params[13],
                "document_storage_key": None, "document_filename": None, "deleted_at": None,
            }
            return "INSERT 0 1"
        if q.startswith("UPDATE marketing_entries SET document_storage_key"):
            row = self.entries.get(params[3])
            if not row or row.get("deleted_at") is not None:
                return "UPDATE 0"
            row["document_storage_key"] = params[0]
            row["document_filename"] = params[1]
            row["updated_at"] = params[2]
            return "UPDATE 1"
        if q.startswith("UPDATE marketing_entries SET deleted_at"):
            row = self.entries.get(params[1])
            if not row or row.get("deleted_at") is not None:
                return "UPDATE 0"
            if len(params) > 2 and row.get("organization_id") not in (None, params[2]):
                return "UPDATE 0"
            row["deleted_at"] = params[0]
            row["updated_at"] = params[0]
            return "UPDATE 1"
        if q.startswith("UPDATE marketing_entries SET"):
            set_part = q.split("SET", 1)[1].split("WHERE", 1)[0]
            cols = [c.strip().split("=")[0].strip() for c in set_part.split(",")]
            n = len(cols)
            entry_id = params[n]
            row = self.entries.get(entry_id)
            if not row or row.get("deleted_at") is not None:
                return "UPDATE 0"
            if "organization_id =" in q and row.get("organization_id") not in (None, params[n + 1]):
                return "UPDATE 0"
            for i, col in enumerate(cols):
                row[col] = params[i]
            return "UPDATE 1"
        if q.startswith("INSERT INTO marketing_sends"):
            self.sends[params[0]] = {
                "id": params[0], "entry_id": params[1], "organization_id": params[2],
                "audience": params[3], "buyer_id": params[4], "agent_id": params[5],
                "recipient_email": params[6], "recipient_name": params[7],
                "unsubscribe_token": params[8], "created_at": params[9],
                "status": "queued", "error": None, "sent_at": None,
                "is_test": 1 if "is_test" in q else 0,
                "document_ids": params[10] if len(params) > 10 else None,
            }
            return "INSERT 0 1"
        if q.startswith("UPDATE marketing_sends SET status = 'sent'"):
            row = self.sends.get(params[0])
            if not row:
                return "UPDATE 0"
            row["status"] = "sent"; row["sent_at"] = params[1]; row["error"] = params[2]
            return "UPDATE 1"
        if q.startswith("UPDATE marketing_sends SET status = 'failed'"):
            row = self.sends.get(params[0])
            if not row:
                return "UPDATE 0"
            row["status"] = "failed"; row["error"] = params[1]
            return "UPDATE 1"
        if q.startswith("UPDATE marketing_sends SET status = 'skipped'"):
            row = self.sends.get(params[0])
            if not row:
                return "UPDATE 0"
            row["status"] = "skipped"
            row["error"] = params[1]
            row["suppressed_at"] = params[2]
            row["suppressed_reason"] = params[3]
            return "UPDATE 1"
        if q.startswith("UPDATE communication_suppressions SET scope = $2, reason = $3, source = $4, created_by = $5, expires_at = $6"):
            row = self.communication_suppressions.get(str(params[0]))
            if row is not None:
                row["scope"] = params[1]
                row["reason"] = params[2]
                row["source"] = params[3]
                row["created_by"] = params[4]
                row["expires_at"] = params[5]
                return "UPDATE 1"
            return "UPDATE 0"
        if q.startswith("UPDATE communication_suppressions SET revoked_at = $1, revoked_by = $2, revoked_by_operator_id = $4, revocation_reason = $5 WHERE id = $3"):
            row = self.communication_suppressions.get(str(params[2]))
            if row is not None and not row.get("revoked_at"):
                row["revoked_at"] = params[0]
                row["revoked_by"] = params[1]
                row["revoked_by_operator_id"] = params[3]
                row["revocation_reason"] = params[4]
                return "UPDATE 1"
            return "UPDATE 0"
        if q.startswith("UPDATE communication_suppressions SET scope = 'all'"):
            row = self.communication_suppressions.get(params[0])
            if row and row.get("scope") != "all":
                row["scope"] = "all"
                if len(params) >= 4:
                    row["reason"] = params[1]
                    row["source"] = params[2]
                    row["created_by"] = params[3]
                return "UPDATE 1"
            return "UPDATE 0"
        if q.startswith("INSERT INTO communication_suppressions"):
            row = {
                "id": params[0], "organization_id": params[1],
                "organization_scope": params[2], "channel": params[3],
                "scope": params[4], "address_key": params[5],
                "reason": params[6], "source": params[7],
                "source_entity_type": params[8], "source_entity_id": params[9],
                "created_by": params[10], "created_at": params[11],
                "expires_at": params[12], "revoked_at": None, "revoked_by": None,
            }
            if not any(
                r["channel"] == row["channel"]
                and r["address_key"] == row["address_key"]
                and r.get("organization_scope", "") == row["organization_scope"]
                and not r.get("revoked_at")
                for r in self.communication_suppressions.values()
            ):
                self.communication_suppressions[row["id"]] = row
            return "INSERT 0 1"
        if q.startswith("INSERT INTO communication_consents"):
            self.communication_consents.append({
                "id": params[0], "organization_id": params[1],
                "channel": params[2], "address_key": params[3],
                "status": params[4], "source": params[5], "evidence": params[6],
                "entity_type": params[7], "entity_id": params[8],
                "granted_at": params[9], "revoked_at": params[10],
                "created_by": params[11], "created_at": params[12],
            })
            return "INSERT 0 1"
        if q.startswith("UPDATE communication_suppressions SET revoked_at = $1, revoked_by = $2 WHERE address_key = $3"):
            rev_now, revoked_by, address_key = params[0], params[1], params[2]
            rest = list(params[3:])
            org_value = None
            if "organization_id = $" in q:
                org_value = rest[-1]
                channels = rest[:-1]
            else:
                channels = rest
            updated = 0
            for row in self.communication_suppressions.values():
                if row["address_key"] != address_key or row.get("revoked_at"):
                    continue
                if row["channel"] not in channels:
                    continue
                row_org = row.get("organization_id")
                if org_value is None:
                    if row_org is not None:
                        continue
                elif row_org is not None and row_org != org_value:
                    continue
                row["revoked_at"] = rev_now
                row["revoked_by"] = revoked_by
                updated += 1
            return f"UPDATE {updated}"
        if q.startswith("UPDATE communication_suppressions SET revoked_at = $1, revoked_by = $2 WHERE id = $3"):
            row = self.communication_suppressions.get(params[2])
            if row and not row.get("revoked_at"):
                row["revoked_at"] = params[0]
                row["revoked_by"] = params[1]
                return "UPDATE 1"
            return "UPDATE 0"
        if q.startswith("INSERT INTO email_unsubscribes"):
            key = (params[1] or "").lower()
            if key not in self.unsubscribes:
                self.unsubscribes[key] = {"id": params[0], "email": key, "reason": params[2], "created_at": params[3]}
            return "INSERT 0 1"
        if q.startswith("UPDATE buyers SET email_subscribed = 0"):
            for b in self.buyers.values():
                if (b.get("email") or "").lower() == (params[1] or "").lower():
                    b["email_subscribed"] = 0
            return "UPDATE 1"
        if q.startswith("UPDATE buyers SET email_subscribed = 1"):
            for b in self.buyers.values():
                if (b.get("email") or "").lower() == (params[1] or "").lower():
                    b["email_subscribed"] = 1
            return "UPDATE 1"
        if q.startswith("DELETE FROM email_unsubscribes"):
            self.unsubscribes.pop((params[0] or "").lower(), None)
            return "DELETE 1"
        raise AssertionError(f"Unexpected execute: {q}")

    async def executemany(self, query, args_list):
        for args in args_list:
            await self.execute(query, *args)
        return None


def _request(db):
    return SimpleNamespace(
        app=SimpleNamespace(state=SimpleNamespace(db=db)),
        url=SimpleNamespace(path="/api/marketing"),
        client=SimpleNamespace(host="127.0.0.1"),
        headers={},
    )


ADMIN = {"sub": "admin", "role": "admin", "organization_id": "org-1"}


def _run(coro):
    return asyncio.run(coro)


# ─────────────────────────────────────────────────────────────────────────────
# 1. Unsubscribe tokens
# ─────────────────────────────────────────────────────────────────────────────

def test_unsubscribe_token_roundtrip_and_tamper():
    token = build_unsubscribe_token("buyer@example.com")
    assert verify_unsubscribe_token("buyer@example.com", token) is True
    assert verify_unsubscribe_token("BUYER@example.com", token) is True  # case-insensitive
    assert verify_unsubscribe_token("other@example.com", token) is False
    assert verify_unsubscribe_token("buyer@example.com", token + "x") is False


# ─────────────────────────────────────────────────────────────────────────────
# 2-5. Entry CRUD
# ─────────────────────────────────────────────────────────────────────────────

def test_create_entry_derives_title_and_requires_agent():
    db = FakeDB()
    db.add_lead("lead-1", address="55 Oak Ave, Dallas, TX 75201")
    svc = MarketingService(db)

    entry = _run(svc.create_entry("buyer_broadcast", organization_id="org-1",
                                  created_by="admin", lead_id="lead-1",
                                  market_city="Dallas", market_state="TX"))
    assert entry["title"] == "55 Oak Ave, Dallas, TX 75201"
    assert entry["has_document"] is False

    with pytest.raises(MarketingValidationError):
        _run(svc.create_entry("agent_offer", organization_id="org-1"))

    db.add_agent("agent-1", full_name="Sally Seller")
    agent_entry = _run(svc.create_entry("agent_offer", organization_id="org-1",
                                        agent_id="agent-1", offer_type="Cash"))
    assert agent_entry["title"] == "Offer — Sally Seller"


def test_get_entry_joins_lead_and_agent():
    db = FakeDB()
    db.add_lead("lead-1", address="9 Elm St, Austin, TX 73301")
    db.add_agent("agent-1", full_name="Agent Ann", email="ann@ex.com")
    svc = MarketingService(db)
    entry = _run(svc.create_entry("buyer_broadcast", organization_id="org-1", lead_id="lead-1"))
    fetched = _run(svc.get_entry(entry["id"], organization_id="org-1"))
    assert fetched["lead_address"] == "9 Elm St, Austin, TX 73301"
    assert _run(svc.get_entry(entry["id"], organization_id="other-org")) is None


def test_list_entries_filters_and_coverage():
    db = FakeDB()
    db.add_buyer("b1", markets=[{"city": "Dallas", "state": "TX"}])
    db.add_buyer("b2", is_nationwide=1)
    db.add_buyer("b3", markets=[{"city": "Austin", "state": "TX"}])
    svc = MarketingService(db)
    _run(svc.create_entry("buyer_broadcast", organization_id="org-1", title="Dallas Deal",
                          market_city="Dallas", market_state="TX"))
    _run(svc.create_entry("agent_offer", organization_id="org-1", agent_id="a1", title="Offer X"))

    items, total = _run(svc.list_entries(organization_id="org-1", kind="buyer_broadcast"))
    assert total == 1
    # Dallas + nationwide both cover the Dallas market.
    assert items[0]["buyer_count"] == 2

    items, total = _run(svc.list_entries(organization_id="org-1", search="Offer X"))
    assert total == 1 and items[0]["title"] == "Offer X"


def test_update_and_soft_delete():
    db = FakeDB()
    svc = MarketingService(db)
    entry = _run(svc.create_entry("buyer_broadcast", organization_id="org-1", title="A",
                                  market_city="Dallas", market_state="TX"))
    updated = _run(svc.update_entry(entry["id"], {"status": "paused", "title": "B"},
                                    organization_id="org-1"))
    assert updated["status"] == "paused" and updated["title"] == "B"
    assert _run(svc.soft_delete_entry(entry["id"], organization_id="org-1")) is True
    assert _run(svc.get_entry(entry["id"], organization_id="org-1")) is None


# ─────────────────────────────────────────────────────────────────────────────
# 6. Document upload / download
# ─────────────────────────────────────────────────────────────────────────────

def test_store_document_validates_and_roundtrips():
    db = FakeDB()
    svc = MarketingService(db)
    entry = _run(svc.create_entry("buyer_broadcast", organization_id="org-1", title="A"))

    with pytest.raises(MarketingValidationError):
        _run(svc.store_document(entry["id"], "x.pdf", "application/pdf", b"not a pdf", "org-1"))
    with pytest.raises(MarketingValidationError):
        _run(svc.store_document(entry["id"], "x.pdf", "application/pdf", b"", "org-1"))

    stored = _run(svc.store_document(entry["id"], "flier.pdf", "application/pdf",
                                     b"%PDF-1.4 hello", "org-1"))
    assert stored["has_document"] is True and stored["document_filename"] == "flier.pdf"
    data, filename = _run(svc.get_entry_document(entry["id"], organization_id="org-1"))
    assert data == b"%PDF-1.4 hello" and filename == "flier.pdf"


# ─────────────────────────────────────────────────────────────────────────────
# 7-8. Market matching + aggregation
# ─────────────────────────────────────────────────────────────────────────────

def test_match_buyers_for_market_rules():
    db = FakeDB()
    db.add_buyer("city", email="city@x.com", markets=[{"city": "Dallas", "state": "TX"}])
    db.add_buyer("statewide", email="sw@x.com", markets=[{"city": None, "state": "TX"}])
    db.add_buyer("nationwide", email="nat@x.com", is_nationwide=1)
    db.add_buyer("other", email="other@x.com", markets=[{"city": "Miami", "state": "FL"}])
    db.add_buyer("noemail", email=None, markets=[{"city": "Dallas", "state": "TX"}])
    db.add_buyer("dnc", email="dnc@x.com", markets=[{"city": "Dallas", "state": "TX"}], do_not_contact=1)
    db.add_buyer("unsub", email="unsub@x.com", markets=[{"city": "Dallas", "state": "TX"}])
    db.unsubscribes["unsub@x.com"] = {"email": "unsub@x.com"}

    svc = MarketingService(db)
    ids = {b["id"] for b in _run(svc.match_buyers_for_market("Dallas", "TX", organization_id="org-1"))}
    assert ids == {"city", "statewide", "nationwide"}
    # Whole-state query matches city+statewide+nationwide.
    ids_all = {b["id"] for b in _run(svc.match_buyers_for_market(None, "TX", organization_id="org-1"))}
    assert ids_all == {"city", "statewide", "nationwide"}
    assert _run(svc.match_buyers_for_market("Dallas", None)) == []


def test_markets_to_source_aggregates():
    db = FakeDB()
    db.add_buyer("b1", markets=[{"city": "Dallas", "state": "TX"}])
    db.add_buyer("b2", is_nationwide=1)
    svc = MarketingService(db)
    _run(svc.create_entry("buyer_broadcast", organization_id="org-1", market_city="Dallas", market_state="TX"))
    _run(svc.create_entry("buyer_broadcast", organization_id="org-1", market_city="Dallas", market_state="TX"))
    _run(svc.create_entry("buyer_broadcast", organization_id="org-1", market_city="Austin", market_state="TX",
                          status="paused"))
    _run(svc.create_entry("agent_offer", organization_id="org-1", agent_id="a1", market_city="Dallas",
                          market_state="TX"))

    items = _run(svc.markets_to_source(organization_id="org-1"))
    assert len(items) == 1
    assert items[0]["market_state"] == "TX" and items[0]["entry_count"] == 2
    assert items[0]["buyer_count"] == 2  # city + nationwide


# ─────────────────────────────────────────────────────────────────────────────
# 9-11. Recipients, send queue, dispatch
# ─────────────────────────────────────────────────────────────────────────────

def test_list_recipients_annotates_last_sent():
    db = FakeDB()
    db.add_buyer("b1", markets=[{"city": "Dallas", "state": "TX"}])
    svc = MarketingService(db)
    entry = _run(svc.create_entry("buyer_broadcast", organization_id="org-1",
                                  market_city="Dallas", market_state="TX"))
    db.sends["s1"] = {"id": "s1", "entry_id": entry["id"], "buyer_id": "b1",
                      "sent_at": "2026-01-01T00:00:00Z", "status": "sent"}
    recipients = _run(svc.list_recipients(entry["id"], organization_id="org-1"))
    assert recipients[0]["last_sent_at"] == "2026-01-01T00:00:00Z"


def test_queue_send_buyer_bulk_requires_pdf_and_agent_flow():
    db = FakeDB()
    db.add_buyer("b1", email="b1@x.com", markets=[{"city": "Dallas", "state": "TX"}])
    db.add_buyer("b2", email="b2@x.com", is_nationwide=1)
    db.add_agent("a1", full_name="Ann", email="ann@x.com")
    svc = MarketingService(db)

    entry = _run(svc.create_entry("buyer_broadcast", organization_id="org-1",
                                  market_city="Dallas", market_state="TX"))

    # No PDF yet -> validation error.
    with pytest.raises(MarketingValidationError):
        _run(svc.queue_send(entry["id"], "buyer"))

    _run(svc.store_document(entry["id"], "f.pdf", "application/pdf", b"%PDF x", "org-1"))

    bg = BackgroundTasks()
    result = _run(svc.queue_send(entry["id"], "buyer", organization_id="org-1", background_tasks=bg))
    assert result["queued_count"] == 2 and result["skipped_count"] == 0
    assert len(bg.tasks) == 1

    # Wrong audience for the entry kind.
    with pytest.raises(MarketingValidationError):
        _run(svc.queue_send(entry["id"], "agent", organization_id="org-1"))

    # Explicit selection with skips (unknown id).
    result2 = _run(svc.queue_send(entry["id"], "buyer", buyer_ids=["b1", "missing"],
                                  organization_id="org-1"))
    assert result2["queued_count"] == 1
    assert result2["skipped"] == [{"email": "missing", "reason": "not_found"}]

    # Agent offer flow.
    offer = _run(svc.create_entry("agent_offer", organization_id="org-1", agent_id="a1"))
    _run(svc.store_document(offer["id"], "offer.pdf", "application/pdf", b"%PDF y", "org-1"))
    res3 = _run(svc.queue_send(offer["id"], "agent", organization_id="org-1"))
    assert res3["queued_count"] == 1


def test_queue_send_skips_dnc_and_unsubscribed():
    db = FakeDB()
    db.add_buyer("ok", email="ok@x.com", markets=[{"city": "Dallas", "state": "TX"}])
    db.add_buyer("dnc", email="dnc@x.com", markets=[{"city": "Dallas", "state": "TX"}], do_not_contact=1)
    db.add_buyer("unsub", email="unsub@x.com", markets=[{"city": "Dallas", "state": "TX"}])
    db.unsubscribes["unsub@x.com"] = {"email": "unsub@x.com"}
    svc = MarketingService(db)
    entry = _run(svc.create_entry("buyer_broadcast", organization_id="org-1",
                                  market_city="Dallas", market_state="TX"))
    _run(svc.store_document(entry["id"], "f.pdf", "application/pdf", b"%PDF x", "org-1"))

    result = _run(svc.queue_send(entry["id"], "buyer", buyer_ids=["ok", "dnc", "unsub"],
                                 organization_id="org-1"))
    assert result["queued_count"] == 1
    reasons = {s["reason"] for s in result["skipped"]}
    assert reasons == {"do_not_contact", "unsubscribed"}


def test_process_entry_sends_marks_sent():
    db = FakeDB()
    db.add_buyer("b1", email="b1@x.com", markets=[{"city": "Dallas", "state": "TX"}])
    svc = MarketingService(db)
    entry = _run(svc.create_entry("buyer_broadcast", organization_id="org-1",
                                  market_city="Dallas", market_state="TX"))
    _run(svc.store_document(entry["id"], "f.pdf", "application/pdf", b"%PDF x", "org-1"))
    _run(svc.queue_send(entry["id"], "buyer", organization_id="org-1"))

    result = _run(svc.process_entry_sends(entry["id"]))
    assert result == {"sent": 1, "failed": 0, "suppressed": 0}
    row = next(iter(db.sends.values()))
    assert row["status"] == "sent" and row["error"] == "mock"


def test_process_entry_sends_claims_atomically(monkeypatch):
    """Two dispatches of the same entry must email each queued row exactly once."""
    from resend.service import ResendService

    db = FakeDB()
    db.add_buyer("b1", email="b1@x.com", markets=[{"city": "Dallas", "state": "TX"}])
    db.add_buyer("b2", email="b2@x.com", markets=[{"city": "Dallas", "state": "TX"}])
    svc = MarketingService(db)
    entry = _run(svc.create_entry("buyer_broadcast", organization_id="org-1",
                                  market_city="Dallas", market_state="TX"))
    _run(svc.store_document(entry["id"], "f.pdf", "application/pdf", b"%PDF x", "org-1"))
    _run(svc.queue_send(entry["id"], "buyer", organization_id="org-1"))

    sent: list[str] = []

    async def fake_send_html(self, **kwargs):
        sent.append(kwargs["to_email"])
        return {"mock": True}

    monkeypatch.setattr(ResendService, "send_html", fake_send_html)

    first = _run(svc.process_entry_sends(entry["id"]))
    # Second dispatch: every row is already claimed/sent -> nothing to send.
    second = _run(svc.process_entry_sends(entry["id"]))

    assert first == {"sent": 2, "failed": 0, "suppressed": 0}
    assert second == {"sent": 0, "failed": 0, "suppressed": 0}
    assert sorted(sent) == ["b1@x.com", "b2@x.com"]


def test_process_entry_sends_reclaims_stale_claim(monkeypatch):
    """A crashed claim older than the stale window is re-claimable; a fresh one is not."""
    from resend.service import ResendService

    db = FakeDB()
    svc = MarketingService(db)
    entry = _run(svc.create_entry("buyer_broadcast", organization_id="org-1",
                                  market_city="Dallas", market_state="TX"))
    _run(svc.store_document(entry["id"], "f.pdf", "application/pdf", b"%PDF x", "org-1"))

    base = {
        "entry_id": entry["id"], "organization_id": "org-1", "audience": "buyer",
        "recipient_name": "B", "unsubscribe_token": "t",
        "created_at": "2026-01-01T00:00:00Z", "status": "queued",
        "error": None, "sent_at": None,
    }
    db.sends["stale"] = {**base, "id": "stale", "recipient_email": "stale@x.com",
                         "claimed_at": "2000-01-01T00:00:00+00:00"}
    db.sends["fresh"] = {**base, "id": "fresh", "recipient_email": "fresh@x.com",
                         "claimed_at": "2999-01-01T00:00:00+00:00"}

    sent: list[str] = []

    async def fake_send_html(self, **kwargs):
        sent.append(kwargs["to_email"])
        return {"mock": True}

    monkeypatch.setattr(ResendService, "send_html", fake_send_html)

    result = _run(svc.process_entry_sends(entry["id"]))
    # Only the stale claim is reclaimed and dispatched.
    assert result == {"sent": 1, "failed": 0, "suppressed": 0}
    assert sent == ["stale@x.com"]
    assert db.sends["fresh"]["status"] == "queued"


def test_agent_offer_send_marks_covered_leads_draft_sent(monkeypatch):
    """A dispatched agent offer advances each covered listing to 'Draft Sent'."""
    from leads.service import LeadService

    db = FakeDB()
    db.add_agent("a1", full_name="Ann", email="ann@x.com")
    db.add_lead("l1", address="1 A St, Dallas, TX 75201")
    db.add_lead("l2", address="2 B St, Dallas, TX 75201")
    svc = MarketingService(db)
    entry = _run(svc.create_entry("agent_offer", organization_id="org-1",
                                  agent_id="a1", created_by="admin"))
    _stub_render(monkeypatch)
    _run(svc.generate_entry_documents(
        entry["id"],
        [{"lead_id": "l1", "purchase_price": 100000},
         {"lead_id": "l2", "purchase_price": 200000}],
        terms={}, organization_id="org-1", created_by="admin",
    ))
    _run(svc.queue_send(entry["id"], "agent", organization_id="org-1"))

    calls: list[tuple] = []

    async def fake_mark(self, lead_id, operator_id=None, organization_id=None):
        calls.append((lead_id, operator_id, organization_id))
        return {"id": lead_id, "kanban_stage": "Draft Sent", "draft_sent_at": "now"}

    monkeypatch.setattr(LeadService, "mark_draft_sent", fake_mark)

    result = _run(svc.process_entry_sends(entry["id"]))
    assert result == {"sent": 1, "failed": 0, "suppressed": 0}
    # Both covered listings are marked, with the entry's creator + org threaded.
    assert {c[0] for c in calls} == {"l1", "l2"}
    assert all(c[1] == "admin" for c in calls)
    assert all(c[2] == "org-1" for c in calls)


def test_agent_offer_send_attaches_only_selected_current_contracts(monkeypatch):
    """A subset send attaches only the chosen current versions and advances only their leads."""
    import json as _json
    from core.storage import get_storage
    from leads.service import LeadService
    from resend.service import ResendService

    db = FakeDB()
    db.add_agent("a1", full_name="Ann", email="ann@x.com")
    db.add_lead("l1", address="1 A St, Dallas, TX 75201")
    db.add_lead("l2", address="2 B St, Dallas, TX 75201")
    db.add_lead("l3", address="3 C St, Dallas, TX 75201")
    svc = MarketingService(db)
    entry = _run(svc.create_entry("agent_offer", organization_id="org-1",
                                  agent_id="a1", created_by="admin"))
    _run(svc.store_document(entry["id"], "legacy.pdf", "application/pdf", b"%PDF legacy", "org-1"))
    storage = get_storage()
    for doc_id, lead_id, key, filename in (
        ("d1", "l1", "k1", "one.pdf"),
        ("d2", "l2", "k2", "two.pdf"),
        ("d3", "l3", "k3", "three.pdf"),
    ):
        _run(storage.put_object(key, f"%PDF-{doc_id}".encode()))
        _add_entry_doc(db, doc_id, entry["id"], lead_id=lead_id, key=key, filename=filename)

    _run(svc.queue_send(
        entry["id"], "agent", organization_id="org-1", document_ids=["d2"],
    ))
    send = next(iter(db.sends.values()))
    assert _json.loads(send["document_ids"]) == ["d2"]

    sent: list[dict] = []

    async def fake_send_html(self, **kwargs):
        sent.append(kwargs)
        return {"mock": True}

    marked: list[str] = []

    async def fake_mark(self, lead_id, operator_id=None, organization_id=None):
        marked.append(lead_id)
        return None

    monkeypatch.setattr(ResendService, "send_html", fake_send_html)
    monkeypatch.setattr(LeadService, "mark_draft_sent", fake_mark)

    result = _run(svc.process_entry_sends(entry["id"]))
    assert result == {"sent": 1, "failed": 0, "suppressed": 0}
    assert [a["filename"] for a in sent[0]["attachments"]] == ["two.pdf"]
    assert sent[0]["subject"] == "Offer: 2 B St"
    # Only the selected contract's property advances to Draft Sent.
    assert marked == ["l2"]


def test_agent_offer_send_rejects_empty_or_non_current_selection():
    db = FakeDB()
    db.add_agent("a1", full_name="Ann", email="ann@x.com")
    db.add_lead("l1", address="1 A St, Dallas, TX 75201")
    svc = MarketingService(db)
    entry = _run(svc.create_entry("agent_offer", organization_id="org-1", agent_id="a1"))
    _run(svc.store_document(entry["id"], "legacy.pdf", "application/pdf", b"%PDF legacy", "org-1"))
    _add_entry_doc(db, "cur", entry["id"], lead_id="l1", version=2, is_current=1)
    _add_entry_doc(db, "old", entry["id"], lead_id="l1", version=1, is_current=0)

    with pytest.raises(MarketingValidationError):
        _run(svc.queue_send(entry["id"], "agent", organization_id="org-1", document_ids=[]))
    with pytest.raises(MarketingValidationError):
        _run(svc.queue_send(
            entry["id"], "agent", organization_id="org-1", document_ids=["old"],
        ))
    with pytest.raises(MarketingValidationError):
        _run(svc.queue_send(
            entry["id"], "agent", organization_id="org-1", document_ids=["missing"],
        ))


def test_buyer_broadcast_send_does_not_mark_draft_sent(monkeypatch):
    """Buyer broadcasts are not drafts-to-agents; no lead is advanced."""
    from leads.service import LeadService

    db = FakeDB()
    db.add_buyer("b1", email="b1@x.com", markets=[{"city": "Dallas", "state": "TX"}])
    svc = MarketingService(db)
    entry = _run(svc.create_entry("buyer_broadcast", organization_id="org-1",
                                  market_city="Dallas", market_state="TX"))
    _run(svc.store_document(entry["id"], "f.pdf", "application/pdf", b"%PDF x", "org-1"))
    _run(svc.queue_send(entry["id"], "buyer", organization_id="org-1"))

    calls: list[tuple] = []

    async def fake_mark(self, lead_id, operator_id=None, organization_id=None):
        calls.append((lead_id, operator_id, organization_id))
        return None

    monkeypatch.setattr(LeadService, "mark_draft_sent", fake_mark)

    result = _run(svc.process_entry_sends(entry["id"]))
    assert result == {"sent": 1, "failed": 0, "suppressed": 0}
    assert calls == []


def test_record_unsubscribe_idempotent():
    db = FakeDB()
    svc = MarketingService(db)
    assert _run(svc.record_unsubscribe("X@Example.com")) is True
    assert _run(svc.record_unsubscribe("x@example.com")) is True
    assert list(db.unsubscribes.keys()) == ["x@example.com"]


def test_list_sends_pagination():
    db = FakeDB()
    svc = MarketingService(db)
    entry = _run(svc.create_entry("buyer_broadcast", organization_id="org-1", title="A"))
    for i in range(3):
        db.sends[f"s{i}"] = {"id": f"s{i}", "entry_id": entry["id"], "organization_id": "org-1",
                             "audience": "buyer", "recipient_email": f"b{i}@x.com",
                             "recipient_name": None, "status": "sent", "error": None,
                             "created_at": f"2026-01-0{i+1}T00:00:00Z", "sent_at": None}
    items, total = _run(svc.list_sends(organization_id="org-1", entry_id=entry["id"], page=1, per_page=2))
    assert total == 3 and len(items) == 2


# ─────────────────────────────────────────────────────────────────────────────
# 13. Schemas
# ─────────────────────────────────────────────────────────────────────────────

def test_schema_normalization_and_caps():
    req = MarketingEntryCreateRequest(kind="buyer_broadcast", market_state="tx",
                                      market_city="  Dallas  ", lead_id="  ")
    assert req.market_state == "TX"
    assert req.market_city == "Dallas"
    assert req.lead_id is None

    assert MarketingEntryCreateRequest(kind="buyer_broadcast", market_state="X").market_state is None

    with pytest.raises(ValidationError):
        MarketingEntryCreateRequest(kind="buyer_broadcast",
                                    params={"blob": "x" * 25000})

    upd = MarketingEntryUpdateRequest()
    assert upd.model_dump(exclude_unset=True) == {}


# ─────────────────────────────────────────────────────────────────────────────
# 14-16. Router handlers (direct calls; rate-limit deps are bypassed)
# ─────────────────────────────────────────────────────────────────────────────

def test_router_create_get_delete():
    db = FakeDB()
    db.add_lead("lead-1", address="1 Main St, Dallas, TX 75201")
    req = _request(db)

    created = _run(router_create_entry(
        req,
        MarketingEntryCreateRequest(kind="buyer_broadcast", lead_id="lead-1",
                                    market_city="Dallas", market_state="TX"),
        ADMIN,
    ))
    assert created.kind == "buyer_broadcast" and created.lead_address == "1 Main St, Dallas, TX 75201"

    with pytest.raises(HTTPException) as exc:
        _run(router_create_entry(req, MarketingEntryCreateRequest(kind="agent_offer"), ADMIN))
    assert exc.value.status_code == 422
    assert exc.value.detail["type"].endswith("/validation")

    fetched = _run(router_get_entry(req, created.id, ADMIN))
    assert fetched.id == created.id

    with pytest.raises(HTTPException) as exc2:
        _run(router_get_entry(req, "nope", ADMIN))
    assert exc2.value.status_code == 404
    assert exc2.value.detail["type"].endswith("/not-found")

    listing = _run(router_list_entries(req, ADMIN, None, None, None, 1, 50))
    assert listing.total == 1

    resp = _run(router_delete_entry(req, created.id, ADMIN))
    assert resp.status_code == 204


def test_router_markets_and_recipients_and_send():
    db = FakeDB()
    db.add_buyer("b1", email="b1@x.com", markets=[{"city": "Dallas", "state": "TX"}])
    req = _request(db)
    entry = _run(MarketingService(db).create_entry(
        "buyer_broadcast", organization_id="org-1", market_city="Dallas", market_state="TX"))
    _run(MarketingService(db).store_document(entry["id"], "f.pdf", "application/pdf", b"%PDF x", "org-1"))

    markets = _run(router_markets_to_source(req, ADMIN))
    assert markets.items[0].buyer_count == 1

    recipients = _run(router_list_recipients(req, entry["id"], ADMIN))
    assert recipients.total == 1

    bg = BackgroundTasks()
    result = _run(router_send_entry(
        req, entry["id"],
        MarketingSendRequest(audience="buyer"),
        bg, ADMIN,
    ))
    assert result.queued_count == 1 and result.audience == "buyer"

    with pytest.raises(HTTPException) as exc:
        _run(router_send_entry(req, "missing", MarketingSendRequest(audience="buyer"), bg, ADMIN))
    assert exc.value.status_code == 404

    sends = _run(router_list_sends(req, ADMIN, entry["id"], 1, 50))
    assert sends.total == 1


def test_router_upload_and_download():
    db = FakeDB()
    req = _request(db)
    entry = _run(MarketingService(db).create_entry("buyer_broadcast", organization_id="org-1", title="A"))

    class _Upload:
        filename = "flier.pdf"
        content_type = "application/pdf"

        async def read(self):
            return b"%PDF-1.4 body"

    updated = _run(router_upload_document(req, entry["id"], _Upload(), ADMIN))
    assert updated.has_document is True

    resp = _run(router_download_document(req, entry["id"], ADMIN))
    assert resp.media_type == "application/pdf"

    with pytest.raises(HTTPException) as exc:
        _run(router_download_document(req, "missing", ADMIN))
    assert exc.value.status_code == 404


def test_router_unsubscribe_endpoints():
    db = FakeDB()
    req = _request(db)
    token = build_unsubscribe_token("buyer@example.com")

    bad = _run(unsubscribe_get(req, "buyer@example.com", "bad"))
    assert bad.status_code == 400

    # GET is READ-ONLY: a mailbox link scanner prefetching the one-click URL
    # must not change subscription state.
    ok = _run(unsubscribe_get(req, "buyer@example.com", token))
    assert ok.status_code == 200
    assert "buyer@example.com" not in db.unsubscribes
    assert ok.headers["cache-control"] == "no-store"
    assert "unsubscribe" in ok.body.decode().lower()

    with pytest.raises(HTTPException) as exc:
        _run(unsubscribe_post(req, "x@example.com", "bad"))
    assert exc.value.status_code == 400

    good = _run(unsubscribe_post(req, "x@example.com", build_unsubscribe_token("x@example.com")))
    assert good.status == "unsubscribed"
    # The POST one-click endpoint is the sole mutating path.
    assert "x@example.com" in db.unsubscribes


# ─────────────────────────────────────────────────────────────────────────────
# 17. Buyer email-subscription state (unsubscribe / resubscribe)
# ─────────────────────────────────────────────────────────────────────────────

def test_match_excludes_email_unsubscribed_buyer():
    db = FakeDB()
    db.add_buyer("ok", email="ok@x.com", markets=[{"city": "Dallas", "state": "TX"}])
    db.add_buyer("off", email="off@x.com", markets=[{"city": "Dallas", "state": "TX"}],
                 email_subscribed=0)
    svc = MarketingService(db)
    ids = {b["id"] for b in _run(svc.match_buyers_for_market("Dallas", "TX"))}
    assert ids == {"ok"}


def test_queue_send_skips_email_unsubscribed_buyer():
    db = FakeDB()
    db.add_buyer("off", email="off@x.com", markets=[{"city": "Dallas", "state": "TX"}],
                 email_subscribed=0)
    svc = MarketingService(db)
    entry = _run(svc.create_entry("buyer_broadcast", organization_id="org-1",
                                  market_city="Dallas", market_state="TX"))
    _run(svc.store_document(entry["id"], "f.pdf", "application/pdf", b"%PDF x", "org-1"))
    result = _run(svc.queue_send(entry["id"], "buyer", buyer_ids=["off"], organization_id="org-1"))
    assert result["queued_count"] == 0
    assert result["skipped"] == [{"email": "off@x.com", "reason": "unsubscribed"}]


def test_unsubscribe_and_resubscribe_update_buyer():
    db = FakeDB()
    db.add_buyer("b1", email="b1@x.com", markets=[{"city": "Nashville", "state": "TN"}],
                 full_name="Bob Buyer")
    svc = MarketingService(db)

    _run(svc.record_unsubscribe("B1@x.com", reason="one-click"))
    assert db.buyers["b1"]["email_subscribed"] == 0
    status = _run(svc.get_subscription_status("b1@x.com"))
    assert status["status"] == "unsubscribed"
    assert status["is_buyer"] is True
    assert status["name"] == "Bob Buyer"
    assert status["markets"] == [{"city": "Nashville", "state": "TN"}]

    _run(svc.record_resubscribe("b1@x.com"))
    assert db.buyers["b1"]["email_subscribed"] == 1
    assert "b1@x.com" not in db.unsubscribes
    assert _run(svc.get_subscription_status("b1@x.com"))["status"] == "subscribed"


def test_get_subscription_status_for_non_buyer():
    db = FakeDB()
    svc = MarketingService(db)
    assert _run(svc.get_subscription_status("nobody@x.com"))["is_buyer"] is False
    _run(svc.record_unsubscribe("nobody@x.com"))
    assert _run(svc.get_subscription_status("nobody@x.com"))["status"] == "unsubscribed"


def test_router_subscription_status_and_resubscribe():
    db = FakeDB()
    db.add_buyer("b1", email="b1@x.com", markets=[{"city": "Nashville", "state": "TN"}],
                 full_name="Bob Buyer")
    req = _request(db)
    token = build_unsubscribe_token("b1@x.com")

    status = _run(router_get_subscription(req, "b1@x.com", token))
    assert status.status == "subscribed" and status.name == "Bob Buyer"
    assert status.markets[0].city == "Nashville"

    with pytest.raises(HTTPException) as exc:
        _run(router_get_subscription(req, "b1@x.com", "bad"))
    assert exc.value.status_code == 400

    after_unsub = _run(unsubscribe_post(req, "b1@x.com", token))
    assert after_unsub.status == "unsubscribed"
    assert db.buyers["b1"]["email_subscribed"] == 0

    after_resub = _run(router_resubscribe_post(req, "b1@x.com", token))
    assert after_resub.status == "subscribed"
    assert db.buyers["b1"]["email_subscribed"] == 1

    with pytest.raises(HTTPException) as exc2:
        _run(router_resubscribe_post(req, "b1@x.com", "bad"))
    assert exc2.value.status_code == 400


# ─────────────────────────────────────────────────────────────────────────────
# 18. Test-safety mode + single-recipient Send test
# ─────────────────────────────────────────────────────────────────────────────

def test_queue_send_blocked_in_test_mode(monkeypatch):
    db = FakeDB()
    db.add_buyer("b1", email="b1@x.com", markets=[{"city": "Dallas", "state": "TX"}])
    svc = MarketingService(db)
    entry = _run(svc.create_entry("buyer_broadcast", organization_id="org-1",
                                  market_city="Dallas", market_state="TX"))
    _run(svc.store_document(entry["id"], "f.pdf", "application/pdf", b"%PDF x", "org-1"))

    monkeypatch.setenv("MARKETING_TEST_MODE", "1")
    with pytest.raises(MarketingValidationError):
        _run(svc.queue_send(entry["id"], "buyer", organization_id="org-1"))
    assert db.sends == {}  # nothing queued for real recipients


def test_queue_test_send_single_recipient(monkeypatch):
    db = FakeDB()
    db.add_buyer("b1", full_name="Bob Buyer", email="testbuyer@example.com",
                 markets=[{"city": "Dallas", "state": "TX"}])
    db.add_agent("a1", full_name="Agent Ann", email="testagent@example.com")
    svc = MarketingService(db)
    entry = _run(svc.create_entry("buyer_broadcast", organization_id="org-1",
                                  market_city="Dallas", market_state="TX"))
    _run(svc.store_document(entry["id"], "f.pdf", "application/pdf", b"%PDF x", "org-1"))
    monkeypatch.setenv("MARKETING_TEST_MODE", "1")

    result = _run(svc.queue_test_send(entry["id"], recipient_email="testbuyer@example.com",
                                      organization_id="org-1"))
    assert result["queued_count"] == 1 and result["audience"] == "buyer"
    row = next(iter(db.sends.values()))
    assert row["is_test"] == 1
    assert row["recipient_email"] == "testbuyer@example.com"
    assert row["recipient_name"] == "Bob Buyer"  # resolved from the buyer record

    # An agent offer defaults its test recipient to the entry's agent.
    offer = _run(svc.create_entry("agent_offer", organization_id="org-1", agent_id="a1"))
    _run(svc.store_document(offer["id"], "o.pdf", "application/pdf", b"%PDF y", "org-1"))
    res2 = _run(svc.queue_test_send(offer["id"], organization_id="org-1"))
    assert res2["audience"] == "agent"
    assert db.sends[[k for k, v in db.sends.items() if v["entry_id"] == offer["id"]][0]]["recipient_email"] == "testagent@example.com"


def test_queue_test_send_rejects_bad_recipient(monkeypatch):
    db = FakeDB()
    svc = MarketingService(db)
    entry = _run(svc.create_entry("buyer_broadcast", organization_id="org-1", title="A"))
    _run(svc.store_document(entry["id"], "f.pdf", "application/pdf", b"%PDF x", "org-1"))
    monkeypatch.setenv("MARKETING_TEST_MODE", "1")
    monkeypatch.delenv("MARKETING_TEST_BUYER_EMAIL", raising=False)
    with pytest.raises(MarketingValidationError):
        _run(svc.queue_test_send(entry["id"], recipient_email="not-an-email", organization_id="org-1"))


def test_router_settings_and_send_test(monkeypatch):
    db = FakeDB()
    req = _request(db)
    entry = _run(MarketingService(db).create_entry("buyer_broadcast", organization_id="org-1", title="A"))
    _run(MarketingService(db).store_document(entry["id"], "f.pdf", "application/pdf", b"%PDF x", "org-1"))

    monkeypatch.setenv("MARKETING_TEST_MODE", "1")
    monkeypatch.setenv("MARKETING_TEST_BUYER_EMAIL", "my-test@example.com")

    settings = _run(router_get_settings(ADMIN))
    assert settings.test_mode is True
    assert settings.test_buyer_email == "my-test@example.com"

    bg = BackgroundTasks()
    result = _run(router_send_test(req, entry["id"], MarketingTestSendRequest(), bg, ADMIN))
    assert result.queued_count == 1
    row = next(iter(db.sends.values()))
    assert row["recipient_email"] == "my-test@example.com" and row["is_test"] == 1

    # The real send path is refused while test mode is on.
    with pytest.raises(HTTPException) as exc:
        _run(router_send_entry(req, entry["id"], MarketingSendRequest(audience="buyer"), bg, ADMIN))
    assert exc.value.status_code == 422


# ─────────────────────────────────────────────────────────────────────────────
# 19. Generated contract documents (versioning, preview, revert, multi-attach)
# ─────────────────────────────────────────────────────────────────────────────

def _stub_render(monkeypatch, pdf=b"%PDF-1.4 generated", filename="Agent_Purchase_Agreement.pdf"):
    """Stub the WeasyPrint render so generation is testable without a browser."""
    async def fake(self, entry, item, terms, organization_id):
        return pdf, filename
    monkeypatch.setattr(MarketingService, "_render_listing_pdf", fake)


def _add_entry_doc(db, doc_id, entry_id, *, lead_id=None, version=1, is_current=1,
                   key="k", filename="contract.pdf", created_at="2026-01-01T00:00:00Z",
                   contract_key=None, lead_ids=None):
    db.entry_docs[doc_id] = {
        "id": doc_id, "entry_id": entry_id, "lead_id": lead_id,
        "contract_key": contract_key or lead_id or f"manual:{doc_id}",
        "version": version,
        "is_current": is_current, "pdf_storage_key": key, "filename": filename,
        "title": None, "source": "generated", "created_by": None,
        "created_at": created_at, "updated_at": created_at, "deleted_at": None,
    }
    for position, covered in enumerate(lead_ids or ([lead_id] if lead_id else [])):
        db.entry_doc_links[(doc_id, covered)] = {
            "document_id": doc_id, "lead_id": covered, "position": position,
        }


def test_generate_version_and_revert_documents(monkeypatch):
    db = FakeDB()
    db.add_agent("a1", full_name="Ann", email="ann@x.com")
    db.add_lead("l1", address="1 A St, Dallas, TX 75201")
    db.add_lead("l2", address="2 B St, Dallas, TX 75201")
    svc = MarketingService(db)
    entry = _run(svc.create_entry("agent_offer", organization_id="org-1", agent_id="a1"))

    _stub_render(monkeypatch, b"%PDF-1.4 v1")
    docs = _run(svc.generate_entry_documents(
        entry["id"],
        [{"lead_id": "l1", "purchase_price": 100000},
         {"lead_id": "l2", "purchase_price": 200000}],
        terms={}, organization_id="org-1", created_by="admin",
    ))
    assert len(docs) == 2
    assert all(d["version"] == 1 and d["is_current"] for d in docs)
    # The entry's legacy pointer is stamped so has_document stays true.
    assert db.entries[entry["id"]]["document_storage_key"]

    # Regenerate l1 -> version 2 current, version 1 demoted.
    _stub_render(monkeypatch, b"%PDF-1.4 v2")
    docs2 = _run(svc.generate_entry_documents(
        entry["id"], [{"lead_id": "l1", "purchase_price": 120000}],
        terms={}, organization_id="org-1", created_by="admin",
    ))
    l1 = {d["version"]: d["is_current"] for d in docs2 if d["lead_id"] == "l1"}
    assert l1 == {1: False, 2: True}

    # Revert l1 to version 1.
    v1 = next(d for d in docs2 if d["lead_id"] == "l1" and d["version"] == 1)
    after = _run(svc.set_current_entry_document(entry["id"], v1["id"], organization_id="org-1"))
    l1_after = {d["version"]: d["is_current"] for d in after if d["lead_id"] == "l1"}
    assert l1_after == {1: True, 2: False}


def test_generate_rejects_non_agent_entry_and_missing_entry(monkeypatch):
    db = FakeDB()
    db.add_buyer("b1", email="b1@x.com", markets=[{"city": "Dallas", "state": "TX"}])
    svc = MarketingService(db)
    broadcast = _run(svc.create_entry("buyer_broadcast", organization_id="org-1",
                                      market_city="Dallas", market_state="TX"))
    _stub_render(monkeypatch)
    with pytest.raises(MarketingValidationError):
        _run(svc.generate_entry_documents(broadcast["id"],
             [{"lead_id": "l1", "purchase_price": 1}], terms={}, organization_id="org-1"))
    assert _run(svc.generate_entry_documents("missing",
             [{"lead_id": "l1", "purchase_price": 1}], terms={}, organization_id="org-1")) is None


def test_build_send_attachments_current_only_and_cap(monkeypatch):
    import marketing.service as mkt
    from core.storage import get_storage

    db = FakeDB()
    db.add_agent("a1", email="ann@x.com")
    svc = MarketingService(db)
    entry = _run(svc.create_entry("agent_offer", organization_id="org-1", agent_id="a1"))
    storage = get_storage()
    _run(storage.put_object("k1", b"%PDF-a"))
    _run(storage.put_object("k2", b"%PDF-bb"))
    _run(storage.put_object("kold", b"%PDF-old"))
    _add_entry_doc(db, "d1", entry["id"], lead_id="l1", version=1, is_current=1,
                   key="k1", filename="one.pdf")
    _add_entry_doc(db, "d2", entry["id"], lead_id="l2", version=1, is_current=1,
                   key="k2", filename="two.pdf", created_at="2026-01-02T00:00:00Z")
    # A superseded version must NOT be attached.
    _add_entry_doc(db, "d0", entry["id"], lead_id="l1", version=0, is_current=0,
                   key="kold", filename="old.pdf")

    atts = _run(svc._build_send_attachments(db.entries[entry["id"]]))
    assert {a["filename"] for a in atts} == {"one.pdf", "two.pdf"}

    # Cap: with an 8-byte ceiling only the first (6-byte) file fits.
    monkeypatch.setattr(mkt, "RESEND_MAX_ATTACHMENT_BYTES", 8)
    capped = _run(svc._build_send_attachments(db.entries[entry["id"]]))
    assert len(capped) == 1 and capped[0]["filename"] == "one.pdf"


def test_build_send_attachments_falls_back_to_legacy_upload():
    from core.storage import get_storage

    db = FakeDB()
    svc = MarketingService(db)
    entry = _run(svc.create_entry("buyer_broadcast", organization_id="org-1", title="A"))
    _run(svc.store_document(entry["id"], "flier.pdf", "application/pdf", b"%PDF legacy", "org-1"))
    atts = _run(svc._build_send_attachments(db.entries[entry["id"]]))
    assert atts and atts[0]["filename"] == "flier.pdf"


def test_buyer_broadcast_never_attaches_generated_contract_documents(monkeypatch):
    from core.storage import get_storage

    db = FakeDB()
    db.add_agent("a1", email="ann@x.com")
    db.add_lead("l1", address="1 A St, Dallas, TX 75201")
    svc = MarketingService(db)
    entry = _run(svc.create_entry("buyer_broadcast", organization_id="org-1", title="A"))
    _run(svc.store_document(entry["id"], "buyer-flier.pdf", "application/pdf",
                            b"%PDF buyer flier", "org-1"))
    storage = get_storage()
    _run(storage.put_object("contract-key", b"%PDF generated contract"))
    _add_entry_doc(db, "d-contract", entry["id"], lead_id="l1",
                   key="contract-key", filename="purchase-agreement.pdf")

    atts = _run(svc._build_send_attachments(db.entries[entry["id"]]))
    assert atts is not None
    assert [a["filename"] for a in atts] == ["buyer-flier.pdf"]

    # A buyer broadcast with generated contract docs but no explicit buyer
    # flier upload attaches nothing (never falls through to contract rows).
    entry2 = _run(svc.create_entry("buyer_broadcast", organization_id="org-1", title="B"))
    _add_entry_doc(db, "d-contract-2", entry2["id"], lead_id="l1",
                   key="contract-key", filename="purchase-agreement.pdf")
    assert _run(svc._build_send_attachments(db.entries[entry2["id"]])) is None


def test_router_generate_list_download_revert(monkeypatch):
    db = FakeDB()
    db.add_agent("a1", email="ann@x.com")
    db.add_lead("l1", address="1 A St, Dallas, TX 75201")
    req = _request(db)
    entry = _run(MarketingService(db).create_entry("agent_offer", organization_id="org-1", agent_id="a1"))
    _stub_render(monkeypatch)

    created = _run(router_generate_entry_documents(
        req, entry["id"],
        MarketingContractGenerateRequest(items=[MarketingContractItem(lead_id="l1", purchase_price=100000)]),
        ADMIN,
    ))
    assert created.total == 1 and created.items[0].is_current is True
    doc_id = created.items[0].id

    listed = _run(router_list_entry_documents(req, entry["id"], ADMIN))
    assert listed.total == 1

    resp = _run(router_download_entry_document(req, entry["id"], doc_id, ADMIN))
    assert resp.media_type == "application/pdf"

    reverted = _run(router_revert_entry_document(req, entry["id"], doc_id, ADMIN))
    assert reverted.total == 1 and reverted.items[0].is_current is True

    with pytest.raises(HTTPException) as exc:
        _run(router_download_entry_document(req, entry["id"], "nope", ADMIN))
    assert exc.value.status_code == 404

    # Generating on a buyer broadcast is a 422 validation problem.
    db.add_buyer("b1", email="b1@x.com", markets=[{"city": "Dallas", "state": "TX"}])
    broadcast = _run(MarketingService(db).create_entry(
        "buyer_broadcast", organization_id="org-1", market_city="Dallas", market_state="TX"))
    with pytest.raises(HTTPException) as exc2:
        _run(router_generate_entry_documents(
            req, broadcast["id"],
            MarketingContractGenerateRequest(items=[MarketingContractItem(purchase_price=1)]),
            ADMIN,
        ))
    assert exc2.value.status_code == 422


def test_router_generate_passes_contract_language_toggles(monkeypatch):
    captured = {}

    async def fake_render(self, entry, item, terms, organization_id):
        captured.update(terms)
        return b"%PDF", "x.pdf"

    monkeypatch.setattr(MarketingService, "_render_listing_pdf", fake_render)
    db = FakeDB()
    db.add_agent("a1", email="ann@x.com")
    db.add_lead("l1", address="1 A St, Dallas, TX 75201")
    req = _request(db)
    entry = _run(MarketingService(db).create_entry("agent_offer", organization_id="org-1", agent_id="a1"))

    _run(router_generate_entry_documents(
        req, entry["id"],
        MarketingContractGenerateRequest(
            items=[MarketingContractItem(lead_id="l1", purchase_price=100000)],
            include_emd=False,
            buyer_pays_agent_fees=False,
            include_included_items=False,
            seller_belongings_days=45,
        ),
        ADMIN,
    ))
    assert captured["include_emd"] is False
    assert captured["buyer_pays_agent_fees"] is False
    assert captured["include_included_items"] is False
    assert captured["seller_belongings_days"] == 45


def test_generated_contract_persists_options_price_and_terms(monkeypatch):
    async def fake_render(self, entry, item, terms, organization_id):
        return b"%PDF", "x.pdf"

    monkeypatch.setattr(MarketingService, "_render_listing_pdf", fake_render)
    db = FakeDB()
    db.add_agent("a1", email="ann@x.com")
    db.add_lead("l1", address="1 A St, Dallas, TX 75201")
    service = MarketingService(db)
    entry = _run(service.create_entry("agent_offer", organization_id="org-1", agent_id="a1"))

    _run(service.generate_entry_documents(
        entry["id"],
        [{"lead_id": "l1", "purchase_price": 175000}],
        terms={
            "include_emd": False,
            "buyer_pays_agent_fees": False,
            "include_included_items": False,
            "seller_belongings_days": 45,
            "subto_deal": True,
            "cash_to_seller": 5000,
            "loan_balance": 120000,
            "existing_interest_rate": 4.5,
            "monthly_payment": 1100,
        },
        organization_id="org-1",
    ))

    doc = _run(service.list_entry_documents(entry["id"], organization_id="org-1"))[0]
    assert doc["contract_options"] == {
        "include_emd": False,
        "buyer_pays_agent_fees": False,
        "include_included_items": False,
        "seller_belongings_days": 45,
    }
    assert doc["purchase_price"] == 175000.0
    assert doc["render_terms"]["subto_deal"] is True
    assert doc["render_terms"]["cash_to_seller"] == 5000


def test_send_entry_document_envelope_replays_stored_modifiers(monkeypatch):
    captured: dict = {}

    async def fake_render(self, entry, item, terms, organization_id):
        return b"%PDF", "x.pdf"

    async def fake_send_offer(self, req, organization_id=None, operator_id=None):
        captured["req"] = req
        captured["organization_id"] = organization_id
        captured["operator_id"] = operator_id
        return {
            "status": "success",
            "document_id": "env-1",
            "mock": True,
            "contract_type": "agent",
        }

    monkeypatch.setattr(MarketingService, "_render_listing_pdf", fake_render)
    monkeypatch.setattr("documenso.service.OfferService.send_offer", fake_send_offer)

    db = FakeDB()
    db.add_agent("a1", email="ann@x.com")
    db.add_lead("l1", address="1 A St, Dallas, TX 75201")
    db.add_lead("l2", address="2 B St, Dallas, TX 75201")
    service = MarketingService(db)
    entry = _run(service.create_entry("agent_offer", organization_id="org-1", agent_id="a1"))
    _run(service.generate_entry_documents(
        entry["id"],
        [{"lead_ids": ["l1", "l2"], "purchase_price": 210000}],
        terms={
            "include_emd": False,
            "buyer_pays_agent_fees": False,
            "include_included_items": False,
            "seller_belongings_days": 45,
            "creative_deal": True,
            "down_payment": 20000,
            "amortization_period": 30,
        },
        organization_id="org-1",
    ))
    doc = _run(service.list_entry_documents(entry["id"], organization_id="org-1"))[0]

    result = _run(service.send_entry_document_envelope(
        entry["id"],
        doc["id"],
        MarketingEnvelopeSendRequest(
            seller_name="John Smith",
            seller_email="seller@example.com",
            require_agent_signature=True,
        ),
        organization_id="org-1",
        operator_id="op-1",
    ))

    assert result == {
        "status": "success",
        "entry_id": entry["id"],
        "marketing_document_id": doc["id"],
        "document_id": "env-1",
        "mock": True,
        "contract_type": "agent",
    }
    req = captured["req"]
    assert req.include_emd is False
    assert req.buyer_pays_agent_fees is False
    assert req.include_included_items is False
    assert req.seller_belongings_days == 45
    assert req.creative_deal is True
    assert req.down_payment == 20000
    assert req.amortization_period == 30
    assert req.purchase_price == 210000
    assert req.property_addresses == ["1 A St, Dallas, TX 75201", "2 B St, Dallas, TX 75201"]
    assert req.prospect_or_lead_id == "l1"
    assert req.seller_name == "John Smith"
    assert req.require_agent_signature is True
    assert req.agent_name == "Agent Ann"
    assert req.agent_email == "ann@x.com"
    assert captured["operator_id"] == "op-1"


def test_send_entry_document_envelope_rejects_legacy_document(monkeypatch):
    db = FakeDB()
    db.add_agent("a1", email="ann@x.com")
    service = MarketingService(db)
    entry = _run(service.create_entry("agent_offer", organization_id="org-1", agent_id="a1"))
    db.entry_docs["legacy"] = {
        "id": "legacy", "entry_id": entry["id"], "lead_id": None,
        "contract_key": "legacy", "version": 1, "is_current": 1,
        "filename": "old.pdf", "source": "generated", "created_by": None,
        "created_at": _now(), "updated_at": _now(), "deleted_at": None,
        "pdf_storage_key": "k", "title": None, "lead_address": None,
        "contract_options_json": None, "render_terms_json": None,
        "purchase_price_cents": None, "custom_html": None,
    }
    db.entry_docs["legacy"]["is_current"] = 1

    with pytest.raises(MarketingValidationError, match="Regenerate"):
        _run(service.send_entry_document_envelope(
            entry["id"],
            "legacy",
            MarketingEnvelopeSendRequest(
                seller_name="John Smith", seller_email="seller@example.com"
            ),
            organization_id="org-1",
        ))


def test_router_send_entry_document_envelope_returns_result(monkeypatch):
    async def fake_send(self, entry_id, document_id, payload, **kwargs):
        return {
            "status": "success",
            "entry_id": entry_id,
            "marketing_document_id": document_id,
            "document_id": "env-1",
            "mock": True,
            "contract_type": "agent",
        }

    monkeypatch.setattr(MarketingService, "send_entry_document_envelope", fake_send)
    db = FakeDB()
    req = _request(db)
    result = _run(router_send_entry_document_envelope(
        req,
        "entry-1",
        "doc-1",
        MarketingEnvelopeSendRequest(
            seller_name="John Smith",
            seller_email="seller@example.com",
        ),
        ADMIN,
    ))
    assert result.document_id == "env-1"
    assert result.marketing_document_id == "doc-1"


def test_contract_generate_schema_validation():
    from pydantic import ValidationError as PydanticValidationError

    with pytest.raises(PydanticValidationError):
        # Empty batch is rejected.
        MarketingContractGenerateRequest(items=[])
    with pytest.raises(PydanticValidationError):
        # Creative deal requires the core financing terms.
        MarketingContractGenerateRequest(
            creative_deal=True, items=[MarketingContractItem(purchase_price=1000)]
        )
    ok = MarketingContractGenerateRequest(
        items=[MarketingContractItem(lead_id="  ", purchase_price=1000)]
    )
    assert ok.items[0].lead_id is None


# ─────────────────────────────────────────────────────────────────────────────
# 20. Marketing email subject + body
# ─────────────────────────────────────────────────────────────────────────────

def test_offer_subject_and_street_helpers():
    from marketing.service import _offer_subject, _street_of

    assert _street_of("123 Test, Dallas, TX 75201") == "123 Test"
    assert _street_of("246 Test W") == "246 Test W"
    assert _street_of("") == "" and _street_of(None) == ""

    assert _offer_subject(["123 Test"]) == "Offer: 123 Test"
    assert _offer_subject(["123 Test", "246 Test W"]) == "Offer: 123 Test & 246 Test W"
    assert (
        _offer_subject(["123 Test", "246 Test W", "369 Test E"])
        == "Offer: 123 Test, 246 Test W, & 369 Test E"
    )
    assert _offer_subject([]) == "Offer: Property"

    # More than three properties truncates to the number of contracts. A joint
    # contract covering two homes counts once in that number.
    assert (
        _offer_subject(
            ["1 A", "2 B", "3 C", "4 D"], property_count=4, contract_count=4
        )
        == "Offers: 4 contracts"
    )
    assert (
        _offer_subject(
            ["1 A", "2 B", "3 C", "4 D"], property_count=4, contract_count=3
        )
        == "Offers: 3 contracts"
    )
    assert (
        _offer_subject(
            ["1 A", "2 B", "3 C", "4 D"], property_count=4, contract_count=1
        )
        == "Offers: 1 contract"
    )


def test_build_email_agent_single_and_plural():
    db = FakeDB()
    svc = MarketingService(db)
    entry = {"id": "e1", "kind": "agent_offer", "title": "123 Test, Dallas, TX 75201"}
    send = {"recipient_name": "Ann"}

    subject, body = svc._build_email(entry, "agent", send, "ann@x.com", ["123 Test"])
    assert subject == "Offer: 123 Test"
    assert "Please find our offer attached." in body
    assert "Please find our offers attached." not in body
    assert "<!DOCTYPE html>" in body and "Driven By Assets" in body
    # The marketing entry title is gone from the body.
    assert "123 Test, Dallas" not in body

    subject2, body2 = svc._build_email(entry, "agent", send, "ann@x.com", ["123 Test", "246 Test W"])
    assert subject2 == "Offer: 123 Test & 246 Test W"
    assert "Please find our offers attached." in body2

    # Four properties across four contracts collapse to the contract count.
    subject3, body3 = svc._build_email(
        entry, "agent", send, "ann@x.com",
        ["1 A", "2 B", "3 C", "4 D"], property_count=4, contract_count=4,
    )
    assert subject3 == "Offers: 4 contracts"
    assert "Please find our offers attached." in body3

    # One joint contract covering two homes is a single offer.
    subject4, body4 = svc._build_email(
        entry, "agent", send, "ann@x.com",
        ["1 A", "2 B", "3 C", "4 D"], property_count=4, contract_count=1,
    )
    assert subject4 == "Offers: 1 contract"
    assert "Please find our offer attached." in body4
    assert "Please find our offers attached." not in body4


def test_build_email_buyer_text_and_html():
    db = FakeDB()
    svc = MarketingService(db)
    entry = {"id": "e2", "kind": "buyer_broadcast", "title": "9 Elm St, Austin, TX 78701"}
    subject, body = svc._build_email(entry, "buyer", {"recipient_name": "Bud"}, "bud@x.com", [])
    assert subject == "Buyer/Developer Opportunity"
    assert "Let us know if you have any questions." in body
    assert "buy box" not in body
    assert "9 Elm St" in body
    assert "<!DOCTYPE html>" in body


def test_contract_street_addresses_from_current_docs():
    db = FakeDB()
    db.add_lead("l1", address="123 Test, Dallas, TX 75201")
    db.add_lead("l2", address="246 Test W, Dallas, TX 75201")
    svc = MarketingService(db)
    entry = {"id": "e1", "kind": "agent_offer", "title": "ignored, Dallas, TX"}
    _add_entry_doc(db, "d1", "e1", lead_id="l1", version=1, is_current=1)
    _add_entry_doc(db, "d2", "e1", lead_id="l2", version=1, is_current=1,
                   created_at="2026-01-02T00:00:00Z")
    # A superseded version must not contribute a street.
    _add_entry_doc(db, "d3", "e1", lead_id="l1", version=0, is_current=0,
                   created_at="2026-01-03T00:00:00Z")
    assert _run(svc._contract_street_addresses(entry)) == ["123 Test", "246 Test W"]
    # Fallback to the entry title when there are no generated documents.
    assert _run(svc._contract_street_addresses(
        {"id": "e9", "title": "500 Oak Ave, Austin, TX"}
    )) == ["500 Oak Ave"]


def test_contract_subject_data_counts_joint_contract_as_one():
    db = FakeDB()
    db.add_lead("l1", address="123 Test, Dallas, TX 75201")
    db.add_lead("l2", address="246 Test W, Dallas, TX 75201")
    svc = MarketingService(db)
    entry = {"id": "e1", "kind": "agent_offer", "title": "ignored, Dallas, TX"}
    _add_entry_doc(
        db, "d1", "e1", lead_id="l1", version=1, is_current=1,
        contract_key="l1|l2", lead_ids=["l1", "l2"],
    )
    streets, properties, contracts = _run(svc._contract_subject_data(entry))
    assert streets == ["123 Test", "246 Test W"]
    assert properties == 2
    assert contracts == 1


def test_generate_joint_contract_covers_both_listings(monkeypatch):
    db = FakeDB()
    db.add_agent("a1", full_name="Ann", email="ann@x.com")
    db.add_lead("l1", address="1 A St, Dallas, TX 75201")
    db.add_lead("l2", address="2 B St, Dallas, TX 75201")
    db.add_lead("l3", address="3 C St, Dallas, TX 75201")
    svc = MarketingService(db)
    entry = _run(svc.create_entry("agent_offer", organization_id="org-1", agent_id="a1"))

    captured: list[dict] = []

    async def fake_render(self, entry, item, terms, organization_id):
        captured.append(item)
        return b"%PDF-joint", "Joint_Contract.pdf"

    monkeypatch.setattr(MarketingService, "_render_listing_pdf", fake_render)

    docs = _run(svc.generate_entry_documents(
        entry["id"],
        [
            {"lead_ids": ["l1", "l2"], "purchase_price": 500000},
            {"lead_id": "l3", "purchase_price": 200000},
        ],
        terms={}, organization_id="org-1", created_by="admin",
    ))
    assert len(docs) == 2
    joint = next(d for d in docs if d["contract_key"] == "l1|l2")
    assert joint["lead_ids"] == ["l1", "l2"]
    assert joint["property_addresses"] == [
        "1 A St, Dallas, TX 75201", "2 B St, Dallas, TX 75201",
    ]
    assert joint["version"] == 1 and joint["is_current"]
    # Both covered listings are recorded for Draft Sent + subject counting.
    assert db.entry_doc_links[(joint["id"], "l1")]["position"] == 0
    assert db.entry_doc_links[(joint["id"], "l2")]["position"] == 1
    # The render receives the joint address list and the primary address.
    assert captured[0]["property_addresses"] == [
        "1 A St, Dallas, TX 75201", "2 B St, Dallas, TX 75201",
    ]
    assert captured[0]["property_address"] == "1 A St, Dallas, TX 75201"

    # Regenerating the same joint group creates V2 for that one contract.
    docs2 = _run(svc.generate_entry_documents(
        entry["id"],
        [{"lead_ids": ["l1", "l2"], "purchase_price": 525000}],
        terms={}, organization_id="org-1", created_by="admin",
    ))
    joint_versions = {
        d["version"]: d["is_current"] for d in docs2 if d["contract_key"] == "l1|l2"
    }
    assert joint_versions == {1: False, 2: True}


def test_generate_rejects_duplicate_listing_coverage():
    from pydantic import ValidationError as PydanticValidationError

    with pytest.raises(PydanticValidationError):
        MarketingContractGenerateRequest(items=[
            MarketingContractItem(lead_ids=["l1", "l2"], purchase_price=100000),
            MarketingContractItem(lead_id="l1", purchase_price=200000),
        ])


def test_agent_template_renders_joint_properties():
    """A joint contract says 'real properties' and defines the combined set as
    'Property' so the rest of the agreement stays singular."""
    from loi.generator import LOIGenerator

    html = LOIGenerator().generate_cash_loi(
        lead_id="l1",
        address="1 A St, Dallas, TX 75201",
        purchase_price=500000,
        earnest_money_deposit=1000,
        closing_date="30 Days from Execution",
        due_diligence_days=14,
        contract_type="agent",
        property_addresses=["1 A St, Dallas, TX 75201", "2 B St, Dallas, TX 75201"],
    )
    assert "the real properties located at:" in html
    assert "1 A St, Dallas, TX 75201 &amp; 2 B St, Dallas, TX 75201" in html
    assert '(hereinafter called "Property")' in html

    # The same plural definition is used by the other agent deal templates that
    # marketing can select (Subject-To and Seller Finance).
    subto = LOIGenerator().generate_cash_loi(
        lead_id="l1",
        address="1 A St, Dallas, TX 75201",
        purchase_price=500000,
        earnest_money_deposit=1000,
        closing_date="30 Days from Execution",
        due_diligence_days=14,
        contract_type="agent",
        property_addresses=["1 A St, Dallas, TX 75201", "2 B St, Dallas, TX 75201"],
        subto_deal=True,
        cash_to_seller=10000,
        loan_balance=400000,
        existing_interest_rate=5,
        monthly_payment=2000,
    )
    assert "the real properties located at:" in subto
    creative = LOIGenerator().generate_cash_loi(
        lead_id="l1",
        address="1 A St, Dallas, TX 75201",
        purchase_price=500000,
        earnest_money_deposit=1000,
        closing_date="30 Days from Execution",
        due_diligence_days=14,
        contract_type="agent",
        property_addresses=["1 A St, Dallas, TX 75201", "2 B St, Dallas, TX 75201"],
        creative_deal=True,
        down_payment=50000,
        amortization_period=30,
    )
    assert "the real properties located at:" in creative


# ─────────────────────────────────────────────────────────────────────────────
# Migration 055 — marketing_sends.claimed_at (audit PR 1, used by PR 2)
# ─────────────────────────────────────────────────────────────────────────────

def test_migration_055_adds_marketing_sends_claimed_at():
    import importlib.util as _ilu

    path = os.path.join(
        os.path.dirname(os.path.abspath(__file__)),
        "db", "migrations", "055_integrity_indexes.py",
    )
    spec = _ilu.spec_from_file_location("migration_055", path)
    module = _ilu.module_from_spec(spec)
    spec.loader.exec_module(module)

    assert module.MIGRATION_VERSION == 55
    sql = " ".join(" ".join(s.split()) for s in module.get_migration_sql())
    # A claim column, not a new status value (the status CHECK is untouched).
    assert "ALTER TABLE marketing_sends ADD COLUMN IF NOT EXISTS claimed_at TEXT" in sql


def test_migration_065_adds_marketing_sends_document_ids():
    import importlib.util as _ilu

    path = os.path.join(
        os.path.dirname(os.path.abspath(__file__)),
        "db", "migrations", "065_marketing_send_documents.py",
    )
    spec = _ilu.spec_from_file_location("migration_065", path)
    module = _ilu.module_from_spec(spec)
    spec.loader.exec_module(module)

    assert module.MIGRATION_VERSION == 65
    sql = " ".join(" ".join(s.split()) for s in module.get_migration_sql())
    assert "ALTER TABLE marketing_sends ADD COLUMN IF NOT EXISTS document_ids TEXT" in sql


# ─────────────────────────────────────────────────────────────────────────────
# MKT1 — Marketing-generated contracts leave the Seller line blank
# ─────────────────────────────────────────────────────────────────────────────

def test_render_listing_pdf_requests_blank_seller(monkeypatch):
    from documenso.service import OfferService

    captured = {}

    async def fake_preview(self, req, organization_id=None):
        captured["blank_seller"] = req.blank_seller
        captured["seller_name"] = req.seller_name
        return {"pdf_bytes": b"%PDF", "filename": "x.pdf"}

    monkeypatch.setattr(OfferService, "preview_offer", fake_preview)
    db = FakeDB()
    db.add_agent("a1", full_name="Agent Smith", email="agent@x.com")
    svc = MarketingService(db)
    entry = _run(svc.create_entry("agent_offer", organization_id="org-1", agent_id="a1"))
    pdf, filename = _run(svc._render_listing_pdf(
        dict(entry, agent_name="Agent Smith", agent_email="agent@x.com"),
        {"lead_id": "l1", "purchase_price": 100000},
        {},
        "org-1",
    ))
    assert captured == {"blank_seller": True, "seller_name": None}
    assert pdf == b"%PDF" and filename == "x.pdf"


def test_render_listing_pdf_passes_contract_language_toggles(monkeypatch):
    from documenso.service import OfferService

    captured = {}

    async def fake_preview(self, req, organization_id=None):
        captured["include_emd"] = req.include_emd
        captured["buyer_pays_agent_fees"] = req.buyer_pays_agent_fees
        captured["include_included_items"] = req.include_included_items
        captured["seller_belongings_days"] = req.seller_belongings_days
        return {"pdf_bytes": b"%PDF", "filename": "x.pdf"}

    monkeypatch.setattr(OfferService, "preview_offer", fake_preview)
    db = FakeDB()
    db.add_agent("a1", full_name="Agent Smith", email="agent@x.com")
    svc = MarketingService(db)
    entry = _run(svc.create_entry("agent_offer", organization_id="org-1", agent_id="a1"))
    _run(svc._render_listing_pdf(
        dict(entry, agent_name="Agent Smith", agent_email="agent@x.com"),
        {"lead_id": "l1", "purchase_price": 100000},
        {
            "include_emd": False,
            "buyer_pays_agent_fees": False,
            "include_included_items": False,
            "seller_belongings_days": 45,
        },
        "org-1",
    ))
    assert captured == {
        "include_emd": False,
        "buyer_pays_agent_fees": False,
        "include_included_items": False,
        "seller_belongings_days": 45,
    }


def test_contract_language_toggles_default_on_in_generate_request():
    from marketing.schemas import MarketingContractGenerateRequest

    payload = MarketingContractGenerateRequest(
        items=[{"lead_id": "l1", "purchase_price": 100000}]
    )
    assert payload.include_emd is True
    assert payload.buyer_pays_agent_fees is True
    assert payload.include_included_items is True
    assert payload.seller_belongings_days is None

    toggled = MarketingContractGenerateRequest(
        items=[{"lead_id": "l1", "purchase_price": 100000}],
        include_emd=False,
        buyer_pays_agent_fees=False,
        include_included_items=False,
        seller_belongings_days=45,
    )
    assert toggled.include_emd is False
    assert toggled.buyer_pays_agent_fees is False
    assert toggled.include_included_items is False
    assert toggled.seller_belongings_days == 45
