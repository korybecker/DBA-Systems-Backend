"""
backend/test_buyers.py

Tests for the automated buyer-blaster module (migration 017 + buyers slice):

  Service (buyers/service.py):
  1. parse_address_market extracts (city, state) from free-text addresses
  2. create_buyer inserts buyer + markets; duplicate email raises
     BuyerEmailTakenError; re-signup restores a soft-deleted row
  3. match_buyers_for_lead: exact city, whole-state (city NULL), both,
     no match, unparseable address -> []
  4. enqueue_blast: queue + recipient rows, background task registered
     (FastAPI BackgroundTasks), 202-shaped response; idempotency gate
     returns the existing blast; force bypasses; missing lead -> None
  5. list_buyers pagination + markets attached; per_page clamp
  6. update_buyer fields + market replacement; soft_delete_buyer

  Schemas (buyers/schemas.py):
  7. state normalization (tn -> TN), blank city -> None, email lowercased,
     markets min_length=1, BlastTriggerRequest force default False

  Router (buyers/router.py):
  8. signup: 201; duplicate email -> 409 RFC 7807 (no enumeration)
  9. trigger_blast: 202 + blast response; missing lead -> 404 RFC 7807
  10. create/update/delete admin handlers; delete -> 204

  Integration hooks (no regressions):
  11. LeadService.update_lead_stage -> Under Contract enqueues a blast;
      other stages do not
  12. Documenso completion webhook enqueues exactly one blast across
      redelivery; a blast failure never fails the webhook ACK

Sync wrappers over asyncio.run so the suite runs under plain pytest.

Run: pytest backend/test_buyers.py
"""
import asyncio
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

os.environ.setdefault("TWILIO_ACCOUNT_SID", "ACdummy")
os.environ.setdefault("TWILIO_AUTH_TOKEN", "dummy")
os.environ.setdefault("TWILIO_API_KEY", "dummy")
os.environ.setdefault("TWILIO_API_SECRET", "dummy")
os.environ.setdefault("TWILIO_TWIML_APP_SID", "dummy")

import types

# documenso.service imports loi.generator which imports weasyprint; WeasyPrint's
# native libs are absent on Windows dev boxes. Stub before the module graph
# loads (same approach as test_contract_archive.py).
if "weasyprint" not in sys.modules:
    _weasyprint_stub = types.ModuleType("weasyprint")

    class _StubHTML:
        def __init__(self, *args, **kwargs):
            pass

        def write_pdf(self):
            return b"%PDF-1.4 fake"

    _weasyprint_stub.HTML = _StubHTML
    sys.modules["weasyprint"] = _weasyprint_stub

import pytest
from pydantic import ValidationError
from fastapi import HTTPException
from fastapi import BackgroundTasks
from types import SimpleNamespace

from core.demo import DEMO_ORG_ID
from buyers.schemas import (
    BlastTriggerRequest,
    BuyerCreateRequest,
    BuyerMarketInput,
    BuyerResponse,
    BuyerSignupRequest,
    BuyerUpdateRequest,
    VALID_BUYER_SOURCES,
)
from buyers.service import (
    BuyerBlastStateError,
    BuyerEmailTakenError,
    BuyerListInvalidError,
    BuyerService,
    parse_address_market,
)
from buyers.tasks import process_buyer_blast
from buyers.router import (
    approve_blast,
    cancel_blast,
    create_buyer as router_create_buyer,
    delete_buyer as router_delete_buyer,
    list_buyers as router_list_buyers,
    signup_buyer,
    trigger_blast,
    update_buyer as router_update_buyer,
)
from leads.service import LeadService
from documenso.service import OfferService


# ─────────────────────────────────────────────────────────────────────────────
# In-memory asyncpg stand-in with real buyer/blast/lead state
# ─────────────────────────────────────────────────────────────────────────────

def _now() -> str:
    from datetime import datetime, timezone

    return datetime.now(timezone.utc).isoformat()


class FakeDB:
    def __init__(self):
        self.buyers = {}            # id -> row
        self.buyer_markets = {}     # id -> row
        self.buyer_market_observations = {}  # id -> row
        self.buyer_intelligence = {}  # id -> row (migration 078)
        self.leads = {}             # id -> row
        self.blast_queue = {}       # id -> row
        self.blast_recipients = {}  # id -> row
        self.call_logs = {}         # id -> row
        self.lead_stage_history = []
        self.buyer_distributions = {}          # id -> row
        self.buyer_distribution_leads = {}     # (dist_id, lead_id) -> row
        self.buyer_distribution_documents = {} # id -> row
        self.documents = {}                    # id -> row
        self.communication_suppressions = {}
        self.communication_consents = []
        self.email_unsubscribes = {}
        self.buyer_investment_strategies = {}   # id -> row (migration 084)
        self.buyer_funding_methods = {}          # id -> row (migration 084)
        self.buyer_qualification_history = {}    # id -> row (migration 084)
        self.operators = {}                      # id -> row

    # ── fixtures ────────────────────────────────────────────────────────────

    def add_operator(self, operator_id, *, username="rep@example.com",
                     first_name="Rel", last_name="Rep", role="employee",
                     organization_id="org-1", is_active=1, deleted_at=None):
        self.operators[operator_id] = {
            "id": operator_id, "username": username,
            "first_name": first_name, "last_name": last_name,
            "role": role, "organization_id": organization_id,
            "is_active": is_active, "deleted_at": deleted_at,
        }

    def add_strategy(self, buyer_id, strategy, *, organization_id="org-1"):
        strategy_id = f"bis-{buyer_id}-{strategy}"
        self.buyer_investment_strategies[strategy_id] = {
            "id": strategy_id, "organization_id": organization_id,
            "buyer_id": buyer_id, "strategy": strategy,
            "created_at": _now(), "updated_at": _now(), "deleted_at": None,
        }

    def add_funding_method(self, buyer_id, method, *, organization_id="org-1"):
        method_id = f"bfm-{buyer_id}-{method}"
        self.buyer_funding_methods[method_id] = {
            "id": method_id, "organization_id": organization_id,
            "buyer_id": buyer_id, "method": method,
            "created_at": _now(), "updated_at": _now(), "deleted_at": None,
        }

    def add_buyer(self, buyer_id, *, email, org_id="org-1", full_name="Jane Buyer",
                  phone="555-0100", source="manual", buyer_type="buyer",
                  is_nationwide=0, facebook_url=None, deleted_at=None,
                  list_id="buyer-active-deals-list", no_answer_count=0,
                  last_contacted_at=None, notes=None,
                  do_not_contact=0, email_subscribed=1,
                  qualified_at=None, qualification_source=None,
                  qualification_status=None, purchasing_availability="unknown",
                  proof_of_funds_status="unknown"):
        if qualification_status is None:
            qualification_status = "qualified" if qualified_at else "unqualified"
        self.buyers[buyer_id] = {
            "id": buyer_id, "organization_id": org_id, "full_name": full_name,
            "phone": phone, "email": email, "source": source,
            "buyer_type": buyer_type, "is_nationwide": is_nationwide,
            "facebook_url": facebook_url,
            "list_id": list_id, "no_answer_count": no_answer_count,
            "notes": notes,
            "last_contacted_at": last_contacted_at,
            "assigned_caller_id": None,
            "origin_lead_id": None, "origin_lead_source": None,
            "mailing_address": None, "mailing_city": None,
            "mailing_state": None, "mailing_zip": None,
            "qualified_at": qualified_at,
            "qualification_source": qualification_source,
            "qualification_status": qualification_status,
            "purchasing_availability": purchasing_availability,
            "proof_of_funds_status": proof_of_funds_status,
            "proof_of_funds_verified_at": None,
            "company_name": None, "primary_decision_maker": None,
            "preferred_communication_method": None, "assigned_representative_id": None,
            "typical_closing_timeframe": None, "purchase_frequency": None,
            "last_confirmed_acquisition_date": None,
            "last_qualification_date": None,
            "expected_capital_availability_date": None,
            "qualification_notes": None, "status_reason": None,
            "call_count": 0, "answered_count": 0, "last_inbound_call_at": None,
            "created_at": _now(), "updated_at": _now(), "deleted_at": deleted_at,
            "do_not_contact": do_not_contact,
            "email_subscribed": email_subscribed,
        }

    def add_market(self, market_id, *, buyer_id, state, city=None,
                   provenance="legacy_inference", campaign_list_id=None):
        self.buyer_markets[market_id] = {
            "id": market_id, "buyer_id": buyer_id, "city": city, "state": state,
            "provenance": provenance, "campaign_list_id": campaign_list_id,
            "created_at": _now(),
        }

    def add_observation(self, observation_id, *, buyer_id, state, city=None,
                        postal_code=None, address=None, county=None,
                        observed_at=None, source="import", source_detail=None):
        self.buyer_market_observations[observation_id] = {
            "id": observation_id, "buyer_id": buyer_id,
            "organization_id": self.buyers.get(buyer_id, {}).get("organization_id"),
            "city": city, "state": state, "postal_code": postal_code,
            "address": address, "county": county, "observed_at": observed_at,
            "source": source, "source_detail": source_detail,
            "provenance": "historical_transaction",
            "created_at": _now(), "updated_at": _now(), "deleted_at": None,
        }

    def add_intelligence(
        self, intel_id, *, buyer_id, provider="propwire", org_id="org-1",
        source_buyer_type="Flipper", total_transactions=None,
        avg_sale_price_cents=None, properties_owned=None, county=None,
        last_transaction_date=None, contact_name=None, source_profile_url=None,
        source_metadata=None, first_imported_at=None, last_imported_at=None,
        import_count=1,
    ):
        now = _now()
        self.buyer_intelligence[intel_id] = {
            "id": intel_id, "buyer_id": buyer_id, "organization_id": org_id,
            "provider": provider, "source_buyer_type": source_buyer_type,
            "total_transactions": total_transactions,
            "avg_sale_price_cents": avg_sale_price_cents,
            "properties_owned": properties_owned,
            "county": county, "last_transaction_date": last_transaction_date,
            "contact_name": contact_name,
            "source_profile_url": source_profile_url,
            "source_metadata": source_metadata,
            "first_imported_at": first_imported_at or now,
            "last_imported_at": last_imported_at or now,
            "import_count": import_count,
            "created_at": now, "updated_at": now, "deleted_at": None,
        }

    def add_lead(self, lead_id, *, org_id="org-1", address="123 Main St, Nashville, TN 37201",
                 kanban_stage="Offer Submitted", documenso_document_id=None):
        self.leads[lead_id] = {
            "id": lead_id, "organization_id": org_id, "address": address,
            "kanban_stage": kanban_stage, "offer_type": "Cash",
            "documenso_document_id": documenso_document_id,
            "offer_submitted_at": None, "contract_signed_at": None,
            "created_at": _now(), "updated_at": _now(), "deleted_at": None,
        }

    def add_blast(self, blast_id, *, lead_id, org_id="org-1", status="pending"):
        self.blast_queue[blast_id] = {
            "id": blast_id, "lead_id": lead_id, "organization_id": org_id,
            "status": status, "recipient_count": 0, "sent_count": 0,
            "failed_count": 0, "suppressed_count": 0,
            "error": None, "created_at": _now(), "started_at": None,
            "completed_at": None,
            "distribution_id": None, "subject": None, "html_body": None,
            "snapshot_json": None, "attachments_json": None,
            "buyer_asking_price_cents": None, "preview_hash": None,
            "approved_by": None, "approved_at": None,
        }

    def add_distribution(
        self, distribution_id, *, lead_id, org_id="org-1", lead_ids=None,
        buyer_asking_price_cents=None, property_description=None,
        estimated_arv_cents=None, estimated_renovation_cents=None,
        buyer_earnest_money_cents=None, closing_deadline=None,
        property_information=None, additional_terms=None,
        sale_basis="assignable_contract", disclosure_text=None,
        contract_document_id=None, version=1, deleted_at=None,
    ):
        coverage = list(lead_ids or [lead_id])
        contract_key = (
            "|".join(sorted(coverage)) if len(coverage) > 1 else coverage[0]
        )
        now = _now()
        self.buyer_distributions[distribution_id] = {
            "id": distribution_id, "organization_id": org_id,
            "lead_id": lead_id, "lead_ids": coverage,
            "contract_document_id": contract_document_id,
            "contract_key": contract_key,
            "buyer_asking_price_cents": buyer_asking_price_cents,
            "property_description": property_description,
            "estimated_arv_cents": estimated_arv_cents,
            "estimated_renovation_cents": estimated_renovation_cents,
            "buyer_earnest_money_cents": buyer_earnest_money_cents,
            "closing_deadline": closing_deadline,
            "property_information": property_information,
            "additional_terms": additional_terms,
            "sale_basis": sale_basis, "disclosure_text": disclosure_text,
            "version": version, "created_by": None,
            "created_at": now, "updated_at": now, "deleted_at": deleted_at,
        }
        for position, covered in enumerate(coverage):
            self.buyer_distribution_leads[(distribution_id, covered)] = {
                "distribution_id": distribution_id, "lead_id": covered,
                "position": position,
            }
        return self.buyer_distributions[distribution_id]

    def add_document(
        self, document_id, *, lead_id, org_id="org-1", kind="draft",
        title=None, template_key=None, status="completed",
        pdf_storage_key="key.pdf", created_at=None, deleted_at=None,
    ):
        self.documents[document_id] = {
            "id": document_id, "lead_id": lead_id, "organization_id": org_id,
            "kind": kind, "title": title or document_id,
            "template_key": template_key, "status": status,
            "pdf_storage_key": pdf_storage_key,
            "created_at": created_at or _now(), "deleted_at": deleted_at,
        }
        return self.documents[document_id]

    # ── query emulation ─────────────────────────────────────────────────────

    def _normalize(self, query: str) -> str:
        return " ".join(query.split())

    def _org_visible(self, row_org, org_id) -> bool:
        """Mirror shared_org_visibility_sql: shared NULL-org rows are hidden
        from the demo organization but visible to real organizations."""
        if org_id is None:
            return True
        return row_org == org_id or (row_org is None and org_id != DEMO_ORG_ID)

    def _filtered_buyer_rows(self, q: str, params) -> list[dict]:
        """Emulate the list_buyers WHERE clause (org + search/type/source/market).

        `params` is the WHERE-param slice (no LIMIT/OFFSET). Filter presence is
        detected from the normalized SQL so the same helper serves the COUNT
        (fetchval) and page (fetch) queries.
        """
        if "1 = 0" in q:
            return []
        has_org = "organization_id = " in q and "organization_id IS NULL" in q
        has_list = "list_id = $" in q
        has_search = "full_name ILIKE" in q
        has_type = "buyer_type = " in q
        has_source = "source = " in q
        has_qualification = "qualification_status = $" in q
        has_availability = "purchasing_availability = $" in q
        has_rep = "assigned_representative_id = $" in q
        has_strategy = "buyer_investment_strategies bis" in q
        has_funding = "buyer_funding_methods bfm" in q
        has_market = "buyer_markets bm" in q
        has_floor = "no_answer_count = (" in q
        intel_min_tx = "li.total_transactions >=" in q
        intel_max_tx = "li.total_transactions <=" in q
        intel_min_props = "li.properties_owned >=" in q
        intel_max_props = "li.properties_owned <=" in q
        intel_min_avg = "li.avg_sale_price_cents >=" in q
        intel_max_avg = "li.avg_sale_price_cents <=" in q

        idx = 0
        org_id = None
        if has_org:
            org_id = params[idx]
            idx += 1
        list_filter = None
        if has_list:
            list_filter = params[idx]
            idx += 1
        search_term = None
        if has_search:
            search_term = str(params[idx]).strip("%").lower()
            idx += 1
        type_filter = None
        if has_type:
            type_filter = params[idx]
            idx += 1
        source_filter = None
        if has_source:
            source_filter = params[idx]
            idx += 1
        qualification_filter = None
        if has_qualification:
            qualification_filter = params[idx]
            idx += 1
        availability_filter = None
        if has_availability:
            availability_filter = params[idx]
            idx += 1
        rep_filter = None
        if has_rep:
            rep_filter = params[idx]
            idx += 1
        strategy_filter = None
        if has_strategy:
            strategy_filter = params[idx]
            idx += 1
        funding_filter = None
        if has_funding:
            funding_filter = params[idx]
            idx += 1
        market_city = market_state = None
        if has_market:
            market_city, market_state = params[idx], params[idx + 1]
            idx += 2
        intel_bounds = {}
        for flag, key, field in (
            (intel_min_tx, "min_tx", "total_transactions"),
            (intel_max_tx, "max_tx", "total_transactions"),
            (intel_min_props, "min_props", "properties_owned"),
            (intel_max_props, "max_props", "properties_owned"),
            (intel_min_avg, "min_avg", "avg_sale_price_cents"),
            (intel_max_avg, "max_avg", "avg_sale_price_cents"),
        ):
            if flag:
                intel_bounds[key] = (field, params[idx])
                idx += 1

        def latest_intel(buyer_id):
            rows = [
                r for r in self.buyer_intelligence.values()
                if r.get("buyer_id") == buyer_id and r.get("deleted_at") is None
            ]
            if not rows:
                return None
            rows.sort(
                key=lambda r: (r.get("last_imported_at") or "", r.get("id") or ""),
                reverse=True,
            )
            return rows[0]

        rows: list[dict] = []
        for b in self.buyers.values():
            if b.get("deleted_at") is not None:
                continue
            if org_id is not None and not self._org_visible(b.get("organization_id"), org_id):
                continue
            if list_filter and b.get("list_id") != list_filter:
                continue
            if search_term:
                hay = " ".join(
                    str(b.get(k) or "") for k in ("full_name", "phone", "email")
                ).lower()
                if search_term not in hay:
                    continue
            if type_filter and b.get("buyer_type") != type_filter:
                continue
            if source_filter and b.get("source") != source_filter:
                continue
            if qualification_filter and b.get("qualification_status") != qualification_filter:
                continue
            if availability_filter and b.get("purchasing_availability") != availability_filter:
                continue
            if rep_filter and b.get("assigned_representative_id") != rep_filter:
                continue
            if strategy_filter and not any(
                s["buyer_id"] == b["id"] and s.get("deleted_at") is None
                and s["strategy"] == strategy_filter
                for s in self.buyer_investment_strategies.values()
            ):
                continue
            if funding_filter and not any(
                f["buyer_id"] == b["id"] and f.get("deleted_at") is None
                and f["method"] == funding_filter
                for f in self.buyer_funding_methods.values()
            ):
                continue
            if market_state and not bool(b.get("is_nationwide")):
                matches = any(
                    m["state"] == market_state
                    and (m["city"] is None or (market_city and m["city"].lower() == str(market_city).lower()))
                    for m in self.buyer_markets.values()
                    if m["buyer_id"] == b["id"]
                )
                if not matches:
                    continue
            if intel_bounds:
                intel = latest_intel(b["id"]) or {}
                matched = True
                for key, (field, bound) in intel_bounds.items():
                    value = intel.get(field)
                    if value is None:
                        matched = False
                        break
                    if key.startswith("min") and value < bound:
                        matched = False
                        break
                    if key.startswith("max") and value > bound:
                        matched = False
                        break
                if not matched:
                    continue
            rows.append(dict(b))
        if has_floor and rows:
            floor = min(row.get("no_answer_count", 0) for row in rows)
            rows = [row for row in rows if row.get("no_answer_count", 0) == floor]
        return rows

    async def fetchrow(self, query, *params):
        q = self._normalize(query)
        if "FROM buyer_markets bm JOIN buyers b ON b.id = bm.buyer_id" in q:
            m = self.buyer_markets.get(params[0])
            if not m or m.get("provenance") != "legacy_inference":
                return None
            buyer = self.buyers.get(m["buyer_id"])
            if not buyer or buyer.get("deleted_at") is not None:
                return None
            if len(params) > 1 and params[1] and not self._org_visible(buyer.get("organization_id"), params[1]):
                return None
            return {"id": m["id"], "provenance": m.get("provenance")}
        if q.startswith("SELECT id, organization_id FROM operators WHERE id = $1 AND deleted_at IS NULL AND is_active = 1"):
            op = self.operators.get(params[0])
            if not op or op.get("deleted_at") is not None or op.get("is_active", 1) != 1:
                return None
            return {"id": op["id"], "organization_id": op.get("organization_id")}
        if "FROM operators WHERE id = $1" in q and "deleted_at IS NULL" in q:
            op = self.operators.get(params[0])
            if not op or op.get("deleted_at") is not None or op.get("is_active", 1) != 1:
                return None
            return dict(op)
        if q.startswith("SELECT id FROM buyers WHERE id = $1 AND deleted_at IS NULL"):
            row = self.buyers.get(params[0])
            if not row or row.get("deleted_at") is not None:
                return None
            if len(params) > 1 and params[1] and not self._org_visible(row.get("organization_id"), params[1]):
                return None
            return {"id": row["id"]}
        # central communication eligibility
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
                if (row["channel"] == params[0] and row["address_key"] == params[1]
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
        if "FROM campaign_lists" in q and "list_type = 'BUYER'" in q:
            list_id = str(params[0])
            if list_id.startswith("buyer-") or list_id.startswith("custom-buyer-"):
                return {"id": list_id}
            return None
        # get_buyer_by_id with call stats (migration 073 shape)
        if "WITH call_stats AS" in q:
            row = self.buyers.get(params[0])
            if not row or row.get("deleted_at") is not None:
                return None
            if len(params) > 1 and not self._org_visible(row.get("organization_id"), params[1]):
                return None
            merged = dict(row)
            rows = [
                r for r in self.call_logs.values()
                if r.get("buyer_id") == params[0]
            ]
            outbound = [r for r in rows if r.get("direction") == "outbound"]
            merged["call_count"] = len(outbound)
            merged["answered_count"] = sum(
                1 for r in outbound if r.get("disposition") == "Answered"
            )
            inbound = [r for r in rows if r.get("direction") == "inbound"]
            merged["last_inbound_call_at"] = (
                max((r.get("created_at") for r in inbound), default=None)
            )
            return merged
        # get_buyer_by_id (org-scoped optional)
        if "SELECT * FROM buyers WHERE id = $1" in q and "deleted_at IS NULL" in q:
            row = self.buyers.get(params[0])
            if not row or row.get("deleted_at") is not None:
                return None
            if len(params) > 1 and row.get("organization_id") not in (None, params[1]):
                return None
            return dict(row)
        # update_buyer duplicate-email check (excludes the buyer being edited)
        if "SELECT id FROM buyers WHERE LOWER(email) = LOWER($1)" in q:
            for row in self.buyers.values():
                if (
                    row["id"] != params[1]
                    and row.get("deleted_at") is None
                    and (row.get("email") or "").lower() == (params[0] or "").lower()
                ):
                    return {"id": row["id"]}
            return None
        # create_buyer email identity lookup (includes soft-deleted rows)
        if "SELECT * FROM buyers WHERE LOWER(email) = LOWER($1)" in q:
            for row in self.buyers.values():
                if (row["email"] or "").lower() == (params[0] or "").lower():
                    return dict(row)
            return None
        # get_lead_by_id (leads service + enqueue_blast lead load)
        if "FROM leads WHERE id = $1 AND deleted_at IS NULL" in q:
            row = self.leads.get(params[0])
            if not row or row.get("deleted_at") is not None:
                return None
            if len(params) > 1 and row.get("organization_id") != params[1]:
                return None
            return dict(row)
        if "SELECT id, address, organization_id FROM leads WHERE id = $1" in q:
            row = self.leads.get(params[0])
            if not row or row.get("deleted_at") is not None:
                return None
            return dict(row)
        # enqueue_blast idempotency gate
        if "FROM blast_queue WHERE lead_id = $1" in q and "status IN" in q:
            for row in self.blast_queue.values():
                if row["lead_id"] == params[0] and row["status"] in (
                    "awaiting_approval", "pending", "in_progress"
                ):
                    return dict(row)
            return None
        # enqueue_blast insert with the partial unique index via ON CONFLICT
        if "INSERT INTO blast_queue" in q and "ON CONFLICT" in q:
            for row in self.blast_queue.values():
                if row["lead_id"] == params[1] and row["status"] in (
                    "awaiting_approval", "pending", "in_progress"
                ):
                    return None  # conflict -> DO NOTHING (no row)
            new_row = {
                "id": params[0], "lead_id": params[1], "organization_id": params[2],
                "status": "awaiting_approval", "recipient_count": params[3], "sent_count": 0,
                "error": None, "created_at": params[4], "started_at": None,
                "completed_at": None,
                "distribution_id": params[5] if len(params) > 5 else None,
                "subject": None, "html_body": None, "snapshot_json": None,
                "attachments_json": None, "buyer_asking_price_cents": None,
                "preview_hash": None, "approved_by": None, "approved_at": None,
            }
            self.blast_queue[params[0]] = new_row
            return dict(new_row)
        # documenso completion compare-and-swap (RETURNING id)
        if "UPDATE leads" in q and "SET kanban_stage = 'Under Contract'" in q and "RETURNING id" in q:
            row = self.leads.get(params[0])
            if (not row or row.get("deleted_at") is not None
                    or row.get("kanban_stage") != params[2]):
                return None
            row["kanban_stage"] = "Under Contract"
            row["contract_signed_at"] = row.get("contract_signed_at") or params[1]
            row["updated_at"] = params[1]
            return {"id": row["id"]}
        # get_blast / _load_blast_row (org-scoped optional)
        if "FROM blast_queue WHERE id = $1" in q:
            row = self.blast_queue.get(params[0])
            if not row:
                return None
            if len(params) > 1 and row.get("organization_id") != params[1]:
                return None
            return dict(row)
        # buyer-facing distribution lookups (migration 076)
        if "FROM buyer_distributions d" in q:
            lead_id, org_id = params[0], params[1]
            matches = []
            for d in self.buyer_distributions.values():
                if d.get("deleted_at") is not None:
                    continue
                if org_id is not None and not self._org_visible(d.get("organization_id"), org_id):
                    continue
                covered = any(
                    link["distribution_id"] == d["id"] and link["lead_id"] == lead_id
                    for link in self.buyer_distribution_leads.values()
                )
                if d.get("lead_id") == lead_id or covered:
                    matches.append(dict(d))
            if not matches:
                return None
            matches.sort(key=lambda r: r.get("updated_at") or "", reverse=True)
            return matches[0]
        if "SELECT * FROM buyer_distributions WHERE id = $1 AND deleted_at IS NULL" in q:
            row = self.buyer_distributions.get(params[0])
            if not row or row.get("deleted_at") is not None:
                return None
            return dict(row)
        if "SELECT id FROM buyer_distributions WHERE contract_key = $1" in q:
            for row in self.buyer_distributions.values():
                if row.get("contract_key") == params[0] and row.get("deleted_at") is None:
                    return {"id": row["id"]}
            return None
        if "SELECT id FROM documents WHERE lead_id = $1" in q and "kind = 'envelope'" in q:
            candidates = [
                doc for doc in self.documents.values()
                if doc.get("lead_id") == params[0]
                and doc.get("deleted_at") is None
                and doc.get("kind") == "envelope"
                and (len(params) < 2 or params[1] is None
                     or self._org_visible(doc.get("organization_id"), params[1]))
            ]
            if not candidates:
                return None
            candidates.sort(key=lambda d: (d.get("created_at") or "", d["id"]), reverse=True)
            return {"id": candidates[0]["id"]}
        raise AssertionError(f"Unexpected fetchrow: {q}")

    async def fetch(self, query, *params):
        q = self._normalize(query)
        # central communication eligibility reads
        if (q.startswith("SELECT id, organization_id, channel, scope, reason, source,")
                and "FROM communication_suppressions" in q):
            address_key, channel = params[0], params[1]
            org = params[2] if len(params) > 2 else None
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
        if "FROM leads WHERE LOWER(owner_email) = LOWER($1)" in q:
            return []
        if "FROM agents WHERE LOWER(email) = LOWER($1)" in q:
            return []
        if "FROM buyers WHERE LOWER(email) = LOWER($1) AND deleted_at IS NULL" in q:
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
        # _get_markets_for_buyers
        if "FROM buyer_markets WHERE buyer_id = ANY" in q:
            wanted = set(params[0])
            return [
                {
                    "id": m["id"], "buyer_id": m["buyer_id"], "city": m["city"],
                    "state": m["state"],
                    "provenance": m.get("provenance", "legacy_inference"),
                    "campaign_list_id": m.get("campaign_list_id"),
                    "created_at": m.get("created_at"),
                }
                for m in self.buyer_markets.values()
                if m["buyer_id"] in wanted
            ]
        if "FROM buyer_market_observations WHERE buyer_id = ANY" in q:
            wanted = set(params[0])
            rows = [
                dict(o) for o in self.buyer_market_observations.values()
                if o["buyer_id"] in wanted and o.get("deleted_at") is None
            ]
            rows.sort(key=lambda r: (r.get("observed_at") or "", r.get("id") or ""), reverse=True)
            return rows
        if "FROM buyer_markets bm JOIN buyers b ON b.id = bm.buyer_id" in q:
            org = params[0] if params else None
            out = []
            for m in self.buyer_markets.values():
                if m.get("provenance") != "legacy_inference":
                    continue
                buyer = self.buyers.get(m["buyer_id"])
                if not buyer or buyer.get("deleted_at") is not None:
                    continue
                if org and buyer.get("organization_id") not in (None, org):
                    continue
                out.append({
                    "id": m["id"], "buyer_id": m["buyer_id"],
                    "buyer_name": buyer["full_name"],
                    "buyer_phone": buyer.get("phone"),
                    "buyer_email": buyer.get("email"),
                    "city": m.get("city"), "state": m["state"],
                    "provenance": m.get("provenance"),
                    "campaign_list_id": m.get("campaign_list_id"),
                    "created_at": m.get("created_at"),
                })
            return out
        # _get_intelligence_for_buyers (migration 078)
        if "FROM buyer_intelligence" in q and "buyer_id = ANY($1::TEXT[])" in q:
            wanted = set(params[0])
            rows = [
                dict(r) for r in self.buyer_intelligence.values()
                if r.get("buyer_id") in wanted and r.get("deleted_at") is None
            ]
            rows.sort(
                key=lambda r: (r.get("last_imported_at") or "", r.get("id") or ""),
                reverse=True,
            )
            return rows
        # match_buyers_for_lead
        if "SELECT DISTINCT b.id" in q:
            state, city, org_id = params[0], params[1], params[2]
            result = []
            for buyer in self.buyers.values():
                if buyer.get("deleted_at") is not None:
                    continue
                # Blasts are email-only: buyers without an email never match.
                if not buyer.get("email"):
                    continue
                if org_id is not None and buyer.get("organization_id") not in (None, org_id):
                    continue
                nationwide = bool(buyer.get("is_nationwide"))
                matched = nationwide or any(
                    m["state"] == state
                    and (m["city"] is None or (city is not None and m["city"].lower() == city.lower()))
                    for m in self.buyer_markets.values()
                    if m["buyer_id"] == buyer["id"]
                )
                if matched:
                    result.append(dict(buyer))
            return result
        # get_blast recipients
        if "FROM blast_recipients WHERE blast_id = $1" in q:
            return [
                {"id": r["id"], "buyer_id": r["buyer_id"], "email": r["email"],
                 "status": r["status"], "error": r.get("error"), "sent_at": r.get("sent_at")}
                for r in self.blast_recipients.values()
                if r["blast_id"] == params[0]
            ]
        # list_buyers page fetch
        if (
            "SELECT * FROM buyers WHERE" in q
            or "SELECT buyers.* FROM buyers LEFT JOIN LATERAL" in q
        ) and "LIMIT $" in q:
            rows = self._filtered_buyer_rows(q, params[:-2])
            if "ORDER BY last_contacted_at ASC NULLS LAST" in q:
                rows.sort(key=lambda r: (r.get("last_contacted_at") is None, r.get("last_contacted_at") or ""))
            elif "ORDER BY li." in q:
                import re as _re
                match = _re.search(r"ORDER BY (li\.\w+) (ASC|DESC) NULLS LAST", q)
                sort_col = match.group(1).split(".")[-1] if match else None
                descending = bool(match and match.group(2) == "DESC")

                def _intel_val(row):
                    intel_rows = [
                        r for r in self.buyer_intelligence.values()
                        if r.get("buyer_id") == row["id"] and r.get("deleted_at") is None
                    ]
                    if not intel_rows:
                        return None
                    intel_rows.sort(
                        key=lambda r: (r.get("last_imported_at") or "", r.get("id") or ""),
                        reverse=True,
                    )
                    return intel_rows[0].get(sort_col)

                non_null = [r for r in rows if _intel_val(r) is not None]
                nulls = [r for r in rows if _intel_val(r) is None]
                non_null.sort(key=_intel_val, reverse=descending)
                rows = non_null + nulls
            else:
                rows.sort(key=lambda r: (r.get("last_contacted_at") or "", r["created_at"]), reverse=True)
            # params: (...where..., per_page, offset) — LIMIT $n OFFSET $n+1
            offset = params[-1]
            per_page = params[-2]
            return rows[offset:offset + per_page]
        # list_buyers call stats
        if "FROM call_logs" in q and "GROUP BY buyer_id" in q:
            wanted = set(params[0])
            result = []
            for buyer_id in wanted:
                rows = [
                    r for r in self.call_logs.values()
                    if r.get("buyer_id") == buyer_id
                ]
                outbound = [r for r in rows if r.get("direction") == "outbound"]
                inbound = [r for r in rows if r.get("direction") == "inbound"]
                result.append({
                    "buyer_id": buyer_id,
                    "last_inbound_call_at": max(
                        (r.get("created_at") for r in inbound), default=None
                    ),
                    "call_count": len(outbound),
                    "answered_count": sum(
                        1 for r in outbound if r.get("disposition") == "Answered"
                    ),
                })
            return result
        # list_blasts (history join)
        if "FROM blast_queue bq LEFT JOIN leads l" in q:
            org_id = params[0] if len(params) == 3 else None
            rows = [
                row for row in self.blast_queue.values()
                if org_id is None or row.get("organization_id") == org_id
            ]
            rows.sort(key=lambda r: r["created_at"], reverse=True)
            offset = params[-1]
            per_page = params[-2]
            return [
                {
                    "id": r["id"], "lead_id": r["lead_id"],
                    "organization_id": r["organization_id"], "status": r["status"],
                    "recipient_count": r["recipient_count"], "sent_count": r["sent_count"],
                    "error": r.get("error"), "created_at": r["created_at"],
                    "started_at": r.get("started_at"), "completed_at": r.get("completed_at"),
                    "lead_address": (self.leads.get(r["lead_id"]) or {}).get("address"),
                }
                for r in rows[offset:offset + per_page]
            ]
        # buyer-facing distribution related reads (migration 076)
        if "SELECT lead_id FROM buyer_distribution_leads WHERE distribution_id = $1" in q:
            rows = [
                dict(link) for link in self.buyer_distribution_leads.values()
                if link["distribution_id"] == params[0]
            ]
            rows.sort(key=lambda r: (r.get("position", 0), r["lead_id"]))
            return rows
        if "FROM buyer_distribution_documents" in q and "WHERE distribution_id = $1" in q:
            rows = [
                dict(doc) for doc in self.buyer_distribution_documents.values()
                if doc["distribution_id"] == params[0]
                and doc.get("deleted_at") is None
            ]
            rows.sort(key=lambda r: (r.get("created_at") or "", r["id"]))
            return rows
        if "FROM documents" in q and "lead_id = ANY($1::TEXT[])" in q:
            lead_ids = set(params[0])
            org_id = params[1] if len(params) > 1 else None
            rows = [
                dict(doc) for doc in self.documents.values()
                if doc.get("deleted_at") is None
                and doc.get("lead_id") in lead_ids
                and (org_id is None or doc.get("organization_id") in (None, org_id))
            ]
            rows.sort(key=lambda r: (r.get("created_at") or "", r["id"]), reverse=True)
            return rows
        if "SELECT id, address, organization_id FROM leads WHERE id = ANY($1::TEXT[])" in q:
            wanted = set(params[0])
            return [
                dict(lead) for lead in self.leads.values()
                if lead["id"] in wanted and lead.get("deleted_at") is None
            ]
        if "FROM documents WHERE id = ANY($1::TEXT[]) AND deleted_at IS NULL" in q:
            wanted = set(params[0])
            return [
                dict(doc) for doc in self.documents.values()
                if doc["id"] in wanted and doc.get("deleted_at") is None
            ]
        if "FROM buyer_distribution_leads dl" in q and "JOIN leads l" in q:
            links = [
                link for link in self.buyer_distribution_leads.values()
                if link["distribution_id"] == params[0]
            ]
            links.sort(key=lambda r: (r.get("position", 0), r["lead_id"]))
            out = []
            for link in links:
                lead = self.leads.get(link["lead_id"])
                if lead and lead.get("deleted_at") is None:
                    out.append({"id": lead["id"], "address": lead.get("address")})
            return out
        if "FROM buyer_investment_strategies WHERE buyer_id = ANY($1::TEXT[]) AND deleted_at IS NULL" in q:
            wanted = set(params[0])
            return [
                {"buyer_id": r["buyer_id"], "strategy": r["strategy"]}
                for r in self.buyer_investment_strategies.values()
                if r["buyer_id"] in wanted and r.get("deleted_at") is None
            ]
        if "SELECT strategy FROM buyer_investment_strategies WHERE buyer_id = $1 AND deleted_at IS NULL" in q:
            return [
                {"strategy": r["strategy"]}
                for r in self.buyer_investment_strategies.values()
                if r["buyer_id"] == params[0] and r.get("deleted_at") is None
            ]
        if "FROM buyer_funding_methods WHERE buyer_id = ANY($1::TEXT[]) AND deleted_at IS NULL" in q:
            wanted = set(params[0])
            return [
                {"buyer_id": r["buyer_id"], "method": r["method"]}
                for r in self.buyer_funding_methods.values()
                if r["buyer_id"] in wanted and r.get("deleted_at") is None
            ]
        if "SELECT method FROM buyer_funding_methods WHERE buyer_id = $1 AND deleted_at IS NULL" in q:
            return [
                {"method": r["method"]}
                for r in self.buyer_funding_methods.values()
                if r["buyer_id"] == params[0] and r.get("deleted_at") is None
            ]
        if "SELECT id, username, first_name, last_name FROM operators WHERE id = ANY($1::TEXT[]) AND deleted_at IS NULL" in q:
            wanted = set(params[0])
            return [
                {
                    "id": op["id"], "username": op.get("username"),
                    "first_name": op.get("first_name"), "last_name": op.get("last_name"),
                }
                for op in self.operators.values()
                if op["id"] in wanted and op.get("deleted_at") is None
            ]
        if "SELECT id, username, first_name, last_name, role FROM operators WHERE deleted_at IS NULL AND is_active = 1" in q:
            if "organization_id = $1" in q:
                return [
                    dict(op) for op in self.operators.values()
                    if op.get("deleted_at") is None and op.get("is_active", 1) == 1
                    and op.get("organization_id") == params[0]
                ]
            return [
                dict(op) for op in self.operators.values()
                if op.get("deleted_at") is None and op.get("is_active", 1) == 1
            ]
        if "FROM buyer_qualification_history h" in q:
            rows = []
            for h in self.buyer_qualification_history.values():
                if h.get("buyer_id") != params[0]:
                    continue
                record = dict(h)
                op = self.operators.get(record.get("actor_operator_id")) or {}
                full = f"{op.get('first_name') or ''} {op.get('last_name') or ''}".strip()
                record["actor_display_name"] = full or None
                rows.append(record)
            rows.sort(key=lambda r: (r.get("created_at") or "", r.get("id") or ""), reverse=True)
            return rows[:200]
        raise AssertionError(f"Unexpected fetch: {q}")

    async def fetchval(self, query, *params):
        q = self._normalize(query)
        if "SELECT COUNT(*) FROM buyers" in q:
            return len(self._filtered_buyer_rows(q, params))
        if "SELECT COUNT(*) FROM blast_queue bq" in q:
            org_id = params[0] if params else None
            return sum(
                1 for r in self.blast_queue.values()
                if org_id is None or r.get("organization_id") == org_id
            )
        if "SELECT 1 FROM email_unsubscribes WHERE LOWER(email) = LOWER($1)" in q:
            return 1 if str(params[0]).lower() in self.email_unsubscribes else None
        raise AssertionError(f"Unexpected fetchval: {q}")

    async def executemany(self, query, args_list):
        for args in args_list:
            await self.execute(query, *args)

    async def execute(self, query, *params):
        q = self._normalize(query)
        if q.startswith("INSERT INTO relationship_ownership_history"):
            self.ownership_history = getattr(self, "ownership_history", [])
            self.ownership_history.append(params)
            return "INSERT 0 1"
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
        if q.startswith("UPDATE communication_suppressions SET revoked_at = $1, revoked_by = $2 WHERE id = $3"):
            row = self.communication_suppressions.get(params[2])
            if row and not row.get("revoked_at"):
                row["revoked_at"] = params[0]
                row["revoked_by"] = params[1]
                return "UPDATE 1"
            return "UPDATE 0"
        if q.startswith("UPDATE communication_suppressions SET revoked_at = $1, revoked_by = $2 WHERE address_key = $3"):
            rev_now, revoked_by, address_key = params[0], params[1], params[2]
            updated = 0
            for row in self.communication_suppressions.values():
                if row["address_key"] != address_key or row.get("revoked_at"):
                    continue
                row["revoked_at"] = rev_now
                row["revoked_by"] = revoked_by
                updated += 1
            return f"UPDATE {updated}"
        if q.startswith("INSERT INTO buyers"):
            self.buyers[params[0]] = {
                "id": params[0], "organization_id": params[1],
                "full_name": params[2], "phone": params[3], "email": params[4],
                "source": params[5], "buyer_type": params[6],
                "is_nationwide": params[7], "list_id": params[8],
                "no_answer_count": 0, "last_contacted_at": None,
                "assigned_caller_id": None,
                "created_at": params[9], "updated_at": params[9],
                "facebook_url": params[10] if len(params) > 10 else None,
                "origin_lead_id": params[11] if len(params) > 11 else None,
                "origin_lead_source": params[12] if len(params) > 12 else None,
                "mailing_address": params[13] if len(params) > 13 else None,
                "mailing_city": params[14] if len(params) > 14 else None,
                "mailing_state": params[15] if len(params) > 15 else None,
                "mailing_zip": params[16] if len(params) > 16 else None,
                "qualified_at": params[17] if len(params) > 17 else None,
                "qualification_source": params[18] if len(params) > 18 else None,
                "qualification_status": (
                    params[19] if len(params) > 19 and params[19]
                    else ("qualified" if len(params) > 17 and params[17] else "unqualified")
                ),
                "purchasing_availability": "unknown",
                "proof_of_funds_status": "unknown",
                "proof_of_funds_verified_at": None,
                "company_name": None, "primary_decision_maker": None,
                "preferred_communication_method": None,
                "assigned_representative_id": None,
                "typical_closing_timeframe": None, "purchase_frequency": None,
                "last_confirmed_acquisition_date": None,
                "last_qualification_date": None,
                "expected_capital_availability_date": None,
                "qualification_notes": None, "status_reason": None,
                "call_count": 0, "answered_count": 0, "last_inbound_call_at": None,
                "deleted_at": None,
            }
            return "INSERT 0 1"
        if q.startswith("INSERT INTO buyer_investment_strategies"):
            self.buyer_investment_strategies[params[0]] = {
                "id": params[0], "organization_id": params[1],
                "buyer_id": params[2], "strategy": params[3],
                "created_at": params[4], "updated_at": params[4],
                "deleted_at": None,
            }
            return "INSERT 0 1"
        if q.startswith("INSERT INTO buyer_funding_methods"):
            self.buyer_funding_methods[params[0]] = {
                "id": params[0], "organization_id": params[1],
                "buyer_id": params[2], "method": params[3],
                "created_at": params[4], "updated_at": params[4],
                "deleted_at": None,
            }
            return "INSERT 0 1"
        if q.startswith("INSERT INTO buyer_qualification_history"):
            self.buyer_qualification_history[params[0]] = {
                "id": params[0], "buyer_id": params[1],
                "organization_id": params[2],
                "actor_operator_id": params[3], "actor_username": params[4],
                "action": params[5], "changes": params[6], "summary": params[7],
                "note": params[8], "created_at": params[9],
            }
            return "INSERT 0 1"
        if q.startswith("UPDATE buyer_investment_strategies SET deleted_at = $1"):
            updated = 0
            for r in self.buyer_investment_strategies.values():
                if (r["buyer_id"] == params[1] and r.get("deleted_at") is None
                        and r["strategy"] in (params[2] or [])):
                    r["deleted_at"] = params[0]
                    r["updated_at"] = params[0]
                    updated += 1
            return f"UPDATE {updated}"
        if q.startswith("UPDATE buyer_funding_methods SET deleted_at = $1"):
            updated = 0
            for r in self.buyer_funding_methods.values():
                if (r["buyer_id"] == params[1] and r.get("deleted_at") is None
                        and r["method"] in (params[2] or [])):
                    r["deleted_at"] = params[0]
                    r["updated_at"] = params[0]
                    updated += 1
            return f"UPDATE {updated}"
        if q.startswith("INSERT INTO buyer_markets"):
            self.buyer_markets[params[0]] = {
                "id": params[0], "buyer_id": params[1], "city": params[2],
                "state": params[3], "created_at": params[4],
                "provenance": params[5] if len(params) > 5 else "legacy_inference",
                "campaign_list_id": params[6] if len(params) > 6 else None,
            }
            return "INSERT 0 1"
        if q.startswith("INSERT INTO buyer_market_observations"):
            self.buyer_market_observations[params[0]] = {
                "id": params[0], "buyer_id": params[1],
                "organization_id": params[2], "city": params[3],
                "state": params[4], "postal_code": params[5],
                "address": params[6], "county": params[7],
                "observed_at": params[8], "source": params[9],
                "source_detail": params[10], "provenance": params[11],
                "created_at": params[12], "updated_at": params[12],
                "deleted_at": None,
            }
            return "INSERT 0 1"
        if q.startswith("INSERT INTO buyer_intelligence"):
            incoming = {
                "source_buyer_type": params[4],
                "total_transactions": params[5],
                "avg_sale_price_cents": params[6],
                "properties_owned": params[7],
                "county": params[8],
                "last_transaction_date": params[9],
                "contact_name": params[10],
                "source_profile_url": params[11],
                "source_metadata": params[12],
            }
            existing = next(
                (
                    r for r in self.buyer_intelligence.values()
                    if r["buyer_id"] == params[1]
                    and r["provider"] == params[3]
                    and r.get("deleted_at") is None
                ),
                None,
            )
            if existing is not None:
                for key, value in incoming.items():
                    if value is not None:
                        existing[key] = value
                existing["last_imported_at"] = params[13]
                existing["updated_at"] = params[13]
                existing["import_count"] = int(existing.get("import_count") or 1) + 1
            else:
                self.buyer_intelligence[params[0]] = {
                    "id": params[0], "buyer_id": params[1],
                    "organization_id": params[2], "provider": params[3],
                    **incoming,
                    "first_imported_at": params[13],
                    "last_imported_at": params[13],
                    "import_count": 1,
                    "created_at": params[13], "updated_at": params[13],
                    "deleted_at": None,
                }
            return "INSERT 0 1"
        if q.startswith("INSERT INTO blast_queue"):
            # SQL inlines 'awaiting_approval' and sent_count 0: params are
            # (id, lead_id, organization_id, recipient_count, created_at)
            self.blast_queue[params[0]] = {
                "id": params[0], "lead_id": params[1], "organization_id": params[2],
                "status": "awaiting_approval", "recipient_count": params[3], "sent_count": 0,
                "error": None, "created_at": params[4], "started_at": None,
                "completed_at": None,
                "distribution_id": params[5] if len(params) > 5 else None,
                "subject": None, "html_body": None, "snapshot_json": None,
                "attachments_json": None, "buyer_asking_price_cents": None,
                "preview_hash": None, "approved_by": None, "approved_at": None,
            }
            return "INSERT 0 1"
        if q.startswith("INSERT INTO blast_recipients"):
            # SQL inlines 'queued': params are (id, blast_id, buyer_id, email)
            self.blast_recipients[params[0]] = {
                "id": params[0], "blast_id": params[1], "buyer_id": params[2],
                "email": params[3], "status": "queued", "error": None, "sent_at": None,
            }
            return "INSERT 0 1"
        if q.startswith("INSERT INTO lead_stage_history"):
            if len(params) == 3:
                # buyer-blast automation advance: from_stage 'Under Contract',
                # to_stage 'Sent to Buyers' and operator_id NULL are inlined —
                # params (id, lead_id, changed_at)
                self.lead_stage_history.append({
                    "id": params[0], "lead_id": params[1], "from_stage": "Under Contract",
                    "to_stage": "Sent to Buyers", "operator_id": None, "changed_at": params[2],
                })
            elif len(params) == 4:
                # documenso webhook variant: to_stage 'Under Contract' and
                # operator_id NULL are inlined — params (id, lead_id, from_stage, changed_at)
                self.lead_stage_history.append({
                    "id": params[0], "lead_id": params[1], "from_stage": params[2],
                    "to_stage": "Under Contract", "operator_id": None, "changed_at": params[3],
                })
            else:
                # leads service variant: all six params
                self.lead_stage_history.append({
                    "id": params[0], "lead_id": params[1], "from_stage": params[2],
                    "to_stage": params[3], "operator_id": params[4], "changed_at": params[5],
                })
            return "INSERT 0 1"
        if q.startswith("UPDATE buyers SET full_name") and "deleted_at = NULL" in q:
            # restore-on-resubscription: params
            # (full_name, phone, email, source, buyer_type, is_nationwide,
            #  now, facebook_url, list_id, origin_lead_id, origin_lead_source,
            #  qualified_at, qualification_source,
            #  mailing_address, mailing_city, mailing_state, mailing_zip,
            #  buyer_id)
            buyer_idx = params[17] if len(params) > 17 else (
                params[15] if len(params) > 15 else params[11]
            )
            row = self.buyers.get(buyer_idx)
            if not row:
                return "UPDATE 0"
            row.update({
                "full_name": params[0], "phone": params[1], "email": params[2],
                "source": params[3], "buyer_type": params[4],
                "is_nationwide": params[5], "updated_at": params[6],
                "facebook_url": params[7], "list_id": params[8],
                "deleted_at": None,
            })
            if params[9] is not None:
                row["origin_lead_id"] = params[9]
            if params[10] is not None:
                row["origin_lead_source"] = params[10]
            if len(params) > 17:
                if params[11] is not None and not row.get("qualified_at"):
                    row["qualified_at"] = params[11]
                if params[11] is not None and row.get("qualification_status") == "unqualified":
                    row["qualification_status"] = "qualified"
                if params[12] is not None and not row.get("qualification_source"):
                    row["qualification_source"] = params[12]
                row.update({
                    "mailing_address": params[13], "mailing_city": params[14],
                    "mailing_state": params[15], "mailing_zip": params[16],
                })
            return "UPDATE 1"
        if q.startswith("UPDATE buyers SET deleted_at"):
            # soft delete: params (now, buyer_id[, org])
            row = self.buyers.get(params[1])
            if not row or row.get("deleted_at") is not None:
                return "UPDATE 0"
            if len(params) > 2 and row.get("organization_id") not in (None, params[2]):
                return "UPDATE 0"
            row["deleted_at"] = params[0]
            row["updated_at"] = params[0]
            return "UPDATE 1"
        if "no_answer_count = no_answer_count + 1" in q:
            # record_no_answer: params (no_answer_list_id, now[, notes],
            # buyer_id[, org])
            has_org = "organization_id =" in q
            has_notes = "notes =" in q
            buyer_idx = 3 if has_notes else 2
            row = self.buyers.get(params[buyer_idx])
            if not row or row.get("deleted_at") is not None:
                return "UPDATE 0"
            if has_org and row.get("organization_id") not in (None, params[buyer_idx + 1]):
                return "UPDATE 0"
            row["list_id"] = params[0]
            row["no_answer_count"] = int(row.get("no_answer_count") or 0) + 1
            row["last_contacted_at"] = params[1]
            row["updated_at"] = params[1]
            if has_notes:
                row["notes"] = params[2]
            return "UPDATE 1"
        if q.startswith("UPDATE buyers SET qualified_at = COALESCE"):
            row = self.buyers.get(params[2])
            if row is not None and not row.get("qualified_at"):
                row["qualified_at"] = params[0]
                row["qualification_source"] = params[1]
                return "UPDATE 1"
            return "UPDATE 0"
        if q.startswith("UPDATE buyers SET qualification_status = $1, proof_of_funds_status = $2"):
            # verify_buyer explicit verification action
            has_org = "organization_id = $8" in q
            row = self.buyers.get(params[6])
            if not row or row.get("deleted_at") is not None:
                return "UPDATE 0"
            if has_org and row.get("organization_id") not in (None, params[7]):
                return "UPDATE 0"
            row["qualification_status"] = params[0]
            row["proof_of_funds_status"] = params[1]
            row["proof_of_funds_verified_at"] = params[2]
            row["last_qualification_date"] = params[3]
            if not row.get("qualified_at"):
                row["qualified_at"] = params[4]
            if not row.get("qualification_source"):
                row["qualification_source"] = params[5]
            row["updated_at"] = params[2]
            return "UPDATE 1"
        if q.startswith("UPDATE buyers SET"):
            # update_buyer: params ordered exactly like the SET clauses
            # (set_values..., now, buyer_id[, org])
            has_org = "organization_id =" in q
            buyer_id = params[-2] if has_org else params[-1]
            row = self.buyers.get(buyer_id)
            if not row or row.get("deleted_at") is not None:
                return "UPDATE 0"
            if has_org and row.get("organization_id") not in (None, params[-1]):
                return "UPDATE 0"
            set_part = q.split("SET", 1)[1].split("WHERE", 1)[0]
            for i, clause in enumerate(set_part.split(",")):
                col = clause.strip().split("=")[0].strip()
                row[col] = params[i]
            return "UPDATE 1"
        if q.startswith("UPDATE buyer_markets SET provenance"):
            m = self.buyer_markets.get(params[1])
            if not m:
                return "UPDATE 0"
            m["provenance"] = params[0]
            return "UPDATE 1"
        if q.startswith("DELETE FROM buyer_markets"):
            if "WHERE id = $1" in q:
                removed = self.buyer_markets.pop(params[0], None)
                return "DELETE 1" if removed else "DELETE 0"
            self.buyer_markets = {
                mid: m for mid, m in self.buyer_markets.items()
                if m["buyer_id"] != params[0]
            }
            return "DELETE 1"
        if q.startswith("UPDATE leads SET kanban_stage"):
            # Three shapes:
            #  - leads service: params (stage, offer_at, contract_at, now, lead_id[, org])
            #  - documenso webhook: params (now, documenso_document_id) with the
            #    stage inlined as 'Under Contract' and a WHERE on the envelope id
            #  - buyer-blast automation advance: params (lead_id, changed_at)
            #    with the stage inlined as 'Sent to Buyers' and a WHERE guard
            #    on the current stage ('Under Contract')
            if "documenso_document_id" in q:
                matched = [
                    lead for lead in self.leads.values()
                    if lead.get("documenso_document_id") == params[1]
                ]
                for lead in matched:
                    lead["kanban_stage"] = "Under Contract"
                    lead["contract_signed_at"] = params[0]
                    lead["updated_at"] = params[0]
                return f"UPDATE {len(matched)}"
            if "kanban_stage = 'Under Contract'" in q:
                row = self.leads.get(params[0])
                if (not row or row.get("deleted_at") is not None
                        or row.get("kanban_stage") != "Under Contract"):
                    return "UPDATE 0"
                row["kanban_stage"] = "Sent to Buyers"
                row["updated_at"] = params[1]
                return "UPDATE 1"
            row = self.leads.get(params[4])
            if not row or row.get("deleted_at") is not None:
                return "UPDATE 0"
            row["kanban_stage"] = params[0]
            if params[1]:
                row["offer_submitted_at"] = params[1]
            if params[2]:
                row["contract_signed_at"] = params[2]
            row["updated_at"] = params[3]
            return "UPDATE 1"
        if "UPDATE blast_queue SET status = 'cancelled', completed_at = $2, error = 'superseded" in q:
            # force-resend: retire any active blast so a fresh one can insert
            for row in self.blast_queue.values():
                if row["lead_id"] == params[0] and row["status"] in (
                    "awaiting_approval", "pending", "in_progress"
                ):
                    row["status"] = "cancelled"
                    row["completed_at"] = params[1]
                    row["error"] = "superseded by a new blast"
            return "UPDATE 1"
        if "UPDATE blast_queue SET status = 'pending'" in q and "status = 'awaiting_approval'" in q:
            row = self.blast_queue.get(params[0])
            if not row or row.get("status") != "awaiting_approval":
                return "UPDATE 0"
            if "organization_id = $11" in q or "organization_id = $2" in q:
                org_param = params[-1]
                if row.get("organization_id") != org_param:
                    return "UPDATE 0"
            row["status"] = "pending"
            if "snapshot_json = $5" in q:
                # New snapshot columns: params (id, distribution_id, subject,
                # html_body, snapshot_json, attachments_json, price_cents,
                # preview_hash, approved_by, approved_at[, org])
                row["error"] = None
                row["distribution_id"] = params[1]
                row["subject"] = params[2]
                row["html_body"] = params[3]
                row["snapshot_json"] = params[4]
                row["attachments_json"] = params[5]
                row["buyer_asking_price_cents"] = params[6]
                row["preview_hash"] = params[7]
                row["approved_by"] = params[8]
                row["approved_at"] = params[9]
            return "UPDATE 1"
        if "UPDATE blast_queue SET status = 'cancelled', completed_at = $2, error = 'cancelled by admin'" in q:
            row = self.blast_queue.get(params[0])
            if not row or row.get("status") != "awaiting_approval":
                return "UPDATE 0"
            if len(params) > 2 and row.get("organization_id") != params[2]:
                return "UPDATE 0"
            row["status"] = "cancelled"
            row["completed_at"] = params[1]
            row["error"] = "cancelled by admin"
            return "UPDATE 1"
        if "UPDATE leads SET contract_signed_at = COALESCE" in q:
            # repeated completion: refresh the signed-at ratchet only
            row = self.leads.get(params[0])
            if not row or row.get("deleted_at") is not None:
                return "UPDATE 0"
            row["contract_signed_at"] = row.get("contract_signed_at") or params[1]
            row["updated_at"] = params[1]
            return "UPDATE 1"
        # Buyer-facing distributions (migration 076)
        if "UPDATE blast_queue" in q and "snapshot_json = NULL" in q:
            covered = set(params[0])
            changed = 0
            for row in self.blast_queue.values():
                if row["lead_id"] in covered and row["status"] in (
                    "awaiting_approval", "pending"
                ):
                    was_pending = row["status"] == "pending"
                    row["status"] = "awaiting_approval"
                    for field in (
                        "subject", "html_body", "snapshot_json", "attachments_json",
                        "buyer_asking_price_cents", "preview_hash", "approved_by",
                    ):
                        row[field] = None
                    row["approved_at"] = None
                    row["started_at"] = None
                    if was_pending:
                        row["error"] = "Buyer-facing terms changed — review before sending"
                    changed += 1
            return f"UPDATE {changed}"
        if q.startswith("INSERT INTO buyer_distributions"):
            if "property_description" not in q:
                # Blank bootstrap insert from _ensure_distribution_for_lead:
                # params: id, org, lead_id, contract_doc, contract_key,
                # sale_basis, created_by, now
                self.buyer_distributions[params[0]] = {
                    "id": params[0], "organization_id": params[1],
                    "lead_id": params[2], "contract_document_id": params[3],
                    "contract_key": params[4],
                    "buyer_asking_price_cents": None,
                    "property_description": None, "estimated_arv_cents": None,
                    "estimated_renovation_cents": None,
                    "buyer_earnest_money_cents": None, "closing_deadline": None,
                    "property_information": None, "additional_terms": None,
                    "sale_basis": params[5], "disclosure_text": None,
                    "version": 1, "created_by": params[6],
                    "created_at": params[7], "updated_at": params[7],
                    "deleted_at": None,
                }
                return "INSERT 0 1"
            # params: id, org, lead_id, contract_doc, contract_key, price,
            # description, arv, renovation, earnest, deadline, info, terms,
            # sale_basis, disclosure, actor, now
            self.buyer_distributions[params[0]] = {
                "id": params[0], "organization_id": params[1],
                "lead_id": params[2], "contract_document_id": params[3],
                "contract_key": params[4],
                "buyer_asking_price_cents": params[5],
                "property_description": params[6],
                "estimated_arv_cents": params[7],
                "estimated_renovation_cents": params[8],
                "buyer_earnest_money_cents": params[9],
                "closing_deadline": params[10],
                "property_information": params[11],
                "additional_terms": params[12],
                "sale_basis": params[13], "disclosure_text": params[14],
                "version": 1, "created_by": params[15],
                "created_at": params[16], "updated_at": params[16],
                "deleted_at": None,
            }
            return "INSERT 0 1"
        if q.startswith("UPDATE buyer_distributions"):
            row = self.buyer_distributions.get(params[0])
            if not row or row.get("deleted_at") is not None:
                return "UPDATE 0"
            fields = (
                "lead_id", "contract_document_id", "contract_key",
                "buyer_asking_price_cents", "property_description",
                "estimated_arv_cents", "estimated_renovation_cents",
                "buyer_earnest_money_cents", "closing_deadline",
                "property_information", "additional_terms", "sale_basis",
                "disclosure_text", "version", "updated_at",
            )
            for idx, field in enumerate(fields, start=1):
                row[field] = params[idx]
            return "UPDATE 1"
        if q.startswith("INSERT INTO buyer_distribution_leads"):
            self.buyer_distribution_leads[(params[0], params[1])] = {
                "distribution_id": params[0], "lead_id": params[1],
                "position": params[2] if len(params) > 2 else 0,
            }
            return "INSERT 0 1"
        if q.startswith("DELETE FROM buyer_distribution_leads"):
            self.buyer_distribution_leads = {
                key: val for key, val in self.buyer_distribution_leads.items()
                if val["distribution_id"] != params[0]
            }
            return "DELETE 1"
        if q.startswith("UPDATE buyer_distribution_documents"):
            changed = 0
            for doc in self.buyer_distribution_documents.values():
                if doc["distribution_id"] == params[0] and doc.get("deleted_at") is None:
                    doc["deleted_at"] = params[1]
                    changed += 1
            return f"UPDATE {changed}"
        if q.startswith("INSERT INTO buyer_distribution_documents"):
            # params: id, distribution_id, document_id, title, filename,
            # storage_key, is_sensitive, approved_by, now (used for created_at)
            self.buyer_distribution_documents[params[0]] = {
                "id": params[0], "distribution_id": params[1],
                "document_id": params[2], "title": params[3],
                "filename": params[4], "storage_key": params[5],
                "is_sensitive": params[6], "approved_by": params[7],
                "approved_at": params[8], "created_at": params[8],
                "deleted_at": None,
            }
            return "INSERT 0 1"
        raise AssertionError(f"Unexpected execute: {q}")

    # ── transaction context manager (no-op on the in-memory store) ──────────

    async def __aenter__(self):
        return self

    async def __aexit__(self, exc_type, exc, tb):
        return False

    def acquire(self):
        """asyncpg pool.acquire() stand-in: yields self as the connection."""
        return self

    def transaction(self):
        return self


# ─────────────────────────────────────────────────────────────────────────────
# 1. Address market parsing
# ─────────────────────────────────────────────────────────────────────────────

def test_parse_address_market_full_address():
    assert parse_address_market("123 Main St, Nashville, TN 37201") == ("Nashville", "TN")


def test_parse_address_market_city_state_only():
    assert parse_address_market("Nashville, TN") == ("Nashville", "TN")


def test_parse_address_market_lowercase_and_extra_whitespace():
    assert parse_address_market("  123 Oak Ave,  memphis ,  tn  38103 ") == ("Memphis", "TN")


def test_parse_address_market_unparseable():
    assert parse_address_market("no commas here") == (None, None)
    assert parse_address_market(None) == (None, None)
    assert parse_address_market("") == (None, None)
    assert parse_address_market("123 Main St, Unknown") == (None, None)


# ─────────────────────────────────────────────────────────────────────────────
# 2. create_buyer: insert, duplicate email, restore-on-resubscription
# ─────────────────────────────────────────────────────────────────────────────

def test_create_buyer_inserts_with_markets():
    async def run():
        db = FakeDB()
        service = BuyerService(db)

        buyer = await service.create_buyer(
            "John Buyer", "555-0101", "john@example.com",
            [{"city": "Nashville", "state": "TN"}, {"city": None, "state": "TX"}],
            source="manual", organization_id="org-1",
        )

        assert buyer["full_name"] == "John Buyer"
        assert buyer["source"] == "manual"
        assert len(buyer["markets"]) == 2
        assert {m["state"] for m in buyer["markets"]} == {"TN", "TX"}

    asyncio.run(run())


def test_create_buyer_duplicate_email_raises():
    async def run():
        db = FakeDB()
        db.add_buyer("b-1", email="dup@example.com")
        service = BuyerService(db)

        with pytest.raises(BuyerEmailTakenError):
            await service.create_buyer(
                "Other", "555-0102", "dup@example.com",
                [{"city": "Nashville", "state": "TN"}],
            )

    asyncio.run(run())


def test_create_buyer_resubscription_restores_soft_deleted_row():
    async def run():
        db = FakeDB()
        db.add_buyer("b-1", email="back@example.com", deleted_at=_now())
        service = BuyerService(db)

        buyer = await service.create_buyer(
            "Back Again", "555-0103", "back@example.com",
            [{"city": "Knoxville", "state": "TN"}],
            source="public_form", organization_id="org-1",
        )

        assert buyer["id"] == "b-1"  # restored, not duplicated
        assert buyer["deleted_at"] is None
        assert buyer["full_name"] == "Back Again"
        assert buyer["source"] == "public_form"
        assert [m["city"] for m in buyer["markets"]] == ["Knoxville"]

    asyncio.run(run())


def test_create_buyer_without_email_inserts_null():
    async def run():
        db = FakeDB()
        service = BuyerService(db)

        # None and empty-string emails both become NULL and never hit dedup.
        buyer_none = await service.create_buyer(
            "No Email", "555-0104", None,
            [{"city": "Nashville", "state": "TN"}],
            source="dialer", organization_id="org-1",
        )
        buyer_blank = await service.create_buyer(
            "Also No Email", "555-0105", "   ",
            [{"city": "Memphis", "state": "TN"}],
            source="dialer", organization_id="org-1",
        )

        assert buyer_none["email"] is None
        assert buyer_blank["email"] is None
        assert len(db.buyers) == 2  # no false duplicate on NULL email

    asyncio.run(run())


def test_create_buyer_with_type_and_nationwide():
    async def run():
        db = FakeDB()
        service = BuyerService(db)

        buyer = await service.create_buyer(
            "Dev Buyer", "555-0106", "dev@example.com", [],
            source="manual", buyer_type="developer", is_nationwide=True,
            organization_id="org-1",
        )

        assert buyer["buyer_type"] == "developer"
        assert buyer["is_nationwide"] == 1  # DB stores INTEGER 0/1
        assert buyer["markets"] == []

    asyncio.run(run())


# ─────────────────────────────────────────────────────────────────────────────
# 3. match_buyers_for_lead
# ─────────────────────────────────────────────────────────────────────────────

def _seed_markets(db):
    db.add_buyer("b-nashville", email="nash@example.com")
    db.add_market("m-1", buyer_id="b-nashville", state="TN", city="Nashville")
    db.add_buyer("b-tn-wide", email="tn@example.com")
    db.add_market("m-2", buyer_id="b-tn-wide", state="TN")  # whole state
    db.add_buyer("b-memphis", email="mem@example.com")
    db.add_market("m-3", buyer_id="b-memphis", state="TN", city="Memphis")
    db.add_buyer("b-texas", email="tx@example.com")
    db.add_market("m-4", buyer_id="b-texas", state="TX")
    db.add_buyer("b-other-org", email="other@example.com", org_id="org-2")
    db.add_market("m-5", buyer_id="b-other-org", state="TN", city="Nashville")


def test_match_buyers_nashville_lead_gets_city_and_state_wide():
    async def run():
        db = FakeDB()
        _seed_markets(db)
        service = BuyerService(db)

        buyers = await service.match_buyers_for_lead(
            "123 Main St, Nashville, TN 37201", organization_id="org-1"
        )

        emails = {b["email"] for b in buyers}
        assert emails == {"nash@example.com", "tn@example.com"}
        assert "mem@example.com" not in emails
        assert "other@example.com" not in emails  # org-scoped out

    asyncio.run(run())


def test_match_buyers_case_insensitive_city_and_state():
    async def run():
        db = FakeDB()
        _seed_markets(db)
        service = BuyerService(db)

        buyers = await service.match_buyers_for_lead(
            "456 Oak Ave, NASHVILLE, tn 37203", organization_id="org-1"
        )

        assert {b["email"] for b in buyers} == {"nash@example.com", "tn@example.com"}

    asyncio.run(run())


def test_match_buyers_no_match_returns_empty():
    async def run():
        db = FakeDB()
        _seed_markets(db)
        service = BuyerService(db)

        assert await service.match_buyers_for_lead("9 Elm St, Boston, MA 02108", "org-1") == []
        assert await service.match_buyers_for_lead("unparseable", "org-1") == []
        assert await service.match_buyers_for_lead(None, "org-1") == []

    asyncio.run(run())


def test_match_buyers_shared_pool_matches_every_org():
    async def run():
        db = FakeDB()
        db.add_buyer("b-shared", email="shared@example.com", org_id=None)
        db.add_market("m-1", buyer_id="b-shared", state="TN", city="Nashville")
        db.add_buyer("b-org1", email="org1@example.com", org_id="org-1")
        db.add_market("m-2", buyer_id="b-org1", state="TN", city="Nashville")
        service = BuyerService(db)

        buyers = await service.match_buyers_for_lead("1 St, Nashville, TN 37201", "org-1")

        assert {b["email"] for b in buyers} == {"shared@example.com", "org1@example.com"}

    asyncio.run(run())


def test_match_buyers_skips_buyers_without_email():
    async def run():
        db = FakeDB()
        # A buyer qualified from a buyer list may have no email — blasts are
        # email-only, so it must not be selected as a recipient.
        db.add_buyer("b-no-email", email=None, org_id="org-1")
        db.add_market("m-1", buyer_id="b-no-email", state="TN", city="Nashville")
        db.add_buyer("b-has-email", email="yes@example.com", org_id="org-1")
        db.add_market("m-2", buyer_id="b-has-email", state="TN", city="Nashville")
        service = BuyerService(db)

        buyers = await service.match_buyers_for_lead("1 St, Nashville, TN 37201", "org-1")

        assert {b["email"] for b in buyers} == {"yes@example.com"}

    asyncio.run(run())


def test_match_buyers_includes_nationwide_buyer_for_any_market():
    async def run():
        db = FakeDB()
        # Nationwide buyer with no markets matches a lead in any state.
        db.add_buyer("b-nat", email="nat@example.com", is_nationwide=1)
        db.add_buyer("b-tx", email="tx@example.com")
        db.add_market("m-1", buyer_id="b-tx", state="TX", city="Dallas")
        service = BuyerService(db)

        buyers = await service.match_buyers_for_lead("9 Elm St, Boston, MA 02108", "org-1")

        assert {b["email"] for b in buyers} == {"nat@example.com"}

    asyncio.run(run())


# ─────────────────────────────────────────────────────────────────────────────
# 4. enqueue_blast: approval-queue pattern (queue + 202 shape, no auto-send)
# ─────────────────────────────────────────────────────────────────────────────

def test_enqueue_blast_creates_queue_recipients_and_waits_for_approval():
    async def run():
        db = FakeDB()
        _seed_markets(db)
        db.add_lead("lead-1", org_id="org-1", address="123 Main St, Nashville, TN 37201")
        bg = BackgroundTasks()
        service = BuyerService(db, background_tasks=bg)

        result = await service.enqueue_blast("lead-1", organization_id="org-1")

        assert result["status"] == "awaiting_approval"
        assert result["recipient_count"] == 2
        # Nothing is dispatched at enqueue time.
        assert bg.tasks == []
        blast = db.blast_queue[result["blast_id"]]
        assert blast["organization_id"] == "org-1"
        assert blast["status"] == "awaiting_approval"
        recipients = [r for r in db.blast_recipients.values()]
        assert len(recipients) == 2
        assert {r["email"] for r in recipients} == {"nash@example.com", "tn@example.com"}

    asyncio.run(run())


def test_enqueue_blast_without_background_tasks_still_queues():
    async def run():
        db = FakeDB()
        _seed_markets(db)
        db.add_lead("lead-1", org_id="org-1", address="123 Main St, Nashville, TN 37201")
        service = BuyerService(db)  # no BackgroundTasks (tests / direct calls)

        result = await service.enqueue_blast("lead-1", organization_id="org-1")

        assert result["status"] == "awaiting_approval"
        assert result["recipient_count"] == 2
        assert db.blast_queue[result["blast_id"]]["lead_id"] == "lead-1"

    asyncio.run(run())


def test_enqueue_blast_idempotency_gate_returns_existing():
    async def run():
        db = FakeDB()
        _seed_markets(db)
        db.add_lead("lead-1", org_id="org-1", address="123 Main St, Nashville, TN 37201")
        db.add_blast("blast-1", lead_id="lead-1", status="awaiting_approval")
        bg = BackgroundTasks()
        service = BuyerService(db, background_tasks=bg)

        result = await service.enqueue_blast("lead-1", organization_id="org-1")

        assert result["blast_id"] == "blast-1"
        assert result["status"] == "awaiting_approval"
        assert bg.tasks == []  # no dispatch is ever registered at enqueue

    asyncio.run(run())


def test_enqueue_blast_force_bypasses_gate():
    async def run():
        db = FakeDB()
        _seed_markets(db)
        db.add_lead("lead-1", org_id="org-1", address="123 Main St, Nashville, TN 37201")
        db.add_blast("blast-1", lead_id="lead-1", status="in_progress")
        bg = BackgroundTasks()
        service = BuyerService(db, background_tasks=bg)

        result = await service.enqueue_blast("lead-1", organization_id="org-1", force=True)

        assert result["blast_id"] != "blast-1"
        assert result["status"] == "awaiting_approval"
        assert bg.tasks == []
        assert db.blast_queue["blast-1"]["status"] == "cancelled"
        assert len([r for r in db.blast_recipients.values()]) == 2

    asyncio.run(run())


def test_enqueue_blast_two_calls_produce_one_blast_row():
    async def run():
        db = FakeDB()
        _seed_markets(db)
        db.add_lead("lead-1", org_id="org-1", address="123 Main St, Nashville, TN 37201")
        bg = BackgroundTasks()
        service = BuyerService(db, background_tasks=bg)

        # Two webhook conversions of the same lead (concurrent/replayed): the
        # ON CONFLICT partial-unique-index insert lets exactly one through and
        # echoes it for the loser — never two active blasts.
        first = await service.enqueue_blast("lead-1", organization_id="org-1")
        second = await service.enqueue_blast("lead-1", organization_id="org-1")

        assert len(db.blast_queue) == 1
        assert first["blast_id"] == second["blast_id"]
        assert bg.tasks == []

    asyncio.run(run())


def test_enqueue_blast_missing_lead_returns_none():
    async def run():
        db = FakeDB()
        _seed_markets(db)
        service = BuyerService(db)

        assert await service.enqueue_blast("nope", organization_id="org-1") is None

    asyncio.run(run())


# ─────────────────────────────────────────────────────────────────────────────
# 4b. approve / cancel: the human gate before any email is sent
# ─────────────────────────────────────────────────────────────────────────────

def test_approve_blast_moves_to_pending_and_registers_task():
    async def run():
        db = FakeDB()
        _seed_markets(db)
        db.add_lead("lead-1", org_id="org-1", address="123 Main St, Nashville, TN 37201")
        db.add_distribution("dist-1", lead_id="lead-1", buyer_asking_price_cents=16000000)
        service = BuyerService(db)
        queued = await service.enqueue_blast("lead-1", organization_id="org-1")

        bg = BackgroundTasks()
        approved = await service.approve_blast(
            queued["blast_id"], organization_id="org-1", background_tasks=bg,
        )

        assert approved["status"] == "pending"
        assert db.blast_queue[queued["blast_id"]]["status"] == "pending"
        assert len(bg.tasks) == 1
        assert bg.tasks[0].func is process_buyer_blast
        assert bg.tasks[0].args == (queued["blast_id"],)

    asyncio.run(run())


def test_approve_blast_rejects_zero_recipients():
    async def run():
        db = FakeDB()
        # No buyers seeded for this market.
        db.add_lead("lead-1", org_id="org-1", address="123 Main St, Nashville, TN 37201")
        service = BuyerService(db)
        queued = await service.enqueue_blast("lead-1", organization_id="org-1")
        assert queued["recipient_count"] == 0

        try:
            await service.approve_blast(queued["blast_id"], organization_id="org-1")
        except BuyerBlastStateError:
            pass
        else:
            raise AssertionError("expected BuyerBlastStateError")

        # Still queued, not silently completed.
        assert db.blast_queue[queued["blast_id"]]["status"] == "awaiting_approval"

    asyncio.run(run())


def test_approve_blast_conflicts_when_not_awaiting_approval():
    async def run():
        db = FakeDB()
        db.add_blast("blast-1", lead_id="lead-1", status="completed")
        service = BuyerService(db)

        try:
            await service.approve_blast("blast-1", organization_id="org-1")
        except BuyerBlastStateError:
            pass
        else:
            raise AssertionError("expected BuyerBlastStateError")

    asyncio.run(run())


def test_approve_blast_missing_returns_none():
    async def run():
        db = FakeDB()
        service = BuyerService(db)
        assert await service.approve_blast("nope", organization_id="org-1") is None

    asyncio.run(run())


def test_cancel_blast_marks_cancelled_without_sending():
    async def run():
        db = FakeDB()
        _seed_markets(db)
        db.add_lead("lead-1", org_id="org-1", address="123 Main St, Nashville, TN 37201")
        service = BuyerService(db)
        queued = await service.enqueue_blast("lead-1", organization_id="org-1")

        cancelled = await service.cancel_blast(queued["blast_id"], organization_id="org-1")

        assert cancelled["status"] == "cancelled"
        row = db.blast_queue[queued["blast_id"]]
        assert row["status"] == "cancelled"
        assert row["completed_at"] is not None

    asyncio.run(run())


def test_cancel_blast_rejects_already_approved():
    async def run():
        db = FakeDB()
        db.add_blast("blast-1", lead_id="lead-1", status="pending")
        service = BuyerService(db)

        try:
            await service.cancel_blast("blast-1", organization_id="org-1")
        except BuyerBlastStateError:
            pass
        else:
            raise AssertionError("expected BuyerBlastStateError")

    asyncio.run(run())


# ─────────────────────────────────────────────────────────────────────────────
# 5. list_buyers pagination + markets
# ─────────────────────────────────────────────────────────────────────────────

def test_list_buyers_pagination_and_clamp():
    async def run():
        db = FakeDB()
        for i in range(15):
            db.add_buyer(f"b-{i}", email=f"buyer{i}@example.com")
        service = BuyerService(db)

        buyers, total = await service.list_buyers(page=1, per_page=10, organization_id="org-1")
        assert total == 15
        assert len(buyers) == 10
        buyers2, _ = await service.list_buyers(page=2, per_page=10, organization_id="org-1")
        assert len(buyers2) == 5

        # per_page clamp to 100
        buyers3, _ = await service.list_buyers(page=1, per_page=500, organization_id="org-1")
        assert len(buyers3) == 15

    asyncio.run(run())


def test_list_buyers_attaches_markets():
    async def run():
        db = FakeDB()
        db.add_buyer("b-1", email="a@example.com")
        db.add_market("m-1", buyer_id="b-1", state="TN", city="Nashville")
        service = BuyerService(db)

        buyers, _ = await service.list_buyers(organization_id="org-1")

        assert len(buyers[0]["markets"]) == 1
        market = buyers[0]["markets"][0]
        assert market["id"] == "m-1"
        assert market["buyer_id"] == "b-1"
        assert market["city"] == "Nashville"
        assert market["state"] == "TN"
        assert market["provenance"] == "legacy_inference"

    asyncio.run(run())


# ─────────────────────────────────────────────────────────────────────────────
# 6. update_buyer / soft_delete_buyer
# ─────────────────────────────────────────────────────────────────────────────

def test_update_buyer_fields_and_markets():
    async def run():
        db = FakeDB()
        db.add_buyer("b-1", email="a@example.com")
        db.add_market("m-1", buyer_id="b-1", state="TN", city="Nashville")
        service = BuyerService(db)

        buyer = await service.update_buyer(
            "b-1",
            {"full_name": "Renamed", "markets": [{"city": None, "state": "TX"}]},
            organization_id="org-1",
        )

        assert buyer["full_name"] == "Renamed"
        assert [m["state"] for m in buyer["markets"]] == ["TX"]
        assert db.buyer_markets == {} or all(
            m["buyer_id"] != "b-1" or m["state"] == "TX" for m in db.buyer_markets.values()
        )

    asyncio.run(run())


def test_update_buyer_missing_returns_none():
    async def run():
        service = BuyerService(FakeDB())
        assert await service.update_buyer("nope", {"full_name": "X"}, organization_id="org-1") is None

    asyncio.run(run())


def test_update_buyer_type_and_nationwide():
    async def run():
        db = FakeDB()
        db.add_buyer("b-1", email="a@example.com")
        service = BuyerService(db)

        buyer = await service.update_buyer(
            "b-1", {"buyer_type": "developer", "is_nationwide": True},
            organization_id="org-1",
        )

        assert buyer["buyer_type"] == "developer"
        assert buyer["is_nationwide"] == 1

    asyncio.run(run())


def test_update_buyer_rejects_duplicate_email():
    async def run():
        db = FakeDB()
        db.add_buyer("b-1", email="one@example.com")
        db.add_buyer("b-2", email="two@example.com")
        service = BuyerService(db)

        try:
            await service.update_buyer(
                "b-1", {"email": "two@example.com"}, organization_id="org-1"
            )
            raise AssertionError("expected BuyerEmailTakenError")
        except BuyerEmailTakenError:
            pass

        # Keeping the same buyer's own email is allowed (self excluded).
        buyer = await service.update_buyer(
            "b-1", {"email": "one@example.com"}, organization_id="org-1"
        )
        assert buyer["email"] == "one@example.com"

    asyncio.run(run())


def test_router_update_buyer_duplicate_email_returns_409():
    async def run():
        db = FakeDB()
        db.add_buyer("b-1", email="one@example.com")
        db.add_buyer("b-2", email="two@example.com")
        try:
            await router_update_buyer(
                _request(db), "b-1",
                BuyerUpdateRequest(email="two@example.com"),
                current_user=_admin_user(),
            )
            raise AssertionError("expected HTTPException")
        except HTTPException as e:
            assert e.status_code == 409
            assert e.detail["type"] == "https://dba-system.example.com/errors/duplicate-email"

    asyncio.run(run())


def test_soft_delete_buyer():
    async def run():
        db = FakeDB()
        db.add_buyer("b-1", email="a@example.com")
        service = BuyerService(db)

        assert await service.soft_delete_buyer("b-1", organization_id="org-1") is True
        assert db.buyers["b-1"]["deleted_at"] is not None
        # second delete is a no-op
        assert await service.soft_delete_buyer("b-1", organization_id="org-1") is False
        assert await service.soft_delete_buyer("nope", organization_id="org-1") is False

    asyncio.run(run())


# ─────────────────────────────────────────────────────────────────────────────
# 7. Schema normalization
# ─────────────────────────────────────────────────────────────────────────────

def test_market_input_normalization():
    m = BuyerMarketInput(city=" nashville ", state=" tn ")
    assert m.city == "Nashville"
    assert m.state == "TN"

    m2 = BuyerMarketInput(city="   ", state="Tn")
    assert m2.city is None  # blank city = entire state
    assert m2.state == "TN"

    m3 = BuyerMarketInput(state="TX")
    assert m3.city is None

    with pytest.raises(ValidationError):
        BuyerMarketInput(state="Tennessee")


def test_signup_request_normalization_and_validation():
    req = BuyerSignupRequest(
        full_name="Jane", phone="555-0100", email="  JANE@Example.COM  ",
        markets=[{"city": "Nashville", "state": "tn"}],
    )
    assert req.email == "jane@example.com"
    assert req.markets[0].state == "TN"

    with pytest.raises(ValidationError):
        BuyerSignupRequest(full_name="Jane", phone="555-0100", email="j@e.com", markets=[])


def test_signup_request_email_is_optional():
    # Email is not required; blank collapses to None.
    req = BuyerSignupRequest(
        full_name="Jane", phone="555-0100", markets=[{"state": "TN"}],
    )
    assert req.email is None
    assert BuyerSignupRequest(
        full_name="Jane", phone="555-0100", email="   ",
        markets=[{"state": "TN"}],
    ).email is None


def test_signup_request_buyer_type_and_nationwide():
    # Nationwide buyers may have no markets.
    nationwide = BuyerSignupRequest(full_name="A", phone="555-0100", is_nationwide=True)
    assert nationwide.buyer_type == "buyer"  # default
    assert nationwide.is_nationwide is True
    assert nationwide.markets == []

    # buyer_type is trimmed/lowercased and validated.
    dev = BuyerSignupRequest(
        full_name="A", phone="555-0100", buyer_type=" Developer ",
        is_nationwide=True,
    )
    assert dev.buyer_type == "developer"

    with pytest.raises(ValidationError):
        BuyerSignupRequest(
            full_name="A", phone="555-0100", buyer_type="flipper",
            markets=[{"state": "TN"}],
        )

    # Not nationwide => at least one market is required.
    with pytest.raises(ValidationError):
        BuyerSignupRequest(full_name="A", phone="555-0100")


def test_buyer_response_coerces_type_and_nationwide_flag():
    resp = BuyerResponse(
        id="b-1", full_name="A", phone="555-0100", email=None, source="manual",
        buyer_type="developer", is_nationwide=1, created_at="t", updated_at="t",
    )
    assert resp.buyer_type == "developer"
    assert resp.is_nationwide is True

    default = BuyerResponse(
        id="b-2", full_name="B", phone="555-0101", email=None, source="manual",
        created_at="t", updated_at="t",
    )
    assert default.buyer_type == "buyer"
    assert default.is_nationwide is False


def test_blast_trigger_request_force_default():
    req = BlastTriggerRequest()
    assert req.force is False
    req2 = BlastTriggerRequest(force=True)
    assert req2.force is True


# ─────────────────────────────────────────────────────────────────────────────
# 8-10. Router handlers (RFC 7807 shapes)
# ─────────────────────────────────────────────────────────────────────────────

def _request(db):
    return SimpleNamespace(
        url=SimpleNamespace(path="/api/buyers/signup"),
        app=SimpleNamespace(state=SimpleNamespace(db=db)),
    )


def _admin_user(org="org-1"):
    return {"role": "admin", "organization_id": org, "sub": "admin"}


def test_signup_buyer_201():
    async def run():
        db = FakeDB()
        result = await signup_buyer(_request(db), BuyerSignupRequest(
            full_name="Web Buyer", phone="555-0200", email="web@example.com",
            markets=[{"state": "TN"}],
        ), _limited=None)

        assert result.full_name == "Web Buyer"
        assert result.source == "public_form"
        assert result.organization_id is None  # shared pool
        assert result.markets[0].state == "TN"
        assert result.markets[0].city is None

    asyncio.run(run())


def test_signup_buyer_duplicate_409_rfc7807():
    async def run():
        db = FakeDB()
        db.add_buyer("b-1", email="web@example.com")
        try:
            await signup_buyer(_request(db), BuyerSignupRequest(
                full_name="Web Buyer", phone="555-0200", email="web@example.com",
                markets=[{"state": "TN"}],
            ), _limited=None)
            raise AssertionError("expected HTTPException")
        except HTTPException as e:
            assert e.status_code == 409
            assert e.detail["type"] == "https://dba-system.example.com/errors/duplicate-resource"
            assert e.detail["status"] == 409
            assert e.detail["detail"] == "A buyer with this email already exists."
            assert "instance" in e.detail

    asyncio.run(run())


def test_trigger_blast_202_shape_queues_for_approval():
    async def run():
        db = FakeDB()
        db.add_buyer("b-1", email="a@example.com")
        db.add_market("m-1", buyer_id="b-1", state="TN", city="Nashville")
        db.add_lead("lead-1", org_id="org-1", address="123 Main St, Nashville, TN 37201")
        result = await trigger_blast(
            _request(db), "lead-1", BlastTriggerRequest(force=False),
            current_user=_admin_user(),
        )

        assert result.blast_id
        assert result.lead_id == "lead-1"
        assert result.status == "awaiting_approval"
        assert result.recipient_count == 1
        # No send task is registered until an admin approves the blast.
        assert db.blast_queue[result.blast_id]["status"] == "awaiting_approval"

    asyncio.run(run())


def test_approve_blast_route_dispatches_or_409s():
    async def run():
        db = FakeDB()
        db.add_buyer("b-1", email="a@example.com")
        db.add_market("m-1", buyer_id="b-1", state="TN", city="Nashville")
        db.add_lead("lead-1", org_id="org-1", address="123 Main St, Nashville, TN 37201")
        db.add_distribution("dist-1", lead_id="lead-1", buyer_asking_price_cents=16000000)
        queued = await trigger_blast(
            _request(db), "lead-1", BlastTriggerRequest(),
            current_user=_admin_user(),
        )

        bg = BackgroundTasks()
        approved = await approve_blast(
            _request(db), queued.blast_id,
            background_tasks=bg,
            current_user=_admin_user(),
        )
        assert approved.status == "pending"
        assert bg.tasks[0].args == (queued.blast_id,)

        # A second approval loses the CAS and surfaces RFC 7807 409.
        try:
            await approve_blast(
                _request(db), queued.blast_id,
                background_tasks=BackgroundTasks(),
                current_user=_admin_user(),
            )
            raise AssertionError("expected HTTPException")
        except HTTPException as e:
            assert e.status_code == 409
            assert e.detail["type"] == "https://dba-system.example.com/errors/conflict"
            assert e.detail["status"] == 409

    asyncio.run(run())


def test_cancel_blast_route_marks_cancelled():
    async def run():
        db = FakeDB()
        db.add_buyer("b-1", email="a@example.com")
        db.add_market("m-1", buyer_id="b-1", state="TN", city="Nashville")
        db.add_lead("lead-1", org_id="org-1", address="123 Main St, Nashville, TN 37201")
        queued = await trigger_blast(
            _request(db), "lead-1", BlastTriggerRequest(),
            current_user=_admin_user(),
        )

        cancelled = await cancel_blast(
            _request(db), queued.blast_id, current_user=_admin_user(),
        )
        assert cancelled.status == "cancelled"
        assert db.blast_queue[queued.blast_id]["status"] == "cancelled"

    asyncio.run(run())


def test_trigger_blast_missing_lead_404_rfc7807():
    async def run():
        db = FakeDB()
        try:
            await trigger_blast(
                _request(db), "nope", BlastTriggerRequest(),
                current_user=_admin_user(),
            )
            raise AssertionError("expected HTTPException")
        except HTTPException as e:
            assert e.status_code == 404
            assert e.detail["type"] == "https://dba-system.example.com/errors/not-found"
            assert "does not exist" in e.detail["detail"]

    asyncio.run(run())


def test_admin_create_update_delete_handlers():
    async def run():
        db = FakeDB()

        created = await router_create_buyer(
            _request(db), BuyerCreateRequest(
                full_name="Manual", phone="555-0300", email="manual@example.com",
                markets=[{"city": "Memphis", "state": "TN"}],
            ),
            current_user=_admin_user(),
        )
        assert created.source == "manual"
        assert created.organization_id == "org-1"

        updated = await router_update_buyer(
            _request(db), created.id,
            BuyerUpdateRequest(full_name="Manual Renamed"),
            current_user=_admin_user(),
        )
        assert updated.full_name == "Manual Renamed"

        response = await router_delete_buyer(_request(db), created.id, current_user=_admin_user())
        assert response.status_code == 204

        # delete of a missing buyer -> 404 RFC 7807
        try:
            await router_delete_buyer(_request(db), created.id, current_user=_admin_user())
            raise AssertionError("expected HTTPException")
        except HTTPException as e:
            assert e.status_code == 404
            assert e.detail["type"] == "https://dba-system.example.com/errors/not-found"

    asyncio.run(run())


def test_list_buyers_envelope():
    async def run():
        db = FakeDB()
        db.add_buyer("b-1", email="a@example.com")
        result = await router_list_buyers(
            _request(db), page=1, per_page=10, current_user=_admin_user(),
        )
        assert result.total == 1
        assert result.page == 1
        assert result.pages == 1
        assert result.items[0].email == "a@example.com"

    asyncio.run(run())


# ─────────────────────────────────────────────────────────────────────────────
# 11. Leads hook: stage -> Under Contract enqueues a blast (no regression)
# ─────────────────────────────────────────────────────────────────────────────

def test_update_lead_stage_to_under_contract_enqueues_blast():
    async def run():
        db = FakeDB()
        _seed_markets(db)
        db.add_lead("lead-1", org_id="org-1", address="123 Main St, Nashville, TN 37201",
                    kanban_stage="Offer Submitted")
        bg = BackgroundTasks()
        service = LeadService(db)
        lead = await service.update_lead_stage(
            "lead-1", "Under Contract",
            operator_id="alice", organization_id="org-1",
            background_tasks=bg,
        )

        assert lead["kanban_stage"] == "Under Contract"
        # The blast is queued for approval; nothing is dispatched automatically.
        assert bg.tasks == []
        assert len(db.blast_queue) == 1
        blast_id = next(iter(db.blast_queue))
        assert db.blast_queue[blast_id]["lead_id"] == "lead-1"
        assert db.blast_queue[blast_id]["status"] == "awaiting_approval"
        assert len([r for r in db.blast_recipients.values() if r["blast_id"] == blast_id]) == 2

    asyncio.run(run())


def test_update_lead_stage_other_stages_do_not_enqueue():
    async def run():
        db = FakeDB()
        _seed_markets(db)
        db.add_lead("lead-1", org_id="org-1", address="123 Main St, Nashville, TN 37201",
                    kanban_stage="Ingested")
        bg = BackgroundTasks()
        service = LeadService(db)
        await service.update_lead_stage(
            "lead-1", "Offer Submitted",
            operator_id="alice", organization_id="org-1",
            background_tasks=bg,
        )

        assert bg.tasks == []
        assert db.blast_queue == {}


def test_update_lead_stage_noop_to_same_stage_does_not_enqueue():
    async def run():
        db = FakeDB()
        _seed_markets(db)
        db.add_lead("lead-1", org_id="org-1", address="123 Main St, Nashville, TN 37201",
                    kanban_stage="Under Contract")
        bg = BackgroundTasks()
        service = LeadService(db)
        await service.update_lead_stage(
            "lead-1", "Under Contract",
            operator_id="alice", organization_id="org-1",
            background_tasks=bg,
        )

        assert bg.tasks == []
        assert db.blast_queue == {}


# ─────────────────────────────────────────────────────────────────────────────
# 12. Documenso webhook hook: enqueue once, never fail the ACK
# ─────────────────────────────────────────────────────────────────────────────

class DocumensoFakeDB(FakeDB):
    """FakeDB + the documenso webhook document-mirror queries."""

    def __init__(self):
        super().__init__()
        self.documents = {}
        self.document_events = []

    def add_document(self, doc_id, *, documenso_document_id, lead_id, org_id="org-1"):
        self.documents[doc_id] = {
            "id": doc_id, "organization_id": org_id, "lead_id": lead_id,
            "documenso_document_id": documenso_document_id,
            "pdf_storage_key": None, "status": "sent", "deleted_at": None,
        }

    async def fetchrow(self, query, *params):
        q = self._normalize(query)
        if "FROM leads WHERE documenso_document_id" in q:
            for lead in self.leads.values():
                if lead.get("documenso_document_id") == params[0]:
                    return dict(lead)
            return None
        if "FROM documents WHERE documenso_document_id" in q:
            for doc in self.documents.values():
                if doc.get("documenso_document_id") == params[0] and doc.get("deleted_at") is None:
                    return dict(doc)
            return None
        return await super().fetchrow(query, *params)

    async def fetch(self, query, *params):
        q = self._normalize(query)
        if "SELECT id FROM documents WHERE documenso_document_id" in q:
            return [
                {"id": doc_id}
                for doc_id, doc in self.documents.items()
                if doc.get("documenso_document_id") == params[0] and doc.get("deleted_at") is None
            ]
        if "SELECT * FROM documents WHERE documenso_document_id" in q:
            return [
                dict(doc) for doc in self.documents.values()
                if doc.get("documenso_document_id") == params[0] and doc.get("deleted_at") is None
            ]
        return await super().fetch(query, *params)

    async def execute(self, query, *params):
        q = self._normalize(query)
        if q.startswith("UPDATE documents SET status"):
            matched = [
                doc_id for doc_id, doc in self.documents.items()
                if doc.get("documenso_document_id") == params[0]
            ]
            for doc_id in matched:
                self.documents[doc_id]["status"] = "completed"
            return f"UPDATE {len(matched)}"
        if q.startswith("UPDATE documents SET pdf_storage_key"):
            return "UPDATE 1"
        if q.startswith("INSERT INTO document_events"):
            self.document_events.append({"id": params[0]})
            return "INSERT 0 1"
        return await super().execute(query, *params)


class FakeDocumenso:
    async def download_completed_pdf(self, document_id):
        return b"%PDF-1.4 signed"


class FakeStorage:
    async def put_object(self, key, body, content_type="application/pdf"):
        self.put_keys.append(key)

    def __init__(self):
        self.put_keys = []


def _webhook(doc_id):
    return {"event": "document.completed", "data": {"id": doc_id, "status": "COMPLETED"}}


def test_documenso_webhook_enqueues_blast_once_across_redelivery():
    async def run():
        db = DocumensoFakeDB()
        _seed_markets(db)
        db.add_lead("lead-1", org_id="org-1", address="123 Main St, Nashville, TN 37201",
                    kanban_stage="Offer Submitted", documenso_document_id="doc-1")
        db.add_document("d-1", documenso_document_id="doc-1", lead_id="lead-1")
        bg = BackgroundTasks()
        service = OfferService(db, documenso_svc=FakeDocumenso(), storage=FakeStorage())
        await service.handle_webhook(_webhook("doc-1"), background_tasks=bg)
        # Documenso redelivers the same completion — must not double-blast
        await service.handle_webhook(_webhook("doc-1"), background_tasks=bg)

        assert db.leads["lead-1"]["kanban_stage"] == "Under Contract"
        # No email is sent at webhook time: the blast waits for admin approval.
        assert bg.tasks == []
        blob_history = [h for h in db.lead_stage_history if h.get("to_stage") == "Under Contract"]
        assert len(blob_history) == 1  # compare-and-swap: transitioned once
        assert len(db.blast_queue) == 1
        blast_id = next(iter(db.blast_queue))
        assert db.blast_queue[blast_id]["lead_id"] == "lead-1"
        assert db.blast_queue[blast_id]["status"] == "awaiting_approval"
        assert len([r for r in db.blast_recipients.values() if r["blast_id"] == blast_id]) == 2

    asyncio.run(run())


def test_documenso_webhook_blast_failure_does_not_break_ack():
    async def run():
        db = DocumensoFakeDB()
        db.add_lead("lead-1", org_id="org-1", address="123 Main St, Nashville, TN 37201",
                    kanban_stage="Offer Submitted", documenso_document_id="doc-1")
        db.add_document("d-1", documenso_document_id="doc-1", lead_id="lead-1")

        # A failing queue write must never fail the webhook ACK (Documenso
        # would retry forever); the lead still transitions Under Contract.
        original = BuyerService.enqueue_blast

        async def exploding_enqueue(self, *args, **kwargs):
            raise RuntimeError("queue unavailable")

        BuyerService.enqueue_blast = exploding_enqueue
        try:
            service = OfferService(db, documenso_svc=FakeDocumenso(), storage=FakeStorage())
            await service.handle_webhook(_webhook("doc-1"), background_tasks=BackgroundTasks())
        finally:
            BuyerService.enqueue_blast = original

        assert db.leads["lead-1"]["kanban_stage"] == "Under Contract"

    asyncio.run(run())


# ─────────────────────────────────────────────────────────────────────────────
# 13. Automation stage advance: Under Contract -> Sent to Buyers (migration 019)
# ─────────────────────────────────────────────────────────────────────────────

def test_advance_lead_after_blast_moves_under_contract_to_sent_to_buyers():
    async def run():
        db = FakeDB()
        db.add_lead("lead-1", org_id="org-1", kanban_stage="Under Contract")
        service = BuyerService(db)

        advanced = await service.advance_lead_after_blast("lead-1", _now())

        assert advanced is True
        assert db.leads["lead-1"]["kanban_stage"] == "Sent to Buyers"
        assert len(db.lead_stage_history) == 1
        h = db.lead_stage_history[0]
        assert h["lead_id"] == "lead-1"
        assert h["from_stage"] == "Under Contract"
        assert h["to_stage"] == "Sent to Buyers"
        assert h["operator_id"] is None  # system-driven, no operator

    asyncio.run(run())


def test_advance_lead_after_blast_noop_when_not_under_contract():
    async def run():
        db = FakeDB()
        # Already advanced — the admin force-resend of a completed blast must
        # not re-record the transition.
        db.add_lead("lead-1", org_id="org-1", kanban_stage="Sent to Buyers")
        # Never reached the contract stage.
        db.add_lead("lead-2", org_id="org-1", kanban_stage="Offer Submitted")
        service = BuyerService(db)

        assert await service.advance_lead_after_blast("lead-1", _now()) is False
        assert await service.advance_lead_after_blast("lead-2", _now()) is False
        assert db.lead_stage_history == []
        assert db.leads["lead-1"]["kanban_stage"] == "Sent to Buyers"
        assert db.leads["lead-2"]["kanban_stage"] == "Offer Submitted"

    asyncio.run(run())


def test_advance_lead_after_blast_noop_when_lead_deleted():
    async def run():
        db = FakeDB()
        db.add_lead("lead-1", org_id="org-1", kanban_stage="Under Contract")
        db.leads["lead-1"]["deleted_at"] = _now()
        service = BuyerService(db)

        assert await service.advance_lead_after_blast("lead-1", _now()) is False
        assert db.lead_stage_history == []

    asyncio.run(run())


# ─────────────────────────────────────────────────────────────────────────────
# 14. Facebook source + list search/filters (migration 046)
# ─────────────────────────────────────────────────────────────────────────────

def test_valid_buyer_sources_includes_facebook():
    assert set(VALID_BUYER_SOURCES) == {"manual", "public_form", "dialer", "facebook", "import"}


def test_buyer_create_request_normalizes_facebook_url():
    req = BuyerCreateRequest(
        full_name="A", phone="555-0100",
        markets=[{"state": "TN"}],
        facebook_url="  facebook.com/a  ",
    )
    # A bare host gets an https:// scheme so the stored link is clickable.
    assert req.facebook_url == "https://facebook.com/a"

    blank = BuyerCreateRequest(
        full_name="A", phone="555-0100", markets=[{"state": "TN"}],
        facebook_url="   ",
    )
    assert blank.facebook_url is None


def test_buyer_update_request_normalizes_facebook_url():
    upd = BuyerUpdateRequest(facebook_url="http://facebook.com/b")
    assert upd.facebook_url == "http://facebook.com/b"
    cleared = BuyerUpdateRequest(facebook_url="")
    assert cleared.facebook_url is None


def test_create_buyer_facebook_url_promotes_source():
    async def run():
        db = FakeDB()
        service = BuyerService(db)
        buyer = await service.create_buyer(
            "FB Buyer", "555-0400", "fb@example.com",
            [{"city": "Nashville", "state": "TN"}],
            source="manual", organization_id="org-1",
            facebook_url="https://facebook.com/fb.buyer",
        )
        assert buyer["source"] == "facebook"
        assert buyer["facebook_url"] == "https://facebook.com/fb.buyer"

    asyncio.run(run())


def test_create_buyer_without_facebook_url_stays_manual():
    async def run():
        db = FakeDB()
        service = BuyerService(db)
        buyer = await service.create_buyer(
            "Plain", "555-0401", "plain@example.com",
            [{"city": "Nashville", "state": "TN"}],
            source="manual", organization_id="org-1",
        )
        assert buyer["source"] == "manual"
        assert buyer["facebook_url"] is None

    asyncio.run(run())


def test_create_buyer_non_manual_source_keeps_its_source():
    async def run():
        db = FakeDB()
        service = BuyerService(db)
        buyer = await service.create_buyer(
            "Signup", "555-0402", "signup@example.com",
            [{"city": "Nashville", "state": "TN"}],
            source="public_form", organization_id="org-1",
            facebook_url="https://facebook.com/signup",
        )
        # The URL is stored, but a signup buyer is never re-tagged 'facebook'.
        assert buyer["source"] == "public_form"
        assert buyer["facebook_url"] == "https://facebook.com/signup"

    asyncio.run(run())


def test_update_buyer_promotes_and_demotes_facebook_source():
    async def run():
        db = FakeDB()
        db.add_buyer("b-1", email="b1@example.com")
        service = BuyerService(db)

        promoted = await service.update_buyer(
            "b-1", {"facebook_url": "https://facebook.com/b1"},
            organization_id="org-1",
        )
        assert promoted["source"] == "facebook"
        assert promoted["facebook_url"] == "https://facebook.com/b1"

        demoted = await service.update_buyer(
            "b-1", {"facebook_url": None}, organization_id="org-1",
        )
        assert demoted["source"] == "manual"
        assert demoted["facebook_url"] is None

    asyncio.run(run())


def test_update_buyer_dialer_source_not_rewritten_by_facebook_url():
    async def run():
        db = FakeDB()
        db.add_buyer("b-1", email="b1@example.com", source="dialer")
        service = BuyerService(db)
        updated = await service.update_buyer(
            "b-1", {"facebook_url": "https://facebook.com/b1"},
            organization_id="org-1",
        )
        assert updated["source"] == "dialer"

    asyncio.run(run())


def test_list_buyers_search_type_source_market_filters():
    async def run():
        db = FakeDB()
        db.add_buyer("b-1", email="alice@example.com", full_name="Alice Anderson")
        db.add_market("m-1", buyer_id="b-1", state="TN", city="Nashville")
        db.add_buyer("b-2", email="bob@example.com", full_name="Bob Brown",
                     buyer_type="developer", source="facebook",
                     facebook_url="https://facebook.com/bob")
        db.add_market("m-2", buyer_id="b-2", state="TX", city=None)
        db.add_buyer("b-3", email="carol@example.com", full_name="Carol Clark",
                     source="dialer", is_nationwide=1)
        service = BuyerService(db)

        rows, total = await service.list_buyers(organization_id="org-1", search="ali")
        assert total == 1 and rows[0]["id"] == "b-1"

        rows, _ = await service.list_buyers(organization_id="org-1", search="bob@")
        assert [r["id"] for r in rows] == ["b-2"]

        rows, _ = await service.list_buyers(organization_id="org-1", buyer_type="developer")
        assert [r["id"] for r in rows] == ["b-2"]

        rows, _ = await service.list_buyers(organization_id="org-1", source="dialer")
        assert [r["id"] for r in rows] == ["b-3"]

        # Nashville, TN matches b-1's city market; nationwide b-3 always matches.
        rows, _ = await service.list_buyers(organization_id="org-1", market="Nashville, TN")
        assert {r["id"] for r in rows} == {"b-1", "b-3"}

        # A whole-state market (city NULL) matches any city in that state.
        rows, _ = await service.list_buyers(organization_id="org-1", market="Dallas, TX")
        assert {r["id"] for r in rows} == {"b-2", "b-3"}

        rows, total = await service.list_buyers(organization_id="org-1", market="bad")
        assert total == 0 and rows == []

    asyncio.run(run())


def test_router_list_buyers_passes_filters():
    async def run():
        db = FakeDB()
        db.add_buyer("b-1", email="alice@example.com", full_name="Alice")
        db.add_buyer("b-2", email="bob@example.com", full_name="Bob", source="dialer")
        result = await router_list_buyers(
            _request(db), page=1, per_page=10,
            source="dialer", current_user=_admin_user(),
        )
        assert result.total == 1
        assert result.items[0].id == "b-2"

    asyncio.run(run())


# ─────────────────────────────────────────────────────────────────────────────
# Migration 055 — blast_queue idempotency gate (audit PR 1)
# ─────────────────────────────────────────────────────────────────────────────

def test_migration_055_adds_blast_queue_unique_index():
    import importlib.util as _ilu

    path = os.path.join(
        os.path.dirname(os.path.abspath(__file__)),
        "db", "migrations", "055_integrity_indexes.py",
    )
    spec = _ilu.spec_from_file_location("migration_055", path)
    module = _ilu.module_from_spec(spec)
    spec.loader.exec_module(module)

    assert module.MIGRATION_VERSION == 55
    assert module.MIGRATION_NAME == "integrity_indexes"
    sql = " ".join(" ".join(s.split()) for s in module.get_migration_sql())
    # Duplicates are resolved before the partial unique index builds.
    assert "UPDATE blast_queue SET status = 'failed'" in sql
    assert "CREATE UNIQUE INDEX IF NOT EXISTS idx_blast_queue_active_lead" in sql
    assert "WHERE status IN ('pending', 'in_progress') AND lead_id IS NOT NULL" in sql


# ─────────────────────────────────────────────────────────────────────────────
# Migration 070 — blast approval gate
# ─────────────────────────────────────────────────────────────────────────────

def test_migration_070_widens_status_and_active_index():
    import importlib.util as _ilu

    path = os.path.join(
        os.path.dirname(os.path.abspath(__file__)),
        "db", "migrations", "070_blast_approval_queue.py",
    )
    spec = _ilu.spec_from_file_location("migration_070", path)
    module = _ilu.module_from_spec(spec)
    spec.loader.exec_module(module)

    assert module.MIGRATION_VERSION == 70
    assert module.MIGRATION_NAME == "blast_approval_queue"
    sql = " ".join(" ".join(s.split()) for s in module.get_migration_sql())
    assert "blast_queue_status_check" in sql
    assert "'awaiting_approval'" in sql
    assert "'cancelled'" in sql
    assert "DROP INDEX IF EXISTS idx_blast_queue_active_lead" in sql
    assert (
        "WHERE status IN ('awaiting_approval', 'pending', 'in_progress')"
        in sql
    )

# -----------------------------------------------------------------------------
# Buyer dialer queues (migration 073)
# -----------------------------------------------------------------------------

def test_buyer_no_answer_floor_is_scoped_by_market():
    async def run():
        db = FakeDB()
        db.add_buyer("n1", email="n1@example.com", list_id="buyer-no-answer-list",
                     no_answer_count=1)
        db.add_market("m1", buyer_id="n1", city="Nashville", state="TN")
        db.add_buyer("n2", email="n2@example.com", list_id="buyer-no-answer-list",
                     no_answer_count=2)
        db.add_market("m2", buyer_id="n2", city="Nashville", state="TN")
        db.add_buyer("h1", email="h1@example.com", list_id="buyer-no-answer-list",
                     no_answer_count=0)
        db.add_market("m3", buyer_id="h1", city="Hendersonville", state="TN")

        service = BuyerService(db)

        # Market-filtered floor: Nashville's floor is 1, so count-2 and the
        # other market's count-0 never block the redial.
        nashville, total = await service.list_buyers(
            list_id="buyer-no-answer-list", market="Nashville, TN", organization_id="org-1"
        )
        assert total == 1
        assert [b["id"] for b in nashville] == ["n1"]

        # Global floor still drains the lowest tier first (Hendersonville 0).
        everything, total_all = await service.list_buyers(
            list_id="buyer-no-answer-list", organization_id="org-1"
        )
        assert total_all == 1
        assert [b["id"] for b in everything] == ["h1"]

    asyncio.run(run())


def test_explicit_buyer_creation_paths_stamp_first_qualification():
    async def run():
        db = FakeDB()
        service = BuyerService(db)

        manual = await service.create_buyer(
            "Manual Buyer", "555-0001", "manual@example.com", [], source="manual"
        )
        assert manual["qualified_at"]
        assert manual["qualification_source"] == "manual"

        signup = await service.create_buyer(
            "Website Buyer", "555-0002", "site@example.com", [],
            source="public_form",
        )
        assert signup["qualified_at"]
        assert signup["qualification_source"] == "public_form"

        dialer = await service.create_buyer(
            "Dialer Buyer", "555-0003", "dialer@example.com", [],
            source="dialer",
        )
        assert dialer["qualified_at"]
        assert dialer["qualification_source"] == "dialer"

        facebook = await service.create_buyer(
            "FB Buyer", "555-0004", "fb@example.com", [], source="manual",
            facebook_url="https://facebook.com/profile/123",
        )
        assert facebook["source"] == "facebook"
        assert facebook["qualified_at"]
        assert facebook["qualification_source"] == "facebook"

        # A direct caller passing source='import' is still a contact only.
        imported = await service.create_buyer(
            "Imported Buyer", "555-0005", "imp@example.com", [], source="import"
        )
        assert imported["qualified_at"] is None
        assert imported["qualification_source"] is None

    asyncio.run(run())


def test_campaign_moves_never_qualify_or_change_relationship_status():
    """Phase 1: legacy list moves have no relationship/qualification side effects."""
    async def run():
        db = FakeDB()
        db.add_buyer(
            "b-1", email="a@example.com", source="import",
            list_id="custom-buyer-list", qualified_at=None,
        )
        service = BuyerService(db)

        moved = await service.move_buyer(
            "b-1", "buyer-nurture-list", organization_id="org-1"
        )
        assert moved["qualified_at"] is None
        assert moved["qualification_source"] is None
        assert moved["relationship_status"] == "Cold"

        # Moving into Active Relationships (legacy list) must never qualify
        # the buyer or make the relationship Active implicitly.
        active_list = await service.move_buyer(
            "b-1", "buyer-active-deals-list", organization_id="org-1"
        )
        assert active_list["qualified_at"] is None
        assert active_list["qualification_source"] is None
        assert active_list["relationship_status"] == "Cold"
        assert active_list["assigned_representative_id"] is None

        # Explicit qualification stays independent and survives queue moves.
        qualified = await service.update_buyer(
            "b-1",
            {"qualification_status": "qualified", "status_reason": "Verified buyer"},
            organization_id="org-1",
        )
        first_qualified_at = qualified["qualified_at"]
        assert first_qualified_at
        assert qualified["relationship_status"] == "Cold"
        await service.move_buyer("b-1", "buyer-no-answer-list", organization_id="org-1")
        back = await service.move_buyer(
            "b-1", "buyer-active-deals-list", organization_id="org-1"
        )
        assert back["qualified_at"] == first_qualified_at
        assert back["qualification_status"] == "qualified"

    asyncio.run(run())


def test_record_buyer_no_answer_increments_and_moves():
    async def run():
        db = FakeDB()
        db.add_buyer("b-1", email="a@example.com")
        service = BuyerService(db)

        buyer = await service.record_no_answer("b-1", organization_id="org-1")

        assert buyer["list_id"] == "buyer-no-answer-list"
        assert buyer["no_answer_count"] == 1
        assert buyer["last_contacted_at"] is not None

    asyncio.run(run())


def test_move_buyer_rejects_non_buyer_list():
    async def run():
        db = FakeDB()
        db.add_buyer("b-1", email="a@example.com")
        service = BuyerService(db)

        with pytest.raises(BuyerListInvalidError):
            await service.move_buyer("b-1", "agent-active-deals-list", organization_id="org-1")

        moved = await service.move_buyer("b-1", "buyer-nurture-list", organization_id="org-1")
        assert moved["list_id"] == "buyer-nurture-list"

    asyncio.run(run())


def test_move_buyer_persists_notes_and_preserves_when_omitted():
    async def run():
        db = FakeDB()
        db.add_buyer("b-1", email="a@example.com")
        service = BuyerService(db)

        moved = await service.move_buyer(
            "b-1", "buyer-nurture-list", organization_id="org-1",
            notes="Call back Tuesday",
        )
        assert moved["notes"] == "Call back Tuesday"
        assert moved["list_id"] == "buyer-nurture-list"

        # Omitting notes leaves stored notes untouched.
        again = await service.move_buyer(
            "b-1", "buyer-call-again-list", organization_id="org-1"
        )
        assert again["notes"] == "Call back Tuesday"

        # Explicit empty string clears notes.
        cleared = await service.move_buyer(
            "b-1", "buyer-active-deals-list", organization_id="org-1", notes=""
        )
        assert cleared["notes"] == ""

    asyncio.run(run())


def test_record_buyer_no_answer_persists_notes():
    async def run():
        db = FakeDB()
        db.add_buyer("b-1", email="a@example.com")
        service = BuyerService(db)

        buyer = await service.record_no_answer(
            "b-1", organization_id="org-1", notes="No answer — try evening"
        )

        assert buyer["no_answer_count"] == 1
        assert buyer["notes"] == "No answer — try evening"

    asyncio.run(run())


def test_update_buyer_persists_notes():
    async def run():
        db = FakeDB()
        db.add_buyer("b-1", email="a@example.com")
        service = BuyerService(db)

        buyer = await service.update_buyer(
            "b-1", {"notes": "Prefers text first"}, organization_id="org-1"
        )

        assert buyer["notes"] == "Prefers text first"

    asyncio.run(run())


def test_buyer_dialer_router_forwards_notes():
    async def run():
        from buyers.router import (
            move_buyer as router_move_buyer,
            record_buyer_no_answer as router_record_no_answer,
        )
        from buyers.schemas import BuyerListMoveRequest, BuyerNoAnswerRequest

        db = FakeDB()
        db.add_buyer("b-1", email="a@example.com")

        moved = await router_move_buyer(
            _request(db), "b-1",
            BuyerListMoveRequest(
                list_id="buyer-active-deals-list", notes="Qualified buyer"
            ),
            current_user=_admin_user(),
        )
        assert moved.notes == "Qualified buyer"
        assert moved.list_id == "buyer-active-deals-list"

        no_answer = await router_record_no_answer(
            _request(db), "b-1",
            BuyerNoAnswerRequest(notes="Try tomorrow"),
            current_user=_admin_user(),
        )
        assert no_answer.notes == "Try tomorrow"
        assert no_answer.no_answer_count == 1

    asyncio.run(run())


def test_buyer_notes_schema_fields_validate():
    from buyers.schemas import BuyerListMoveRequest, BuyerNoAnswerRequest

    assert BuyerListMoveRequest(
        list_id="buyer-active-deals-list", notes="x" * 4000
    ).notes == "x" * 4000
    assert BuyerNoAnswerRequest(notes="left voicemail").notes == "left voicemail"
    try:
        BuyerListMoveRequest(list_id="buyer-active-deals-list", notes="x" * 4001)
        raise AssertionError("expected ValidationError")
    except ValidationError:
        pass

# ─────────────────────────────────────────────────────────────────────────────
# 13. Buyer investment intelligence (migration 078 / Task 0.3)
# ─────────────────────────────────────────────────────────────────────────────

def test_buyer_response_serializes_intelligence_and_missing_stays_unknown():
    resp = BuyerResponse(
        id="b-1", full_name="Jane", phone="555-0100", source="import",
        created_at="t", updated_at="t",
        intelligence=[{
            "id": "i-1", "provider": "propwire",
            "source_buyer_type": "Flipper",
            "total_transactions": 12,
            "avg_sale_price_cents": 16500000,
            "properties_owned": 8,
            "county": "DAVIDSON",
            "source_profile_url": "https://propwire.com/x",
            "source_metadata": '{"phone_slots": []}',
            "first_imported_at": "t1", "last_imported_at": "t2",
            "import_count": 2,
        }, {
            "id": "i-2", "provider": "propwire",
            "total_transactions": None,
            "avg_sale_price_cents": None,
            "properties_owned": None,
        }],
    )
    first = resp.intelligence[0]
    assert first.avg_sale_price == 165000.0
    assert first.total_transactions == 12
    assert first.properties_owned == 8
    assert first.source_metadata == {"phone_slots": []}
    assert resp.intelligence[1].total_transactions is None
    assert resp.intelligence[1].avg_sale_price is None
    assert resp.intelligence[1].properties_owned is None
    # Old records with no intelligence still serialize.
    bare = BuyerResponse(
        id="b-2", full_name="Old", phone="555-0101", source="manual",
        created_at="t", updated_at="t",
    )
    assert bare.intelligence == []


def test_list_buyers_filters_and_sorts_by_numeric_intelligence():
    async def run():
        db = FakeDB()
        db.add_buyer("b-1", email="one@example.com", full_name="One")
        db.add_buyer("b-2", email="two@example.com", full_name="Two")
        db.add_buyer("b-3", email="three@example.com", full_name="Three")
        db.add_intelligence(
            "i-1", buyer_id="b-1", total_transactions=12,
            properties_owned=8, avg_sale_price_cents=16500000,
        )
        db.add_intelligence(
            "i-2", buyer_id="b-2", total_transactions=5,
            properties_owned=10, avg_sale_price_cents=30000000,
        )
        service = BuyerService(db)

        rows, total = await service.list_buyers(
            min_transactions=10, organization_id="org-1"
        )
        assert total == 1 and [r["id"] for r in rows] == ["b-1"]

        rows, _ = await service.list_buyers(
            max_transactions=6, organization_id="org-1"
        )
        assert [r["id"] for r in rows] == ["b-2"]

        rows, _ = await service.list_buyers(
            min_properties_owned=9, organization_id="org-1"
        )
        assert [r["id"] for r in rows] == ["b-2"]

        rows, _ = await service.list_buyers(
            min_avg_sale_price=200000, organization_id="org-1"
        )
        assert [r["id"] for r in rows] == ["b-2"]

        rows, _ = await service.list_buyers(
            max_avg_sale_price=170000, organization_id="org-1"
        )
        assert [r["id"] for r in rows] == ["b-1"]

        # Unknown (NULL) intelligence is excluded from numeric bounds and
        # sorts last rather than being treated as zero.
        rows, _ = await service.list_buyers(
            max_properties_owned=100, organization_id="org-1"
        )
        assert {r["id"] for r in rows} == {"b-1", "b-2"}

        rows, _ = await service.list_buyers(
            sort_by="total_transactions", sort_dir="desc",
            organization_id="org-1",
        )
        assert [r["id"] for r in rows] == ["b-1", "b-2", "b-3"]

        rows, _ = await service.list_buyers(
            sort_by="total_transactions", sort_dir="asc",
            organization_id="org-1",
        )
        assert [r["id"] for r in rows] == ["b-2", "b-1", "b-3"]

        rows, _ = await service.list_buyers(
            sort_by="avg_sale_price", sort_dir="desc",
            organization_id="org-1",
        )
        assert [r["id"] for r in rows] == ["b-2", "b-1", "b-3"]
        # Filtered page rows carry their intelligence payload.
        assert rows[0]["intelligence"][0]["avg_sale_price_cents"] == 30000000

        # Invalid sort_by is ignored safely (whitelist).
        rows, _ = await service.list_buyers(
            sort_by="evil; DROP TABLE buyers", organization_id="org-1"
        )
        assert len(rows) == 3

    asyncio.run(run())


def test_investment_metadata_survives_campaign_list_movement():
    async def run():
        db = FakeDB()
        db.add_buyer("b-1", email="one@example.com")
        db.add_intelligence(
            "i-1", buyer_id="b-1", total_transactions=12,
            properties_owned=8, avg_sale_price_cents=16500000,
            source_metadata='{"phone_slots": []}',
        )
        service = BuyerService(db)

        moved = await service.move_buyer(
            "b-1", "buyer-nurture-list", organization_id="org-1"
        )
        assert moved["list_id"] == "buyer-nurture-list"
        assert len(moved["intelligence"]) == 1
        intel = moved["intelligence"][0]
        assert intel["total_transactions"] == 12
        assert intel["properties_owned"] == 8
        assert intel["avg_sale_price_cents"] == 16500000
        # The observation is keyed by buyer, not list.
        assert db.buyer_intelligence["i-1"]["buyer_id"] == "b-1"

    asyncio.run(run())


# -----------------------------------------------------------------------------
# Task 0.4: mailing location vs investment markets, provenance, shared matching
# -----------------------------------------------------------------------------

def test_buyer_can_hold_multiple_confirmed_markets_across_states():
    async def run():
        db = FakeDB()
        service = BuyerService(db)

        buyer = await service.create_buyer(
            "Multi Market", "555-0111", "multi@example.com",
            [
                {"city": "Nashville", "state": "TN"},
                {"state": "AL"},
                {"city": "Macon", "state": "GA"},
            ],
            organization_id="org-1",
        )

        assert buyer is not None
        assert len(buyer["markets"]) == 3
        assert {
            (m["state"], m["city"], m["provenance"]) for m in buyer["markets"]
        } == {
            ("TN", "Nashville", "manual_confirmation"),
            ("AL", None, "manual_confirmation"),
            ("GA", "Macon", "manual_confirmation"),
        }

        # Directory filters find the buyer for every confirmed market, including
        # whole-state coverage (AL) for any city in that state.
        for market in ("Nashville, TN", "Birmingham, AL", "Macon, GA"):
            items, total = await service.list_buyers(organization_id="org-1", market=market)
            assert total == 1, market
            assert items[0]["id"] == buyer["id"]
        items, total = await service.list_buyers(organization_id="org-1", market="Los Angeles, CA")
        assert total == 0
        assert items == []

    asyncio.run(run())


def test_self_registration_and_manual_update_market_provenance():
    async def run():
        db = FakeDB()
        service = BuyerService(db)

        buyer = await service.create_buyer(
            "Self Registered", "555-0122", "self@example.com",
            [{"city": "Nashville", "state": "TN"}],
            source="public_form",
            organization_id="org-1",
        )
        assert buyer["markets"][0]["provenance"] == "buyer_self_registration"

        updated = await service.update_buyer(
            buyer["id"],
            {"markets": [{"city": "Nashville", "state": "TN"}]},
            organization_id="org-1",
        )
        assert updated["markets"][0]["provenance"] == "manual_confirmation"

    asyncio.run(run())


def test_observed_transaction_market_is_evidence_not_outreach_authorization():
    async def run():
        from marketing.service import MarketingService

        db = FakeDB()
        db.add_buyer("b-obs", email="obs@example.com", org_id="org-1")
        db.add_observation(
            "o-1", buyer_id="b-obs", city="Nashville", state="TN",
            address="55 Music Row", county="Davidson",
        )
        service = BuyerService(db)

        buyer = await service.get_buyer_by_id("b-obs", organization_id="org-1")
        assert buyer["markets"] == []
        assert buyer["observed_markets"] == [{"city": "Nashville", "state": "TN"}]
        assert buyer["market_observations"][0]["provenance"] == "historical_transaction"

        # Historical evidence does not enroll the buyer in blasts or marketing.
        assert await service.match_buyers_for_lead("1 Main St, Nashville, TN 37201", "org-1") == []
        assert await MarketingService(db).match_buyers_for_market("Nashville", "TN", "org-1") == []

    asyncio.run(run())


def test_directory_marketing_and_blast_match_agree_for_city_criteria():
    async def run():
        from marketing.service import MarketingService

        db = FakeDB()
        db.add_buyer("b-nash", email="nash@example.com", org_id="org-1")
        db.add_market("m-1", buyer_id="b-nash", state="TN", city="Nashville",
                      provenance="campaign_import")
        db.add_buyer("b-tn-all", email="tn@example.com", org_id="org-1")
        db.add_market("m-2", buyer_id="b-tn-all", state="TN", city=None,
                      provenance="manual_confirmation")
        db.add_buyer("b-tx", email="tx@example.com", org_id="org-1")
        db.add_market("m-3", buyer_id="b-tx", state="TX", city="Dallas",
                      provenance="manual_confirmation")
        db.add_buyer("b-nationwide", email="usa@example.com", org_id="org-1", is_nationwide=1)
        db.add_buyer("b-unclassified", email="none@example.com", org_id="org-1")

        service = BuyerService(db)
        blast_ids = {
            b["id"] for b in await service.match_buyers_for_lead(
                "1 Main St, Nashville, TN 37201", "org-1"
            )
        }
        marketing_ids = {
            b["id"] for b in await MarketingService(db).match_buyers_for_market(
                "Nashville", "TN", "org-1"
            )
        }
        items, _ = await service.list_buyers(organization_id="org-1", market="Nashville, TN")
        directory_ids = {b["id"] for b in items}

        assert blast_ids == {"b-nash", "b-tn-all", "b-nationwide"}
        assert blast_ids == marketing_ids == directory_ids

    asyncio.run(run())


def test_legacy_market_review_report_confirm_and_remove():
    async def run():
        db = FakeDB()
        db.add_buyer("b-1", email="legacy@example.com", full_name="Legacy Buyer", org_id="org-1")
        db.add_market("m-legacy", buyer_id="b-1", state="TN", city="Nashville",
                      provenance="legacy_inference")
        db.add_market("m-manual", buyer_id="b-1", state="CA", city="Los Angeles",
                      provenance="manual_confirmation")
        service = BuyerService(db)

        report = await service.list_legacy_market_review(organization_id="org-1")
        assert [r["id"] for r in report] == ["m-legacy"]
        assert report[0]["buyer_name"] == "Legacy Buyer"
        assert report[0]["city"] == "Nashville"

        confirmed = await service.resolve_legacy_market(
            "m-legacy", "confirm", organization_id="org-1"
        )
        assert confirmed["provenance"] == "manual_confirmation"
        assert db.buyer_markets["m-legacy"]["provenance"] == "manual_confirmation"
        assert await service.list_legacy_market_review(organization_id="org-1") == []
        assert await service.resolve_legacy_market(
            "m-legacy", "remove", organization_id="org-1"
        ) is None

        db.add_market("m-legacy-2", buyer_id="b-1", state="TN", city="Memphis",
                      provenance="legacy_inference")
        removed = await service.resolve_legacy_market(
            "m-legacy-2", "remove", organization_id="org-1"
        )
        assert removed["action"] == "remove"
        assert "m-legacy-2" not in db.buyer_markets

    asyncio.run(run())
