"""
backend/sourcing_test_db.py

In-memory asyncpg stand-in for the sourcing suite.

The sourcing runner's behaviour lives in SQL semantics that the repo's usual
per-test fake DBs do not model: ON CONFLICT (job_id, dedupe_key) DO NOTHING,
derived GROUP BY counters, and the A→B→C ROW_NUMBER()phone merge. Rather than
mock the service, this fake implements the exact statements service.py issues
(matched on normalized SQL) so the tests exercise the real control flow and
assert the same rows the database would produce.

Statements are matched most-specific first; an unmatched statement raises so
SQL drift fails the suite loudly instead of silently no-oping.
"""

from __future__ import annotations

import re
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from typing import Optional


def _iso(minutes_ago: int = 0) -> str:
    return (datetime.now(timezone.utc) - timedelta(minutes=minutes_ago)).isoformat()


def _norm(sql: str) -> str:
    return " ".join(str(sql).split())


class FakeSourcingDB:
    """Minimal asyncpg-compatible database for sourcing tests."""

    def __init__(self) -> None:
        self.jobs: dict[str, dict] = {}
        self.candidates: dict[str, dict] = {}
        self.leads: list[dict] = []
        self.buyers: list[dict] = []
        self.buyer_markets: list[dict] = []
        self.buyer_market_observations: list[dict] = []
        self.campaign_list_markets: list[dict] = []
        self.buyer_intelligence: list[dict] = []
        self.lists: dict[str, dict] = {}
        self.stage_history: list = []
        self.sql_log: list[str] = []

    # ── Fixture helpers ────────────────────────────────────────────────────

    def add_job(self, job_id: str = "job-1", **overrides) -> dict:
        now = _iso()
        job = {
            "id": job_id,
            "organization_id": "org-1",
            "created_by": "op-1",
            "market_city": "Nashville",
            "market_state": "TN",
            "zip_codes": None,
            "destination": "buyer",
            "include_paid": 0,
            "max_enrich_limit": None,
            "external_batch_id": None,
            "enrichment_status": None,
            "poll_claimed_at": None,
            "status": "pending",
            "sources_json": "[]",
            "found_count": 0,
            "phone_count": 0,
            "enriched_count": 0,
            "list_name": "Nashville Sourced",
            "error": None,
            "committed_list_id": None,
            "created_at": now,
            "updated_at": now,
            "started_at": None,
            "completed_at": None,
        }
        job.update(overrides)
        self.jobs[job_id] = job
        return job

    def add_candidate(self, job_id: str = "job-1", **fields) -> dict:
        row = {
            "id": fields.get("id") or f"cand-{len(self.candidates) + 1}",
            "job_id": job_id,
            "business_name": None,
            "owner_name": None,
            "phone": None,
            "phone_key": None,
            "email": None,
            "address": "1 Main St, Nashville, TN 37201",
            "city": "Nashville",
            "state": "TN",
            "zip_code": "37201",
            "source_slug": "nashville_permits",
            "source_url": None,
            "lead_source": "Permit",
            "kind": "business",
            "has_phone": 0,
            "dedupe_key": fields.get("id") or f"key-{len(self.candidates) + 1}",
            "name_addr_key": None,
            "raw": "{}",
            "created_at": _iso(),
        }
        row.update(fields)
        self.candidates[row["id"]] = row
        return row

    def add_lead(self, **fields) -> dict:
        row = {
            "id": fields.get("id") or f"lead-{len(self.leads) + 1}",
            "address": "1 Main St, Nashville, TN 37201",
            "organization_id": "org-1",
            "deleted_at": None,
            "list_id": None,
            "lead_source": None,
            "potential_contacts": "[]",
            "owner_email": None,
            "created_at": _iso(),
        }
        row.update(fields)
        self.leads.append(row)
        return row

    def add_buyer(self, **fields) -> dict:
        row = {
            "id": fields.get("id") or f"buyer-{len(self.buyers) + 1}",
            "phone_key": "6155550101",
            "organization_id": "org-1",
            "deleted_at": None,
        }
        row.update(fields)
        self.buyers.append(row)
        return row

    # ── asyncpg surface ────────────────────────────────────────────────────

    @asynccontextmanager
    async def acquire(self):
        yield self

    @asynccontextmanager
    async def transaction(self):
        yield self

    async def execute(self, sql: str, *params):
        q = _norm(sql)
        self.sql_log.append(q)

        if q.startswith("INSERT INTO sourcing_jobs"):
            return self._insert_job(params)
        if q.startswith("INSERT INTO campaign_lists"):
            return self._insert_list(params, buyer_shape="'BUYER'" in q)
        if q.startswith("INSERT INTO leads"):
            self._insert_lead(params)
            return "INSERT 0 1"
        if q.startswith("INSERT INTO buyers"):
            # Buyer sourcing/imports (migration 073): id, org, name, phone,
            # email, list_id, origin_source, now.
            buyer_id, org_id, full_name, phone, email, list_id, origin_source, now = params[:8]
            mailing_address = params[8] if len(params) > 8 else None
            mailing_city = params[9] if len(params) > 9 else None
            mailing_state = params[10] if len(params) > 10 else None
            mailing_zip = params[11] if len(params) > 11 else None
            self.buyers.append({
                "id": buyer_id, "organization_id": org_id,
                "full_name": full_name, "phone": phone, "email": email,
                "phone_key": re.sub(r"\D", "", phone or "")[-10:] or None,
                "source": "import", "buyer_type": "buyer",
                "is_nationwide": 0, "list_id": list_id,
                "origin_lead_source": origin_source,
                "mailing_address": mailing_address,
                "mailing_city": mailing_city,
                "mailing_state": mailing_state,
                "mailing_zip": mailing_zip,
                "no_answer_count": 0, "last_contacted_at": None,
                "created_at": now, "updated_at": now, "deleted_at": None,
            })
            return "INSERT 0 1"
        if q.startswith("UPDATE campaign_lists SET market_city"):
            campaign_list = self.lists.get(params[2])
            if campaign_list is not None:
                campaign_list["market_city"] = params[0]
                campaign_list["market_state"] = params[1]
                return "UPDATE 1"
            return "UPDATE 0"
        if q.startswith("INSERT INTO campaign_list_markets"):
            self.campaign_list_markets.append({
                "id": params[0], "campaign_list_id": params[1],
                "city": params[2], "state": params[3], "created_at": params[4],
                "deleted_at": None,
            })
            return "INSERT 0 1"
        if q.startswith("INSERT INTO buyer_markets"):
            self.buyer_markets.append({
                "id": params[0], "buyer_id": params[1],
                "city": params[2], "state": params[3], "created_at": params[4],
                "provenance": params[5] if len(params) > 5 else "legacy_inference",
                "campaign_list_id": params[6] if len(params) > 6 else None,
            })
            return "INSERT 0 1"
        if q.startswith("INSERT INTO buyer_market_observations"):
            self.buyer_market_observations.append({
                "id": params[0], "buyer_id": params[1],
                "organization_id": params[2], "city": params[3],
                "state": params[4], "postal_code": params[5],
                "address": params[6], "county": params[7],
                "observed_at": params[8], "source": params[9],
                "source_detail": params[10], "provenance": params[11],
                "created_at": params[12], "updated_at": params[12],
                "deleted_at": None,
            })
            return "INSERT 0 1"
        if q.startswith("INSERT INTO buyer_intelligence"):
            # id, buyer_id, org, provider, source_buyer_type, total_transactions,
            # avg_sale_price_cents, properties_owned, county, last_transaction_date,
            # contact_name, source_profile_url, source_metadata, now
            existing = next(
                (r for r in self.buyer_intelligence
                 if r["buyer_id"] == params[1] and r["provider"] == params[3]
                 and r.get("deleted_at") is None),
                None,
            )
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
            if existing is not None:
                for key, value in incoming.items():
                    if value is not None:
                        existing[key] = value
                existing["last_imported_at"] = params[13]
                existing["updated_at"] = params[13]
                existing["import_count"] = int(existing.get("import_count") or 1) + 1
            else:
                self.buyer_intelligence.append({
                    "id": params[0], "buyer_id": params[1],
                    "organization_id": params[2], "provider": params[3],
                    **incoming,
                    "first_imported_at": params[13],
                    "last_imported_at": params[13],
                    "import_count": 1,
                    "created_at": params[13], "updated_at": params[13],
                    "deleted_at": None,
                })
            return "INSERT 0 1"
        if q.startswith("INSERT INTO lead_stage_history"):
            self.stage_history.append(params)
            return "INSERT 0 1"
        if q.startswith("UPDATE sourcing_jobs"):
            return self._update_job(q, params)
        if q.startswith("DELETE FROM sourcing_candidates"):
            return self._delete_candidates(q, params)
        if q.startswith("UPDATE sourcing_candidates"):
            return self._update_candidates(q, params)

        raise AssertionError(f"FakeSourcingDB: unhandled execute SQL: {q}")

    async def executemany(self, sql: str, params_list):
        q = _norm(sql)
        self.sql_log.append(q)

        if q.startswith("INSERT INTO sourcing_candidates"):
            for params in params_list:
                self._insert_candidate(params)
            return None
        if q.startswith("INSERT INTO leads"):
            for params in params_list:
                self._insert_lead(params)
            return None
        if q.startswith("INSERT INTO lead_stage_history"):
            self.stage_history.extend(params_list)
            return None
        if (
            q.startswith("INSERT INTO buyers")
            or q.startswith("INSERT INTO buyer_markets")
            or q.startswith("INSERT INTO buyer_market_observations")
            or q.startswith("INSERT INTO campaign_list_markets")
            or q.startswith("INSERT INTO buyer_intelligence")
        ):
            for params in params_list:
                await self.execute(sql, *params)
            return None

        raise AssertionError(f"FakeSourcingDB: unhandled executemany SQL: {q}")

    async def fetch(self, sql: str, *params):
        q = _norm(sql)
        self.sql_log.append(q)

        if q.startswith("SELECT * FROM sourcing_jobs"):
            job = self.jobs.get(params[0])
            return [dict(job)] if job else []
        if q.startswith("SELECT address FROM leads"):
            wanted = set(params[0] or [])
            org = params[1]
            return [
                {"address": lead["address"]}
                for lead in self.leads
                if lead["address"] in wanted
                and lead.get("deleted_at") is None
                and lead.get("organization_id") == org
            ]
        if q.startswith("SELECT id, phone_key, organization_id FROM buyers"):
            wanted = set(params[0] or [])
            org = params[1] if len(params) > 1 else None
            return [
                {
                    "id": buyer["id"],
                    "phone_key": buyer["phone_key"],
                    "organization_id": buyer.get("organization_id"),
                }
                for buyer in self.buyers
                if buyer.get("phone_key") in wanted
                and buyer.get("deleted_at") is None
                and (org is None or buyer.get("organization_id") == org)
            ]
        if q.startswith("SELECT phone_key FROM buyers"):
            wanted = set(params[0] or [])
            org = params[1] if len(params) > 1 else None
            return [
                {"phone_key": buyer["phone_key"]}
                for buyer in self.buyers
                if buyer.get("phone_key") in wanted
                and buyer.get("deleted_at") is None
                and (org is None or buyer.get("organization_id") == org)
            ]
        if q.startswith("SELECT * FROM buyer_intelligence WHERE buyer_id = ANY"):
            wanted = set(params[0] or [])
            return [
                dict(row) for row in self.buyer_intelligence
                if row.get("buyer_id") in wanted and row.get("deleted_at") is None
            ]
        if q.startswith("SELECT LOWER(email) AS email FROM buyers"):
            wanted = {e.lower() for e in (params[0] or []) if e}
            out = []
            for buyer in self.buyers:
                email = (buyer.get("email") or "").lower()
                if email and email in wanted:
                    out.append({"email": email})
            return out
        if q.startswith("SELECT id FROM leads WHERE id = ANY"):
            wanted = set(params[0] or [])
            return [{"id": lead["id"]} for lead in self.leads if lead["id"] in wanted]
        if q.startswith("SELECT source_slug"):
            counts: dict[str, list[int]] = {}
            for row in self.candidates.values():
                if row["job_id"] != params[0]:
                    continue
                bucket = counts.setdefault(row["source_slug"], [0, 0])
                bucket[0] += 1
                bucket[1] += 1 if row["has_phone"] else 0
            return [
                {"source_slug": slug, "found": found, "phones": phones}
                for slug, (found, phones) in counts.items()
            ]
        if q.startswith("SELECT * FROM sourcing_candidates"):
            return [dict(row) for row in self._candidate_rows(q, params)]
        if "FROM buyer_markets WHERE buyer_id = ANY" in q:
            wanted = set(params[0] or [])
            return [
                {
                    "id": m["id"], "buyer_id": m["buyer_id"],
                    "city": m["city"], "state": m["state"],
                    "provenance": m.get("provenance"),
                    "campaign_list_id": m.get("campaign_list_id"),
                    "created_at": m.get("created_at"),
                }
                for m in self.buyer_markets
                if m["buyer_id"] in wanted
            ]
        if "FROM buyer_market_observations WHERE buyer_id = ANY" in q:
            wanted = set(params[0] or [])
            return [
                dict(o) for o in self.buyer_market_observations
                if o["buyer_id"] in wanted and o.get("deleted_at") is None
            ]

        raise AssertionError(f"FakeSourcingDB: unhandled fetch SQL: {q}")

    async def fetchval(self, sql: str, *params):
        q = _norm(sql)
        self.sql_log.append(q)
        if "SELECT 1 FROM buyers WHERE phone_key = $1" in q:
            org = params[1] if len(params) > 1 else None
            for buyer in self.buyers:
                if (
                    buyer.get("phone_key") == params[0]
                    and buyer.get("deleted_at") is None
                    and (org is None or buyer.get("organization_id") == org)
                ):
                    return 1
            return None
        if "SELECT 1 FROM buyers WHERE LOWER(email) = LOWER($1)" in q:
            for buyer in self.buyers:
                if (buyer.get("email") or "").lower() == (params[0] or "").lower():
                    return 1
            return None
        raise AssertionError(f"FakeSourcingDB: unhandled fetchval SQL: {q}")

    async def fetchrow(self, sql: str, *params):
        q = _norm(sql)
        self.sql_log.append(q)

        if q.startswith("SELECT status FROM sourcing_jobs"):
            job = self.jobs.get(params[0])
            return {"status": job["status"]} if job else None
        if "FROM sourcing_jobs" in q and "WHERE id = $1" in q:
            # Covers `SELECT * ...` reads and the commit's column-list
            # `SELECT ... FOR UPDATE` lock.
            job = self.jobs.get(params[0])
            return dict(job) if job else None
        if q.startswith("SELECT name FROM campaign_lists"):
            campaign_list = self.lists.get(params[0])
            return {"name": campaign_list["name"]} if campaign_list else None
        if q.startswith("SELECT COUNT(*) AS total FROM sourcing_candidates"):
            return {"total": len(self._candidate_rows(q, params))}
        if q.startswith("SELECT COUNT(*) AS total FROM leads"):
            list_id = params[0]
            return {
                "total": sum(
                    1
                    for lead in self.leads
                    if lead.get("list_id") == list_id and lead.get("deleted_at") is None
                )
            }
        if q.startswith("SELECT COUNT(*) AS total FROM buyers"):
            list_id = params[0]
            return {
                "total": sum(
                    1
                    for buyer in self.buyers
                    if buyer.get("list_id") == list_id and buyer.get("deleted_at") is None
                )
            }
        if q.startswith("UPDATE sourcing_jobs") and "RETURNING id" in q:
            job_id, now, cutoff = params
            job = self.jobs.get(job_id)
            if (
                job
                and job["status"] in ("running", "enriching")
                and job["updated_at"] < cutoff
            ):
                job["updated_at"] = now
                return {"id": job_id}
            return None

        raise AssertionError(f"FakeSourcingDB: unhandled fetchrow SQL: {q}")

    # ── Statement implementations ──────────────────────────────────────────

    def _insert_job(self, params) -> str:
        (
            job_id,
            organization_id,
            created_by,
            market_city,
            market_state,
            zip_codes,
            destination,
            include_paid,
            max_enrich_limit,
            sources_json,
            list_name,
            now,
        ) = params
        self.jobs[job_id] = {
            "id": job_id,
            "organization_id": organization_id,
            "created_by": created_by,
            "market_city": market_city,
            "market_state": market_state,
            "zip_codes": zip_codes,
            "destination": destination,
            "include_paid": include_paid,
            "max_enrich_limit": max_enrich_limit,
            "external_batch_id": None,
            "enrichment_status": None,
            "poll_claimed_at": None,
            "status": "pending",
            "sources_json": sources_json,
            "found_count": 0,
            "phone_count": 0,
            "enriched_count": 0,
            "list_name": list_name,
            "error": None,
            "committed_list_id": None,
            "created_at": now,
            "updated_at": now,
            "started_at": None,
            "completed_at": None,
        }
        return "INSERT 0 1"

    def _insert_list(self, params, buyer_shape: bool = False) -> str:
        if buyer_shape:
            list_id, name, organization_id, market_city, market_state, now = params
            self.lists[list_id] = {
                "id": list_id,
                "name": name,
                "created_at": now,
                "organization_id": organization_id,
                "is_buyer_list": 1,
                "list_type": "BUYER",
                "market_city": market_city,
                "market_state": market_state,
            }
            return "INSERT 0 1"
        list_id, name, now, organization_id, is_buyer_list, list_type = params
        self.lists[list_id] = {
            "id": list_id,
            "name": name,
            "created_at": now,
            "organization_id": organization_id,
            "is_buyer_list": is_buyer_list,
            "list_type": list_type,
        }
        return "INSERT 0 1"

    def _insert_candidate(self, params) -> str:
        columns = (
            "id", "job_id", "business_name", "owner_name", "phone", "phone_key",
            "email", "address", "city", "state", "zip_code", "source_slug",
            "source_url", "lead_source", "kind", "has_phone", "dedupe_key",
            "name_addr_key", "raw", "created_at",
        )
        row = dict(zip(columns, params))
        for existing in self.candidates.values():
            if (
                existing["job_id"] == row["job_id"]
                and existing["dedupe_key"] == row["dedupe_key"]
            ):
                return "INSERT 0 0"  # ON CONFLICT DO NOTHING
        self.candidates[row["id"]] = row
        return "INSERT 0 1"

    def _insert_lead(self, params) -> str:
        (
            lead_id,
            source_url,
            address,
            listed_price,
            owner_name,
            owner_phone,
            potential_contacts,
            lead_source,
            beds,
            baths,
            sqft,
            year_built,
            dom,
            raw_description,
            kanban_stage,
            list_id,
            agent_id,
            created_at,
            updated_at,
            organization_id,
            owner_email,
            buyer_intent,
            city,
            state,
        ) = params
        if any(
            lead["address"] == address
            and lead.get("deleted_at") is None
            and lead.get("organization_id") == organization_id
            for lead in self.leads
        ):
            return "INSERT 0 0"  # WHERE NOT EXISTS guard
        self.leads.append(
            {
                "id": lead_id,
                "source_url": source_url,
                "address": address,
                "listed_price": listed_price,
                "owner_name": owner_name,
                "owner_phone": owner_phone,
                "potential_contacts": potential_contacts,
                "lead_source": lead_source,
                "beds": beds,
                "baths": baths,
                "sqft": sqft,
                "year_built": year_built,
                "dom": dom,
                "raw_description": raw_description,
                "kanban_stage": kanban_stage,
                "list_id": list_id,
                "agent_id": agent_id,
                "created_at": created_at,
                "updated_at": updated_at,
                "organization_id": organization_id,
                "owner_email": owner_email,
                "buyer_intent": buyer_intent,
                "city": city,
                "state": state,
                "deleted_at": None,
            }
        )
        return "INSERT 0 1"

    def _update_job(self, q: str, params) -> str:
        job_id = params[0]
        job = self.jobs.get(job_id)
        if job is None:
            return "UPDATE 0"

        if "SET status = 'running', started_at = $2" in q:
            if job["status"] != "pending":
                return "UPDATE 0"
            job.update(status="running", started_at=params[1], updated_at=params[1])
            return "UPDATE 1"

        if "SET sources_json = $2" in q:
            job.update(
                sources_json=params[1],
                found_count=params[2],
                phone_count=params[3],
                updated_at=params[4],
            )
            return "UPDATE 1"

        if "status = 'completed'" in q:
            if job["status"] not in ("running", "enriching"):
                return "UPDATE 0"
            rows = [c for c in self.candidates.values() if c["job_id"] == job_id]
            job.update(
                found_count=len(rows),
                phone_count=sum(1 for row in rows if row["has_phone"]),
                status="completed",
                completed_at=params[1],
                updated_at=params[1],
            )
            return "UPDATE 1"

        if "status = 'failed'" in q:
            if job["status"] not in ("pending", "running", "enriching"):
                return "UPDATE 0"
            job.update(
                status="failed",
                error=params[1],
                completed_at=params[1],
                updated_at=params[1],
            )
            return "UPDATE 1"

        if "status = 'discarded'" in q:
            job.update(status="discarded", updated_at=params[1])
            return "UPDATE 1"

        if "status = 'committed'" in q:
            job.update(
                status="committed",
                committed_list_id=params[1],
                updated_at=params[2],
            )
            return "UPDATE 1"

        raise AssertionError(f"FakeSourcingDB: unhandled job update: {q}")

    def _delete_candidates(self, q: str, params) -> str:
        job_id = params[0]
        if "ROW_NUMBER() OVER" in q:
            # Phase B: one row per (job_id, phone_key), lowest (created_at, id).
            seen: set[tuple[str, str]] = set()
            delete_ids: list[str] = []
            for row in sorted(
                (
                    candidate
                    for candidate in self.candidates.values()
                    if candidate["job_id"] == job_id
                    and candidate["phone_key"] is not None
                ),
                key=lambda candidate: (
                    candidate.get("created_at") or "",
                    candidate.get("id") or "",
                ),
            ):
                token = (row["job_id"], row["phone_key"])
                if token in seen:
                    delete_ids.append(row["id"])
                else:
                    seen.add(token)
            for candidate_id in delete_ids:
                self.candidates.pop(candidate_id, None)
            return f"DELETE {len(delete_ids)}"

        if "AND has_phone = 0" in q:
            delete_ids = [
                candidate_id
                for candidate_id, row in self.candidates.items()
                if row["job_id"] == job_id and not row["has_phone"]
            ]
            for candidate_id in delete_ids:
                self.candidates.pop(candidate_id, None)
            return f"DELETE {len(delete_ids)}"

        if q == "DELETE FROM sourcing_candidates WHERE job_id = $1":
            delete_ids = [
                candidate_id
                for candidate_id, row in self.candidates.items()
                if row["job_id"] == job_id
            ]
            for candidate_id in delete_ids:
                self.candidates.pop(candidate_id, None)
            return f"DELETE {len(delete_ids)}"

        raise AssertionError(f"FakeSourcingDB: unhandled candidate delete: {q}")

    def _update_candidates(self, q: str, params) -> str:
        job_id = params[0]

        if "SET phone = s.phone" in q:
            # Phase A: backfill phoneless rows from a phone-bearing sibling.
            donors: dict[str, tuple[str, str]] = {}
            for row in self.candidates.values():
                if (
                    row["job_id"] == job_id
                    and row["has_phone"]
                    and row["name_addr_key"] is not None
                ):
                    key = row["name_addr_key"]
                    phone = row["phone"] or ""
                    phone_key_value = row["phone_key"] or ""
                    if key in donors:
                        current_phone, current_key = donors[key]
                        donors[key] = (
                            min(current_phone, phone),
                            min(current_key, phone_key_value),
                        )
                    else:
                        donors[key] = (phone, phone_key_value)
            updated = 0
            for row in self.candidates.values():
                if (
                    row["job_id"] == job_id
                    and not row["has_phone"]
                    and row["name_addr_key"] in donors
                ):
                    row["phone"], row["phone_key"] = donors[row["name_addr_key"]]
                    row["has_phone"] = 1
                    updated += 1
            return f"UPDATE {updated}"

        if "SET dedupe_key = phone_key" in q:
            updated = 0
            for row in self.candidates.values():
                if (
                    row["job_id"] == job_id
                    and row["phone_key"] is not None
                    and row["dedupe_key"] != row["phone_key"]
                ):
                    row["dedupe_key"] = row["phone_key"]
                    updated += 1
            return f"UPDATE {updated}"

        if "SET raw = NULL" in q:
            updated = 0
            for row in self.candidates.values():
                if row["job_id"] == job_id:
                    row["raw"] = None
                    updated += 1
            return f"UPDATE {updated}"

        raise AssertionError(f"FakeSourcingDB: unhandled candidate update: {q}")

    def _candidate_rows(self, q: str, params) -> list[dict]:
        rows = list(self.candidates.values())
        for column, index in re.findall(
            r"(job_id|source_slug|has_phone|zip_code) = \$(\d+)", q
        ):
            value = params[int(index) - 1]
            rows = [row for row in rows if row.get(column) == value]

        rows.sort(key=lambda row: (row.get("created_at") or "", row.get("id") or ""))

        limit_match = re.search(r"LIMIT \$(\d+) OFFSET \$(\d+)", q)
        if limit_match:
            limit = int(params[int(limit_match.group(1)) - 1])
            offset = int(params[int(limit_match.group(2)) - 1])
            rows = rows[offset: offset + limit]

        return rows
