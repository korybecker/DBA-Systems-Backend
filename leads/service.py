"""
backend/leads/service.py

Lead service for database operations.
Handles CRUD operations for leads with proper cent conversion.

Updated for Off-Market & Campaign List architecture:
- Prospect stage added to STAGE_ORDER
- New fields handled in create_lead, update_lead_fields
- Bulk import with transactional rollback
"""

from __future__ import annotations

import uuid
import json
from datetime import datetime, timezone
from typing import Optional

import asyncpg

from twilio_integration.service import TwilioService

def calculate_mao(arv_cents: int, repairs_cents: int) -> int:
    """
    Calculate the Maximum Allowable Offer (MAO) for a property.

    Formula: (ARV * 0.70) - Repairs - $5,000

    Args:
        arv_cents: The After Repair Value in cents.
        repairs_cents: The estimated repairs cost in cents.

    Returns:
        The MAO in cents.
    """
    fixed_costs_cents = 500_000  # $5,000 in cents
    arv_70_percent = int(arv_cents * 0.70)
    return arv_70_percent - repairs_cents - fixed_costs_cents


# Pipeline stage ordering for one-way ratchet logic
# Lower index = earlier stage
STAGE_ORDER = [
    "Prospect",
    "Agent Listing",
    "Ingested",
    "Underwriting",
    "Offer Generated",
    "Offer Submitted",
    "Under Contract",
    "Dead",
]


def _get_stage_index(stage: str) -> int:
    """Get the numeric index of a kanban stage for comparison."""
    try:
        return STAGE_ORDER.index(stage)
    except ValueError:
        return -1


class LeadService:
    def __init__(self, db: asyncpg.Connection):
        self.db = db
        self.twilio_svc = TwilioService()

    async def create_lead(self, data: dict) -> str:
        lead_id = str(uuid.uuid4())
        now = datetime.now(timezone.utc).isoformat()

        await self.db.execute("""
            INSERT INTO leads (
                id, source_url, address, listed_price, arv_override,
                owner_name, owner_phone, lead_source, agent_id,
                beds, baths, sqft, year_built, dom, price_cuts,
                raw_description, kanban_stage, created_at, updated_at
            ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19)
        """, 
            lead_id,
            data.get("source_url"),
            data["address"],
            data.get("listed_price"),
            data.get("arv_override"),
            data.get("owner_name"),
            data.get("owner_phone"),
            data.get("lead_source"),
            data.get("agent_id"),
            data.get("beds"),
            data.get("baths"),
            data.get("sqft"),
            data.get("year_built"),
            data.get("dom"),
            data.get("price_cuts"),
            data.get("raw_description"),
            data.get("kanban_stage", "Ingested"),
            now,
            now
        )
        return lead_id

    async def get_lead_by_id(self, lead_id: str) -> Optional[dict]:
        row = await self.db.fetchrow(
            "SELECT * FROM leads WHERE id = $1 AND deleted_at IS NULL",
            lead_id
        )
        return dict(row) if row else None

    async def get_leads(self, stage: Optional[str] = None, list_id: Optional[str] = None, agent_id: Optional[str] = None, page: int = 1, per_page: int = 50) -> tuple[list[dict], int]:
        per_page = min(max(1, per_page), 100)
        offset = (page - 1) * per_page

        where_clauses = ["deleted_at IS NULL"]
        params = []
        param_idx = 1

        if stage:
            where_clauses.append(f"kanban_stage = ${param_idx}")
            params.append(stage)
            param_idx += 1

        if list_id:
            where_clauses.append(f"list_id = ${param_idx}")
            params.append(list_id)
            param_idx += 1

        if agent_id:
            where_clauses.append(f"agent_id = ${param_idx}")
            params.append(agent_id)
            param_idx += 1

        where_sql = " AND ".join(where_clauses)
        base_query = f"FROM leads WHERE {where_sql}"

        total = await self.db.fetchval(f"SELECT COUNT(*) {base_query}", *params)

        params.extend([per_page, offset])
        rows = await self.db.fetch(
            f"SELECT * {base_query} ORDER BY created_at DESC LIMIT ${param_idx} OFFSET ${param_idx + 1}",
            *params
        )

        return [dict(row) for row in rows], total or 0

    async def update_lead_stage(self, lead_id: str, kanban_stage: str, operator_id: Optional[str] = None) -> Optional[dict]:
        now = datetime.now(timezone.utc).isoformat()
        current_lead = await self.get_lead_by_id(lead_id)

        if current_lead is None:
            return None

        current_stage = current_lead["kanban_stage"]
        current_idx = _get_stage_index(current_stage)
        new_idx = _get_stage_index(kanban_stage)

        offer_submitted_at = current_lead.get("offer_submitted_at")
        contract_signed_at = current_lead.get("contract_signed_at")

        if kanban_stage == "Offer Submitted" and not offer_submitted_at:
            offer_submitted_at = now

        if kanban_stage == "Under Contract" and not contract_signed_at:
            contract_signed_at = now

        if new_idx < current_idx:
            if current_stage == "Under Contract" or current_stage == "Dead":
                contract_signed_at = None

            if kanban_stage in ("Dead", "Prospect", "Ingested", "Underwriting", "Offer Generated"):
                if new_idx < _get_stage_index("Offer Submitted"):
                    offer_submitted_at = None
                    contract_signed_at = None

        if kanban_stage == "Dead":
            offer_submitted_at = None
            contract_signed_at = None

        status = await self.db.execute("""
            UPDATE leads
            SET kanban_stage = $1,
                offer_submitted_at = $2,
                contract_signed_at = $3,
                updated_at = $4
            WHERE id = $5 AND deleted_at IS NULL
        """, kanban_stage, offer_submitted_at, contract_signed_at, now, lead_id)

        if int(status.split()[-1]) == 0:
            return None

        # Funnel audit trail — only record actual transitions
        if current_stage != kanban_stage:
            await self.db.execute("""
                INSERT INTO lead_stage_history (id, lead_id, from_stage, to_stage, operator_id, changed_at)
                VALUES ($1, $2, $3, $4, $5, $6)
            """, str(uuid.uuid4()), lead_id, current_stage, kanban_stage, operator_id, now)

        return await self.get_lead_by_id(lead_id)

    async def update_lead_arv(self, lead_id: str, arv_override: Optional[int]) -> Optional[dict]:
        now = datetime.now(timezone.utc).isoformat()
        status = await self.db.execute("""
            UPDATE leads
            SET arv_override = $1, updated_at = $2
            WHERE id = $3 AND deleted_at IS NULL
        """, arv_override, now, lead_id)

        if int(status.split()[-1]) == 0:
            return None

        return await self.get_lead_by_id(lead_id)

    async def update_lead_fields(self, lead_id: str, fields: dict) -> Optional[dict]:
        now = datetime.now(timezone.utc).isoformat()

        set_clauses = []
        params = []
        param_idx = 1
        
        for key, value in fields.items():
            set_clauses.append(f"{key} = ${param_idx}")
            params.append(value)
            param_idx += 1

        if not set_clauses:
            return await self.get_lead_by_id(lead_id)

        set_clauses.append(f"updated_at = ${param_idx}")
        params.append(now)
        param_idx += 1

        params.append(lead_id)

        status = await self.db.execute(f"""
            UPDATE leads
            SET {', '.join(set_clauses)}
            WHERE id = ${param_idx} AND deleted_at IS NULL
        """, *params)

        if int(status.split()[-1]) == 0:
            return None

        return await self.get_lead_by_id(lead_id)

    async def update_lead_loi(self, lead_id: str, offer_type: str, loi_pdf_path: str) -> Optional[dict]:
        now = datetime.now(timezone.utc).isoformat()
        status = await self.db.execute("""
            UPDATE leads
            SET offer_type = $1, loi_pdf_path = $2, kanban_stage = 'Offer Generated', updated_at = $3
            WHERE id = $4 AND deleted_at IS NULL
        """, offer_type, loi_pdf_path, now, lead_id)

        if int(status.split()[-1]) == 0:
            return None

        return await self.get_lead_by_id(lead_id)

    async def soft_delete_lead(self, lead_id: str) -> bool:
        now = datetime.now(timezone.utc).isoformat()
        status = await self.db.execute(
            "UPDATE leads SET deleted_at = $1, updated_at = $2 WHERE id = $3 AND deleted_at IS NULL",
            now, now, lead_id
        )
        return int(status.split()[-1]) > 0

    async def restore_lead(self, lead_id: str) -> Optional[dict]:
        now = datetime.now(timezone.utc).isoformat()
        status = await self.db.execute(
            "UPDATE leads SET deleted_at = NULL, updated_at = $1 WHERE id = $2 AND deleted_at IS NOT NULL",
            now, lead_id
        )
        if int(status.split()[-1]) == 0:
            return None
        return await self.get_lead_by_id(lead_id)

    async def permanent_delete_lead(self, lead_id: str) -> bool:
        """
        Permanently deletes a lead. 
        Cascades Twilio audio purges, call_logs, and events.
        """
        # 1. Fetch all associated call logs that have recordings
        logs = await self.db.fetch(
            "SELECT recording_sid FROM call_logs WHERE lead_id = $1 AND recording_sid IS NOT NULL", 
            lead_id
        )
        
        # 2. Trigger Twilio API to purge MP3 files
        for log in logs:
            self.twilio_svc.delete_recording(log["recording_sid"])
            
        # 3. Cascade delete relational database rows
        await self.db.execute("DELETE FROM call_logs WHERE lead_id = $1", lead_id)
        await self.db.execute("DELETE FROM events WHERE lead_id = $1", lead_id)
        
        # 4. Final permanent deletion
        status = await self.db.execute("DELETE FROM leads WHERE id = $1 AND deleted_at IS NOT NULL", lead_id)
        return int(status.split()[-1]) > 0

    async def bulk_permanent_delete(self, lead_ids: list[str]) -> int:
        """Executes full cascading permanent deletion on a batch of leads."""
        count = 0
        for lead_id in lead_ids:
            if await self.permanent_delete_lead(lead_id):
                count += 1
        return count

    async def bulk_restore(self, lead_ids: list[str]) -> int:
        """Restores a batch of soft-deleted leads."""
        status = await self.db.execute(
            "UPDATE leads SET deleted_at = NULL WHERE id = ANY($1)", 
            lead_ids
        )
        return int(status.split()[-1])

    async def empty_trash(self, is_prospect: bool = False) -> int:
        """
        Purges all soft-deleted records based on kanban_stage.
        Forces the loop to ensure Twilio audio is cleanly removed.
        """
        stage_condition = (
            "kanban_stage = 'Prospect'" 
            if is_prospect 
            else "(kanban_stage != 'Prospect' OR kanban_stage IS NULL)"
        )
        
        rows = await self.db.fetch(
            f"SELECT id FROM leads WHERE deleted_at IS NOT NULL AND {stage_condition}"
        )
        
        count = 0
        for row in rows:
            if await self.permanent_delete_lead(row["id"]):
                count += 1
        return count

    async def get_trashed_leads(self, is_prospect: bool = False, page: int = 1, per_page: int = 50) -> tuple[list[dict], int]:
        """Paginated fetch for trashed leads/prospects to support Phase 2."""
        offset = (page - 1) * per_page
        stage_cond = "kanban_stage = 'Prospect'" if is_prospect else "(kanban_stage != 'Prospect' OR kanban_stage IS NULL)"
        
        total = await self.db.fetchval(f"SELECT COUNT(*) FROM leads WHERE deleted_at IS NOT NULL AND {stage_cond}")
        
        rows = await self.db.fetch(
            f"SELECT * FROM leads WHERE deleted_at IS NOT NULL AND {stage_cond} ORDER BY deleted_at DESC LIMIT $1 OFFSET $2",
            per_page, offset
        )
        return [dict(row) for row in rows], total or 0

    async def bulk_import(self, list_name: str, leads_data: list[dict]) -> Optional[dict]:
        from collections import defaultdict

        list_id = str(uuid.uuid4())
        now = datetime.now(timezone.utc).isoformat()
        lead_ids = []

        try:
            # Acquire a dedicated connection from the pool for the transaction
            async with self.db.acquire() as conn:
                async with conn.transaction():
                    
                    await conn.execute("""
                        INSERT INTO campaign_lists (id, name, created_at)
                        VALUES ($1, $2, $3)
                    """, list_id, list_name, now)

                    address_groups: dict[str, list[dict]] = defaultdict(list)
                    for lead_data in leads_data:
                        address_groups[lead_data["address"]].append(lead_data)

                    for address, rows in address_groups.items():
                        contacts_map: dict[str, set[str]] = {}
                        for row in rows:
                            name = row.get("owner_name")
                            phone = row.get("owner_phone")
                            if name:
                                if name not in contacts_map:
                                    contacts_map[name] = set()
                                if phone:
                                    contacts_map[name].add(phone)

                        potential_contacts_json = json.dumps([
                            {"name": name, "phones": sorted(list(phones))}
                            for name, phones in sorted(contacts_map.items())
                            if name
                        ])

                        merged: dict[str, object] = {}
                        scalar_keys = (
                            "source_url", "listed_price", "lead_source",
                            "beds", "baths", "sqft", "year_built", "dom",
                            "raw_description", "agent_id",
                        )
                        for key in scalar_keys:
                            for row in rows:
                                val = row.get(key)
                                if val is not None:
                                    merged[key] = val
                                    break

                        lead_id = str(uuid.uuid4())
                        lead_ids.append(lead_id)

                        # Note the ON CONFLICT clause added here to prevent duplicate crashes
                        await conn.execute("""
                            INSERT INTO leads (
                                id, source_url, address, listed_price,
                                owner_name, owner_phone, potential_contacts, lead_source,
                                beds, baths, sqft, year_built, dom,
                                raw_description, kanban_stage,
                                list_id, agent_id, created_at, updated_at
                            ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19)
                            ON CONFLICT (address) DO NOTHING
                        """, 
                            lead_id,
                            merged.get("source_url"),
                            address,
                            merged.get("listed_price"),
                            None,                         
                            None,                         
                            potential_contacts_json,      
                            merged.get("lead_source"),
                            merged.get("beds"),
                            merged.get("baths"),
                            merged.get("sqft"),
                            merged.get("year_built"),
                            merged.get("dom"),
                            merged.get("raw_description"),
                            "Prospect",                   
                            list_id,
                            merged.get("agent_id"),
                            now,
                            now
                        )

            return {
                "list_id": list_id,
                "list_name": list_name,
                "imported_count": len(lead_ids),
                "lead_ids": lead_ids
            }

        except Exception as e:
            print(f"🚨 BULK IMPORT DB ERROR: {e}")
            return None