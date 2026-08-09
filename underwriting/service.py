"""
backend/underwriting/service.py

Underwriting service for agentic lead analysis.
Owns all SQL, the LLM extraction orchestration, and the MAO/deal-metric
math; the router only maps results onto responses.

Based on SYSTEM_DESIGN.md Section 3.4 and FR-015/FR-016.
"""

from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path
from typing import Optional

import asyncpg

from leads.service import calculate_mao
from underwriting.llm_client import OpenRouterClient

# Load system prompt at module level (cached per SYSTEM_DESIGN.md FR-016)
SYSTEM_PROMPT_PATH = Path(__file__).parent.parent / "prompts" / "underwriting.txt"
_underwriting_prompt: str | None = None


def get_underwriting_prompt() -> str:
    """Load and cache the underwriting system prompt from file."""
    global _underwriting_prompt
    if _underwriting_prompt is None:
        _underwriting_prompt = SYSTEM_PROMPT_PATH.read_text(encoding="utf-8")
    return _underwriting_prompt


class UnderwritingService:
    """Service class for underwriting analysis operations."""

    def __init__(self, db: asyncpg.Connection):
        self.db = db

    async def get_deal_metrics(self, lead_id: str) -> Optional[dict]:
        """
        Fetch the lead's ARV (override, falling back to listed price) and
        repair data, calculate MAO, and return all metrics as dollar floats.

        Returns None when the lead does not exist.
        """
        lead = await self.db.fetchrow(
            "SELECT id, listed_price, arv_override, estimated_repairs FROM leads WHERE id = $1 AND deleted_at IS NULL",
            lead_id
        )

        if lead is None:
            return None

        arv_override = lead["arv_override"]
        estimated_repairs_cents = lead["estimated_repairs"] or 0

        if arv_override is not None:
            arv_cents = arv_override
            is_manual_override = True
        else:
            arv_cents = lead["listed_price"]
            is_manual_override = False

        mao_cents = calculate_mao(arv_cents, estimated_repairs_cents)

        return {
            "lead_id": lead_id,
            "as_is_value": lead["listed_price"] / 100.0,
            "arv": arv_cents / 100.0,
            "repair_costs": estimated_repairs_cents / 100.0,
            "wholesale_fee": 10000.0,
            "mao": mao_cents / 100.0,
            "is_manual_override": is_manual_override,
        }

    async def underwrite_lead(self, lead_id: str) -> dict:
        """
        Run the LLM underwriting analysis on a lead's raw_description.

        Returns a result dict with an "outcome" discriminator:
        - "not_found":           lead does not exist
        - "missing_description": lead has no raw_description to analyze
        - "success":             extraction stored; includes the extracted fields
        - "error":               LLM failure; underwriting_error flag was set
        """
        lead = await self.db.fetchrow(
            "SELECT id, raw_description, kanban_stage FROM leads WHERE id = $1 AND deleted_at IS NULL",
            lead_id
        )

        if lead is None:
            return {"outcome": "not_found", "lead_id": lead_id}

        raw_description = lead["raw_description"]

        if not raw_description or raw_description.strip() == "":
            return {"outcome": "missing_description", "lead_id": lead_id}

        llm_client = OpenRouterClient(max_tokens=1000, timeout=15.0)
        system_prompt = get_underwriting_prompt()

        try:
            extraction = await llm_client.extract_underwriting_data(
                raw_description=raw_description,
                system_prompt=system_prompt
            )

            estimated_repairs = int(extraction.get("estimated_repairs", 0) * 100)
            hvac_condition = extraction.get("hvac_condition")
            roof_condition = extraction.get("roof_condition")
            motivation_level = extraction.get("motivation_level")

            await self.db.execute(
                """
                UPDATE leads
                SET estimated_repairs = $1,
                    hvac_condition = $2,
                    roof_condition = $3,
                    motivation_level = $4,
                    underwriting_error = 0,
                    updated_at = $5
                WHERE id = $6
                """,
                estimated_repairs, hvac_condition, roof_condition, motivation_level,
                datetime.now(timezone.utc).isoformat(), lead_id
            )

            return {
                "outcome": "success",
                "id": lead_id,
                "estimated_repairs": extraction.get("estimated_repairs"),
                "hvac_condition": hvac_condition,
                "roof_condition": roof_condition,
                "motivation_level": motivation_level,
                "underwriting_error": False,
            }

        except Exception:
            await self.db.execute(
                """
                UPDATE leads
                SET underwriting_error = 1,
                    updated_at = $1
                WHERE id = $2
                """,
                datetime.now(timezone.utc).isoformat(), lead_id
            )

            return {
                "outcome": "error",
                "id": lead_id,
                "estimated_repairs": None,
                "hvac_condition": None,
                "roof_condition": None,
                "motivation_level": None,
                "underwriting_error": True,
            }
