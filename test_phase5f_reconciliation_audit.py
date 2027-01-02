"""
backend/test_phase5f_reconciliation_audit.py

Targeted tests for Phase 5F.1B.5 read-only reconciliation audit tooling:

- Read-only enforcement is database-enforced (SQLSTATE 25006) and leaves
  table/database fingerprints unchanged.
- Audit/dry-run manifests are deterministic and checksum-verifiable.
- Intentional shared records are preserved; ambiguous NULL-org records are
  flagged without blanket default-organization assignment.
- Explicit ownership ledgers can support proposals; activity/acquisition
  credit never fabricates ownership.
- Outstanding obligations are excluded from cold inventory.
- Cross-organization evidence and unapproved organizations are reported with
  actionable management worklists.
- Environment/database safety guards remain enforced.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import uuid
from datetime import datetime, timezone

import pytest

from scripts import phase5f_reconciliation_audit as audit
from scripts.phase5f_reconciliation_audit import (
    FINGERPRINT_TABLES,
    READ_ONLY_SQLSTATE,
    SchemaCompatibilityError,
    _display_name,
    _proposal_conflicts_with_ambiguity,
    _row_identifier,
    build_reconciliation_manifest,
    compute_database_fingerprint,
    read_only_transaction,
    verify_schema_compatibility,
)
from test_phase2_communication_db import _connect

NOW = "2026-02-01T12:00:00+00:00"
TARGET = {
    "app_env": "test",
    "host": "local",
    "port": 5432,
    "database": "testdb",
}


def _run(coro):
    return asyncio.run(coro)


def _canonical(value) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=True)


def _checksum(manifest: dict) -> str:
    payload = dict(manifest)
    payload.pop("manifest_checksum", None)
    return "sha256:" + hashlib.sha256(_canonical(payload).encode("utf-8")).hexdigest()


async def _insert_org(conn, org_id: str, *, approved: int = 1) -> None:
    await conn.execute(
        "INSERT INTO organizations (id, name, created_at, is_approved, is_demo) "
        "VALUES ($1,$2,$3,$4,0) ON CONFLICT (id) DO NOTHING",
        org_id,
        f"Org {org_id}",
        NOW,
        approved,
    )


async def _insert_operator(
    conn,
    op_id: str,
    username: str,
    org_id: str,
    *,
    is_active: int = 1,
    role: str = "employee",
    prospect_dialer_access: int = 1,
    can_manage_dispositions: int = 0,
    can_coordinate_transactions: int = 0,
    training_required: int = 0,
    training_qualified_at: str | None = None,
    training_requalification_required: int = 0,
    deleted_at: str | None = None,
) -> None:
    await conn.execute(
        """
        INSERT INTO operators (
            id, username, password_hash, created_at, first_name, last_name,
            role, organization_id, is_active, prospect_dialer_access,
            agent_dialer_access, buyer_dialer_access, receives_inbound_calls,
            can_manage_dispositions, can_coordinate_transactions,
            training_required, training_qualified_at,
            training_requalification_required, deleted_at
        ) VALUES ($1,$2,'x',$3,'Recon','Tester',$4,$5,$6,$7,1,1,1,$8,$9,$10,$11,$12,$13)
        """,
        op_id,
        username,
        NOW,
        role,
        org_id,
        is_active,
        prospect_dialer_access,
        can_manage_dispositions,
        can_coordinate_transactions,
        training_required,
        training_qualified_at,
        training_requalification_required,
        deleted_at,
    )


async def _insert_buyer(
    conn,
    buyer_id: str,
    *,
    org_id: str | None,
    full_name: str,
    source: str = "manual",
    acquisition_method: str | None = None,
    acquired_by_operator_id: str | None = None,
    origin_lead_id: str | None = None,
    relationship_status: str = "Cold",
    list_id: str | None = None,
    no_answer_count: int = 0,
    assigned_representative_id: str | None = None,
) -> None:
    await conn.execute(
        """
        INSERT INTO buyers (
            id, organization_id, full_name, phone, email, source, created_at,
            updated_at, list_id, relationship_status, do_not_contact,
            acquisition_method, acquired_by_operator_id, origin_lead_id,
            no_answer_count, assigned_representative_id
        ) VALUES ($1,$2,$3,$4,$5,$6,$7,$7,$8,$9,0,$10,$11,$12,$13,$14)
        """,
        buyer_id,
        org_id,
        full_name,
        f"615555{abs(hash(buyer_id)) % 10000:04d}",
        f"{buyer_id}@example.test",
        source,
        NOW,
        list_id,
        relationship_status,
        acquisition_method or "manual",
        acquired_by_operator_id,
        origin_lead_id,
        no_answer_count,
        assigned_representative_id,
    )


async def _insert_agent(
    conn,
    agent_id: str,
    *,
    org_id: str | None,
    full_name: str,
    connection_status: str = "Cold",
    owner_operator_id: str | None = None,
    acquired_by_operator_id: str | None = None,
    list_id: str | None = None,
) -> None:
    await conn.execute(
        """
        INSERT INTO agents (
            id, full_name, phone, phone_type, created_at, updated_at, source,
            organization_id, list_id, connection_status, do_not_contact,
            owner_operator_id, acquired_by_operator_id, licensed_city,
            licensed_state
        ) VALUES ($1,$2,$3,'direct',$4,$4,'manual',$5,$6,$7,0,$8,$9,
                  'Nashville','TN')
        """,
        agent_id,
        full_name,
        f"615555{abs(hash(agent_id)) % 10000:04d}",
        NOW,
        org_id,
        list_id,
        connection_status,
        owner_operator_id,
        acquired_by_operator_id,
    )


async def _insert_lead(
    conn,
    lead_id: str,
    *,
    org_id: str | None,
    address: str,
    kanban_stage: str = "Prospect",
    agent_id: str | None = None,
    assigned_representative_id: str | None = None,
    opportunity_owner_operator_id: str | None = None,
    acquired_by_operator_id: str | None = None,
    list_id: str | None = None,
    opportunity_reassignment_required: int = 0,
) -> None:
    await conn.execute(
        """
        INSERT INTO leads (
            id, source_url, address, owner_name, owner_phone, kanban_stage,
            created_at, updated_at, organization_id, list_id, buyer_intent,
            do_not_contact, agent_id, assigned_representative_id,
            opportunity_owner_operator_id, acquired_by_operator_id,
            city, state, opportunity_reassignment_required
        ) VALUES ($1,'https://example.test/listing',$2,'Owner','6155550100',$3,
                  $4,$4,$5,$6,0,0,$7,$8,$9,$10,'Nashville','TN',$11)
        """,
        lead_id,
        address,
        kanban_stage,
        NOW,
        org_id,
        list_id,
        agent_id,
        assigned_representative_id,
        opportunity_owner_operator_id,
        acquired_by_operator_id,
        opportunity_reassignment_required,
    )


async def _insert_communication_obligation(
    conn, obligation_id: str, org_id: str, buyer_id: str
) -> None:
    await conn.execute(
        """
        INSERT INTO communication_obligations (
            id, organization_id, kind, channel, state, phone_key, context_key,
            contact_type, contact_id, origin, first_required_attention_at,
            source_count, attempt_count, created_at, updated_at
        ) VALUES ($1,$2,'callback','call','needs_callback',$3,'',
                  'buyer',$4,'employee_created',$5,0,0,$5,$5)
        """,
        obligation_id,
        org_id,
        f"phone-{obligation_id}",
        buyer_id,
        NOW,
    )


async def _insert_event(
    conn,
    event_id: str,
    *,
    org_id: str | None,
    buyer_id: str | None = None,
    lead_id: str | None = None,
    agent_id: str | None = None,
    assigned_operator_id: str | None = None,
    assigned_by_operator_id: str | None = None,
    source_call_log_id: str | None = None,
    creator_username: str = "recon-creator",
    status: str = "Pending",
) -> None:
    await conn.execute(
        """
        INSERT INTO events (
            id, buyer_id, lead_id, agent_id, event_time, status, created_at,
            updated_at, operator_id, organization_id, assigned_operator_id,
            assigned_by_operator_id, source_call_log_id, event_purpose
        ) VALUES ($1,$2,$3,$4,$5,$6,$5,$5,$7,$8,$9,$10,$11,'follow_up')
        """,
        event_id,
        buyer_id,
        lead_id,
        agent_id,
        NOW,
        status,
        creator_username,
        org_id,
        assigned_operator_id,
        assigned_by_operator_id,
        source_call_log_id,
    )


class _ReconFixture:
    def __init__(self, conn, tag: str):
        self.conn = conn
        self.tag = tag
        self.org_id = f"org-5f-{tag}"
        self.org2_id = f"org-5f2-{tag}"
        self.unapproved_org_id = f"org-5fu-{tag}"
        self.op_id = f"op-5f-{tag}"
        self.op2_id = f"op-5f2-{tag}"
        self.ids: dict[str, str] = {}

    async def setup(self):
        conn = self.conn
        await _insert_org(conn, self.org_id)
        await _insert_org(conn, self.org2_id)
        await _insert_org(conn, self.unapproved_org_id, approved=0)
        await _insert_operator(conn, self.op_id, f"recon-{self.tag}", self.org_id)
        await _insert_operator(conn, self.op2_id, f"recon2-{self.tag}", self.org2_id)

        # Intentional shared public buyer + ambiguous NULL-org buyer.
        self.ids["public_buyer"] = f"buyer-pub-{self.tag}"
        await _insert_buyer(
            conn,
            self.ids["public_buyer"],
            org_id=None,
            full_name="Public Shared Buyer",
            source="public_form",
            acquisition_method="website_registration",
        )
        self.ids["ambiguous_null_buyer"] = f"buyer-null-{self.tag}"
        await _insert_buyer(
            conn,
            self.ids["ambiguous_null_buyer"],
            org_id=None,
            full_name="Ambiguous Legacy Buyer",
            source="manual",
        )

        # Untouched contact and No Answer evidence.
        self.ids["untouched_buyer"] = f"buyer-untouched-{self.tag}"
        await _insert_buyer(
            conn, self.ids["untouched_buyer"], org_id=self.org_id, full_name="Untouched"
        )
        self.ids["no_answer_buyer"] = f"buyer-noans-{self.tag}"
        await _insert_buyer(
            conn,
            self.ids["no_answer_buyer"],
            org_id=self.org_id,
            full_name="No Answer Buyer",
            list_id="buyer-no-answer-list",
            no_answer_count=2,
        )

        # Active relationship with explicit ownership ledger -> proposal.
        self.ids["active_buyer"] = f"buyer-active-{self.tag}"
        await _insert_buyer(
            conn,
            self.ids["active_buyer"],
            org_id=self.org_id,
            full_name="Active Ledger Buyer",
            relationship_status="Active",
        )
        await conn.execute(
            """
            INSERT INTO relationship_ownership_history (
                id, organization_id, entity_type, entity_id,
                previous_owner_operator_id, new_owner_operator_id,
                changed_by_operator_id, action, created_at
            ) VALUES ($1,$2,'buyer',$3,NULL,$4,$4,'assigned',$5)
            """,
            f"own-active-{self.tag}",
            self.org_id,
            self.ids["active_buyer"],
            self.op_id,
            NOW,
        )

        # Active agent with acquisition credit/activity but no ledger.
        self.ids["fabrication_agent"] = f"agent-fabrication-{self.tag}"
        await _insert_agent(
            conn,
            self.ids["fabrication_agent"],
            org_id=self.org_id,
            full_name="No Fabricated Owner",
            connection_status="Active",
            acquired_by_operator_id=self.op_id,
        )
        await conn.execute(
            "UPDATE agents SET description = $1 WHERE id = $2",
            "Worked by multiple callers; no owner assigned.",
            self.ids["fabrication_agent"],
        )

        # Active agent with cross-org owner -> conflicting attribution.
        self.ids["conflict_agent"] = f"agent-conflict-{self.tag}"
        await _insert_agent(
            conn,
            self.ids["conflict_agent"],
            org_id=self.org_id,
            full_name="Cross-Org Owner Agent",
            connection_status="Active",
            owner_operator_id=self.op2_id,
        )

        # Outstanding obligation contact should never be cold inventory.
        self.ids["obligation_buyer"] = f"buyer-obligation-{self.tag}"
        await _insert_buyer(
            conn,
            self.ids["obligation_buyer"],
            org_id=self.org_id,
            full_name="Callback Obligation Buyer",
            relationship_status="Cold",
        )
        self.ids["obligation"] = f"ob-5f-{self.tag}"
        await _insert_communication_obligation(
            conn,
            self.ids["obligation"],
            self.org_id,
            self.ids["obligation_buyer"],
        )

        # Cross-org event and missing-responsibility event + history proposal.
        self.ids["cross_buyer"] = f"buyer-cross-{self.tag}"
        await _insert_buyer(
            conn, self.ids["cross_buyer"], org_id=self.org2_id, full_name="Cross Org Buyer"
        )
        self.ids["cross_event"] = f"event-cross-{self.tag}"
        await _insert_event(
            conn,
            self.ids["cross_event"],
            org_id=self.org_id,
            buyer_id=self.ids["cross_buyer"],
            assigned_operator_id=self.op_id,
        )
        self.ids["missing_event"] = f"event-missing-{self.tag}"
        await _insert_event(
            conn,
            self.ids["missing_event"],
            org_id=self.org_id,
            buyer_id=self.ids["untouched_buyer"],
            assigned_operator_id=None,
        )
        self.ids["history_event"] = f"event-history-{self.tag}"
        await _insert_event(
            conn,
            self.ids["history_event"],
            org_id=self.org_id,
            buyer_id=self.ids["untouched_buyer"],
            assigned_operator_id=None,
        )
        await conn.execute(
            """
            INSERT INTO event_assignment_history (
                id, event_id, previous_assignee_operator_id,
                new_assignee_operator_id, assigned_by_operator_id, assigned_at
            ) VALUES ($1,$2,NULL,$3,$3,$4)
            """,
            f"evhist-{self.tag}",
            self.ids["history_event"],
            self.op_id,
            NOW,
        )

        # Cross-org membership + deterministic NULL-org membership derivation.
        self.ids["company_list"] = f"list-5f-{self.tag}"
        await conn.execute(
            "INSERT INTO campaign_lists (id, name, created_at, organization_id, list_type) "
            "VALUES ($1,$2,$3,$4,'BUYER')",
            self.ids["company_list"],
            "Company Buyer List",
            NOW,
            self.org_id,
        )
        self.ids["other_list"] = f"list-5f2-{self.tag}"
        await conn.execute(
            "INSERT INTO campaign_lists (id, name, created_at, organization_id, list_type) "
            "VALUES ($1,$2,$3,$4,'BUYER')",
            self.ids["other_list"],
            "Other Org Buyer List",
            NOW,
            self.org2_id,
        )
        self.ids["cross_membership"] = f"mem-cross-{self.tag}"
        await conn.execute(
            "INSERT INTO campaign_memberships "
            "(id, organization_id, entity_type, entity_id, campaign_list_id, added_at) "
            "VALUES ($1,$2,'buyer',$3,$4,$5)",
            self.ids["cross_membership"],
            self.org_id,
            self.ids["untouched_buyer"],
            self.ids["other_list"],
            NOW,
        )
        self.ids["derive_membership"] = f"mem-derive-{self.tag}"
        await conn.execute(
            "INSERT INTO campaign_memberships "
            "(id, organization_id, entity_type, entity_id, campaign_list_id, added_at) "
            "VALUES ($1,NULL,'buyer',$2,$3,$4)",
            self.ids["derive_membership"],
            self.ids["untouched_buyer"],
            self.ids["company_list"],
            NOW,
        )

        # Category E: active seller opportunity + agent-linked opportunity + deal.
        self.ids["listing_agent"] = f"agent-listing-{self.tag}"
        await _insert_agent(
            conn,
            self.ids["listing_agent"],
            org_id=self.org_id,
            full_name="Listing Agent",
        )
        self.ids["seller_lead"] = f"lead-seller-{self.tag}"
        await _insert_lead(
            conn,
            self.ids["seller_lead"],
            org_id=self.org_id,
            address="1 Seller Way, Nashville, TN",
            kanban_stage="Offer Submitted",
            acquired_by_operator_id=self.op_id,
        )
        self.ids["agent_lead"] = f"lead-agent-{self.tag}"
        await _insert_lead(
            conn,
            self.ids["agent_lead"],
            org_id=self.org_id,
            address="2 Agent Way, Nashville, TN",
            kanban_stage="Offer Submitted",
            agent_id=self.ids["listing_agent"],
        )
        self.ids["deal"] = f"deal-5f-{self.tag}"
        await conn.execute(
            """
            INSERT INTO deals (
                id, organization_id, lead_id, stage, created_by_operator_id,
                updated_by_operator_id, acquisition_purchase_price_cents,
                buyer_assignment_price_cents, assignment_buyer_id, created_at,
                updated_at
            ) VALUES ($1,$2,$3,'assignment_pending',$4,$4,5000000,7000000,
                      NULL,$5,$5)
            """,
            self.ids["deal"],
            self.org_id,
            self.ids["seller_lead"],
            self.op_id,
            NOW,
        )
        return self

    async def cleanup(self):
        conn = self.conn
        orgs = [self.org_id, self.org2_id, self.unapproved_org_id]
        tag = self.tag
        await conn.execute(
            "DELETE FROM communication_obligations WHERE organization_id = ANY($1::TEXT[]) "
            "OR id LIKE $2",
            orgs,
            f"%{tag}%",
        )
        await conn.execute(
            "DELETE FROM event_assignment_history WHERE event_id IN "
            "(SELECT id FROM events WHERE organization_id = ANY($1::TEXT[]) OR id LIKE $2)",
            orgs,
            f"%{tag}%",
        )
        await conn.execute(
            "DELETE FROM events WHERE organization_id = ANY($1::TEXT[]) OR id LIKE $2",
            orgs,
            f"%{tag}%",
        )
        for table in (
            "deal_responsibility_history",
            "deal_responsibilities",
            "deal_handoffs",
            "deal_tasks",
        ):
            await conn.execute(
                f'DELETE FROM "{table}" WHERE organization_id = ANY($1::TEXT[])',
                orgs,
            )
        await conn.execute(
            "DELETE FROM deals WHERE organization_id = ANY($1::TEXT[]) OR id LIKE $2",
            orgs,
            f"%{tag}%",
        )
        await conn.execute(
            "DELETE FROM relationship_ownership_history WHERE organization_id = ANY($1::TEXT[]) "
            "OR entity_id LIKE $2",
            orgs,
            f"%{tag}%",
        )
        await conn.execute(
            "DELETE FROM campaign_memberships WHERE id LIKE $1 OR organization_id = ANY($2::TEXT[])",
            f"%{tag}%",
            orgs,
        )
        await conn.execute(
            "DELETE FROM buyers WHERE organization_id = ANY($1::TEXT[]) OR id LIKE $2",
            orgs,
            f"%{tag}%",
        )
        await conn.execute(
            "DELETE FROM leads WHERE organization_id = ANY($1::TEXT[]) OR id LIKE $2",
            orgs,
            f"%{tag}%",
        )
        await conn.execute(
            "DELETE FROM agents WHERE organization_id = ANY($1::TEXT[]) OR id LIKE $2",
            orgs,
            f"%{tag}%",
        )
        await conn.execute(
            "DELETE FROM campaign_lists WHERE organization_id = ANY($1::TEXT[]) OR id LIKE $2",
            orgs,
            f"%{tag}%",
        )
        await conn.execute(
            "DELETE FROM operators WHERE organization_id = ANY($1::TEXT[]) OR id LIKE $2",
            orgs,
            f"%{tag}%",
        )
        await conn.execute(
            "DELETE FROM organizations WHERE id = ANY($1::TEXT[])",
            orgs,
        )


def test_environment_safety_guard_and_read_only_enforcement():
    async def run():
        conn = await _connect()
        try:
            before = await compute_database_fingerprint(conn)
            buyer_count_before = await conn.fetchval("SELECT COUNT(*) FROM buyers")
            manifest = await build_reconciliation_manifest(
                conn, mode="audit", target_metadata=TARGET
            )
            assert manifest["read_only"] is True
            assert manifest["mode"] == "audit"
            assert manifest["target"]["fingerprint"]["combined_sha256"] == before["combined_sha256"]

            # Database-enforced read-only: a write inside the audit transaction fails.
            with pytest.raises(Exception) as exc_info:
                async with read_only_transaction(conn):
                    await conn.execute(
                        "INSERT INTO organizations (id, name, created_at, is_approved) "
                        "VALUES ('read-only-probe', 'probe', $1, 1)",
                        NOW,
                    )
            assert getattr(exc_info.value, "sqlstate", None) == READ_ONLY_SQLSTATE
            assert "read-only" in str(exc_info.value).lower()

            after = await compute_database_fingerprint(conn)
            assert after["combined_sha256"] == before["combined_sha256"]
            assert await conn.fetchval("SELECT COUNT(*) FROM buyers") == buyer_count_before
            assert await conn.fetchval(
                "SELECT COUNT(*) FROM organizations WHERE id='read-only-probe'"
            ) == 0
        finally:
            await conn.close()

    _run(run())


def test_manifest_is_deterministic_and_checksum_is_valid():
    async def run():
        conn = await _connect()
        try:
            audit1 = await build_reconciliation_manifest(
                conn, mode="audit", target_metadata=TARGET
            )
            audit2 = await build_reconciliation_manifest(
                conn, mode="audit", target_metadata=TARGET
            )
            assert audit1["manifest_checksum"] == audit2["manifest_checksum"]
            assert audit1["manifest_checksum"] == _checksum(audit1)
            assert audit1["target"]["fingerprint"]["combined_sha256"] == (
                audit2["target"]["fingerprint"]["combined_sha256"]
            )
            assert "generated_at" not in audit1

            dry1 = await build_reconciliation_manifest(
                conn, mode="dry-run", target_metadata=TARGET
            )
            dry2 = await build_reconciliation_manifest(
                conn, mode="dry-run", target_metadata=TARGET
            )
            assert dry1["mode"] == "dry-run"
            assert dry1["read_only"] is True
            assert dry1["manifest_checksum"] == dry2["manifest_checksum"]
            assert dry1["manifest_checksum"] == _checksum(dry1)
            assert dry1["target"]["fingerprint"] == audit1["target"]["fingerprint"]
            assert dry1["proposals"] == audit1["proposals"]
            assert dry1["ambiguities"] == audit1["ambiguities"]
        finally:
            await conn.close()

    _run(run())


def test_reconciliation_classification_fixtures_and_worklist():
    async def run():
        conn = await _connect()
        tag = uuid.uuid4().hex[:8]
        fixture = _ReconFixture(conn, tag)
        try:
            await fixture.setup()
            before = await compute_database_fingerprint(conn)
            manifest = await build_reconciliation_manifest(
                conn, mode="audit", target_metadata=TARGET
            )
            assert manifest["manifest_checksum"] == _checksum(manifest)
            after = await compute_database_fingerprint(conn)
            assert after["combined_sha256"] == before["combined_sha256"]

            ids = fixture.ids
            proposals = manifest["proposals"]
            ambiguities = manifest["ambiguities"]
            proposal_by_record = {
                (p["record_type"], p["record_id"], p["field"]): p for p in proposals
            }
            ambiguity_by_record = {}
            for item in ambiguities:
                ambiguity_by_record.setdefault(
                    (item["record_type"], item["record_id"]), []
                ).append(item)

            # A. Untouched contact and No Answer preservation.
            assert manifest["counts"]["by_discrepancy"].get("A_PRESERVE_UNTOUCHED", 0) >= 1
            assert manifest["counts"]["by_discrepancy"].get("B_PRESERVE_NO_ANSWER", 0) >= 1
            assert manifest["preserved"]["B_evidence"]["contact_work_state_rows"] >= 0
            assert not any(
                p["record_id"] in {ids["untouched_buyer"], ids["no_answer_buyer"]}
                for p in proposals
            )

            # Intentional shared public buyer preserved; ambiguous NULL-org flagged.
            shared = manifest["intentional_shared"]
            assert ids["public_buyer"] in shared["confirmed_public_buyer_ids"]
            assert not any(p["record_id"] == ids["public_buyer"] for p in proposals)
            assert (("buyer", ids["public_buyer"]) not in ambiguity_by_record)
            amb = ambiguity_by_record[("buyer", ids["ambiguous_null_buyer"])]
            assert any(a["issue_code"] == "ambiguous_null_organization" for a in amb)
            assert not any(
                p["record_id"] == ids["ambiguous_null_buyer"]
                for p in proposals
            )

            # C. Explicit ownership ledger -> deterministic proposal.
            owner_proposal = proposal_by_record[
                ("buyer", ids["active_buyer"], "assigned_representative_id")
            ]
            assert owner_proposal["proposed_value"] == fixture.op_id
            assert owner_proposal["requires_management_approval"] is True
            assert owner_proposal["evidence"][0]["source_table"] == "relationship_ownership_history"

            # C. No fabricated ownership from acquisition credit/notes/activity.
            fab_props = [
                p
                for p in proposals
                if p["record_id"] == ids["fabrication_agent"]
            ]
            assert fab_props == []
            fab_amb = ambiguity_by_record[("agent", ids["fabrication_agent"])]
            assert any(a["issue_code"] == "missing_relationship_ownership" for a in fab_amb)
            assert any(
                "acquisition_credit_operator_id" in a["evidence"]
                for a in fab_amb
                if a["issue_code"] == "missing_relationship_ownership"
            )

            # C. Conflicting attribution detected.
            conflict_amb = ambiguity_by_record[("agent", ids["conflict_agent"])]
            assert any(
                a["issue_code"] == "conflicting_relationship_attribution"
                for a in conflict_amb
            )

            # D. Outstanding obligation preserved and excluded from cold inventory.
            assert ids["obligation_buyer"] in manifest["cold_inventory"][
                "excluded_obligation_contact_ids"
            ]
            ob_amb = ambiguity_by_record[
                ("communication_obligation", ids["obligation"])
            ]
            assert any(
                a["issue_code"] == "outstanding_obligation_missing_responsibility"
                for a in ob_amb
            )
            assert not any(
                p["record_id"] in {ids["obligation"], ids["obligation_buyer"]}
                for p in proposals
            )

            # E. Active seller opportunity missing acquisition responsibility;
            # agent-linked semantics preserved; deal departments flagged separately.
            seller_amb = ambiguity_by_record[("lead_opportunity", ids["seller_lead"])]
            assert any(
                a["issue_code"] == "missing_acquisition_responsibility"
                for a in seller_amb
            )
            assert not any(
                p["record_id"] == ids["seller_lead"] for p in proposals
            )
            assert ("lead_opportunity", ids["agent_lead"]) not in ambiguity_by_record
            assert not any(p["record_id"] == ids["agent_lead"] for p in proposals)
            assert manifest["counts"]["by_discrepancy"].get(
                "E_PRESERVE_AGENT_LINKED_OPPORTUNITY", 0
            ) >= 1
            deal_amb = ambiguity_by_record[("deal", ids["deal"])]
            deal_issue_codes = {a["issue_code"] for a in deal_amb}
            assert "missing_dispositions_responsibility" in deal_issue_codes
            assert "missing_transaction_coordination_responsibility" in deal_issue_codes

            # F. Event assignee history proposal and missing assignee ambiguity.
            event_proposal = proposal_by_record[
                ("event", ids["history_event"], "assigned_operator_id")
            ]
            assert event_proposal["proposed_value"] == fixture.op_id
            assert any(
                a["issue_code"] == "missing_event_responsibility"
                for a in ambiguity_by_record[("event", ids["missing_event"])]
            )

            # G. Cross-org evidence, deterministic membership derivation,
            # unapproved organization, and no blanket default-org assignment.
            assert any(
                a["issue_code"] == "cross_organization_inconsistency"
                for a in ambiguity_by_record[("event", ids["cross_event"])]
            )
            cross_mem = ambiguity_by_record[
                ("campaign_membership", ids["cross_membership"])
            ]
            assert any(
                a["issue_code"] == "cross_organization_inconsistency"
                for a in cross_mem
            )
            derive_proposal = proposal_by_record[
                ("campaign_membership", ids["derive_membership"], "organization_id")
            ]
            assert derive_proposal["proposed_value"] == fixture.org_id
            unapproved_amb = ambiguity_by_record[
                ("organization", fixture.unapproved_org_id)
            ]
            assert any(a["issue_code"] == "unapproved_organization" for a in unapproved_amb)
            assert not any(
                p["record_id"] == fixture.unapproved_org_id for p in proposals
            )

            # Worklist includes actionable reasons/actions for every finding.
            worklist = manifest["management_review"]["worklist"]
            worklist_ids = {(w["record_type"], w["record_id"]) for w in worklist}
            assert ("buyer", ids["ambiguous_null_buyer"]) in worklist_ids
            assert ("communication_obligation", ids["obligation"]) in worklist_ids
            assert ("deal", ids["deal"]) in worklist_ids
            assert all(w["suggested_action"] and w["reasons"] for w in worklist)
            assert manifest["management_review"]["total_items"] == len(worklist)

            # Determinism over the committed fixture data.
            second = await build_reconciliation_manifest(
                conn, mode="audit", target_metadata=TARGET
            )
            assert second["manifest_checksum"] == manifest["manifest_checksum"]
        finally:
            await fixture.cleanup()
            await conn.close()

    _run(run())


class _CorrectionFixture:
    def __init__(self, conn, tag: str):
        self.conn = conn
        self.tag = tag
        self.org_id = f"org-corr-{tag}"
        self.org2_id = f"org-corr2-{tag}"
        self.unapproved_org_id = f"org-corru-{tag}"
        self.training_org_id = f"training-sandbox-corr-{tag}"
        self.op_id = f"op-corr-{tag}"
        self.op_b = f"op-corr-b-{tag}"
        self.op_disp = f"op-corr-disp-{tag}"
        self.op_disp2 = f"op-corr-disp2-{tag}"
        self.op_nodisp = f"op-corr-nodisp-{tag}"
        self.op_no_prospect = f"op-corr-nopros-{tag}"
        self.op_training = f"op-corr-training-{tag}"
        self.op_inactive = f"op-corr-inactive-{tag}"
        self.op2 = f"op-corr-org2-{tag}"
        self.ids: dict[str, str] = {}

    def _id(self, name: str) -> str:
        value = f"{name}-{self.tag}"
        self.ids[name] = value
        return value

    async def setup_base(self) -> None:
        conn = self.conn
        await _insert_org(conn, self.org_id)
        await _insert_org(conn, self.org2_id)
        await _insert_org(conn, self.unapproved_org_id, approved=0)
        await conn.execute(
            "INSERT INTO organizations (id, name, created_at, is_approved, is_demo) "
            "VALUES ($1,$2,$3,1,0) ON CONFLICT (id) DO NOTHING",
            self.training_org_id,
            f"Training Org {self.training_org_id}",
            NOW,
        )
        await _insert_operator(conn, self.op_id, f"corr-{self.tag}", self.org_id)
        await _insert_operator(conn, self.op_b, f"corr-b-{self.tag}", self.org_id)
        await _insert_operator(
            conn, self.op_disp, f"corr-disp-{self.tag}", self.org_id,
            can_manage_dispositions=1, can_coordinate_transactions=1,
        )
        await _insert_operator(
            conn, self.op_disp2, f"corr-disp2-{self.tag}", self.org_id,
            can_manage_dispositions=1, can_coordinate_transactions=1,
        )
        await _insert_operator(conn, self.op_nodisp, f"corr-nodisp-{self.tag}", self.org_id)
        await _insert_operator(
            conn, self.op_no_prospect, f"corr-nopros-{self.tag}", self.org_id,
            prospect_dialer_access=0,
        )
        await _insert_operator(
            conn, self.op_training, f"corr-training-{self.tag}", self.org_id,
            training_required=1,
        )
        await _insert_operator(
            conn, self.op_inactive, f"corr-inactive-{self.tag}", self.org_id,
            is_active=0,
        )
        await _insert_operator(conn, self.op2, f"corr-org2-{self.tag}", self.org2_id)

    async def setup_ownership(self) -> None:
        conn = self.conn
        await self.setup_base()
        lead_deal = self._id("lead-deal")
        await _insert_lead(
            conn, lead_deal, org_id=self.org_id,
            address="1 Deal Way", kanban_stage="Under Contract",
            opportunity_owner_operator_id=self.op_id,
        )
        listing_agent = self._id("agent-listing")
        await _insert_agent(
            conn, listing_agent, org_id=self.org_id, full_name="Listing Agent"
        )

        deal_leads: dict[str, str] = {}

        async def insert_deal(name: str) -> str:
            deal_id = self._id(name)
            deal_lead = f"{deal_id}-lead"
            deal_leads[deal_id] = deal_lead
            await _insert_lead(
                conn, deal_lead, org_id=self.org_id,
                address=f"{deal_id} Way", kanban_stage="Under Contract",
                opportunity_owner_operator_id=self.op_id,
            )
            await conn.execute(
                """
                INSERT INTO deals (
                    id, organization_id, lead_id, stage, created_by_operator_id,
                    updated_by_operator_id, acquisition_purchase_price_cents,
                    buyer_assignment_price_cents, assignment_buyer_id,
                    created_at, updated_at
                ) VALUES ($1,$2,$3,'assignment_pending',$4,$4,5000000,7000000,
                          NULL,$5,$5)
                """,
                deal_id,
                self.org_id,
                deal_lead,
                self.op_id,
                NOW,
            )
            return deal_id

        async def insert_deal_history(
            history_id: str, deal_id: str, *, action: str,
            previous: str | None, new: str | None, created_at: str,
        ) -> None:
            await conn.execute(
                """
                INSERT INTO deal_responsibility_history (
                    id, organization_id, deal_id, lead_id, department, action,
                    previous_operator_id, new_operator_id, assignment_source,
                    created_at
                ) VALUES ($1,$2,$3,$4,'dispositions',$5,$6,$7,'manager',$8)
                """,
                history_id, self.org_id, deal_id, deal_leads[deal_id],
                action, previous, new, created_at,
            )

        deal_release = await insert_deal("deal-release")
        await insert_deal_history(
            self._id("deal-hist-old"), deal_release, action="assigned",
            previous=None, new=self.op_disp,
            created_at="2026-01-01T00:00:00+00:00",
        )
        await insert_deal_history(
            self._id("deal-hist-release"), deal_release, action="returned",
            previous=self.op_disp, new=None, created_at=NOW,
        )

        deal_conflict = await insert_deal("deal-conflict")
        await insert_deal_history(
            self._id("deal-hist-c1"), deal_conflict, action="assigned",
            previous=None, new=self.op_disp, created_at=NOW,
        )
        await insert_deal_history(
            self._id("deal-hist-c2"), deal_conflict, action="assigned",
            previous=None, new=self.op_disp2, created_at=NOW,
        )

        deal_nocap = await insert_deal("deal-nocap")
        await insert_deal_history(
            self._id("deal-hist-nocap"), deal_nocap, action="assigned",
            previous=None, new=self.op_nodisp, created_at=NOW,
        )

        lead_pending = self._id("lead-pending")
        await _insert_lead(
            conn, lead_pending, org_id=self.org_id,
            address="2 Pending Way", kanban_stage="Offer Submitted",
            assigned_representative_id=self.op_id,
        )
        await conn.execute(
            """
            INSERT INTO opportunity_handoffs (
                id, organization_id, lead_id, status, from_operator_id,
                to_operator_id, created_at, updated_at
            ) VALUES ($1,$2,$3,'pending',$4,$5,$6,$6)
            """,
            self._id("opp-handoff"), self.org_id, lead_pending,
            self.op_id, self.op_b, NOW,
        )

        lead_opp_conflict = self._id("lead-opp-conflict")
        await _insert_lead(
            conn, lead_opp_conflict, org_id=self.org_id,
            address="3 Conflict Way", kanban_stage="Offer Submitted",
        )
        for suffix, candidate in (("a", self.op_id), ("b", self.op_b)):
            await conn.execute(
                """
                INSERT INTO lead_opportunity_responsibility_history (
                    id, organization_id, lead_id, new_operator_id,
                    change_source, created_at
                ) VALUES ($1,$2,$3,$4,'handoff_accepted',$5)
                """,
                self._id(f"opp-hist-{suffix}"), self.org_id,
                lead_opp_conflict, candidate, NOW,
            )

        lead_opp_org = self._id("lead-opp-org")
        await _insert_lead(
            conn, lead_opp_org, org_id=self.org_id,
            address="4 Org Way", kanban_stage="Offer Submitted",
        )
        await conn.execute(
            """
            INSERT INTO lead_opportunity_responsibility_history (
                id, organization_id, lead_id, new_operator_id,
                change_source, created_at
            ) VALUES ($1,$2,$3,$4,'handoff_accepted',$5)
            """,
            self._id("opp-hist-org"), self.org2_id, lead_opp_org,
            self.op_id, NOW,
        )

        lead_agent_invalid = self._id("lead-agent-invalid")
        await _insert_lead(
            conn, lead_agent_invalid, org_id=self.org_id,
            address="5 Agent Way", kanban_stage="Offer Submitted",
            agent_id=listing_agent,
            opportunity_owner_operator_id=self.op2,
        )

        lead_ineligible = self._id("lead-ineligible")
        await _insert_lead(
            conn, lead_ineligible, org_id=self.org_id,
            address="6 Ineligible Way", kanban_stage="Offer Submitted",
            assigned_representative_id=self.op_no_prospect,
        )

        lead_training = self._id("lead-training")
        await _insert_lead(
            conn, lead_training, org_id=self.org_id,
            address="7 Training Way", kanban_stage="Offer Submitted",
            assigned_representative_id=self.op_training,
        )

        lead_rep_conflict = self._id("lead-rep-conflict")
        await _insert_lead(
            conn, lead_rep_conflict, org_id=self.org_id,
            address="7b Rep Conflict Way", kanban_stage="Offer Submitted",
            assigned_representative_id=self.op_id,
        )
        await conn.execute(
            """
            INSERT INTO lead_opportunity_responsibility_history (
                id, organization_id, lead_id, previous_operator_id,
                new_operator_id, change_source, created_at
            ) VALUES ($1,$2,$3,$4,$5,'manager_reassignment',$6)
            """,
            self._id("opp-hist-rep"), self.org_id, lead_rep_conflict,
            self.op_id, self.op_b, NOW,
        )

        buyer_rel_conflict = self._id("buyer-rel-conflict")
        await _insert_buyer(
            conn, buyer_rel_conflict, org_id=self.org_id,
            full_name="Rel Conflict", relationship_status="Active",
        )
        for suffix, candidate in (
            ("a", self.op_b), ("z1", self.op_id), ("z2", self.op_id)
        ):
            await conn.execute(
                """
                INSERT INTO relationship_ownership_history (
                    id, organization_id, entity_type, entity_id,
                    new_owner_operator_id, changed_by_operator_id, action,
                    created_at
                ) VALUES ($1,$2,'buyer',$3,$4,$5,'assigned',$6)
                """,
                self._id(f"rel-hist-{suffix}"), self.org_id,
                buyer_rel_conflict, candidate, self.op_id, NOW,
            )

        buyer_rel_org = self._id("buyer-rel-org")
        await _insert_buyer(
            conn, buyer_rel_org, org_id=self.org_id,
            full_name="Rel Org Mismatch", relationship_status="Active",
        )
        await conn.execute(
            """
            INSERT INTO relationship_ownership_history (
                id, organization_id, entity_type, entity_id,
                new_owner_operator_id, changed_by_operator_id, action,
                created_at
            ) VALUES ($1,$2,'buyer',$3,$4,$5,'assigned',$6)
            """,
            self._id("rel-hist-orgmismatch"), self.org2_id,
            buyer_rel_org, self.op_id, self.op_id, NOW,
        )

        buyer_rel_release = self._id("buyer-rel-release")
        await _insert_buyer(
            conn, buyer_rel_release, org_id=self.org_id,
            full_name="Rel Release", relationship_status="Active",
            assigned_representative_id=self.op_id,
        )
        await conn.execute(
            """
            INSERT INTO relationship_ownership_history (
                id, organization_id, entity_type, entity_id,
                previous_owner_operator_id, new_owner_operator_id,
                changed_by_operator_id, action, created_at
            ) VALUES ($1,$2,'buyer',$3,$4,NULL,$5,'removed',$6)
            """,
            self._id("rel-hist-release"), self.org_id, buyer_rel_release,
            self.op_id, self.op_id, NOW,
        )

        event_source_buyer = self._id("buyer-event-source")
        await _insert_buyer(
            conn, event_source_buyer, org_id=self.org_id,
            full_name="Event Source Buyer",
        )
        event_ts = self._id("event-ts-conflict")
        await _insert_event(
            conn, event_ts, org_id=self.org_id, buyer_id=event_source_buyer
        )
        for suffix, candidate in (("a", self.op_id), ("b", self.op_b)):
            await conn.execute(
                """
                INSERT INTO event_assignment_history (
                    id, event_id, previous_assignee_operator_id,
                    new_assignee_operator_id, assigned_by_operator_id, assigned_at
                ) VALUES ($1,$2,NULL,$3,$3,$4)
                """,
                self._id(f"evhist-c-{suffix}"), event_ts, candidate, NOW,
            )
        event_current = self._id("event-current-conflict")
        await _insert_event(
            conn, event_current, org_id=self.org_id,
            buyer_id=event_source_buyer,
            assigned_operator_id=self.op_id,
        )
        await conn.execute(
            """
            INSERT INTO event_assignment_history (
                id, event_id, previous_assignee_operator_id,
                new_assignee_operator_id, assigned_by_operator_id, assigned_at
            ) VALUES ($1,$2,$3,NULL,$3,$4)
            """,
            self._id("evhist-release"), event_current, self.op_id, NOW,
        )

    async def setup_obligations(self) -> None:
        conn = self.conn
        await self.setup_base()
        buyer_texted = self._id("buyer-texted")
        await _insert_buyer(
            conn, buyer_texted, org_id=self.org_id, full_name="Texted Back",
            list_id="buyer-texted-back-list", no_answer_count=2,
        )
        buyer_callback = self._id("buyer-callback")
        await _insert_buyer(
            conn, buyer_callback, org_id=self.org_id, full_name="Callback List",
            list_id="buyer-callbacks-list", no_answer_count=1,
        )

        async def buyer_and_obligation(
            name: str,
            *,
            assigned_operator_id: str | None = None,
            created_by_operator_id: str | None = None,
            scheduled_by_operator_id: str | None = None,
            contact_owner: str | None = None,
            attempt_count: int = 0,
        ) -> tuple[str, str]:
            buyer_id = self._id(f"buyer-{name}")
            await _insert_buyer(
                conn, buyer_id, org_id=self.org_id, full_name=name,
                assigned_representative_id=contact_owner,
            )
            obligation_id = self._id(f"ob-{name}")
            await conn.execute(
                """
                INSERT INTO communication_obligations (
                    id, organization_id, kind, channel, state, phone_key,
                    context_key, contact_type, contact_id, origin,
                    first_required_attention_at, source_count, attempt_count,
                    last_attempt_at, scheduled_for, created_by_operator_id,
                    scheduled_by_operator_id, assigned_operator_id,
                    created_at, updated_at
                ) VALUES ($1,$2,'callback','call','needs_callback',$3,'',
                          'buyer',$4,'employee_created',$5,1,$6,$5,$5,$7,
                          $8,$9,$5,$5)
                """,
                obligation_id, self.org_id, f"phone-{obligation_id}",
                buyer_id, NOW, attempt_count, created_by_operator_id,
                scheduled_by_operator_id, assigned_operator_id,
            )
            return buyer_id, obligation_id

        await buyer_and_obligation(
            "created-only", created_by_operator_id=self.op_id,
            scheduled_by_operator_id=self.op_id, attempt_count=2,
        )
        await buyer_and_obligation(
            "inactive-assigned", assigned_operator_id=self.op_inactive,
            created_by_operator_id=self.op_id,
        )
        await buyer_and_obligation(
            "cross-assigned", assigned_operator_id=self.op2,
            created_by_operator_id=self.op_id,
        )
        await buyer_and_obligation("contact-owner", contact_owner=self.op_id)
        await buyer_and_obligation(
            "valid-assigned", assigned_operator_id=self.op_id
        )

        async def buyer_conversation_commitment(
            name: str,
            *,
            contact_owner: str | None = None,
            assigned_operator_id: str | None = None,
            created_by_operator_id: str | None = None,
        ) -> str:
            buyer_id = self._id(f"buyer-commit-{name}")
            await _insert_buyer(
                conn, buyer_id, org_id=self.org_id, full_name=f"Commit {name}",
                assigned_representative_id=contact_owner,
            )
            conversation_id = self._id(f"conv-{name}")
            await conn.execute(
                """
                INSERT INTO sms_conversations (
                    id, organization_id, entity_kind, entity_id, contact_phone,
                    status, last_message_at, created_at
                ) VALUES ($1,$2,'buyer',$3,$4,'open',$5,$5)
                """,
                conversation_id, self.org_id, buyer_id,
                f"+1615555{abs(hash(conversation_id)) % 10000:04d}", NOW,
            )
            commitment_id = self._id(f"commit-{name}")
            await conn.execute(
                """
                INSERT INTO sms_conversation_commitments (
                    id, organization_id, conversation_id, commitment_type,
                    scheduled_for, status, created_by_operator_id,
                    assigned_operator_id, created_at, updated_at
                ) VALUES ($1,$2,$3,'follow_up',$4,'pending',$5,$6,$4,$4)
                """,
                commitment_id, self.org_id, conversation_id, NOW,
                created_by_operator_id, assigned_operator_id,
            )
            return commitment_id

        await buyer_conversation_commitment(
            "creator-only", created_by_operator_id=self.op_id
        )
        await buyer_conversation_commitment(
            "invalid-assigned", assigned_operator_id=self.op2
        )
        await buyer_conversation_commitment(
            "contact-owner", contact_owner=self.op_id
        )

        lead_commit = self._id("lead-sms-commit")
        await _insert_lead(
            conn, lead_commit, org_id=self.org_id, address="8 SMS Way",
            kanban_stage="Prospect", list_id="prospect-no-answer-list",
        )
        lead_conv = self._id("conv-lead")
        await conn.execute(
            """
            INSERT INTO sms_conversations (
                id, organization_id, entity_kind, entity_id, contact_phone,
                status, last_message_at, created_at
            ) VALUES ($1,$2,'prospect',$3,$4,'open',$5,$5)
            """,
            lead_conv, self.org_id, lead_commit,
            f"+1615556{abs(hash(lead_conv)) % 10000:04d}", NOW,
        )
        await conn.execute(
            """
            INSERT INTO sms_conversation_commitments (
                id, organization_id, conversation_id, commitment_type,
                scheduled_for, status, created_at, updated_at
            ) VALUES ($1,$2,$3,'follow_up',$4,'pending',$4,$4)
            """,
            self._id("commit-lead"), self.org_id, lead_conv, NOW,
        )

    async def setup_organization(self) -> None:
        conn = self.conn
        await self.setup_base()
        buyer_org1 = self._id("buyer-org1")
        await _insert_buyer(conn, buyer_org1, org_id=self.org_id, full_name="Org1 Buyer")
        lead_org1 = self._id("lead-org1")
        await _insert_lead(
            conn, lead_org1, org_id=self.org_id, address="9 Org1 Way"
        )
        lead_org2 = self._id("lead-org2")
        await _insert_lead(
            conn, lead_org2, org_id=self.org2_id, address="10 Org2 Way"
        )
        buyer_unapproved = self._id("buyer-unapproved")
        await _insert_buyer(
            conn, buyer_unapproved, org_id=self.unapproved_org_id,
            full_name="Unapproved Buyer",
        )
        buyer_training = self._id("buyer-training")
        await _insert_buyer(
            conn, buyer_training, org_id=self.training_org_id,
            full_name="Training Buyer",
        )
        agent_null_org = self._id("agent-null-org")
        await _insert_agent(
            conn, agent_null_org, org_id=None, full_name="Null Org Agent"
        )

        async def insert_list(name: str, org_id: str | None) -> str:
            list_id = self._id(name)
            await conn.execute(
                "INSERT INTO campaign_lists (id, name, created_at, organization_id, list_type) "
                "VALUES ($1,$2,$3,$4,'BUYER')",
                list_id, name, NOW, org_id,
            )
            return list_id

        list_org1 = await insert_list("list-org1", self.org_id)
        list_org2 = await insert_list("list-org2", self.org2_id)
        list_unapproved = await insert_list("list-unapproved", self.unapproved_org_id)

        async def insert_membership(
            name: str, *, list_id: str, entity_id: str,
            added_by: str | None = None,
        ) -> str:
            membership_id = self._id(name)
            await conn.execute(
                """
                INSERT INTO campaign_memberships (
                    id, organization_id, entity_type, entity_id,
                    campaign_list_id, added_at, added_by_operator_id
                ) VALUES ($1,NULL,'buyer',$2,$3,$4,$5)
                """,
                membership_id, entity_id, list_id, NOW, added_by,
            )
            return membership_id

        await insert_membership(
            "mem-unapproved", list_id=list_unapproved,
            entity_id=buyer_unapproved, added_by=self.op_id,
        )
        await insert_membership(
            "mem-op-conflict", list_id=list_org1, entity_id=buyer_org1,
            added_by=self.op2,
        )

        await _insert_event(
            conn, self._id("event-op-conflict"), org_id=None,
            buyer_id=buyer_org1, assigned_operator_id=self.op2,
        )
        await _insert_event(
            conn, self._id("event-null-link"), org_id=None,
            agent_id=agent_null_org,
        )
        await _insert_event(
            conn, self._id("event-unapproved"), org_id=None,
            buyer_id=buyer_unapproved,
        )
        await _insert_event(
            conn, self._id("event-training"), org_id=None,
            buyer_id=buyer_training,
        )

        allocation_parent = self._id("alloc-parent-conflict")
        buyer_alloc_parent = self._id("buyer-alloc-parent")
        await _insert_buyer(
            conn, buyer_alloc_parent, org_id=self.org_id, full_name="Alloc Parent"
        )
        await conn.execute(
            """
            INSERT INTO work_allocations (
                id, organization_id, entity_type, entity_id, campaign_list_id,
                allocated_to_operator_id, allocated_at
            ) VALUES ($1,NULL,'buyer',$2,$3,$4,$5)
            """,
            allocation_parent, buyer_alloc_parent, list_org2, self.op_id, NOW,
        )
        allocation_operator = self._id("alloc-op-conflict")
        buyer_alloc_op = self._id("buyer-alloc-op")
        await _insert_buyer(
            conn, buyer_alloc_op, org_id=self.org_id, full_name="Alloc Op"
        )
        await conn.execute(
            """
            INSERT INTO work_allocations (
                id, organization_id, entity_type, entity_id,
                allocated_to_operator_id, allocated_at
            ) VALUES ($1,NULL,'buyer',$2,$3,$4)
            """,
            allocation_operator, buyer_alloc_op, self.op2, NOW,
        )
        allocation_valid = self._id("alloc-valid")
        buyer_alloc_valid = self._id("buyer-alloc-valid")
        await _insert_buyer(
            conn, buyer_alloc_valid, org_id=self.org_id, full_name="Alloc Valid"
        )
        await conn.execute(
            """
            INSERT INTO work_allocations (
                id, organization_id, entity_type, entity_id,
                allocated_to_operator_id, allocated_at
            ) VALUES ($1,NULL,'buyer',$2,$3,$4)
            """,
            allocation_valid, buyer_alloc_valid, self.op_id, NOW,
        )

        sms_null = self._id("sms-prospect-null")
        await conn.execute(
            """
            INSERT INTO sms_conversations (
                id, organization_id, entity_kind, entity_id, contact_phone,
                status, last_message_at, created_at
            ) VALUES ($1,NULL,'prospect',$2,$3,'open',$4,$4)
            """,
            sms_null, lead_org1,
            f"+1615557{abs(hash(sms_null)) % 10000:04d}", NOW,
        )
        sms_cross = self._id("sms-prospect-cross")
        await conn.execute(
            """
            INSERT INTO sms_conversations (
                id, organization_id, entity_kind, entity_id, contact_phone,
                status, last_message_at, created_at
            ) VALUES ($1,$2,'prospect',$3,$4,'open',$5,$5)
            """,
            sms_cross, self.org_id, lead_org2,
            f"+1615558{abs(hash(sms_cross)) % 10000:04d}", NOW,
        )

        public_buyer = self._id("buyer-public-legit")
        await _insert_buyer(
            conn, public_buyer, org_id=None, full_name="Public Legit",
            source="public_form", acquisition_method="website_registration",
        )
        await conn.execute(
            """
            INSERT INTO contact_acquisition_events (
                id, organization_id, entity_type, entity_id,
                acquisition_method, acquisition_source, created_at
            ) VALUES ($1,NULL,'buyer',$2,'website_registration','public_form',$3)
            """,
            self._id("acq-legit"), public_buyer, NOW,
        )
        public_buyer_origin = self._id("buyer-public-origin")
        await _insert_buyer(
            conn, public_buyer_origin, org_id=None,
            full_name="Public With Origin", source="public_form",
            acquisition_method="website_registration",
            origin_lead_id=lead_org1,
        )
        await conn.execute(
            """
            INSERT INTO contact_acquisition_events (
                id, organization_id, entity_type, entity_id,
                acquisition_method, acquisition_source, created_at
            ) VALUES ($1,NULL,'buyer',$2,'website_registration','public_form',$3)
            """,
            self._id("acq-origin"), public_buyer_origin, NOW,
        )

    async def cleanup(self) -> None:
        conn = self.conn
        orgs = [
            self.org_id,
            self.org2_id,
            self.unapproved_org_id,
            self.training_org_id,
        ]
        pattern = f"%{self.tag}%"
        for table in (
            "sms_conversation_commitments",
            "communication_obligations",
            "sms_conversations",
            "deal_responsibility_history",
            "deal_responsibilities",
            "deal_handoffs",
            "deal_tasks",
            "deals",
            "lead_opportunity_responsibility_history",
            "opportunity_handoffs",
            "relationship_ownership_history",
            "relationship_status_history",
            "contact_acquisition_events",
            "work_allocations",
            "call_logs",
            "campaign_memberships",
        ):
            await conn.execute(
                f'DELETE FROM "{table}" WHERE organization_id = ANY($1::TEXT[]) '
                "OR id LIKE $2",
                orgs,
                pattern,
            )
        await conn.execute(
            "DELETE FROM event_assignment_history WHERE event_id IN ("
            "SELECT id FROM events WHERE organization_id = ANY($1::TEXT[]) "
            "OR id LIKE $2) OR id LIKE $2",
            orgs,
            pattern,
        )
        await conn.execute(
            "DELETE FROM events WHERE organization_id = ANY($1::TEXT[]) "
            "OR id LIKE $2",
            orgs,
            pattern,
        )
        for table in ("buyers", "leads", "agents", "campaign_lists"):
            await conn.execute(
                f'DELETE FROM "{table}" WHERE organization_id = ANY($1::TEXT[]) '
                "OR id LIKE $2",
                orgs,
                pattern,
            )
        await conn.execute(
            "DELETE FROM operators WHERE organization_id = ANY($1::TEXT[]) "
            "OR id LIKE $2 OR username LIKE $2",
            orgs,
            pattern,
        )
        await conn.execute(
            "DELETE FROM organizations WHERE id = ANY($1::TEXT[]) OR id LIKE $2",
            orgs,
            pattern,
        )


def _index_manifest(manifest: dict):
    proposals = {
        (p["record_type"], p["record_id"], p["field"]): p
        for p in manifest["proposals"]
    }
    ambiguities: dict[tuple[str, str], list[dict]] = {}
    for item in manifest["ambiguities"]:
        ambiguities.setdefault((item["record_type"], item["record_id"]), []).append(item)
    return proposals, ambiguities


def test_ownership_reconciliation_uses_authoritative_evidence_only():
    async def run():
        conn = await _connect()
        tag = uuid.uuid4().hex[:8]
        fixture = _CorrectionFixture(conn, tag)
        try:
            await fixture.setup_ownership()
            before = await compute_database_fingerprint(conn)
            manifest = await build_reconciliation_manifest(
                conn, mode="audit", target_metadata=TARGET
            )
            after = await compute_database_fingerprint(conn)
            assert after["combined_sha256"] == before["combined_sha256"]
            assert manifest["manifest_checksum"] == _checksum(manifest)
            proposals, ambiguities = _index_manifest(manifest)

            def assert_no_proposal(record_type: str, record_id: str) -> None:
                assert not any(
                    p["record_type"] == record_type and p["record_id"] == record_id
                    for p in proposals.values()
                ), f"unexpected proposal for {record_type}:{record_id}"

            def issues(record_type: str, record_id: str) -> set[str]:
                rows = ambiguities.get((record_type, record_id), [])
                return {a["issue_code"] for a in rows}

            def reasons(record_type: str, record_id: str) -> set[str]:
                rows = ambiguities.get((record_type, record_id), [])
                return {r for a in rows for r in a["reasons"]}

            # Backward history resurrection past latest returned/removed entries.
            assert_no_proposal("deal", fixture.ids["deal-release"])
            assert "missing_dispositions_responsibility" in issues(
                "deal", fixture.ids["deal-release"]
            )
            assert any(
                "release_or_empty" in reason
                for reason in reasons("deal", fixture.ids["deal-release"])
            )
            assert_no_proposal("deal", fixture.ids["deal-conflict"])
            assert any(
                "same_timestamp" in reason
                for reason in reasons("deal", fixture.ids["deal-conflict"])
            )
            assert_no_proposal("deal", fixture.ids["deal-nocap"])
            assert any(
                "dispositions_capability" in reason
                for reason in reasons("deal", fixture.ids["deal-nocap"])
            )

            # Pending handoff blocks deterministic assigned-representative proposal.
            assert_no_proposal("lead_opportunity", fixture.ids["lead-pending"])
            assert "acquisition_responsibility_pending_handoff" in issues(
                "lead_opportunity", fixture.ids["lead-pending"]
            )

            # Same-timestamp and cross-organization opportunity ledger conflicts.
            assert_no_proposal("lead_opportunity", fixture.ids["lead-opp-conflict"])
            assert any(
                "same_timestamp" in reason
                for reason in reasons("lead_opportunity", fixture.ids["lead-opp-conflict"])
            )
            assert_no_proposal("lead_opportunity", fixture.ids["lead-opp-org"])
            assert any(
                "ledger_organization" in reason
                for reason in reasons("lead_opportunity", fixture.ids["lead-opp-org"])
            )

            # Agent-linked explicit opportunity ownership is validated, not substituted.
            assert_no_proposal("lead_opportunity", fixture.ids["lead-agent-invalid"])
            assert "acquisition_responsibility_conflict" in issues(
                "lead_opportunity", fixture.ids["lead-agent-invalid"]
            )
            explicit_amb = [
                a for a in ambiguities[("lead_opportunity", fixture.ids["lead-agent-invalid"])]
                if a["issue_code"] == "acquisition_responsibility_conflict"
            ]
            assert any(
                a["evidence"].get("agent_relationship_owner_not_substituted") is True
                for a in explicit_amb
            )

            # Domain eligibility for assigned representative and training restriction.
            assert_no_proposal("lead_opportunity", fixture.ids["lead-ineligible"])
            assert any(
                "prospect_dialer_access" in reason
                for reason in reasons("lead_opportunity", fixture.ids["lead-ineligible"])
            )
            assert_no_proposal("lead_opportunity", fixture.ids["lead-training"])
            assert any(
                "training_restricted" in reason
                for reason in reasons("lead_opportunity", fixture.ids["lead-training"])
            )
            assert_no_proposal("lead_opportunity", fixture.ids["lead-rep-conflict"])
            assert any(
                "assigned_representative_contradicts_latest" in reason
                for reason in reasons(
                    "lead_opportunity", fixture.ids["lead-rep-conflict"]
                )
            )

            # Relationship 3-row same-timestamp conflict, ledger org mismatch,
            # and current owner contradicting latest release.
            assert_no_proposal("buyer", fixture.ids["buyer-rel-conflict"])
            assert any(
                "same_timestamp" in reason
                for reason in reasons("buyer", fixture.ids["buyer-rel-conflict"])
            )
            assert_no_proposal("buyer", fixture.ids["buyer-rel-org"])
            assert any(
                "ledger_organization" in reason
                for reason in reasons("buyer", fixture.ids["buyer-rel-org"])
            )
            assert_no_proposal("buyer", fixture.ids["buyer-rel-release"])
            assert "conflicting_ownership_attribution" in issues(
                "buyer", fixture.ids["buyer-rel-release"]
            )
            assert any(
                "release_ledger" in reason
                for reason in reasons("buyer", fixture.ids["buyer-rel-release"])
            )

            # Calendar assignment same-timestamp conflict and current-vs-ledger conflict.
            assert_no_proposal("event", fixture.ids["event-ts-conflict"])
            assert any(
                "same_timestamp" in reason
                for reason in reasons("event", fixture.ids["event-ts-conflict"])
            )
            assert_no_proposal("event", fixture.ids["event-current-conflict"])
            assert "conflicting_event_assignee" in issues(
                "event", fixture.ids["event-current-conflict"]
            )
        finally:
            await fixture.cleanup()
            await conn.close()

    _run(run())


def test_obligation_responsibility_and_inventory_priority_corrections():
    async def run():
        conn = await _connect()
        tag = uuid.uuid4().hex[:8]
        fixture = _CorrectionFixture(conn, tag)
        try:
            baseline = await build_reconciliation_manifest(
                conn, mode="audit", target_metadata=TARGET
            )
            await fixture.setup_obligations()
            before = await compute_database_fingerprint(conn)
            manifest = await build_reconciliation_manifest(
                conn, mode="audit", target_metadata=TARGET
            )
            after = await compute_database_fingerprint(conn)
            assert after["combined_sha256"] == before["combined_sha256"]
            assert manifest["manifest_checksum"] == _checksum(manifest)
            proposals, ambiguities = _index_manifest(manifest)

            # Callback/texted-back work states take precedence over No Answer.
            excluded = set(
                manifest["cold_inventory"]["excluded_obligation_contact_ids"]
            )
            assert fixture.ids["buyer-texted"] in excluded
            assert fixture.ids["buyer-callback"] in excluded
            assert fixture.ids["lead-sms-commit"] in excluded
            delta_discrepancies = {
                code: manifest["counts"]["by_discrepancy"].get(code, 0)
                - baseline["counts"]["by_discrepancy"].get(code, 0)
                for code in (
                    "D_PRESERVE_LEGACY_OBLIGATION_LIST",
                    "B_PRESERVE_NO_ANSWER",
                    "D_PRESERVE_OUTSTANDING_OBLIGATION",
                )
            }
            assert delta_discrepancies["D_PRESERVE_LEGACY_OBLIGATION_LIST"] == 2
            assert delta_discrepancies["B_PRESERVE_NO_ANSWER"] == 0
            assert delta_discrepancies["D_PRESERVE_OUTSTANDING_OBLIGATION"] >= 10

            # Cold inventory counts are explicitly labeled classification counts.
            cold = manifest["cold_inventory"]
            assert cold["dial_eligible_inventory"] is False
            assert cold["measurement"] == (
                "preservation_classification_counts_not_dial_eligible"
            )
            assert "classification_counts" in cold
            assert "eligible_counts" not in cold

            def ambiguity_issues(record_type: str, record_id: str) -> set[str]:
                return {
                    a["issue_code"]
                    for a in ambiguities.get((record_type, record_id), [])
                }

            def ambiguity_reasons(record_type: str, record_id: str) -> set[str]:
                return {
                    r
                    for a in ambiguities.get((record_type, record_id), [])
                    for r in a["reasons"]
                }

            # Creating/recording actors are not responsible.
            created_only = fixture.ids["ob-created-only"]
            assert (
                "outstanding_obligation_missing_responsibility"
                in ambiguity_issues("communication_obligation", created_only)
            )
            created_reasons = ambiguity_reasons(
                "communication_obligation", created_only
            )
            assert "recording_or_creating_actors_are_not_responsible" in created_reasons
            created_amb = [
                a
                for a in ambiguities[("communication_obligation", created_only)]
                if a["issue_code"] == "outstanding_obligation_missing_responsibility"
            ][0]
            assert created_amb["evidence"]["attempt_count"] == 2
            assert created_amb["evidence"]["scheduled_for"] is not None
            assert created_amb["evidence"]["last_attempt_at"] is not None
            assert created_amb["evidence"]["deadline_or_state_preserved"] is True

            # Inactive and cross-org explicit assignments are not effective responsibility.
            for name in ("ob-inactive-assigned", "ob-cross-assigned"):
                assert (
                    "outstanding_obligation_missing_responsibility"
                    in ambiguity_issues("communication_obligation", fixture.ids[name])
                )
            # Canonical contact-owner fallback and valid explicit assignment pass.
            for name in ("ob-contact-owner", "ob-valid-assigned"):
                assert not any(
                    p["record_type"] == "communication_obligation"
                    and p["record_id"] == fixture.ids[name]
                    for p in proposals.values()
                )
                assert "communication_obligation" not in {
                    k[0] for k in ambiguities if k[1] == fixture.ids[name]
                }

            # SMS commitment effective responsibility (not creator-only).
            assert "outstanding_obligation_missing_responsibility" in ambiguity_issues(
                "sms_conversation_commitment", fixture.ids["commit-creator-only"]
            )
            assert "outstanding_obligation_missing_responsibility" in ambiguity_issues(
                "sms_conversation_commitment", fixture.ids["commit-invalid-assigned"]
            )
            assert not any(
                k == ("sms_conversation_commitment", fixture.ids["commit-contact-owner"])
                for k in ambiguities
            )
            assert not any(
                p["record_id"] == fixture.ids["commit-contact-owner"]
                for p in proposals.values()
            )
            assert not any(
                p["record_id"] in {fixture.ids["ob-created-only"], fixture.ids["buyer-created-only"]}
                for p in proposals.values()
            )
        finally:
            await fixture.cleanup()
            await conn.close()

    _run(run())


def test_organization_reconciliation_evidence_and_sms_prospect_vocabulary():
    async def run():
        conn = await _connect()
        tag = uuid.uuid4().hex[:8]
        fixture = _CorrectionFixture(conn, tag)
        try:
            baseline = await build_reconciliation_manifest(
                conn, mode="audit", target_metadata=TARGET
            )
            await fixture.setup_organization()
            before = await compute_database_fingerprint(conn)
            manifest = await build_reconciliation_manifest(
                conn, mode="audit", target_metadata=TARGET
            )
            after = await compute_database_fingerprint(conn)
            assert after["combined_sha256"] == before["combined_sha256"]
            assert manifest["manifest_checksum"] == _checksum(manifest)
            proposals, ambiguities = _index_manifest(manifest)

            def record_proposals(record_type: str, record_id: str) -> list[dict]:
                return [
                    p
                    for p in proposals.values()
                    if p["record_type"] == record_type and p["record_id"] == record_id
                ]

            def issues(record_type: str, record_id: str) -> set[str]:
                return {
                    a["issue_code"]
                    for a in ambiguities.get((record_type, record_id), [])
                }

            def reasons(record_type: str, record_id: str) -> set[str]:
                return {
                    r
                    for a in ambiguities.get((record_type, record_id), [])
                    for r in a["reasons"]
                }

            # Existing unapproved organization is not proposal-eligible.
            assert record_proposals(
                "campaign_membership", fixture.ids["mem-unapproved"]
            ) == []
            assert issues("campaign_membership", fixture.ids["mem-unapproved"])
            assert any(
                "not_approved" in reason
                for reason in reasons("campaign_membership", fixture.ids["mem-unapproved"])
            )

            # Explicit operator, parent, missing and unresolved references withhold proposals.
            for name in (
                "mem-op-conflict",
            ):
                assert record_proposals("campaign_membership", fixture.ids[name]) == []
                assert issues("campaign_membership", fixture.ids[name])
            for name in (
                "event-op-conflict",
                "event-null-link",
                "event-unapproved",
                "event-training",
            ):
                assert record_proposals("event", fixture.ids[name]) == []
                assert issues("event", fixture.ids[name])
            assert any(
                "operator_belongs_to_other_organization" in reason
                for reason in reasons("event", fixture.ids["event-op-conflict"])
            )
            assert any(
                "unresolved" in reason
                for reason in reasons("event", fixture.ids["event-null-link"])
            )
            for name in ("alloc-parent-conflict", "alloc-op-conflict"):
                assert record_proposals("work_allocations", fixture.ids[name]) == []
                assert issues("work_allocations", fixture.ids[name])
            valid_alloc = record_proposals(
                "work_allocations", fixture.ids["alloc-valid"]
            )
            assert len(valid_alloc) == 1
            assert valid_alloc[0]["proposed_value"] == fixture.org_id

            # SMS prospect -> lead vocabulary is normalized for both derivation and cross-org.
            sms_props = record_proposals(
                "sms_conversations", fixture.ids["sms-prospect-null"]
            )
            assert len(sms_props) == 1
            assert sms_props[0]["proposed_value"] == fixture.org_id
            assert "cross_organization_inconsistency" in issues(
                "sms_conversations", fixture.ids["sms-prospect-cross"]
            )

            # Legitimate public buyer provenance preserved; origin-lead variant is not.
            public_delta = (
                manifest["preserved"].get("G_PRESERVE_SHARED_PUBLIC_PROVENANCE", 0)
                - baseline["preserved"].get("G_PRESERVE_SHARED_PUBLIC_PROVENANCE", 0)
            )
            assert public_delta == 1
            assert issues(
                "contact_acquisition_events", fixture.ids["acq-origin"]
            )
            assert record_proposals(
                "contact_acquisition_events", fixture.ids["acq-origin"]
            ) == []
        finally:
            await fixture.cleanup()
            await conn.close()

    _run(run())


class _ProposalIntegrityFixture(_CorrectionFixture):
    async def setup_unapproved_proposals(self) -> None:
        conn = self.conn
        await self.setup_base()
        op_un = self._id("op-unapproved")
        await _insert_operator(
            conn, op_un, f"corr-un-{self.tag}", self.unapproved_org_id,
            can_manage_dispositions=1, can_coordinate_transactions=1,
        )

        # Relationship restoration in unapproved organization.
        buyer_un = self._id("buyer-unapproved-active")
        await _insert_buyer(
            conn, buyer_un, org_id=self.unapproved_org_id,
            full_name="Unapproved Active Buyer", relationship_status="Active",
        )
        await conn.execute(
            """
            INSERT INTO relationship_ownership_history (
                id, organization_id, entity_type, entity_id,
                new_owner_operator_id, changed_by_operator_id, action,
                created_at
            ) VALUES ($1,$2,'buyer',$3,$4,$4,'assigned',$5)
            """,
            self._id("rel-unapproved"), self.unapproved_org_id,
            buyer_un, op_un, NOW,
        )

        # Opportunity restoration in unapproved organization.
        lead_un = self._id("lead-unapproved-opp")
        await _insert_lead(
            conn, lead_un, org_id=self.unapproved_org_id,
            address="U1 Opp Way", kanban_stage="Offer Submitted",
            assigned_representative_id=op_un,
        )

        # Department restoration in unapproved organization.
        lead_deal_un = self._id("lead-unapproved-deal")
        await _insert_lead(
            conn, lead_deal_un, org_id=self.unapproved_org_id,
            address="U2 Deal Way", kanban_stage="Under Contract",
            opportunity_owner_operator_id=op_un,
        )
        deal_un = self._id("deal-unapproved")
        await conn.execute(
            """
            INSERT INTO deals (
                id, organization_id, lead_id, stage, created_by_operator_id,
                updated_by_operator_id, acquisition_purchase_price_cents,
                buyer_assignment_price_cents, assignment_buyer_id,
                created_at, updated_at
            ) VALUES ($1,$2,$3,'assignment_pending',$4,$4,5000000,7000000,NULL,$5,$5)
            """,
            deal_un, self.unapproved_org_id, lead_deal_un, op_un, NOW,
        )
        await conn.execute(
            """
            INSERT INTO deal_responsibility_history (
                id, organization_id, deal_id, lead_id, department, action,
                new_operator_id, assignment_source, created_at
            ) VALUES ($1,$2,$3,$4,'dispositions','assigned',$5,'manager',$6)
            """,
            self._id("deal-hist-unapproved"), self.unapproved_org_id,
            deal_un, lead_deal_un, op_un, NOW,
        )

        # Calendar assignment restoration in unapproved organization.
        buyer_ev_un = self._id("buyer-unapproved-event")
        await _insert_buyer(
            conn, buyer_ev_un, org_id=self.unapproved_org_id,
            full_name="Unapproved Event Buyer",
        )
        event_un = self._id("event-unapproved-proposal")
        await _insert_event(
            conn, event_un, org_id=self.unapproved_org_id,
            buyer_id=buyer_ev_un,
        )
        await conn.execute(
            """
            INSERT INTO event_assignment_history (
                id, event_id, previous_assignee_operator_id,
                new_assignee_operator_id, assigned_by_operator_id, assigned_at
            ) VALUES ($1,$2,NULL,$3,$3,$4)
            """,
            self._id("evhist-unapproved"), event_un, op_un, NOW,
        )

        # Approved positive controls must still produce proposals.
        buyer_pos = self._id("buyer-approved-positive")
        await _insert_buyer(
            conn, buyer_pos, org_id=self.org_id,
            full_name="Approved Positive Buyer", relationship_status="Active",
        )
        await conn.execute(
            """
            INSERT INTO relationship_ownership_history (
                id, organization_id, entity_type, entity_id,
                new_owner_operator_id, changed_by_operator_id, action,
                created_at
            ) VALUES ($1,$2,'buyer',$3,$4,$4,'assigned',$5)
            """,
            self._id("rel-approved"), self.org_id, buyer_pos, self.op_id, NOW,
        )
        lead_pos = self._id("lead-approved-opp")
        await _insert_lead(
            conn, lead_pos, org_id=self.org_id, address="P1 Opp Way",
            kanban_stage="Offer Submitted",
            assigned_representative_id=self.op_id,
        )
        lead_deal_pos = self._id("lead-approved-deal")
        await _insert_lead(
            conn, lead_deal_pos, org_id=self.org_id, address="P2 Deal Way",
            kanban_stage="Under Contract",
            opportunity_owner_operator_id=self.op_id,
        )
        deal_pos = self._id("deal-approved-positive")
        await conn.execute(
            """
            INSERT INTO deals (
                id, organization_id, lead_id, stage, created_by_operator_id,
                updated_by_operator_id, acquisition_purchase_price_cents,
                buyer_assignment_price_cents, assignment_buyer_id,
                created_at, updated_at
            ) VALUES ($1,$2,$3,'assignment_pending',$4,$4,5000000,7000000,NULL,$5,$5)
            """,
            deal_pos, self.org_id, lead_deal_pos, self.op_id, NOW,
        )
        await conn.execute(
            """
            INSERT INTO deal_responsibility_history (
                id, organization_id, deal_id, lead_id, department, action,
                new_operator_id, assignment_source, created_at
            ) VALUES ($1,$2,$3,$4,'dispositions','assigned',$5,'manager',$6)
            """,
            self._id("deal-hist-approved"), self.org_id,
            deal_pos, lead_deal_pos, self.op_disp, NOW,
        )
        buyer_event_pos = self._id("buyer-approved-event")
        await _insert_buyer(
            conn, buyer_event_pos, org_id=self.org_id,
            full_name="Approved Event Buyer",
        )
        event_pos = self._id("event-approved-positive")
        await _insert_event(
            conn, event_pos, org_id=self.org_id, buyer_id=buyer_event_pos
        )
        await conn.execute(
            """
            INSERT INTO event_assignment_history (
                id, event_id, previous_assignee_operator_id,
                new_assignee_operator_id, assigned_by_operator_id, assigned_at
            ) VALUES ($1,$2,NULL,$3,$3,$4)
            """,
            self._id("evhist-approved"), event_pos, self.op_id, NOW,
        )

    async def setup_cross_category_conflicts(self) -> None:
        conn = self.conn
        await self.setup_base()
        buyer_org1 = self._id("cc-buyer-org1")
        await _insert_buyer(
            conn, buyer_org1, org_id=self.org_id, full_name="CC Buyer Org1"
        )
        buyer_org2 = self._id("cc-buyer-org2")
        await _insert_buyer(
            conn, buyer_org2, org_id=self.org2_id, full_name="CC Buyer Org2"
        )
        lead_org1 = self._id("cc-lead-org1")
        await _insert_lead(
            conn, lead_org1, org_id=self.org_id, address="C1 Way"
        )
        lead_org2 = self._id("cc-lead-org2")
        await _insert_lead(
            conn, lead_org2, org_id=self.org2_id, address="C2 Way"
        )

        # Event with a category G cross-org conflict and a valid F restoration.
        event_conflict = self._id("cc-event-conflict")
        await _insert_event(
            conn, event_conflict, org_id=self.org_id, buyer_id=buyer_org2
        )
        await conn.execute(
            """
            INSERT INTO event_assignment_history (
                id, event_id, previous_assignee_operator_id,
                new_assignee_operator_id, assigned_by_operator_id, assigned_at
            ) VALUES ($1,$2,NULL,$3,$3,$4)
            """,
            self._id("cc-evhist-conflict"), event_conflict, self.op_id, NOW,
        )
        event_positive = self._id("cc-event-positive")
        await _insert_event(
            conn, event_positive, org_id=self.org_id, buyer_id=buyer_org1
        )
        await conn.execute(
            """
            INSERT INTO event_assignment_history (
                id, event_id, previous_assignee_operator_id,
                new_assignee_operator_id, assigned_by_operator_id, assigned_at
            ) VALUES ($1,$2,NULL,$3,$3,$4)
            """,
            self._id("cc-evhist-positive"), event_positive, self.op_id, NOW,
        )

        # Deal with a category G cross-org lead conflict and a valid E proposal.
        lead_deal_conflict = self._id("cc-lead-deal-conflict")
        await _insert_lead(
            conn, lead_deal_conflict, org_id=self.org2_id,
            address="C3 Deal Way", kanban_stage="Under Contract",
            opportunity_owner_operator_id=self.op2,
        )
        deal_conflict = self._id("cc-deal-conflict")
        await conn.execute(
            """
            INSERT INTO deals (
                id, organization_id, lead_id, stage, created_by_operator_id,
                updated_by_operator_id, acquisition_purchase_price_cents,
                buyer_assignment_price_cents, assignment_buyer_id,
                created_at, updated_at
            ) VALUES ($1,$2,$3,'assignment_pending',$4,$4,5000000,7000000,NULL,$5,$5)
            """,
            deal_conflict, self.org_id, lead_deal_conflict, self.op_id, NOW,
        )
        await conn.execute(
            """
            INSERT INTO deal_responsibility_history (
                id, organization_id, deal_id, lead_id, department, action,
                new_operator_id, assignment_source, created_at
            ) VALUES ($1,$2,$3,$4,'dispositions','assigned',$5,'manager',$6)
            """,
            self._id("cc-deal-hist-conflict"), self.org_id,
            deal_conflict, lead_deal_conflict, self.op_disp, NOW,
        )
        lead_deal_positive = self._id("cc-lead-deal-positive")
        await _insert_lead(
            conn, lead_deal_positive, org_id=self.org_id,
            address="C4 Deal Way", kanban_stage="Under Contract",
            opportunity_owner_operator_id=self.op_id,
        )
        deal_positive = self._id("cc-deal-positive")
        await conn.execute(
            """
            INSERT INTO deals (
                id, organization_id, lead_id, stage, created_by_operator_id,
                updated_by_operator_id, acquisition_purchase_price_cents,
                buyer_assignment_price_cents, assignment_buyer_id,
                created_at, updated_at
            ) VALUES ($1,$2,$3,'assignment_pending',$4,$4,5000000,7000000,NULL,$5,$5)
            """,
            deal_positive, self.org_id, lead_deal_positive, self.op_id, NOW,
        )
        await conn.execute(
            """
            INSERT INTO deal_responsibility_history (
                id, organization_id, deal_id, lead_id, department, action,
                new_operator_id, assignment_source, created_at
            ) VALUES ($1,$2,$3,$4,'dispositions','assigned',$5,'manager',$6)
            """,
            self._id("cc-deal-hist-positive"), self.org_id,
            deal_positive, lead_deal_positive, self.op_disp, NOW,
        )

        # Independent departmental decisions: dispositions conflict must not
        # suppress a separate transaction-coordination proposal.
        lead_dept = self._id("cc-lead-dept")
        await _insert_lead(
            conn, lead_dept, org_id=self.org_id, address="C5 Dept Way",
            kanban_stage="Under Contract",
            opportunity_owner_operator_id=self.op_id,
        )
        deal_dept = self._id("cc-deal-dept")
        await conn.execute(
            """
            INSERT INTO deals (
                id, organization_id, lead_id, stage, created_by_operator_id,
                updated_by_operator_id, acquisition_purchase_price_cents,
                buyer_assignment_price_cents, assignment_buyer_id,
                created_at, updated_at
            ) VALUES ($1,$2,$3,'assignment_pending',$4,$4,5000000,7000000,NULL,$5,$5)
            """,
            deal_dept, self.org_id, lead_dept, self.op_id, NOW,
        )
        for suffix, candidate in (("a", self.op_disp), ("b", self.op_disp2)):
            await conn.execute(
                """
                INSERT INTO deal_responsibility_history (
                    id, organization_id, deal_id, lead_id, department, action,
                    new_operator_id, assignment_source, created_at
                ) VALUES ($1,$2,$3,$4,'dispositions','assigned',$5,'manager',$6)
                """,
                self._id(f"cc-dept-dispositions-{suffix}"),
                self.org_id, deal_dept, lead_dept, candidate, NOW,
            )
        await conn.execute(
            """
            INSERT INTO deal_responsibility_history (
                id, organization_id, deal_id, lead_id, department, action,
                new_operator_id, assignment_source, created_at
            ) VALUES ($1,$2,$3,$4,'transaction_coordination','assigned',$5,'manager',$6)
            """,
            self._id("cc-dept-tc"), self.org_id,
            deal_dept, lead_dept, self.op_disp, NOW,
        )

    async def setup_existing_org_consistency(self) -> None:
        conn = self.conn
        await self.setup_base()
        buyer1 = self._id("eo-buyer-org1")
        await _insert_buyer(
            conn, buyer1, org_id=self.org_id, full_name="EO Buyer Org1"
        )
        buyer1b = self._id("eo-buyer-org1b")
        await _insert_buyer(
            conn, buyer1b, org_id=self.org_id, full_name="EO Buyer Org1B"
        )
        buyer1c = self._id("eo-buyer-org1c")
        await _insert_buyer(
            conn, buyer1c, org_id=self.org_id, full_name="EO Buyer Org1C"
        )
        buyer2 = self._id("eo-buyer-org2")
        await _insert_buyer(
            conn, buyer2, org_id=self.org2_id, full_name="EO Buyer Org2"
        )

        async def insert_list(name: str, org_id: str | None) -> str:
            list_id = self._id(name)
            await conn.execute(
                "INSERT INTO campaign_lists (id, name, created_at, organization_id, list_type) "
                "VALUES ($1,$2,$3,$4,'BUYER')",
                list_id, name, NOW, org_id,
            )
            return list_id

        list_org1 = await insert_list("eo-list-org1", self.org_id)
        list_org2 = await insert_list("eo-list-org2", self.org2_id)
        shared_list = await insert_list("eo-list-shared", None)

        async def insert_conversation(
            name: str, *, org_id: str, entity_id: str,
            assigned_operator_id: str | None = None,
            assigned_by_operator_id: str | None = None,
        ) -> str:
            conversation_id = self._id(name)
            await conn.execute(
                """
                INSERT INTO sms_conversations (
                    id, organization_id, entity_kind, entity_id, contact_phone,
                    status, assigned_operator_id, assigned_by_operator_id,
                    last_message_at, created_at
                ) VALUES ($1,$2,'buyer',$3,$4,'open',$5,$6,$7,$7)
                """,
                conversation_id, org_id, entity_id,
                f"+1615560{abs(hash(conversation_id)) % 10000:04d}",
                assigned_operator_id, assigned_by_operator_id, NOW,
            )
            return conversation_id

        conv_bad = await insert_conversation(
            "eo-conv-assigned-bad", org_id=self.org_id, entity_id=buyer1,
            assigned_operator_id=self.op2, assigned_by_operator_id=self.op_id,
        )
        await insert_conversation(
            "eo-conv-assigned-ok", org_id=self.org_id, entity_id=buyer1b,
            assigned_operator_id=self.op_id, assigned_by_operator_id=self.op_id,
        )
        conv_org2 = await insert_conversation(
            "eo-conv-org2", org_id=self.org2_id, entity_id=buyer2,
            assigned_operator_id=self.op2, assigned_by_operator_id=self.op2,
        )
        conv_org1 = await insert_conversation(
            "eo-conv-org1", org_id=self.org_id, entity_id=buyer1c,
            assigned_operator_id=self.op_id, assigned_by_operator_id=self.op_id,
        )

        async def insert_resolved_obligation(
            name: str, *, org_id: str, contact_id: str,
            assigned_operator_id: str | None = None,
            created_by_operator_id: str | None = None,
            legacy_source_list_id: str | None = None,
            conversation_id: str | None = None,
        ) -> str:
            obligation_id = self._id(name)
            await conn.execute(
                """
                INSERT INTO communication_obligations (
                    id, organization_id, kind, channel, state, phone_key,
                    contact_type, contact_id, origin, first_required_attention_at,
                    resolved_at, assigned_operator_id, created_by_operator_id,
                    legacy_source_list_id, conversation_id, created_at, updated_at
                ) VALUES ($1,$2,'callback','call','resolved',$3,'buyer',$4,
                          'employee_created',$5,$5,$6,$7,$8,$9,$5,$5)
                """,
                obligation_id, org_id, f"phone-{obligation_id}",
                contact_id, NOW, assigned_operator_id,
                created_by_operator_id, legacy_source_list_id, conversation_id,
            )
            return obligation_id

        await insert_resolved_obligation(
            "eo-ob-resp-bad", org_id=self.org_id, contact_id=buyer1,
            assigned_operator_id=self.op2,
        )
        await insert_resolved_obligation(
            "eo-ob-recording-actor", org_id=self.org_id, contact_id=buyer1,
            assigned_operator_id=self.op_id,
            created_by_operator_id=self.op2,
        )
        await insert_resolved_obligation(
            "eo-ob-parent-bad", org_id=self.org_id, contact_id=buyer1,
            assigned_operator_id=self.op_id,
            legacy_source_list_id=list_org2,
        )
        await insert_resolved_obligation(
            "eo-ob-parent-shared", org_id=self.org_id, contact_id=buyer1,
            assigned_operator_id=self.op_id,
            legacy_source_list_id=shared_list,
        )
        obligation_org2 = await insert_resolved_obligation(
            "eo-ob-org2", org_id=self.org2_id, contact_id=buyer2,
            assigned_operator_id=self.op2,
        )
        obligation_org1 = await insert_resolved_obligation(
            "eo-ob-org1", org_id=self.org_id, contact_id=buyer1,
            assigned_operator_id=self.op_id,
            conversation_id=conv_org1,
        )

        alloc_bad = self._id("eo-alloc-parent-bad")
        await conn.execute(
            """
            INSERT INTO work_allocations (
                id, organization_id, entity_type, entity_id, campaign_list_id,
                allocated_to_operator_id, allocated_at
            ) VALUES ($1,$2,'buyer',$3,$4,$5,$6)
            """,
            alloc_bad, self.org_id, buyer1, list_org2, self.op_id, NOW,
        )
        alloc_ok = self._id("eo-alloc-parent-ok")
        await conn.execute(
            """
            INSERT INTO work_allocations (
                id, organization_id, entity_type, entity_id, campaign_list_id,
                allocated_to_operator_id, allocated_at
            ) VALUES ($1,$2,'buyer',$3,$4,$5,$6)
            """,
            alloc_ok, self.org_id, buyer1b, list_org1, self.op_id, NOW,
        )

        public_buyer = self._id("eo-buyer-public")
        await _insert_buyer(
            conn, public_buyer, org_id=None, full_name="EO Public Buyer",
            source="public_form", acquisition_method="website_registration",
        )
        call_log_shared = self._id("eo-call-log-shared")
        await conn.execute(
            """
            INSERT INTO call_logs (
                id, organization_id, direction, created_at, buyer_id
            ) VALUES ($1,$2,'outbound',$3,$4)
            """,
            call_log_shared, self.org_id, NOW, public_buyer,
        )

        event_org2 = self._id("eo-event-org2")
        await _insert_event(
            conn, event_org2, org_id=self.org2_id, buyer_id=buyer2,
            status="Completed",
        )
        event_org1 = self._id("eo-event-org1")
        await _insert_event(
            conn, event_org1, org_id=self.org_id, buyer_id=buyer1,
            status="Completed",
        )

        async def insert_commitment(
            name: str, *, org_id: str, conversation_id: str,
            event_id: str | None = None,
            obligation_id: str | None = None,
            callback_obligation_id: str | None = None,
        ) -> str:
            commitment_id = self._id(name)
            await conn.execute(
                """
                INSERT INTO sms_conversation_commitments (
                    id, organization_id, conversation_id, obligation_id,
                    event_id, callback_obligation_id, commitment_type,
                    scheduled_for, status, created_at, updated_at
                ) VALUES ($1,$2,$3,$4,$5,$6,'follow_up',$7,'cancelled',$7,$7)
                """,
                commitment_id, org_id, conversation_id, obligation_id,
                event_id, callback_obligation_id, NOW,
            )
            return commitment_id

        await insert_commitment(
            "eo-commit-conv-bad", org_id=self.org_id,
            conversation_id=conv_org2,
        )
        await insert_commitment(
            "eo-commit-event-bad", org_id=self.org_id,
            conversation_id=conv_org1, event_id=event_org2,
        )
        await insert_commitment(
            "eo-commit-oblig-bad", org_id=self.org_id,
            conversation_id=conv_org1, obligation_id=obligation_org2,
        )
        await insert_commitment(
            "eo-commit-callback-bad", org_id=self.org_id,
            conversation_id=conv_org1, callback_obligation_id=obligation_org2,
        )
        await insert_commitment(
            "eo-commit-valid", org_id=self.org_id,
            conversation_id=conv_org1, event_id=event_org1,
            obligation_id=obligation_org1,
        )


def test_deterministic_proposals_require_approved_organization_eligibility():
    async def run():
        conn = await _connect()
        tag = uuid.uuid4().hex[:8]
        fixture = _ProposalIntegrityFixture(conn, tag)
        try:
            await fixture.setup_unapproved_proposals()
            before = await compute_database_fingerprint(conn)
            manifest = await build_reconciliation_manifest(
                conn, mode="audit", target_metadata=TARGET
            )
            after = await compute_database_fingerprint(conn)
            assert after["combined_sha256"] == before["combined_sha256"]
            assert manifest["manifest_checksum"] == _checksum(manifest)
            assert manifest["read_only"] is True
            proposals, ambiguities = _index_manifest(manifest)

            def record_proposals(record_type: str, record_id: str) -> list[dict]:
                return [
                    p for p in proposals.values()
                    if p["record_type"] == record_type and p["record_id"] == record_id
                ]

            def reasons(record_type: str, record_id: str) -> set[str]:
                return {
                    r for a in ambiguities.get((record_type, record_id), [])
                    for r in a["reasons"]
                }

            assert record_proposals(
                "buyer", fixture.ids["buyer-unapproved-active"]
            ) == []
            assert any(
                "organization_not_approved_for_restoration_proposal" in r
                for r in reasons("buyer", fixture.ids["buyer-unapproved-active"])
            )
            assert record_proposals(
                "lead_opportunity", fixture.ids["lead-unapproved-opp"]
            ) == []
            assert any(
                "organization_not_approved_for_restoration_proposal" in r
                for r in reasons("lead_opportunity", fixture.ids["lead-unapproved-opp"])
            )
            assert record_proposals(
                "deal", fixture.ids["deal-unapproved"]
            ) == []
            assert any(
                "organization_not_approved_for_restoration_proposal" in r
                for r in reasons("deal", fixture.ids["deal-unapproved"])
            )
            assert record_proposals(
                "event", fixture.ids["event-unapproved-proposal"]
            ) == []
            assert any(
                "organization_not_approved_for_restoration_proposal" in r
                for r in reasons("event", fixture.ids["event-unapproved-proposal"])
            )

            # Approved positive controls still emit deterministic proposals.
            buyer_pos = record_proposals("buyer", fixture.ids["buyer-approved-positive"])
            assert len(buyer_pos) == 1
            assert buyer_pos[0]["proposed_value"] == fixture.op_id
            lead_pos = record_proposals(
                "lead_opportunity", fixture.ids["lead-approved-opp"]
            )
            assert len(lead_pos) == 1
            assert lead_pos[0]["proposed_value"] == fixture.op_id
            deal_pos = record_proposals("deal", fixture.ids["deal-approved-positive"])
            assert any(
                p["field"] == "deal_responsibilities.dispositions.operator_id"
                and p["proposed_value"] == fixture.op_disp
                for p in deal_pos
            )
            event_pos = record_proposals(
                "event", fixture.ids["event-approved-positive"]
            )
            assert len(event_pos) == 1
            assert event_pos[0]["proposed_value"] == fixture.op_id
        finally:
            await fixture.cleanup()
            await conn.close()

    _run(run())


def test_cross_category_organization_conflicts_suppress_related_proposals():
    async def run():
        conn = await _connect()
        tag = uuid.uuid4().hex[:8]
        fixture = _ProposalIntegrityFixture(conn, tag)
        try:
            await fixture.setup_cross_category_conflicts()
            before = await compute_database_fingerprint(conn)
            manifest = await build_reconciliation_manifest(
                conn, mode="audit", target_metadata=TARGET
            )
            after = await compute_database_fingerprint(conn)
            assert after["combined_sha256"] == before["combined_sha256"]
            assert manifest["manifest_checksum"] == _checksum(manifest)
            proposals, ambiguities = _index_manifest(manifest)

            def record_proposals(record_type: str, record_id: str) -> list[dict]:
                return [
                    p for p in proposals.values()
                    if p["record_type"] == record_type and p["record_id"] == record_id
                ]

            def issues(record_type: str, record_id: str) -> set[str]:
                return {
                    a["issue_code"] for a in ambiguities.get((record_type, record_id), [])
                }

            assert record_proposals(
                "event", fixture.ids["cc-event-conflict"]
            ) == []
            assert "cross_organization_inconsistency" in issues(
                "event", fixture.ids["cc-event-conflict"]
            )
            assert record_proposals(
                "deal", fixture.ids["cc-deal-conflict"]
            ) == []
            assert "cross_organization_inconsistency" in issues(
                "deal", fixture.ids["cc-deal-conflict"]
            )

            # Approved positive controls remain eligible for restoration.
            event_pos = record_proposals(
                "event", fixture.ids["cc-event-positive"]
            )
            assert len(event_pos) == 1
            assert event_pos[0]["proposed_value"] == fixture.op_id
            deal_pos = record_proposals("deal", fixture.ids["cc-deal-positive"])
            assert any(
                p["field"] == "deal_responsibilities.dispositions.operator_id"
                and p["proposed_value"] == fixture.op_disp
                for p in deal_pos
            )

            # Independent departmental decision is not over-suppressed.
            dept_props = record_proposals("deal", fixture.ids["cc-deal-dept"])
            assert not any(
                p["field"] == "deal_responsibilities.dispositions.operator_id"
                for p in dept_props
            )
            assert any(
                p["field"] == "deal_responsibilities.transaction_coordination.operator_id"
                and p["proposed_value"] == fixture.op_disp
                for p in dept_props
            )
            assert "missing_dispositions_responsibility" in issues(
                "deal", fixture.ids["cc-deal-dept"]
            )

            # Record-type aliases: lead organization ambiguity suppresses
            # lead_opportunity restoration proposals for the same record id.
            assert _proposal_conflicts_with_ambiguity(
                {
                    "category": "E",
                    "record_type": "lead_opportunity",
                    "record_id": "same-lead",
                    "field": "opportunity_owner_operator_id",
                },
                {
                    "category": "G",
                    "record_type": "lead",
                    "record_id": "same-lead",
                    "issue_code": "ambiguous_null_organization",
                },
            )
            assert not _proposal_conflicts_with_ambiguity(
                {
                    "category": "E",
                    "record_type": "lead_opportunity",
                    "record_id": "lead-a",
                    "field": "opportunity_owner_operator_id",
                },
                {
                    "category": "G",
                    "record_type": "lead",
                    "record_id": "lead-b",
                    "issue_code": "ambiguous_null_organization",
                },
            )
        finally:
            await fixture.cleanup()
            await conn.close()

    _run(run())


def test_existing_org_operator_parent_and_sms_commitment_reference_consistency():
    async def run():
        conn = await _connect()
        tag = uuid.uuid4().hex[:8]
        fixture = _ProposalIntegrityFixture(conn, tag)
        try:
            await fixture.setup_existing_org_consistency()
            before = await compute_database_fingerprint(conn)
            manifest = await build_reconciliation_manifest(
                conn, mode="audit", target_metadata=TARGET
            )
            after = await compute_database_fingerprint(conn)
            assert after["combined_sha256"] == before["combined_sha256"]
            assert manifest["manifest_checksum"] == _checksum(manifest)
            proposals, ambiguities = _index_manifest(manifest)

            def rows(record_type: str, record_id: str) -> list[dict]:
                return ambiguities.get((record_type, record_id), [])

            def reasons(record_type: str, record_id: str) -> set[str]:
                return {r for a in rows(record_type, record_id) for r in a["reasons"]}

            # Existing-org effective responsibility operator mismatch.
            conv_bad = fixture.ids["eo-conv-assigned-bad"]
            assert "cross_organization_inconsistency" in {
                a["issue_code"] for a in rows("sms_conversations", conv_bad)
            }
            assert any(
                "effective_responsibility" in r
                and "operator_belongs_to_other_organization" in r
                for r in reasons("sms_conversations", conv_bad)
            )
            assert rows("sms_conversations", fixture.ids["eo-conv-assigned-ok"]) == []

            ob_resp_bad = fixture.ids["eo-ob-resp-bad"]
            assert "cross_organization_inconsistency" in {
                a["issue_code"] for a in rows("communication_obligations", ob_resp_bad)
            }
            assert any(
                "effective_responsibility" in r
                and "operator_belongs_to_other_organization" in r
                for r in reasons("communication_obligations", ob_resp_bad)
            )

            # Historical recording actor is distinguished from effective responsibility.
            ob_recording = fixture.ids["eo-ob-recording-actor"]
            recording_reasons = reasons("communication_obligations", ob_recording)
            assert any(
                "historical_recording_actor" in r
                and "created_by_operator_id" in r
                and "operator_belongs_to_other_organization" in r
                for r in recording_reasons
            )
            assert not any(
                "effective_responsibility:created_by_operator_id" in r
                for r in recording_reasons
            )
            recording_evidence = [
                a["evidence"]
                for a in rows("communication_obligations", ob_recording)
                if "operator_reference_roles" in a["evidence"]
            ]
            assert recording_evidence
            assert any(
                ev["operator_reference_roles"].get("created_by_operator_id")
                == "historical_recording_actor"
                and ev["operator_reference_roles"].get("assigned_operator_id")
                == "effective_responsibility"
                for ev in recording_evidence
            )

            # Existing-org parent consistency and legitimate shared parent list.
            ob_parent_bad = fixture.ids["eo-ob-parent-bad"]
            assert any(
                "legacy_source_list_belongs_to_other_organization" in r
                for r in reasons("communication_obligations", ob_parent_bad)
            )
            assert rows(
                "communication_obligations",
                fixture.ids["eo-ob-parent-shared"],
            ) == []
            alloc_bad = fixture.ids["eo-alloc-parent-bad"]
            assert any(
                "campaign_list_belongs_to_other_organization" in r
                for r in reasons("work_allocations", alloc_bad)
            )
            assert rows("work_allocations", fixture.ids["eo-alloc-parent-ok"]) == []
            assert rows("call_logs", fixture.ids["eo-call-log-shared"]) == []

            # SMS commitment conversation/event/obligation/callback-obligation
            # parent consistency is audited for existing organizations.
            for name in (
                "eo-commit-conv-bad",
                "eo-commit-event-bad",
                "eo-commit-oblig-bad",
                "eo-commit-callback-bad",
            ):
                assert rows(
                    "sms_conversation_commitments", fixture.ids[name]
                ), f"expected parent ambiguity for {name}"
                assert "cross_organization_inconsistency" in {
                    a["issue_code"]
                    for a in rows("sms_conversation_commitments", fixture.ids[name])
                }
            assert rows(
                "sms_conversation_commitments", fixture.ids["eo-commit-valid"]
            ) == []
        finally:
            await fixture.cleanup()
            await conn.close()

    _run(run())


class _AuditReadinessFixture:
    """Synthetic real-PostgreSQL fixture covering Phase 5F.1B.6 audit domains."""

    EXTENDED_FINGERPRINT_TABLES = (
        "report_subscriptions",
        "communication_suppressions",
        "communication_consents",
        "system_owner_designations",
        "global_suppression_grants",
        "governance_audit_log",
        "deal_receipts",
        "expense_items",
        "deal_events",
        "deal_handoff_events",
        "deal_task_events",
        "deal_collaborators",
        "deal_assignment_agreements",
        "deal_buyer_engagements",
        "deal_readiness_items",
        "deal_marketing_cycles",
        "event_reschedule_history",
        "communication_obligation_events",
        "sms_conversation_assignment_history",
    )

    def __init__(self, conn, tag: str):
        self.conn = conn
        self.tag = tag
        self.org_id = f"org-5f6-{tag}"
        self.org2_id = f"org-5f6b-{tag}"
        self.op_id = f"op-5f6-{tag}"
        self.op_org2_id = f"op-5f6b-{tag}"
        self.op_delegate_id = f"op-5f6c-{tag}"
        self.op_removed_id = f"op-5f6d-{tag}"
        self.op_suspended_id = f"op-5f6e-{tag}"
        self.op_revoked_id = f"op-5f6f-{tag}"
        self.missing_op_id = f"op-5f6-missing-{tag}"
        self.ids: dict[str, str] = {}
        self.audit_log_ids: list[str] = []
        self.secret_tokens: list[str] = [
            f"recipient-secret-{tag}@example.test",
            f"address-secret-{tag}@example.test",
            f"address-secret-global-{tag}@example.test",
            f"legacy-secret-{tag}@example.test",
            f"SecretVendor-{tag}",
            f"SecretExpenseName-{tag}",
            "1987654321",
            f"secret-governance-reason-{tag}",
            f"payload-secret-{tag}",
            f"orphan-secret-{tag}@example.test",
        ]

    def _id(self, name: str) -> str:
        value = f"{name}-{self.tag}"
        self.ids[name] = value
        return value

    async def setup(self) -> None:
        conn = self.conn
        await _insert_org(conn, self.org_id)
        await _insert_org(conn, self.org2_id)
        await conn.execute(
            "UPDATE organizations SET daily_briefing_emails = $1 WHERE id = $2",
            f"{self.secret_tokens[3]},second-{self.tag}@example.test",
            self.org2_id,
        )
        await _insert_operator(conn, self.op_id, f"recon-5f6-{self.tag}", self.org_id)
        await _insert_operator(
            conn, self.op_org2_id, f"recon-5f6b-{self.tag}", self.org2_id
        )
        await _insert_operator(
            conn, self.op_delegate_id, f"recon-5f6c-{self.tag}", self.org_id
        )
        for operator_id, suffix in (
            (self.op_removed_id, "d"),
            (self.op_suspended_id, "e"),
            (self.op_revoked_id, "f"),
        ):
            await _insert_operator(
                conn, operator_id, f"recon-5f6{suffix}-{self.tag}", self.org_id
            )

        buyer1 = self._id("buyer-org1")
        buyer2 = self._id("buyer-org2")
        await _insert_buyer(conn, buyer1, org_id=self.org_id, full_name="Audit Buyer")
        await _insert_buyer(conn, buyer2, org_id=self.org2_id, full_name="Other Buyer")
        lead1 = self._id("lead-org1")
        lead2 = self._id("lead-org2")
        await _insert_lead(
            conn, lead1, org_id=self.org_id, address="1 Audit Way",
            kanban_stage="Prospect",
        )
        await _insert_lead(
            conn, lead2, org_id=self.org2_id, address="2 Audit Way",
            kanban_stage="Prospect",
        )
        buyer1b = self._id("buyer-org1b")
        await _insert_buyer(
            conn, buyer1b, org_id=self.org_id, full_name="Secondary Audit Buyer"
        )
        lead1b = self._id("lead-org1b")
        await _insert_lead(
            conn, lead1b, org_id=self.org_id, address="1b Audit Way",
            kanban_stage="Prospect",
        )
        shared_buyer = self._id("buyer-shared")
        await _insert_buyer(
            conn, shared_buyer, org_id=None, full_name="Shared Audit Buyer",
            source="public_form", acquisition_method="website_registration",
        )

        async def insert_deal(name: str, org_id: str, lead_id: str, op_id: str) -> str:
            deal_id = self._id(name)
            await conn.execute(
                """
                INSERT INTO deals (
                    id, organization_id, lead_id, stage, created_by_operator_id,
                    updated_by_operator_id, acquisition_purchase_price_cents,
                    buyer_assignment_price_cents, assignment_buyer_id,
                    created_at, updated_at
                ) VALUES ($1,$2,$3,'assignment_pending',$4,$4,5000000,7000000,
                          NULL,$5,$5)
                """,
                deal_id, org_id, lead_id, op_id, NOW,
            )
            return deal_id

        deal1 = await insert_deal("deal-org1", self.org_id, lead1, self.op_id)
        deal2 = await insert_deal("deal-org2", self.org2_id, lead2, self.op_org2_id)
        engagement_valid = self._id("engagement-valid")
        engagement_buyer_mismatch = self._id("engagement-buyer-mismatch")
        engagement_lead_mismatch = self._id("engagement-lead-mismatch")
        engagement_other_org = self._id("engagement-org2")
        for engagement_id, org_id, deal_id, lead_id, buyer_id in (
            (engagement_valid, self.org_id, deal1, lead1, buyer1),
            (engagement_buyer_mismatch, self.org_id, deal1, lead1, buyer1b),
            (engagement_lead_mismatch, self.org_id, deal1, lead1b, buyer1),
            (engagement_other_org, self.org2_id, deal2, lead2, buyer2),
        ):
            await conn.execute(
                """
                INSERT INTO deal_buyer_engagements (
                    id, organization_id, deal_id, lead_id, buyer_id, status,
                    channel, notes, created_by_operator_id,
                    updated_by_operator_id, created_at, updated_at
                ) VALUES ($1,$2,$3,$4,$5,'selected','email','audit engagement',
                          $6,$6,$7,$7)
                """,
                engagement_id, org_id, deal_id, lead_id, buyer_id,
                self.op_id, NOW,
            )

        event1 = self._id("event-org1")
        await _insert_event(
            conn, event1, org_id=self.org_id, buyer_id=buyer1,
            assigned_operator_id=self.op_id,
        )
        obligation1 = self._id("obligation-org1")
        await _insert_communication_obligation(conn, obligation1, self.org_id, buyer1)
        conversation1 = self._id("conversation-org1")
        await conn.execute(
            """
            INSERT INTO sms_conversations (
                id, organization_id, entity_kind, entity_id, contact_phone,
                status, last_message_at, created_at
            ) VALUES ($1,$2,'buyer',$3,$4,'open',$5,$5)
            """,
            conversation1, self.org_id, buyer1,
            f"+1615570{abs(hash(conversation1)) % 10000:04d}", NOW,
        )

        handoff1 = self._id("handoff-org1")
        await conn.execute(
            """
            INSERT INTO deal_handoffs (
                id, organization_id, deal_id, lead_id, department, status,
                created_at, updated_at
            ) VALUES ($1,$2,$3,$4,'dispositions','pending',$5,$5)
            """,
            handoff1, self.org_id, deal1, lead1, NOW,
        )
        task1 = self._id("task-org1")
        task_other = self._id("task-org2")
        for task_id, org_id, deal_id, lead_id in (
            (task1, self.org_id, deal1, lead1),
            (task_other, self.org2_id, deal2, lead2),
        ):
            await conn.execute(
                """
                INSERT INTO deal_tasks (
                    id, organization_id, deal_id, lead_id, task_type, title,
                    created_at, updated_at
                ) VALUES ($1,$2,$3,$4,'other','Audit task',$5,$5)
                """,
                task_id, org_id, deal_id, lead_id, NOW,
            )

        # Report subscriptions + legacy organization daily briefing recipients.
        valid_subscription = self._id("report-valid")
        await conn.execute(
            """
            INSERT INTO report_subscriptions (
                id, organization_id, report_type, schedule, recipients_json,
                enabled, created_at, updated_at
            ) VALUES ($1,$2,'daily_briefing','daily',$3,1,$4,$4)
            """,
            valid_subscription, self.org_id,
            json.dumps([self.secret_tokens[0]]), NOW,
        )
        invalid_subscription = self._id("report-invalid")
        await conn.execute(
            """
            INSERT INTO report_subscriptions (
                id, organization_id, report_type, schedule, recipients_json,
                enabled, created_at, updated_at
            ) VALUES ($1,$2,'weekly_team_performance','monthly','not-json',1,$3,$3)
            """,
            invalid_subscription, self.org_id, NOW,
        )
        for index in (1, 2):
            await conn.execute(
                """
                INSERT INTO report_subscriptions (
                    id, organization_id, report_type, schedule,
                    recipients_json, enabled, created_at, updated_at
                ) VALUES ($1,NULL,'daily_briefing','daily','[]',0,$2,$2)
                """,
                self._id(f"report-global-{index}"), NOW,
            )

        # Communication suppressions, consents, governance provenance.
        suppression_active = self._id("suppression-active")
        await conn.execute(
            """
            INSERT INTO communication_suppressions (
                id, organization_id, channel, scope, address_key, reason,
                source, created_at
            ) VALUES ($1,$2,'email','all',$3,'recipient opt out',
                      'email_unsubscribe',$4)
            """,
            suppression_active, self.org_id, self.secret_tokens[1], NOW,
        )
        suppression_revoked = self._id("suppression-revoked")
        await conn.execute(
            """
            INSERT INTO communication_suppressions (
                id, organization_id, channel, scope, address_key, reason,
                source, created_at, revoked_at, revoked_by,
                revoked_by_operator_id, revocation_reason
            ) VALUES ($1,$2,'email','all',$3,'manual dnc','admin_manual',$4,
                      $4,'Legacy Actor',$5,'audit test revoke')
            """,
            suppression_revoked, self.org_id, self.secret_tokens[1], NOW,
            self.op_org2_id,
        )
        legacy_revoked = self._id("suppression-legacy-revoked")
        await conn.execute(
            """
            INSERT INTO communication_suppressions (
                id, organization_id, channel, scope, address_key, reason,
                source, created_at, revoked_at, revoked_by
            ) VALUES ($1,$2,'email','all',$3,'unsubscribe',
                      'email_unsubscribe',$4,$4,'Legacy Actor')
            """,
            legacy_revoked, self.org_id, self.secret_tokens[1], NOW,
        )
        global_suppression = self._id("suppression-global-missing-source")
        await conn.execute(
            """
            INSERT INTO communication_suppressions (
                id, organization_id, channel, scope, address_key, reason,
                source, source_entity_type, source_entity_id, created_at
            ) VALUES ($1,NULL,'email','all',$2,'old opt out',
                      'legacy_backfill','buyer',$3,$4)
            """,
            global_suppression, self.secret_tokens[2],
            self._id("buyer-missing-source"), NOW,
        )
        suppression_orphan_org = self._id("suppression-orphan-org")
        await conn.execute(
            """
            INSERT INTO communication_suppressions (
                id, organization_id, channel, scope, address_key, reason,
                source, created_at
            ) VALUES ($1,$2,'email','all',$3,'orphan org audit',
                      'legacy_backfill',$4)
            """,
            suppression_orphan_org, f"missing-org-{self.tag}",
            self.secret_tokens[9], NOW,
        )
        consent_valid = self._id("consent-valid")
        await conn.execute(
            """
            INSERT INTO communication_consents (
                id, organization_id, channel, address_key, status, source,
                entity_type, entity_id, granted_at, created_at
            ) VALUES ($1,$2,'sms',$3,'granted','web_form','buyer',$4,$5,$5)
            """,
            consent_valid, self.org_id, self.secret_tokens[1], buyer1, NOW,
        )
        consent_inconsistent = self._id("consent-inconsistent")
        await conn.execute(
            """
            INSERT INTO communication_consents (
                id, organization_id, channel, address_key, status, source,
                granted_at, created_at
            ) VALUES ($1,$2,'sms',$3,'revoked','legacy',$4,$4)
            """,
            consent_inconsistent, self.org_id, self.secret_tokens[1], NOW,
        )
        consent_cross_entity = self._id("consent-cross-entity")
        await conn.execute(
            """
            INSERT INTO communication_consents (
                id, organization_id, channel, address_key, status, source,
                entity_type, entity_id, granted_at, created_at
            ) VALUES ($1,$2,'sms',$3,'granted','legacy','buyer',$4,$5,$5)
            """,
            consent_cross_entity, self.org_id, self.secret_tokens[1], buyer2, NOW,
        )

        designation1 = self._id("designation-owner1")
        designation2 = self._id("designation-owner2")
        for designation_id, op_id in (
            (designation1, self.op_id),
            (designation2, self.op_org2_id),
        ):
            await conn.execute(
                """
                INSERT INTO system_owner_designations (
                    id, operator_id, operator_identity, designated_by_identity,
                    designated_at, reason
                ) VALUES ($1,$2,$3,'admin-audit',$4,$5)
                """,
                designation_id, op_id, f"owner-{designation_id}",
                NOW, f"designation-{self.tag}",
            )
        designation_removed = self._id("designation-removed")
        await conn.execute(
            """
            INSERT INTO system_owner_designations (
                id, operator_id, operator_identity, designated_by_identity,
                designated_at, reason, removed_at, removed_by_identity,
                removal_reason
            ) VALUES ($1,$2,$3,'admin-audit',$4,$5,$4,'admin-audit',
                      'historical removal')
            """,
            designation_removed, self.op_id, f"owner-{designation_removed}",
            NOW, f"designation-removed-{self.tag}",
        )
        grant_valid = self._id("grant-valid")
        for grant_id, delegate_id, designation_id in (
            (grant_valid, self.op_id, designation1),
            (self._id("grant-legacy-unbound"), self.op_delegate_id, None),
            (self._id("grant-designation-mismatch"), self.op_org2_id, designation2),
        ):
            await conn.execute(
                """
                INSERT INTO global_suppression_grants (
                    id, delegate_operator_id, delegate_identity,
                    granted_by_operator_id, granted_by_identity, granted_at,
                    reason, granted_by_designation_id
                ) VALUES ($1,$2,'owner-delegate',$3,'owner-grantor',$4,$5,$6)
                """,
                grant_id, delegate_id, self.op_id, NOW,
                f"grant-{self.tag}", designation_id,
            )
        await conn.execute(
            """
            INSERT INTO global_suppression_grants (
                id, delegate_operator_id, delegate_identity,
                granted_by_operator_id, granted_by_identity, granted_at,
                reason, granted_by_designation_id
            ) VALUES ($1,$2,'owner-delegate',$3,'owner-grantor',$4,$5,$6)
            """,
            self._id("grant-designation-removed"), self.op_removed_id,
            self.op_id, NOW, f"grant-removed-{self.tag}", designation_removed,
        )
        await conn.execute(
            """
            INSERT INTO global_suppression_grants (
                id, delegate_operator_id, delegate_identity,
                granted_by_operator_id, granted_by_identity, granted_at,
                reason, granted_by_designation_id, suspended_at,
                suspension_reason
            ) VALUES ($1,$2,'owner-delegate',$3,'owner-grantor',$4,$5,$6,$4,
                      'audit suspension')
            """,
            self._id("grant-suspended"), self.op_suspended_id,
            self.op_id, NOW, f"grant-suspended-{self.tag}", designation1,
        )
        await conn.execute(
            """
            INSERT INTO global_suppression_grants (
                id, delegate_operator_id, delegate_identity,
                granted_by_operator_id, granted_by_identity, granted_at,
                reason, granted_by_designation_id, revoked_at,
                revoked_by_operator_id, revoked_by_identity, revocation_reason
            ) VALUES ($1,$2,'owner-delegate',$3,'owner-grantor',$4,$5,$6,$4,
                      $3,'owner-grantor','audit revocation')
            """,
            self._id("grant-revoked"), self.op_revoked_id,
            self.op_id, NOW, f"grant-revoked-{self.tag}", designation1,
        )

        governance_log_id = self._id("governance-log")
        self.audit_log_ids.append(governance_log_id)
        await conn.execute(
            """
            INSERT INTO governance_audit_log (
                id, organization_id, action, actor_operator_id, actor_identity,
                target_type, target_id, target_operator_id, reason, created_at
            ) VALUES ($1,$2,'suppression.revoked',$3,$4,
                      'communication_suppression',$5,$6,$7,$8)
            """,
            governance_log_id, self.org_id, self.op_id,
            f"actor-{self.tag}", suppression_revoked,
            self.missing_op_id, self.secret_tokens[7], NOW,
        )
        governance_log_orphan = self._id("governance-log-orphan-org")
        self.audit_log_ids.append(governance_log_orphan)
        await conn.execute(
            """
            INSERT INTO governance_audit_log (
                id, organization_id, action, actor_operator_id, actor_identity,
                target_type, target_id, reason, created_at
            ) VALUES ($1,$2,'suppression.revoked',$3,$4,
                      'communication_suppression',$5,$6,$7)
            """,
            governance_log_orphan, f"missing-org-{self.tag}",
            self.op_id, f"actor-{self.tag}", suppression_revoked,
            self.secret_tokens[7], NOW,
        )

        # Deal receipts, expenses, events, handoffs, tasks, collaborators,
        # agreements, readiness items and marketing cycles.
        receipt_valid = self._id("receipt-valid")
        receipt_lead_mismatch = self._id("receipt-lead-mismatch")
        receipt_void_incomplete = self._id("receipt-void-incomplete")
        receipt_multi = self._id("receipt-multi")
        for receipt_id, lead_id, amount, status in (
            (receipt_valid, lead1, 1987654321, "active"),
            (receipt_lead_mismatch, lead2, 123456789, "active"),
            (receipt_void_incomplete, lead1, 555555, "voided"),
            (receipt_multi, lead2, 444444, "voided"),
        ):
            await conn.execute(
                """
                INSERT INTO deal_receipts (
                    id, organization_id, deal_id, lead_id, amount_cents,
                    received_at, evidence_note, recorded_by_operator_id,
                    status, created_at, updated_at
                ) VALUES ($1,$2,$3,$4,$5,$6,'audit receipt note',$7,$8,$6,$6)
                """,
                receipt_id, self.org_id, deal1, lead_id, amount, NOW,
                self.op_id, status,
            )
        expense_valid = self._id("expense-valid")
        expense_null_org = self._id("expense-null-org")
        for expense_id, org_id in (
            (expense_valid, self.org_id),
            (expense_null_org, None),
        ):
            await conn.execute(
                """
                INSERT INTO expense_items (
                    id, organization_id, name, vendor, amount_cents, cadence,
                    start_date, notes, created_at, updated_at
                ) VALUES ($1,$2,$3,$4,222222,'monthly',$5,'audit note',$5,$5)
                """,
                expense_id, org_id, self.secret_tokens[5],
                self.secret_tokens[4], NOW,
            )

        deal_event_valid = self._id("deal-event-valid")
        deal_event_cross_actor = self._id("deal-event-cross-actor")
        deal_event_cross_buyer = self._id("deal-event-cross-buyer")
        deal_event_lead_mismatch = self._id("deal-event-lead-mismatch")
        deal_event_null_buyer = self._id("deal-event-null-buyer")
        deal_event_shared_buyer = self._id("deal-event-shared-buyer")
        for event_id, lead_id, actor_id, buyer_id in (
            (deal_event_valid, lead1, self.op_id, buyer1),
            (deal_event_cross_actor, lead1, self.op_org2_id, buyer1),
            (deal_event_cross_buyer, lead1, self.op_id, buyer2),
            (deal_event_lead_mismatch, lead1b, self.op_id, buyer1),
            (deal_event_null_buyer, lead1, self.op_id, None),
            (deal_event_shared_buyer, lead1, self.op_id, shared_buyer),
        ):
            await conn.execute(
                """
                INSERT INTO deal_events (
                    id, organization_id, deal_id, lead_id, event_type,
                    actor_operator_id, buyer_id, occurred_at, created_at
                ) VALUES ($1,$2,$3,$4,'created',$5,$6,$7,$7)
                """,
                event_id, self.org_id, deal1, lead_id, actor_id, buyer_id, NOW,
            )

        handoff_event = self._id("handoff-event")
        await conn.execute(
            """
            INSERT INTO deal_handoff_events (
                id, organization_id, handoff_id, deal_id, lead_id, event_type,
                actor_operator_id, from_operator_id, to_operator_id, created_at
            ) VALUES ($1,$2,$3,$4,$5,'created',$6,$6,$7,$8)
            """,
            handoff_event, self.org_id, handoff1, deal1, lead1,
            self.op_id, self.op_org2_id, NOW,
        )
        handoff_event_mismatch = self._id("handoff-event-lead-mismatch")
        await conn.execute(
            """
            INSERT INTO deal_handoff_events (
                id, organization_id, handoff_id, deal_id, lead_id, event_type,
                actor_operator_id, from_operator_id, to_operator_id, created_at
            ) VALUES ($1,$2,$3,$4,$5,'created',$6,$6,$6,$7)
            """,
            handoff_event_mismatch, self.org_id, handoff1, deal1, lead1b,
            self.op_id, NOW,
        )
        task_event_valid = self._id("task-event-valid")
        task_event_cross = self._id("task-event-cross")
        for event_id, task_id in (
            (task_event_valid, task1),
            (task_event_cross, task_other),
        ):
            await conn.execute(
                """
                INSERT INTO deal_task_events (
                    id, organization_id, task_id, deal_id, event_type,
                    actor_operator_id, created_at
                ) VALUES ($1,$2,$3,$4,'created',$5,$6)
                """,
                event_id, self.org_id, task_id, deal1, self.op_id, NOW,
            )

        collaborator_valid = self._id("collaborator-valid")
        collaborator_cross = self._id("collaborator-cross")
        for collaborator_id, op_id in (
            (collaborator_valid, self.op_id),
            (collaborator_cross, self.op_org2_id),
        ):
            await conn.execute(
                """
                INSERT INTO deal_collaborators (
                    id, organization_id, deal_id, lead_id, operator_id,
                    added_by_operator_id, created_at
                ) VALUES ($1,$2,$3,$4,$5,$6,$7)
                """,
                collaborator_id, self.org_id, deal1, lead1, op_id,
                self.op_id, NOW,
            )

        cycle_other = self._id("marketing-cycle-org2")
        await conn.execute(
            """
            INSERT INTO deal_marketing_cycles (
                id, organization_id, deal_id, lead_id, cycle_number, status,
                opened_by_operator_id, opened_at, created_at, updated_at
            ) VALUES ($1,$2,$3,$4,1,'open',$5,$6,$6,$6)
            """,
            cycle_other, self.org2_id, deal2, lead2, self.op_org2_id, NOW,
        )
        cycle_valid = self._id("marketing-cycle-valid")
        cycle_inconsistent = self._id("marketing-cycle-inconsistent")
        for cycle_id, lead_id, cycle_number, status, closed_at in (
            (cycle_valid, lead1, 1, "open", None),
            (cycle_inconsistent, lead2, 2, "closed", None),
        ):
            await conn.execute(
                """
                INSERT INTO deal_marketing_cycles (
                    id, organization_id, deal_id, lead_id, cycle_number,
                    status, opened_by_operator_id, opened_at, closed_at,
                    created_at, updated_at
                ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$8,$8)
                """,
                cycle_id, self.org_id, deal1, lead_id, cycle_number,
                status, self.op_id, NOW, closed_at,
            )

        agreement_valid = self._id("agreement-valid")
        agreement_cross = self._id("agreement-cross")
        await conn.execute(
            """
            INSERT INTO deal_assignment_agreements (
                id, organization_id, deal_id, lead_id, source_type, status,
                created_by_operator_id, created_at, updated_at
            ) VALUES ($1,$2,$3,$4,'generated','draft',$5,$6,$6)
            """,
            agreement_valid, self.org_id, deal1, lead1, self.op_id, NOW,
        )
        await conn.execute(
            """
            INSERT INTO deal_assignment_agreements (
                id, organization_id, deal_id, lead_id, buyer_id, source_type,
                status, marketing_cycle_id, created_by_operator_id,
                created_at, updated_at
            ) VALUES ($1,$2,$3,$4,$5,'generated','draft',$6,$7,$8,$8)
            """,
            agreement_cross, self.org_id, deal1, lead2, buyer2,
            cycle_other, self.op_id, NOW,
        )
        agreement_engagement_buyer_mismatch = self._id(
            "agreement-engagement-buyer-mismatch"
        )
        agreement_engagement_lead_mismatch = self._id(
            "agreement-engagement-lead-mismatch"
        )
        agreement_multi_reference = self._id("agreement-multi-reference")
        for agreement_id, engagement_id, cycle_id in (
            (
                agreement_engagement_buyer_mismatch,
                engagement_buyer_mismatch,
                None,
            ),
            (
                agreement_engagement_lead_mismatch,
                engagement_lead_mismatch,
                None,
            ),
            (agreement_multi_reference, engagement_buyer_mismatch, cycle_other),
        ):
            await conn.execute(
                """
                INSERT INTO deal_assignment_agreements (
                    id, organization_id, deal_id, lead_id, buyer_id,
                    source_type, status, marketing_cycle_id,
                    buyer_engagement_id, created_by_operator_id,
                    created_at, updated_at
                ) VALUES ($1,$2,$3,$4,$5,'generated','draft',$6,$7,$8,$9,$9)
                """,
                agreement_id, self.org_id, deal1, lead1, buyer1,
                cycle_id, engagement_id, self.op_id, NOW,
            )
        agreement_orphan_org = self._id("agreement-orphan-org")
        await conn.execute(
            """
            INSERT INTO deal_assignment_agreements (
                id, organization_id, deal_id, lead_id, buyer_id, source_type,
                status, payload_json, provider_response_json, execution_notes,
                created_by_operator_id, created_at, updated_at
            ) VALUES ($1,$2,$3,$4,$5,'generated','draft',$6,$7,$8,$9,$10,$10)
            """,
            agreement_orphan_org, f"missing-org-{self.tag}", deal1, lead1,
            buyer1, json.dumps({"payload": self.secret_tokens[8]}),
            json.dumps({"response": self.secret_tokens[8]}),
            self.secret_tokens[8], self.op_id, NOW,
        )

        readiness_valid = self._id("readiness-valid")
        readiness_cross = self._id("readiness-cross")
        for readiness_id, lead_id, key in (
            (readiness_valid, lead1, "contract"),
            (readiness_cross, lead2, "title"),
        ):
            await conn.execute(
                """
                INSERT INTO deal_readiness_items (
                    id, organization_id, deal_id, lead_id, item_key, label,
                    status, updated_by_operator_id, created_at, updated_at
                ) VALUES ($1,$2,$3,$4,$5,'Audit item','incomplete',$6,$7,$7)
                """,
                readiness_id, self.org_id, deal1, lead_id, key,
                self.op_id, NOW,
            )

        reschedule_cross = self._id("reschedule-cross-operator")
        reschedule_null_org = self._id("reschedule-null-org")
        await conn.execute(
            """
            INSERT INTO event_reschedule_history (
                id, organization_id, event_id, previous_event_time,
                new_event_time, previous_assigned_operator_id,
                new_assigned_operator_id, rescheduled_by_operator_id,
                reason, created_at
            ) VALUES ($1,$2,$3,$4,$5,$6,$7,$6,'audit reschedule',$5)
            """,
            reschedule_cross, self.org_id, event1, NOW, NOW,
            self.op_id, self.op_org2_id,
        )
        await conn.execute(
            """
            INSERT INTO event_reschedule_history (
                id, organization_id, event_id, previous_event_time,
                new_event_time, previous_assigned_operator_id,
                new_assigned_operator_id, rescheduled_by_operator_id,
                reason, created_at
            ) VALUES ($1,NULL,$2,$3,$4,$5,$5,$5,'audit null org',$4)
            """,
            reschedule_null_org, event1, NOW, NOW, self.op_id,
        )

        obligation_event = self._id("obligation-event")
        await conn.execute(
            """
            INSERT INTO communication_obligation_events (
                id, obligation_id, organization_id, event_type,
                actor_operator_id, previous_assignee_operator_id,
                new_assignee_operator_id, created_at
            ) VALUES ($1,$2,$3,'reassigned',$4,$4,$5,$6)
            """,
            obligation_event, obligation1, self.org_id,
            self.op_id, self.op_org2_id, NOW,
        )

        sms_history_cross = self._id("sms-history-cross")
        sms_history_valid = self._id("sms-history-valid")
        for history_id, previous_op, new_op in (
            (sms_history_cross, self.op_id, self.op_org2_id),
            (sms_history_valid, self.op_id, self.op_id),
        ):
            await conn.execute(
                """
                INSERT INTO sms_conversation_assignment_history (
                    id, conversation_id, previous_operator_id, new_operator_id,
                    assigned_by_operator_id, assigned_at, assignment_reason
                ) VALUES ($1,$2,$3,$4,$5,$6,'audit assignment')
                """,
                history_id, conversation1, previous_op, new_op,
                self.op_id, NOW,
            )

    async def mutate_material_records(self) -> None:
        conn = self.conn
        await conn.execute(
            "UPDATE report_subscriptions SET enabled = 0 WHERE id = $1",
            self.ids["report-valid"],
        )
        await conn.execute(
            "UPDATE communication_suppressions SET reason = $1 WHERE id = $2",
            "changed audit reason",
            self.ids["suppression-active"],
        )
        await conn.execute(
            "UPDATE communication_consents SET source = $1 WHERE id = $2",
            "changed-audit-source",
            self.ids["consent-valid"],
        )
        await conn.execute(
            "UPDATE system_owner_designations SET reason = $1 WHERE id = $2",
            "changed designation reason",
            self.ids["designation-owner1"],
        )
        await conn.execute(
            "UPDATE global_suppression_grants SET reason = $1 WHERE id = $2",
            "changed grant reason",
            self.ids["grant-valid"],
        )
        audit_log_id = self._id("governance-log-second")
        self.audit_log_ids.append(audit_log_id)
        await conn.execute(
            """
            INSERT INTO governance_audit_log (
                id, organization_id, action, actor_operator_id, actor_identity,
                target_type, target_id, reason, created_at
            ) VALUES ($1,$2,'suppression.revoked',$3,$4,
                      'communication_suppression',$5,$6,$7)
            """,
            audit_log_id, self.org_id, self.op_id, f"actor-{self.tag}",
            self.ids["suppression-active"], self.secret_tokens[7], NOW,
        )
        await conn.execute(
            "UPDATE deal_receipts SET evidence_note = $1 WHERE id = $2",
            "changed receipt evidence",
            self.ids["receipt-valid"],
        )
        await conn.execute(
            "UPDATE expense_items SET notes = $1 WHERE id = $2",
            "changed expense note",
            self.ids["expense-valid"],
        )
        await conn.execute(
            "UPDATE deal_events SET notes = $1 WHERE id = $2",
            "changed deal event note",
            self.ids["deal-event-valid"],
        )
        await conn.execute(
            "UPDATE deal_handoff_events SET reason = $1 WHERE id = $2",
            "changed handoff event reason",
            self.ids["handoff-event"],
        )
        await conn.execute(
            "UPDATE deal_task_events SET reason = $1 WHERE id = $2",
            "changed task event reason",
            self.ids["task-event-valid"],
        )
        await conn.execute(
            "UPDATE deal_collaborators SET removal_reason = $1 WHERE id = $2",
            "changed collaborator note",
            self.ids["collaborator-valid"],
        )
        await conn.execute(
            "UPDATE deal_assignment_agreements SET provider_status = $1 WHERE id = $2",
            "changed-provider-status",
            self.ids["agreement-valid"],
        )
        await conn.execute(
            "UPDATE deal_buyer_engagements SET notes = $1 WHERE id = $2",
            "changed engagement note",
            self.ids["engagement-valid"],
        )
        await conn.execute(
            "UPDATE deal_readiness_items SET notes = $1 WHERE id = $2",
            "changed readiness note",
            self.ids["readiness-valid"],
        )
        await conn.execute(
            "UPDATE deal_marketing_cycles SET close_reason = $1 WHERE id = $2",
            "changed close reason",
            self.ids["marketing-cycle-valid"],
        )
        await conn.execute(
            "UPDATE event_reschedule_history SET reason = $1 WHERE id = $2",
            "changed reschedule reason",
            self.ids["reschedule-cross-operator"],
        )
        await conn.execute(
            "UPDATE communication_obligation_events SET reason = $1 WHERE id = $2",
            "changed obligation event reason",
            self.ids["obligation-event"],
        )
        await conn.execute(
            "UPDATE sms_conversation_assignment_history SET assignment_reason = $1 "
            "WHERE id = $2",
            "changed sms assignment reason",
            self.ids["sms-history-cross"],
        )

    async def cleanup(self) -> None:
        conn = self.conn
        orgs = [self.org_id, self.org2_id]
        ops = [
            self.op_id,
            self.op_org2_id,
            self.op_delegate_id,
            self.op_removed_id,
            self.op_suspended_id,
            self.op_revoked_id,
        ]
        pattern = f"%{self.tag}%"
        if self.audit_log_ids:
            await conn.execute(
                "ALTER TABLE governance_audit_log DISABLE TRIGGER "
                "trg_governance_audit_log_append_only"
            )
            try:
                await conn.execute(
                    "DELETE FROM governance_audit_log WHERE id = ANY($1::TEXT[])",
                    sorted(self.audit_log_ids),
                )
            finally:
                await conn.execute(
                    "ALTER TABLE governance_audit_log ENABLE TRIGGER "
                    "trg_governance_audit_log_append_only"
                )
        for table in (
            "communication_obligation_events",
            "communication_obligations",
            "deal_assignment_agreements",
            "deal_buyer_engagements",
            "deal_handoff_events",
            "deal_task_events",
            "deal_collaborators",
            "deal_readiness_items",
            "deal_receipts",
            "deal_events",
            "deal_marketing_cycles",
            "deal_handoffs",
            "deal_tasks",
            "deals",
            "report_subscriptions",
            "expense_items",
            "communication_suppressions",
            "communication_consents",
        ):
            await conn.execute(
                f'DELETE FROM "{table}" WHERE organization_id = ANY($1::TEXT[]) '
                "OR id LIKE $2",
                orgs,
                pattern,
            )
        await conn.execute(
            "DELETE FROM communication_suppressions WHERE id LIKE $1",
            pattern,
        )
        await conn.execute(
            "DELETE FROM sms_conversation_assignment_history WHERE id LIKE $1 "
            "OR conversation_id IN (SELECT id FROM sms_conversations "
            "WHERE organization_id = ANY($2::TEXT[]) OR id LIKE $1)",
            pattern,
            orgs,
        )
        await conn.execute(
            "DELETE FROM sms_conversations WHERE organization_id = ANY($1::TEXT[]) "
            "OR id LIKE $2",
            orgs,
            pattern,
        )
        await conn.execute(
            "DELETE FROM event_reschedule_history WHERE id LIKE $1 "
            "OR event_id IN (SELECT id FROM events "
            "WHERE organization_id = ANY($2::TEXT[]) OR id LIKE $1)",
            pattern,
            orgs,
        )
        await conn.execute(
            "DELETE FROM events WHERE organization_id = ANY($1::TEXT[]) OR id LIKE $2",
            orgs,
            pattern,
        )
        await conn.execute(
            "DELETE FROM global_suppression_grants WHERE id LIKE $1 "
            "OR delegate_operator_id = ANY($2::TEXT[]) "
            "OR granted_by_operator_id = ANY($2::TEXT[])",
            pattern,
            ops,
        )
        await conn.execute(
            "DELETE FROM system_owner_designations WHERE id LIKE $1 "
            "OR operator_id = ANY($2::TEXT[])",
            pattern,
            ops,
        )
        for table in ("buyers", "leads", "agents"):
            await conn.execute(
                f'DELETE FROM "{table}" WHERE organization_id = ANY($1::TEXT[]) '
                "OR id LIKE $2",
                orgs,
                pattern,
            )
        await conn.execute(
            "DELETE FROM operators WHERE organization_id = ANY($1::TEXT[]) "
            "OR id LIKE $2 OR username LIKE $2",
            orgs,
            pattern,
        )
        await conn.execute(
            "DELETE FROM organizations WHERE id = ANY($1::TEXT[]) OR id LIKE $2",
            orgs,
            pattern,
        )


def test_extended_audit_coverage_redaction_and_determinism():
    async def run():
        conn = await _connect()
        tag = uuid.uuid4().hex[:8]
        fixture = _AuditReadinessFixture(conn, tag)
        try:
            await fixture.setup()
            before = await compute_database_fingerprint(conn)
            manifest = await build_reconciliation_manifest(
                conn, mode="audit", target_metadata=TARGET
            )
            manifest_repeat = await build_reconciliation_manifest(
                conn, mode="audit", target_metadata=TARGET
            )
            after = await compute_database_fingerprint(conn)
            assert after["combined_sha256"] == before["combined_sha256"]
            assert manifest["manifest_checksum"] == manifest_repeat["manifest_checksum"]
            assert manifest["manifest_checksum"] == _checksum(manifest)
            assert manifest["schema_version"] == 2

            fingerprint_tables = before["tables"]
            for table in _AuditReadinessFixture.EXTENDED_FINGERPRINT_TABLES:
                assert table in fingerprint_tables
            extended = manifest["extended_coverage"]
            assert extended["historical_actor_semantics"] == {
                "recording_actors_are_not_responsible_owners": True,
                "historical_assignment_references_are_not_current_responsibility": True,
                "automatic_attribution_or_history_rewrite_proposed": False,
            }
            assert extended["report_subscriptions"]["total_rows"] >= 4
            assert extended["report_subscriptions"]["invalid_payload_rows"] >= 1
            assert extended["report_subscriptions"]["incompatible_schedule_rows"] >= 1
            assert extended["report_subscriptions"]["duplicate_active_global_report_types"]
            assert extended["organization_daily_briefing_legacy"][
                "organizations_with_legacy_recipients"
            ] >= 1
            assert extended["organization_daily_briefing_legacy"][
                "approved_in_scope_without_active_subscription"
            ] >= 1

            suppressions = extended["communication_governance"]["suppressions"]
            assert suppressions["revocation_history"][
                "legacy_revoked_without_operator_evidence_rows"
            ] >= 1
            assert suppressions["protected_provenance"]["protected_consent"]["active"] >= 1
            assert suppressions["address_key_redacted"] is True
            consents = extended["communication_governance"]["consents"]
            assert consents["revoked_rows"] >= 1
            assert consents["address_key_redacted"] is True
            governance = extended["communication_governance"]["governance"]
            assert governance["global_suppression_grants"][
                "legacy_unbound_designation_rows"
            ] >= 1
            assert governance["governance_audit_log"]["action_counts"][
                "suppression.revoked"
            ] >= 1

            deal_records = extended["deal_records"]
            assert deal_records["deal_receipts"]["voided_missing_evidence_rows"] >= 1
            assert deal_records["expense_items"]["null_organization_rows"] >= 1
            assert deal_records["deal_assignment_agreements"][
                "payloads_provider_responses_redacted"
            ] is True
            assert deal_records["deal_receipts"]["financial_values_redacted"] is True
            assert extended["event_reschedule_history"]["null_organization_rows"] >= 1
            assert extended["communication_obligation_events"]["event_type_counts"][
                "reassigned"
            ] >= 1
            assert extended["sms_conversation_assignment_history"]["total_rows"] >= 2

            _, ambiguities = _index_manifest(manifest)
            proposals = manifest["proposals"]

            def rows(record_type: str, key: str) -> list[dict]:
                return ambiguities.get((record_type, fixture.ids[key]), [])

            def issue_codes(record_type: str, key: str) -> set[str]:
                return {item["issue_code"] for item in rows(record_type, key)}

            def reasons(record_type: str, key: str) -> set[str]:
                return {
                    reason
                    for item in rows(record_type, key)
                    for reason in item["reasons"]
                }

            assert rows("report_subscription", "report-valid") == []
            assert "invalid_report_subscription_recipients" in issue_codes(
                "report_subscription", "report-invalid"
            )
            assert "incompatible_report_subscription_schedule" in issue_codes(
                "report_subscription", "report-invalid"
            )
            for key in ("report-global-1", "report-global-2"):
                assert "duplicate_active_global_report_subscription" in issue_codes(
                    "report_subscription", key
                )
            assert "legacy_daily_briefing_recipients_without_active_subscription" in {
                item["issue_code"]
                for item in ambiguities.get(("organization", fixture.org2_id), [])
            }

            assert rows("communication_suppression", "suppression-active") == []
            assert "cross_organization_inconsistency" in issue_codes(
                "communication_suppression", "suppression-revoked"
            )
            assert any(
                "historical_revocation_actor:revoked_by_operator_id_"
                "belongs_to_other_organization" == reason
                for reason in reasons(
                    "communication_suppression", "suppression-revoked"
                )
            )
            assert rows("communication_suppression", "suppression-legacy-revoked") == []
            assert "orphaned_record_reference" in issue_codes(
                "communication_suppression", "suppression-global-missing-source"
            )
            assert rows("communication_consent", "consent-valid") == []
            assert "inconsistent_consent_revocation_state" in issue_codes(
                "communication_consent", "consent-inconsistent"
            )
            assert "cross_organization_inconsistency" in issue_codes(
                "communication_consent", "consent-cross-entity"
            )
            assert "orphaned_record_reference" in {
                item["issue_code"]
                for item in ambiguities.get(
                    ("governance_audit_log", fixture.ids["governance-log"]), []
                )
            }
            assert "governance_grant_designation_inconsistency" in {
                item["issue_code"]
                for item in ambiguities.get(
                    ("global_suppression_grant", fixture.ids["grant-designation-mismatch"]),
                    [],
                )
            }
            assert "governance_grant_designation_inconsistency" not in {
                item["issue_code"]
                for item in ambiguities.get(
                    ("global_suppression_grant", fixture.ids["grant-valid"]), []
                )
            }

            assert rows("deal_receipt", "receipt-valid") == []
            assert "cross_organization_inconsistency" in issue_codes(
                "deal_receipt", "receipt-lead-mismatch"
            )
            assert "financial_integrity_inconsistency" in issue_codes(
                "deal_receipt", "receipt-lead-mismatch"
            )
            assert "financial_integrity_inconsistency" in issue_codes(
                "deal_receipt", "receipt-void-incomplete"
            )
            assert rows("expense_item", "expense-valid") == []
            assert "unexplained_null_organization" in issue_codes(
                "expense_item", "expense-null-org"
            )
            assert rows("deal_event", "deal-event-valid") == []
            assert "cross_organization_inconsistency" in issue_codes(
                "deal_event", "deal-event-cross-actor"
            )
            assert any(
                "historical_recording_actor:actor_operator_id_"
                "belongs_to_other_organization" == reason
                for reason in reasons("deal_event", "deal-event-cross-actor")
            )
            assert "cross_organization_inconsistency" in issue_codes(
                "deal_event", "deal-event-cross-buyer"
            )
            assert "cross_organization_inconsistency" in issue_codes(
                "deal_handoff_event", "handoff-event"
            )
            assert any(
                "historical_assignment_reference:to_operator_id_"
                "belongs_to_other_organization" == reason
                for reason in reasons("deal_handoff_event", "handoff-event")
            )
            assert rows("deal_task_event", "task-event-valid") == []
            assert "cross_organization_inconsistency" in issue_codes(
                "deal_task_event", "task-event-cross"
            )
            assert "inconsistent_record_reference" in issue_codes(
                "deal_task_event", "task-event-cross"
            )
            assert rows("deal_collaborator", "collaborator-valid") == []
            assert "cross_organization_inconsistency" in issue_codes(
                "deal_collaborator", "collaborator-cross"
            )
            assert any(
                "collaboration_participant:operator_id_"
                "belongs_to_other_organization" == reason
                for reason in reasons("deal_collaborator", "collaborator-cross")
            )
            assert rows("deal_assignment_agreement", "agreement-valid") == []
            assert {
                "cross_organization_inconsistency",
                "inconsistent_record_reference",
            }.issubset(issue_codes("deal_assignment_agreement", "agreement-cross"))
            assert rows("deal_readiness_item", "readiness-valid") == []
            assert {
                "cross_organization_inconsistency",
                "inconsistent_record_reference",
            }.issubset(issue_codes("deal_readiness_item", "readiness-cross"))
            assert rows("deal_marketing_cycle", "marketing-cycle-valid") == []
            assert {
                "cross_organization_inconsistency",
                "inconsistent_record_reference",
                "lifecycle_state_inconsistency",
            }.issubset(issue_codes("deal_marketing_cycle", "marketing-cycle-inconsistent"))
            assert "cross_organization_inconsistency" in issue_codes(
                "event_reschedule_history", "reschedule-cross-operator"
            )
            assert any(
                "historical_assignment_reference:new_assigned_operator_id_"
                "belongs_to_other_organization" == reason
                for reason in reasons(
                    "event_reschedule_history", "reschedule-cross-operator"
                )
            )
            assert "ambiguous_null_organization" in issue_codes(
                "event_reschedule_history", "reschedule-null-org"
            )
            assert "cross_organization_inconsistency" in issue_codes(
                "communication_obligation_event", "obligation-event"
            )
            assert any(
                "historical_assignment_reference:new_assignee_operator_id_"
                "belongs_to_other_organization" == reason
                for reason in reasons(
                    "communication_obligation_event", "obligation-event"
                )
            )
            assert rows("sms_conversation_assignment_history", "sms-history-valid") == []
            assert "cross_organization_inconsistency" in issue_codes(
                "sms_conversation_assignment_history", "sms-history-cross"
            )
            assert any(
                "historical_assignment_reference:new_operator_id_"
                "belongs_to_other_organization" == reason
                for reason in reasons(
                    "sms_conversation_assignment_history", "sms-history-cross"
                )
            )

            # Historical actors are not converted into current responsibility
            # proposals for any new domain record.
            new_record_ids = set(fixture.ids.values()) | {fixture.org_id, fixture.org2_id}
            assert not any(
                proposal["record_id"] in new_record_ids for proposal in proposals
            )
            assert not any(
                proposal["record_id"] in new_record_ids
                and proposal.get("field") in {
                    "assigned_representative_id",
                    "option_owner_operator_id",
                    "assigned_operator_id",
                }
                for proposal in proposals
            )

            serialized = _canonical(manifest)
            for token in fixture.secret_tokens:
                assert token not in serialized, f"manifest leaked secret token {token!r}"
            assert "audit receipt note" not in serialized
            assert '"address_key"' not in serialized
            assert '"recipients_json"' not in serialized
        finally:
            await fixture.cleanup()
            await conn.close()

    _run(run())


def test_extended_fingerprint_detects_material_changes():
    async def run():
        conn = await _connect()
        tag = uuid.uuid4().hex[:8]
        fixture = _AuditReadinessFixture(conn, tag)
        try:
            await fixture.setup()
            before = await compute_database_fingerprint(conn)
            await fixture.mutate_material_records()
            after = await compute_database_fingerprint(conn)
            assert after["combined_sha256"] != before["combined_sha256"]
            for table in _AuditReadinessFixture.EXTENDED_FINGERPRINT_TABLES:
                before_entry = before["tables"][table]
                after_entry = after["tables"][table]
                assert (
                    after_entry["content_digest"] != before_entry["content_digest"]
                ), f"material change did not alter fingerprint for {table}"
            # An unrelated table remains unchanged.
            assert (
                after["tables"]["organizations"]["content_digest"]
                == before["tables"]["organizations"]["content_digest"]
            )
        finally:
            await fixture.cleanup()
            await conn.close()

    _run(run())


def test_phase5f_schema_compatibility_preflight_postgres():
    async def run():
        conn = await _connect()
        try:
            result = await verify_schema_compatibility(conn)
            assert result["compatible"] is True
            assert result["required_migration_head"] == 123
            assert result["deployed_migration_head"] >= 123
            assert result["issues"] == []
            assert result["missing_tables"] == []
            assert result["missing_columns"] == {}
            assert result["tables_checked"] >= 1
            assert result["columns_checked"] >= 1

            original_columns = audit.REQUIRED_SCHEMA_COLUMNS
            original_head = audit.REQUIRED_MIGRATION_HEAD
            before = await compute_database_fingerprint(conn)
            try:
                audit.REQUIRED_SCHEMA_COLUMNS = {
                    **original_columns,
                    "missing_table_phase5f6": ("id",),
                }
                with pytest.raises(SchemaCompatibilityError) as exc_info:
                    await verify_schema_compatibility(conn)
                assert "missing_table_phase5f6" in exc_info.value.missing_tables

                audit.REQUIRED_SCHEMA_COLUMNS = {
                    **original_columns,
                    "deal_events": (
                        *original_columns["deal_events"],
                        "missing_column_phase5f6",
                    ),
                }
                with pytest.raises(SchemaCompatibilityError) as exc_info:
                    await verify_schema_compatibility(conn)
                assert exc_info.value.missing_columns == {
                    "deal_events": ["missing_column_phase5f6"]
                }

                audit.REQUIRED_SCHEMA_COLUMNS = original_columns
                audit.REQUIRED_MIGRATION_HEAD = 999
                with pytest.raises(SchemaCompatibilityError) as exc_info:
                    await verify_schema_compatibility(conn)
                assert (
                    exc_info.value.deployed_migration_head
                    == result["deployed_migration_head"]
                )
                assert any(
                    "below_required_999" in issue
                    for issue in exc_info.value.issues
                )
                with pytest.raises(SchemaCompatibilityError):
                    await build_reconciliation_manifest(
                        conn, mode="audit", target_metadata=TARGET
                    )
            finally:
                audit.REQUIRED_SCHEMA_COLUMNS = original_columns
                audit.REQUIRED_MIGRATION_HEAD = original_head
            after = await compute_database_fingerprint(conn)
            assert after["combined_sha256"] == before["combined_sha256"]
        finally:
            await conn.close()

    _run(run())


def test_phase5f_redaction_helpers_do_not_disclose_sensitive_fallbacks():
    secret = "SecretExpenseName-render-check"
    expense_row = {
        "id": "expense-helper-check",
        "name": secret,
        "vendor": "SecretVendor-render-check",
        "notes": "secret note",
    }
    assert _display_name(expense_row, table="expense_items") == "expense-helper-check"
    assert _display_name(expense_row) == "expense-helper-check"
    row_without_id = {
        "name": secret,
        "address_key": "recipient-secret@example.test",
        "recipients_json": json.dumps(["recipient-secret@example.test"]),
        "evidence": "secret evidence",
        "payload_json": json.dumps({"secret": secret}),
    }
    identifier = _row_identifier("report_subscriptions", row_without_id)
    assert secret not in identifier
    assert "recipient-secret" not in identifier
    assert "secret evidence" not in identifier
    assert identifier == _row_identifier(
        "report_subscriptions", dict(reversed(list(row_without_id.items())))
    )
    assert identifier.startswith("report_subscriptions:row:")


def test_phase5f_fingerprint_covers_material_audit_dependencies():
    assert "deal_buyer_engagements" in FINGERPRINT_TABLES
    for table in _AuditReadinessFixture.EXTENDED_FINGERPRINT_TABLES:
        assert table in FINGERPRINT_TABLES


def test_phase5f_integrity_corrections_postgres():
    async def run():
        conn = await _connect()
        tag = uuid.uuid4().hex[:8]
        fixture = _AuditReadinessFixture(conn, tag)
        try:
            await fixture.setup()
            before = await compute_database_fingerprint(conn)
            manifest = await build_reconciliation_manifest(
                conn, mode="audit", target_metadata=TARGET
            )
            manifest_repeat = await build_reconciliation_manifest(
                conn, mode="audit", target_metadata=TARGET
            )
            after = await compute_database_fingerprint(conn)
            assert after["combined_sha256"] == before["combined_sha256"]
            assert manifest["manifest_checksum"] == manifest_repeat["manifest_checksum"]
            assert manifest["manifest_checksum"] == _checksum(manifest)
            schema_compat = manifest["target"]["schema_compatibility"]
            assert schema_compat["compatible"] is True
            assert schema_compat["required_migration_head"] == 123

            assert "deal_buyer_engagements" in before["tables"]
            extended = manifest["extended_coverage"]
            assert (
                extended["deal_records"]["deal_buyer_engagements"]["total_rows"] >= 4
            )

            governance = extended["communication_governance"]["governance"]
            grants = governance["global_suppression_grants"]
            status_counts = grants["effective_status_counts"]
            assert status_counts.get("effective", 0) >= 1
            assert status_counts.get("designation_unbound", 0) >= 1
            assert status_counts.get("designation_removed", 0) >= 1
            assert status_counts.get("designation_mismatch", 0) >= 1
            assert status_counts.get("suspended", 0) >= 1
            assert status_counts.get("revoked", 0) >= 1
            assert grants["active_rows"] == grants["effective_rows"]
            assert grants["outstanding_rows"] == grants["total_rows"] - grants["revoked_rows"]
            assert grants["historical_ineffective_rows"] >= 3
            assert grants["legacy_unbound_designation_rows"] >= 1

            _, ambiguities = _index_manifest(manifest)

            def rows(record_type: str, key: str) -> list[dict]:
                return ambiguities.get((record_type, fixture.ids[key]), [])

            def issue_codes(record_type: str, key: str) -> set[str]:
                return {item["issue_code"] for item in rows(record_type, key)}

            def reasons(record_type: str, key: str) -> set[str]:
                return {
                    reason
                    for item in rows(record_type, key)
                    for reason in item["reasons"]
                }

            for key in (
                "grant-valid",
                "grant-legacy-unbound",
                "grant-designation-removed",
                "grant-suspended",
                "grant-revoked",
            ):
                assert "governance_grant_designation_inconsistency" not in issue_codes(
                    "global_suppression_grant", key
                )
            assert "governance_grant_designation_inconsistency" in issue_codes(
                "global_suppression_grant", "grant-designation-mismatch"
            )

            assert rows("deal_event", "deal-event-valid") == []
            assert rows("deal_event", "deal-event-null-buyer") == []
            assert rows("deal_event", "deal-event-shared-buyer") == []
            assert "inconsistent_record_reference" in issue_codes(
                "deal_event", "deal-event-lead-mismatch"
            )
            assert "deal_event_lead_id_differs_from_deal_lead_id" in reasons(
                "deal_event", "deal-event-lead-mismatch"
            )

            assert "inconsistent_record_reference" in issue_codes(
                "deal_handoff_event", "handoff-event-lead-mismatch"
            )
            assert {
                "deal_handoff_event_lead_id_differs_from_handoff_lead_id",
                "deal_handoff_event_lead_id_differs_from_deal_lead_id",
            }.issubset(reasons("deal_handoff_event", "handoff-event-lead-mismatch"))

            assert rows("deal_assignment_agreement", "agreement-valid") == []
            assert "inconsistent_record_reference" in issue_codes(
                "deal_assignment_agreement", "agreement-engagement-buyer-mismatch"
            )
            assert "deal_assignment_agreement_buyer_engagement_buyer_id_differs_from_agreement_buyer_id" in reasons(
                "deal_assignment_agreement", "agreement-engagement-buyer-mismatch"
            )
            assert "inconsistent_record_reference" in issue_codes(
                "deal_assignment_agreement", "agreement-engagement-lead-mismatch"
            )
            assert "deal_assignment_agreement_buyer_engagement_lead_id_differs_from_agreement_lead_id" in reasons(
                "deal_assignment_agreement", "agreement-engagement-lead-mismatch"
            )
            multi_items = [
                item
                for item in rows(
                    "deal_assignment_agreement", "agreement-multi-reference"
                )
                if item["issue_code"] == "inconsistent_record_reference"
            ]
            assert len(multi_items) == 1
            assert {
                "deal_assignment_agreement_marketing_cycle_deal_id_differs_from_agreement_deal_id",
                "deal_assignment_agreement_buyer_engagement_buyer_id_differs_from_agreement_buyer_id",
            }.issubset(set(multi_items[0]["reasons"]))
            assert isinstance(multi_items[0]["evidence"], list)
            assert {
                item.get("reference") for item in multi_items[0]["evidence"]
            } == {"marketing_cycle", "buyer_engagement"}

            receipt_items = [
                item
                for item in rows("deal_receipt", "receipt-multi")
                if item["issue_code"] == "financial_integrity_inconsistency"
            ]
            assert len(receipt_items) == 1
            assert {
                "deal_receipt_lead_id_differs_from_deal_lead_id",
                "deal_receipt_void_state_and_void_evidence_are_inconsistent",
            }.issubset(set(receipt_items[0]["reasons"]))
            assert receipt_items[0]["priority"] == "high"
            receipt_evidence = receipt_items[0]["evidence"]
            assert isinstance(receipt_evidence, list)
            assert len(receipt_evidence) == 2
            assert any(
                item.get("deal_lead_id") is not None for item in receipt_evidence
            )
            assert any(
                item.get("has_void_reason") is False for item in receipt_evidence
            )

            for record_type, key in (
                ("communication_suppressions", "suppression-orphan-org"),
                ("governance_audit_log", "governance-log-orphan-org"),
                ("deal_assignment_agreements", "agreement-orphan-org"),
            ):
                orphan_rows = rows(record_type, key)
                assert any(
                    item["issue_code"] == "orphaned_organization_reference"
                    for item in orphan_rows
                )
                assert all(
                    item["record_id"] == fixture.ids[key] for item in orphan_rows
                )

            serialized = _canonical(manifest)
            for token in fixture.secret_tokens:
                assert token not in serialized, f"manifest leaked secret token {token!r}"
            assert "SecretExpenseName" not in serialized
            assert "SecretVendor" not in serialized
            assert "audit receipt note" not in serialized
            assert '"address_key"' not in serialized
            assert '"recipients_json"' not in serialized
            assert '"payload_json"' not in serialized
            assert '"provider_response_json"' not in serialized
        finally:
            await fixture.cleanup()
            await conn.close()

    _run(run())
