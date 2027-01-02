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

from scripts.phase5f_reconciliation_audit import (
    READ_ONLY_SQLSTATE,
    build_reconciliation_manifest,
    compute_database_fingerprint,
    read_only_transaction,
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
    conn, op_id: str, username: str, org_id: str, *, is_active: int = 1
) -> None:
    await conn.execute(
        """
        INSERT INTO operators (
            id, username, password_hash, created_at, first_name, last_name,
            role, organization_id, is_active, prospect_dialer_access,
            agent_dialer_access, buyer_dialer_access, receives_inbound_calls
        ) VALUES ($1,$2,'x',$3,'Recon','Tester','employee',$4,$5,1,1,1,0)
        """,
        op_id,
        username,
        NOW,
        org_id,
        is_active,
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
) -> None:
    await conn.execute(
        """
        INSERT INTO buyers (
            id, organization_id, full_name, phone, email, source, created_at,
            updated_at, list_id, relationship_status, do_not_contact,
            acquisition_method, acquired_by_operator_id, origin_lead_id,
            no_answer_count
        ) VALUES ($1,$2,$3,$4,$5,$6,$7,$7,$8,$9,0,$10,$11,$12,$13)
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
    )


async def _insert_agent(
    conn,
    agent_id: str,
    *,
    org_id: str,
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
    org_id: str,
    address: str,
    kanban_stage: str = "Prospect",
    agent_id: str | None = None,
    assigned_representative_id: str | None = None,
    opportunity_owner_operator_id: str | None = None,
    acquired_by_operator_id: str | None = None,
    list_id: str | None = None,
) -> None:
    await conn.execute(
        """
        INSERT INTO leads (
            id, source_url, address, owner_name, owner_phone, kanban_stage,
            created_at, updated_at, organization_id, list_id, buyer_intent,
            do_not_contact, agent_id, assigned_representative_id,
            opportunity_owner_operator_id, acquired_by_operator_id,
            city, state
        ) VALUES ($1,'https://example.test/listing',$2,'Owner','6155550100',$3,
                  $4,$4,$5,$6,0,0,$7,$8,$9,$10,'Nashville','TN')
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
    org_id: str,
    buyer_id: str | None = None,
    assigned_operator_id: str | None = None,
    creator_username: str = "recon-creator",
    status: str = "Pending",
) -> None:
    await conn.execute(
        """
        INSERT INTO events (
            id, buyer_id, event_time, status, created_at, updated_at,
            operator_id, organization_id, assigned_operator_id, event_purpose
        ) VALUES ($1,$2,$3,$4,$3,$3,$5,$6,$7,'follow_up')
        """,
        event_id,
        buyer_id,
        NOW,
        status,
        creator_username,
        org_id,
        assigned_operator_id,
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
