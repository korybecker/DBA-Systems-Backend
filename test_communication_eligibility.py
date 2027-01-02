"""
backend/test_communication_eligibility.py

Task 0.2 acceptance tests: centralized communication eligibility,
suppression, consent evidence, dispatch-time re-evaluation, campaign
reporting, and organization isolation.
"""

from __future__ import annotations

import asyncio
import os
from datetime import datetime, timezone

import pytest
from fastapi import BackgroundTasks

# Blank paid keys before importing services (CI-like run).
for _paid in (
    "RESEND_API_KEY",
    "TWILIO_ACCOUNT_SID",
    "TWILIO_AUTH_TOKEN",
    "TWILIO_MESSAGING_SERVICE_SID",
):
    os.environ[_paid] = ""

from communications.eligibility import (
    CHANNEL_CALL,
    CHANNEL_EMAIL,
    CHANNEL_SMS,
    PURPOSE_INTERNAL,
    PURPOSE_PROMOTIONAL,
    PURPOSE_TRANSACTIONAL,
    REASON_CAMPAIGN_RESTRICTED,
    REASON_CONSENT_REQUIRED,
    REASON_CONSENT_REVOKED,
    REASON_DELETED,
    REASON_DO_NOT_CONTACT,
    REASON_INACTIVE,
    REASON_NO_CONTACT,
    REASON_ORG_MISMATCH,
    REASON_SUPPRESSED,
    REASON_UNSUBSCRIBED,
    SCOPE_ALL,
    SCOPE_MARKETING,
    CommunicationEligibilityService,
    mask_address,
    normalize_email,
    normalize_phone,
)
from communications.service import (
    CommunicationGovernanceError,
    CommunicationService,
)
from marketing.service import MarketingService
from resend.service import ResendService
from sms.service import SmsOptedOut, SmsService
from sms_test_helpers import MockDB as SmsMockDB
from test_buyers import FakeDB as BuyerFakeDB
from test_buyer_distributions import WorkerDB, _seed_lead, _seed_markets
from test_marketing import FakeDB as MarketingFakeDB
from twilio_integration.service import CallService, DNC_BLOCKED_TWIML


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()


def _run(coro):
    return asyncio.run(coro)


# ─────────────────────────────────────────────────────────────────────────────
# Governance DB: enough SQL emulation for eligibility + governance services
# ─────────────────────────────────────────────────────────────────────────────

class GovernanceDB:
    def __init__(self):
        self.leads: dict[str, dict] = {}
        self.agents: dict[str, dict] = {}
        self.buyers: dict[str, dict] = {}
        self.suppressions: dict[str, dict] = {}
        self.consents: list[dict] = []
        self.email_unsubscribes: set[str] = set()
        self.governance_audit: list = []
        self.operators: dict[str, dict] = {}
        self.organizations: dict[str, dict] = {}

    async def fetchrow(self, query, *params):
        q = " ".join(query.split())
        if "FROM operators o" in q and "LEFT JOIN organizations org" in q and "WHERE o.id = $1" in q:
            op = self.operators.get(str(params[0]))
            if op is None:
                return None
            org = self.organizations.get(op.get("organization_id")) if op.get("organization_id") else None
            row = dict(op)
            row["organization_exists_id"] = org["id"] if org else None
            row["organization_is_approved"] = org.get("is_approved") if org else None
            row["organization_is_demo"] = (org or {}).get("is_demo", 0)
            return row
        if "SELECT id FROM organizations WHERE id = $1 FOR SHARE" in q:
            org = self.organizations.get(str(params[0]))
            return {"id": org["id"]} if org else None
        if q.startswith("SELECT id, organization_id, do_not_contact, deleted_at, owner_email AS email, owner_phone AS phone FROM leads WHERE id = $1"):
            row = self.leads.get(str(params[0]))
            if row is None:
                return None
            return {
                "id": row["id"], "organization_id": row.get("organization_id"),
                "do_not_contact": row.get("do_not_contact", 0),
                "deleted_at": row.get("deleted_at"),
                "email": row.get("email"), "phone": row.get("phone"),
            }
        if q.startswith("SELECT id, organization_id, do_not_contact, deleted_at, email, phone, email_status FROM agents WHERE id = $1"):
            row = self.agents.get(str(params[0]))
            if row is None:
                return None
            return dict(row)
        if q.startswith("SELECT id, organization_id, do_not_contact, email_subscribed, deleted_at, email, phone FROM buyers WHERE id = $1"):
            row = self.buyers.get(str(params[0]))
            if row is None:
                return None
            return {
                "id": row["id"], "organization_id": row.get("organization_id"),
                "do_not_contact": row.get("do_not_contact", 0),
                "email_subscribed": row.get("email_subscribed", 1),
                "deleted_at": row.get("deleted_at"),
                "email": row.get("email"), "phone": row.get("phone"),
                "is_active": row.get("is_active"),
            }
        if q.startswith("SELECT id, created_at, source, reason, scope, expires_at, created_by FROM communication_suppressions WHERE channel = $1"):
            channel, address_key, org_scope = params[0], params[1], params[2]
            for row in self.suppressions.values():
                if (row["channel"] == channel and row["address_key"] == address_key
                        and row.get("organization_scope", "") == org_scope
                        and not row.get("revoked_at")):
                    return dict(row)
            return None
        if "FROM communication_suppressions" in q and "WHERE id = $1" in q:
            row = self.suppressions.get(str(params[0]))
            return dict(row) if row else None
        if "FROM communication_consents" in q and q.startswith("SELECT id, status"):
            address_key, channel = params[0], params[1]
            org = params[2] if len(params) > 2 else None
            indexed = list(enumerate(self.consents))
            matches = [
                (idx, dict(r)) for idx, r in indexed
                if r["address_key"] == address_key and r["channel"] == channel
                and ((org is None and r.get("organization_id") is None)
                     or (org is not None and (r.get("organization_id") is None
                                              or r.get("organization_id") == org)))
            ]
            matches.sort(key=lambda item: (item[1].get("created_at") or "", item[0]), reverse=True)
            return matches[0][1] if matches else None
        return None

    async def fetch(self, query, *params):
        q = " ".join(query.split())
        if q.startswith("SELECT id, organization_id, channel, scope,") and "FROM communication_suppressions" in q:
            if "WHERE revoked_at IS NULL AND organization_id IS NULL" in q or "AND (organization_id IS NULL OR organization_id = $1)" in q:
                # list_suppressions
                org = params[0] if params and "organization_id = $1)" in q else None
                rows = [
                    dict(r) for r in self.suppressions.values()
                    if not r.get("revoked_at")
                    and ((org is None and r.get("organization_id") is None)
                         or (org is not None and r.get("organization_id") in (None, org)))
                ]
                rows.sort(key=lambda r: r.get("created_at") or "", reverse=True)
                return rows
            address_key, channel = params[0], params[1]
            org = params[2] if len(params) > 2 else None
            rows = []
            for row in self.suppressions.values():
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
        if "WHERE owner_phone_key = $1" in q:
            return [
                {"id": r["id"], "organization_id": r.get("organization_id"),
                 "do_not_contact": r.get("do_not_contact", 0)}
                for r in self.leads.values()
                if r.get("deleted_at") is None
                and normalize_phone(r.get("phone")) == params[0]
            ]
        if "FROM agents WHERE phone_key = $1" in q:
            return [
                {"id": r["id"], "organization_id": r.get("organization_id"),
                 "do_not_contact": r.get("do_not_contact", 0)}
                for r in self.agents.values()
                if r.get("deleted_at") is None
                and normalize_phone(r.get("phone")) == params[0]
            ]
        if "FROM buyers WHERE phone_key = $1" in q:
            return [
                {"id": r["id"], "organization_id": r.get("organization_id"),
                 "do_not_contact": r.get("do_not_contact", 0)}
                for r in self.buyers.values()
                if r.get("deleted_at") is None
                and normalize_phone(r.get("phone")) == params[0]
            ]
        if "FROM leads WHERE LOWER(owner_email) = LOWER($1)" in q:
            return [
                {"id": r["id"], "organization_id": r.get("organization_id"),
                 "do_not_contact": r.get("do_not_contact", 0)}
                for r in self.leads.values()
                if r.get("deleted_at") is None
                and normalize_email(r.get("email")) == params[0]
            ]
        if "FROM agents WHERE LOWER(email) = LOWER($1)" in q:
            return [
                {"id": r["id"], "organization_id": r.get("organization_id"),
                 "do_not_contact": r.get("do_not_contact", 0)}
                for r in self.agents.values()
                if r.get("deleted_at") is None
                and normalize_email(r.get("email")) == params[0]
            ]
        if "FROM buyers WHERE LOWER(email) = LOWER($1)" in q:
            return [
                {"id": r["id"], "organization_id": r.get("organization_id"),
                 "do_not_contact": r.get("do_not_contact", 0),
                 "email_subscribed": r.get("email_subscribed", 1)}
                for r in self.buyers.values()
                if r.get("deleted_at") is None
                and normalize_email(r.get("email")) == params[0]
            ]
        return []

    async def fetchval(self, query, *params):
        q = " ".join(query.split())
        if "FROM email_unsubscribes" in q:
            return 1 if str(params[0]).lower() in self.email_unsubscribes else None
        raise AssertionError(f"Unexpected fetchval: {q}")

    async def execute(self, query, *params):
        q = " ".join(query.split())
        if q.startswith("UPDATE communication_suppressions SET scope = $2, reason = $3, source = $4, created_by = $5, expires_at = $6"):
            row = self.suppressions.get(str(params[0]))
            if row is not None:
                row["scope"] = params[1]
                row["reason"] = params[2]
                row["source"] = params[3]
                row["created_by"] = params[4]
                row["expires_at"] = params[5]
                return "UPDATE 1"
            return "UPDATE 0"
        if q.startswith("UPDATE communication_suppressions SET revoked_at = $1, revoked_by = $2, revoked_by_operator_id = $4, revocation_reason = $5 WHERE id = $3"):
            row = self.suppressions.get(str(params[2]))
            if row is not None and not row.get("revoked_at"):
                row["revoked_at"] = params[0]
                row["revoked_by"] = params[1]
                row["revoked_by_operator_id"] = params[3]
                row["revocation_reason"] = params[4]
                return "UPDATE 1"
            return "UPDATE 0"
        if q.startswith("UPDATE communication_suppressions SET scope = 'all'"):
            row = self.suppressions.get(str(params[0]))
            if row and row.get("scope") != "all":
                row["scope"] = "all"
                if len(params) >= 4:
                    row["reason"] = params[1]
                    row["source"] = params[2]
                    row["created_by"] = params[3]
                return "UPDATE 1"
            return "UPDATE 0"
        if q.startswith("INSERT INTO governance_audit_log"):
            self.governance_audit.append(params)
            return "INSERT 0 1"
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
                r["channel"] == row["channel"] and r["address_key"] == row["address_key"]
                and r.get("organization_scope", "") == row["organization_scope"]
                and not r.get("revoked_at")
                for r in self.suppressions.values()
            ):
                self.suppressions[row["id"]] = row
            return "INSERT 0 1"
        if q.startswith("INSERT INTO communication_consents"):
            self.consents.append({
                "id": params[0], "organization_id": params[1],
                "channel": params[2], "address_key": params[3],
                "status": params[4], "source": params[5], "evidence": params[6],
                "entity_type": params[7], "entity_id": params[8],
                "granted_at": params[9], "revoked_at": params[10],
                "created_by": params[11], "created_at": params[12],
            })
            return "INSERT 0 1"
        if q.startswith("UPDATE communication_suppressions SET revoked_at = $1, revoked_by = $2 WHERE id = $3"):
            row = self.suppressions.get(str(params[2]))
            if row and not row.get("revoked_at"):
                row["revoked_at"] = params[0]
                row["revoked_by"] = params[1]
                return "UPDATE 1"
            return "UPDATE 0"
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
            for row in self.suppressions.values():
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
        raise AssertionError(f"Unexpected execute: {q}")


def _gov_db():
    db = GovernanceDB()
    db.organizations = {
        "org-1": {"id": "org-1", "name": "Org One", "is_approved": 1, "is_demo": 0},
        "org-2": {"id": "org-2", "name": "Org Two", "is_approved": 1, "is_demo": 0},
    }
    db.operators = {
        "op-a1": {
            "id": "op-a1", "username": "a1", "role": "admin", "organization_id": "org-1",
            "is_active": 1, "deleted_at": None, "training_required": 0,
            "training_qualified_at": None, "training_requalification_required": 0,
        },
        "op-a2": {
            "id": "op-a2", "username": "a2", "role": "admin", "organization_id": "org-2",
            "is_active": 1, "deleted_at": None, "training_required": 0,
            "training_qualified_at": None, "training_requalification_required": 0,
        },
    }
    db.leads["lead-1"] = {
        "id": "lead-1", "organization_id": "org-1", "do_not_contact": 0,
        "deleted_at": None, "email": "seller@example.com", "phone": "+13145550111",
    }
    db.buyers["buyer-1"] = {
        "id": "buyer-1", "organization_id": "org-1", "do_not_contact": 0,
        "email_subscribed": 1, "deleted_at": None, "email": "buyer@example.com",
        "phone": "+13145550222",
    }
    return db


# ─────────────────────────────────────────────────────────────────────────────
# 1. Eligibility semantics
# ─────────────────────────────────────────────────────────────────────────────

def test_eligibility_normalization_and_validation():
    db = _gov_db()
    db.buyers["buyer-nophone"] = {
        "id": "buyer-nophone", "organization_id": "org-1",
        "email": "no-phone@example.com", "phone": "", "deleted_at": None,
        "do_not_contact": 0, "email_subscribed": 1,
    }
    db.buyers["buyer-badphone"] = {
        "id": "buyer-badphone", "organization_id": "org-1",
        "email": "bad-phone@example.com", "phone": "555-0100", "deleted_at": None,
        "do_not_contact": 0, "email_subscribed": 1,
    }
    svc = CommunicationEligibilityService(db)

    async def run():
        ok = await svc.evaluate(
            channel=CHANNEL_SMS, organization_id="org-1",
            entity_type="buyer", entity_id="buyer-1", phone="+1 (314) 555-0222",
        )
        assert ok.eligible is True
        assert ok.address_key == "3145550222"

        no_phone = await svc.evaluate(
            channel=CHANNEL_SMS, organization_id="org-1",
            entity_type="buyer", entity_id="buyer-nophone",
        )
        assert no_phone.eligible is False and no_phone.reason == REASON_NO_CONTACT

        bad_phone = await svc.evaluate(
            channel=CHANNEL_SMS, organization_id="org-1",
            entity_type="buyer", entity_id="buyer-badphone",
        )
        assert bad_phone.eligible is False
        assert bad_phone.reason == REASON_NO_CONTACT or bad_phone.reason == "invalid_contact"

        bad_email = await svc.evaluate(
            channel=CHANNEL_EMAIL, email="not-an-email",
        )
        assert bad_email.eligible is False

    _run(run())


def test_deleted_inactive_and_org_isolation():
    db = _gov_db()
    db.buyers["buyer-deleted"] = {
        "id": "buyer-deleted", "organization_id": "org-1",
        "email": "gone@example.com", "deleted_at": _now(),
        "do_not_contact": 0, "email_subscribed": 1,
    }
    db.buyers["buyer-inactive"] = {
        "id": "buyer-inactive", "organization_id": "org-1",
        "email": "inactive@example.com", "deleted_at": None,
        "do_not_contact": 0, "email_subscribed": 1, "is_active": 0,
    }
    svc = CommunicationEligibilityService(db)

    async def run():
        deleted = await svc.evaluate(
            channel=CHANNEL_EMAIL, organization_id="org-1",
            entity_type="buyer", entity_id="buyer-deleted",
        )
        assert deleted.reason == REASON_DELETED

        # is_active isn't part of the SELECT row shape; pass entity explicitly.
        inactive = await svc.evaluate(
            channel=CHANNEL_EMAIL, organization_id="org-1",
            entity_type="buyer", entity_id="buyer-inactive",
            entity={"id": "buyer-inactive", "organization_id": "org-1",
                    "email": "inactive@example.com", "is_active": 0},
        )
        assert inactive.eligible is False and inactive.reason == REASON_INACTIVE

        mismatch = await svc.evaluate(
            channel=CHANNEL_EMAIL, organization_id="org-2",
            entity_type="buyer", entity_id="buyer-1",
        )
        assert mismatch.eligible is False and mismatch.reason == REASON_ORG_MISMATCH

    _run(run())


def test_duplicate_records_and_org_scoping():
    db = _gov_db()
    # Lead A and Lead B share a phone. Lead A opted out.
    db.leads["lead-a"] = {
        "id": "lead-a", "organization_id": "org-1", "do_not_contact": 1,
        "deleted_at": None, "email": "a@example.com", "phone": "+13145550111",
    }
    db.leads["lead-b"] = {
        "id": "lead-b", "organization_id": "org-1", "do_not_contact": 0,
        "deleted_at": None, "email": "b@example.com", "phone": "+13145550111",
    }
    # Same phone in another org is not affected by org-1's private record.
    db.leads["lead-c"] = {
        "id": "lead-c", "organization_id": "org-2", "do_not_contact": 0,
        "deleted_at": None, "email": "c@example.com", "phone": "+13145550111",
    }
    svc = CommunicationEligibilityService(db)

    async def run():
        dup = await svc.evaluate(
            channel=CHANNEL_SMS, organization_id="org-1",
            entity_type="prospect", entity_id="lead-b",
        )
        assert dup.eligible is False and dup.reason == REASON_DO_NOT_CONTACT
        assert dup.source == "entity:prospect"

        other_org = await svc.evaluate(
            channel=CHANNEL_SMS, organization_id="org-2",
            entity_type="prospect", entity_id="lead-c",
        )
        assert other_org.eligible is True

    _run(run())


def test_email_unsubscribe_scopes_and_transactional_policy(monkeypatch):
    db = _gov_db()
    db.buyers["buyer-2"] = {
        "id": "buyer-2", "organization_id": "org-1",
        "email": "buyer@example.com", "phone": "+13145550222",
        "do_not_contact": 0, "email_subscribed": 1, "deleted_at": None,
    }
    db.email_unsubscribes.add("buyer@example.com")
    svc = CommunicationEligibilityService(db)

    async def run():
        promo = await svc.evaluate(
            channel=CHANNEL_EMAIL, organization_id="org-1",
            entity_type="buyer", entity_id="buyer-1",
        )
        assert promo.eligible is False and promo.reason == REASON_UNSUBSCRIBED

        # Transactional mail preserves legitimate workflows after marketing
        # unsubscribe.
        txn = await svc.evaluate(
            channel=CHANNEL_EMAIL, purpose=PURPOSE_TRANSACTIONAL,
            organization_id="org-1", entity_type="buyer", entity_id="buyer-1",
        )
        assert txn.eligible is True

        # Configurable stricter policy flips transactional to blocked.
        monkeypatch.setenv("COMMUNICATION_ENFORCE_MARKETING_SUPPRESSION_ON_TRANSACTIONAL", "1")
        enforced = await svc.evaluate(
            channel=CHANNEL_EMAIL, purpose=PURPOSE_TRANSACTIONAL,
            organization_id="org-1", entity_type="buyer", entity_id="buyer-1",
        )
        assert enforced.eligible is False

    _run(run())


def test_hard_suppression_blocks_transactional_but_internal_bypasses():
    db = _gov_db()
    svc = CommunicationEligibilityService(db)

    async def run():
        stored = await svc.record_suppression(
            channel=CHANNEL_EMAIL, address="Buyer@Example.com",
            reason="manual_dnc", source="admin_manual",
            scope=SCOPE_ALL, organization_id="org-1",
        )
        assert stored is not None
        assert stored["address_key"] == "buyer@example.com"

        # Idempotent duplicate record returns the existing row.
        again = await svc.record_suppression(
            channel=CHANNEL_EMAIL, address="buyer@example.com",
            reason="manual_dnc", source="admin_manual",
            scope=SCOPE_ALL, organization_id="org-1",
        )
        assert again["already_existed"] is True
        assert len(db.suppressions) == 1
        row = next(iter(db.suppressions.values()))
        assert row["reason"] == "manual_dnc"
        assert row["source"] == "admin_manual"
        assert row["created_at"]

        for purpose, expected in (
            (PURPOSE_PROMOTIONAL, False),
            (PURPOSE_TRANSACTIONAL, False),
            (PURPOSE_INTERNAL, True),
        ):
            decision = await svc.evaluate(
                channel=CHANNEL_EMAIL, purpose=purpose,
                organization_id="org-1", entity_type="buyer", entity_id="buyer-1",
            )
            assert decision.eligible is expected
            if not expected:
                assert decision.reason == REASON_SUPPRESSED
                assert decision.source == "admin_manual"
                assert decision.suppression_reason == "manual_dnc"

    _run(run())


def test_hard_suppression_upgrades_existing_marketing_suppression():
    db = _gov_db()
    svc = CommunicationEligibilityService(db)

    async def run():
        first = await svc.record_suppression(
            channel=CHANNEL_EMAIL, address="buyer@example.com",
            reason="email_unsubscribe", source="email_unsubscribe",
            scope=SCOPE_MARKETING, organization_id="org-1",
        )
        # Transactional mail is still allowed under a marketing-only rule.
        txn = await svc.evaluate(
            channel=CHANNEL_EMAIL, purpose=PURPOSE_TRANSACTIONAL,
            organization_id="org-1", entity_type="buyer", entity_id="buyer-1",
        )
        assert txn.eligible is True

        # Recording a hard suppression promotes the active row.
        second = await svc.record_suppression(
            channel=CHANNEL_EMAIL, address="buyer@example.com",
            reason="manual_dnc", source="admin_manual",
            scope=SCOPE_ALL, organization_id="org-1",
        )
        assert second["already_existed"] is True
        assert second["id"] == first["id"]
        assert db.suppressions[first["id"]]["scope"] == "all"
        # Protected opt-out provenance must never be rewritten into an
        # administratively revocable category by a later generic write.
        assert db.suppressions[first["id"]]["reason"] == "email_unsubscribe"
        assert db.suppressions[first["id"]]["source"] == "email_unsubscribe"

        txn_after = await svc.evaluate(
            channel=CHANNEL_EMAIL, purpose=PURPOSE_TRANSACTIONAL,
            organization_id="org-1", entity_type="buyer", entity_id="buyer-1",
        )
        assert txn_after.eligible is False

    _run(run())


def test_consent_evidence_is_separate_from_contact_data(monkeypatch):
    db = _gov_db()
    svc = CommunicationEligibilityService(db)
    monkeypatch.setenv("COMMUNICATION_CONSENT_REQUIRED_CHANNELS", "sms")

    async def run():
        # A contact row exists with a phone number, but no consent evidence:
        # a skip-traced/imported record must not be treated as consented.
        assert db.consents == []
        blocked = await svc.evaluate(
            channel=CHANNEL_SMS, organization_id="org-1",
            entity_type="prospect", entity_id="lead-1",
        )
        assert blocked.eligible is False
        assert blocked.reason == REASON_CONSENT_REQUIRED

        granted = await svc.record_consent(
            channel=CHANNEL_SMS, address="+13145550111", status="granted",
            source="sms_start_keyword", evidence="START", organization_id="org-1",
        )
        assert granted is not None
        eligible = await svc.evaluate(
            channel=CHANNEL_SMS, organization_id="org-1",
            entity_type="prospect", entity_id="lead-1",
        )
        assert eligible.eligible is True

        await svc.record_consent(
            channel=CHANNEL_SMS, address="+13145550111", status="revoked",
            source="sms_stop_keyword", evidence="STOP", organization_id="org-1",
        )
        revoked = await svc.evaluate(
            channel=CHANNEL_SMS, organization_id="org-1",
            entity_type="prospect", entity_id="lead-1",
        )
        assert revoked.eligible is False
        assert revoked.reason in (REASON_CONSENT_REVOKED, REASON_SUPPRESSED)

    _run(run())


def test_campaign_restrictions():
    db = _gov_db()
    svc = CommunicationEligibilityService(db)

    async def run():
        paused = await svc.evaluate(
            channel=CHANNEL_EMAIL, organization_id="org-1",
            entity_type="buyer", entity_id="buyer-1",
            campaign={"status": "paused", "organization_id": "org-1"},
        )
        assert paused.eligible is False and paused.reason == REASON_CAMPAIGN_RESTRICTED

        wrong_audience = await svc.evaluate(
            channel=CHANNEL_EMAIL, organization_id="org-1",
            entity_type="buyer", entity_id="buyer-1",
            campaign={"status": "active", "allowed_entity_types": ["agent"]},
        )
        assert wrong_audience.reason == REASON_CAMPAIGN_RESTRICTED

        test_mode = await svc.evaluate(
            channel=CHANNEL_EMAIL, organization_id="org-1",
            entity_type="buyer", entity_id="buyer-1",
            campaign={"status": "active", "test_mode": True},
        )
        assert test_mode.reason == REASON_CAMPAIGN_RESTRICTED

        allowed_test = await svc.evaluate(
            channel=CHANNEL_EMAIL, organization_id="org-1",
            entity_type="buyer", entity_id="buyer-1",
            campaign={"status": "active", "test_mode": True},
            is_test=True,
        )
        assert allowed_test.eligible is True

    _run(run())


def test_safe_public_shape_and_masking():
    db = _gov_db()
    svc = CommunicationService(db)

    async def run():
        result = await svc.evaluate_for_user(
            {"organization_id": "org-1", "username": "admin"},
            channel=CHANNEL_EMAIL, entity_type="buyer", entity_id="buyer-1",
        )
        assert set(result.keys()) == {"eligible", "reason", "message"}
        assert "buyer@example.com" not in str(result)
        assert mask_address("buyer@example.com") == "b***@example.com"
        assert mask_address("3145550222") == "***-***-0222"

        policy = CommunicationService.policy_info()
        assert policy["consent_required_channels"] == []
        assert policy["outstanding_decisions"]

        db.email_unsubscribes.add("seller@example.com")
        denied = await svc.evaluate_for_user(
            {"organization_id": "org-1", "username": "admin"},
            channel=CHANNEL_EMAIL, entity_type="prospect", entity_id="lead-1",
        )
        assert denied["eligible"] is False
        assert denied["reason"] == REASON_UNSUBSCRIBED
        assert "seller@example.com" not in denied["message"]

    _run(run())


# ─────────────────────────────────────────────────────────────────────────────
# 2. Organization isolation for suppression records
# ─────────────────────────────────────────────────────────────────────────────

def test_org_cannot_view_or_revoke_another_orgs_suppression():
    db = _gov_db()
    svc = CommunicationService(db)
    org1 = {"sub": "a1", "username": "a1", "role": "admin", "organization_id": "org-1",
            "operator_id": "op-a1"}
    org2 = {"sub": "a2", "username": "a2", "role": "admin", "organization_id": "org-2",
            "operator_id": "op-a2"}

    async def run():
        created = await svc.create_suppression(org1, {
            "channel": "email", "scope": "all", "email": "private@example.com",
            "reason": "administrative cleanup", "source": "admin_manual",
        })
        assert created["masked_address"] == "p***@example.com"

        listed_org1 = await svc.list_suppressions("org-1")
        listed_org2 = await svc.list_suppressions("org-2")
        assert [r["id"] for r in listed_org1] == [created["id"]]
        assert listed_org2 == []

        # Org 2 cannot revoke org 1's private suppression.
        with pytest.raises(CommunicationGovernanceError) as exc:
            await svc.revoke_suppression(org2, created["id"], reason="cleanup")
        assert exc.value.status_code == 404
        assert not db.suppressions[created["id"]].get("revoked_at")

        # Org 2 cannot reference org 1's private entity either.
        with pytest.raises(CommunicationGovernanceError) as exc2:
            await svc.create_suppression(org2, {
                "channel": "email", "entity_type": "buyer", "entity_id": "buyer-1",
                "reason": "tamper",
            })
        assert exc2.value.status_code == 404

        # Org 1 can revoke its own record; the row is preserved for audit.
        revoked = await svc.revoke_suppression(
            org1, created["id"], reason="administrative cleanup"
        )
        assert revoked["id"] == created["id"]
        assert revoked["revoked"] is True
        assert revoked["revoked_by_operator_id"] == "op-a1"
        assert revoked["revocation_reason"] == "administrative cleanup"
        row = db.suppressions[created["id"]]
        assert row["revoked_at"] and row["revoked_by"] == "a1"

    _run(run())


def test_shared_pool_suppression_is_global_and_platform_managed():
    db = _gov_db()
    db.buyers["shared-buyer"] = {
        "id": "shared-buyer", "organization_id": None,
        "email": "shared@example.com", "phone": "+13145550333",
        "do_not_contact": 0, "email_subscribed": 1, "deleted_at": None,
    }
    svc = CommunicationService(db)
    org1 = {"sub": "a1", "username": "a1", "role": "admin", "organization_id": "org-1",
            "operator_id": "op-a1"}
    org2 = {"sub": "a2", "username": "a2", "role": "admin", "organization_id": "org-2",
            "operator_id": "op-a2"}
    platform = {"sub": "root", "username": "root", "role": "admin", "organization_id": None}

    async def run():
        created = await svc.create_suppression(org1, {
            "channel": "email", "entity_type": "buyer", "entity_id": "shared-buyer",
            "reason": "shared_opt_out",
        })
        row = db.suppressions[created["id"]]
        assert row["organization_id"] is None  # applies to the shared pool

        # Both organizations see the shared suppression, but a single org admin
        # cannot revoke the global/shared record.
        assert any(r["id"] == created["id"] for r in await svc.list_suppressions("org-2"))
        with pytest.raises(CommunicationGovernanceError) as exc:
            await svc.revoke_suppression(org2, created["id"], reason="cleanup")
        assert exc.value.status_code == 403

        # Phase 5F.1A: a NULL-organization "platform" actor no longer carries
        # implicit global authority; global revocation fails closed until an
        # explicit capability is introduced (5F.1B). The global suppression
        # remains enforced and unrevoked.
        with pytest.raises(CommunicationGovernanceError) as platform_exc:
            await svc.revoke_suppression(platform, created["id"], reason="cleanup")
        assert platform_exc.value.status_code == 403
        assert db.suppressions[created["id"]]["revoked_at"] is None
        assert db.suppressions[created["id"]]["organization_id"] is None

    _run(run())


def test_suppression_cannot_be_created_for_other_org_entity():
    db = _gov_db()
    svc = CommunicationService(db)
    org2 = {"sub": "a2", "username": "a2", "role": "admin", "organization_id": "org-2"}

    async def run():
        with pytest.raises(CommunicationGovernanceError) as exc:
            await svc.create_suppression(org2, {
                "channel": "email", "entity_type": "buyer", "entity_id": "buyer-1",
                "reason": "tamper",
            })
        assert exc.value.status_code == 404
        assert db.suppressions == {}

    _run(run())


# ─────────────────────────────────────────────────────────────────────────────
# 3. Buyer blast: opt-out between queue/approval and dispatch
# ─────────────────────────────────────────────────────────────────────────────

def _make_worker_db():
    db = WorkerDB()
    _seed_markets(db)
    _seed_lead(db)
    return db


def _attach_fake_resend(monkeypatch):
    from buyers import tasks as buyer_tasks

    sent: list[str] = []

    class _FakeResend:
        async def send_html(self, **kwargs):
            sent.append(kwargs["to_email"])
            return {"id": "email-1"}

    class _FakeStorage:
        async def get_object(self, key):
            return b"%PDF"

    monkeypatch.setattr(buyer_tasks, "_resend", lambda: _FakeResend())
    monkeypatch.setattr(buyer_tasks, "_storage", lambda: _FakeStorage())
    return sent


def test_buyer_unsubscribing_between_queue_and_approval_is_not_sent(monkeypatch):
    from buyers.service import BuyerService
    from buyers.tasks import _process as process_blast_conn

    async def run():
        db = _make_worker_db()
        service = BuyerService(db)
        await service.update_distribution(
            "lead-1",
            {"buyer_asking_price": 16000000, "property_description": "Deal"},
            organization_id="org-1",
        )
        queued = await service.enqueue_blast("lead-1", organization_id="org-1")
        assert db.blast_queue[queued["blast_id"]]["recipient_count"] == 2

        # Buyer unsubscribes AFTER the blast was queued but BEFORE approval.
        db.buyers["b-nashville"]["email_subscribed"] = 0
        await service.approve_blast(queued["blast_id"], organization_id="org-1")

        sent = _attach_fake_resend(monkeypatch)
        await process_blast_conn(queued["blast_id"], conn=db)

        assert sent == ["tn@example.com"]
        queue_row = db.blast_queue[queued["blast_id"]]
        assert queue_row["status"] == "completed"
        assert queue_row["sent_count"] == 1
        assert queue_row["suppressed_count"] == 1
        statuses = {
            r["email"]: r for r in db.blast_recipients.values()
        }
        assert statuses["nash@example.com"]["status"] == "suppressed"
        assert statuses["nash@example.com"]["suppressed_at"]
        assert statuses["nash@example.com"]["suppressed_reason"] == "unsubscribed"
        assert statuses["tn@example.com"]["status"] == "sent"

    _run(run())


def test_recipient_opting_out_after_approval_before_dispatch_is_excluded(monkeypatch):
    from buyers.service import BuyerService
    from buyers.tasks import _process as process_blast_conn
    from communications.eligibility import CommunicationEligibilityService

    async def run():
        db = _make_worker_db()
        service = BuyerService(db)
        await service.update_distribution(
            "lead-1",
            {"buyer_asking_price": 16000000, "property_description": "Deal"},
            organization_id="org-1",
        )
        queued = await service.enqueue_blast("lead-1", organization_id="org-1")
        await service.approve_blast(queued["blast_id"], organization_id="org-1")

        # Opt-out arrives AFTER approval, right before dispatch.
        await CommunicationEligibilityService(db).record_suppression(
            channel=CHANNEL_EMAIL,
            address="nash@example.com",
            reason="email_unsubscribe",
            source="email_unsubscribe",
            scope=SCOPE_MARKETING,
            organization_id=None,
        )

        sent = _attach_fake_resend(monkeypatch)
        await process_blast_conn(queued["blast_id"], conn=db)

        assert sent == ["tn@example.com"]
        nash = next(r for r in db.blast_recipients.values() if r["email"] == "nash@example.com")
        assert nash["status"] == "suppressed"
        assert nash["suppressed_reason"] == "email_unsubscribe"
        assert db.blast_queue[queued["blast_id"]]["suppressed_count"] == 1

    _run(run())


# ─────────────────────────────────────────────────────────────────────────────
# 4. Marketing broadcast: opt-out after queue before dispatch
# ─────────────────────────────────────────────────────────────────────────────

def test_marketing_send_rechecks_eligibility_at_dispatch(monkeypatch):
    db = MarketingFakeDB()
    db.add_buyer("b1", email="b1@x.com", markets=[{"city": "Dallas", "state": "TX"}])
    db.add_buyer("b2", email="b2@x.com", markets=[{"city": "Dallas", "state": "TX"}])
    svc = MarketingService(db)
    entry = _run(svc.create_entry(
        "buyer_broadcast", organization_id="org-1",
        market_city="Dallas", market_state="TX",
    ))
    _run(svc.store_document(entry["id"], "f.pdf", "application/pdf", b"%PDF x", "org-1"))
    queued = _run(svc.queue_send(entry["id"], "buyer", organization_id="org-1"))
    assert queued["queued_count"] == 2

    # Buyer unsubscribes after queue creation (recorded in unsubscribe table +
    # buyer flag + central suppression).
    _run(svc.record_unsubscribe("b1@x.com", reason="user_request"))

    sent: list[str] = []

    async def fake_send_html(self, **kwargs):
        sent.append(kwargs["to_email"])
        return {"mock": True}

    monkeypatch.setattr(ResendService, "send_html", fake_send_html)
    result = _run(svc.process_entry_sends(entry["id"]))

    assert result == {"sent": 1, "failed": 0, "suppressed": 1}
    assert sent == ["b2@x.com"]
    skipped = next(r for r in db.sends.values() if r["recipient_email"] == "b1@x.com")
    assert skipped["status"] == "skipped"
    assert skipped["suppressed_at"]
    assert skipped["suppressed_reason"] == "unsubscribed"
    sent_row = next(r for r in db.sends.values() if r["recipient_email"] == "b2@x.com")
    assert sent_row["status"] == "sent"


def test_marketing_duplicate_buyer_email_cannot_bypass_suppression():
    db = MarketingFakeDB()
    db.add_buyer("b1", email="dup@x.com", markets=[{"city": "Dallas", "state": "TX"}])
    db.add_buyer("b2", email="dup@x.com", markets=[{"city": "Dallas", "state": "TX"}])
    db.buyers["b1"]["email_subscribed"] = 0
    svc = MarketingService(db)
    entry = _run(svc.create_entry(
        "buyer_broadcast", organization_id="org-1",
        market_city="Dallas", market_state="TX",
    ))
    _run(svc.store_document(entry["id"], "f.pdf", "application/pdf", b"%PDF x", "org-1"))
    queued = _run(svc.queue_send(entry["id"], "buyer", organization_id="org-1"))
    assert queued["queued_count"] == 0
    assert queued["suppressed_count"] == 1
    assert queued["skipped"][0]["reason"] == "unsubscribed"
    assert queued["skipped"][0]["email"] == "dup@x.com"


# ─────────────────────────────────────────────────────────────────────────────
# 5. SMS re-import, duplicate records, batch reporting, opt-out persistence
# ─────────────────────────────────────────────────────────────────────────────

def test_suppressed_phone_remains_suppressed_after_reimport():
    db = SmsMockDB()
    db.add_lead("lead-1", "Original Owner", "+13145550111", org="org-1", do_not_contact=0)
    db.conversations["conv-1"] = {
        "id": "conv-1", "organization_id": "org-1", "entity_kind": "prospect",
        "entity_id": "lead-1", "contact_phone": "+13145550111", "contact_name": "Original Owner",
        "status": "open", "opted_out_at": None, "opted_in_at": None,
        "last_message_at": _now(), "created_at": _now(), "deleted_at": None,
    }
    svc = SmsService(db)

    async def run():
        # Inbound STOP records a persistent suppression keyed by the phone.
        await svc._apply_opt_out(
            "prospect", "lead-1", "conv-1", _now(),
            from_number="+13145550111", organization_id="org-1", keyword="STOP",
        )
        assert len(db.communication_suppressions) == 2  # sms + call
        assert all(r["reason"] == "sms_opt_out" for r in db.communication_suppressions)
        assert all(r["source"] == "sms_inbound" for r in db.communication_suppressions)
        assert len(db.communication_consents) == 1
        assert db.communication_consents[0]["status"] == "revoked"

        # Reimport creates a brand-new lead row with do_not_contact=0.
        db.add_lead("lead-reimport", "Fresh Import", "+13145550111", org="org-1", do_not_contact=0)
        user = {"role": "admin", "username": "alice", "organization_id": "org-1"}
        with pytest.raises(SmsOptedOut) as exc:
            await svc.send_message(
                kind="prospect", entity_id="lead-reimport", body="Hello",
                operator_id="alice", organization_id="org-1",
            )
        assert "opted out" in str(exc.value).lower() or "suppressed" in str(exc.value).lower()
        assert db.messages == []

        # The suppression also blocks calls to the reimported record and any
        # rotating outbound phone number (suppression is recipient-keyed).
        eligibility = CommunicationEligibilityService(db)
        call = await eligibility.evaluate(
            channel=CHANNEL_CALL, organization_id="org-1",
            entity_type="prospect", entity_id="lead-reimport",
        )
        assert call.eligible is False

    _run(run())


def test_sms_batch_reports_suppressed_recipients():
    db = SmsMockDB()
    db.add_lead("lead-dnc", "Opted Out", "+13145550111", org="org-1", do_not_contact=1)
    db.add_lead("lead-dup", "Duplicate", "+13145550111", org="org-1", do_not_contact=0)
    db.add_lead("lead-sup", "Suppressed", "+13145550222", org="org-1", do_not_contact=0)
    db.add_lead("lead-ok", "Eligible", "+13145550333", org="org-1", do_not_contact=0)
    db.communication_suppressions.append({
        "id": "sup-1", "organization_id": "org-1", "organization_scope": "org-1",
        "channel": "all", "scope": "all", "address_key": "3145550222",
        "reason": "manual_dnc", "source": "admin_manual",
        "source_entity_type": None, "source_entity_id": None,
        "created_by": "admin", "created_at": _now(), "expires_at": None,
        "revoked_at": None, "revoked_by": None,
    })
    svc = SmsService(db)
    user = {"role": "admin", "username": "alice", "organization_id": "org-1"}

    async def run():
        result = await svc.send_batch(
            template_key=None, body="Hello there",
            recipients=[
                {"kind": "prospect", "entity_id": "lead-dnc"},
                {"kind": "prospect", "entity_id": "lead-dup"},
                {"kind": "prospect", "entity_id": "lead-sup"},
                {"kind": "prospect", "entity_id": "lead-ok"},
            ],
            user=user, background_tasks=None,
        )
        assert result.queued_count == 1
        assert result.skipped_count == 3
        assert result.suppressed_count == 3
        reasons = {item["entity_id"]: item["reason"] for item in result.skipped}
        assert reasons["lead-dnc"] == "dnc"
        assert reasons["lead-dup"] == "dnc"       # duplicate record cannot bypass
        assert reasons["lead-sup"] == "suppressed"  # central suppression outcome

    _run(run())


def test_rotating_caller_ids_never_bypass_suppression(monkeypatch):
    monkeypatch.setenv("TWILIO_CALLER_IDS", "+15550001111,+15550002222")
    monkeypatch.setenv("TWILIO_ACCOUNT_SID", "")
    monkeypatch.setenv("TWILIO_AUTH_TOKEN", "")
    monkeypatch.setenv("TWILIO_MESSAGING_SERVICE_SID", "")
    db = SmsMockDB()
    db.add_lead("lead-a", "A", "+13145550111", org="org-1")
    db.add_lead("lead-b", "B", "+13145550111", org="org-1")
    db.communication_suppressions.append({
        "id": "sup-phone", "organization_id": None, "organization_scope": "",
        "channel": "all", "scope": "all", "address_key": "3145550111",
        "reason": "sms_opt_out", "source": "sms_inbound",
        "source_entity_type": "prospect", "source_entity_id": "lead-a",
        "created_by": "twilio_inbound", "created_at": _now(), "expires_at": None,
        "revoked_at": None, "revoked_by": None,
    })
    service = CallService(db)

    async def run():
        for lead_id in ("lead-a", "lead-b"):
            xml = await service.prepare_outbound_call(
                lead_id=lead_id, agent_id=None, to_number=None,
                operator_id=None, call_sid=None,
            )
            assert xml == DNC_BLOCKED_TWIML
            assert "<Conference" not in xml

    _run(run())


# ─────────────────────────────────────────────────────────────────────────────
# 6. Configurable policy + migration
# ─────────────────────────────────────────────────────────────────────────────

def test_policy_info_reflects_environment(monkeypatch):
    monkeypatch.setenv("COMMUNICATION_CONSENT_REQUIRED_CHANNELS", "sms,email:promotional")
    monkeypatch.setenv("COMMUNICATION_ENFORCE_MARKETING_SUPPRESSION_ON_TRANSACTIONAL", "true")
    info = CommunicationService.policy_info()
    assert info["consent_required_channels"] == ["email", "sms"]
    assert info["enforce_marketing_suppression_on_transactional"] is True
    assert any(d["key"] == "quiet_hours" for d in info["outstanding_decisions"])


def test_migration_077_declares_central_tables_and_backfill():
    import importlib.util
    import os

    path = os.path.join(
        os.path.dirname(os.path.abspath(__file__)),
        "db", "migrations", "077_communication_eligibility.py",
    )
    spec = importlib.util.spec_from_file_location("m077_communication_eligibility", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)

    assert module.MIGRATION_VERSION == 77
    assert module.MIGRATION_NAME == "communication_eligibility"
    sql = "\n".join(module.get_migration_sql())
    assert "CREATE TABLE IF NOT EXISTS communication_suppressions" in sql
    assert "CREATE TABLE IF NOT EXISTS communication_consents" in sql
    assert "blast_recipients_status_check" in sql
    assert "suppressed_count" in sql
    assert "failed_count" in sql
    assert "do_not_contact" in sql
    assert "email_unsubscribes" in sql
    assert "sms_conversations" in sql
    assert "ON CONFLICT DO NOTHING" in sql


def test_revoke_suppression_by_address_binds_every_placeholder():
    """Postgres rejects queries with unbound/duplicate $n placeholders — the
    fake DB does not, so assert the SQL arity explicitly (regression for the
    public resubscribe 500)."""
    import re

    class ArityDB:
        def __init__(self):
            self.calls = []

        async def execute(self, query, *params):
            nums = sorted({int(n) for n in re.findall(r"\$(\d+)", query)})
            assert nums == list(range(1, len(params) + 1)), (query, params)
            self.calls.append((query, params))
            return "UPDATE 1"

    db = ArityDB()
    svc = CommunicationEligibilityService(db)
    assert _run(svc.revoke_suppression_by_address(
        address="a@example.com", channels=(CHANNEL_EMAIL,),
        organization_id=None, revoked_by="resubscribe",
    )) == 1
    assert _run(svc.revoke_suppression_by_address(
        address="a@example.com", channels=(CHANNEL_EMAIL, CHANNEL_SMS),
        organization_id="org-1", revoked_by="admin",
    )) == 1
    assert len(db.calls) == 2

