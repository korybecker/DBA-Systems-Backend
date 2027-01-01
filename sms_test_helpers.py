"""
backend/sms_test_helpers.py

Shared in-memory asyncpg stand-in for the SMS service / webhook / DNC tests.

Models the rows the SmsService touches: agents, leads, buyers, operators,
sms_conversations, sms_messages, sms_conversation_reads, and message_logs.
Query emulation matches on normalized SQL fragments (the same convention as
test_notifications.py / test_billing.py), so the tests run without Postgres
while still exercising the service's real SQL strings.

Not collected by pytest (no test_ prefix); imported by the test files.
"""

import re
import uuid
from datetime import datetime, timezone

import bcrypt


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()


def _hash(password: str) -> str:
    return bcrypt.hashpw(password.encode(), bcrypt.gensalt()).decode()


def _norm(q: str) -> str:
    return " ".join(q.split())


def _digits_key(phone: str) -> str | None:
    digits = re.sub(r"\D", "", phone or "")
    return digits[-10:] if len(digits) >= 10 else None


class _Txn:
    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        return False


class MockDB:
    """In-memory asyncpg stand-in with acquire()/transaction() support."""

    def __init__(self):
        self.operators: dict[str, dict] = {}
        self.agents: dict[str, dict] = {}
        self.leads: dict[str, dict] = {}
        self.buyers: dict[str, dict] = {}
        self.campaign_lists: dict[str, dict] = {}
        self.conversations: dict[str, dict] = {}
        self.messages: list[dict] = []
        self.reads: dict[tuple[str, str], str] = {}
        self.call_logs: list[dict] = []
        self.message_logs: list[dict] = []
        self.sms_templates: dict[str, dict] = {}
        self.sms_message_media: list[dict] = []
        self.sms_media_uploads: dict[str, dict] = {}
        self.communication_suppressions: list[dict] = []
        self.communication_consents: list[dict] = []
        self.organizations: dict[str, dict] = {}
        self.organization_communication_numbers: list[dict] = []
        self.communication_intake_exceptions: list[dict] = []
        self.communication_obligations: dict[str, dict] = {}
        self.communication_obligation_sources: list[dict] = []
        self.communication_obligation_events: list[dict] = []
        self.contact_phone_associations: list[dict] = []
        self.contact_phone_classifications: list[dict] = []
        self.sms_batches: dict[str, dict] = {}
        self.sms_batch_recipients: list[dict] = []
        self.sms_message_status_events: list[dict] = []
        self.sms_conversation_identity_history: list[dict] = []
        self.sms_conversation_assignment_history: list[dict] = []
        self.contact_meaningful_interactions: list[dict] = []

    def _ensure_org(self, org):
        if org and org not in self.organizations:
            self.organizations[org] = {
                "id": org, "is_demo": 0, "is_approved": 1, "name": org,
            }

    # â”€â”€ seed helpers â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€

    def add_operator(self, op_id, username, role="admin", org=None,
                     prospect_access=1, agent_access=1, buyer_access=0,
                     password="Password123!"):
        self._ensure_org(org)
        self.operators[op_id] = {
            "id": op_id, "username": username, "role": role,
            "organization_id": org, "is_active": 1, "deleted_at": None,
            "first_name": "Test", "last_name": "User",
            "email": f"{username}@example.com", "password_hash": _hash(password),
            "created_at": _now(), "manager_id": None,
            "prospect_dialer_access": prospect_access,
            "agent_dialer_access": agent_access,
            "buyer_dialer_access": buyer_access,
        }

    def add_agent(self, agent_id, full_name, phone, org=None, do_not_contact=0,
                  last_contacted_at=None, list_id=None, phone_type=None,
                  phone_secondary=None, brokerage=None, created_at=None,
                  owner_operator_id=None, assigned_representative_id=None):
        self._ensure_org(org)
        self.agents[agent_id] = {
            "id": agent_id, "full_name": full_name, "phone": phone,
            "phone_secondary": phone_secondary, "phone_type": phone_type,
            "brokerage": brokerage,
            "email": f"{agent_id}@example.com", "organization_id": org,
            "do_not_contact": do_not_contact, "deleted_at": None,
            "last_contacted_at": last_contacted_at,
            "updated_at": _now(), "connection_status": "Cold",
            "created_at": created_at or _now(),
            "list_id": list_id,
            "phone_key": _digits_key(phone),
            "owner_operator_id": owner_operator_id,
        }

    def add_call_log(self, agent_id, created_at, duration=0,
                     direction="outbound", lead_id=None):
        self.call_logs.append({
            "id": str(uuid.uuid4()), "agent_id": agent_id,
            "lead_id": lead_id, "direction": direction,
            "created_at": created_at, "duration": duration,
        })

    def add_lead(self, lead_id, owner_name, owner_phone, address=None,
                 org=None, do_not_contact=0, agent_id=None, created_at=None,
                 list_id=None, lead_source=None, assigned_representative_id=None,
                 potential_contacts=None):
        self._ensure_org(org)
        self.leads[lead_id] = {
            "id": lead_id, "owner_name": owner_name, "owner_phone": owner_phone,
            "owner_phone_key": _digits_key(owner_phone),
            "address": address or "123 Main St, Nashville, TN 37201",
            "organization_id": org, "do_not_contact": do_not_contact,
            "agent_id": agent_id, "deleted_at": None,
            "last_contacted_at": None, "updated_at": _now(),
            "created_at": created_at or _now(),
            "list_id": list_id, "lead_source": lead_source,
            "assigned_representative_id": assigned_representative_id,
            "potential_contacts": potential_contacts,
        }

    def add_buyer(self, buyer_id, full_name, phone, org=None, do_not_contact=0,
                  markets=None, assigned_representative_id=None):
        self._ensure_org(org)
        self.buyers[buyer_id] = {
            "id": buyer_id, "full_name": full_name, "phone": phone,
            "phone_key": _digits_key(phone),
            "email": f"{buyer_id}@example.com", "organization_id": org,
            "do_not_contact": do_not_contact, "deleted_at": None,
            "updated_at": _now(), "markets": markets or [],
            "assigned_representative_id": assigned_representative_id,
        }

    def add_campaign_list(self, list_id, name=None, org=None,
                          last_texted_at=None):
        self.campaign_lists[list_id] = {
            "id": list_id, "name": name or list_id.replace("-", " ").title(),
            "created_at": _now(), "list_type": "PROSPECT",
            "organization_id": org, "deleted_at": None,
            "last_texted_at": last_texted_at,
        }

    def add_conversation(self, conv_id, org, kind, entity_id, phone,
                         name=None, status="open"):
        now = _now()
        self.conversations[conv_id] = {
            "id": conv_id, "organization_id": org, "entity_kind": kind,
            "entity_id": entity_id, "contact_phone": phone,
            "contact_name": name, "status": status, "opted_out_at": None,
            "opted_in_at": None, "last_message_at": now, "created_at": now,
            "deleted_at": None,
        }
        return conv_id

    def add_message(self, conv_id, direction, body, status="sent",
                    message_sid=None, operator_id=None, created_at=None,
                    is_batch=0):
        mid = str(uuid.uuid4())
        self.messages.append({
            "id": mid, "conversation_id": conv_id, "direction": direction,
            "body": body, "status": status, "message_sid": message_sid,
            "operator_id": operator_id, "created_at": created_at or _now(),
            "num_media": 0, "is_batch": int(is_batch),
        })
        return mid

    def add_media_upload(self, upload_id, org, r2_key, content_type,
                         byte_size, filename=None, created_by=None):
        """Seed one staged outbound upload row."""
        self.sms_media_uploads[upload_id] = {
            "id": upload_id, "organization_id": org, "r2_key": r2_key,
            "content_type": content_type, "byte_size": byte_size,
            "filename": filename, "created_by": created_by,
            "created_at": _now(),
        }
        return upload_id

    def add_sms_template(self, template_key, label, audience, body,
                         org=None, is_active=1, deleted_at=None, version=1,
                         template_id=None):
        """Seed one sms_templates row (global when org is None)."""
        tid = template_id or (
            f"tpl_{template_key}" if org is None else f"tpl_{org}_{template_key}"
        )
        now = _now()
        self.sms_templates[tid] = {
            "id": tid, "organization_id": org, "template_key": template_key,
            "label": label, "audience": audience, "body": body,
            "version": version, "is_active": is_active, "created_by": None,
            "created_at": now, "updated_at": now, "deleted_at": deleted_at,
        }
        return tid

    def _resolve_template(self, template_key, org):
        """Org row shadows the global row of the same key (active only)."""
        candidates = [
            r for r in self.sms_templates.values()
            if r["template_key"] == template_key and not r.get("deleted_at")
            and r.get("is_active")
            and (r["organization_id"] is None or r["organization_id"] == org)
        ]
        candidates.sort(key=lambda r: (r["organization_id"] is None, -(r.get("version") or 1)))
        return dict(candidates[0]) if candidates else None

    # ── helpers for tests ───────────────────────────────────────────────────

    def _messages_for(self, conv_id: str) -> list[dict]:
        return [dict(m) for m in self.messages if m["conversation_id"] == conv_id]

    def _unread_count(self, conv_id: str, operator_id: str) -> int:
        cursor = self.reads.get((conv_id, operator_id))
        return sum(
            1 for m in self.messages
            if m["conversation_id"] == conv_id and m["direction"] == "inbound"
            and (cursor is None or m["created_at"] > cursor)
        )

    # ── query emulation ─────────────────────────────────────────────────────

    async def fetchrow(self, query, *params):
        q = _norm(query)
        if q.startswith("SELECT m.created_at, m.conversation_id, c.entity_kind FROM sms_messages m JOIN sms_conversations c ON c.id = m.conversation_id WHERE m.id = $1"):
            msg = next((m for m in self.messages if m["id"] == str(params[0])), None)
            if msg is None:
                return None
            conv = self.conversations.get(msg["conversation_id"])
            if not conv:
                return None
            return {"created_at": msg.get("created_at"), "conversation_id": conv["id"], "entity_kind": conv.get("entity_kind")}
        # ── Phase 2E organization / discovery helpers ────────────────────
        if q.startswith("SELECT n.organization_id FROM organization_communication_numbers n"):
            return None
        if q.startswith("SELECT id FROM organizations WHERE COALESCE(is_demo, 0) = 0"):
            rows = [
                {"id": o["id"]} for o in self.organizations.values()
                if not o.get("is_demo") and o.get("is_approved", 1)
                and not str(o["id"]).startswith("training-sandbox-")
            ]
            return rows[0] if len(rows) == 1 else None
        if "FROM communication_intake_exceptions" in q and q.startswith("SELECT id"):
            if len(params) > 0:
                sid = params[0]
                for row in reversed(self.communication_intake_exceptions):
                    if row.get("provider_sid") == sid:
                        return dict(row)
            return None
        if q.startswith("SELECT id FROM operators WHERE LOWER(username) = LOWER($1)"):
            for op in self.operators.values():
                if (op.get("username") or "").lower() == str(params[0] or "").lower() and not op.get("deleted_at"):
                    if len(params) < 2 or not params[1] or op.get("organization_id") == params[1]:
                        return {"id": op["id"]}
            return None
        if q.startswith("SELECT COALESCE(CASE WHEN c.assigned_operator_id IS NOT NULL"):
            conv = self.conversations.get(str(params[0]))
            if not conv:
                return None

            def active(op_id):
                op = self.operators.get(str(op_id)) if op_id else None
                return op_id if op and not op.get("deleted_at") and op.get("is_active", 1) else None

            eff = active(conv.get("assigned_operator_id"))
            if not eff and conv.get("entity_kind") == "agent":
                eff = active((self.agents.get(conv.get("entity_id")) or {}).get("owner_operator_id"))
            elif not eff and conv.get("entity_kind") == "buyer":
                eff = active((self.buyers.get(conv.get("entity_id")) or {}).get("assigned_representative_id"))
            elif not eff and conv.get("entity_kind") == "prospect":
                eff = active((self.leads.get(conv.get("entity_id")) or {}).get("assigned_representative_id"))
            return {"effective_owner": eff}
        if q.startswith("SELECT organization_id FROM sms_conversations WHERE id = $1"):
            conv = self.conversations.get(str(params[0]))
            return {"organization_id": conv.get("organization_id")} if conv else None
        if q.startswith("SELECT * FROM sms_messages WHERE organization_id = $1 AND client_request_id = $2"):
            org, req = params[0], params[1]
            for m in self.messages:
                if m.get("organization_id") == org and m.get("client_request_id") == req:
                    return dict(m)
            return None
        if q.startswith("SELECT from_phone, to_phone FROM sms_messages WHERE conversation_id = $1"):
            rows = [m for m in self._messages_for(str(params[0])) if m.get("direction") == "inbound" and m.get("from_phone")]
            rows.sort(key=lambda m: m.get("created_at") or "", reverse=True)
            return {"from_phone": rows[0].get("from_phone"), "to_phone": rows[0].get("to_phone")} if rows else None
        if q.startswith("SELECT m.id, c.entity_kind, c.entity_id, c.organization_id FROM sms_messages m"):
            for m in self.messages:
                if m["id"] == str(params[0]):
                    conv = self.conversations.get(m["conversation_id"]) or {}
                    if len(params) > 1 and params[1] and conv.get("organization_id") != params[1]:
                        return None
                    return {"id": m["id"], "entity_kind": conv.get("entity_kind"), "entity_id": conv.get("entity_id"), "organization_id": conv.get("organization_id")}
            return None
        if q.startswith("SELECT id, created_at FROM sms_messages WHERE id = $1 AND conversation_id = $2"):
            for m in self.messages:
                if m["id"] == str(params[0]) and m["conversation_id"] == str(params[1]):
                    return {"id": m["id"], "created_at": m.get("created_at")}
            return None
        if q.startswith("SELECT id, created_at, operator_id, is_batch, origin FROM sms_messages WHERE id = $1"):
            for m in self.messages:
                if m["id"] == str(params[0]) and m["conversation_id"] == str(params[1]):
                    return {"id": m["id"], "created_at": m.get("created_at"), "operator_id": m.get("operator_id"), "is_batch": m.get("is_batch", 0), "origin": m.get("origin")}
            return None
        if q.startswith("SELECT id, conversation_id, direction, body, status") and "FROM sms_conversations" in q:
            pass
        if q.startswith("SELECT * FROM communication_obligations WHERE organization_id = $1 AND kind = 'message_response'") or (
            q.startswith("SELECT * FROM communication_obligations") and "conversation_id = $2" in q and "message_response" in q
        ):
            for ob in self.communication_obligations.values():
                if ob.get("organization_id") == params[0] and ob.get("kind") == "message_response" and ob.get("conversation_id") == params[1]:
                    if "state IN ('needs_response', 'awaiting_reply')" in q and ob.get("state") not in ("needs_response", "awaiting_reply"):
                        continue
                    return dict(ob)
            return None
        if q.startswith("SELECT id FROM communication_obligations WHERE organization_id = $1 AND conversation_id = $2"):
            for ob in self.communication_obligations.values():
                if ob.get("organization_id") == params[0] and ob.get("conversation_id") == params[1] and ob.get("kind") == "message_response" and ob.get("state") in ("needs_response", "awaiting_reply"):
                    return {"id": ob["id"]}
            return None
        if q.startswith("SELECT organization_id, entity_kind, entity_id, contact_name FROM sms_conversations"):
            scoped_org = "organization_id = $1" in q
            org = params[0] if scoped_org else None
            key = params[1] if scoped_org else params[0]
            rows = [
                dict(c) for c in self.conversations.values()
                if (not scoped_org or c.get("organization_id") == org)
                and c.get("entity_kind") != "unknown"
                and not c.get("deleted_at") and _digits_key(c.get("contact_phone")) == key
            ]
            rows.sort(key=lambda c: c.get("created_at") or "")
            return rows[0] if rows else None
        # ── central communication eligibility ────────────────────────────
        if q.startswith(
            "SELECT id, organization_id, do_not_contact, deleted_at, "
            "owner_email AS email, owner_phone AS phone FROM leads WHERE id = $1"
        ):
            row = self.leads.get(str(params[0]))
            if row is None:
                return None
            return {
                "id": row["id"], "organization_id": row.get("organization_id"),
                "do_not_contact": row.get("do_not_contact", 0),
                "deleted_at": row.get("deleted_at"),
                "email": row.get("owner_email"), "phone": row.get("owner_phone"),
            }
        if q.startswith(
            "SELECT id, organization_id, do_not_contact, deleted_at, "
            "email, phone, email_status FROM agents WHERE id = $1"
        ):
            row = self.agents.get(str(params[0]))
            if row is None:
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
            row = self.buyers.get(str(params[0]))
            if row is None:
                return None
            return {
                "id": row["id"], "organization_id": row.get("organization_id"),
                "do_not_contact": row.get("do_not_contact", 0),
                "email_subscribed": row.get("email_subscribed", 1),
                "deleted_at": row.get("deleted_at"),
                "email": row.get("email"), "phone": row.get("phone"),
            }
        if q.startswith(
            "SELECT id, created_at, source, reason, scope, expires_at, created_by FROM communication_suppressions "
            "WHERE channel = $1 AND address_key = $2 AND organization_scope = $3"
        ):
            channel, address_key, org_scope = params[0], params[1], params[2]
            for row in self.communication_suppressions:
                if (row["channel"] == channel and row["address_key"] == address_key
                        and row.get("organization_scope", "") == org_scope
                        and not row.get("revoked_at")):
                    return dict(row)
            return None
        if q.startswith(
            "SELECT id, organization_id, revoked_at FROM communication_suppressions WHERE id = $1"
        ) or (
            "FROM communication_suppressions" in q and "WHERE id = $1" in q
        ):
            for row in self.communication_suppressions:
                if row["id"] == str(params[0]):
                    return dict(row)
            return None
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
        if "FROM communication_phone_classifications" in q:
            return None
        if q.startswith("SELECT do_not_contact FROM leads WHERE id = $1"):
            row = self.leads.get(str(params[0]))
            if row is None or row.get("deleted_at"):
                return None
            return {"do_not_contact": row.get("do_not_contact", 0)}
        if q.startswith("SELECT do_not_contact FROM agents WHERE id = $1"):
            row = self.agents.get(str(params[0]))
            if row is None or row.get("deleted_at"):
                return None
            return {"do_not_contact": row.get("do_not_contact", 0)}
        if q.startswith("SELECT do_not_contact FROM buyers WHERE id = $1"):
            row = self.buyers.get(str(params[0]))
            if row is None or row.get("deleted_at"):
                return None
            return {"do_not_contact": row.get("do_not_contact", 0)}
        if "SELECT do_not_contact FROM" in q and "phone_key = $1" in q:
            table = q.split("FROM ")[1].split(" ")[0]
            rows = {"leads": self.leads, "agents": self.agents, "buyers": self.buyers}[table]
            for row in rows.values():
                if row.get("deleted_at"):
                    continue
                phone = row.get("phone") or row.get("owner_phone")
                if _digits_key(phone or "") == params[0] and row.get("do_not_contact"):
                    return {"do_not_contact": row.get("do_not_contact")}
            return None
        # ── entity lookups ───────────────────────────────────────────────
        if q.startswith("SELECT * FROM agents WHERE id = $1"):
            row = self.agents.get(str(params[0]))
            if row is None or row.get("deleted_at"):
                return None
            if len(params) > 1 and row.get("organization_id") != params[1]:
                return None
            return dict(row)
        if q.startswith("SELECT * FROM leads WHERE id = $1"):
            row = self.leads.get(str(params[0]))
            if row is None or row.get("deleted_at"):
                return None
            if len(params) > 1 and row.get("organization_id") != params[1]:
                return None
            return dict(row)
        if "WITH call_stats AS" in q:
            row = self.buyers.get(str(params[0]))
            if row is None or row.get("deleted_at"):
                return None
            if len(params) > 1 and row.get("organization_id") not in (None, params[1]):
                return None
            merged = dict(row)
            merged.setdefault("call_count", 0)
            merged.setdefault("answered_count", 0)
            merged.setdefault("last_inbound_call_at", None)
            return merged
        if q.startswith("SELECT * FROM buyers WHERE id = $1"):
            row = self.buyers.get(str(params[0]))
            if row is None or row.get("deleted_at"):
                return None
            if len(params) > 1:
                org = params[1]
                if org and row.get("organization_id") and row["organization_id"] != org:
                    return None
            return dict(row)
        # phone-keyed entity lookups via the persisted *_phone_key columns
        # (audit PR 4 §5). The param is already the normalized last-10-digits
        # key; stored phones are raw, so normalize them the same way.
        if q.startswith("SELECT * FROM leads") and "owner_phone_key = $1" in q:
            key = _digits_key(params[0] or "")
            matches = [
                dict(r) for r in self.leads.values()
                if r.get("deleted_at") is None and _digits_key(r.get("owner_phone")) == key
            ]
            return matches[0] if matches else None
        if q.startswith("SELECT * FROM agents") and "phone_key = $1" in q:
            key = _digits_key(params[0] or "")
            matches = [
                dict(r) for r in self.agents.values()
                if r.get("deleted_at") is None and _digits_key(r.get("phone")) == key
            ]
            matches.sort(key=lambda r: r.get("created_at") or "")
            return matches[0] if matches else None
        if q.startswith("SELECT * FROM buyers") and "phone_key = $1" in q:
            key = _digits_key(params[0] or "")
            matches = [
                dict(r) for r in self.buyers.values()
                if r.get("deleted_at") is None and _digits_key(r.get("phone")) == key
            ]
            return matches[0] if matches else None
        # resolve_inbound_sender: lead resolve by phone key.
        if q.startswith("SELECT id, owner_name, organization_id FROM leads") and "owner_phone_key = $1" in q:
            key = _digits_key(params[0] or "")
            matches = [
                dict(r) for r in self.leads.values()
                if r.get("deleted_at") is None and _digits_key(r.get("owner_phone")) == key
            ]
            matches.sort(key=lambda r: r.get("created_at") or "", reverse=True)
            return matches[0] if matches else None
        # resolve_inbound_sender: existing conversation match by phone key.
        if q.startswith("SELECT organization_id, entity_kind, entity_id, contact_name FROM sms_conversations") and "contact_phone_key = $1" in q:
            key = _digits_key(params[0] or "")
            matches = [
                dict(c) for c in self.conversations.values()
                if c.get("deleted_at") is None and c.get("entity_kind") != "unknown"
                and _digits_key(c.get("contact_phone")) == key
            ]
            matches.sort(key=lambda c: c.get("created_at") or "")
            return matches[0] if matches else None
        if q.startswith("SELECT address FROM leads WHERE agent_id = $1"):
            for lead in self.leads.values():
                if lead.get("agent_id") == params[0] and not lead.get("deleted_at"):
                    return {"address": lead["address"]}
            return None
        # ── dialer resolution (prepare_outbound_call) ───────────────────
        if q.startswith("SELECT assigned_caller_id FROM leads WHERE id = $1"):
            row = self.leads.get(str(params[0]))
            return {"assigned_caller_id": (row or {}).get("assigned_caller_id")} if row and not row.get("deleted_at") else None
        if q.startswith("SELECT assigned_caller_id FROM agents WHERE id = $1"):
            row = self.agents.get(str(params[0]))
            return {"assigned_caller_id": (row or {}).get("assigned_caller_id")} if row and not row.get("deleted_at") else None
        if q.startswith("SELECT id, assigned_caller_id FROM leads WHERE owner_phone = $1"):
            row = self.leads.get(params[0] if params[0] in self.leads else "")
            if not row:
                matches = [r for r in self.leads.values()
                           if r.get("deleted_at") is None and r.get("owner_phone") == params[0]]
                row = matches[0] if matches else None
            return {"id": row["id"], "assigned_caller_id": row.get("assigned_caller_id")} if row else None
        if q.startswith("SELECT id, assigned_caller_id FROM agents WHERE phone = $1"):
            row = self.agents.get(params[0] if params[0] in self.agents else "")
            if not row:
                matches = [r for r in self.agents.values()
                           if r.get("deleted_at") is None and r.get("phone") == params[0]]
                row = matches[0] if matches else None
            return {"id": row["id"], "assigned_caller_id": row.get("assigned_caller_id")} if row else None
        if q.startswith("SELECT do_not_contact FROM leads WHERE id = $1"):
            row = self.leads.get(str(params[0]))
            return {"do_not_contact": row["do_not_contact"]} if row and not row.get("deleted_at") else None
        if q.startswith("SELECT do_not_contact FROM agents WHERE id = $1"):
            row = self.agents.get(str(params[0]))
            return {"do_not_contact": row["do_not_contact"]} if row and not row.get("deleted_at") else None
        if q.startswith("SELECT do_not_contact FROM") and "phone_key = $1" in q:
            # _dnc_by_phone: leads -> agents -> buyers keyed lookup.
            key = _digits_key(params[0] or "")
            if "FROM leads" in q:
                for row in self.leads.values():
                    if row.get("deleted_at") is None and _digits_key(row.get("owner_phone")) == key:
                        return {"do_not_contact": row["do_not_contact"]}
            elif "FROM agents" in q:
                for row in self.agents.values():
                    if row.get("deleted_at") is None and _digits_key(row.get("phone")) == key:
                        return {"do_not_contact": row["do_not_contact"]}
            elif "FROM buyers" in q:
                for row in self.buyers.values():
                    if row.get("deleted_at") is None and _digits_key(row.get("phone")) == key:
                        return {"do_not_contact": row["do_not_contact"]}
            return None
        # ── conversations ────────────────────────────────────────────────
        if q.startswith("SELECT * FROM sms_conversations WHERE organization_id = $1 AND entity_kind = $2"):
            org, kind, entity_id = params[0], params[1], params[2]
            for conv in self.conversations.values():
                if (conv["organization_id"] == org and conv["entity_kind"] == kind
                        and conv["entity_id"] == entity_id and not conv.get("deleted_at")):
                    return dict(conv)
            return None
        # create_or_get_conversation phone-digit fallback (conversation already
        # exists for this number even though the entity lookup missed).
        if q.startswith("SELECT * FROM sms_conversations WHERE organization_id = $1 AND contact_phone_key = $2"):
            org, digits = params[0], params[1]
            matches = [
                dict(conv) for conv in self.conversations.values()
                if conv["organization_id"] == org and not conv.get("deleted_at")
                and _digits_key(conv.get("contact_phone")) == digits
            ]
            matches.sort(key=lambda c: c.get("created_at") or "")
            return matches[0] if matches else None
        if q.startswith("SELECT * FROM sms_conversations WHERE organization_id = $1 AND entity_kind = 'unknown'"):
            org, phone = params[0], params[1]
            for conv in self.conversations.values():
                if (conv["organization_id"] == org and conv["entity_kind"] == "unknown"
                        and (_digits_key(conv.get("contact_phone")) == phone or conv.get("contact_phone") == phone)
                        and not conv.get("deleted_at")):
                    return dict(conv)
            return None
        if q.startswith("SELECT * FROM sms_conversations WHERE id = $1"):
            return dict(self.conversations[str(params[0])]) if str(params[0]) in self.conversations else None
        if q.startswith("SELECT id, entity_kind FROM sms_conversations WHERE id = $1"):
            conv = self.conversations.get(str(params[0]))
            if conv is None or conv.get("deleted_at"):
                return None
            if len(params) > 1 and conv["organization_id"] != params[1]:
                return None
            return {"id": conv["id"], "entity_kind": conv.get("entity_kind")}
        if q.startswith("SELECT id FROM sms_conversations WHERE organization_id = $1 AND entity_kind = 'agent' AND entity_id = $2"):
            org, entity_id = params[0], params[1]
            for conv in self.conversations.values():
                if (conv["organization_id"] == org and conv["entity_kind"] == "agent"
                        and conv["entity_id"] == entity_id and not conv.get("deleted_at")):
                    return {"id": conv["id"]}
            return None
        # ── messages ─────────────────────────────────────────────────────
        if q.startswith("SELECT * FROM sms_messages WHERE message_sid = $1"):
            return next(
                (dict(m) for m in self.messages if m["message_sid"] == params[0]),
                None,
            )
        if q.startswith("SELECT MAX(created_at) AS newest FROM sms_messages"):
            conv_id = params[0]
            if conv_id not in self.conversations:
                return None
            newest = max((m["created_at"] for m in self._messages_for(conv_id)), default=None)
            return {"newest": newest}
        # ── message media / staged uploads ───────────────────────────────
        if q.startswith("SELECT * FROM sms_message_media WHERE id = $1"):
            return next(
                (dict(m) for m in self.sms_message_media if m["id"] == str(params[0])),
                None,
            )
        if q.startswith("SELECT * FROM sms_media_uploads WHERE id = $1"):
            row = self.sms_media_uploads.get(str(params[0]))
            return dict(row) if row else None
        if "SELECT call_recordings_enabled FROM organizations WHERE id = $1" in q:
            return None  # missing org row -> enabled by default
        if "COALESCE(is_demo, 0) AS is_demo FROM organizations WHERE id = $1" in q:
            org = self.organizations.get(params[0])
            if not org:
                return None
            return {
                "id": org["id"], "name": org.get("name", org["id"]),
                "is_approved": org.get("is_approved", 1),
                "is_demo": org.get("is_demo", 0),
            }
        if "FROM operators WHERE LOWER(username)" in q:
            for op in self.operators.values():
                if (op.get("username") or "").lower() == (params[0] or "").lower() and not op.get("deleted_at"):
                    return dict(op)
            return None
        if "FROM operators o LEFT JOIN organizations org" in q:
            for op in self.operators.values():
                if op.get("deleted_at"):
                    continue
                ident = (params[0] or "").lower()
                if (op.get("username") or "").lower() == ident or (op.get("email") or "").lower() == ident:
                    row = dict(op)
                    org = self.organizations.get(op.get("organization_id")) if op.get("organization_id") else None
                    row["organization_name"] = org.get("name", org["id"]) if org else None
                    row["organization_is_approved"] = org.get("is_approved", 1) if org else None
                    return row
            return None
        # resolve_inbound_sender step 1: match an existing non-unknown thread by
        # 10-digit phone. Returning None here lets resolution fall through to the
        # leads / agents / buyers lookups (and finally 'unknown') the tests seed;
        # create_or_get_conversation still rejoins the thread via its own
        # entity/phone lookups, so no thread state is lost.
        if "FROM sms_conversations" in q and "entity_kind != 'unknown'" in q:
            return None
        # ── sms_templates registry (CRUD + batch template resolution) ─────
        if q.startswith("SELECT * FROM sms_templates"):
            template_key = str(params[0])
            org = params[1] if len(params) > 1 else None
            return self._resolve_template(template_key, org)
        if q.startswith("INSERT INTO sms_templates"):
            # (id, organization_id, template_key, label, audience, body,
            #  version, is_active, created_by, created_at)
            tid = str(params[0])
            row = {
                "id": tid, "organization_id": params[1],
                "template_key": params[2], "label": params[3],
                "audience": params[4], "body": params[5],
                "version": int(params[6]), "is_active": int(params[7]),
                "created_by": params[8], "created_at": params[9],
                "updated_at": params[9], "deleted_at": None,
            }
            self.sms_templates[tid] = row
            return dict(row)
        if q.startswith("UPDATE sms_templates SET label = $1"):
            # Fixed-column update (update_sms_template): label, audience, body,
            # is_active, updated_at, id.
            tid = str(params[5])
            row = self.sms_templates.get(tid)
            if row is None or row.get("deleted_at"):
                return None
            row["label"] = params[0]
            row["audience"] = params[1]
            row["body"] = params[2]
            row["is_active"] = int(params[3])
            row["version"] = int(row.get("version") or 1) + 1
            row["updated_at"] = params[4]
            return dict(row)
        if "FROM communication_phone_classifications" in q:
            return None
        if "FROM contact_reservations" in q and q.startswith("SELECT"):
            return None
        if q.startswith("INSERT INTO contact_reservations"):
            return {
                "id": str(params[0]), "organization_id": params[1],
                "entity_type": params[2], "entity_id": params[3],
                "phone_key": params[4], "operator_id": params[5],
                "call_sid": None, "status": "active", "acquired_at": params[6],
                "expires_at": params[7], "purpose": params[8],
                "obligation_id": params[9], "confirmed_at": None,
            }
        if "UPDATE contact_reservations" in q and "RETURNING *" in q:
            return {
                "id": str(params[0]) if params else "res", "status": "active",
                "phone_key": None, "entity_type": None, "entity_id": None,
                "operator_id": None, "call_sid": params[0] if params else None,
                "confirmed_at": params[1] if len(params) > 1 else _now().isoformat() if callable(globals().get("_now")) else "2026-01-01T00:00:00+00:00",
                "purpose": "direct", "obligation_id": None,
            }
        if "FROM leads WHERE owner_phone = $1" in q or "FROM agents WHERE phone = $1" in q:
            return None
        if q.startswith("SELECT id FROM communication_obligations WHERE kind = 'callback' AND state IN"):
            phone = params[0] if params else None
            org = params[1] if len(params) > 1 else None
            for ob in self.communication_obligations.values():
                if (ob.get("kind") == "callback" and ob.get("state") in ("needs_callback", "scheduled")
                        and ob.get("phone_key") == phone
                        and (not org or ob.get("organization_id") in (None, org))):
                    return {"id": ob["id"]}
            return None
        if q.startswith("SELECT id FROM communication_obligations WHERE kind = 'message_response' AND state = 'needs_response'"):
            phone = params[0] if params else None
            org = params[1] if len(params) > 1 else None
            for ob in self.communication_obligations.values():
                if (ob.get("kind") == "message_response" and ob.get("state") == "needs_response"
                        and ob.get("phone_key") == phone
                        and (not org or ob.get("organization_id") in (None, org))):
                    return {"id": ob["id"]}
            return None
        if q.startswith("SELECT 1 FROM active_call_sessions"):
            return None
        if "SELECT id, organization_id FROM call_logs WHERE call_sid" in q:
            row = self.call_logs.get(str(params[0])) if hasattr(self, "call_logs") else None
            if row:
                return {"id": row.get("id", str(params[0])), "organization_id": row.get("organization_id")}
            return None
        raise AssertionError(f"MockDB.fetchrow unhandled: {q}")

    async def fetch(self, query, *params):
        q = _norm(query)
        # ── SMS provenance graph queries (read-only identity history) ─────
        if q.startswith("SELECT id, organization_id, entity_kind, entity_id, created_at, deleted_at, assigned_operator_id FROM sms_conversations WHERE organization_id = $1 AND id = ANY($2::TEXT[])"):
            org, ids = params[0], set(params[1] or [])
            return [
                dict(c) for c in self.conversations.values()
                if c.get("organization_id") == org and c.get("id") in ids
            ]
        if q.startswith("SELECT * FROM sms_conversation_identity_history WHERE conversation_id = ANY($1::TEXT[]) ORDER BY conversation_id ASC"):
            ids = set(params[0] or [])
            rows = [
                dict(h) for h in self.sms_conversation_identity_history
                if h.get("conversation_id") in ids
            ]
            rows.sort(key=lambda h: (h.get("conversation_id") or "", h.get("created_at") or "", h.get("id") or ""))
            return rows
        if q.startswith("SELECT DISTINCT conversation_id FROM sms_conversation_identity_history WHERE organization_id = $1"):
            org = params[0]
            seen = []
            for h in self.sms_conversation_identity_history:
                if h.get("organization_id") == org and h.get("conversation_id") not in seen:
                    seen.append(h.get("conversation_id"))
            return [{"conversation_id": cid} for cid in seen if cid]
        if q.startswith("SELECT id, entity_kind FROM sms_conversations WHERE organization_id = $1 AND id = ANY($2::TEXT[]) AND deleted_at IS NULL AND entity_kind = ANY($3::TEXT[])"):
            org, ids, kinds = params[0], set(params[1] or []), set(params[2] or [])
            return [
                {"id": c["id"], "entity_kind": c.get("entity_kind")}
                for c in self.conversations.values()
                if c.get("organization_id") == org and c.get("id") in ids
                and not c.get("deleted_at") and c.get("entity_kind") in kinds
            ]
        if q.startswith("SELECT conversation_id, last_read_message_at FROM sms_conversation_reads WHERE operator_id = $1 AND conversation_id = ANY($2::TEXT[])"):
            op_id, ids = params[0], set(params[1] or [])
            return [
                {"conversation_id": cid, "last_read_message_at": cursor}
                for (cid, oid), cursor in self.reads.items()
                if oid == op_id and cid in ids
            ]
        if q.startswith("SELECT conversation_id, id, direction, body, num_media, created_at, origin, is_batch, classification, from_phone, to_phone FROM sms_messages WHERE"):
            # Interval-restricted authorized activity query.
            conv_ids = set()
            for m in self.messages:
                if m.get("conversation_id") in conv_ids:
                    continue
            # Determine conversation ids from SQL predicate params is complex; return all
            # messages grouped so the Python authorization intervals filter effectively.
            org_clause = "organization_id = $" in q
            msg_rows = []
            for m in self.messages:
                row = dict(m)
                msg_rows.append(row)
            msg_rows.sort(key=lambda x: (x.get("conversation_id") or "", x.get("created_at") or ""), reverse=False)
            return msg_rows
        # ── Phase 2E organization + canonical phone identity ──────────────
        if q.startswith("SELECT id FROM organizations WHERE COALESCE(is_demo, 0) = 0"):
            return [
                {"id": o["id"]} for o in self.organizations.values()
                if not o.get("is_demo") and o.get("is_approved", 1)
                and not str(o["id"]).startswith("training-sandbox-")
            ]
        if q.startswith("SELECT id FROM operators WHERE deleted_at IS NULL AND is_active = 1 AND LOWER(role) = 'admin'"):
            return [
                {"id": op["id"]} for op in self.operators.values()
                if not op.get("deleted_at") and op.get("is_active", 1) and (op.get("role") or "").lower() == "admin"
            ]
        if q.startswith("SELECT id, full_name, phone, phone_key, phone_secondary, phone_type, organization_id"):
            org = params[0] if len(params) > 0 else None
            key = params[1] if len(params) > 1 else None
            rows = []
            for a in self.agents.values():
                if a.get("deleted_at") or (a.get("phone_type") or "") == "broker":
                    continue
                if org and a.get("organization_id") != org:
                    continue
                if key and _digits_key(a.get("phone")) != key and _digits_key(a.get("phone_secondary")) != key:
                    continue
                row = dict(a)
                row.setdefault("phone_key", _digits_key(a.get("phone")))
                row.setdefault("owner_operator_id", None)
                rows.append(row)
            rows.sort(key=lambda r: r.get("created_at") or "")
            return rows
        if q.startswith("SELECT id, full_name, phone, phone_key, organization_id, assigned_representative_id, relationship_status, do_not_contact FROM buyers"):
            org = params[0] if len(params) > 0 else None
            key = params[1] if len(params) > 1 else None
            rows = []
            for b in self.buyers.values():
                if b.get("deleted_at"):
                    continue
                if org and b.get("organization_id") != org:
                    continue
                if key and _digits_key(b.get("phone")) != key:
                    continue
                row = dict(b)
                row.setdefault("phone_key", _digits_key(b.get("phone")))
                row.setdefault("relationship_status", None)
                rows.append(row)
            rows.sort(key=lambda r: r.get("created_at") or "")
            return rows
        if q.startswith("SELECT id, owner_name, address, owner_phone, owner_phone_key, potential_contacts"):
            org = params[0] if len(params) > 0 else None
            key = params[1] if len(params) > 1 else None
            rows = []
            for l in self.leads.values():
                if l.get("deleted_at"):
                    continue
                if org and l.get("organization_id") != org:
                    continue
                has_pc = bool(l.get("potential_contacts") and str(l.get("potential_contacts")).strip())
                if key and _digits_key(l.get("owner_phone")) != key and not has_pc:
                    continue
                row = dict(l)
                row.setdefault("owner_phone_key", _digits_key(l.get("owner_phone")))
                row.setdefault("potential_contacts", None)
                rows.append(row)
            rows.sort(key=lambda r: r.get("created_at") or "")
            return rows
        if q.startswith("SELECT id, organization_id, phone, phone_key, entity_type, entity_id, label, source FROM contact_phone_associations"):
            org = params[0] if len(params) > 0 else None
            key = params[1] if len(params) > 1 else None
            return [
                dict(r) for r in self.contact_phone_associations
                if not r.get("deleted_at") and (not org or r.get("organization_id") == org) and (not key or r.get("phone_key") == key)
            ]
        if q.startswith("SELECT entity_type, entity_id FROM communication_phone_classifications"):
            org = params[0] if len(params) > 0 else None
            key = params[1] if len(params) > 1 else None
            return [
                dict(r) for r in self.contact_phone_classifications
                if r.get("classification") == "wrong_number" and not r.get("cleared_at")
                and (not org or r.get("organization_id") == org) and (not key or r.get("phone_key") == key)
                and r.get("entity_type") and r.get("entity_id")
            ]
        if q.startswith("SELECT body, created_at FROM sms_messages WHERE conversation_id = $1 AND direction = 'inbound'"):
            conv_id = str(params[0])
            rows = [
                {"body": m.get("body"), "created_at": m.get("created_at")}
                for m in self._messages_for(conv_id) if m.get("direction") == "inbound"
            ]
            rows.sort(key=lambda m: m.get("created_at") or "")
            return rows
        # ── central communication eligibility ────────────────────────────
        if q.startswith("SELECT id, organization_id, channel, scope, reason, source,") and "FROM communication_suppressions" in q:
            address_key, channel = params[0], params[1]
            org = params[2] if len(params) > 2 else None
            rows = []
            for row in self.communication_suppressions:
                if row["address_key"] != address_key:
                    continue
                if row.get("revoked_at"):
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
        if q.startswith("SELECT id, organization_id, do_not_contact") and "WHERE owner_phone_key = $1" in q:
            rows = []
            for row in self.leads.values():
                if row.get("deleted_at"):
                    continue
                if _digits_key(row.get("owner_phone") or "") == params[0]:
                    rows.append({
                        "id": row["id"], "organization_id": row.get("organization_id"),
                        "do_not_contact": row.get("do_not_contact", 0),
                    })
            return rows
        if q.startswith("SELECT id, organization_id, do_not_contact") and "FROM agents WHERE phone_key = $1" in q:
            rows = []
            for row in self.agents.values():
                if row.get("deleted_at"):
                    continue
                if _digits_key(row.get("phone") or "") == params[0]:
                    rows.append({
                        "id": row["id"], "organization_id": row.get("organization_id"),
                        "do_not_contact": row.get("do_not_contact", 0),
                    })
            return rows
        if q.startswith("SELECT id, organization_id, do_not_contact") and "FROM buyers WHERE phone_key = $1" in q:
            rows = []
            for row in self.buyers.values():
                if row.get("deleted_at"):
                    continue
                if _digits_key(row.get("phone") or "") == params[0]:
                    rows.append({
                        "id": row["id"], "organization_id": row.get("organization_id"),
                        "do_not_contact": row.get("do_not_contact", 0),
                    })
            return rows
        if "FROM leads WHERE LOWER(owner_email) = LOWER($1)" in q:
            rows = []
            for row in self.leads.values():
                if row.get("deleted_at"):
                    continue
                if (row.get("owner_email") or "").strip().lower() == str(params[0]).strip().lower():
                    rows.append({
                        "id": row["id"], "organization_id": row.get("organization_id"),
                        "do_not_contact": row.get("do_not_contact", 0),
                    })
            return rows
        if "FROM agents WHERE LOWER(email) = LOWER($1)" in q:
            rows = []
            for row in self.agents.values():
                if row.get("deleted_at"):
                    continue
                if (row.get("email") or "").strip().lower() == str(params[0]).strip().lower():
                    rows.append({
                        "id": row["id"], "organization_id": row.get("organization_id"),
                        "do_not_contact": row.get("do_not_contact", 0),
                    })
            return rows
        if "FROM buyers WHERE LOWER(email) = LOWER($1)" in q:
            rows = []
            for row in self.buyers.values():
                if row.get("deleted_at"):
                    continue
                if (row.get("email") or "").strip().lower() == str(params[0]).strip().lower():
                    rows.append({
                        "id": row["id"], "organization_id": row.get("organization_id"),
                        "do_not_contact": row.get("do_not_contact", 0),
                        "email_subscribed": row.get("email_subscribed", 1),
                    })
            return rows
        # sms_templates list (org overrides shadow globals; service dedups per
        # key with NULLS LAST, so return org rows first).
        if q.startswith("SELECT * FROM sms_templates"):
            org = params[0] if params else None
            rows = [
                dict(r) for r in self.sms_templates.values()
                if not r.get("deleted_at") and r.get("is_active")
                and (r["organization_id"] is None or r["organization_id"] == org)
            ]
            rows.sort(key=lambda r: (r["template_key"], r["organization_id"] is None,
                                     -(r.get("version") or 1)))
            return rows
        # unread-count aggregation
        if "FROM sms_messages m" in q and "GROUP BY c.entity_kind" in q:
            operator_id = params[0]
            org = params[1] if len(params) > 1 else None
            allowed_kinds = None
            m_allowed = re.search(r"c\.entity_kind = ANY\(\$(\d+)\)", q)
            if m_allowed:
                allowed_kinds = params[int(m_allowed.group(1)) - 1]
            m_org = re.search(r"c\.organization_id = \$(\d+)", q)
            org = params[int(m_org.group(1)) - 1] if m_org else None
            counts: dict[str, int] = {}
            for m in self.messages:
                conv = self.conversations.get(m["conversation_id"])
                if not conv or conv.get("deleted_at"):
                    continue
                if m["direction"] != "inbound":
                    continue
                if org and conv["organization_id"] != org:
                    continue
                if allowed_kinds is not None and conv["entity_kind"] not in allowed_kinds:
                    continue
                cursor = self.reads.get((conv["id"], operator_id))
                if cursor is not None and m["created_at"] <= cursor:
                    continue
                counts[conv["entity_kind"]] = counts.get(conv["entity_kind"], 0) + 1
            return [{"entity_kind": k, "cnt": v} for k, v in counts.items()]
        if q.startswith("SELECT id, organization_id, contact_phone, created_at FROM sms_conversations") and "entity_kind = 'unknown'" in q:
            rows = [
                dict(conv) for conv in self.conversations.values()
                if conv["entity_kind"] == "unknown" and not conv.get("deleted_at")
            ]
            rows.sort(key=lambda c: c.get("created_at") or "")
            return rows
        if q.startswith("SELECT body, created_at FROM sms_messages WHERE conversation_id = $1 AND direction = 'inbound'"):
            conv_id = str(params[0])
            rows = [
                {"body": m.get("body"), "created_at": m.get("created_at")}
                for m in self._messages_for(conv_id)
                if m.get("direction") == "inbound"
            ]
            rows.sort(key=lambda m: m.get("created_at") or "")
            return rows
        if q.startswith("SELECT a.id, a.full_name, a.brokerage, a.organization_id") and "FROM call_logs cl" in q:
            since, until = params[0], params[1]
            rows = []
            for log in self.call_logs:
                if log.get("direction") != "outbound" or not log.get("agent_id"):
                    continue
                created = log.get("created_at") or ""
                if created < since or created > until:
                    continue
                agent = self.agents.get(str(log["agent_id"]))
                if not agent or agent.get("deleted_at"):
                    continue
                clist = self.campaign_lists.get(agent.get("list_id") or "")
                is_dir = (
                    agent.get("phone_type") == "directory"
                    or bool(clist and int(clist.get("is_directory") or 0) == 1)
                )
                if not is_dir:
                    continue
                rows.append({
                    "id": agent["id"],
                    "full_name": agent.get("full_name"),
                    "brokerage": agent.get("brokerage"),
                    "organization_id": agent.get("organization_id"),
                    "phone_type": agent.get("phone_type"),
                    "call_created_at": created,
                    "call_duration": int(log.get("duration") or 0),
                })
            rows.sort(key=lambda r: r["call_created_at"], reverse=True)
            return rows
        if (q.startswith("SELECT * FROM agents") and "phone_secondary IS NOT NULL" in q
                and "COALESCE(phone_type, '') <> 'broker'" in q):
            key = _digits_key(params[0] or "")
            matches = [
                dict(r) for r in self.agents.values()
                if r.get("deleted_at") is None
                and (r.get("phone_type") or "") != "broker"
                and r.get("phone_secondary") is not None
                and _digits_key(r.get("phone_secondary")) == key
            ]
            matches.sort(key=lambda r: r.get("created_at") or "")
            return matches[:2]
        # conversation page (list_sms_conversations)
        if "FROM sms_conversations c" in q:
            return self._list_conversations(q, params)
        # message page (get_sms_messages)
        if (q.startswith("SELECT id, conversation_id, direction, body, status, created_at")
                and "FROM sms_messages" in q):
            conv_id, per_page, offset = params[0], params[1], params[2]
            rows = sorted(
                (dict(m) for m in self._messages_for(conv_id)),
                key=lambda m: m["created_at"], reverse=True,
            )
            page = rows[offset:offset + per_page]
            for m in page:
                m.setdefault("num_media", 0)
            return page
        # message media for a batch of message ids (_attach_media)
        if q.startswith("SELECT id, message_id, ordinal, content_type, byte_size, filename FROM sms_message_media"):
            ids = set(params[0] or [])
            rows = [dict(m) for m in self.sms_message_media if m["message_id"] in ids]
            rows.sort(key=lambda m: m["ordinal"])
            return rows
        # O-5 batched latest listing address per agent.
        if "DISTINCT ON (agent_id) agent_id, address" in q:
            ids = set(params[0] or [])
            latest: dict[str, dict] = {}
            for lead in self.leads.values():
                aid = lead.get("agent_id")
                if aid in ids and not lead.get("deleted_at"):
                    prev = latest.get(aid)
                    if prev is None or (lead.get("created_at") or "") > (prev.get("created_at") or ""):
                        latest[aid] = lead
            return [
                {"agent_id": aid, "address": lead.get("address")}
                for aid, lead in latest.items()
            ]
        # buyer_markets join (BuyerService._get_markets_for_buyers) — the mock
        # keeps markets inline on the buyer row.
        if "FROM buyer_market_observations" in q and "ANY($1::TEXT[])" in q:
            return []
        if "FROM buyer_markets" in q and "ANY($1::TEXT[])" in q:
            ids = set(params[0])
            out = []
            for bid in ids:
                buyer = self.buyers.get(bid)
                for i, m in enumerate((buyer or {}).get("markets") or []):
                    out.append({
                        "id": f"{bid}-m{i}", "buyer_id": bid,
                        "city": m.get("city"), "state": m["state"],
                    })
            return out
        # Buyer vendor intelligence (migration 078) — the SMS mock keeps no
        # buyer_intelligence fixtures, so pages return an empty list.
        if "FROM buyer_intelligence" in q and "buyer_id = ANY($1::TEXT[])" in q:
            ids = set(params[0] or [])
            return [
                dict(row) for row in getattr(self, "buyer_intelligence", {}).values()
                if row.get("buyer_id") in ids and row.get("deleted_at") is None
            ]
        # Structured investor profile hydration (migration 084): the SMS mock
        # has no strategy/funding/history fixtures, so these reads are empty.
        if "FROM buyer_investment_strategies" in q and "buyer_id = ANY($1::TEXT[])" in q:
            return []
        if "FROM buyer_funding_methods" in q and "buyer_id = ANY($1::TEXT[])" in q:
            return []
        if "FROM operators" in q and "id = ANY($1::TEXT[])" in q:
            return []
        if "FROM buyer_qualification_history" in q:
            return []
        if "FROM contact_reservations" in q or "FROM operator_call_occupancy" in q or "FROM active_call_sessions" in q:
            return []
        raise AssertionError(f"MockDB.fetch unhandled: {q}")

    def _list_conversations(self, q: str, params: list) -> list[dict]:
        """Reconstruct the filter composition from which clauses are present.
        The paginated query appends (operator_id, per_page, offset); the COUNT
        query carries only the where-clause params."""
        has_limit = "LIMIT" in q
        raw_params = list(params)
        allowed_kinds = None
        m_allowed = re.search(r"c\.entity_kind = ANY\(\$(\d+)\)", q)
        if m_allowed:
            allowed_kinds = raw_params[int(m_allowed.group(1)) - 1]
        where_params = list(params)
        per_page = 50
        offset = 0
        if has_limit:
            if len(where_params) >= 3:
                per_page = where_params[-2]
                offset = where_params[-1]
                operator_id = where_params[-3]
                where_params = where_params[:-3]
            elif len(where_params) == 2:
                per_page, offset = where_params
                operator_id = None
            else:
                operator_id = None
        else:
            operator_id = None

        org = kind = op = None
        entity_kind = entity_id = None
        facebook_source = None
        start = 0
        # Deep-link entity lookup: c.entity_kind + c.entity_id (bypasses the
        # rail filter; see sms/service.py list_sms_conversations). Detected
        # BEFORE the kind-filter clause — both share the same
        # `c.entity_kind = $n` SQL, so the presence of `c.entity_id = $` is
        # the only way to tell them apart. Match on the `$` placeholder so a
        # literal `c.entity_kind = 'prospect'` (the Facebook rail exception)
        # is never mistaken for a param-bearing kind filter.
        has_entity_lookup = "c.entity_id = $" in q
        if "c.organization_id =" in q and start < len(where_params):
            org = where_params[start]; start += 1
        if m_allowed and start < len(where_params):
            start += 1
        if not has_entity_lookup and "c.entity_kind = $" in q and start < len(where_params):
            kind = where_params[start]; start += 1
        # The actual only_unread filter is the one WHERE clause that starts
        # with `WHERE m.direction = 'inbound'` — the always-present unread
        # COUNT subquery in the SELECT begins `WHERE m.conversation_id = c.id
        # AND m.direction = ...`, which must NOT be mistaken for it.
        has_only_unread = "WHERE m.direction = 'inbound'" in q
        if has_only_unread and start < len(where_params):
            op = where_params[start]; start += 1
        if has_entity_lookup:
            if start < len(where_params):
                entity_kind = where_params[start]; start += 1
            if start < len(where_params):
                entity_id = where_params[start]; start += 1
        # Facebook/Meta rail exception: an outbound-only prospect conversation
        # whose lead_source matches the bound literal still surfaces.
        has_facebook_filter = "l.lead_source = $" in q
        if has_facebook_filter and not has_entity_lookup and start < len(where_params):
            facebook_source = where_params[start]; start += 1
        # Outbound-only visibility rule: inbound OR a 1:1 outbound message.
        # `mi.is_batch = 0` is the clause unique to the non-deep-link rail
        # query (the only_unread subquery uses alias m).
        has_outbound_only_rule = "mi.is_batch = 0" in q

        rows = []
        for conv in self.conversations.values():
            if conv.get("deleted_at"):
                continue
            if org and conv["organization_id"] != org:
                continue
            if allowed_kinds is not None and conv["entity_kind"] not in allowed_kinds:
                continue
            if kind and conv["entity_kind"] != kind:
                continue
            if has_entity_lookup and (
                conv["entity_kind"] != entity_kind or conv["entity_id"] != entity_id
            ):
                continue
            if has_outbound_only_rule and not any(
                m["direction"] == "inbound"
                or (m["direction"] == "outbound" and int(m.get("is_batch") or 0) == 0)
                for m in self._messages_for(conv["id"])
            ):
                is_facebook_outreach = (
                    has_facebook_filter
                    and conv["entity_kind"] == "prospect"
                    and (self.leads.get(conv.get("entity_id")) or {}).get("lead_source")
                    == facebook_source
                )
                if not is_facebook_outreach:
                    continue
            if has_only_unread and self._unread_count(conv["id"], op or operator_id or "") == 0:
                continue
            last = sorted(self._messages_for(conv["id"]), key=lambda m: m["created_at"])
            last_msg = last[-1] if last else None
            rows.append({
                "id": conv["id"],
                "organization_id": conv["organization_id"],
                "entity_kind": conv["entity_kind"],
                "entity_id": conv["entity_id"],
                "contact_phone": conv["contact_phone"],
                "contact_name": conv["contact_name"],
                "status": conv["status"],
                "opted_out_at": conv["opted_out_at"],
                "last_message_at": conv["last_message_at"],
                "created_at": conv["created_at"],
                "last_message_body": last_msg["body"] if last_msg else None,
                "last_message_direction": last_msg["direction"] if last_msg else None,
                "last_message_num_media": (last_msg.get("num_media") or 0) if last_msg else None,
                "unread_count": self._unread_count(conv["id"], operator_id or ""),
            })
        rows.sort(key=lambda r: r["last_message_at"], reverse=True)
        return rows[offset:offset + per_page]

    async def fetchval(self, query, *params):
        q = _norm(query)
        if q.startswith("SELECT COUNT(*) FROM sms_conversations c"):
            return len(self._list_conversations(q, list(params)))
        if q.startswith("SELECT COUNT(*) FROM sms_messages WHERE conversation_id = $1"):
            return len(self._messages_for(params[0]))
        if q.startswith("SELECT 1 FROM email_unsubscribes"):
            return None
        # conversation org lookup for media auth (get_sms_media)
        if q.startswith("SELECT c.organization_id FROM sms_messages m JOIN sms_conversations c"):
            msg = next((m for m in self.messages if m["id"] == str(params[0])), None)
            if msg is None:
                return None
            conv = self.conversations.get(msg["conversation_id"])
            return conv["organization_id"] if conv else None
        if "contact_reservations" in q or "operator_call_occupancy" in q or "active_call_sessions" in q:
            return None
        raise AssertionError(f"MockDB.fetchval unhandled: {q}")

    async def execute(self, query, *params):
        q = _norm(query)
        # ── Phase 2E additive tables (audit/status/batch/identity) ────────
        if q.startswith("INSERT INTO sms_message_status_events"):
            if len(params) >= 9:
                row = {
                    "id": params[0], "organization_id": params[1],
                    "conversation_id": params[2], "message_id": params[3],
                    "message_sid": params[4], "provider_status": params[5],
                    "normalized_status": params[6], "error_code": params[7],
                    "received_at": params[8],
                }
            else:
                row = {
                    "id": params[0], "organization_id": params[1],
                    "conversation_id": params[2], "message_id": params[3],
                    "message_sid": params[4], "provider_status": "sent",
                    "normalized_status": "sent", "error_code": None,
                    "received_at": params[5] if len(params) > 5 else _now(),
                }
            if not any(
                e["message_id"] == row["message_id"]
                and e["provider_status"] == row["provider_status"]
                and (e.get("error_code") or "") == (row.get("error_code") or "")
                for e in self.sms_message_status_events
            ):
                self.sms_message_status_events.append(row)
            return "INSERT 0 1"
        if q.startswith("INSERT INTO sms_conversation_identity_history"):
            self.sms_conversation_identity_history.append({
                "id": params[0], "organization_id": params[1], "conversation_id": params[2],
                "event_type": params[3], "previous_entity_kind": params[4],
                "previous_entity_id": params[5], "new_entity_kind": params[6],
                "new_entity_id": params[7], "previous_phone": params[8],
                "new_phone": params[9], "actor_operator_id": params[10],
                "reason": params[11], "metadata": params[12], "created_at": params[13],
            })
            return "INSERT 0 1"
        if q.startswith("INSERT INTO sms_conversation_assignment_history"):
            self.sms_conversation_assignment_history.append({
                "id": params[0], "conversation_id": params[1],
                "previous_operator_id": params[2], "new_operator_id": params[3],
                "assigned_by_operator_id": params[4], "assigned_at": params[5],
                "assignment_reason": params[6] if len(params) > 6 else None,
            })
            return "INSERT 0 1"
        if q.startswith("INSERT INTO sms_batches"):
            row = {
                "id": params[0], "organization_id": params[1],
                "created_by_operator_id": params[2], "created_by_username": params[3],
                "template_key": params[4], "body_preview": params[5],
                "source_list_ids": params[6], "total_recipients": params[7],
                "queued_count": params[8], "skipped_count": params[9],
                "created_at": params[10], "updated_at": params[10], "status": "queued",
            }
            self.sms_batches[row["id"]] = row
            return "INSERT 0 1"
        if q.startswith("UPDATE sms_batches SET status"):
            row = self.sms_batches.get(str(params[-1]))
            if row:
                row["status"] = "completed"
                row["updated_at"] = params[0]
                return "UPDATE 1"
            return "UPDATE 0"
        if q.startswith("INSERT INTO sms_batch_recipients"):
            row = {
                "id": params[0], "batch_id": params[1], "organization_id": params[2],
                "entity_kind": params[3], "entity_id": params[4],
                "phone": params[5] if "'skipped'" not in q else None,
                "status": "queued",
                "skip_reason": None,
                "message_id": None,
                "created_at": params[-1], "updated_at": params[-1],
            }
            if "'skipped'" in q:
                row["status"] = "skipped"
                row["skip_reason"] = params[5]
                row["created_at"] = params[6]
                row["updated_at"] = params[6]
            self.sms_batch_recipients.append(row)
            return "INSERT 0 1"
        if q.startswith("UPDATE sms_batch_recipients"):
            target_id = str(params[-1])
            row = next((r for r in self.sms_batch_recipients if r["id"] == target_id), None)
            if not row:
                return "UPDATE 0"
            if q.startswith("UPDATE sms_batch_recipients SET status = 'sent'"):
                row["status"] = "sent"; row["message_id"] = params[0]; row["updated_at"] = params[1]
            elif "skip_reason = 'dnc'" in q:
                row["status"] = "skipped"; row["skip_reason"] = "dnc"; row["updated_at"] = params[0]
            elif "skip_reason = 'provider_error'" in q:
                row["status"] = "failed"; row["skip_reason"] = "provider_error"; row["updated_at"] = params[0]
            return "UPDATE 1"
        if q.startswith("INSERT INTO communication_intake_exceptions"):
            row = {
                "id": params[0], "organization_id": params[1], "channel": params[2],
                "reason": params[3], "provider_sid": params[4] if len(params) > 4 else None,
                "from_phone": params[5] if len(params) > 5 else None,
                "to_phone": params[6] if len(params) > 6 else None,
                "payload": params[8] if len(params) > 8 else None,
                "created_at": params[-1],
            }
            if row["provider_sid"] and not any(r.get("provider_sid") == row["provider_sid"] for r in self.communication_intake_exceptions):
                self.communication_intake_exceptions.append(row)
            return "INSERT 0 1"
        if q.startswith("INSERT INTO communication_obligations"):
            ob = {
                "id": params[0] if params else str(uuid.uuid4()),
                "organization_id": params[1] if len(params) > 1 else None,
                "kind": params[2] if len(params) > 2 else "message_response",
                "channel": params[3] if len(params) > 3 else "sms",
                "state": params[4] if len(params) > 4 and isinstance(params[4], str) and params[4] in ("needs_response", "awaiting_reply", "resolved", "dismissed") else "needs_response",
                "phone_key": params[5] if len(params) > 5 else None,
                "context_key": params[6] if len(params) > 6 else "",
                "contact_type": params[7] if len(params) > 7 else None,
                "contact_id": params[8] if len(params) > 8 else None,
                "conversation_id": params[9] if len(params) > 9 else None,
                "origin": params[10] if len(params) > 10 else "inbound_message",
                "assigned_operator_id": params[11] if len(params) > 11 else None,
                "first_required_attention_at": params[12] if len(params) > 12 else None,
                "cycle_started_at": params[13] if len(params) > 13 else None,
                "relationship_owner_id": params[14] if len(params) > 14 else None,
                "last_activity_at": params[15] if len(params) > 15 else None,
                "source_count": params[16] if len(params) > 16 else 0,
                "attempt_count": params[17] if len(params) > 17 else 0,
                "created_at": params[18] if len(params) > 18 else _now(),
                "updated_at": params[19] if len(params) > 19 else _now(),
                "first_addressed_at": None, "first_addressed_by_operator_id": None,
                "first_response_message_id": None, "reopened_count": 0,
                "last_reopened_at": None, "resolved_at": None,
            }
            self.communication_obligations[ob["id"]] = ob
            return "INSERT 0 1"
        if q.startswith("INSERT INTO communication_obligation_sources"):
            self.communication_obligation_sources.append({
                "obligation_id": params[0], "source_type": params[1],
                "source_id": params[2], "source_role": params[3],
                "occurred_at": params[4], "created_at": params[-1],
            })
            return "INSERT 0 1"
        if q.startswith("INSERT INTO communication_obligation_events"):
            self.communication_obligation_events.append({"obligation_id": params[0]})
            return "INSERT 0 1"
        if q.startswith("UPDATE communication_obligations"):
            oid = str(params[0])
            ob = self.communication_obligations.get(oid)
            if not ob:
                return "UPDATE 0"
            m_state = re.search(r"SET state = '([^']+)'", q)
            if m_state:
                ob["state"] = m_state.group(1)
            return "UPDATE 1"
        if q.startswith("INSERT INTO contact_meaningful_interactions"):
            self.contact_meaningful_interactions.append({"params": params})
            return "INSERT 0 1"
        if q.startswith("INSERT INTO sms_response_settings"):
            return "INSERT 0 1"
        if q.startswith("INSERT INTO communication_phone_associations") or q.startswith("UPDATE communication_phone_associations"):
            return "INSERT 0 1"
        if q.startswith("UPDATE sms_conversations SET assigned_operator_id = $1"):
            if "assigned_by_operator_id = $1" in q:
                conv_id = str(params[2])
                assigned_by = params[0]
            else:
                conv_id = str(params[3])
                assigned_by = params[2]
            conv = self.conversations.get(conv_id)
            if not conv:
                return "UPDATE 0"
            if conv.get("assigned_operator_id") is not None and "assigned_operator_id IS NULL" in q:
                return "UPDATE 0"
            conv["assigned_operator_id"] = params[0]
            conv["assigned_at"] = params[1]
            conv["assigned_by_operator_id"] = assigned_by
            return "UPDATE 1"
        # ── Phase 2E additive tables (audit/status/batch/identity) end ────
        # ── conversations ────────────────────────────────────────────────
        if q.startswith("UPDATE communication_suppressions SET scope = $2, reason = $3, source = $4, created_by = $5, expires_at = $6"):
            for row in self.communication_suppressions:
                if row["id"] == str(params[0]):
                    row["scope"] = params[1]
                    row["reason"] = params[2]
                    row["source"] = params[3]
                    row["created_by"] = params[4]
                    row["expires_at"] = params[5]
                    return "UPDATE 1"
            return "UPDATE 0"
        if q.startswith("UPDATE communication_suppressions SET revoked_at = $1, revoked_by = $2, revoked_by_operator_id = $4, revocation_reason = $5 WHERE id = $3"):
            for row in self.communication_suppressions:
                if row["id"] == str(params[2]) and not row.get("revoked_at"):
                    row["revoked_at"] = params[0]
                    row["revoked_by"] = params[1]
                    row["revoked_by_operator_id"] = params[3]
                    row["revocation_reason"] = params[4]
                    return "UPDATE 1"
            return "UPDATE 0"
        if q.startswith("UPDATE communication_suppressions SET scope = 'all'"):
            for row in self.communication_suppressions:
                if row["id"] == str(params[0]) and row.get("scope") != "all":
                    row["scope"] = "all"
                    if len(params) >= 4:
                        row["reason"] = params[1]
                        row["source"] = params[2]
                        row["created_by"] = params[3]
                    return "UPDATE 1"
            return "UPDATE 0"
        if q.startswith("INSERT INTO governance_audit_log"):
            if not hasattr(self, "governance_audit"):
                self.governance_audit = []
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
                r["channel"] == row["channel"]
                and r["address_key"] == row["address_key"]
                and r.get("organization_scope", "") == row["organization_scope"]
                and not r.get("revoked_at")
                for r in self.communication_suppressions
            ):
                self.communication_suppressions.append(row)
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
            org_clause_idx = None
            m = re.search(r"organization_id = \$(\d+)", q)
            if m:
                org_clause_idx = int(m.group(1)) - 1 - 3
            if org_clause_idx is not None and 0 <= org_clause_idx <= len(rest):
                org_value = rest[org_clause_idx]
                channels = rest[:org_clause_idx]
            else:
                org_value = None
                channels = rest
            updated = 0
            for row in self.communication_suppressions:
                if row["address_key"] != address_key or row.get("revoked_at"):
                    continue
                if row["channel"] not in channels:
                    continue
                row_org = row.get("organization_id")
                if "organization_id IS NULL" in q and org_clause_idx is None:
                    if row_org is not None:
                        continue
                elif org_value is not None and row_org is not None and row_org != org_value:
                    continue
                row["revoked_at"] = rev_now
                row["revoked_by"] = revoked_by
                updated += 1
            return f"UPDATE {updated}"
        if q.startswith("UPDATE communication_suppressions SET revoked_at = $1, revoked_by = $2 WHERE id = $3"):
            for row in self.communication_suppressions:
                if row["id"] == str(params[2]) and not row.get("revoked_at"):
                    row["revoked_at"] = params[0]
                    row["revoked_by"] = params[1]
                    return "UPDATE 1"
            return "UPDATE 0"
        if q.startswith("INSERT INTO sms_conversations"):
            conv = {
                "id": params[0], "organization_id": params[1],
                "entity_kind": params[2], "entity_id": params[3],
                "contact_phone": params[4], "contact_name": params[5],
                "status": "open", "opted_out_at": None, "opted_in_at": None,
                "last_message_at": params[6], "created_at": params[6],
                "deleted_at": None,
            }
            for existing in self.conversations.values():
                if (existing["organization_id"] == conv["organization_id"]
                        and existing["entity_kind"] == conv["entity_kind"]
                        and existing["entity_id"] == conv["entity_id"]
                        and existing.get("contact_phone") == conv["contact_phone"]
                        and not existing.get("deleted_at")):
                    return "INSERT 0"
            self.conversations[conv["id"]] = conv
            return "INSERT 0 1"
        if q.startswith("UPDATE sms_conversations SET"):
            if "SET organization_id = $1, entity_kind = $2, entity_id = $3, contact_name = $4, last_message_at = $5" in q:
                org, kind, entity_id, name, last_at, conv_id = params[:6]
                conv = self.conversations.get(str(conv_id))
                if conv is None or conv.get("deleted_at"):
                    return "UPDATE 0"
                conv.update({
                    "organization_id": org, "entity_kind": kind,
                    "entity_id": entity_id, "contact_name": name,
                    "last_message_at": last_at,
                })
                return "UPDATE 1"
            if "SET organization_id = $1, entity_kind = 'agent', entity_id = $2, contact_name = $3" in q:
                org, agent_id, name, conv_id = params[:4]
                conv = self.conversations.get(str(conv_id))
                if conv is None or conv.get("deleted_at") or conv.get("entity_kind") != "unknown":
                    return "UPDATE 0"
                conv.update({
                    "organization_id": org, "entity_kind": "agent",
                    "entity_id": agent_id, "contact_name": name,
                })
                return "UPDATE 1"
            if "status = 'closed'" in q or "status = 'open'" in q:
                conv = self.conversations.get(str(params[-1]))
                if conv is None:
                    return "UPDATE 0"
                if "status = 'closed'" in q:
                    conv["status"] = "closed"; conv["opted_out_at"] = params[0]
                else:
                    conv["status"] = "open"; conv["opted_in_at"] = params[0]
                conv["last_message_at"] = params[0]
                return "UPDATE 1"
            conv = self.conversations.get(str(params[-1]))
            if conv is None:
                return "UPDATE 0"
            if "last_message_at" in q:
                conv["last_message_at"] = params[0]
            if "last_inbound_at" in q:
                conv["last_inbound_at"] = params[0]
            if "last_outbound_at" in q:
                conv["last_outbound_at"] = params[0]
            if "last_human_outbound_at" in q and "$2" in q:
                try:
                    marker = int(params[1])
                except Exception:
                    marker = 1
                if marker == 0:
                    conv["last_human_outbound_at"] = params[0]
            return "UPDATE 1"
        # ── messages ─────────────────────────────────────────────────────
        if q.startswith("INSERT INTO sms_messages"):
            m_ins = re.search(
                r"INSERT INTO sms_messages \(([^)]*)\) VALUES \((.*)\)(?: ON CONFLICT|$)",
                q,
            )
            if not m_ins:
                raise AssertionError(f"MockDB sms insert parse failed: {q}")
            cols = [c.strip() for c in m_ins.group(1).split(",")]
            raw_vals = m_ins.group(2)
            if raw_vals.rstrip().endswith(")") and raw_vals.count("(") < raw_vals.count(")"):
                raw_vals = raw_vals.rstrip()[:-1]
            tokens = re.findall(r"'(?:[^']|'')*'|\$[0-9]+|NULL|[^,]+", raw_vals)
            values: dict = {}
            for col, token in zip(cols, tokens):
                tok = token.strip()
                if tok == "NULL":
                    val = None
                elif tok.startswith("'") and tok.endswith("'"):
                    val = tok[1:-1].replace("''", "'")
                elif re.match(r"^\$[0-9]+$", tok):
                    idx = int(tok[1:]) - 1
                    val = params[idx] if 0 <= idx < len(params) else None
                else:
                    val = tok
                values[col] = val

            if "ON CONFLICT (message_sid)" in q:
                sid = values.get("message_sid")
                if sid is not None and any(m.get("message_sid") == sid for m in self.messages):
                    return "INSERT 0 0"
            if "ON CONFLICT (organization_id, client_request_id)" in q:
                org = values.get("organization_id")
                req = values.get("client_request_id")
                if req and any(
                    m.get("organization_id") == org and m.get("client_request_id") == req
                    for m in self.messages
                ):
                    return "INSERT 0 0"

            conv = self.conversations.get(str(values.get("conversation_id"))) or {}
            if not values.get("organization_id"):
                values["organization_id"] = conv.get("organization_id")
            direction = values.get("direction") or "outbound"
            values.setdefault("status", "sent")
            values.setdefault("is_batch", 0)
            values.setdefault("num_media", 0)
            values.setdefault("operator_id", None)
            values.setdefault("origin", "inbound" if direction == "inbound" else ("batch" if int(values.get("is_batch") or 0) else "manual"))
            values.setdefault("provider_status", values.get("status"))
            values.setdefault("status_updated_at", values.get("created_at"))
            self.messages.append(values)
            return "INSERT 0 1"
        if q.startswith("UPDATE sms_messages SET body"):
            for m in self.messages:
                if m["id"] == str(params[1]) and (m.get("body") or "") == "":
                    m["body"] = params[0]
                    return "UPDATE 1"
            return "UPDATE 0"
        if q.startswith("UPDATE sms_messages SET message_sid = $1"):
            for m in self.messages:
                if m["id"] == str(params[5]):
                    m["message_sid"] = params[0]
                    m["status"] = "sent"
                    m["provider_status"] = params[1]
                    m["from_phone"] = params[2]
                    m["from_phone_key"] = params[3]
                    m["company_number"] = params[2]
                    m["status_updated_at"] = params[4]
                    return "UPDATE 1"
            return "UPDATE 0"
        if q.startswith("UPDATE sms_messages SET status = 'failed'"):
            for m in self.messages:
                if m["id"] == str(params[2]):
                    m["status"] = "failed"
                    m["provider_status"] = "failed"
                    m["error_code"] = params[0]
                    m["status_updated_at"] = params[1]
                    return "UPDATE 1"
            return "UPDATE 0"
        if q.startswith("UPDATE sms_messages SET status = $1, provider_status = $2"):
            for m in self.messages:
                if m["message_sid"] == params[4]:
                    m["status"] = params[0]
                    m["provider_status"] = params[1]
                    m["error_code"] = params[2]
                    m["status_updated_at"] = params[3]
                    return "UPDATE 1"
            return "UPDATE 0"
        if q.startswith("UPDATE sms_messages SET status"):
            for m in self.messages:
                if m["message_sid"] == params[1]:
                    m["status"] = params[0]
                    return "UPDATE 1"
            return "UPDATE 0"
        # ── reads ────────────────────────────────────────────────────────
        if q.startswith("INSERT INTO sms_conversation_reads"):
            self.reads[(params[0], params[1])] = params[2]
            return "INSERT 0 1"
        # ── entity DNC / contact mutations ───────────────────────────────
        # Batch-text delisting: conditional UPDATE clears list_id only while
        # the row still sits on the No Answer list (never clobbers a newer
        # assignment) and only when org-scope matches when supplied.
        if q.startswith("UPDATE leads SET list_id = NULL") or q.startswith("UPDATE agents SET list_id = NULL"):
            rows = self.leads if q.startswith("UPDATE leads") else self.agents
            row = rows.get(str(params[1]))
            if row is None or row.get("deleted_at"):
                return "UPDATE 0"
            if row.get("list_id") != params[2]:
                return "UPDATE 0"
            if len(params) > 3 and row.get("organization_id") and row["organization_id"] != params[3]:
                return "UPDATE 0"
            row["list_id"] = None
            row["updated_at"] = params[0]
            return "UPDATE 1"
        # Texted-back move: an inbound reply relocates the contact from the
        # No-Answer list to the dedicated Texted Back list (SmsService
        # ._move_to_texted_back). Guarded on the current list id.
        if q.startswith("UPDATE agents SET list_id = $1, updated_at = $2"):
            row = self.agents.get(str(params[2]))
            if row is None or row.get("deleted_at"):
                return "UPDATE 0"
            if row.get("list_id") != params[3]:
                return "UPDATE 0"
            if len(params) > 4 and row.get("organization_id") and row["organization_id"] != params[4]:
                return "UPDATE 0"
            row["list_id"] = params[0]
            row["updated_at"] = params[1]
            return "UPDATE 1"
        # Prospect texted-back move: leads move from ANY current list (including
        # NULL after a batch delist), so there is no source-list guard.
        if (
            q.startswith("UPDATE leads SET list_id = $1, updated_at = $2")
            and "IS DISTINCT FROM" in q
        ):
            row = self.leads.get(str(params[2]))
            if row is None or row.get("deleted_at"):
                return "UPDATE 0"
            if len(params) > 3 and row.get("organization_id") and row["organization_id"] != params[3]:
                return "UPDATE 0"
            if row.get("list_id") == params[0]:
                return "UPDATE 0"
            row["list_id"] = params[0]
            row["updated_at"] = params[1]
            return "UPDATE 1"
        for table, attr in (("agents", "agents"), ("leads", "leads"), ("buyers", "buyers")):
            if q.startswith(f"UPDATE {table} SET"):
                row = getattr(self, attr).get(str(params[-1]))
                if row is None or row.get("deleted_at"):
                    return "UPDATE 0"
                if "do_not_contact = 1" in q:
                    row["do_not_contact"] = 1
                elif "do_not_contact = 0" in q:
                    row["do_not_contact"] = 0
                row["updated_at"] = params[0]
                if "last_contacted_at" in q:
                    row["last_contacted_at"] = params[0]
                return "UPDATE 1"
        # ── message_logs mirror ──────────────────────────────────────────
        if q.startswith("INSERT INTO message_logs"):
            # (id, lead_id, template_key, message_sid, operator_id, created_at)
            self.message_logs.append({
                "id": params[0], "lead_id": params[1], "channel": "sms",
                "template_key": params[2], "message_sid": params[3],
                "status": "sent", "operator_id": params[4],
                "created_at": params[5],
            })
            return "INSERT 0 1"
        # ── message_logs status mirror (update_message_status) ───────────────
        if q.startswith("UPDATE message_logs SET status"):
            updated = 0
            for log in self.message_logs:
                if log.get("message_sid") == params[1]:
                    log["status"] = params[0]
                    updated += 1
            return f"UPDATE {updated}"
        # ── message media / staged uploads ──────────────────────────────────
        if q.startswith("INSERT INTO sms_message_media"):
            key = (str(params[1]), int(params[2]))
            if any((str(m["message_id"]), int(m["ordinal"])) == key
                   for m in self.sms_message_media):
                return "INSERT 0"
            self.sms_message_media.append({
                "id": str(params[0]), "message_id": str(params[1]),
                "ordinal": int(params[2]), "r2_key": params[3],
                "content_type": params[4], "byte_size": int(params[5]),
                "filename": params[6], "created_at": params[7],
            })
            return "INSERT 0 1"
        if q.startswith("INSERT INTO sms_media_uploads"):
            self.sms_media_uploads[str(params[0])] = {
                "id": str(params[0]), "organization_id": params[1],
                "r2_key": params[2], "content_type": params[3],
                "byte_size": int(params[4]), "filename": params[5],
                "created_by": params[6], "created_at": params[7],
            }
            return "INSERT 0 1"
        if q.startswith("DELETE FROM sms_media_uploads WHERE id = $1"):
            existed = self.sms_media_uploads.pop(str(params[0]), None)
            return "DELETE 1" if existed else "DELETE 0"
        # ── sms_templates soft-delete (delete_sms_template) ──────────────────
        if q.startswith("UPDATE sms_templates SET deleted_at"):
            row = self.sms_templates.get(str(params[1]))
            if row is None or row.get("deleted_at"):
                return "UPDATE 0"
            row["deleted_at"] = params[0]
            row["updated_at"] = params[0]
            return "UPDATE 1"
        # ── campaign list "Texted" stamping (SmsService._mark_lists_texted) ──
        if q.startswith("UPDATE campaign_lists SET last_texted_at"):
            org = params[2] if len(params) > 2 else None
            updated = 0
            for list_id in params[1]:
                row = self.campaign_lists.get(list_id)
                if row is None or row.get("deleted_at"):
                    continue
                if org is not None and row.get("organization_id") and row["organization_id"] != org:
                    continue
                row["last_texted_at"] = params[0]
                updated += 1
            return f"UPDATE {updated}"
        if "operator_call_occupancy" in q or "contact_reservations" in q or "active_call_sessions" in q:
            return "UPDATE 0"
        if q.startswith("UPDATE leads SET assigned_caller_id") or q.startswith("UPDATE agents SET assigned_caller_id"):
            return "UPDATE 1"
        raise AssertionError(f"MockDB.execute unhandled: {q}")

    async def executemany(self, query, args):
        raise AssertionError("MockDB.executemany unhandled")

    def acquire(self):
        return self

    def transaction(self):
        return _Txn()

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        return False
