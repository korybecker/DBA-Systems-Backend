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

    # ── seed helpers ────────────────────────────────────────────────────────

    def add_operator(self, op_id, username, role="admin", org=None,
                     prospect_access=1, agent_access=1, buyer_access=0,
                     password="Password123!"):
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
                  phone_secondary=None, brokerage=None, created_at=None):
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
                 list_id=None, lead_source=None):
        self.leads[lead_id] = {
            "id": lead_id, "owner_name": owner_name, "owner_phone": owner_phone,
            "address": address or "123 Main St, Nashville, TN 37201",
            "organization_id": org, "do_not_contact": do_not_contact,
            "agent_id": agent_id, "deleted_at": None,
            "last_contacted_at": None, "updated_at": _now(),
            "created_at": created_at or _now(),
            "list_id": list_id, "lead_source": lead_source,
        }

    def add_buyer(self, buyer_id, full_name, phone, org=None, do_not_contact=0,
                  markets=None):
        self.buyers[buyer_id] = {
            "id": buyer_id, "full_name": full_name, "phone": phone,
            "email": f"{buyer_id}@example.com", "organization_id": org,
            "do_not_contact": do_not_contact, "deleted_at": None,
            "updated_at": _now(), "markets": markets or [],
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
            "SELECT id, created_at FROM communication_suppressions "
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
                        and conv["contact_phone"] == phone and not conv.get("deleted_at")):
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
                    row["organization_name"] = None
                    # Approved by default so login proceeds (test fixture).
                    row["organization_is_approved"] = 1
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
        if "SELECT id, organization_id FROM call_logs WHERE call_sid" in q:
            row = self.call_logs.get(str(params[0])) if hasattr(self, "call_logs") else None
            if row:
                return {"id": row.get("id", str(params[0])), "organization_id": row.get("organization_id")}
            return None
        raise AssertionError(f"MockDB.fetchrow unhandled: {q}")

    async def fetch(self, query, *params):
        q = _norm(query)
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
        # ── conversations ────────────────────────────────────────────────
        if q.startswith("UPDATE communication_suppressions SET scope = 'all'"):
            for row in self.communication_suppressions:
                if row["id"] == str(params[0]) and row.get("scope") != "all":
                    row["scope"] = "all"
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
            conv["last_message_at"] = params[0]
            return "UPDATE 1"
        # ── messages ─────────────────────────────────────────────────────
        if q.startswith("INSERT INTO sms_messages"):
            direction = "inbound" if " 'inbound'" in q else "outbound"
            if "ON CONFLICT (message_sid)" in q:
                sid = params[3]
                if any(m["message_sid"] == sid for m in self.messages):
                    return "INSERT 0"
            if direction == "outbound":
                # (id, conversation_id, body, message_sid, operator_id,
                #  created_at, num_media, is_batch)
                created_at = params[-3] if len(params) >= 3 else None
                num_media = int(params[-2]) if len(params) >= 2 else 0
                is_batch = int(params[-1]) if len(params) >= 1 else 0
            else:
                # Inbound omits is_batch from the column list (DB default 0).
                created_at = params[-2] if len(params) >= 2 else None
                num_media = int(params[-1]) if len(params) >= 5 else 0
                is_batch = 0
            message = {
                "id": params[0], "conversation_id": params[1],
                "direction": direction, "body": params[2], "status": "sent",
                "message_sid": params[3] if len(params) > 3 else None,
                "operator_id": params[4] if len(params) > 4 and direction == "outbound" else None,
                "created_at": created_at,
                "num_media": num_media,
                "is_batch": is_batch,
            }
            self.messages.append(message)
            return "INSERT 0 1"
        if q.startswith("UPDATE sms_messages SET body"):
            for m in self.messages:
                if m["id"] == str(params[1]) and (m.get("body") or "") == "":
                    m["body"] = params[0]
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
