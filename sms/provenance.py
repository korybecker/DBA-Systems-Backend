"""
backend/sms/provenance.py

Read-only SMS conversation provenance resolution. Uses existing conversation
identity history and merge audit records to determine which time intervals of a
current conversation are safely attributable to the requesting viewer's
licensed domains. Historical content from another domain/contact is never
invented or rewritten; ambiguous provenance fails closed.
"""

from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone
from typing import Any, Optional

UTC = timezone.utc
KNOWN_KINDS = ("agent", "buyer", "prospect")
UNKNOWN_MARKER = ("unknown", None)


def parse_dt(value: Any) -> Optional[datetime]:
    if not value:
        return None
    try:
        text = str(value).strip().replace("Z", "+00:00")
        dt = datetime.fromisoformat(text)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=UTC)
        return dt.astimezone(UTC)
    except (TypeError, ValueError):
        return None


def _norm_kind(value: Any) -> Optional[str]:
    if value == "lead":
        return "prospect"
    return value if value in KNOWN_KINDS else None


def _known_state(state: Any) -> Optional[tuple[str, str]]:
    if not state or len(state) != 2:
        return None
    sk = _norm_kind(state[0])
    sid = state[1]
    return (sk, sid) if (sk and sid) else None


def _parse_meta(raw: Any) -> dict[str, Any]:
    if isinstance(raw, dict):
        return raw
    if not raw:
        return {}
    try:
        parsed = json.loads(raw)
        return parsed if isinstance(parsed, dict) else {}
    except (TypeError, ValueError):
        return {}


def intervals_are_unrestricted(intervals: Optional[list[tuple[Optional[datetime], Optional[datetime]]]]) -> bool:
    if not intervals:
        return False
    return any(start is None and end is None for start, end in intervals)


def timestamp_authorized(value: Any, intervals: list[tuple[Optional[datetime], Optional[datetime]]]) -> bool:
    if intervals_are_unrestricted(intervals):
        return True
    ts = parse_dt(value)
    if ts is None:
        return False
    for start, end in intervals:
        if (start is None or ts >= start) and (end is None or ts < end):
            return True
    return False


def add_interval_sql_clause(
    intervals: list[tuple[Optional[datetime], Optional[datetime]]],
    column: str,
    params: list[Any],
) -> str:
    """Append interval params and return a SQL predicate (empty = unrestricted)."""
    if intervals_are_unrestricted(intervals):
        return ""
    if not intervals:
        return "FALSE"
    parts: list[str] = []
    for start, end in intervals:
        piece = "TRUE"
        if start is not None:
            params.append(start.isoformat())
            piece += f" AND ({column})::timestamptz >= (${len(params)}::text)::timestamptz"
        if end is not None:
            params.append(end.isoformat())
            piece += f" AND ({column})::timestamptz < (${len(params)}::text)::timestamptz"
        parts.append(f"({piece})")
    return "(" + " OR ".join(parts) + ")"


async def _load_graph(db, organization_id: str, conversation_ids: list[str]):
    convs: dict[str, dict[str, Any]] = {}
    if not conversation_ids:
        return convs, {}, {}, {}
    rows = await db.fetch(
        """
        SELECT id, organization_id, entity_kind, entity_id, created_at, deleted_at,
               assigned_operator_id
        FROM sms_conversations
        WHERE organization_id = $1 AND id = ANY($2::TEXT[])
        """,
        organization_id, conversation_ids,
    )
    for r in rows:
        convs[r["id"]] = dict(r)
    hist: dict[str, list[dict[str, Any]]] = {}
    hist_loaded: set[str] = set()
    attempted = set(convs.keys())
    for _ in range(25):
        to_load = [cid for cid in convs if cid not in hist_loaded]
        if to_load:
            hrows = await db.fetch(
                """
                SELECT * FROM sms_conversation_identity_history
                WHERE conversation_id = ANY($1::TEXT[])
                ORDER BY conversation_id ASC, (created_at)::timestamptz ASC, id ASC
                """,
                to_load,
            )
            for h in hrows:
                hist.setdefault(h["conversation_id"], []).append(dict(h))
            hist_loaded.update(to_load)
        refs: set[str] = set()
        for events in hist.values():
            for ev in events:
                meta = _parse_meta(ev.get("metadata") or ev.get("metadata_json"))
                for key in ("merged_conversation_id", "target_conversation_id"):
                    ref = meta.get(key)
                    if ref and ref not in convs and ref not in attempted:
                        refs.add(ref)
        if not refs:
            break
        attempted.update(refs)
        extra = await db.fetch(
            """
            SELECT id, organization_id, entity_kind, entity_id, created_at, deleted_at,
                   assigned_operator_id
            FROM sms_conversations
            WHERE organization_id = $1 AND id = ANY($2::TEXT[])
            """,
            organization_id, list(refs),
        )
        if not extra:
            break
        for r in extra:
            convs[r["id"]] = dict(r)

    nodes: dict[str, dict[str, Any]] = {}
    for cid, conv in convs.items():
        events = hist.get(cid, [])
        intervals: list[tuple[datetime, Optional[datetime], tuple[Any, Any]]] = []
        created_dt = parse_dt(conv.get("created_at"))
        if events:
            state = (events[0].get("previous_entity_kind"), events[0].get("previous_entity_id"))
            pos = created_dt or parse_dt(events[0].get("created_at"))
        else:
            state = (conv.get("entity_kind"), conv.get("entity_id"))
            pos = created_dt
        for ev in events:
            ev_time = parse_dt(ev.get("created_at"))
            if ev.get("event_type") == "merged_into_conversation":
                if pos is not None and ev_time is not None:
                    intervals.append((pos, ev_time, state))
                state = None
                pos = None
                break
            new_state = (ev.get("new_entity_kind"), ev.get("new_entity_id"))
            if new_state != state:
                if pos is not None and ev_time is not None:
                    intervals.append((pos, ev_time, state))
                state = new_state
                pos = ev_time or pos
        if state is not None and pos is not None:
            intervals.append((pos, None, state))
        ever_known: set[tuple[str, str]] = set()
        for _s, _e, st in intervals:
            known = _known_state(st)
            if known:
                ever_known.add(known)
        nodes[cid] = {
            "conv": conv,
            "events": events,
            "states": intervals,
            "created": created_dt,
            "deleted": parse_dt(conv.get("deleted_at")),
            "ever_known": ever_known,
        }

    edges: dict[tuple[str, str], dict[str, Any]] = {}
    unknown_merges: list[tuple[str, datetime]] = []
    for cid, node in nodes.items():
        for ev in node["events"]:
            ev_time = parse_dt(ev.get("created_at"))
            ev_type = ev.get("event_type")
            meta = _parse_meta(ev.get("metadata") or ev.get("metadata_json"))
            if ev_type == "merged_conversation":
                src_id = meta.get("merged_conversation_id")
                if not src_id or src_id not in convs:
                    if ev_time:
                        unknown_merges.append((cid, ev_time))
                    continue
                src_events = hist.get(src_id, [])
                src_into = next(
                    (e for e in src_events if e.get("event_type") == "merged_into_conversation"),
                    None,
                )
                src_meta = _parse_meta(
                    (src_into or {}).get("metadata") or (src_into or {}).get("metadata_json")
                )
                target_new = (ev.get("new_entity_kind"), ev.get("new_entity_id"))
                target_prev = (ev.get("previous_entity_kind"), ev.get("previous_entity_id"))
                confirmed = bool(
                    ev.get("reason") == "confirmed_merge"
                    and src_into
                    and src_into.get("reason") == "confirmed_merge"
                    and src_meta.get("merged_conversation_id", src_id) == src_id
                    and (not src_meta.get("target_conversation_id") or src_meta.get("target_conversation_id") == cid)
                    and (src_into.get("new_entity_kind"), src_into.get("new_entity_id")) in (target_new, target_prev)
                    and ev_time is not None
                )
                edges[(src_id, cid)] = {
                    "child": src_id,
                    "parent": cid,
                    "merge_time": ev_time or parse_dt((src_into or {}).get("created_at")),
                    "confirmed": confirmed,
                    "target_contact": _known_state(target_prev) or _known_state(target_new),
                }
            elif ev_type == "merged_into_conversation":
                parent_id = meta.get("target_conversation_id")
                if parent_id and parent_id in convs and (cid, parent_id) not in edges:
                    edges[(cid, parent_id)] = {
                        "child": cid,
                        "parent": parent_id,
                        "merge_time": ev_time,
                        "confirmed": False,
                        "target_contact": None,
                    }
    children: dict[str, list[dict[str, Any]]] = {}
    for edge in edges.values():
        if edge.get("merge_time") is not None:
            children.setdefault(edge["parent"], []).append(edge)
    return convs, nodes, children, unknown_merges


def _state_at(node: dict[str, Any], t: datetime, active_end: Optional[datetime]) -> Any:
    created = node.get("created")
    if created is not None and t < created:
        return None
    if active_end is not None and t >= active_end:
        return None
    if node.get("deleted") is not None and not node.get("events"):
        if t >= node["deleted"]:
            return None
    for start, end, state in node["states"]:
        if t >= start and (end is None or t < end):
            return state
    return None


def _authorize_intervals_from_graph(
    convs: dict[str, dict[str, Any]],
    nodes: dict[str, dict[str, Any]],
    children: dict[str, list[dict[str, Any]]],
    unknown_merges: list[tuple[str, datetime]],
    conversations: dict[str, str],
    allowed_kinds: Optional[list[str]],
    target_contact: Optional[tuple[str, str]] = None,
) -> dict[str, list[tuple[Optional[datetime], Optional[datetime]]]]:
    """Compute authorized intervals from a loaded identity/merge graph.

    Domain authorization checks the historical provenance kind against
    `allowed_kinds`. Exact-contact authorization additionally requires the
    attributable historical state to be that contact (legitimate confirmed
    unknown associations still resolve to their target contact). Ambiguous
    provenance always fails closed.
    """
    allowed = set(allowed_kinds) if allowed_kinds is not None else None
    target: Optional[tuple[str, str]] = None
    if target_contact is not None:
        target_kind = _norm_kind(target_contact[0])
        if target_kind and target_contact[1]:
            target = (target_kind, str(target_contact[1]))
    result: dict[str, list[tuple[Optional[datetime], Optional[datetime]]]] = {}
    for root_id, current_kind in conversations.items():
        root_conv = convs.get(root_id)
        if not root_conv or root_conv.get("deleted_at") is not None:
            result[root_id] = []
            continue
        tree_nodes: list[dict[str, Any]] = [{
            "id": root_id, "parent": None, "active_end": None,
            "edge": None, "path_confirmed": True, "is_root": True,
        }]
        seen = {root_id}
        queue = [tree_nodes[0]]
        while queue:
            parent = queue.pop(0)
            for edge in sorted(
                children.get(parent["id"], []),
                key=lambda e: e.get("merge_time") or datetime.min.replace(tzinfo=UTC),
            ):
                cid = edge["child"]
                if cid in seen:
                    continue
                seen.add(cid)
                entry = {
                    "id": cid,
                    "parent": parent["id"],
                    "active_end": edge.get("merge_time"),
                    "edge": edge,
                    "path_confirmed": bool(parent["path_confirmed"] and edge.get("confirmed")),
                    "is_root": False,
                }
                tree_nodes.append(entry)
                queue.append(entry)
        boundaries: set[datetime] = set()
        min_start: Optional[datetime] = None
        for tn in tree_nodes:
            node = nodes.get(tn["id"])
            if not node:
                continue
            if node.get("created"):
                boundaries.add(node["created"])
                min_start = node["created"] if min_start is None else min(min_start, node["created"])
            for st_start, st_end, _st in node["states"]:
                boundaries.add(st_start)
                if st_end:
                    boundaries.add(st_end)
                if min_start is None or st_start < min_start:
                    min_start = st_start
            if tn.get("active_end"):
                boundaries.add(tn["active_end"])
        for parent_id, merge_time in unknown_merges:
            if any(tn["id"] == parent_id for tn in tree_nodes):
                boundaries.add(merge_time)
                if min_start is None or merge_time < min_start:
                    min_start = merge_time
        if not boundaries or min_start is None:
            result[root_id] = []
            continue
        sorted_bounds = sorted(boundaries)
        if sorted_bounds[0] > min_start:
            sorted_bounds.insert(0, min_start)
        raw_intervals: list[tuple[datetime, Optional[datetime]]] = []
        for idx, seg_start in enumerate(sorted_bounds):
            seg_end = sorted_bounds[idx + 1] if idx + 1 < len(sorted_bounds) else None
            if seg_end is not None and seg_end <= seg_start:
                continue
            possible: set[tuple[Any, Any]] = set()
            ambiguous = False
            for tn in tree_nodes:
                node = nodes.get(tn["id"])
                if not node:
                    continue
                st = _state_at(node, seg_start, tn.get("active_end"))
                if st is None:
                    continue
                known = _known_state(st)
                if known:
                    possible.add(known)
                elif tn["is_root"] and current_kind == "unknown":
                    possible.add(UNKNOWN_MARKER)
                elif (
                    not tn["is_root"]
                    and tn["path_confirmed"]
                    and not node["ever_known"]
                    and tn.get("edge")
                    and tn["edge"].get("target_contact")
                ):
                    possible.add(tn["edge"]["target_contact"])
                else:
                    ambiguous = True
            for parent_id, merge_time in unknown_merges:
                if any(tn["id"] == parent_id for tn in tree_nodes) and seg_start < merge_time:
                    ambiguous = True
            if ambiguous or len(possible) != 1:
                continue
            prov_kind, prov_id = next(iter(possible))
            if target is not None:
                if prov_kind == "unknown" or (prov_kind, str(prov_id)) != target:
                    continue
                if allowed is not None and prov_kind not in allowed:
                    continue
            elif prov_kind == "unknown":
                if allowed is not None and "unknown" not in allowed:
                    continue
            elif allowed is not None and prov_kind not in allowed:
                continue
            if raw_intervals and raw_intervals[-1][1] == seg_start:
                raw_intervals[-1] = (raw_intervals[-1][0], seg_end)
            else:
                raw_intervals.append((seg_start, seg_end))
        if (
            len(raw_intervals) == 1
            and raw_intervals[0][1] is None
            and (raw_intervals[0][0] is None or raw_intervals[0][0] <= min_start)
        ):
            result[root_id] = [(None, None)]
        else:
            result[root_id] = raw_intervals
    return result


async def authorized_intervals_for_conversations(
    db,
    *,
    organization_id: str,
    conversations: dict[str, str],
    allowed_kinds: Optional[list[str]],
    target_contact: Optional[tuple[str, str]] = None,
) -> dict[str, list[tuple[Optional[datetime], Optional[datetime]]]]:
    """Return authorized content intervals per active conversation ID.

    `conversations` maps conversation_id -> current entity_kind. An interval
    list containing (None, None) means the full thread is authorized. Empty
    list means no content is authorized. Ambiguous provenance fails closed.
    When `target_contact` is supplied, only history safely attributable to that
    exact contact (and allowed domain) is authorized.
    """
    if not conversations:
        return {}
    if allowed_kinds is None and target_contact is None:
        return {cid: [(None, None)] for cid in conversations}
    convs, nodes, children, unknown_merges = await _load_graph(
        db, organization_id, list(conversations.keys()),
    )
    return _authorize_intervals_from_graph(
        convs, nodes, children, unknown_merges, conversations,
        allowed_kinds, target_contact=target_contact,
    )


async def authorized_contact_intervals(
    db,
    *,
    organization_id: str,
    contact_kind: str,
    contact_id: str,
    allowed_kinds: Optional[list[str]],
) -> dict[str, list[tuple[Optional[datetime], Optional[datetime]]]]:
    """Authorized intervals for active conversations linked to one contact.

    Finds conversations whose current identity or identity history references
    the contact, expands their merge graph through the shared provenance
    loader, and returns exact-contact intervals per active target conversation.
    """
    kind = _norm_kind(contact_kind)
    if not kind or not contact_id:
        return {}
    if allowed_kinds is not None and kind not in set(allowed_kinds):
        return {}
    rows = await db.fetch(
        """
        SELECT DISTINCT c.id
        FROM sms_conversations c
        WHERE c.organization_id = $1
          AND (
            (c.entity_kind = $2 AND c.entity_id = $3)
            OR EXISTS (
                SELECT 1 FROM sms_conversation_identity_history h
                WHERE h.conversation_id = c.id AND h.organization_id = $1
                  AND (
                    (h.previous_entity_kind = $2 AND h.previous_entity_id = $3)
                    OR (h.new_entity_kind = $2 AND h.new_entity_id = $3)
                  )
            )
          )
        """,
        organization_id, kind, str(contact_id),
    )
    initial_ids = [str(r["id"]) for r in rows or [] if r.get("id")]
    if not initial_ids:
        return {}
    convs, nodes, children, unknown_merges = await _load_graph(
        db, organization_id, initial_ids,
    )
    roots = {
        cid: conv.get("entity_kind")
        for cid, conv in convs.items()
        if conv.get("deleted_at") is None
    }
    if not roots:
        return {}
    return _authorize_intervals_from_graph(
        convs, nodes, children, unknown_merges, roots, allowed_kinds,
        target_contact=(kind, str(contact_id)),
    )


async def _fetch_authorized_messages(
    db,
    *,
    organization_id: Optional[str],
    restricted: dict[str, list[tuple[Optional[datetime], Optional[datetime]]]],
) -> dict[str, list[dict[str, Any]]]:
    """Fetch messages for restricted conversations in one bounded query."""
    if not restricted:
        return {}
    params: list[Any] = []
    if organization_id:
        params.append(organization_id)
        org_clause = f"organization_id = ${len(params)} AND "
    else:
        org_clause = ""
    pieces: list[str] = []
    for cid, intervals in restricted.items():
        params.append(cid)
        cid_p = len(params)
        iv_clause = add_interval_sql_clause(intervals, "created_at", params)
        if not iv_clause:
            iv_clause = "TRUE"
        elif iv_clause == "FALSE":
            continue
        pieces.append(f"(conversation_id = ${cid_p} AND {iv_clause})")
    if not pieces:
        return {}
    rows = await db.fetch(
        f"""
        SELECT conversation_id, id, direction, body, num_media, created_at,
               origin, is_batch, classification, from_phone, to_phone
        FROM sms_messages
        WHERE {org_clause}({' OR '.join(pieces)})
        ORDER BY conversation_id ASC, (created_at)::timestamptz DESC, id DESC
        """,
        *params,
    )
    out: dict[str, list[dict[str, Any]]] = {}
    for r in rows:
        row = dict(r)
        out.setdefault(row["conversation_id"], []).append(row)
    return out


async def apply_authorization_to_conversation_rows(
    db,
    rows: list[dict[str, Any]],
    *,
    organization_id: Optional[str],
    allowed_kinds: Optional[list[str]],
    operator_id: Optional[str],
) -> list[dict[str, Any]]:
    """Filter conversation-row previews/unread/timestamps to authorized history.

    Mutates and returns the rows. Conversations whose entire active thread is
    authorized (the common case) receive no extra message query.
    """
    if allowed_kinds is None or not organization_id or not rows:
        return rows
    conversations = {
        row.get("id"): row.get("entity_kind")
        for row in rows
        if row.get("id") and row.get("entity_kind") in ("agent", "buyer", "prospect", "unknown")
    }
    if not conversations:
        return rows
    intervals_map = await authorized_intervals_for_conversations(
        db, organization_id=organization_id,
        conversations=conversations, allowed_kinds=allowed_kinds,
    )
    restricted = {
        cid: intervals
        for cid, intervals in intervals_map.items()
        if not intervals_are_unrestricted(intervals)
    }
    if not restricted:
        return rows
    messages_by_conv = await _fetch_authorized_messages(
        db, organization_id=organization_id, restricted=restricted,
    )
    read_cursors: dict[str, str] = {}
    if operator_id:
        try:
            read_rows = await db.fetch(
                """
                SELECT conversation_id, last_read_message_at
                FROM sms_conversation_reads
                WHERE operator_id = $1 AND conversation_id = ANY($2::TEXT[])
                """,
                operator_id, list(restricted.keys()),
            )
            read_cursors = {
                r["conversation_id"]: r.get("last_read_message_at")
                for r in read_rows if r.get("conversation_id")
            }
        except Exception:
            read_cursors = {}
    for row in rows:
        cid = row.get("id")
        if cid not in restricted:
            continue
        msgs = messages_by_conv.get(cid, [])
        latest = msgs[0] if msgs else None
        latest_inbound = next((m for m in msgs if m.get("direction") == "inbound"), None)
        latest_outbound = next((m for m in msgs if m.get("direction") == "outbound"), None)
        latest_human_out = next(
            (m for m in msgs if m.get("direction") == "outbound" and not m.get("is_batch")), None
        )
        cursor = parse_dt(read_cursors.get(cid))
        unread = 0
        for m in msgs:
            if m.get("direction") != "inbound":
                continue
            mt = parse_dt(m.get("created_at"))
            if mt is not None and (cursor is None or mt > cursor):
                unread += 1
        if "last_message_body" in row:
            row["last_message_body"] = latest.get("body") if latest else None
        if "last_message_direction" in row:
            row["last_message_direction"] = latest.get("direction") if latest else None
        if "last_message_num_media" in row:
            row["last_message_num_media"] = latest.get("num_media") if latest else 0
        if "last_message_created_at" in row:
            row["last_message_created_at"] = latest.get("created_at") if latest else None
        if "last_message_origin" in row:
            row["last_message_origin"] = latest.get("origin") if latest else None
        if "last_message_is_batch" in row:
            row["last_message_is_batch"] = latest.get("is_batch") if latest else None
        if "last_message_classification" in row:
            row["last_message_classification"] = latest.get("classification") if latest else None
        if "last_message_at" in row:
            row["last_message_at"] = (
                latest.get("created_at") if latest else (row.get("created_at") or "")
            )
        if "last_inbound_at" in row:
            row["last_inbound_at"] = latest_inbound.get("created_at") if latest_inbound else None
        if "last_outbound_at" in row:
            row["last_outbound_at"] = latest_outbound.get("created_at") if latest_outbound else None
        if "last_human_outbound_at" in row:
            row["last_human_outbound_at"] = latest_human_out.get("created_at") if latest_human_out else None
        if "last_inbound_contact_phone" in row:
            row["last_inbound_contact_phone"] = latest_inbound.get("from_phone") if latest_inbound else None
        if "last_inbound_company_number" in row:
            row["last_inbound_company_number"] = latest_inbound.get("to_phone") if latest_inbound else None
        if "unread_count" in row:
            row["unread_count"] = unread
    return rows
