"""
backend/work/commitments.py

Authoritative personal commitment queue support (Phase 3 correction pass).

Responsibility follows actual work assignment:
- events: event.assigned_operator_id, else contact owner;
- callbacks: obligation.assigned_operator_id, else linked event assignee, else
  contact owner;
- SMS response obligations: conversation assigned_operator_id, else owner;
- SMS conversation commitments: commitment assignee, conversation assignee,
  else owner.

Deadlines:
- callbacks: needs_callback is actionable now (not overdue); scheduled is
  overdue only after scheduled_for (same as CallbackService);
- SMS response: business-hours deadline via authoritative
  sms.workflow.response_deadline_for + org settings (newly received texts are
  not immediately overdue);
- conversation commitments: pending scheduled_for < now;
- events: pending event_time < now. Events linked to callback obligations or
  conversation commitments are deduplicated by their link.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import Any, Optional

from inventory.eligibility import ENTITY_CONFIG, normalize_domain
from sms.response import SmsResponseService
from sms.workflow import response_deadline_for

FOLLOW_UP_HORIZON_DAYS = 7


def _now() -> datetime:
    return datetime.now(timezone.utc)


def _parse_dt(value: Any) -> Optional[datetime]:
    if not value:
        return None
    try:
        text = str(value).strip().replace("Z", "+00:00")
        dt = datetime.fromisoformat(text)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.astimezone(timezone.utc)
    except Exception:
        return None


def _sms_kind(entity: str) -> str:
    return "prospect" if entity == "lead" else entity


def _kind_to_entity(kind: str) -> Optional[str]:
    if kind in ("lead", "prospect"):
        return "lead"
    if kind in ("agent", "buyer"):
        return kind
    return None


async def _settings_for(db, org_id: str, cache: dict) -> dict:
    if org_id not in cache:
        try:
            cache[org_id] = await SmsResponseService(db).get_settings(org_id)
        except Exception:
            cache[org_id] = {}
    return cache[org_id]


async def collect_commitments(
    db,
    *,
    entity: str,
    organization_id: Optional[str],
    operator_id: str,
    now: Optional[datetime] = None,
) -> dict[str, list[dict]]:
    """Return {'due': [...], 'overdue': [...]} contact-grouped commitment rows.

    Delegates to the Phase 5B canonical commitment projection so My Work,
    Dashboard, Calendar and the timeline share one responsibility/lifecycle
    definition (including relationship check-ins and resolved SMS/event links).
    """
    from commitments.service import collect_operator_commitments, group_operator_commitments

    now_dt = (now or _now()).astimezone(timezone.utc)
    commitments = await collect_operator_commitments(
        db,
        entity=entity,
        organization_id=organization_id,
        operator_id=operator_id,
        now=now_dt,
    )
    return group_operator_commitments(commitments, now=now_dt)


async def commitment_contact_ids(
    db,
    *,
    entity: str,
    queue: str,
    organization_id: Optional[str],
    operator_id: str,
    now: Optional[datetime] = None,
) -> tuple[list[dict], int]:
    result = await collect_commitments(
        db, entity=entity, organization_id=organization_id,
        operator_id=operator_id, now=now,
    )
    rows = result["overdue"] if queue == "overdue" else result["due"]
    return rows, len(rows)

async def collect_commitments_bulk(
    db,
    *,
    entity: str,
    organization_id: Optional[str],
    operator_ids: list[str],
    now: Optional[datetime] = None,
) -> dict[str, dict[str, list[dict]]]:
    """Batched canonical commitments for Phase 4 workload/performance.

    Delegates to the Phase 5 set-based canonical projection so My Work,
    Dashboard, Calendar, contact timelines and Analytics share one eligibility
    rule-set (parked/check-in/suppression/responsibility/SMS SLA/linked event
    priority) and query failures propagate instead of silently becoming zero.
    """
    from commitments.service import collect_commitments_bulk as canonical_bulk

    return await canonical_bulk(
        db,
        entity=entity,
        organization_id=organization_id,
        operator_ids=operator_ids,
        now=now,
    )
