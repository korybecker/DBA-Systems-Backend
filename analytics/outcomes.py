"""
backend/analytics/outcomes.py

Phase 2D foundational outcome metrics (structured outcomes authoritative for
new records; dual-era legacy fallback for historical rows without fabricating
historical outcomes). Not a dashboard redesign — supplies counts and
attribution breakdowns for employee contribution, relationship ownership,
contact type, and descriptive responsibility metadata.
"""

from __future__ import annotations

from typing import Any, Optional

_METRIC_KEYS = (
    "outbound_attempts",
    "human_contacts",
    "productive_conversations",
    "requested_callbacks",
    "successful_callbacks",
    "appointments_booked",
    "appointments_assigned",
    "appointments_completed",
    "appointment_no_shows",
    "dnc_requests",
    "wrong_numbers",
    "outstanding_required_outcomes",
)

_LEGACY_NEGATIVE = (
    "'No Answer'", "'No Answer (VM Drop)'", "'missed'", "'busy'", "'failed'"
)
_NEGATIVE_SQL = ", ".join(_LEGACY_NEGATIVE)
_HUMAN_OUTCOMES_SQL = (
    "'brief_contact','productive_conversation','requested_callback',"
    "'not_interested','do_not_contact'"
)

_CALL_FLAGS_CTE = f"""
WITH calls AS (
    SELECT
        cl.*,
        COALESCE(
            cl.initiated_by_operator_id,
            cl.answered_by_operator_id,
            (
                SELECT op.id FROM operators op
                WHERE op.deleted_at IS NULL
                  AND LOWER(op.username) = LOWER(COALESCE(cl.operator_id, ''))
                  AND (
                      cl.organization_id IS NULL
                      OR op.organization_id = cl.organization_id
                  )
                LIMIT 1
            )
        ) AS employee_id,
        CASE
            WHEN cl.buyer_id IS NOT NULL THEN 'buyer'
            WHEN cl.agent_id IS NOT NULL THEN 'agent'
            WHEN cl.lead_id IS NOT NULL THEN 'lead'
            ELSE 'unknown'
        END AS contact_type,
        CASE
            WHEN cl.business_outcome IS NOT NULL
                THEN cl.business_outcome IN ({_HUMAN_OUTCOMES_SQL})
            ELSE (
                COALESCE(cl.disposition, '') = 'Answered'
                OR (
                    COALESCE(cl.duration, 0) > 30
                    AND COALESCE(cl.disposition, '') NOT IN ({_NEGATIVE_SQL})
                )
            )
        END AS human_contact,
        CASE
            WHEN cl.business_outcome IS NOT NULL
                THEN cl.business_outcome = 'productive_conversation'
            ELSE (
                COALESCE(cl.duration, 0) > 30
                AND COALESCE(cl.disposition, '') NOT IN ({_NEGATIVE_SQL})
            )
        END AS productive
    FROM call_logs cl
    WHERE cl.direction = 'outbound'
      AND cl.created_at >= $1 AND cl.created_at <= $2
      AND ($3::TEXT IS NULL OR cl.organization_id = $3)
)
"""


def _empty_metrics() -> dict[str, int]:
    return {key: 0 for key in _METRIC_KEYS}


def _int(value: Any) -> int:
    try:
        return int(value or 0)
    except (TypeError, ValueError):
        return 0


class OutcomeMetricsService:
    def __init__(self, db):
        self.db = db

    async def get_outcome_metrics(
        self,
        start: str,
        end: str,
        organization_id: Optional[str] = None,
    ) -> dict[str, Any]:
        totals = await self._totals(start, end, organization_id)
        by_employee = await self._by_employee(start, end, organization_id)
        by_owner = await self._by_relationship_owner(start, end, organization_id)
        by_contact_type = await self._by_contact_type(start, end, organization_id)
        by_responsibility = await self._by_responsibility(start, end, organization_id)
        return {
            "period_start": start,
            "period_end": end,
            "totals": totals,
            "by_employee": by_employee,
            "by_relationship_owner": by_owner,
            "by_contact_type": by_contact_type,
            "by_responsibility": by_responsibility,
        }

    async def _totals(
        self, start: str, end: str, org: Optional[str]
    ) -> dict[str, int]:
        call_row = await self.db.fetchrow(
            f"""
            {_CALL_FLAGS_CTE}
            SELECT
                COUNT(*)::INTEGER AS outbound_attempts,
                COALESCE(SUM(CASE WHEN human_contact THEN 1 ELSE 0 END), 0)::INTEGER AS human_contacts,
                COALESCE(SUM(CASE WHEN productive THEN 1 ELSE 0 END), 0)::INTEGER AS productive_conversations,
                COALESCE(SUM(CASE WHEN business_outcome = 'do_not_contact' THEN 1 ELSE 0 END), 0)::INTEGER AS dnc_requests,
                COALESCE(SUM(CASE WHEN business_outcome = 'wrong_number' THEN 1 ELSE 0 END), 0)::INTEGER AS wrong_numbers
            FROM calls
            """,
            start, end, org,
        )
        totals = _empty_metrics()
        for key in (
            "outbound_attempts", "human_contacts", "productive_conversations",
            "dnc_requests", "wrong_numbers",
        ):
            totals[key] = _int((call_row or {}).get(key))

        cb_row = await self.db.fetchrow(
            """
            SELECT
                COALESCE(SUM(
                    CASE WHEN origin = 'requested_callback'
                              AND created_at >= $1 AND created_at <= $2
                         THEN 1 ELSE 0 END
                ), 0)::INTEGER AS requested_callbacks,
                COALESCE(SUM(
                    CASE WHEN state = 'resolved'
                              AND first_successful_contact_at IS NOT NULL
                              AND resolved_at >= $1 AND resolved_at <= $2
                         THEN 1 ELSE 0 END
                ), 0)::INTEGER AS successful_callbacks
            FROM communication_obligations
            WHERE kind = 'callback'
              AND ($3::TEXT IS NULL OR organization_id = $3)
            """,
            start, end, org,
        )
        totals["requested_callbacks"] = _int((cb_row or {}).get("requested_callbacks"))
        totals["successful_callbacks"] = _int((cb_row or {}).get("successful_callbacks"))

        mi_row = await self.db.fetchrow(
            """
            SELECT COUNT(*)::INTEGER AS total
            FROM contact_meaningful_interactions
            WHERE occurred_at >= $1 AND occurred_at <= $2
              AND ($3::TEXT IS NULL OR organization_id = $3)
            """,
            start, end, org,
        )
        totals["meaningful_interactions"] = _int((mi_row or {}).get("total"))

        event_row = await self.db.fetchrow(
            """
            SELECT
                COALESCE(SUM(
                    CASE WHEN created_at >= $1 AND created_at <= $2 THEN 1 ELSE 0 END
                ), 0)::INTEGER AS booked,
                COALESCE(SUM(
                    CASE WHEN created_at >= $1 AND created_at <= $2
                              AND assigned_operator_id IS NOT NULL
                         THEN 1 ELSE 0 END
                ), 0)::INTEGER AS assigned,
                COALESCE(SUM(
                    CASE WHEN status = 'Completed'
                              AND completed_at >= $1 AND completed_at <= $2
                         THEN 1 ELSE 0 END
                ), 0)::INTEGER AS completed,
                COALESCE(SUM(
                    CASE WHEN status = 'No Show'
                              AND no_show_at >= $1 AND no_show_at <= $2
                         THEN 1 ELSE 0 END
                ), 0)::INTEGER AS no_shows
            FROM events
            WHERE deleted_at IS NULL
              AND event_purpose = 'appointment'
              AND ($3::TEXT IS NULL OR organization_id = $3)
            """,
            start, end, org,
        )
        totals["appointments_booked"] = _int((event_row or {}).get("booked"))
        totals["appointments_assigned"] = _int((event_row or {}).get("assigned"))
        totals["appointments_completed"] = _int((event_row or {}).get("completed"))
        totals["appointment_no_shows"] = _int((event_row or {}).get("no_shows"))

        outstanding_row = await self.db.fetchrow(
            """
            SELECT COUNT(*)::INTEGER AS total
            FROM call_logs
            WHERE outcome_state = 'required'
              AND business_outcome IS NULL
              AND created_at <= $1
              AND ($2::TEXT IS NULL OR organization_id = $2)
            """,
            end, org,
        )
        totals["outstanding_required_outcomes"] = _int(
            (outstanding_row or {}).get("total")
        )
        return totals

    async def _by_employee(
        self, start: str, end: str, org: Optional[str]
    ) -> list[dict[str, Any]]:
        call_rows = await self.db.fetch(
            f"""
            {_CALL_FLAGS_CTE}
            SELECT
                c.employee_id,
                TRIM(COALESCE(op.first_name, '') || ' ' || COALESCE(op.last_name, '')) AS employee_name,
                op.username,
                COALESCE((
                    SELECT STRING_AGG(DISTINCT r.label, ', ' ORDER BY r.label)
                    FROM operator_responsibilities oresp
                    JOIN responsibilities r ON r.id = oresp.responsibility_id
                    WHERE oresp.operator_id = op.id
                ), '') AS responsibilities,
                COUNT(*)::INTEGER AS outbound_attempts,
                COALESCE(SUM(CASE WHEN c.human_contact THEN 1 ELSE 0 END), 0)::INTEGER AS human_contacts,
                COALESCE(SUM(CASE WHEN c.productive THEN 1 ELSE 0 END), 0)::INTEGER AS productive_conversations,
                COALESCE(SUM(CASE WHEN c.business_outcome = 'do_not_contact' THEN 1 ELSE 0 END), 0)::INTEGER AS dnc_requests,
                COALESCE(SUM(CASE WHEN c.business_outcome = 'wrong_number' THEN 1 ELSE 0 END), 0)::INTEGER AS wrong_numbers,
                COALESCE(SUM(CASE WHEN c.outcome_state = 'required' AND c.business_outcome IS NULL THEN 1 ELSE 0 END), 0)::INTEGER AS outstanding_required_outcomes
            FROM calls c
            LEFT JOIN operators op ON op.id = c.employee_id
            GROUP BY c.employee_id, op.first_name, op.last_name, op.username, op.id
            ORDER BY outbound_attempts DESC, employee_name ASC
            """,
            start, end, org,
        )
        appointment_rows = await self.db.fetch(
            """
            SELECT
                op.id AS employee_id,
                TRIM(COALESCE(op.first_name, '') || ' ' || COALESCE(op.last_name, '')) AS employee_name,
                COALESCE(SUM(CASE WHEN e.booked_by_operator_id = op.id
                                   AND e.created_at >= $1 AND e.created_at <= $2
                              THEN 1 ELSE 0 END), 0)::INTEGER AS appointments_booked,
                COALESCE(SUM(CASE WHEN e.assigned_operator_id = op.id
                                   AND e.created_at >= $1 AND e.created_at <= $2
                              THEN 1 ELSE 0 END), 0)::INTEGER AS appointments_assigned,
                COALESCE(SUM(CASE WHEN e.completed_by_operator_id = op.id
                                   AND e.status = 'Completed'
                                   AND e.completed_at >= $1 AND e.completed_at <= $2
                              THEN 1 ELSE 0 END), 0)::INTEGER AS appointments_completed,
                COALESCE(SUM(CASE WHEN COALESCE(e.assigned_operator_id, e.booked_by_operator_id) = op.id
                                   AND e.status = 'No Show'
                                   AND e.no_show_at >= $1 AND e.no_show_at <= $2
                              THEN 1 ELSE 0 END), 0)::INTEGER AS appointment_no_shows
            FROM events e
            JOIN operators op ON op.id IN (e.booked_by_operator_id, e.assigned_operator_id, e.completed_by_operator_id)
            WHERE e.deleted_at IS NULL
              AND e.event_purpose = 'appointment'
              AND ($3::TEXT IS NULL OR e.organization_id = $3)
            GROUP BY op.id, op.first_name, op.last_name
            """,
            start, end, org,
        )
        appt_map = {row["employee_id"]: dict(row) for row in appointment_rows or []}
        merged: dict[str, dict[str, Any]] = {}
        for row in call_rows or []:
            data = dict(row)
            emp_id = data.get("employee_id") or "unattributed"
            appt = appt_map.pop(emp_id, {})
            merged[emp_id] = {
                "operator_id": data.get("employee_id"),
                "employee_name": data.get("employee_name") or data.get("username") or "Unattributed",
                "responsibilities": [
                    part.strip()
                    for part in (data.get("responsibilities") or "").split(",")
                    if part.strip()
                ],
                "outbound_attempts": _int(data.get("outbound_attempts")),
                "human_contacts": _int(data.get("human_contacts")),
                "productive_conversations": _int(data.get("productive_conversations")),
                "dnc_requests": _int(data.get("dnc_requests")),
                "wrong_numbers": _int(data.get("wrong_numbers")),
                "outstanding_required_outcomes": _int(data.get("outstanding_required_outcomes")),
                "appointments_booked": _int(appt.get("appointments_booked")),
                "appointments_assigned": _int(appt.get("appointments_assigned")),
                "appointments_completed": _int(appt.get("appointments_completed")),
                "appointment_no_shows": _int(appt.get("appointment_no_shows")),
            }
        for emp_id, appt in appt_map.items():
            merged[emp_id] = {
                "operator_id": emp_id,
                "employee_name": appt.get("employee_name") or "Unattributed",
                "responsibilities": [],
                "outbound_attempts": 0,
                "human_contacts": 0,
                "productive_conversations": 0,
                "dnc_requests": 0,
                "wrong_numbers": 0,
                "outstanding_required_outcomes": 0,
                "appointments_booked": _int(appt.get("appointments_booked")),
                "appointments_assigned": _int(appt.get("appointments_assigned")),
                "appointments_completed": _int(appt.get("appointments_completed")),
                "appointment_no_shows": _int(appt.get("appointment_no_shows")),
            }
        return sorted(
            merged.values(),
            key=lambda item: (-item["outbound_attempts"], item["employee_name"]),
        )

    async def _by_relationship_owner(
        self, start: str, end: str, org: Optional[str]
    ) -> list[dict[str, Any]]:
        rows = await self.db.fetch(
            f"""
            {_CALL_FLAGS_CTE}
            SELECT
                c.relationship_owner_operator_id_at_call AS owner_operator_id,
                TRIM(COALESCE(op.first_name, '') || ' ' || COALESCE(op.last_name, '')) AS owner_name,
                COUNT(*)::INTEGER AS outbound_attempts,
                COALESCE(SUM(CASE WHEN c.human_contact THEN 1 ELSE 0 END), 0)::INTEGER AS human_contacts,
                COALESCE(SUM(CASE WHEN c.productive THEN 1 ELSE 0 END), 0)::INTEGER AS productive_conversations,
                COALESCE(SUM(CASE WHEN c.business_outcome = 'do_not_contact' THEN 1 ELSE 0 END), 0)::INTEGER AS dnc_requests,
                COALESCE(SUM(CASE WHEN c.business_outcome = 'wrong_number' THEN 1 ELSE 0 END), 0)::INTEGER AS wrong_numbers
            FROM calls c
            LEFT JOIN operators op ON op.id = c.relationship_owner_operator_id_at_call
            GROUP BY c.relationship_owner_operator_id_at_call, op.first_name, op.last_name
            ORDER BY outbound_attempts DESC
            """,
            start, end, org,
        )
        return [
            {
                "owner_operator_id": row.get("owner_operator_id"),
                "owner_name": row.get("owner_name") or (
                    "Unassigned / unknown" if not row.get("owner_operator_id") else "Unknown"
                ),
                "outbound_attempts": _int(row.get("outbound_attempts")),
                "human_contacts": _int(row.get("human_contacts")),
                "productive_conversations": _int(row.get("productive_conversations")),
                "dnc_requests": _int(row.get("dnc_requests")),
                "wrong_numbers": _int(row.get("wrong_numbers")),
            }
            for row in rows or []
        ]

    async def _by_contact_type(
        self, start: str, end: str, org: Optional[str]
    ) -> list[dict[str, Any]]:
        rows = await self.db.fetch(
            f"""
            {_CALL_FLAGS_CTE}
            SELECT
                c.contact_type,
                COUNT(*)::INTEGER AS outbound_attempts,
                COALESCE(SUM(CASE WHEN c.human_contact THEN 1 ELSE 0 END), 0)::INTEGER AS human_contacts,
                COALESCE(SUM(CASE WHEN c.productive THEN 1 ELSE 0 END), 0)::INTEGER AS productive_conversations,
                COALESCE(SUM(CASE WHEN c.business_outcome = 'do_not_contact' THEN 1 ELSE 0 END), 0)::INTEGER AS dnc_requests,
                COALESCE(SUM(CASE WHEN c.business_outcome = 'wrong_number' THEN 1 ELSE 0 END), 0)::INTEGER AS wrong_numbers,
                COALESCE(SUM(CASE WHEN c.outcome_state = 'required' AND c.business_outcome IS NULL THEN 1 ELSE 0 END), 0)::INTEGER AS outstanding_required_outcomes
            FROM calls c
            GROUP BY c.contact_type
            ORDER BY outbound_attempts DESC
            """,
            start, end, org,
        )
        return [
            {
                "contact_type": row.get("contact_type"),
                "outbound_attempts": _int(row.get("outbound_attempts")),
                "human_contacts": _int(row.get("human_contacts")),
                "productive_conversations": _int(row.get("productive_conversations")),
                "dnc_requests": _int(row.get("dnc_requests")),
                "wrong_numbers": _int(row.get("wrong_numbers")),
                "outstanding_required_outcomes": _int(row.get("outstanding_required_outcomes")),
            }
            for row in rows or []
        ]

    async def _by_responsibility(
        self, start: str, end: str, org: Optional[str]
    ) -> list[dict[str, Any]]:
        rows = await self.db.fetch(
            f"""
            {_CALL_FLAGS_CTE}
            SELECT
                r.id AS responsibility_id,
                r.label AS responsibility_label,
                r.department_id,
                COUNT(*)::INTEGER AS outbound_attempts,
                COALESCE(SUM(CASE WHEN c.human_contact THEN 1 ELSE 0 END), 0)::INTEGER AS human_contacts,
                COALESCE(SUM(CASE WHEN c.productive THEN 1 ELSE 0 END), 0)::INTEGER AS productive_conversations,
                COALESCE(SUM(CASE WHEN c.business_outcome = 'do_not_contact' THEN 1 ELSE 0 END), 0)::INTEGER AS dnc_requests,
                COALESCE(SUM(CASE WHEN c.business_outcome = 'wrong_number' THEN 1 ELSE 0 END), 0)::INTEGER AS wrong_numbers
            FROM calls c
            JOIN operator_responsibilities oresp ON oresp.operator_id = c.employee_id
            JOIN responsibilities r ON r.id = oresp.responsibility_id
            GROUP BY r.id, r.label, r.department_id
            ORDER BY outbound_attempts DESC
            """,
            start, end, org,
        )
        return [
            {
                "responsibility_id": row.get("responsibility_id"),
                "responsibility_label": row.get("responsibility_label"),
                "department_id": row.get("department_id"),
                "outbound_attempts": _int(row.get("outbound_attempts")),
                "human_contacts": _int(row.get("human_contacts")),
                "productive_conversations": _int(row.get("productive_conversations")),
                "dnc_requests": _int(row.get("dnc_requests")),
                "wrong_numbers": _int(row.get("wrong_numbers")),
            }
            for row in rows or []
        ]
