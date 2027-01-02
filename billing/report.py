"""
backend/billing/report.py

Pure rendering of the on-demand expense report returned by
BillingService.get_expense_report(): a CSV the admin downloads from the
Billing page (and the same figures the Financial Summary email describes).

No DB, no network, no state — a pure function so the router stays thin
(mirrors facebook_leads/ad_creatives.py as a non-trio helper module).

Amounts in the report dict are integer cents (BillingService._row_to_response),
so this module only formats, never does money math on floats.

CSV-injection hardening: a text cell beginning with = + - @ (or a control
character Excel treats as a formula lead-in) is prefixed with a single quote,
so a vendor name or note can never execute as a formula when the export is
opened in a spreadsheet (OWASP CSV injection).
"""

from __future__ import annotations

import csv
import io

_FORMULA_LEADS = ("=", "+", "-", "@", "\t", "\r")


def _safe(value: object) -> str:
    """Neutralize spreadsheet formula lead-ins; stringify everything else."""
    text = "" if value is None else str(value)
    if text[:1] in _FORMULA_LEADS:
        return "'" + text
    return text


def _coverage_state(summary: dict, prefix: str) -> str:
    status = summary.get(f"{prefix}_coverage_status")
    if status:
        return str(status)
    configured = summary.get(f"{prefix}_configured")
    if configured is False:
        return "unconfigured"
    if not summary.get(f"{prefix}_complete", True):
        return "missing"
    if summary.get(f"{prefix}_stale"):
        return "stale"
    return "complete"


def _snapshot_status(summary: dict, prefix: str) -> str:
    status = _coverage_state(summary, prefix)
    amount = summary.get(f"mtd_{prefix}")
    if status == "complete":
        return "Complete"
    if status == "verified_zero":
        return "Complete (verified zero activity)"
    if status == "stale":
        return "Stale (refresh failed; prior verified coverage retained)"
    if status == "missing":
        return "Unavailable (missing verified coverage)"
    if status == "unconfigured":
        if int(amount or 0) != 0:
            return f"Unconfigured (cached cost unverified: {_dollars(amount)})"
        return "Unconfigured (no verified activity)"
    if status == "not_applicable":
        return "Not applicable (platform costs excluded for this organization)"
    return "Unavailable (missing verified coverage)"


def total_qualification(summary: dict) -> str:
    """Human-readable qualification for any non-authoritative platform costs."""
    issues: list[str] = []
    for prefix, label in (("twilio", "Twilio"), ("meta", "Meta")):
        status = _coverage_state(summary, prefix)
        amount = int(summary.get(f"mtd_{prefix}") or 0)
        if status == "not_applicable" or status in ("complete", "verified_zero"):
            continue
        if status == "stale":
            issues.append(f"{label} stale")
        elif status == "missing":
            issues.append(f"{label} missing verified coverage")
        elif status == "unconfigured":
            if amount != 0:
                issues.append(f"{label} cached cost unverified (provider not configured)")
        else:
            issues.append(f"{label} unavailable")
    return "; ".join(issues)


def _dollars(cents: object) -> str:
    """Integer cents -> '0.00' display string (never float money math)."""
    try:
        return f"{int(cents) / 100:.2f}"
    except (TypeError, ValueError):
        return "0.00"


def render_expense_report_csv(report: dict) -> str:
    """Render the report dict as CSV text (LF line endings, RFC 4180 quoting)."""
    summary = report.get("summary") or {}
    org_name = report.get("organization_name") or report.get("organization_id") or "Organization"

    buffer = io.StringIO()
    writer = csv.writer(buffer, lineterminator="\n")

    writer.writerow([_safe(f"{org_name} - Billing & Infrastructure Expense Report")])
    writer.writerow(["Generated At", _safe(report.get("generated_at"))])
    writer.writerow(["Period Start", _safe(report.get("period_start"))])
    writer.writerow(["Period End", _safe(report.get("period_end"))])
    writer.writerow([])

    writer.writerow(["Summary", "Amount (USD)"])
    writer.writerow(["Monthly Run Rate", _dollars(summary.get("monthly_run_rate"))])
    writer.writerow(["Month-to-Date Static", _dollars(summary.get("mtd_static"))])
    writer.writerow(["Month-to-Date Twilio Usage", _dollars(summary.get("mtd_twilio"))])
    writer.writerow(["Month-to-Date Meta Ads", _dollars(summary.get("mtd_meta"))])
    total_display = _dollars(summary.get("mtd_total"))
    qualification = total_qualification(summary)
    if qualification:
        total_display = f"{total_display} ({qualification})"
    writer.writerow(["Month-to-Date Total", total_display])
    writer.writerow(["Twilio Usage Status", _snapshot_status(summary, "twilio")])
    writer.writerow(["Meta Ads Status", _snapshot_status(summary, "meta")])
    writer.writerow(["Active Recurring Expenses", _safe(summary.get("active_expense_count", 0))])
    writer.writerow([])

    writer.writerow(["Expense Line Items"])
    writer.writerow([
        "Name", "Vendor", "Amount (USD)", "Cadence", "Start Date", "End Date",
        "Monthly Equivalent (USD)", "Tax Deductible", "Tax Category",
        "Invoice Number", "Payment Date", "Notes",
    ])
    for expense in report.get("expenses") or []:
        monthly_equivalent = expense.get("monthly_equivalent")
        writer.writerow([
            _safe(expense.get("name")),
            _safe(expense.get("vendor")),
            _dollars(expense.get("amount")),
            _safe(expense.get("cadence")),
            _safe(expense.get("start_date")),
            _safe(expense.get("end_date")),
            _dollars(monthly_equivalent) if monthly_equivalent is not None else "",
            "Yes" if expense.get("tax_deductible") else "No",
            _safe(expense.get("tax_category")),
            _safe(expense.get("invoice_number")),
            _safe(expense.get("payment_date")),
            _safe(expense.get("notes")),
        ])

    return buffer.getvalue()
