"""Protected suppression provenance policy.

Administrative revocation is limited to a conservative allowlist of provenance
categories based on the repository's actual suppression writers. Recipient
opt-outs, consent-linked restrictions and unrecognized provenance fail closed.
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from typing import Any

REVOCABLE_ADMINISTRATIVE_SOURCE = "admin_manual"

PROTECTED_CONSENT_SOURCES = frozenset({
    "sms_inbound",
    "twilio_inbound",
    "email_unsubscribe",
    "email_unsubscribes",
    "email_unsubscribes_backfill",
    "sms_conversations_backfill",
    "legacy_backfill",
    "manual_dnc",
    "phase2d_call_outcome",
})

_PROTECTED_REASON_RE = re.compile(
    r"\b("
    r"unsubscribe\w*|opt[\s_-]*out\w*|optout\w*|"
    r"do[\s_-]*not[\s_-]*contact|dnc|stop\w*|"
    r"consent\w*|recipient\w*|request\w*|resubscrib\w*|"
    r"text[\s_-]*stop|sms[\s_-]*stop"
    r")\b",
    re.IGNORECASE,
)


@dataclass(frozen=True)
class SuppressionRevocationPolicy:
    allowed: bool
    category: str
    code: str

    @property
    def denial_detail(self) -> str:
        if self.category == "protected_consent":
            return (
                "This suppression records a recipient opt-out or consent-related "
                "restriction and cannot be revoked through administrative revocation."
            )
        return (
            "This suppression's provenance is unrecognized or ambiguous and cannot "
            "be administratively revoked."
        )


def classify_suppression_revocation(row: Any) -> SuppressionRevocationPolicy:
    if not isinstance(row, dict):
        row = dict(row)
    source = str(row.get("source") or "").strip().lower()
    reason = str(row.get("reason") or "").strip()
    if not source:
        return SuppressionRevocationPolicy(
            False, "unknown_provenance", "suppression_source_missing"
        )
    if source in PROTECTED_CONSENT_SOURCES:
        return SuppressionRevocationPolicy(
            False, "protected_consent", "suppression_protected_consent_source"
        )
    if source != REVOCABLE_ADMINISTRATIVE_SOURCE:
        return SuppressionRevocationPolicy(
            False, "unknown_provenance", "suppression_source_unrecognized"
        )
    if not reason:
        return SuppressionRevocationPolicy(
            False, "unknown_provenance", "suppression_reason_missing"
        )
    normalized_reason = re.sub(r"[\s_-]+", " ", reason).strip()
    if _PROTECTED_REASON_RE.search(normalized_reason):
        return SuppressionRevocationPolicy(
            False, "protected_consent", "suppression_protected_reason_semantics"
        )
    return SuppressionRevocationPolicy(
        True, "administrative_manual", "suppression_administrative_manual"
    )
