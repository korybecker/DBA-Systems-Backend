"""
backend/callbacks/contact_evidence.py

Centralized successful-human-contact evidence validation for callback
lifecycle operations (Resolve, Keep Outstanding, Schedule Next, and callback
completion paths). Explicit employee confirmation is required separately;
this module ensures any supporting call belongs to the right organization and
phone/contact context and does not carry negative technical/disposition
evidence (voicemail drop, machine answer, failed/busy/unanswered calls,
unconfirmed forwarding).
"""

from __future__ import annotations

from typing import Optional

from communications.obligations import ObligationInvalid
from core.phone import phone_key

_NEGATIVE_DISPOSITIONS = {
    "no answer",
    "no answer (vm drop)",
    "no_answer",
    "no-answer",
    "voicemail",
    "vm drop",
    "busy",
    "missed",
    "failed",
    "canceled",
    "cancelled",
    "unanswered",
    "machine",
    "machine_start",
    "machine_end_beep",
    "machine_end_silence",
    "machine_end_other",
    "answered by machine",
}
_NEGATIVE_DISPOSITION_TOKENS = (
    "vm drop",
    "voicemail",
    "machine",
    "no answer",
    "no-answer",
    "no_answer",
    "unanswered",
    "busy",
    "failed",
    "missed",
    "canceled",
    "cancelled",
)
_NEGATIVE_PROVIDER_STATUSES = {
    "failed",
    "busy",
    "no-answer",
    "no_answer",
    "canceled",
    "cancelled",
    "missed",
    "ringing",
    "queued",
}
_NEGATIVE_INBOUND_HANDLING = {
    "forwarded_unconfirmed",
    "voicemail",
    "missed",
}


def _norm(value: object) -> str:
    return str(value or "").strip().lower()


def _call_party_phone_key(call: dict) -> Optional[str]:
    """Extract the customer/contact leg's normalized phone key from a call log."""
    for candidate in (
        call.get("contact_phone_key"),
        call.get("contact_phone"),
    ):
        pk = phone_key(candidate)
        if pk:
            return pk
    direction = _norm(call.get("direction"))
    if direction == "inbound":
        return phone_key(call.get("from_phone_key"))
    if direction == "outbound":
        return phone_key(call.get("to_phone_key")) or phone_key(call.get("contact_phone"))
    return phone_key(call.get("from_phone_key")) or phone_key(call.get("to_phone_key"))


def _validate_call_context(call: dict, obligation: dict) -> None:
    call_org = call.get("organization_id")
    obl_org = obligation.get("organization_id")
    if obl_org and call_org != obl_org:
        raise ObligationInvalid(
            "Supporting call belongs to a different organization than this callback"
        )

    obl_pk = phone_key(obligation.get("phone_key") or obligation.get("contact_phone"))
    call_pk = _call_party_phone_key(call)
    if obl_pk and call_pk and call_pk != obl_pk:
        raise ObligationInvalid(
            "Supporting call does not match this callback's phone number"
        )
    if obl_pk and not call_pk:
        # With no phone evidence, require an explicit matching contact FK below.
        pass

    obl_type = obligation.get("contact_type")
    obl_id = obligation.get("contact_id")
    call_contact_fks = {
        "lead": call.get("lead_id"),
        "agent": call.get("agent_id"),
        "buyer": call.get("buyer_id"),
    }
    non_null_call_contacts = {k: str(v) for k, v in call_contact_fks.items() if v}
    if obl_type and obl_id:
        for fk_type, fk_id in non_null_call_contacts.items():
            if fk_type != obl_type or fk_id != str(obl_id):
                raise ObligationInvalid(
                    "Supporting call belongs to a different contact than this callback"
                )
        if not call_pk and non_null_call_contacts.get(obl_type) != str(obl_id):
            raise ObligationInvalid(
                "Supporting call has no phone or contact evidence matching this callback"
            )
    elif not call_pk and not non_null_call_contacts:
        raise ObligationInvalid(
            "Supporting call has no phone or contact evidence matching this callback"
        )


def validate_successful_contact_call(call: dict, obligation: dict) -> None:
    """Validate a supporting call as evidence supporting explicit human contact.

    Raises ObligationInvalid for org/phone/contact mismatch or when the call is
    explicitly voicemail/machine/failed/busy/unanswered/unconfirmed-forwarded.
    Provider completion or browser acceptance alone is not sufficient evidence:
    callers must also require explicit employee confirmation.
    """
    if not call:
        raise ObligationInvalid("Supporting call was not found for this callback")
    _validate_call_context(call, obligation)

    disposition = _norm(call.get("disposition"))
    provider_status = _norm(call.get("provider_status"))
    inbound_handling = _norm(call.get("inbound_handling"))
    legacy_disposition = _norm(call.get("legacy_disposition"))

    for text in (disposition, legacy_disposition):
        if not text:
            continue
        if text in _NEGATIVE_DISPOSITIONS or any(
            token in text for token in _NEGATIVE_DISPOSITION_TOKENS
        ):
            raise ObligationInvalid(
                "Voicemail, machine, failed, busy, or unanswered call dispositions cannot confirm successful human contact"
            )

    if inbound_handling in _NEGATIVE_INBOUND_HANDLING:
        raise ObligationInvalid(
            "Voicemail, missed, or unconfirmed forwarded calls cannot confirm successful human contact"
        )

    if provider_status in _NEGATIVE_PROVIDER_STATUSES:
        raise ObligationInvalid(
            "Failed, busy, unanswered, ringing, or initiated calls cannot confirm successful human contact"
        )

    # Technical status alone (provider completed / browser connected) is never
    # sufficient: callers must require explicit employee confirmation separately.
    # Here we only reject explicit negative evidence; ambiguous initiated/
    # completed statuses remain eligible for explicit human confirmation.
