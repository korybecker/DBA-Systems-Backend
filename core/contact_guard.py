"""
backend/core/contact_guard.py

Shared do-not-contact intake guard (audit PR 4 §4).

Call, SMS, and marketing paths each need to know whether a phone number belongs
to an entity flagged `do_not_contact`. Before this module the call path
(twilio_integration/service.py) re-implemented the leads -> agents -> buyers
digit-keyed resolve-and-check inline. ContactGuard is the one implementation,
built on the shared predicate in core/phone.py and the persisted *_phone_key
columns (migration 057).
"""

from __future__ import annotations

from typing import Optional

from core.phone import phone_key

# (table, generated phone-key column) in resolution order.
_PHONE_KEY_COLUMNS: tuple[tuple[str, str], ...] = (
    ("leads", "owner_phone_key"),
    ("agents", "phone_key"),
    ("buyers", "phone_key"),
)


class ContactGuard:
    """Resolve a dial/send target by phone and report its DNC flag."""

    def __init__(self, db):
        self.db = db

    async def resolve(self, phone: object) -> Optional[dict]:
        """
        Return the first matching entity's `do_not_contact` row (leads ->
        agents -> buyers), or None when the number is unparseable or matches
        nothing. Keyed on the last-10-digits so '(314) 555-1234' and
        '+13145551234' resolve the same record.
        """
        key = phone_key(phone)
        if key is None:
            return None
        for table, key_column in _PHONE_KEY_COLUMNS:
            row = await self.db.fetchrow(
                f"""
                SELECT do_not_contact FROM {table}
                WHERE {key_column} = $1
                  AND deleted_at IS NULL
                LIMIT 1
                """,
                key,
            )
            if row:
                return dict(row)
        return None

    async def is_do_not_contact(self, phone: object) -> bool:
        """True when the phone resolves to an entity flagged do_not_contact."""
        row = await self.resolve(phone)
        return bool(row and row.get("do_not_contact"))
