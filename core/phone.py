"""
backend/core/phone.py

Canonical phone normalization and lookup predicate (audit PR 4 §3/§5).

Phone numbers arrive in many shapes: '(314) 555-1234', '314-555-1234',
'+1 314 555 1234', '13145551234', or junk like 'N/A'. Every cross-record
lookup (inbound SMS/call matching, Meta lead merge, public signup) must reduce
both sides to the same key: the LAST 10 DIGITS.

PR 5-era lookups wrapped the column in an expression
`right(regexp_replace(col, '\\D', '', 'g'), 10)`; audit PR 4 replaced that with
persisted `GENERATED ALWAYS AS (...) STORED` key columns (`owner_phone_key`,
`phone_key`, `contact_phone_key`) plus plain B-tree indexes, so lookups are
`WHERE <key_column> = $1` (a SARGable equality). This module owns the single
Python-side normalizer shared by every write/read path; the SQL bootstrap for
the generated columns lives in migration 057.
"""

from __future__ import annotations

import re

# The SQL expression used to build every persisted generated key column and
# (historically) the interim expression indexes. Kept here so the migration,
# the bootstrap, and any parity test all reference the exact same literal text
# — regexp expression indexes only match when the literal matches exactly.
PHONE_KEY_SQL_EXPRESSION = "right(regexp_replace({column}, '\\D', '', 'g'), 10)"


def phone_key(value: object) -> str | None:
    """
    Reduce a phone number to its last-10-digits key.

    Returns None when the input carries fewer than 10 digits (e.g. 'N/A'
    placeholders from the bookmarklet), so callers can skip the lookup
    instead of matching junk.
    """
    digits = re.sub(r"\D", "", str(value or ""))
    if len(digits) < 10:
        return None
    return digits[-10:]
