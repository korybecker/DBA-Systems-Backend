"""
backend/core/money.py

Canonical money conversion helpers (audit PR 4 §3).

Money crosses the API wire as dollar floats and is stored as integer cents
(root AGENTS.md money rule). Every `mode='before'` / output validator that
converts between the two MUST import these helpers instead of re-implementing
the arithmetic, so rounding can never diverge between modules.

Decimal(str(v)) is used instead of `v * 100` so binary-float artifacts
(10.46 * 100 == 1045.999...) can never truncate a cent. Rounding is half-up,
matching the historical canonical implementation in billing/schemas.py.
"""

from __future__ import annotations

from decimal import Decimal, InvalidOperation, ROUND_HALF_UP


def dollars_to_cents(v: object) -> object:
    """
    Dollar float/int/str -> integer cents, half-up, with no binary-float math.

    None passes through unchanged (nullable money fields). Non-numeric strings
    raise ValueError (not InvalidOperation) so Pydantic turns them into a 422.
    bool is returned untouched because it is an int subclass; the caller's
    declared float type then rejects it.
    """
    if v is None:
        return None
    if isinstance(v, bool):
        return v
    if isinstance(v, (int, float, str)):
        try:
            return int(
                (Decimal(str(v)) * 100).quantize(Decimal("1"), rounding=ROUND_HALF_UP)
            )
        except InvalidOperation:
            raise ValueError("amount must be a number") from None
    return v


def cents_to_dollars(v: object) -> object:
    """
    Integer cents -> dollar float for API output.

    float is accepted defensively: a cents value that passed through a
    float-typed field (or a test mock) still converts instead of leaking
    through unchanged.
    """
    if v is None:
        return None
    if isinstance(v, (int, float)) and not isinstance(v, bool):
        return v / 100.0
    return v
