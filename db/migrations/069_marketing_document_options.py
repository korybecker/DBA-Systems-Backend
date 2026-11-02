"""
backend/db/migrations/069_marketing_document_options.py

Migration 069:
Persists the render inputs for every generated marketing contract so the same
contract can later be dispatched as an official Documenso envelope without the
operator re-entering the price, deal terms, or contract-language modifiers.

Why: marketing drafts and official envelopes are rendered by the same offer
pipeline, but only the draft PDF bytes were stored. The contract-language
toggles (Include EMD, Buyer pays agent fees, Included Items / belongings days)
were therefore lost after generation, so the Documents page could only render
an envelope with the default wording (all modifiers on).

Shape:
- `contract_options_json`: the ContractTermsOptionsMixin values used for the
  render (include_emd, buyer_pays_agent_fees, include_included_items,
  seller_belongings_days).
- `render_terms_json`: the deal-mode economics (creative / novation /
  subject-to) used for the render.
- `purchase_price_cents`: the contract's asking price in integer cents.
- `custom_html`: the operator-edited template copy for this generation, when
  one was supplied.

Legacy rows keep NULLs; the API treats NULL options as the historical defaults
(all modifiers on) and refuses to send an envelope until the contract is
regenerated with a stored price. Every statement is idempotent per the
migration contract.
"""

from __future__ import annotations

MIGRATION_VERSION = 69
MIGRATION_NAME = "marketing_document_options"


def get_migration_sql() -> list[str]:
    return [
        "ALTER TABLE marketing_entry_documents ADD COLUMN IF NOT EXISTS contract_options_json TEXT",
        "ALTER TABLE marketing_entry_documents ADD COLUMN IF NOT EXISTS render_terms_json TEXT",
        "ALTER TABLE marketing_entry_documents ADD COLUMN IF NOT EXISTS purchase_price_cents INTEGER",
        "ALTER TABLE marketing_entry_documents ADD COLUMN IF NOT EXISTS custom_html TEXT",
    ]
