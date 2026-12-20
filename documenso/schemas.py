# backend/documenso/schemas.py
"""
Request models for the Documenso offer endpoints.

Draft path (Review-and-Trigger): flat PDF emailed to the listing agent.
Official path: Documenso e-signature envelope for all parties.

Both models share the optional creative (seller-financing) terms block
(CreativeTermsMixin) so the agent agreement can render owner-financed terms —
Down Payment, Amortization Period, Interest Rate, Balloon — whenever the
operator toggles a creative deal on, the optional novation terms block
(NovationTermsMixin) so the direct-to-seller agreement can render a fixed
net-payout flip deal — Seller Net Proceeds, Flip Days — and the optional
subject-to terms block (SubjectToTermsMixin) so the subject-to agreement can
render the existing-mortgage economics — Cash to Seller, Loan Balance,
Interest Rate, Monthly PITI, Arrears, Servicer, Loan Number.
"""

from __future__ import annotations

from typing import Literal, Optional

from pydantic import BaseModel, Field, field_validator, model_validator

from core.email import assert_not_synthetic_email


def _reject_synthetic_recipient(value: Optional[str]) -> Optional[str]:
    """Normalize a party email and reject known @scraped.com placeholders."""
    if value is None:
        return None
    cleaned = str(value).strip()
    if cleaned:
        assert_not_synthetic_email(cleaned, field="Email")
    return cleaned


class CreativeTermsMixin(BaseModel):
    """
    Optional seller-financing (creative) terms rendered only by the
    creative agent agreement. The mixin's validator enforces the core pair
    (down_payment + amortization_period) whenever creative_deal is on;
    interest_rate and balloon are individually optional by design.
    """
    creative_deal: bool = Field(default=False, description="When true, render the creative (seller-financing) agent agreement")
    down_payment: Optional[float] = Field(default=None, gt=0, description="Down payment in dollars (required when creative_deal)")
    amortization_period: Optional[int] = Field(default=None, gt=0, description="Amortization period in years (required when creative_deal)")
    interest_rate: Optional[float] = Field(default=None, ge=0, le=100, description="Interest rate as a percentage per annum (optional)")
    balloon: Optional[float] = Field(default=None, gt=0, description="Balloon payment in dollars due at the end of the financing term (optional)")

    @model_validator(mode="after")
    def _creative_terms_required_when_creative_deal(self):
        """Fail fast (HTTP 422) when a creative deal is selected but the core
        financing terms (down payment + amortization period) are missing."""
        if self.creative_deal:
            if self.down_payment is None or self.down_payment <= 0:
                raise ValueError("down_payment is required when creative_deal is true")
            if self.amortization_period is None or self.amortization_period <= 0:
                raise ValueError("amortization_period is required when creative_deal is true")
        return self


class NovationTermsMixin(BaseModel):
    """
    Optional novation (renovate/flip) terms rendered only by the direct-to-seller
    novation agreement. The validator enforces the fixed seller net payout
    whenever novation_deal is on; flip_days is optional and defaults to 120.
    """
    novation_deal: bool = Field(default=False, description="When true, render the renovation/marketing/novation (flip) agreement")
    seller_net: Optional[float] = Field(default=None, gt=0, description="Fixed seller net payout in dollars at closing (required when novation_deal)")
    flip_days: Optional[int] = Field(default=None, ge=1, le=365, description="Days to renovate and secure a final end buyer (optional, default 120)")

    @model_validator(mode="after")
    def _novation_terms_required_when_novation_deal(self):
        """Fail fast (HTTP 422) when a novation deal is selected but the fixed
        seller net payout is missing."""
        if self.novation_deal and (self.seller_net is None or self.seller_net <= 0):
            raise ValueError("seller_net is required when novation_deal is true")
        return self


class SubjectToTermsMixin(BaseModel):
    """
    Optional subject-to (existing-financing) terms rendered only by the
    subject_to_agreement. The buyer takes title subject to the seller's
    existing mortgage (a transfer of the deed, not a lender-approved
    assumption). The validator enforces the core economics whenever subto_deal
    is on: cash to seller (down payment), the existing loan balance the buyer
    takes subject to, the loan's interest rate, and the monthly PITI payment.
    Arrears, servicer, and loan number are individually optional at entry but
    are the fields that make the contract operationally complete.

    Field names are deliberately distinct from CreativeTermsMixin (cash_to_seller
    vs down_payment, existing_interest_rate vs interest_rate) so a single
    request can carry either deal mode without a Pydantic field collision.
    """
    subto_deal: bool = Field(default=False, description="When true, render the subject-to (existing-financing) purchase agreement")
    cash_to_seller: Optional[float] = Field(default=None, ge=0, description="Cash paid to the seller at closing / down payment in dollars (required when subto_deal)")
    loan_balance: Optional[float] = Field(default=None, gt=0, description="Existing mortgage unpaid principal balance the buyer takes subject to, in dollars (required when subto_deal)")
    existing_interest_rate: Optional[float] = Field(default=None, ge=0, le=100, description="Existing mortgage interest rate as a percentage per annum (required when subto_deal)")
    monthly_payment: Optional[float] = Field(default=None, gt=0, description="Existing mortgage monthly PITI payment in dollars (required when subto_deal)")
    arrears_amount: Optional[float] = Field(default=None, ge=0, description="Amount required to bring the existing loan current, in dollars (optional)")
    loan_servicer: Optional[str] = Field(default=None, max_length=200, description="Lender / mortgage servicer name (optional)")
    loan_number: Optional[str] = Field(default=None, max_length=100, description="Existing mortgage loan number (optional)")

    @model_validator(mode="after")
    def _subto_terms_required_when_subto_deal(self):
        """Fail fast (HTTP 422) when a subject-to deal is selected but the core
        existing-mortgage economics (cash to seller, loan balance, rate, PITI)
        are missing."""
        if self.subto_deal:
            if self.cash_to_seller is None or self.cash_to_seller < 0:
                raise ValueError("cash_to_seller is required when subto_deal is true")
            if self.loan_balance is None or self.loan_balance <= 0:
                raise ValueError("loan_balance is required when subto_deal is true")
            if self.existing_interest_rate is None or self.existing_interest_rate < 0:
                raise ValueError("existing_interest_rate is required when subto_deal is true")
            if self.monthly_payment is None or self.monthly_payment <= 0:
                raise ValueError("monthly_payment is required when subto_deal is true")
        return self


class ContractTermsOptionsMixin(BaseModel):
    """
    Optional contract-language toggles shared by every offer path.

    Both default to the long-standing contract language, so omitting them keeps
    generated documents byte-identical to before:

    - `include_emd`: when false, every earnest-money-deposit clause is omitted
      from the rendered agreement (purchase-price EMD, deposit paragraph,
      cancellation refund, and default remedies). Closing terms are untouched.
    - `buyer_pays_agent_fees`: when false, the buyer is not responsible for any
      real estate commission or agent fee. Seller pays Seller's own listing
      agent/broker fees from Seller's proceeds; Buyer still pays its customary
      closing costs.
    - `include_included_items`: when false, the "Included Items & Seller
      Belongings" section and its cross-reference in the AS-IS section are
      omitted from the cash purchase agreement.
    - `seller_belongings_days`: how long Seller has after closing to remove
      personal belongings when that section renders (default 30).
    """
    include_emd: bool = Field(
        default=True,
        description="Include the current Earnest Money Deposit (EMD) language; when false all EMD references are omitted",
    )
    buyer_pays_agent_fees: bool = Field(
        default=True,
        description="When false, Buyer pays no realtor/agent fees and Seller pays Seller's own agent fees",
    )
    include_included_items: bool = Field(
        default=True,
        description="Include the Included Items & Seller Belongings section and its AS-IS cross-reference",
    )
    seller_belongings_days: Optional[int] = Field(
        default=None,
        ge=1,
        le=365,
        description="Days Seller has after closing to remove personal belongings; omitted → 30",
    )


class DocumentCustomizationMixin(BaseModel):
    """
    Per-generation document editing shared by all three offer paths.

    `custom_html` is an operator-edited copy of the selected base template
    (seeded from POST /api/documenso/template-source). When present the server
    renders it from string with the normal Jinja context; the base template
    file is never modified, so the original always remains intact. Editing is
    restricted to manager/admin roles at the router layer.

    `property_address` supplies the subject property when no lead/agent record
    is selected (manual-entry mode).
    """
    custom_html: Optional[str] = Field(
        default=None,
        description="Operator-edited base-template HTML rendered for this generation only; the base template file is never modified",
    )
    property_address: Optional[str] = Field(
        default=None,
        description="Subject property address used when no lead/agent record is selected (manual entry)",
    )
    property_addresses: Optional[list[str]] = Field(
        default=None,
        description=(
            "Multiple subject addresses for a joint-purchase contract. When "
            "present, the agent purchase agreement renders the plural property "
            "sentence and treats the combined set as 'Property'."
        ),
    )

    @model_validator(mode="after")
    def _clean_property_addresses(self):
        if self.property_addresses is not None:
            self.property_addresses = [
                str(a).strip() for a in self.property_addresses if str(a).strip()
            ] or None
        return self


class DraftOfferRequest(DocumentCustomizationMixin, ContractTermsOptionsMixin, CreativeTermsMixin, NovationTermsMixin, SubjectToTermsMixin):
    """Draft path payload — flat PDF compiled in RAM and emailed to the
    listing agent via Resend. Never touches Documenso."""
    prospect_or_lead_id: Optional[str] = Field(default=None, description="Lead/agent id to resolve; omit for manual entry")
    dialer_source: Optional[str] = "prospects"  # "prospects" vs "agents"
    purchase_price: float
    # None means "unset" — the service falls back to the org-scoped contract
    # default (contract_templates.defaults_json) before the 1000.0 floor.
    earnest_money: Optional[float] = Field(default=None, ge=0, description="Earnest money deposit in dollars; omitted → org contract default")
    closing_days: Optional[int] = Field(default=None, ge=1, le=365, description="Closing window in days; omitted → org contract default (30)")
    due_diligence_days: Optional[int] = Field(default=None, ge=1, le=90, description="Due-diligence window in days; omitted → org contract default (14 agent / 30 dts)")
    # Isolated party fields (manual operator input is authoritative, P3)
    seller_name: Optional[str] = None
    seller_email: Optional[str] = None   # upserted onto the lead when present
    agent_name: Optional[str] = None
    agent_email: Optional[str] = Field(
        default=None,
        description=(
            "Resend delivery target for an on-market draft. Optional when "
            "seller_email is supplied (off-market leads have no listing agent); "
            "the service falls back to the lead's agent/owner email."
        ),
    )

    @field_validator("seller_email", "agent_email", mode="before")
    @classmethod
    def _reject_synthetic_party_emails(cls, value: Optional[str]) -> Optional[str]:
        return _reject_synthetic_recipient(value)

    @model_validator(mode="after")
    def _recipient_required(self):
        """A draft is an email: at least one address must be supplied. The
        service can still resolve a record-carried address, so this only rejects
        the case where manual entry supplies nothing at all."""
        if not (self.agent_email or "").strip() and not (self.seller_email or "").strip():
            raise ValueError(
                "agent_email or seller_email is required to email the draft"
            )
        return self


class SendOfferRequest(DocumentCustomizationMixin, ContractTermsOptionsMixin, CreativeTermsMixin, NovationTermsMixin, SubjectToTermsMixin):
    """Official path payload — Documenso e-signature envelope for Buyer (r1),
    Seller (r2), and conditionally the Listing Agent (r3)."""
    prospect_or_lead_id: Optional[str] = Field(default=None, description="Lead/agent id to resolve; omit for manual entry")
    dialer_source: Optional[str] = "prospects"  # parity with the draft model (D1)
    purchase_price: float
    # None means "unset" — the service falls back to the org-scoped contract
    # default (contract_templates.defaults_json) before the 1000.0 floor.
    earnest_money: Optional[float] = Field(default=None, ge=0, description="Earnest money deposit in dollars; omitted → org contract default")
    closing_days: Optional[int] = Field(default=None, ge=1, le=365, description="Closing window in days; omitted → org contract default (30)")
    due_diligence_days: Optional[int] = Field(default=None, ge=1, le=90, description="Due-diligence window in days; omitted → org contract default (14 agent / 30 dts)")
    # Isolated party fields
    seller_name: str
    seller_email: str
    agent_name: Optional[str] = None
    agent_email: Optional[str] = None
    require_agent_signature: bool = False

    @field_validator("seller_email", "agent_email", mode="before")
    @classmethod
    def _reject_synthetic_party_emails(cls, value: Optional[str]) -> Optional[str]:
        return _reject_synthetic_recipient(value)

    @model_validator(mode="after")
    def _agent_fields_required_when_signature_requested(self):
        """Fail fast (HTTP 422) before any PDF or Documenso work occurs when
        the operator requires an agent signature but omitted agent identity."""
        if self.require_agent_signature:
            if not self.agent_name or not self.agent_name.strip():
                raise ValueError("agent_name is required when require_agent_signature is true")
            if not self.agent_email or not self.agent_email.strip():
                raise ValueError("agent_email is required when require_agent_signature is true")
        return self


class PreviewOfferRequest(DocumentCustomizationMixin, ContractTermsOptionsMixin, CreativeTermsMixin, NovationTermsMixin, SubjectToTermsMixin):
    """
    Preview path payload — pure in-RAM render with ZERO side effects.

    Mirrors the party/terms surface of the draft and official send models so
    the preview is byte-faithful to what dispatch would produce, but every
    field is optional: nothing is emailed, nothing is dispatched, and the
    lead/agent records are only read (never upserted, never created).

    `preview_mode` selects which render variant to produce:
      - "draft"    -> the token-free draft PDF the listing agent would receive
                     (is_draft=True, agent signature forced off)
      - "official" -> the token-bearing e-signature contract the parties
                     would sign (require_agent_signature honored, forced off
                     for novation deals)
    """
    prospect_or_lead_id: Optional[str] = Field(default=None, description="Lead/agent id to resolve; omit for manual entry")
    dialer_source: Optional[str] = "prospects"  # "prospects" vs "agents"
    purchase_price: float
    # None means "unset" — the service falls back to the org-scoped contract
    # default (contract_templates.defaults_json) before the 1000.0 floor.
    earnest_money: Optional[float] = Field(default=None, ge=0, description="Earnest money deposit in dollars; omitted → org contract default")
    closing_days: Optional[int] = Field(default=None, ge=1, le=365, description="Closing window in days; omitted → org contract default (30)")
    due_diligence_days: Optional[int] = Field(default=None, ge=1, le=90, description="Due-diligence window in days; omitted → org contract default (14 agent / 30 dts)")
    # Isolated party fields — optional in preview: blanks fall back to the
    # lead/agent record at render time (P3 precedence in the generator).
    seller_name: Optional[str] = None
    seller_email: Optional[str] = None
    agent_name: Optional[str] = None
    agent_email: Optional[str] = None
    require_agent_signature: bool = False
    preview_mode: Literal["draft", "official"] = "official"
    # Marketing-generated drafts only: leave the Seller line blank on every
    # offer type. An agent-owned pocket listing carries the agent's name in
    # owner_name, so the normal lead fallback would print the agent as Seller.
    blank_seller: bool = Field(
        default=False,
        description=(
            "Force the Seller line blank (Marketing-generated drafts). When true, "
            "the lead/agent seller fallbacks are suppressed and the draft template "
            "renders its blank fill-in line."
        ),
    )


class TemplateSourceRequest(BaseModel):
    """
    Body for POST /api/documenso/template-source — resolves which base
    template a given deal configuration would render, so the editor can be
    seeded with the correct (untouched) base source.
    """
    dialer_source: Optional[str] = "prospects"  # "prospects" vs "agents"
    creative_deal: bool = False
    novation_deal: bool = False
    subto_deal: bool = False


class TemplateSourceResponse(BaseModel):
    """Base template key + untouched on-disk source for the document editor."""
    template_key: str
    html_content: str
