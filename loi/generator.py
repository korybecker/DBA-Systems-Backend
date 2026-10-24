# backend/loi/generator.py

from __future__ import annotations
import logging
from pathlib import Path
from datetime import datetime, timezone, timedelta
from typing import Optional, Dict, Any
import re
from jinja2 import Environment, FileSystemLoader

import pymupdf

logger = logging.getLogger(__name__)

PLACEHOLDER_TOKENS = (
    "{{signature, r1}}", "{{signature, r2}}", "{{signature, r3}}",
    "{{date, r1}}", "{{date, r2}}", "{{date, r3}}",
    "{{text, r1}}", "{{text, r2}}",
)

class LOIGenerator:
    # template_key (contract_templates registry) -> on-disk base template file.
    # The base files are the immutable source of truth; per-generation edits
    # (html_override) are rendered from string and never touch these files.
    TEMPLATE_FILENAMES = {
        "dts_purchase_agreement": "dts_purchase_agreement.html",
        "agent_purchase_agreement": "agent_purchase_agreement.html",
        "creative_agent_agreement": "creative_agent_agreement.html",
        "novation_agreement": "novation_agreement.html",
        "subject_to_agreement": "subject_to_agreement.html",
        "cash_purchase_agreement": "cash_purchase_agreement.html",
    }

    ATTORNEY_STATES = {"GA", "NY", "NC", "SC", "MA", "CT", "DE", "ME", "MD", "NH", "NJ", "RI", "VT", "WV"}
    EST_STATES = {"GA", "NY", "NC", "SC", "FL", "VA", "MA", "CT", "DE", "MD", "NH", "NJ", "PA", "RI", "VT", "WV", "OH", "MI", "IN"}
    CST_STATES = {"TN", "TX", "AL", "MS", "IL", "OK", "MO", "AR", "LA", "KS", "NE", "IA", "MN", "WI"}
    MST_STATES = {"AZ", "CO", "NM", "UT", "WY", "MT", "ID"}

    def __init__(self, template_dir: str | Path | None = None):
        base_path = Path(__file__).resolve().parent.parent
        self.template_dir = Path(template_dir) if template_dir else base_path / "templates" / "contracts"
        # autoescape=True (P1-4): lead/agent-controlled fields (owner_name,
        # address, ...) flow into these templates from the public ingest
        # webhook, so every {{ var }} must be HTML-escaped. The Documenso
        # placeholder tokens are unaffected — templates wrap them in
        # {% raw %} blocks, which emit literal text regardless of autoescape.
        self.env = Environment(
            loader=FileSystemLoader(str(self.template_dir)),
            autoescape=True,
        )
        self.env.filters["currency"] = self._format_currency

    @staticmethod
    def _format_currency(value: float | int | None) -> str:
        if value is None:
            return None
        return f"${float(value):,.2f}"

    def _extract_state(self, address: str) -> str:
        if not address:
            return "TN"
        match = re.search(r'\b([A-Z]{2})\s+\d{5}', address.upper())
        if match:
            return match.group(1)
        clean_addr = address.replace(',', ' ').upper()
        for part in clean_addr.split():
            if len(part) == 2 and part in self.EST_STATES.union(self.CST_STATES).union(self.MST_STATES):
                return part
        return "TN"

    def _get_timezone_str(self, state_code: str) -> str:
        if state_code in self.EST_STATES: return "EST"
        elif state_code in self.CST_STATES: return "CST"
        elif state_code in self.MST_STATES: return "MST"
        return "PST"

    @staticmethod
    def select_template_name(contract_type: str, creative_deal: bool = False, novation_deal: bool = False, subto_deal: bool = False) -> str:
        """
        Map a contract type + deal flags to the base template filename.
        Creative and novation deals only apply to agent-dialer offers (they are
        structurally agent agreements); the subject-to agreement applies to any
        deal (on-market agent or direct-to-seller) because the seller's
        existing mortgage stays in place regardless of how the lead arrived.
        Every other contract falls back to the agent or direct-to-seller
        purchase agreement.
        """
        if subto_deal:
            return "subject_to_agreement.html"
        if creative_deal and contract_type == "agent":
            return "creative_agent_agreement.html"
        if novation_deal and contract_type == "agent":
            return "novation_agreement.html"
        return "agent_purchase_agreement.html" if contract_type == "agent" else "dts_purchase_agreement.html"

    @classmethod
    def template_name_for_key(cls, template_key: str) -> str:
        filename = cls.TEMPLATE_FILENAMES.get(template_key)
        if not filename:
            raise ValueError(f"Unknown template_key '{template_key}'.")
        return filename

    def read_template_source(self, template_key: str) -> str:
        """
        Return the untouched base template source for `template_key` straight
        from disk. Used to seed the per-generation document editor; the file is
        never written back, so the base template always remains the original.
        """
        filename = self.template_name_for_key(template_key)
        return (self.template_dir / filename).read_text(encoding="utf-8")

    def validate_template_source(self, source: str) -> None:
        """
        Raise jinja2.TemplateSyntaxError when `source` is not valid Jinja/HTML.
        Called before a customized render so the operator gets a clear 422
        instead of a 500 at PDF time.
        """
        self.env.parse(source)

    def generate_pdf_bytes(self, html_content: str) -> bytes:
        from weasyprint import HTML
        """
        Converts a raw HTML string directly into a PDF byte buffer in memory,
        bypassing physical disk storage.
        """
        return HTML(string=html_content).write_pdf()

    def generate_cash_loi(
        self,
        lead_id: str,
        address: str,
        purchase_price: float,
        earnest_money_deposit: float,
        closing_date: str,
        due_diligence_days: int,
        lead_data: Optional[Dict[str, Any]] = None,
        contract_type: str = "dts",
        html_override: Optional[str] = None,
        **kwargs
    ) -> str:
        # Creative (seller-financing) and novation (renovate/flip) deals are
        # both agent-dialer agreements: the operator toggles the matching
        # template on for on-market agent deals. The subject-to agreement is
        # available on both flows (the existing mortgage stays in place either
        # way). Every other contract keeps the existing template selection
        # unchanged.
        creative_deal = bool(kwargs.get("creative_deal", False)) and contract_type == "agent"
        novation_deal = bool(kwargs.get("novation_deal", False)) and contract_type == "agent"
        subto_deal = bool(kwargs.get("subto_deal", False))
        template_name = self.select_template_name(contract_type, creative_deal, novation_deal, subto_deal)

        # Per-generation customization: when the operator supplied an edited
        # copy of the base template, render it from string instead of the
        # on-disk file. The base template on disk is never modified. Rendering
        # stays Jinja so variables and the {% raw %} Documenso tokens behave
        # exactly as the base would (and the is_draft branch still works).
        if html_override:
            template = self.env.from_string(html_override)
        else:
            template = self.env.get_template(template_name)
        lead = lead_data or {}
        property_addresses = [
            a for a in (kwargs.get("property_addresses") or []) if a
        ]
        # Preserve the historical "thirty (30)" wording at the default, while
        # rendering a custom operator-entered day count as a numeral.
        seller_belongings_days = int(kwargs.get("seller_belongings_days") or 30)

        state_code = lead.get("state") or self._extract_state(address)
        expiration_tz = self._get_timezone_str(state_code)

        now = datetime.now(timezone.utc)
        offer_date = now.strftime("%B %d, %Y")
        expiration_date = (now + timedelta(days=3)).strftime("%B %d, %Y")

        formatted_closing_date = closing_date
        try:
            if isinstance(closing_date, str) and "-" in closing_date:
                dt = datetime.strptime(closing_date, "%Y-%m-%d")
                formatted_closing_date = dt.strftime("%B %d, %Y")
        except Exception:
            # Non-ISO closing dates (e.g. "30 Days from Execution") are
            # legitimate — log the malformed value instead of swallowing it.
            logger.exception(
                "Could not reformat closing_date=%r; using the raw value", closing_date
            )

        context = {
            "buyer_company_name": "Driven By Assets LLC",
            "buyer_address": "100 Main St, Suite 200, Nashville, TN",
            "buyer_phone": "(555) 019-2831",
            "buyer_email": "acquisitions@drivenbyassets.com",
            "buyer_representative_name": "Acquisitions Manager",

            "offer_date": offer_date,
            "offer_expiration_date": expiration_date,
            "offer_expiration_tz": expiration_tz,
            "closing_date": formatted_closing_date,
            "due_diligence_days": due_diligence_days,

            "purchase_price": purchase_price,
            "earnest_money": earnest_money_deposit,

            "property_address": address if address and address != "On-Market Listing" else None,
            # Joint purchase (marketing agent offers): more than one property is
            # conveyed under a single contract. The agent template renders the
            # plural property sentence and defines the combined set as
            # "Property" so the rest of the agreement stays singular. Every
            # other template/flow leaves this empty and uses property_address.
            "property_addresses": property_addresses if len(property_addresses) > 1 else None,
            # Precedence (P3): manual operator input -> lead DB record -> None
            # (the template falls back to a fill-in token / blank line).
            # Marketing draft generation forces the Seller line blank: an
            # agent-owned pocket-listing lead carries the agent's name in
            # owner_name, which must never be printed as the seller. Every
            # other flow keeps the P3 fallback.
            "seller_name": None if kwargs.get("blank_seller") else (
                kwargs.get("seller_name")
                or lead.get("owner_name")
                or lead.get("full_name")
                or lead.get("seller_name")
            ),
            "county_name": lead.get("county"),
            "parcel_id": lead.get("apn") or lead.get("parcel_id"),
            "agent_name": kwargs.get("agent_name") or lead.get("agent_name"),
            "listing_brokerage": kwargs.get("listing_brokerage") or lead.get("brokerage") or lead.get("agency"),

            # Single control signal (P1) + render-mode flag (P4). The draft
            # render (is_draft=True) is structurally incapable of emitting
            # Documenso placeholder tokens.
            "require_agent_signature": bool(kwargs.get("require_agent_signature", False)),
            "is_draft": bool(kwargs.get("is_draft", False)),

            # Contract-language toggles. Both default to the historical wording
            # so a render that omits them is unchanged. `include_emd` false
            # removes every EMD clause; `buyer_pays_agent_fees` false shifts
            # realtor/agent fees to Seller and leaves Buyer paying only its
            # customary closing costs.
            "include_emd": bool(kwargs.get("include_emd", True)),
            "buyer_pays_agent_fees": bool(kwargs.get("buyer_pays_agent_fees", True)),
            # Included Items & Seller Belongings section (cash agent agreement).
            # The day count is configurable per generation; omitted → 30.
            "include_included_items": bool(kwargs.get("include_included_items", True)),
            "seller_belongings_days": seller_belongings_days,
            "seller_belongings_days_label": (
                "thirty (30)" if seller_belongings_days == 30 else str(seller_belongings_days)
            ),

            # Creative (seller-financing) terms — consumed only by the
            # creative_agent_agreement template; None for every other contract.
            "down_payment": kwargs.get("down_payment"),
            "amortization_period": kwargs.get("amortization_period"),
            "interest_rate": kwargs.get("interest_rate"),
            "balloon": kwargs.get("balloon"),

            # Novation (flip) terms — consumed only by the novation_agreement
            # template; flip_days defaults to 120 when the operator omits it.
            "seller_net": kwargs.get("seller_net"),
            "flip_days": kwargs.get("flip_days") or 120,

            # Subject-To (existing-financing) terms — consumed only by the
            # subject_to_agreement template; None/blank for every other
            # contract. Names are distinct from the creative terms so a single
            # request can carry either deal mode without field collisions.
            "cash_to_seller": kwargs.get("cash_to_seller"),
            "loan_balance": kwargs.get("loan_balance"),
            "existing_interest_rate": kwargs.get("existing_interest_rate"),
            "monthly_payment": kwargs.get("monthly_payment"),
            "arrears_amount": kwargs.get("arrears_amount"),
            "loan_servicer": kwargs.get("loan_servicer"),
            "loan_number": kwargs.get("loan_number"),

            "state_code": state_code,
            "is_attorney_state": state_code in self.ATTORNEY_STATES,
        }

        return self._hide_placeholder_tokens(template.render(**context))

    @staticmethod
    def _hide_placeholder_tokens(html: str) -> str:
        """
        Wraps Documenso placeholder tokens ({{signature, r1}}, etc.) in white
        spans so they occupy exactly the same layout space in the rendered PDF
        but are invisible in the final document. The tokens remain present in
        the PDF text layer so their positions can still be extracted.
        """
        for token in PLACEHOLDER_TOKENS:
            html = html.replace(token, f'<span style="color: #ffffff;">{token}</span>')
        return html

    @staticmethod
    def extract_placeholder_positions(pdf_bytes: bytes) -> Dict[str, list]:
        """
        Locates every placeholder token in a rendered contract PDF and returns
        Documenso v1 field coordinates (top-left percentage origin, 1-based page):
        {token: [{"page", "pageX", "pageY", "pageWidth", "pageHeight"}, ...]}
        One entry per occurrence, so repeated signature blocks get their own field.
        """
        positions: Dict[str, list] = {token: [] for token in PLACEHOLDER_TOKENS}

        with pymupdf.open(stream=pdf_bytes, filetype="pdf") as doc:
            for page_index, page in enumerate(doc):
                page_width = page.rect.width
                page_height = page.rect.height
                for token in PLACEHOLDER_TOKENS:
                    for rect in page.search_for(token):
                        positions[token].append({
                            "page": page_index + 1,
                            "pageX": round(rect.x0 / page_width * 100, 2),
                            "pageY": round(rect.y0 / page_height * 100, 2),
                            "pageWidth": round(rect.width / page_width * 100, 2),
                            "pageHeight": round(rect.height / page_height * 100, 2),
                        })

        return positions