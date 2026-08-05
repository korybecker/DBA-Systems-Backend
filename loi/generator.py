"""
backend/loi/generator.py

HTML Contract rendering engine for Purchase and Sale Agreements using Jinja2 templates.
Replaces ReportLab PDF drawing logic with HTML/CSS rendering.
"""

from __future__ import annotations

from pathlib import Path
from datetime import datetime, timezone, timedelta
from typing import Optional, Dict, Any
import re
from jinja2 import Environment, FileSystemLoader


class LOIGenerator:
    """
    Renders official HTML Purchase and Sale Agreements using Jinja2 templates.
    """

    # Attorney Closing States
    ATTORNEY_STATES = {"GA", "NY", "NC", "SC", "MA", "CT", "DE", "ME", "MD", "NH", "NJ", "RI", "VT", "WV"}

    # Timezone Mappings
    EST_STATES = {"GA", "NY", "NC", "SC", "FL", "VA", "MA", "CT", "DE", "MD", "NH", "NJ", "PA", "RI", "VT", "WV", "OH", "MI", "IN"}
    CST_STATES = {"TN", "TX", "AL", "MS", "IL", "OK", "MO", "AR", "LA", "KS", "NE", "IA", "MN", "WI"}
    MST_STATES = {"AZ", "CO", "NM", "UT", "WY", "MT", "ID"}

    def __init__(self, output_dir: str | Path | None = None, template_dir: str | Path | None = None):
        base_path = Path(__file__).parent.parent
        self.template_dir = Path(template_dir) if template_dir else base_path / "templates" / "contracts"
        self.output_dir = Path(output_dir) if output_dir else base_path.parent / "outputs"
        self.output_dir.mkdir(parents=True, exist_ok=True)

        self.env = Environment(loader=FileSystemLoader(str(self.template_dir)))
        self.env.filters["currency"] = self._format_currency

    @staticmethod
    def _format_currency(value: float | int | None) -> str:
        if value is None:
            return "$0.00"
        return f"${float(value):,.2f}"

    def _extract_state(self, address: str) -> str:
        """Extracts 2-letter state code from a standard US address string."""
        # Looks for state pattern before zip code, e.g., 'Atlanta, GA 30311'
        match = re.search(r'\b([A-Z]{2})\s+\d{5}', address.upper())
        if match:
            return match.group(1)
        # Fallback: check token matches
        clean_addr = address.replace(',', ' ').upper()
        parts = clean_addr.split()
        for part in parts:
            if len(part) == 2 and part in self.EST_STATES.union(self.CST_STATES).union(self.MST_STATES):
                return part
        return "TN"  # Default to TN HQ state if undetectable

    def _get_timezone_str(self, state_code: str) -> str:
        """Returns regional timezone string based on state."""
        if state_code in self.EST_STATES:
            return "EST"
        elif state_code in self.CST_STATES:
            return "CST"
        elif state_code in self.MST_STATES:
            return "MST"
        return "PST"

    def generate_cash_loi(
        self,
        lead_id: str,
        address: str,
        purchase_price: float,
        earnest_money_deposit: float,
        closing_date: str,
        due_diligence_days: int,
        lead_data: Optional[Dict[str, Any]] = None,
        **kwargs
    ) -> str:
        """
        Render the Cash Purchase Agreement HTML template and output file.
        """
        template = self.env.get_template("cash_purchase_agreement.html")
        lead = lead_data or {}

        # Parse State & Timezone
        state_code = lead.get("state") or self._extract_state(address)
        expiration_tz = self._get_timezone_str(state_code)

        now = datetime.now(timezone.utc)
        offer_date = now.strftime("%B %d, %Y")
        expiration_date = (now + timedelta(days=3)).strftime("%B %d, %Y")

        # Format closing date if passed as YYYY-MM-DD string
        formatted_closing_date = closing_date
        try:
            if isinstance(closing_date, str) and "-" in closing_date:
                dt = datetime.strptime(closing_date, "%Y-%m-%d")
                formatted_closing_date = dt.strftime("%B %d, %Y")
        except Exception:
            pass

        context = {
            # Buyer Info (Nashville HQ)
            "buyer_company_name": "Driven By Assets LLC",
            "buyer_address": "100 Main St, Suite 200, Nashville, TN",
            "buyer_phone": "(555) 019-2831",
            "buyer_email": "acquisitions@drivenbyassets.com",
            "buyer_representative_name": "Acquisitions Manager",

            # Contract Dates & Timezones
            "offer_date": offer_date,
            "offer_expiration_date": expiration_date,
            "offer_expiration_tz": expiration_tz,
            "closing_date": formatted_closing_date,
            "due_diligence_days": due_diligence_days,

            # Deal Terms
            "purchase_price": purchase_price,
            "earnest_money": earnest_money_deposit,

            # Property & Lead Metadata (with safe defaults)
            "property_address": address,
            "seller_name": lead.get("owner_name") or lead.get("seller_name") or "Property Owner of Record",
            "county_name": lead.get("county") or "County of Record",
            "parcel_id": lead.get("apn") or lead.get("parcel_id"),
            "year_built": int(lead["year_built"]) if lead.get("year_built") else None,

            # Dynamic Condition Flags
            "state_code": state_code,
            "is_attorney_state": state_code in self.ATTORNEY_STATES,
            "is_tenant_occupied": bool(lead.get("is_tenant_occupied", False)),
            "has_hoa": bool(lead.get("has_hoa", False) or (lead.get("hoa_fee") and lead.get("hoa_fee") > 0)),
        }

        rendered_html = template.render(**context)

        timestamp = now.strftime("%Y%m%d_%H%M%S")
        filename = f"{lead_id}_Cash_{timestamp}.html"
        filepath = self.output_dir / filename

        with open(filepath, "w", encoding="utf-8") as f:
            f.write(rendered_html)

        return str(filepath)