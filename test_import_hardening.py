"""
backend/test_import_hardening.py

Tests for the generalized CSV import adapter (leads/importer.py) and the
import hardening around it:

  1. Propwire cash-buyers ("People Leads") header variants: BOM, casing,
     spacing, formatted phone numbers, DNC flags (buyer lists keep DNC phones).
  2. Propwire seller export mapping (owners, phones, DNC, address compose).
  3. Generic CSV aliases + numeric sanitization (no whole-batch 422 for a
     malformed number).
  4. DealMachine snake_case mapping.
  5. Litigator=tcpa suppresses every phone on the row (even for buyer lists).
  6. Rows without an address are dropped instead of failing the request.
  7. Canonical snake_case rows pass through unchanged.

Run: pytest backend/test_import_hardening.py
"""
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

os.environ.setdefault("TWILIO_ACCOUNT_SID", "ACdummy")
os.environ.setdefault("TWILIO_AUTH_TOKEN", "dummy")
os.environ.setdefault("TWILIO_API_KEY", "dummy")
os.environ.setdefault("TWILIO_API_SECRET", "dummy")
os.environ.setdefault("TWILIO_TWIML_APP_SID", "dummy")

from leads.importer import (
    adapt_csv_rows,
    clean_phone,
    compose_address,
    normalize_header,
)
from leads.schemas import BulkImportRequest


def test_normalize_header_strips_bom_case_and_punctuation():
    assert normalize_header("\ufeffBuyer First Name") == "buyer first name"
    assert normalize_header("  Total Transactions # ") == "total transactions"
    assert normalize_header("Avg Sale $") == "avg sale"
    assert normalize_header("Do-Not_2 Call") == "do not 2 call"


def test_clean_and_compose_helpers():
    assert clean_phone("(314) 555-1234") == "3145551234"
    assert clean_phone("+1 314 555 1234") == "3145551234"
    assert clean_phone("555-0100") is None
    assert clean_phone("not a phone") is None
    assert compose_address("100 Main St", "Saint Louis", "MO", "63101") == (
        "100 Main St, Saint Louis, MO 63101"
    )
    assert compose_address("", "Saint Louis", "MO", "63101") == ""


def test_people_leads_header_variants_and_bom_map_correctly():
    row = {
        "\ufeffPhone 1": "(314) 555-1234",
        "phone 2": "3145555678",
        "Do Not 2 Call": "dnc",
        "Phone 3 Type": "Land Line",
        "Buyer First Name": "ACME HOLDINGS LLC",
        "Mailing Address": "100 Main St",
        "City": "Saint Louis",
        "State": "MO",
        "Zip": "63101",
        "Email": "BUYER@EXAMPLE.COM",
        "Litigator": "",
    }

    req = BulkImportRequest(list_name="Buyers", is_buyer_list=True, leads=[row])

    # Buyer-list imports keep DNC-flagged numbers too; the flag stays in
    # vendor metadata only.
    assert len(req.leads) == 2
    by_phone = {lead.owner_phone: lead for lead in req.leads}
    assert set(by_phone) == {"3145551234", "3145555678"}
    lead = by_phone["3145551234"]
    assert lead.owner_name == "ACME HOLDINGS LLC"
    assert lead.owner_email == "buyer@example.com"
    assert lead.address == "100 Main St, Saint Louis, MO 63101"
    assert lead.lead_source == "Propwire Buyer"
    slots = (lead.intelligence.source_metadata or {}).get("phone_slots") or []
    slot2 = next(slot for slot in slots if slot["slot"] == 2)
    assert slot2["dnc"] is True and slot2["dialable"] is False


def test_people_leads_row_keeps_buyer_metadata_summary():
    row = {
        "Buyer First Name": "CHAPMAN HOLDINGS LLC",
        "Buyer Last Name": "",
        "Buyer Type": "Cash Buyer",
        "Total Transactions #": "37",
        "Avg Sale $": "293264.884169884",
        "Properties Owned": "4",
        "Mailing Address": "4308 BELLE AVE",
        "City": "SAINT LOUIS",
        "State": "MO",
        "Zip": "63115",
        "County": "ST LOUIS CITY",
        "Name 1": "CHAPMAN, TONY",
        "Litigator": "",
        "Do Not 1 Call": "",
        "Phone 1": "3145550001",
        "Phone 1 Type": "Mobile",
        "Do Not 2 Call": "dnc",
        "Phone 2": "3145550002",
        "Do Not 3 Call": "tcpa",
        "Phone 3": "3145550003",
        "Email": "",
        "Profile URL": "https://propwire.com/cash-buyers/xyz",
    }

    req = BulkImportRequest(list_name="Buyers", is_buyer_list=True, leads=[row])

    assert len(req.leads) == 3
    assert {lead.owner_phone for lead in req.leads} == {
        "3145550001", "3145550002", "3145550003",
    }
    lead = next(lead for lead in req.leads if lead.owner_phone == "3145550001")
    assert lead.owner_name == "CHAPMAN HOLDINGS LLC"
    assert lead.owner_phone == "3145550001"
    assert lead.owner_email is None
    assert lead.source_url == "https://propwire.com/cash-buyers/xyz"
    assert "Buyer Type: Cash Buyer" in lead.raw_description
    assert "37 transactions" in lead.raw_description
    assert "Avg Sale $293264.884169884" in lead.raw_description
    assert "4 properties owned" in lead.raw_description
    assert "County: ST LOUIS CITY" in lead.raw_description


def test_litigator_tcpa_suppresses_all_phones_for_the_row():
    clean_row = {
        "Buyer First Name": "SAFE BUYER LLC",
        "Mailing Address": "10 Safe Rd",
        "City": "Nashville",
        "State": "TN",
        "Zip": "37201",
        "Litigator": "",
        "Do Not 1 Call": "",
        "Phone 1": "6155550001",
    }
    tcpa_row = {
        "Buyer First Name": "LITIGATOR LLC",
        "Mailing Address": "20 Risk Rd",
        "City": "Nashville",
        "State": "TN",
        "Zip": "37201",
        "Litigator": "tcpa",
        "Do Not 1 Call": "",
        "Phone 1": "6155550002",
    }

    expanded = adapt_csv_rows([clean_row, tcpa_row])

    dialable = [row["owner_phone"] for row in expanded if row.get("owner_phone")]
    assert dialable == ["6155550001"]
    litigator_rows = [row for row in expanded if row.get("owner_name") == "LITIGATOR LLC"]
    assert len(litigator_rows) == 1
    assert litigator_rows[0]["owner_phone"] is None

    # Buyer-list imports include DNC numbers but still honor Litigator=TCPA.
    buyer_expanded = adapt_csv_rows([clean_row, tcpa_row], include_dnc_phones=True)
    buyer_phones = [row["owner_phone"] for row in buyer_expanded if row.get("owner_phone")]
    assert buyer_phones == ["6155550001"]


def test_people_leads_dnc_only_row_is_imported_for_buyer_lists():
    row = {
        "Buyer First Name": "DNC ONLY LLC",
        "Mailing Address": "15 Buyer Way",
        "City": "Macon",
        "State": "GA",
        "Zip": "31201",
        "Litigator": "",
        "Phone 1": "4785550101",
        "Do Not 1 Call": "dnc",
        "Phone 2": "4785550102",
        "Do Not 2 Call": "dnc",
    }

    req = BulkImportRequest(list_name="Macon GA", is_buyer_list=True, leads=[row])

    assert {lead.owner_phone for lead in req.leads} == {"4785550101", "4785550102"}
    assert all(lead.owner_name == "DNC ONLY LLC" for lead in req.leads)
    metadata = req.leads[0].intelligence.source_metadata or {}
    slots = metadata.get("phone_slots") or []
    assert len(slots) == 2 and all(slot["dnc"] for slot in slots)


def test_propwire_seller_export_maps_owners_phones_and_dnc():
    row = {
        "Property Address": "12 Seller Way",
        "City": "Hendersonville",
        "State": "TN",
        "Zip": "37075",
        "Owner 1 First Name": "Pat",
        "Owner 1 Last Name": "Seller",
        "Owner 2 First Name": "Sam",
        "Owner 2 Last Name": "Seller",
        "Living Square Feet": "1,600",
        "Year Built": "1988",
        "Bedrooms": "3",
        "Bathrooms": "2",
        "Estimated Value": "$250,000",
        "Property URL": "https://propwire.com/seller/1",
        "Litigator": "",
        "Do Not 1 Call": "",
        "Phone 1": "(615) 555-0101",
        "Do Not 2 Call": "dnc",
        "Phone 2": "6155550102",
    }

    req = BulkImportRequest(list_name="Sellers", leads=[row])

    # Two owners x one non-DNC phone → two expanded rows.
    assert len(req.leads) == 2
    assert {lead.owner_name for lead in req.leads} == {"Pat Seller", "Sam Seller"}
    assert {lead.owner_phone for lead in req.leads} == {"6155550101"}
    lead = req.leads[0]
    assert lead.address == "12 Seller Way, Hendersonville, TN 37075"
    assert lead.sqft == 1600
    assert lead.year_built == 1988
    assert lead.beds == 3
    assert lead.baths == 2
    assert lead.listed_price == 25000000  # dollars_to_cents from BulkLeadItem
    assert lead.source_url == "https://propwire.com/seller/1"


def test_generic_csv_aliases_and_numeric_sanitization():
    row = {
        "Property Address": "42 Oak Ln",
        "City": "Nashville",
        "State": "TN",
        "Zip": "37203",
        "Full Name": "Jane Seller",
        "Phone Number": "(615) 555-0100",
        "E-mail": "JANE@EXAMPLE.COM",
        "List Price": "$199,900",
        "Bedrooms": "3",
        "Bathrooms": "2.5",
        "Square Feet": "1,800",
        "Year Built": "1999",
        "Days on Market": "not a number",
    }

    req = BulkImportRequest(list_name="Sellers", leads=[row])

    assert len(req.leads) == 1
    lead = req.leads[0]
    assert lead.owner_name == "Jane Seller"
    assert lead.owner_phone == "6155550100"
    assert lead.owner_email == "jane@example.com"
    assert lead.address == "42 Oak Ln, Nashville, TN 37203"
    assert lead.listed_price == 19990000
    assert lead.beds == 3
    assert lead.baths == 2.5
    assert lead.sqft == 1800
    assert lead.year_built == 1999
    assert lead.dom is None


def test_invalid_numbers_are_sanitized_instead_of_422():
    row = {
        "Property Address": "1 Bad Math Rd",
        "City": "Nashville",
        "State": "TN",
        "Zip": "37201",
        "Owner Name": "Pat Owner",
        "Phone": "6155550100",
        "List Price": "-5",
        "Bedrooms": "three",
        "Bathrooms": "-1",
        "Square Feet": "N/A",
        "Year Built": "0",
    }

    req = BulkImportRequest(list_name="Leads", leads=[row])

    lead = req.leads[0]
    assert lead.listed_price is None
    assert lead.beds is None
    assert lead.baths is None
    assert lead.sqft is None


def test_dealmachine_snake_case_headers_map():
    row = {
        "associated_property_address_full": "9 Machine Ave, Nashville, TN 37201",
        "first_name": "Dee",
        "last_name": "Machine",
        "phone_1": "6155550123",
        "phone_2": "6155550124",
        "dnc_2": "yes",
        "email_1": "DEE@EXAMPLE.COM",
    }

    req = BulkImportRequest(list_name="Leads", leads=[row])

    assert len(req.leads) == 1
    lead = req.leads[0]
    assert lead.owner_name == "Dee Machine"
    assert lead.owner_phone == "6155550123"
    assert lead.owner_email == "dee@example.com"
    assert lead.address == "9 Machine Ave, Nashville, TN 37201"


def test_rows_without_address_are_dropped_not_422():
    rows = [
        {"Buyer First Name": "No Address LLC", "Phone 1": "6155550001"},
        {
            "Buyer First Name": "Has Address LLC",
            "Mailing Address": "5 Good St",
            "City": "Nashville",
            "State": "TN",
            "Zip": "37201",
            "Phone 1": "6155550002",
        },
    ]

    req = BulkImportRequest(list_name="Buyers", is_buyer_list=True, leads=rows)

    # Buyer-list rows without location are still valid buyers (unclassified);
    # only non-buyer lead imports require an address.
    assert len(req.leads) == 2
    no_addr = next(item for item in req.leads if item.owner_name == "No Address LLC")
    assert no_addr.address == ""
    assert no_addr.mailing_state is None
    assert req.leads[1].mailing_city == "Nashville"
    assert req.leads[1].mailing_state == "TN"


def test_canonical_snake_case_row_passes_through():
    req = BulkImportRequest(
        list_name="Canonical",
        leads=[{
            "address": "1 Canonical Ct, Nashville, TN 37201",
            "owner_name": "Pat Canonical",
            "owner_phone": "6155550199",
            "owner_email": "PAT@EXAMPLE.COM",
            "listed_price": 100000,
            "beds": 2,
            "baths": 1,
            "sqft": 900,
            "year_built": 1950,
            "dom": 12,
            "lead_source": "Referral",
        }],
    )

    lead = req.leads[0]
    assert lead.owner_name == "Pat Canonical"
    assert lead.owner_phone == "6155550199"
    assert lead.owner_email == "pat@example.com"
    assert lead.address == "1 Canonical Ct, Nashville, TN 37201"
    assert lead.listed_price == 10000000
    assert lead.lead_source == "Referral"
