"""
backend/communications/templates.py

Template loading and URL building for Outbound Communications.
Loads email/sms templates from text files and builds mailto: and sms: URLs.
Based on SYSTEM_DESIGN.md Section 3.7.
"""

from __future__ import annotations

from pathlib import Path
from urllib.parse import quote, urlencode
from typing import NamedTuple

# Base directory for template files
PROMPTS_DIR = Path(__file__).parent.parent / "prompts"
EMAIL_TEMPLATES_PATH = PROMPTS_DIR / "email-templates.txt"
SMS_TEMPLATES_PATH = PROMPTS_DIR / "sms-templates.txt"

# Maximum SMS body length before URL encoding
MAX_SMS_LENGTH = 160


class EmailTemplate(NamedTuple):
    """Parsed email template."""
    template_key: str
    subject: str
    body: str


class SmsTemplate(NamedTuple):
    """Parsed SMS template."""
    template_key: str
    body: str


def _load_email_templates() -> dict[str, EmailTemplate]:
    """
    Load email templates from email-templates.txt.
    Format: template_key|subject|body
    """
    templates: dict[str, EmailTemplate] = {}
    
    if not EMAIL_TEMPLATES_PATH.exists():
        return templates
    
    with open(EMAIL_TEMPLATES_PATH, "r", encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if not line or line.startswith("#"):
                continue
            
            parts = line.split("|")
            if len(parts) >= 3:
                template_key = parts[0].strip()
                subject = parts[1].strip()
                body = parts[2].strip()
                templates[template_key] = EmailTemplate(template_key, subject, body)
    
    return templates


def _load_sms_templates() -> dict[str, SmsTemplate]:
    """
    Load SMS templates from sms-templates.txt.
    Format: template_key|body
    """
    templates: dict[str, SmsTemplate] = {}
    
    if not SMS_TEMPLATES_PATH.exists():
        return templates
    
    with open(SMS_TEMPLATES_PATH, "r", encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if not line or line.startswith("#"):
                continue
            
            parts = line.split("|")
            if len(parts) >= 2:
                template_key = parts[0].strip()
                body = parts[1].strip()
                templates[template_key] = SmsTemplate(template_key, body)
    
    return templates


# Cache templates at module load time
_EMAIL_TEMPLATES: dict[str, EmailTemplate] = _load_email_templates()
_SMS_TEMPLATES: dict[str, SmsTemplate] = _load_sms_templates()


def _interpolate_template(template_str: str, lead_data: dict) -> str:
    """
    Replace placeholders like {address} with values from lead_data.
    """
    result = template_str
    for key, value in lead_data.items():
        placeholder = f"{{{key}}}"
        result = result.replace(placeholder, str(value))
    return result


def build_mailto(
    email: str,
    subject: str,
    body: str,
) -> str:
    """
    Build a mailto: URL with URL-encoded subject and body.
    
    Args:
        email: Recipient email address
        subject: Email subject (will be URL-encoded)
        body: Email body (will be URL-encoded)
    
    Returns:
        mailto: URL string
    """
    encoded_subject = quote(subject, safe="")
    encoded_body = quote(body, safe="")
    
    return f"mailto:{email}?subject={encoded_subject}&body={encoded_body}"


def build_sms(
    phone_number: str,
    body: str,
) -> str:
    """
    Build an sms: URL with URL-encoded body.
    SMS body is truncated to MAX_SMS_LENGTH (160) characters BEFORE encoding.
    
    Args:
        phone_number: Recipient phone number
        body: SMS body (will be truncated to 160 chars, then URL-encoded)
    
    Returns:
        sms: URL string
    """
    # Truncate BEFORE encoding (per SYSTEM_DESIGN.md)
    truncated_body = body[:MAX_SMS_LENGTH]
    encoded_body = quote(truncated_body, safe="")
    
    return f"sms:{phone_number}?body={encoded_body}"


def get_email_links(lead_data: dict) -> list[dict]:
    """
    Generate email links for a lead.
    
    Args:
        lead_data: Dictionary with lead information (address, seller_name, etc.)
    
    Returns:
        List of email link dictionaries with template_key, label, href
    """
    links = []
    
    # Define email templates with their labels
    email_template_keys = [
        ("initial_offer", "Initial Offer Email"),
        ("follow_up_1", "Follow-up #1 Email"),
        ("follow_up_2", "Follow-up #2 Email"),
    ]
    
    for template_key, label in email_template_keys:
        if template_key not in _EMAIL_TEMPLATES:
            continue
        
        template = _EMAIL_TEMPLATES[template_key]
        
        # Interpolate placeholders
        subject = _interpolate_template(template.subject, lead_data)
        body = _interpolate_template(template.body, lead_data)
        
        # Get email from lead_data or use placeholder
        email = lead_data.get("seller_email", "seller@example.com")
        
        href = build_mailto(email, subject, body)
        
        links.append({
            "template_key": template_key,
            "label": label,
            "href": href,
        })
    
    return links


def get_sms_links(lead_data: dict) -> list[dict]:
    """
    Generate SMS links for a lead.
    
    Args:
        lead_data: Dictionary with lead information (address, seller_name, phone, etc.)
    
    Returns:
        List of SMS link dictionaries with template_key, label, href
    """
    links = []
    
    # Define SMS templates with their labels
    sms_template_keys = [
        ("initial_sms", "Initial SMS"),
        ("follow_up_sms", "Follow-up SMS"),
        ("reminder_sms", "Reminder SMS"),
    ]
    
    for template_key, label in sms_template_keys:
        if template_key not in _SMS_TEMPLATES:
            continue
        
        template = _SMS_TEMPLATES[template_key]
        
        # Interpolate placeholders
        body = _interpolate_template(template.body, lead_data)
        
        # Get phone from lead_data or use placeholder
        phone = lead_data.get("seller_phone", "+15551234567")
        
        href = build_sms(phone, body)
        
        links.append({
            "template_key": template_key,
            "label": label,
            "href": href,
        })
    
    return links
