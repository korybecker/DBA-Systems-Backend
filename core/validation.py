"""
backend/core/validation.py

Shared input validators for cross-module contracts.

Password policy (P2-4, ASVS V2.1): 8–64 characters (64 keeps multibyte
UTF-8 safely under bcrypt's 72-byte truncation limit), at least one letter
and one digit, and an exact-match blocklist of the most common breached
passwords (offline substitute for a breached-corpus API call — no external
network dependency on the registration path).
"""

from __future__ import annotations

# Case-insensitive exact-match blocklist (top breached/crackable passwords).
COMMON_PASSWORDS = frozenset({
    "password", "password1", "password123", "passw0rd", "p@ssw0rd",
    "12345678", "123456789", "1234567890", "11111111", "abc12345",
    "qwerty123", "qwertyuiop", "iloveyou", "letmein", "welcome1",
    "monkey123", "dragon123", "football", "baseball", "sunshine",
    "princess", "superman", "batman123", "admin123", "trustno1",
})

MIN_PASSWORD_LENGTH = 8
MAX_PASSWORD_LENGTH = 64  # bcrypt silently truncates past 72 bytes


def validate_password_strength(password: str) -> str:
    """
    Enforce the password policy. Returns the password unchanged on success;
    raises ValueError with a user-safe message on failure. Intended for
    Pydantic field_validators on password-accepting schemas.
    """
    if len(password) < MIN_PASSWORD_LENGTH:
        raise ValueError(
            f"Password must be at least {MIN_PASSWORD_LENGTH} characters long."
        )
    if len(password) > MAX_PASSWORD_LENGTH:
        raise ValueError(
            f"Password must be at most {MAX_PASSWORD_LENGTH} characters long."
        )
    if not any(c.isalpha() for c in password) or not any(c.isdigit() for c in password):
        raise ValueError("Password must contain at least one letter and one number.")
    if password.lower() in COMMON_PASSWORDS:
        raise ValueError("This password is too common. Please choose a stronger one.")
    return password
