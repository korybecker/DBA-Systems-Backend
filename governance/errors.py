"""Domain errors for governance endpoints and out-of-band provisioning."""

from __future__ import annotations

ERROR_BASE = "https://dba-system.example.com/errors"


class GovernanceError(Exception):
    """HTTP-mappable governance domain error."""

    def __init__(self, status_code: int, error_type: str, title: str, detail: str):
        self.status_code = status_code
        self.error_type = error_type
        self.title = title
        self.detail = detail
        super().__init__(detail)


class ProvisioningError(ValueError):
    """Out-of-band system-owner provisioning failure."""
