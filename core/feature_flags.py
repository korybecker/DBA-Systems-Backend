"""
backend/core/feature_flags.py

Process-environment feature flags for Phase 3 production-facing workflows.

Defaults are OFF so deploying code/migrations does not change production
behaviour. Local `.env.test` enables the flags for QA. Existing Phase 2 legacy
list/dialer paths stay available for rollback when flags are disabled.
"""

from __future__ import annotations

import os


def _env_bool(name: str, default: bool = False) -> bool:
    raw = os.getenv(name)
    if raw is None:
        return default
    return str(raw).strip().lower() in ("1", "true", "yes", "on")


def inventory_allocation_enabled() -> bool:
    """Shared Inventory allocation, campaign archiving and claim retirement."""
    return _env_bool("PHASE3_ALLOCATION_ENABLED", False)


def work_queues_enabled() -> bool:
    """Dynamic My Work / relationship / No Answer / Call Again work queues."""
    return _env_bool("PHASE3_WORK_QUEUES_ENABLED", False)


def continuous_allocation_flag_enabled() -> bool:
    """Master kill-switch for optional continuous-pull allocation."""
    return _env_bool("PHASE3_CONTINUOUS_ALLOCATION_ENABLED", True)


def phase4_enabled() -> bool:
    """Phase 4 performance analytics + deal lifecycle workflows.

    Off by default so deploying code and migration 110 does not activate the
    new workflows in production before explicit enablement.
    """
    return _env_bool("PHASE4_ENABLED", False)


def phase5d_enabled() -> bool:
    """Phase 5D interdepartmental handoffs, dispositions and coordination.

    Off by default so deploying code and migration 117 preserves Phase 5C
    deal/marketing workflow behavior until explicitly enabled.
    """
    return _env_bool("PHASE5D_ENABLED", False)


def phase5e_enabled() -> bool:
    """Phase 5E departmental workspaces and role-aware navigation.

    Off by default so deploying the workspace contract preserves the existing
    navigation, dashboard, and route behavior until explicitly enabled.
    """
    return _env_bool("PHASE5E_ENABLED", False)


def phase3_flags() -> dict:
    return {
        "inventory_allocation": inventory_allocation_enabled(),
        "work_queues": work_queues_enabled(),
        "continuous_allocation": continuous_allocation_flag_enabled(),
    }


def phase4_flags() -> dict:
    return {"phase4": phase4_enabled(), "phase5d": phase5d_enabled()}
