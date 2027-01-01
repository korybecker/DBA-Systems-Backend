"""
backend/communications/service.py

Communications service for Outbound Communications and centralized
communication eligibility/suppression/consent governance.

Owns all SQL and eligibility/template-context assembly; the router only maps
results onto response schemas.

Based on SYSTEM_DESIGN.md Section 3.7.
"""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Optional

import asyncpg

from core.db import transaction
from core.demo import DEMO_ORG_ID
from governance.audit import AUDIT_ACTION_SUPPRESSION_REVOKED, insert_governance_audit
from governance.authority import (
    load_operator_context,
    operator_context_eligible,
    resolve_actor_global_authority,
)
from communications.eligibility import (
    CommunicationEligibilityService,
    get_policy,
    mask_address,
    normalize_channel,
    normalize_entity_type,
    normalize_scope,
    normalize_suppression_channel,
    _rowcount,
)
from communications.suppression_policy import classify_suppression_revocation
from communications.templates import get_email_links, get_sms_links

ERROR_BASE = "https://dba-system.example.com/errors"

# Documented outstanding legal / provider-policy decisions surfaced by
# GET /api/communications/policy rather than silently baked in.
OUTSTANDING_DECISIONS = [
    {
        "key": "express_consent_requirement",
        "question": (
            "Which channels require stored, explicit consent evidence for "
            "promotional outreach (vs. the current opt-out suppression model)?"
        ),
        "current_default": (
            "No express-consent gate; opt-outs/suppressions are enforced. "
            "Enable per channel with COMMUNICATION_CONSENT_REQUIRED_CHANNELS."
        ),
    },
    {
        "key": "quiet_hours",
        "question": (
            "Are time-of-day quiet-hour restrictions required by company "
            "policy or the operating jurisdictions?"
        ),
        "current_default": "Not enforced; needs policy + timezone rules before enabling.",
    },
    {
        "key": "provider_complaint_suppression",
        "question": (
            "Should provider hard bounces / spam complaints automatically "
            "create hard suppressions?"
        ),
        "current_default": (
            "Not wired; provider webhook events are not auto-suppressed. "
            "Record manual suppressions until provider policy is confirmed."
        ),
    },
    {
        "key": "transactional_after_unsubscribe",
        "question": (
            "May transactional email still reach a recipient who unsubscribed "
            "from marketing email?"
        ),
        "current_default": (
            "Yes - marketing-scope email unsubscribes do not block transactional "
            "sends. Set COMMUNICATION_ENFORCE_MARKETING_SUPPRESSION_ON_TRANSACTIONAL=1 "
            "to block regardless."
        ),
    },
    {
        "key": "shared_pool_suppression_governance",
        "question": (
            "Who may revoke a global/shared-pool suppression (organization_id NULL)?"
        ),
        "current_default": (
            "Only designated system owners or active eligible delegates may "
            "revoke eligible global (organization_id NULL) suppressions through "
            "explicit global revocation; organization admins manage their own "
            "scope. Recipient opt-outs/consent restrictions fail closed."
        ),
    },
]


class CommunicationGovernanceError(Exception):
    """Domain error for suppression/consent governance endpoints."""

    def __init__(self, status_code: int, error_type: str, title: str, detail: str):
        self.status_code = status_code
        self.error_type = error_type
        self.title = title
        self.detail = detail
        super().__init__(detail)


class CommunicationService:
    """Service class for communications operations."""

    def __init__(self, db: asyncpg.Connection):
        self.db = db

    async def get_lead(self, lead_id: str, organization_id: Optional[str] = None) -> Optional[dict]:
        """Fetch a non-deleted lead by id, or None when it does not exist.

        P1-5: when an organization scope is supplied, rows outside it are
        invisible (treated as non-existent -> router 404).
        """
        org_clause = " AND organization_id = $2" if organization_id else ""
        params = [lead_id, organization_id] if organization_id else [lead_id]
        row = await self.db.fetchrow(
            f"SELECT * FROM leads WHERE id = $1 AND deleted_at IS NULL{org_clause}",
            *params
        )
        return dict(row) if row else None

    def build_communication_links(self, lead: dict, username: str) -> dict:
        """
        Build outbound communication links (mailto: and sms:) for a lead.

        Returns {"email_links": [...], "sms_links": [...]} with pre-built
        URLs. mailto: subject/body are URL-encoded; sms: body is URL-encoded
        and truncated to 160 characters maximum.
        """
        # Build lead data for template interpolation
        lead_data = {
            "address": lead.get("address", ""),
            "listed_price": lead.get("listed_price", 0),
            "seller_name": "Seller",  # Could be extended to store seller name
            "seller_email": "seller@example.com",  # Could be extended
            "seller_phone": "+15551234567",  # Could be extended
            "agent_name": username,
            "agent_phone": "555-123-4567",
            "city": "New York",  # Could be extracted from address
            "offer_amount": f"${lead.get('listed_price', 0):,}",
        }

        return {
            "email_links": get_email_links(lead_data),
            "sms_links": get_sms_links(lead_data),
        }

    # ── Eligibility / suppression / consent governance ─────────────────────

    async def evaluate_for_user(
        self,
        user: dict,
        *,
        channel: str,
        purpose: str = "promotional",
        entity_type: Optional[str] = None,
        entity_id: Optional[str] = None,
        email: Optional[str] = None,
        phone: Optional[str] = None,
        is_test: bool = False,
    ) -> dict:
        """Safe eligibility answer for the calling operator's organization."""
        result = await CommunicationEligibilityService(self.db).evaluate(
            channel=channel,
            purpose=purpose,
            organization_id=user.get("organization_id"),
            entity_type=entity_type,
            entity_id=entity_id,
            email=email,
            phone=phone,
            is_test=is_test,
            sender_identity=user.get("username"),
        )
        return result.to_public_dict()

    async def list_suppressions(self, organization_id: Optional[str]) -> list[dict]:
        """List active suppressions visible to an organization (masked)."""
        if organization_id is None:
            rows = await self.db.fetch(
                "SELECT id, organization_id, channel, scope, address_key, reason, "
                "source, source_entity_type, source_entity_id, created_at, expires_at "
                "FROM communication_suppressions "
                "WHERE revoked_at IS NULL AND organization_id IS NULL "
                "ORDER BY created_at DESC LIMIT 500"
            )
        else:
            # Demo orgs never see global (organization_id NULL) suppressions.
            shared_clause = "organization_id = $1" if organization_id == DEMO_ORG_ID else "(organization_id IS NULL OR organization_id = $1)"
            rows = await self.db.fetch(
                "SELECT id, organization_id, channel, scope, address_key, reason, "
                "source, source_entity_type, source_entity_id, created_at, expires_at "
                "FROM communication_suppressions "
                "WHERE revoked_at IS NULL "
                f"AND {shared_clause} "
                "ORDER BY created_at DESC LIMIT 500",
                organization_id,
            )
        items = []
        for row in rows or []:
            item = dict(row)
            items.append({
                "id": item["id"],
                "channel": item.get("channel") or "all",
                "scope": item.get("scope") or "all",
                "masked_address": mask_address(item.get("address_key")),
                "reason": item.get("reason") or "suppressed",
                "source": item.get("source"),
                "entity_type": item.get("source_entity_type"),
                "entity_id": item.get("source_entity_id"),
                "created_at": item.get("created_at") or "",
                "expires_at": item.get("expires_at"),
            })
        return items

    async def _resolve_scope_address(
        self,
        actor: dict,
        *,
        channel: str,
        entity_type: Optional[str],
        entity_id: Optional[str],
        email: Optional[str],
        phone: Optional[str],
        address: Optional[str],
        allow_derived_channel: bool = False,
    ) -> tuple[Optional[str], Optional[str], Optional[str], Optional[str]]:
        """Resolve (scope_org, address, canonical entity type, entity id).

        Organization isolation: an actor may only reference entities in its
        own organization or the shared pool (organization_id NULL). Shared-pool
        targets produce global suppressions (organization_id NULL) so every
        tenant observing the shared buyer honors the opt-out.
        """
        actor_org = str(actor.get("organization_id") or "").strip()
        if not actor_org:
            raise CommunicationGovernanceError(
                403, f"{ERROR_BASE}/forbidden", "Forbidden",
                "An organization-scoped administrator is required to manage suppressions.",
            )
        kind = normalize_entity_type(entity_type)
        target_id = str(entity_id) if entity_id else None
        entity_row = None
        if kind and target_id:
            entity_row = await CommunicationEligibilityService(self.db).load_entity(kind, target_id)
            if entity_row is None:
                raise CommunicationGovernanceError(
                    404, f"{ERROR_BASE}/not-found", "Resource Not Found",
                    "The referenced contact was not found.",
                )
            entity_org = entity_row.get("organization_id")
            if (
                entity_org is not None
                and actor_org is not None
                and entity_org != actor_org
            ):
                raise CommunicationGovernanceError(
                    404, f"{ERROR_BASE}/not-found", "Resource Not Found",
                    "The referenced contact was not found.",
                )

        raw_address = email or phone or address
        if not raw_address and entity_row is not None:
            if channel == "email" or (allow_derived_channel and normalize_channel(channel) == "email"):
                raw_address = entity_row.get("email")
            else:
                raw_address = entity_row.get("phone")

        if not raw_address:
            raise CommunicationGovernanceError(
                422, f"{ERROR_BASE}/validation", "Validation Error",
                "A usable contact address is required for this operation.",
            )

        if entity_row is not None:
            entity_org = entity_row.get("organization_id")
            if entity_org is None:
                scope_org = None
            else:
                scope_org = actor_org if actor_org is not None else entity_org
        else:
            scope_org = actor_org

        return scope_org, str(raw_address), kind, target_id

    async def create_suppression(self, actor: dict, data: dict) -> dict:
        """Record a manual suppression, scoped to the actor's organization."""
        eligibility = CommunicationEligibilityService(self.db)
        scope_org, raw_address, kind, target_id = await self._resolve_scope_address(
            actor,
            channel=data.get("channel") or "all",
            entity_type=data.get("entity_type"),
            entity_id=data.get("entity_id"),
            email=data.get("email"),
            phone=data.get("phone"),
            address=data.get("address"),
        )
        norm_channel = normalize_suppression_channel(data.get("channel"))
        scope = normalize_scope(data.get("scope"))
        reason = str(data.get("reason") or "").strip()
        if not reason:
            raise CommunicationGovernanceError(
                422, f"{ERROR_BASE}/validation", "Validation Error",
                "A suppression reason is required.",
            )
        source = str(data.get("source") or "").strip() or "admin_manual"
        stored = await eligibility.record_suppression(
            channel=norm_channel or "all",
            address=raw_address,
            reason=reason,
            source=source,
            scope=scope,
            organization_id=scope_org,
            entity_type=kind,
            entity_id=target_id,
            created_by=actor.get("username"),
            expires_at=data.get("expires_at"),
        )
        if stored is None:
            raise CommunicationGovernanceError(
                422, f"{ERROR_BASE}/validation", "Validation Error",
                "The contact address could not be normalized for this suppression.",
            )
        return {
            "id": stored["id"],
            "channel": norm_channel or "all",
            "scope": stored.get("scope", scope),
            "masked_address": mask_address(stored["address_key"]),
            "reason": stored.get("reason", reason),
            "source": stored.get("source", source),
            "entity_type": kind,
            "entity_id": target_id,
            "created_at": stored["created_at"],
            "expires_at": stored.get("expires_at", data.get("expires_at")),
        }

    async def revoke_suppression(
        self,
        actor: dict,
        suppression_id: str,
        *,
        reason: Optional[str] = None,
        scope: str = "organization",
    ) -> dict:
        """Revoke an administratively revocable suppression with audit.

        Organization admins keep existing organization-scoped authority; global
        rows require explicit ``scope='global'`` plus live system-owner or
        eligible delegated authority. Recipient opt-outs, consent-related
        restrictions and unrecognized provenance fail closed for every manual
        revocation path.
        """
        revocation_reason = str(reason or "").strip()
        if not revocation_reason:
            raise CommunicationGovernanceError(
                422, f"{ERROR_BASE}/validation", "Validation Error",
                "A revocation reason is required.",
            )
        norm_scope = str(scope or "organization").strip().lower()
        if norm_scope not in ("organization", "global"):
            raise CommunicationGovernanceError(
                422, f"{ERROR_BASE}/validation", "Validation Error",
                "Unsupported revocation scope.",
            )
        async with transaction(self.db) as conn:
            row = await conn.fetchrow(
                "SELECT id, organization_id, organization_scope, channel, scope, "
                "address_key, reason, source, source_entity_type, source_entity_id, "
                "created_by, created_at, expires_at, revoked_at, revoked_by, "
                "revoked_by_operator_id, revocation_reason "
                "FROM communication_suppressions WHERE id = $1 FOR UPDATE",
                suppression_id,
            )
            if row is None:
                raise CommunicationGovernanceError(
                    404, f"{ERROR_BASE}/not-found", "Resource Not Found",
                    "Suppression not found.",
                )
            row = dict(row)
            row_org = row.get("organization_id")
            authority = None
            actor_username = str(actor.get("username") or actor.get("sub") or "").strip()
            actor_operator_id = str(actor.get("operator_id") or "").strip() or None
            actor_organization_id: Optional[str] = None
            if row_org is None:
                if norm_scope != "global":
                    raise CommunicationGovernanceError(
                        403, f"{ERROR_BASE}/forbidden", "Forbidden",
                        "Global suppressions require explicit global revocation authority.",
                    )
                authority = await resolve_actor_global_authority(conn, actor, lock=True)
                if authority is None:
                    raise CommunicationGovernanceError(
                        403, f"{ERROR_BASE}/forbidden", "Forbidden",
                        "Global suppression revocation requires system owner or delegated global authority.",
                    )
                actor_username = authority.operator_identity
                actor_operator_id = authority.operator_id
                actor_organization_id = authority.organization_id
            else:
                if norm_scope == "global":
                    raise CommunicationGovernanceError(
                        422, f"{ERROR_BASE}/validation", "Validation Error",
                        "Global revocation scope does not apply to an organization-scoped suppression.",
                    )
                if not actor_operator_id:
                    raise CommunicationGovernanceError(
                        403, f"{ERROR_BASE}/forbidden", "Forbidden",
                        "An immutable acting operator identity is required to revoke a suppression.",
                    )
                live_ctx = await load_operator_context(
                    conn, actor_operator_id, lock=True
                )
                live_eligible = operator_context_eligible(live_ctx)
                if not live_eligible or str(
                    (live_ctx or {}).get("role") or ""
                ).strip() != "admin":
                    raise CommunicationGovernanceError(
                        403, f"{ERROR_BASE}/forbidden", "Forbidden",
                        "Administrator role required to revoke an organization suppression.",
                    )
                live_org = str((live_ctx or {}).get("organization_id") or "").strip()
                if not live_org or live_org != row_org:
                    raise CommunicationGovernanceError(
                        404, f"{ERROR_BASE}/not-found", "Resource Not Found",
                        "Suppression not found.",
                    )
                actor_username = str(
                    (live_ctx or {}).get("username") or actor_username
                ).strip()
                actor_organization_id = live_org
            policy = classify_suppression_revocation(row)
            if not policy.allowed:
                raise CommunicationGovernanceError(
                    403, f"{ERROR_BASE}/forbidden", "Forbidden",
                    policy.denial_detail,
                )
            if row.get("revoked_at"):
                return {
                    "id": suppression_id,
                    "revoked": True,
                    "revoked_by_operator_id": row.get("revoked_by_operator_id"),
                    "revocation_reason": row.get("revocation_reason"),
                }
            now = datetime.now(timezone.utc).isoformat()
            result = await conn.execute(
                "UPDATE communication_suppressions "
                "SET revoked_at = $1, revoked_by = $2, "
                "revoked_by_operator_id = $4, revocation_reason = $5 "
                "WHERE id = $3 AND revoked_at IS NULL",
                now, actor_username, suppression_id,
                actor_operator_id, revocation_reason,
            )
            if _rowcount(result, default=1) <= 0:
                return {
                    "id": suppression_id,
                    "revoked": True,
                    "revoked_by_operator_id": actor_operator_id,
                    "revocation_reason": revocation_reason,
                }
            await insert_governance_audit(
                conn,
                action=AUDIT_ACTION_SUPPRESSION_REVOKED,
                organization_id=row_org,
                actor_organization_id=actor_organization_id,
                actor_operator_id=actor_operator_id,
                actor_identity=actor_username or "unknown",
                target_type="suppression",
                target_id=suppression_id,
                target_operator_id=None,
                target_identity=mask_address(row.get("address_key")),
                reason=revocation_reason,
                previous_state={
                    "revoked": False,
                    "revoked_at": None,
                    "organization_id": row_org,
                    "channel": row.get("channel"),
                    "scope": row.get("scope"),
                    "source": row.get("source"),
                    "reason": row.get("reason"),
                },
                new_state={
                    "revoked": True,
                    "revoked_at": now,
                    "revoked_by": actor_username,
                    "revoked_by_operator_id": actor_operator_id,
                    "revocation_reason": revocation_reason,
                },
                evidence={
                    "suppression_id": suppression_id,
                    "organization_id": row_org,
                    "actor_organization_id": actor_organization_id,
                    "suppression_scope": "global" if row_org is None else "organization",
                    "requested_scope": norm_scope,
                    "channel": row.get("channel"),
                    "channel_scope": row.get("scope"),
                    "provenance_source": row.get("source"),
                    "provenance_classification": policy.category,
                    "provenance_code": policy.code,
                    "actor_authority": authority.kind if authority else "organization_admin",
                    "grant_id": authority.grant_id if authority else None,
                    "masked_address": mask_address(row.get("address_key")),
                },
            )
        return {
            "id": suppression_id,
            "revoked": True,
            "revoked_by_operator_id": actor_operator_id,
            "revocation_reason": revocation_reason,
        }

    async def record_consent(self, actor: dict, data: dict) -> dict:
        """Record explicit consent evidence for the actor's organization."""
        channel = normalize_channel(data.get("channel"))
        scope_org, raw_address, kind, target_id = await self._resolve_scope_address(
            actor,
            channel=channel or "email",
            entity_type=data.get("entity_type"),
            entity_id=data.get("entity_id"),
            email=data.get("email"),
            phone=data.get("phone"),
            address=data.get("address"),
            allow_derived_channel=True,
        )
        source = str(data.get("source") or "").strip()
        if not source:
            raise CommunicationGovernanceError(
                422, f"{ERROR_BASE}/validation", "Validation Error",
                "A consent source is required.",
            )
        stored = await CommunicationEligibilityService(self.db).record_consent(
            channel=channel or "email",
            address=raw_address,
            status=data.get("status") or "granted",
            source=source,
            evidence=data.get("evidence"),
            organization_id=scope_org,
            entity_type=kind,
            entity_id=target_id,
            created_by=actor.get("username"),
        )
        if stored is None:
            raise CommunicationGovernanceError(
                422, f"{ERROR_BASE}/validation", "Validation Error",
                "The consent record could not be stored for this channel/address.",
            )
        return {
            "id": stored["id"],
            "channel": stored["channel"],
            "status": stored["status"],
            "source": stored["source"],
            "granted_at": stored["granted_at"],
            "revoked_at": stored["revoked_at"],
        }

    @staticmethod
    def policy_info() -> dict:
        """Return configurable policy flags + documented outstanding decisions."""
        policy = get_policy()
        return {
            "consent_required_channels": sorted(policy.consent_required_channels),
            "enforce_marketing_suppression_on_transactional": (
                policy.enforce_marketing_suppression_on_transactional
            ),
            "block_transactional_on_do_not_contact": policy.block_transactional_on_do_not_contact,
            "outstanding_decisions": OUTSTANDING_DECISIONS,
        }
