"""
backend/db/migrations/122_phase5f_governance_integrity.py

Phase 5F.1B.3 correction â€” governance integrity hardening.

Additive schema:
- Durable suspension state on system-owner designations and delegated grants.
- Designation-bound delegation (grants record the granting designation id).
- Eligibility-change triggers that durably suspend privileged authority when an
  operator becomes (or was) ineligible, requiring controlled recovery or
  explicit renewed authorization rather than ordinary account reactivation.
- Immutable administrative revocation operator id + reason on suppression rows.
- Separate acting-operator organization on governance audit records.
- Append-only audit entries for automatic suspension events.

No historical suppression rows are rewritten and no owner is designated by the
migration. Pre-existing delegated grants have NULL granted_by_designation_id
and fail closed until explicitly renewed.
"""

from __future__ import annotations

MIGRATION_VERSION = 122
MIGRATION_NAME = "phase5f_governance_integrity"


def get_migration_sql() -> list[str]:
    return [
        # ── Suppression revocation evidence ─────────────────────────────
        """
        ALTER TABLE communication_suppressions
            ADD COLUMN IF NOT EXISTS revoked_by_operator_id TEXT
        """,
        """
        ALTER TABLE communication_suppressions
            ADD COLUMN IF NOT EXISTS revocation_reason TEXT
        """,
        """
        DO $$
        BEGIN
            IF NOT EXISTS (
                SELECT 1 FROM pg_constraint
                WHERE conname = 'chk_communication_suppressions_revocation_evidence'
            ) THEN
                ALTER TABLE communication_suppressions
                    ADD CONSTRAINT chk_communication_suppressions_revocation_evidence
                    CHECK (
                        (revoked_by_operator_id IS NULL AND revocation_reason IS NULL)
                        OR (
                            revoked_by_operator_id IS NOT NULL
                            AND revocation_reason IS NOT NULL
                            AND length(btrim(revocation_reason)) > 0
                        )
                    );
            END IF;
        END;
        $$ LANGUAGE plpgsql
        """,
        # ── Audit actor organization distinction ────────────────────────
        """
        ALTER TABLE governance_audit_log
            ADD COLUMN IF NOT EXISTS actor_organization_id TEXT
        """,
        # ── Durable governance suspension + designation binding ─────────
        """
        ALTER TABLE system_owner_designations
            ADD COLUMN IF NOT EXISTS suspended_at TEXT
        """,
        """
        ALTER TABLE system_owner_designations
            ADD COLUMN IF NOT EXISTS suspension_reason TEXT
        """,
        """
        DO $$
        BEGIN
            IF NOT EXISTS (
                SELECT 1 FROM pg_constraint
                WHERE conname = 'chk_system_owner_designations_suspension'
            ) THEN
                ALTER TABLE system_owner_designations
                    ADD CONSTRAINT chk_system_owner_designations_suspension
                    CHECK (
                        (suspended_at IS NULL AND suspension_reason IS NULL)
                        OR (
                            suspended_at IS NOT NULL
                            AND suspension_reason IS NOT NULL
                            AND length(btrim(suspension_reason)) > 0
                        )
                    );
            END IF;
        END;
        $$ LANGUAGE plpgsql
        """,
        """
        ALTER TABLE global_suppression_grants
            ADD COLUMN IF NOT EXISTS granted_by_designation_id TEXT
        """,
        """
        ALTER TABLE global_suppression_grants
            ADD COLUMN IF NOT EXISTS suspended_at TEXT
        """,
        """
        ALTER TABLE global_suppression_grants
            ADD COLUMN IF NOT EXISTS suspension_reason TEXT
        """,
        """
        DO $$
        BEGIN
            IF NOT EXISTS (
                SELECT 1 FROM pg_constraint
                WHERE conname = 'chk_global_suppression_grants_suspension'
            ) THEN
                ALTER TABLE global_suppression_grants
                    ADD CONSTRAINT chk_global_suppression_grants_suspension
                    CHECK (
                        (suspended_at IS NULL AND suspension_reason IS NULL)
                        OR (
                            suspended_at IS NOT NULL
                            AND suspension_reason IS NOT NULL
                            AND length(btrim(suspension_reason)) > 0
                        )
                    );
            END IF;
            IF NOT EXISTS (
                SELECT 1 FROM pg_constraint
                WHERE conname = 'fk_global_suppression_grants_designation'
            ) THEN
                ALTER TABLE global_suppression_grants
                    ADD CONSTRAINT fk_global_suppression_grants_designation
                    FOREIGN KEY (granted_by_designation_id)
                    REFERENCES system_owner_designations(id);
            END IF;
        END;
        $$ LANGUAGE plpgsql
        """,
        """
        CREATE INDEX IF NOT EXISTS idx_global_suppression_grants_owner_designation
            ON global_suppression_grants(granted_by_designation_id)
        """,
        # ── Durable suspension on ordinary eligibility changes ──────────
        """
        CREATE OR REPLACE FUNCTION governance_suspend_operator_privileges(
            p_operator_id TEXT,
            p_reason TEXT
        ) RETURNS void AS $$
        DECLARE
            rec RECORD;
            v_now TEXT;
        BEGIN
            v_now := to_char(
                clock_timestamp() AT TIME ZONE 'UTC',
                'YYYY-MM-DD"T"HH24:MI:SS.US'
            ) || '+00:00';
            FOR rec IN
                SELECT id, operator_id, operator_identity
                  FROM system_owner_designations
                 WHERE operator_id = p_operator_id
                   AND removed_at IS NULL
                   AND suspended_at IS NULL
                 FOR UPDATE
            LOOP
                UPDATE system_owner_designations
                   SET suspended_at = v_now,
                       suspension_reason = p_reason
                 WHERE id = rec.id;
                INSERT INTO governance_audit_log (
                    id, organization_id, actor_organization_id, action,
                    actor_operator_id, actor_identity, target_type, target_id,
                    target_operator_id, target_identity, reason,
                    previous_state, new_state, evidence, created_at
                ) VALUES (
                    gen_random_uuid()::text, NULL, NULL,
                    'system_owner.suspended',
                    NULL, 'system:eligibility_change',
                    'operator', rec.operator_id, rec.operator_id,
                    rec.operator_identity, p_reason,
                    jsonb_build_object(
                        'active', true,
                        'designation_id', rec.id,
                        'suspended', false
                    ),
                    jsonb_build_object(
                        'active', true,
                        'designation_id', rec.id,
                        'suspended', true,
                        'suspended_at', v_now,
                        'suspension_reason', p_reason
                    ),
                    jsonb_build_object(
                        'designation_id', rec.id,
                        'cause', 'ordinary_eligibility_change'
                    ),
                    v_now
                );
            END LOOP;
            FOR rec IN
                SELECT id, delegate_operator_id, delegate_identity,
                       granted_by_operator_id, granted_by_designation_id
                  FROM global_suppression_grants
                 WHERE delegate_operator_id = p_operator_id
                   AND revoked_at IS NULL
                   AND suspended_at IS NULL
                 FOR UPDATE
            LOOP
                UPDATE global_suppression_grants
                   SET suspended_at = v_now,
                       suspension_reason = p_reason
                 WHERE id = rec.id;
                INSERT INTO governance_audit_log (
                    id, organization_id, actor_organization_id, action,
                    actor_operator_id, actor_identity, target_type, target_id,
                    target_operator_id, target_identity, reason,
                    previous_state, new_state, evidence, created_at
                ) VALUES (
                    gen_random_uuid()::text, NULL, NULL,
                    'global_suppression_grant.suspended',
                    NULL, 'system:eligibility_change',
                    'operator', rec.delegate_operator_id, rec.delegate_operator_id,
                    rec.delegate_identity, p_reason,
                    jsonb_build_object(
                        'active', true,
                        'grant_id', rec.id,
                        'suspended', false
                    ),
                    jsonb_build_object(
                        'active', true,
                        'grant_id', rec.id,
                        'suspended', true,
                        'suspended_at', v_now,
                        'suspension_reason', p_reason
                    ),
                    jsonb_build_object(
                        'grant_id', rec.id,
                        'granted_by_operator_id', rec.granted_by_operator_id,
                        'granted_by_designation_id', rec.granted_by_designation_id,
                        'cause', 'ordinary_eligibility_change'
                    ),
                    v_now
                );
            END LOOP;
        END;
        $$ LANGUAGE plpgsql
        """,
        """
        CREATE OR REPLACE FUNCTION governance_operator_fields_eligible(
            p_is_active INTEGER,
            p_deleted_at TEXT,
            p_organization_id TEXT,
            p_training_required INTEGER,
            p_training_qualified_at TEXT,
            p_training_requalification_required INTEGER
        ) RETURNS BOOLEAN AS $$
        DECLARE
            v_approved INTEGER;
            v_is_demo INTEGER;
        BEGIN
            IF p_is_active IS NULL OR p_is_active = 0 THEN
                RETURN FALSE;
            END IF;
            IF p_deleted_at IS NOT NULL AND length(btrim(p_deleted_at)) > 0 THEN
                RETURN FALSE;
            END IF;
            IF p_organization_id IS NULL OR length(btrim(p_organization_id)) = 0 THEN
                RETURN FALSE;
            END IF;
            IF p_organization_id = 'org-demo-sandbox'
               OR p_organization_id LIKE 'training-sandbox-%' THEN
                RETURN FALSE;
            END IF;
            SELECT is_approved, COALESCE(is_demo, 0)
              INTO v_approved, v_is_demo
              FROM organizations
             WHERE id = p_organization_id;
            IF v_approved IS NULL OR COALESCE(v_approved, 0) = 0 THEN
                RETURN FALSE;
            END IF;
            IF COALESCE(v_is_demo, 0) <> 0 THEN
                RETURN FALSE;
            END IF;
            IF COALESCE(p_training_required, 0) <> 0 THEN
                IF p_training_qualified_at IS NULL
                   OR length(btrim(p_training_qualified_at)) = 0
                   OR COALESCE(p_training_requalification_required, 0) <> 0 THEN
                    RETURN FALSE;
                END IF;
            END IF;
            RETURN TRUE;
        END;
        $$ LANGUAGE plpgsql STABLE
        """,
        """
        CREATE OR REPLACE FUNCTION governance_operators_suspend_trigger()
        RETURNS trigger AS $$
        DECLARE
            v_old_eligible BOOLEAN;
            v_new_eligible BOOLEAN;
        BEGIN
            v_old_eligible := governance_operator_fields_eligible(
                OLD.is_active, OLD.deleted_at, OLD.organization_id,
                OLD.training_required, OLD.training_qualified_at,
                OLD.training_requalification_required
            );
            v_new_eligible := governance_operator_fields_eligible(
                NEW.is_active, NEW.deleted_at, NEW.organization_id,
                NEW.training_required, NEW.training_qualified_at,
                NEW.training_requalification_required
            );
            IF NOT v_old_eligible OR NOT v_new_eligible THEN
                PERFORM governance_suspend_operator_privileges(
                    NEW.id, 'operator_ineligible_on_eligibility_change'
                );
            END IF;
            RETURN NEW;
        END;
        $$ LANGUAGE plpgsql
        """,
        """
        DROP TRIGGER IF EXISTS trg_governance_operators_suspend
            ON operators
        """,
        """
        CREATE TRIGGER trg_governance_operators_suspend
            AFTER UPDATE OF is_active, deleted_at, organization_id,
                training_required, training_qualified_at,
                training_requalification_required
            ON operators
            FOR EACH ROW EXECUTE FUNCTION governance_operators_suspend_trigger()
        """,
        """
        CREATE OR REPLACE FUNCTION governance_organizations_suspend_trigger()
        RETURNS trigger AS $$
        DECLARE
            rec RECORD;
            v_old_eligible BOOLEAN;
            v_new_eligible BOOLEAN;
        BEGIN
            v_old_eligible := (
                OLD.id IS NOT NULL
                AND OLD.id <> 'org-demo-sandbox'
                AND OLD.id NOT LIKE 'training-sandbox-%'
                AND COALESCE(OLD.is_approved, 0) <> 0
                AND COALESCE(OLD.is_demo, 0) = 0
            );
            v_new_eligible := (
                NEW.id IS NOT NULL
                AND NEW.id <> 'org-demo-sandbox'
                AND NEW.id NOT LIKE 'training-sandbox-%'
                AND COALESCE(NEW.is_approved, 0) <> 0
                AND COALESCE(NEW.is_demo, 0) = 0
            );
            IF NOT v_old_eligible OR NOT v_new_eligible THEN
                FOR rec IN
                    SELECT id FROM operators WHERE organization_id = NEW.id
                LOOP
                    PERFORM governance_suspend_operator_privileges(
                        rec.id, 'organization_ineligible_on_eligibility_change'
                    );
                END LOOP;
            END IF;
            RETURN NEW;
        END;
        $$ LANGUAGE plpgsql
        """,
        """
        DROP TRIGGER IF EXISTS trg_governance_organizations_suspend
            ON organizations
        """,
        """
        CREATE TRIGGER trg_governance_organizations_suspend
            AFTER UPDATE OF is_approved, is_demo ON organizations
            FOR EACH ROW EXECUTE FUNCTION governance_organizations_suspend_trigger()
        """,
    ]
