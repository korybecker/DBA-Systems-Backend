"""
backend/db/migrations/091_academy_requirement_types.py

Phase 1 DBA Academy stabilization schema changes:
- Explicit lesson requirement types (qualification / continuing_education /
  optional), migrating the legacy binary is_required flag (required ->
  qualification, not required -> optional) and dropping the legacy column so
  there is a single source of truth.
- Explicit program readiness (`is_ready_for_qualification`) — existing and
  seeded programs default to NOT ready so unfinished curricula can never
  prematurely qualify an employee.
- Continuing-education deadline configuration on lessons (default deadline
  mode/date/days + whether future enrollees receive the lesson).
- Per-employee lesson assignments (`academy_lesson_assignments`) carrying the
  effective deadline for each individual employee, which administrators can
  adjust without touching other employees.
- Rename operators.training_retraining_required ->
  operators.training_requalification_required (qualification renewal).

Existing enrollments, progress, quiz/assessment history, qualification records
and operator access scopes are preserved untouched.
"""

from __future__ import annotations

MIGRATION_VERSION = 91
MIGRATION_NAME = "academy_requirement_types_and_compliance"


def get_migration_sql() -> list[str]:
    return [
        # ── Program qualification readiness (defaults to NOT ready) ──────
        "ALTER TABLE academy_programs ADD COLUMN IF NOT EXISTS is_ready_for_qualification INTEGER NOT NULL DEFAULT 0",
        """
        DO $$
        BEGIN
            IF NOT EXISTS (
                SELECT 1 FROM pg_constraint
                WHERE conname = 'academy_programs_ready_check'
            ) THEN
                ALTER TABLE academy_programs
                    ADD CONSTRAINT academy_programs_ready_check
                    CHECK (is_ready_for_qualification IN (0, 1));
            END IF;
        END $$;
        """,
        # ── Lesson requirement types ─────────────────────────────────────
        "ALTER TABLE academy_lessons ADD COLUMN IF NOT EXISTS requirement_type TEXT",
        """
        UPDATE academy_lessons
        SET requirement_type = CASE
            WHEN is_required = 1 THEN 'qualification'
            ELSE 'optional'
        END
        WHERE requirement_type IS NULL
        """,
        "ALTER TABLE academy_lessons ALTER COLUMN requirement_type SET DEFAULT 'optional'",
        "ALTER TABLE academy_lessons ALTER COLUMN requirement_type SET NOT NULL",
        """
        DO $$
        BEGIN
            IF NOT EXISTS (
                SELECT 1 FROM pg_constraint
                WHERE conname = 'academy_lessons_requirement_type_check'
            ) THEN
                ALTER TABLE academy_lessons
                    ADD CONSTRAINT academy_lessons_requirement_type_check
                    CHECK (requirement_type IN ('qualification', 'continuing_education', 'optional'));
            END IF;
        END $$;
        """,
        "ALTER TABLE academy_lessons DROP COLUMN IF EXISTS is_required",
        # ── Continuing-education deadline configuration ─────────────────
        "ALTER TABLE academy_lessons ADD COLUMN IF NOT EXISTS deadline_mode TEXT NOT NULL DEFAULT 'none'",
        "ALTER TABLE academy_lessons ADD COLUMN IF NOT EXISTS deadline_date TEXT",
        "ALTER TABLE academy_lessons ADD COLUMN IF NOT EXISTS deadline_days INTEGER",
        "ALTER TABLE academy_lessons ADD COLUMN IF NOT EXISTS assign_to_future_enrollees INTEGER NOT NULL DEFAULT 0",
        """
        DO $$
        BEGIN
            IF NOT EXISTS (
                SELECT 1 FROM pg_constraint
                WHERE conname = 'academy_lessons_deadline_mode_check'
            ) THEN
                ALTER TABLE academy_lessons
                    ADD CONSTRAINT academy_lessons_deadline_mode_check
                    CHECK (deadline_mode IN ('none', 'fixed', 'relative'));
            END IF;
        END $$;
        """,
        """
        DO $$
        BEGIN
            IF NOT EXISTS (
                SELECT 1 FROM pg_constraint
                WHERE conname = 'academy_lessons_deadline_days_check'
            ) THEN
                ALTER TABLE academy_lessons
                    ADD CONSTRAINT academy_lessons_deadline_days_check
                    CHECK (deadline_days IS NULL OR deadline_days >= 1);
            END IF;
        END $$;
        """,
        """
        DO $$
        BEGIN
            IF NOT EXISTS (
                SELECT 1 FROM pg_constraint
                WHERE conname = 'academy_lessons_future_enrollees_check'
            ) THEN
                ALTER TABLE academy_lessons
                    ADD CONSTRAINT academy_lessons_future_enrollees_check
                    CHECK (assign_to_future_enrollees IN (0, 1));
            END IF;
        END $$;
        """,
        # ── Per-employee continuing education assignments ───────────────
        """
        CREATE TABLE IF NOT EXISTS academy_lesson_assignments (
            id TEXT PRIMARY KEY,
            organization_id TEXT NOT NULL REFERENCES organizations(id) ON DELETE CASCADE,
            operator_id TEXT NOT NULL REFERENCES operators(id) ON DELETE CASCADE,
            program_id TEXT NOT NULL REFERENCES academy_programs(id) ON DELETE CASCADE,
            lesson_id TEXT NOT NULL REFERENCES academy_lessons(id) ON DELETE CASCADE,
            requirement_type TEXT NOT NULL DEFAULT 'continuing_education'
                CHECK (requirement_type IN ('continuing_education')),
            deadline_mode TEXT NOT NULL DEFAULT 'none'
                CHECK (deadline_mode IN ('none', 'fixed', 'relative')),
            deadline_at TEXT,
            assigned_at TEXT NOT NULL,
            assigned_by_operator_id TEXT,
            source TEXT NOT NULL DEFAULT 'manual',
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL,
            deleted_at TEXT
        )
        """,
        """
        CREATE UNIQUE INDEX IF NOT EXISTS idx_academy_lesson_assignments_active_unique
            ON academy_lesson_assignments (operator_id, lesson_id)
            WHERE deleted_at IS NULL
        """,
        """
        CREATE INDEX IF NOT EXISTS idx_academy_lesson_assignments_operator
            ON academy_lesson_assignments (operator_id)
        """,
        """
        CREATE INDEX IF NOT EXISTS idx_academy_lesson_assignments_lesson
            ON academy_lesson_assignments (lesson_id)
        """,
        """
        CREATE INDEX IF NOT EXISTS idx_academy_lesson_assignments_org
            ON academy_lesson_assignments (organization_id)
        """,
        # ── Operator column rename (preserve existing values) ───────────
        """
        DO $$
        BEGIN
            IF EXISTS (
                SELECT 1 FROM information_schema.columns
                WHERE table_schema = current_schema()
                  AND table_name = 'operators'
                  AND column_name = 'training_retraining_required'
            ) AND NOT EXISTS (
                SELECT 1 FROM information_schema.columns
                WHERE table_schema = current_schema()
                  AND table_name = 'operators'
                  AND column_name = 'training_requalification_required'
            ) THEN
                ALTER TABLE operators
                    RENAME COLUMN training_retraining_required TO training_requalification_required;
            END IF;
        END $$;
        """,
        # Ensure the renamed column exists on databases where neither form
        # was present (defensive, idempotent).
        "ALTER TABLE operators ADD COLUMN IF NOT EXISTS training_requalification_required INTEGER NOT NULL DEFAULT 0",
        # ── Qualification history: allow explicit requalification events ─
        """
        DO $$
        BEGIN
            IF EXISTS (
                SELECT 1 FROM pg_constraint
                WHERE conname = 'academy_qualifications_qualification_type_check'
            ) THEN
                ALTER TABLE academy_qualifications
                    DROP CONSTRAINT academy_qualifications_qualification_type_check;
            END IF;
            ALTER TABLE academy_qualifications
                ADD CONSTRAINT academy_qualifications_qualification_type_check
                CHECK (qualification_type IN ('program', 'overall', 'requalification_required'));
        END $$;
        """,
    ]
