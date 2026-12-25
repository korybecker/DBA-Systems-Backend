"""
backend/db/migrations/090_dba_academy.py

DBA Academy schema: programs -> units -> lessons, enrollments, progress,
quiz attempts, exercise/assessment results, qualification history, and the
per-employee isolated training sandbox metadata.

Training onboarding columns on `operators` default to 0 so existing accounts
keep their current production access; only newly created non-admin employee
accounts are enrolled in mandatory training by the admin service.
"""

from __future__ import annotations

MIGRATION_VERSION = 90
MIGRATION_NAME = "dba_academy"


def get_migration_sql() -> list[str]:
    return [
        # ── Onboarding / qualification state on operators ────────────────
        "ALTER TABLE operators ADD COLUMN IF NOT EXISTS training_required INTEGER NOT NULL DEFAULT 0",
        "ALTER TABLE operators ADD COLUMN IF NOT EXISTS training_qualified_at TEXT",
        "ALTER TABLE operators ADD COLUMN IF NOT EXISTS training_retraining_required INTEGER NOT NULL DEFAULT 0",
        # ── Curriculum hierarchy ─────────────────────────────────────────
        """
        CREATE TABLE IF NOT EXISTS academy_programs (
            id TEXT PRIMARY KEY,
            organization_id TEXT NOT NULL REFERENCES organizations(id) ON DELETE CASCADE,
            title TEXT NOT NULL,
            description TEXT NOT NULL DEFAULT '',
            display_order INTEGER NOT NULL DEFAULT 0,
            is_published INTEGER NOT NULL DEFAULT 0 CHECK (is_published IN (0, 1)),
            is_archived INTEGER NOT NULL DEFAULT 0 CHECK (is_archived IN (0, 1)),
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL,
            deleted_at TEXT
        )
        """,
        """
        CREATE INDEX IF NOT EXISTS idx_academy_programs_org
            ON academy_programs (organization_id)
        """,
        """
        CREATE TABLE IF NOT EXISTS academy_units (
            id TEXT PRIMARY KEY,
            organization_id TEXT NOT NULL REFERENCES organizations(id) ON DELETE CASCADE,
            program_id TEXT NOT NULL REFERENCES academy_programs(id) ON DELETE CASCADE,
            title TEXT NOT NULL,
            description TEXT NOT NULL DEFAULT '',
            display_order INTEGER NOT NULL DEFAULT 0,
            completion_requirement TEXT NOT NULL DEFAULT 'all_lessons',
            is_published INTEGER NOT NULL DEFAULT 0 CHECK (is_published IN (0, 1)),
            is_archived INTEGER NOT NULL DEFAULT 0 CHECK (is_archived IN (0, 1)),
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL,
            deleted_at TEXT
        )
        """,
        """
        CREATE INDEX IF NOT EXISTS idx_academy_units_program
            ON academy_units (program_id)
        """,
        """
        CREATE TABLE IF NOT EXISTS academy_lessons (
            id TEXT PRIMARY KEY,
            organization_id TEXT NOT NULL REFERENCES organizations(id) ON DELETE CASCADE,
            program_id TEXT NOT NULL REFERENCES academy_programs(id) ON DELETE CASCADE,
            unit_id TEXT NOT NULL REFERENCES academy_units(id) ON DELETE CASCADE,
            title TEXT NOT NULL,
            description TEXT NOT NULL DEFAULT '',
            display_order INTEGER NOT NULL DEFAULT 0,
            lesson_type TEXT NOT NULL DEFAULT 'text'
                CHECK (lesson_type IN ('text', 'video', 'reading', 'quiz', 'exercise', 'assessment')),
            content TEXT NOT NULL DEFAULT '',
            completion_requirement TEXT NOT NULL DEFAULT 'acknowledge'
                CHECK (completion_requirement IN (
                    'acknowledge', 'view', 'pass_quiz', 'complete_exercise', 'pass_assessment'
                )),
            passing_score INTEGER CHECK (passing_score IS NULL OR (passing_score BETWEEN 0 AND 100)),
            prerequisite_lesson_id TEXT REFERENCES academy_lessons(id) ON DELETE SET NULL,
            is_required INTEGER NOT NULL DEFAULT 1 CHECK (is_required IN (0, 1)),
            is_published INTEGER NOT NULL DEFAULT 0 CHECK (is_published IN (0, 1)),
            is_archived INTEGER NOT NULL DEFAULT 0 CHECK (is_archived IN (0, 1)),
            estimated_minutes INTEGER,
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL,
            deleted_at TEXT
        )
        """,
        """
        CREATE INDEX IF NOT EXISTS idx_academy_lessons_unit
            ON academy_lessons (unit_id)
        """,
        """
        CREATE INDEX IF NOT EXISTS idx_academy_lessons_program
            ON academy_lessons (program_id)
        """,
        # ── Quiz questions/options (normalized; correctness stays server-side)
        """
        CREATE TABLE IF NOT EXISTS academy_quiz_questions (
            id TEXT PRIMARY KEY,
            lesson_id TEXT NOT NULL REFERENCES academy_lessons(id) ON DELETE CASCADE,
            question_type TEXT NOT NULL
                CHECK (question_type IN ('multiple_choice', 'multiple_selection', 'true_false')),
            prompt TEXT NOT NULL,
            explanation TEXT NOT NULL DEFAULT '',
            display_order INTEGER NOT NULL DEFAULT 0,
            points INTEGER NOT NULL DEFAULT 1 CHECK (points > 0),
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL
        )
        """,
        """
        CREATE INDEX IF NOT EXISTS idx_academy_quiz_questions_lesson
            ON academy_quiz_questions (lesson_id)
        """,
        """
        CREATE TABLE IF NOT EXISTS academy_quiz_options (
            id TEXT PRIMARY KEY,
            question_id TEXT NOT NULL REFERENCES academy_quiz_questions(id) ON DELETE CASCADE,
            label TEXT NOT NULL,
            is_correct INTEGER NOT NULL DEFAULT 0 CHECK (is_correct IN (0, 1)),
            display_order INTEGER NOT NULL DEFAULT 0,
            created_at TEXT NOT NULL
        )
        """,
        """
        CREATE INDEX IF NOT EXISTS idx_academy_quiz_options_question
            ON academy_quiz_options (question_id)
        """,
        # ── Enrollment (program assignment) ──────────────────────────────
        """
        CREATE TABLE IF NOT EXISTS academy_enrollments (
            id TEXT PRIMARY KEY,
            organization_id TEXT NOT NULL REFERENCES organizations(id) ON DELETE CASCADE,
            operator_id TEXT NOT NULL REFERENCES operators(id) ON DELETE CASCADE,
            program_id TEXT NOT NULL REFERENCES academy_programs(id) ON DELETE CASCADE,
            is_required INTEGER NOT NULL DEFAULT 1 CHECK (is_required IN (0, 1)),
            cycle INTEGER NOT NULL DEFAULT 1 CHECK (cycle >= 1),
            assigned_at TEXT NOT NULL,
            assigned_by_operator_id TEXT,
            completed_at TEXT,
            deleted_at TEXT
        )
        """,
        """
        CREATE UNIQUE INDEX IF NOT EXISTS idx_academy_enrollments_active_unique
            ON academy_enrollments (operator_id, program_id)
            WHERE deleted_at IS NULL
        """,
        """
        CREATE INDEX IF NOT EXISTS idx_academy_enrollments_operator
            ON academy_enrollments (operator_id)
        """,
        # ── Lesson progress + immutable completion history cycles ────────
        """
        CREATE TABLE IF NOT EXISTS academy_lesson_progress (
            id TEXT PRIMARY KEY,
            organization_id TEXT NOT NULL,
            operator_id TEXT NOT NULL REFERENCES operators(id) ON DELETE CASCADE,
            program_id TEXT NOT NULL,
            unit_id TEXT NOT NULL,
            lesson_id TEXT NOT NULL REFERENCES academy_lessons(id) ON DELETE CASCADE,
            enrollment_id TEXT REFERENCES academy_enrollments(id) ON DELETE SET NULL,
            cycle INTEGER NOT NULL DEFAULT 1,
            status TEXT NOT NULL DEFAULT 'in_progress'
                CHECK (status IN ('in_progress', 'completed')),
            completion_method TEXT,
            score_percent INTEGER,
            started_at TEXT,
            completed_at TEXT,
            updated_at TEXT NOT NULL
        )
        """,
        """
        CREATE UNIQUE INDEX IF NOT EXISTS idx_academy_lesson_progress_unique
            ON academy_lesson_progress (operator_id, lesson_id, cycle)
        """,
        """
        CREATE INDEX IF NOT EXISTS idx_academy_lesson_progress_operator
            ON academy_lesson_progress (operator_id)
        """,
        """
        CREATE TABLE IF NOT EXISTS academy_quiz_attempts (
            id TEXT PRIMARY KEY,
            organization_id TEXT NOT NULL,
            operator_id TEXT NOT NULL REFERENCES operators(id) ON DELETE CASCADE,
            lesson_id TEXT NOT NULL REFERENCES academy_lessons(id) ON DELETE CASCADE,
            cycle INTEGER NOT NULL DEFAULT 1,
            attempt_number INTEGER NOT NULL,
            score_percent INTEGER NOT NULL,
            passed INTEGER NOT NULL CHECK (passed IN (0, 1)),
            answers TEXT NOT NULL DEFAULT '[]',
            feedback TEXT NOT NULL DEFAULT '[]',
            started_at TEXT,
            completed_at TEXT NOT NULL
        )
        """,
        """
        CREATE INDEX IF NOT EXISTS idx_academy_quiz_attempts_operator
            ON academy_quiz_attempts (operator_id, lesson_id)
        """,
        """
        CREATE TABLE IF NOT EXISTS academy_program_completions (
            id TEXT PRIMARY KEY,
            organization_id TEXT NOT NULL,
            operator_id TEXT NOT NULL REFERENCES operators(id) ON DELETE CASCADE,
            program_id TEXT NOT NULL REFERENCES academy_programs(id) ON DELETE CASCADE,
            enrollment_id TEXT,
            cycle INTEGER NOT NULL DEFAULT 1,
            completed_at TEXT NOT NULL
        )
        """,
        """
        CREATE INDEX IF NOT EXISTS idx_academy_program_completions_operator
            ON academy_program_completions (operator_id)
        """,
        """
        CREATE TABLE IF NOT EXISTS academy_qualifications (
            id TEXT PRIMARY KEY,
            organization_id TEXT NOT NULL,
            operator_id TEXT NOT NULL REFERENCES operators(id) ON DELETE CASCADE,
            qualified_at TEXT NOT NULL,
            qualification_type TEXT NOT NULL DEFAULT 'overall'
                CHECK (qualification_type IN ('program', 'overall')),
            program_id TEXT,
            cycle INTEGER NOT NULL DEFAULT 1,
            note TEXT
        )
        """,
        """
        CREATE INDEX IF NOT EXISTS idx_academy_qualifications_operator
            ON academy_qualifications (operator_id, qualified_at)
        """,
        # ── Practical exercise + assessment state ────────────────────────
        """
        CREATE TABLE IF NOT EXISTS academy_exercise_progress (
            id TEXT PRIMARY KEY,
            organization_id TEXT NOT NULL,
            operator_id TEXT NOT NULL REFERENCES operators(id) ON DELETE CASCADE,
            lesson_id TEXT NOT NULL REFERENCES academy_lessons(id) ON DELETE CASCADE,
            cycle INTEGER NOT NULL DEFAULT 1,
            current_step_index INTEGER NOT NULL DEFAULT 0,
            completed INTEGER NOT NULL DEFAULT 0 CHECK (completed IN (0, 1)),
            started_at TEXT,
            updated_at TEXT NOT NULL,
            completed_at TEXT
        )
        """,
        """
        CREATE UNIQUE INDEX IF NOT EXISTS idx_academy_exercise_progress_unique
            ON academy_exercise_progress (operator_id, lesson_id, cycle)
        """,
        """
        CREATE TABLE IF NOT EXISTS academy_assessment_attempts (
            id TEXT PRIMARY KEY,
            organization_id TEXT NOT NULL,
            operator_id TEXT NOT NULL REFERENCES operators(id) ON DELETE CASCADE,
            lesson_id TEXT NOT NULL REFERENCES academy_lessons(id) ON DELETE CASCADE,
            cycle INTEGER NOT NULL DEFAULT 1,
            passed INTEGER NOT NULL CHECK (passed IN (0, 1)),
            outcomes TEXT NOT NULL DEFAULT '[]',
            actions_snapshot TEXT NOT NULL DEFAULT '[]',
            attempted_at TEXT NOT NULL,
            completed_at TEXT NOT NULL
        )
        """,
        """
        CREATE INDEX IF NOT EXISTS idx_academy_assessment_attempts_operator
            ON academy_assessment_attempts (operator_id, lesson_id)
        """,
        # ── Isolated training sandbox metadata + semantic action log ─────
        """
        CREATE TABLE IF NOT EXISTS academy_training_environments (
            operator_id TEXT PRIMARY KEY REFERENCES operators(id) ON DELETE CASCADE,
            organization_id TEXT NOT NULL REFERENCES organizations(id) ON DELETE CASCADE,
            sandbox_organization_id TEXT NOT NULL UNIQUE,
            state TEXT NOT NULL DEFAULT '{}',
            initialized_at TEXT NOT NULL,
            reset_at TEXT,
            created_at TEXT NOT NULL
        )
        """,
        """
        CREATE TABLE IF NOT EXISTS academy_action_log (
            id TEXT PRIMARY KEY,
            organization_id TEXT NOT NULL,
            operator_id TEXT NOT NULL REFERENCES operators(id) ON DELETE CASCADE,
            sandbox_organization_id TEXT NOT NULL,
            lesson_id TEXT,
            cycle INTEGER NOT NULL DEFAULT 1,
            action_key TEXT NOT NULL,
            payload TEXT NOT NULL DEFAULT '{}',
            result TEXT NOT NULL DEFAULT '{}',
            created_at TEXT NOT NULL
        )
        """,
        """
        CREATE INDEX IF NOT EXISTS idx_academy_action_log_operator
            ON academy_action_log (operator_id, created_at)
        """,
    ]
