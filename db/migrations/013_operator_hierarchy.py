"""
backend/db/migrations/013_operator_hierarchy.py

Migration 013: operator hierarchy foundation + role vocabulary normalization.

1. manager_id — self-referencing FK preparing the manager -> employee
   hierarchy. Deletion behavior is the FK default (NO ACTION): a hard delete
   of a manager row is BLOCKED while employees still reference it. Operators
   are soft-deleted (deleted_at) everywhere in the app, so this FK is a
   backstop for manual/permanent deletion paths, not the normal lifecycle.
2. role vocabulary — migration 003 introduced 'ADMIN'/'COLD_CALLER'
   unconstrained. The hierarchy model standardizes on lowercase
   'admin' / 'manager' / 'employee' (cold callers are employees). Values are
   normalized in place BEFORE the CHECK constraint is added, because Postgres
   validates existing rows on ADD CONSTRAINT. The column default flips to
   'employee' so newly created operators get the least-privileged role unless
   one is explicitly assigned (seed.py assigns 'admin' explicitly).

Every statement is safely re-runnable per the migration contract: ADD COLUMN
IF NOT EXISTS, the UPPER()/NOT-IN normalizations are idempotent, SET DEFAULT
is idempotent, and the CHECK constraint is guarded by a pg_constraint lookup
(Postgres has no ADD CONSTRAINT IF NOT EXISTS).
"""

MIGRATION_VERSION = 13
MIGRATION_NAME = "013_operator_hierarchy"


def get_migration_sql() -> list[str]:
    return [
        # ── Hierarchy: manager -> employees ──────────────────────────────────
        # NO ACTION (the default) blocks deleting a manager while employees
        # are attached — the safe behavior requested for hierarchy rollout.
        "ALTER TABLE operators ADD COLUMN IF NOT EXISTS manager_id TEXT REFERENCES operators(id)",
        "CREATE INDEX IF NOT EXISTS idx_operators_manager_id ON operators(manager_id)",

        # ── Role vocabulary normalization (order matters) ────────────────────
        "UPDATE operators SET role = 'admin' WHERE UPPER(role) = 'ADMIN'",
        "UPDATE operators SET role = 'manager' WHERE UPPER(role) = 'MANAGER'",
        # Catch-all: 'COLD_CALLER' and any other legacy/stray value becomes
        # the least-privileged role. Runs last so it never clobbers the two
        # explicit mappings above (they already produced 'admin'/'manager').
        "UPDATE operators SET role = 'employee' WHERE role NOT IN ('admin', 'manager', 'employee')",
        "ALTER TABLE operators ALTER COLUMN role SET DEFAULT 'employee'",

        # ── Enum enforcement (mirrors core.deps ROLE_* constants) ────────────
        """
        DO $$
        BEGIN
            IF NOT EXISTS (
                SELECT 1 FROM pg_constraint WHERE conname = 'operators_role_check'
            ) THEN
                ALTER TABLE operators
                    ADD CONSTRAINT operators_role_check
                    CHECK (role IN ('admin', 'manager', 'employee'));
            END IF;
        END $$
        """,
    ]
