"""
backend/db/migrations/029_remove_no_answer_text_list.py

Migration 029: Remove the legacy "No Answer (Text)" prospect list.

The two-hop no-answer routing is retired: the No Answer list is now texted
directly (the batch-text flow on the Prospects page), so the second-hop
'No Answer (Text)' list no longer exists as a destination. Members still
pointing at the retired list are merged back into the primary No Answer
list, and the retired list row itself is removed.

Removing the row here (not just from the seeds) also unblocks
lists/service.py SYSTEM_LIST_IDS shrinking to the live system lists.
"""

MIGRATION_VERSION = 29
MIGRATION_NAME = "029_remove_no_answer_text_list"


def get_migration_sql() -> list[str]:
    return [
        # Merge any stragglers back onto the primary no-answer list (they
        # were headed for a text that now happens on the No Answer list).
        """
        UPDATE leads
        SET list_id = 'prospect-no-answer-list'
        WHERE list_id = 'prospect-no-answer-text-list'
          AND deleted_at IS NULL
        """,
        # Drop the retired list row itself (slug form canonical).
        """
        DELETE FROM campaign_lists
        WHERE id = 'prospect-no-answer-text-list'
        """,
    ]
