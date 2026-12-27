"""
backend/db/system_lists.py

Canonical registry of seeded system campaign lists (audit PR 4 §2).

Previously the system list IDs lived in two places: the inline bootstrap list
in db/connection.py (11 entries, PROSPECT + AGENT) and a hard-coded PROSPECT-
only subset in db/seed.py (5 entries) that structurally could not seed the
agent-* lists. Both now iterate this one tuple, so the bootstrap and the
startup seed can never diverge.

Each entry is (id, name, list_type). IDs are stable well-known slugs
(migration 028 canonicalized the retired UUID forms — never reintroduce them).
"""

from __future__ import annotations

PROSPECT_NO_ANSWER_LIST_ID = "prospect-no-answer-list"
PROSPECT_CALLBACKS_LIST_ID = "prospect-callbacks-list"
PROSPECT_CALLBACKS_UNKNOWN_LIST_ID = "prospect-callbacks-unknown-list"
PROSPECT_NURTURE_LIST_ID = "prospect-nurture-list"
PROSPECT_CALL_AGAIN_LIST_ID = "prospect-call-again-list"
PROSPECT_TEXTED_BACK_LIST_ID = "prospect-texted-back-list"
FACEBOOK_LIST_ID = "prospect-facebook-list"
FACEBOOK_NO_ANSWER_LIST_ID = "prospect-facebook-no-answer-list"

# Buyer dialer queues (migration 073). Buyers are first-class dialer entities;
# this family replaces the old PROSPECT + is_buyer_list arrangement.
BUYER_ACTIVE_DEALS_LIST_ID = "buyer-active-deals-list"
BUYER_NURTURE_LIST_ID = "buyer-nurture-list"
BUYER_NO_ANSWER_LIST_ID = "buyer-no-answer-list"
BUYER_CALL_AGAIN_LIST_ID = "buyer-call-again-list"
BUYER_TEXTED_BACK_LIST_ID = "buyer-texted-back-list"
BUYER_CALLBACKS_LIST_ID = "buyer-callbacks-list"

# (id, name, list_type)
SYSTEM_LIST_IDS: tuple[tuple[str, str, str], ...] = (
    ("prospect-no-answer-list", "System: No Answer", "PROSPECT"),
    ("prospect-callbacks-list", "System: Callbacks", "PROSPECT"),
    # Queue for missed inbound calls from numbers with no CRM match. Kept
    # separate from System: Callbacks so unknown callers never mix with known
    # prospects/leads; dialable AND batch-textable.
    ("prospect-callbacks-unknown-list", "Callbacks Unknown", "PROSPECT"),
    # Prospect workflow queues that mirror the agent names. Members are moved
    # list-only (leads have no connection_status); buyer_intent on the lead
    # preserves buyer qualification/analytics across every move.
    ("prospect-nurture-list", "Prospect: Nurture", "PROSPECT"),
    ("prospect-call-again-list", "Prospect: Call Again", "PROSPECT"),
    ("prospect-texted-back-list", "Prospect: Texted Back", "PROSPECT"),
    ("agent-no-answer-list", "Agent: No Answer", "AGENT"),
    # Engaged cohort: an agent who replies by text while sitting on the
    # No-Answer queue is moved here (SmsService.handle_inbound_sms), leaving
    # the dial loop regardless of how many attempts remain. The caller works
    # this list deliberately (likely Nurture-bound) instead of the general pool.
    ("agent-texted-back-list", "Agent: Texted Back", "AGENT"),
    ("agent-callbacks-list", "Agent: Callbacks", "AGENT"),
    # Cold-caller re-dial queue: agents the caller must call again, kept
    # distinct from Agent: Callbacks (missed inbound calls) and Agent: Nurture
    # (long-term parking).
    ("agent-call-again-list", "Agent: Call Again", "AGENT"),
    ("agent-nurture-list", "Agent: Nurture", "AGENT"),
    # Legacy list id preserved; the user-facing label reflects that this
    # list mirrors the Active relationship status (Phase 1).
    ("agent-active-deals-list", "Agent: Active Relationships", "AGENT"),
    # Source-based agent pipelines: agents created with these sources are
    # auto-assigned here (see agents/service.py SOURCE_TO_SYSTEM_LIST), so they
    # are power-dialable from the Agents page. 'Website' holds every agent that
    # self-registered through the public main-website form.
    ("agent-facebook-list", "Facebook", "AGENT"),
    ("agent-referral-list", "Referral", "AGENT"),
    ("agent-website-list", "Website", "AGENT"),
    # Prospect Facebook inbound-lead queues (A-series): the speed-to-lead
    # default drop point and the dialable no-answer redial list.
    ("prospect-facebook-list", "Facebook Inbound Leads", "PROSPECT"),
    ("prospect-facebook-no-answer-list", "Facebook: No Answer", "PROSPECT"),
    # Buyer dialer queues (migration 073). Buyers are first-class dialer
    # entities: the old PROSPECT + is_buyer_list arrangement is converted to
    # these lists so buyers never share a queue with sellers.
    ("buyer-active-deals-list", "Buyer: Active Relationships", "BUYER"),
    ("buyer-nurture-list", "Buyer: Nurture", "BUYER"),
    ("buyer-no-answer-list", "Buyer: No Answer", "BUYER"),
    ("buyer-call-again-list", "Buyer: Call Again", "BUYER"),
    ("buyer-texted-back-list", "Buyer: Texted Back", "BUYER"),
    ("buyer-callbacks-list", "Buyer: Callbacks", "BUYER"),
)

# Convenience: the ID set, for membership checks / tests.
SYSTEM_LIST_IDS_SET = frozenset(entry[0] for entry in SYSTEM_LIST_IDS)
