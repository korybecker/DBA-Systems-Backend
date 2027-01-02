"""
backend/scripts/phase5f_reconciliation_audit.py

Read-only Phase 5F.1B.6 legacy-data reconciliation audit and dry-run CLI.

This tool never mutates data. Every mode opens a PostgreSQL read-only
transaction (`BEGIN ... READ ONLY`) and verifies `transaction_read_only = on`
before running a single query, so write attempts fail inside the database
engine itself.

Usage (local/test target):
    DOTENV_FILE=.env.test APP_ENV=test backend/venv/Scripts/python \
        backend/scripts/phase5f_reconciliation_audit.py --mode audit --output-dir out

Usage (production read-only audit; runbook in docs/PHASE5F_PROGRESS.md):
    APP_ENV=production DATABASE_URL=... backend/venv/Scripts/python \
        backend/scripts/phase5f_reconciliation_audit.py --mode audit --output-dir out

Modes:
    audit     Full classification, ambiguity report, worklist, and proposals.
    dry-run   Same read-only manifest (proposal manifest) for reconciliation
              review; writes nothing and is fingerprint/checksum deterministic.

Safety:
    - Uses the shared db.environment guard with operation="read".
    - Uses one REPEATABLE READ READ ONLY transaction per run.
    - Emits a target database fingerprint and canonical manifest checksum.
    - Never derives ownership/contribution/financial/performance attribution
      from activity, notes, list membership, or acquisition credit.
"""

from __future__ import annotations

import argparse
import asyncio
import hashlib
import json
import os
import sys
from collections import defaultdict
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit

import asyncpg
from dotenv import load_dotenv

BACKEND_DIR = Path(__file__).resolve().parents[1]
if str(BACKEND_DIR) not in sys.path:
    sys.path.insert(0, str(BACKEND_DIR))

_env_file = os.getenv("DOTENV_FILE")
if _env_file:
    _env_path = Path(_env_file)
    load_dotenv(_env_path if _env_path.is_absolute() else BACKEND_DIR / _env_path)
else:
    load_dotenv(BACKEND_DIR / ".env")

from communications.suppression_policy import classify_suppression_revocation  # noqa: E402
from core.demo import DEMO_ORG_ID  # noqa: E402
from core.training import is_training_org, is_training_restricted  # noqa: E402
from db.connection import get_db_context  # noqa: E402
from db.environment import assert_safe_database_environment, resolve_app_env  # noqa: E402
from db.system_lists import SYSTEM_LIST_IDS_SET  # noqa: E402
from governance.service import (  # noqa: E402
    _GRANT_EFFECTIVE_STATUS_SQL,
    _GRANT_SELECT_SQL,
)
from reports.schemas import EMAIL_RE, REPORT_CATALOG  # noqa: E402

MANIFEST_SCHEMA_VERSION = 2
TOOL_NAME = "phase5f_reconciliation_audit"
READ_ONLY_MODES = ("audit", "dry-run")
REQUIRED_MIGRATION_HEAD = 123

READ_ONLY_SQLSTATE = "25006"

FINGERPRINT_TABLES = (
    "organizations",
    "operators",
    "buyers",
    "agents",
    "leads",
    "events",
    "event_assignment_history",
    "campaign_lists",
    "campaign_memberships",
    "contact_work_state",
    "work_allocations",
    "communication_obligations",
    "relationship_ownership_history",
    "relationship_status_history",
    "contact_acquisition_events",
    "relationship_contributions",
    "contact_meaningful_interactions",
    "contact_reservations",
    "call_logs",
    "documents",
    "sms_conversations",
    "sms_messages",
    "sms_conversation_commitments",
    "deals",
    "deal_responsibilities",
    "deal_responsibility_history",
    "deal_handoffs",
    "deal_tasks",
    "deal_receipts",
    "deal_events",
    "deal_handoff_events",
    "deal_task_events",
    "deal_collaborators",
    "deal_assignment_agreements",
    "deal_buyer_engagements",
    "deal_readiness_items",
    "deal_marketing_cycles",
    "lead_opportunity_responsibility_history",
    "opportunity_handoffs",
    "buyer_qualification_history",
    "report_subscriptions",
    "expense_items",
    "communication_suppressions",
    "communication_consents",
    "communication_obligation_events",
    "system_owner_designations",
    "global_suppression_grants",
    "governance_audit_log",
    "event_reschedule_history",
    "sms_conversation_assignment_history",
)

# Schema contract verified read-only before the full audit runs. This mirrors
# every column of the audit tables at the approved migration head (123); an
# older or partially migrated target fails closed instead of raising mid-audit.
REQUIRED_SCHEMA_COLUMNS: dict[str, tuple[str, ...]] = {
    '_migrations': (
        'version', 'name', 'applied_at',
    ),
    'agents': (
        'id', 'full_name', 'phone', 'email', 'state_licensed', 'license_number',
        'connection_status', 'last_contacted_at', 'created_at', 'updated_at', 'deleted_at',
        'source', 'organization_id', 'list_id', 'licensed_city', 'licensed_state',
        'do_not_contact', 'description', 'phone_key', 'no_answer_count', 'phone_secondary',
        'phone_type', 'brokerage', 'email_status', 'is_scraped', 'owner_operator_id',
        'notes_updated_by_operator_id', 'notes_updated_at', 'relationship_established_at',
        'relationship_status_changed_at', 'relationship_status_reason',
        'relationship_status_notes', 'next_check_in_at', 'last_meaningful_interaction_at',
        'acquisition_method', 'acquisition_source', 'acquired_by_operator_id', 'acquired_at',
        'acquisition_metadata', 'referring_operator_id', 'referring_external',
        'assigned_caller_id', 'original_campaign_list_id',
    ),
    'buyer_qualification_history': (
        'id', 'buyer_id', 'organization_id', 'actor_operator_id', 'actor_username', 'action',
        'changes', 'summary', 'note', 'created_at',
    ),
    'buyers': (
        'id', 'organization_id', 'full_name', 'phone', 'email', 'source', 'created_at',
        'updated_at', 'deleted_at', 'do_not_contact', 'buyer_type', 'is_nationwide',
        'facebook_url', 'email_subscribed', 'email_status_changed_at', 'phone_key',
        'origin_lead_id', 'origin_lead_source', 'list_id', 'no_answer_count',
        'last_contacted_at', 'assigned_caller_id', 'notes', 'mailing_address', 'mailing_city',
        'mailing_state', 'mailing_zip', 'qualified_at', 'qualification_source',
        'qualification_status', 'purchasing_availability', 'company_name',
        'primary_decision_maker', 'preferred_communication_method',
        'assigned_representative_id', 'typical_closing_timeframe', 'purchase_frequency',
        'last_confirmed_acquisition_date', 'last_qualification_date',
        'expected_capital_availability_date', 'proof_of_funds_status',
        'proof_of_funds_verified_at', 'qualification_notes', 'status_reason',
        'notes_updated_by_operator_id', 'notes_updated_at', 'relationship_status',
        'relationship_established_at', 'relationship_status_changed_at',
        'relationship_status_reason', 'relationship_status_notes', 'next_check_in_at',
        'last_meaningful_interaction_at', 'acquisition_method', 'acquisition_source',
        'acquired_by_operator_id', 'acquired_at', 'acquisition_metadata',
        'referring_operator_id', 'referring_external', 'original_campaign_list_id',
    ),
    'call_logs': (
        'id', 'call_sid', 'recording_sid', 'lead_id', 'agent_id', 'direction', 'duration',
        'recording_url', 'disposition', 'created_at', 'operator_id', 'buyer_id',
        'meaningful_interaction', 'organization_id', 'contact_phone', 'contact_phone_key',
        'contact_name_snapshot', 'from_phone_key', 'to_phone_key', 'provider_status',
        'answered_at', 'ended_at', 'initiated_by_operator_id', 'answered_by_operator_id',
        'relationship_owner_operator_id_at_call', 'business_outcome',
        'business_outcome_source', 'outcome_recorded_at', 'outcome_recorded_by_operator_id',
        'context_list_id', 'recording_duration', 'inbound_handling', 'forward_reviewed_at',
        'forward_reviewed_by_operator_id', 'runtime_routing_stage', 'inbound_primary_username',
        'outbound_dispatch_state', 'outbound_dispatch_reservation_id',
        'outbound_dispatch_claimed_at', 'outbound_dispatch_initiated_at',
        'outbound_dispatch_failed_at', 'outbound_dispatch_failure_reason',
        'outbound_dispatch_requested_at', 'outbound_dispatch_uncertain_at',
        'outbound_dispatch_interrupted_at', 'outbound_dispatch_reconciled_at',
        'outbound_dispatch_reconciliation_source', 'outbound_dispatch_resolved_by_operator_id',
        'outbound_dispatch_resolution_notes', 'outcome_state', 'call_context',
    ),
    'campaign_lists': (
        'id', 'name', 'created_at', 'claimed_by_user_id', 'claimed_at', 'organization_id',
        'deleted_at', 'list_type', 'last_texted_at', 'is_buyer_list', 'auto_prune',
        'market_city', 'market_state', 'is_directory', 'import_request_id', 'campaign_role',
        'source_channel', 'shared_allocation_enabled', 'archived_at',
        'archived_by_operator_id',
    ),
    'campaign_memberships': (
        'id', 'organization_id', 'entity_type', 'entity_id', 'campaign_list_id', 'added_at',
        'added_by_operator_id', 'membership_origin', 'removed_at', 'removed_by_operator_id',
        'removal_reason', 'membership_kind', 'import_batch_id', 'is_inventory_origin',
    ),
    'communication_consents': (
        'id', 'organization_id', 'channel', 'address_key', 'status', 'source', 'evidence',
        'entity_type', 'entity_id', 'granted_at', 'revoked_at', 'created_by', 'created_at',
    ),
    'communication_obligation_events': (
        'id', 'obligation_id', 'organization_id', 'event_type', 'from_state', 'to_state',
        'actor_operator_id', 'previous_assignee_operator_id', 'new_assignee_operator_id',
        'source_type', 'source_id', 'reason', 'metadata', 'created_at',
    ),
    'communication_obligations': (
        'id', 'organization_id', 'kind', 'channel', 'state', 'phone_key', 'context_key',
        'contact_type', 'contact_id', 'conversation_id', 'origin', 'legacy_source_list_id',
        'assigned_operator_id', 'assignment_source', 'assigned_at', 'assigned_by_operator_id',
        'first_required_attention_at', 'acknowledged_at', 'acknowledged_by_operator_id',
        'first_addressed_at', 'first_successful_contact_at', 'last_activity_at',
        'source_count', 'first_source_at', 'last_source_at', 'attempt_count',
        'last_attempt_at', 'scheduled_event_id', 'scheduled_for', 'overdue_notified_at',
        'resolved_at', 'resolved_by_operator_id', 'resolution_reason', 'dismissed_at',
        'dismissed_by_operator_id', 'dismissal_reason', 'dismissal_notes', 'reopened_count',
        'last_reopened_at', 'created_by_operator_id', 'created_at', 'updated_at',
        'first_addressed_by_operator_id', 'first_successful_contact_by_operator_id',
        'last_attempt_by_operator_id', 'scheduled_by_operator_id', 'resolution_channel',
        'merged_into_obligation_id', 'relationship_owner_id', 'last_attempt_scheduled_for',
        'cycle_started_at', 'first_response_message_id',
    ),
    'communication_suppressions': (
        'id', 'organization_id', 'organization_scope', 'channel', 'scope', 'address_key',
        'reason', 'source', 'source_entity_type', 'source_entity_id', 'created_by',
        'created_at', 'expires_at', 'revoked_at', 'revoked_by', 'revoked_by_operator_id',
        'revocation_reason',
    ),
    'contact_acquisition_events': (
        'id', 'organization_id', 'entity_type', 'entity_id', 'acquisition_method',
        'acquisition_source', 'acquired_by_operator_id', 'acquired_at', 'metadata',
        'referring_operator_id', 'referring_external', 'evidence_key', 'created_at',
    ),
    'contact_meaningful_interactions': (
        'id', 'organization_id', 'entity_type', 'entity_id', 'source_type', 'source_id',
        'notes', 'logged_by_operator_id', 'occurred_at', 'created_at',
    ),
    'contact_reservations': (
        'id', 'organization_id', 'entity_type', 'entity_id', 'list_id', 'operator_id',
        'status', 'call_sid', 'acquired_at', 'expires_at', 'released_at', 'release_reason',
        'phone_key', 'purpose', 'obligation_id', 'confirmed_at', 'released_by_operator_id',
        'release_notes', 'initiation_call_sid', 'initiation_started_at',
    ),
    'contact_work_state': (
        'entity_type', 'entity_id', 'organization_id', 'first_outreach_completed_at',
        'last_completed_attempt_at', 'last_completed_outcome', 'no_contact_attempt_count',
        'last_attempt_at', 'manual_call_again_at', 'parked_at', 'parked_note', 'needs_review',
        'review_reason', 'created_at', 'updated_at', 'last_inbound_engagement_at',
        'parked_follow_up_at',
    ),
    'deal_assignment_agreements': (
        'id', 'organization_id', 'deal_id', 'lead_id', 'buyer_id', 'source_type', 'status',
        'document_id', 'provider_document_id', 'template_version', 'payload_json',
        'external_reference', 'executed_at', 'execution_evidence',
        'executed_recorded_by_operator_id', 'created_by_operator_id', 'created_at',
        'updated_at', 'idempotency_key', 'marketing_cycle_id', 'buyer_engagement_id',
        'dispatched_at', 'dispatched_by_operator_id', 'provider_status', 'provider_error',
        'provider_response_json', 'provider_payload_hash', 'execution_source',
        'execution_notes', 'execution_recorded_at', 'execution_applied',
        'execution_applied_at', 'execution_ignored_reason', 'execution_ignored_at',
        'provider_completed_at',
    ),
    'deal_buyer_engagements': (
        'id', 'organization_id', 'deal_id', 'lead_id', 'buyer_id', 'status',
        'offer_amount_cents', 'channel', 'notes', 'next_follow_up_at',
        'created_by_operator_id', 'updated_by_operator_id', 'created_at', 'updated_at',
        'closed_at', 'status_reason',
    ),
    'deal_collaborators': (
        'id', 'organization_id', 'deal_id', 'lead_id', 'operator_id', 'role',
        'added_by_operator_id', 'created_at', 'removed_at', 'removed_by_operator_id',
        'removal_reason',
    ),
    'deal_events': (
        'id', 'organization_id', 'deal_id', 'lead_id', 'event_type', 'from_stage', 'to_stage',
        'actor_operator_id', 'buyer_id', 'occurred_at', 'notes', 'metadata_json', 'created_at',
        'performed_by_operator_id', 'correction_reason', 'evidence_reference',
        'idempotency_key', 'request_hash',
    ),
    'deal_handoff_events': (
        'id', 'organization_id', 'handoff_id', 'deal_id', 'lead_id', 'event_type',
        'from_status', 'to_status', 'actor_operator_id', 'from_operator_id', 'to_operator_id',
        'reason', 'metadata_json', 'created_at',
    ),
    'deal_handoffs': (
        'id', 'organization_id', 'deal_id', 'lead_id', 'department', 'status',
        'from_operator_id', 'to_operator_id', 'initiated_by_operator_id', 'queue_offer',
        'previous_handoff_id', 'expected_operator_id', 'claimed_by_operator_id',
        'request_note', 'response_reason', 'management_assignment', 'idempotency_key',
        'request_hash', 'created_at', 'updated_at', 'resolved_at',
    ),
    'deal_marketing_cycles': (
        'id', 'organization_id', 'deal_id', 'lead_id', 'cycle_number', 'status',
        'opened_by_operator_id', 'opened_at', 'closed_at', 'close_reason', 'created_at',
        'updated_at',
    ),
    'deal_readiness_items': (
        'id', 'organization_id', 'deal_id', 'lead_id', 'item_key', 'label', 'status', 'notes',
        'updated_by_operator_id', 'created_at', 'updated_at',
    ),
    'deal_receipts': (
        'id', 'organization_id', 'deal_id', 'lead_id', 'amount_cents', 'received_at',
        'evidence_note', 'evidence_reference', 'recorded_by_operator_id', 'status',
        'voided_at', 'voided_by_operator_id', 'void_reason', 'created_at', 'updated_at',
        'idempotency_key', 'request_hash',
    ),
    'deal_responsibilities': (
        'id', 'organization_id', 'deal_id', 'lead_id', 'department', 'operator_id',
        'assignment_source', 'assigned_by_operator_id', 'assigned_at', 'accepted_at',
        'created_at', 'updated_at',
    ),
    'deal_responsibility_history': (
        'id', 'organization_id', 'deal_id', 'lead_id', 'department', 'action',
        'previous_operator_id', 'new_operator_id', 'assignment_source',
        'changed_by_operator_id', 'handoff_id', 'reason', 'metadata_json', 'created_at',
    ),
    'deal_task_events': (
        'id', 'organization_id', 'task_id', 'deal_id', 'event_type', 'actor_operator_id',
        'from_status', 'to_status', 'reason', 'metadata_json', 'created_at',
    ),
    'deal_tasks': (
        'id', 'organization_id', 'deal_id', 'lead_id', 'task_type', 'title', 'description',
        'responsible_department', 'responsible_operator_id', 'due_at', 'status',
        'completion_evidence', 'completion_notes', 'completed_at', 'completed_by_operator_id',
        'created_by_operator_id', 'updated_by_operator_id', 'created_at', 'updated_at',
    ),
    'deals': (
        'id', 'organization_id', 'lead_id', 'stage', 'assignment_buyer_id',
        'acquisition_purchase_price_cents', 'buyer_assignment_price_cents',
        'expected_assignment_fee_cents', 'actual_assignment_fee_cents',
        'actual_assignment_costs_cents', 'funds_received_cents', 'funds_received_at',
        'assignment_signed_at', 'closed_at', 'fell_through_at', 'fell_through_reason',
        'closing_coordinator_operator_id', 'closing_target_date', 'financing_structure',
        'notes', 'created_by_operator_id', 'updated_by_operator_id', 'created_at',
        'updated_at', 'transaction_type', 'ready_for_dispositions_at',
        'ready_for_dispositions_by_operator_id', 'ready_for_dispositions_note',
        'ready_for_marketing_at', 'ready_for_marketing_by_operator_id',
        'contract_execution_evidence_type', 'contract_execution_evidence_document_id',
        'contract_execution_evidence_reference', 'external_contract_executed_at',
        'contract_evidence_recorded_by_operator_id', 'contract_evidence_recorded_at',
        'stalled_at', 'stalled_reason', 'stalled_follow_up_at', 'stalled_by_operator_id',
        'marketing_renewal_count', 'closing_responsibility_exception_reason',
        'closing_responsibility_exception_by_operator_id',
        'closing_responsibility_exception_at', 'assignment_execution_evidence_type',
        'assignment_execution_evidence_document_id', 'assignment_execution_evidence_reference',
        'assignment_execution_evidence_recorded_by_operator_id',
        'assignment_execution_evidence_recorded_at', 'assignment_failed_at',
        'assignment_failure_reason', 'assignment_failed_by_operator_id', 'closing_failed_at',
        'closing_failure_reason', 'closing_failed_by_operator_id', 'closing_delayed_at',
        'closing_delay_reason', 'closing_delayed_by_operator_id', 'reopened_at',
        'reopened_by_operator_id', 'reopen_reason', 'active_marketing_cycle_id',
        'assignment_execution_evidence_agreement_id',
        'assignment_execution_evidence_marketing_cycle_id',
        'assignment_execution_evidence_buyer_id',
    ),
    'documents': (
        'id', 'organization_id', 'lead_id', 'agent_id', 'kind', 'template_key', 'title',
        'status', 'documenso_document_id', 'pdf_storage_key', 'created_by', 'payload_json',
        'recipient_json', 'created_at', 'updated_at', 'viewed_at', 'completed_at',
        'deleted_at', 'idempotency_key',
    ),
    'event_assignment_history': (
        'id', 'event_id', 'previous_assignee_operator_id', 'new_assignee_operator_id',
        'assigned_by_operator_id', 'assigned_at',
    ),
    'event_reschedule_history': (
        'id', 'organization_id', 'event_id', 'previous_event_time', 'new_event_time',
        'previous_assigned_operator_id', 'new_assigned_operator_id',
        'rescheduled_by_operator_id', 'reason', 'created_at',
    ),
    'events': (
        'id', 'lead_id', 'agent_id', 'event_time', 'outcome_notes', 'status', 'created_at',
        'updated_at', 'deleted_at', 'operator_id', 'organization_id', 'recurrence_id',
        'recurrence_start', 'recurrence_weekdays', 'recurrence_times', 'recurrence_until',
        'recurrence_canceled_at', 'recurrence_occurrence_date', 'buyer_id',
        'assigned_operator_id', 'assigned_by_operator_id', 'assigned_at',
        'completed_by_operator_id', 'completed_at', 'event_purpose', 'source_call_log_id',
        'booked_by_operator_id', 'booked_at', 'rescheduled_at', 'reschedule_count',
        'no_show_at', 'conducted_by_operator_id', 'no_show_by_operator_id',
        'completion_evidence_type', 'completion_evidence_id',
    ),
    'expense_items': (
        'id', 'organization_id', 'name', 'vendor', 'amount_cents', 'cadence', 'start_date',
        'end_date', 'notes', 'created_at', 'updated_at', 'deleted_at', 'invoice_number',
        'tax_category', 'payment_date', 'tax_deductible',
    ),
    'global_suppression_grants': (
        'id', 'delegate_operator_id', 'delegate_identity', 'granted_by_operator_id',
        'granted_by_identity', 'granted_at', 'reason', 'revoked_at', 'revoked_by_operator_id',
        'revoked_by_identity', 'revocation_reason', 'granted_by_designation_id',
        'suspended_at', 'suspension_reason',
    ),
    'governance_audit_log': (
        'seq', 'id', 'organization_id', 'action', 'actor_operator_id', 'actor_identity',
        'target_type', 'target_id', 'target_operator_id', 'target_identity', 'reason',
        'previous_state', 'new_state', 'evidence', 'created_at', 'actor_organization_id',
    ),
    'lead_opportunity_responsibility_history': (
        'id', 'organization_id', 'lead_id', 'previous_operator_id', 'new_operator_id',
        'changed_by_operator_id', 'change_source', 'reason', 'handoff_id', 'created_at',
    ),
    'leads': (
        'id', 'source_url', 'address', 'listed_price', 'arv_override', 'owner_name',
        'owner_phone', 'potential_contacts', 'lead_source', 'beds', 'baths', 'sqft',
        'year_built', 'dom', 'price_cuts', 'raw_description', 'kanban_stage',
        'estimated_repairs', 'hvac_condition', 'roof_condition', 'motivation_level',
        'offer_type', 'loi_pdf_path', 'offer_submitted_at', 'contract_signed_at',
        'next_follow_up_at', 'created_at', 'updated_at', 'deleted_at', 'agent_id', 'list_id',
        'owner_email', 'documenso_document_id', 'draft_sent_at', 'offer_price',
        'offer_sent_at', 'organization_id', 'verbal_offer_given_at', 'verbal_offer_given_by',
        'do_not_contact', 'facebook_lead_id', 'facebook_form_id', 'facebook_ad_id',
        'facebook_field_data', 'notes', 'facebook_adset_id', 'facebook_adset_name',
        'facebook_ad_name', 'ingest_key', 'owner_phone_key', 'buyer_intent', 'city', 'state',
        'notes_updated_by_operator_id', 'notes_updated_at', 'assigned_representative_id',
        'acquisition_method', 'acquisition_source', 'acquired_by_operator_id', 'acquired_at',
        'acquisition_metadata', 'referring_operator_id', 'referring_external',
        'assigned_caller_id', 'original_campaign_list_id', 'opportunity_owner_operator_id',
        'opportunity_reassignment_required',
    ),
    'operators': (
        'id', 'username', 'password_hash', 'created_at', 'deleted_at', 'email', 'first_name',
        'last_name', 'role', 'organization_id', 'is_active', 'prospect_dialer_access',
        'agent_dialer_access', 'manager_id', 'receives_inbound_calls', 'buyer_dialer_access',
        'training_required', 'training_qualified_at', 'training_requalification_required',
        'primary_department', 'can_send_draft_offers', 'can_send_official_offers',
        'can_manage_dispositions', 'can_prepare_buyer_marketing',
        'can_approve_buyer_marketing', 'can_dispatch_assignment_agreements',
        'can_execute_assignment', 'can_coordinate_transactions', 'can_close_transactions',
        'can_view_deal_financials', 'can_manage_deal_financials',
        'can_manage_deal_corrections',
    ),
    'opportunity_handoffs': (
        'id', 'organization_id', 'lead_id', 'status', 'from_operator_id', 'to_operator_id',
        'appointment_id', 'transfer_relationship', 'expected_opportunity_owner_operator_id',
        'expected_relationship_owner_operator_id', 'expected_appointment_assignee_operator_id',
        'request_note', 'response_reason', 'manager_assignment', 'previous_handoff_id',
        'created_by_operator_id', 'created_at', 'updated_at', 'accepted_at', 'closed_at',
        'idempotency_key', 'request_hash', 'initiated_by_operator_id',
        'previous_opportunity_owner_operator_id', 'previous_relationship_owner_operator_id',
        'previous_responsible_operator_id', 'management_reassignment_needed',
        'retargeted_from_handoff_id', 'appointment_transferred_on_accept',
    ),
    'organizations': (
        'id', 'name', 'is_approved', 'created_at', 'daily_briefing_emails',
        'call_recordings_enabled', 'auto_tts_voicemail_enabled', 'voicemail_tts_message',
        'facebook_lead_sms_numbers', 'offline_forward_number', 'is_demo',
        'default_allocation_cap', 'continuous_allocation_enabled',
        'continuous_allocation_batch_size',
    ),
    'relationship_contributions': (
        'id', 'organization_id', 'entity_type', 'entity_id', 'lead_id', 'operator_id',
        'contribution_type', 'source_type', 'source_id', 'occurred_at', 'attribution_basis',
        'metadata_json', 'created_at',
    ),
    'relationship_ownership_history': (
        'id', 'organization_id', 'entity_type', 'entity_id', 'previous_owner_operator_id',
        'new_owner_operator_id', 'changed_by_operator_id', 'action', 'trigger_source',
        'created_at', 'reason', 'operation_id', 'assignment_purpose',
        'source_campaign_list_id', 'work_allocation_id',
    ),
    'relationship_status_history': (
        'id', 'organization_id', 'entity_type', 'entity_id', 'previous_status', 'new_status',
        'reason', 'notes', 'changed_by_operator_id', 'trigger_source', 'metadata',
        'previous_next_check_in_at', 'created_at', 'source_call_log_id',
    ),
    'report_subscriptions': (
        'id', 'organization_id', 'report_type', 'recipients_json', 'schedule', 'enabled',
        'last_sent_at', 'created_at', 'updated_at', 'deleted_at',
    ),
    'sms_conversation_assignment_history': (
        'id', 'conversation_id', 'previous_operator_id', 'new_operator_id',
        'assigned_by_operator_id', 'assigned_at', 'assignment_reason',
    ),
    'sms_conversation_commitments': (
        'id', 'organization_id', 'conversation_id', 'obligation_id', 'event_id',
        'callback_obligation_id', 'commitment_type', 'scheduled_for', 'status', 'notes',
        'created_by_operator_id', 'assigned_operator_id', 'overdue_notified_at', 'created_at',
        'updated_at',
    ),
    'sms_conversations': (
        'id', 'organization_id', 'entity_kind', 'entity_id', 'contact_phone', 'contact_name',
        'status', 'opted_out_at', 'opted_in_at', 'last_message_at', 'created_at', 'deleted_at',
        'contact_phone_key', 'assigned_operator_id', 'assigned_at', 'assigned_by_operator_id',
        'last_inbound_at', 'last_outbound_at', 'last_human_outbound_at',
    ),
    'sms_messages': (
        'id', 'conversation_id', 'direction', 'body', 'status', 'message_sid', 'operator_id',
        'created_at', 'num_media', 'is_batch', 'organization_id', 'from_phone',
        'from_phone_key', 'to_phone', 'to_phone_key', 'company_number', 'company_number_sid',
        'sender_operator_id', 'origin', 'classification', 'batch_id', 'template_key',
        'client_request_id', 'reply_to_message_id', 'retry_of_message_id', 'provider_status',
        'status_updated_at', 'error_code',
    ),
    'system_owner_designations': (
        'id', 'operator_id', 'operator_identity', 'designated_by_identity', 'designated_at',
        'reason', 'evidence_reference', 'removed_at', 'removed_by_identity', 'removal_reason',
        'suspended_at', 'suspension_reason',
    ),
    'work_allocations': (
        'id', 'organization_id', 'entity_type', 'entity_id', 'campaign_list_id',
        'allocation_batch_id', 'allocated_to_operator_id', 'allocated_by_operator_id',
        'allocated_at', 'method', 'state', 'closed_at', 'closed_by_operator_id',
        'close_reason',
    ),
}

RELATIONSHIP_STATUSES = ("Nurture", "Active", "Dormant")

NO_ANSWER_LISTS = frozenset(
    {
        "agent-no-answer-list",
        "buyer-no-answer-list",
        "prospect-no-answer-list",
        "prospect-facebook-no-answer-list",
    }
)
CALLBACK_LISTS = frozenset(
    {
        "agent-callbacks-list",
        "buyer-callbacks-list",
        "prospect-callbacks-list",
        "prospect-callbacks-unknown-list",
    }
)
TEXTED_BACK_LISTS = frozenset(
    {
        "agent-texted-back-list",
        "buyer-texted-back-list",
        "prospect-texted-back-list",
    }
)
RELATIONSHIP_LISTS = {
    "agent": frozenset({"agent-nurture-list", "agent-active-deals-list"}),
    "buyer": frozenset({"buyer-nurture-list", "buyer-active-deals-list"}),
}
ORDINARY_DIALING_LISTS = frozenset(
    {
        "agent-call-again-list",
        "buyer-call-again-list",
        "prospect-call-again-list",
        "prospect-facebook-list",
    }
)
ACTIVE_OPPORTUNITY_STAGES = frozenset(
    {"Ingested", "Draft Sent", "Offer Submitted", "Under Contract", "Sent to Buyers"}
)
OPEN_CALLBACK_STATES = frozenset({"needs_callback", "scheduled"})
OPEN_MESSAGE_STATES = frozenset({"needs_response", "awaiting_reply"})
OPEN_COMMITMENT_STATES = frozenset({"pending", "overdue", "open"})
ACTIVE_DEAL_STAGES = frozenset(
    {"buyer_interest", "negotiating", "assignment_pending", "assignment_signed", "pending_closing"}
)
POST_CONTRACT_DEAL_STAGES = frozenset(
    {"assignment_pending", "assignment_signed", "pending_closing"}
)

RULE_CATALOG = [
    {
        "code": "A_PRESERVE_UNTOUCHED",
        "category": "A",
        "description": "Untouched contacts without work evidence; preserve unchanged.",
    },
    {
        "code": "A_PRESERVE_DIALING_INVENTORY",
        "category": "A",
        "description": "Ordinary dialing inventory; preserve records, list provenance and eligibility.",
    },
    {
        "code": "B_PRESERVE_NO_ANSWER",
        "category": "B",
        "description": "No Answer evidence; preserve attempts, retry policy and work-state evidence.",
    },
    {
        "code": "C_RELATIONSHIP_OWNERSHIP",
        "category": "C",
        "description": "Nurture/Active/Dormant contacts: restore only from explicit ownership ledgers, otherwise review.",
    },
    {
        "code": "D_PRESERVE_OBLIGATION",
        "category": "D",
        "description": "Open callbacks/texted-back/SMS obligations; never cold inventory; preserve deadlines and responsibility.",
    },
    {
        "code": "E_OPPORTUNITY_DEAL_RESPONSIBILITY",
        "category": "E",
        "description": "Active opportunities and deals: separate acquisition, disposition and transaction coordination responsibility; preserve agent-linked semantics.",
    },
    {
        "code": "F_CALENDAR_RESPONSIBILITY",
        "category": "F",
        "description": "Calendar events/follow-ups: preserve scheduling, assignees, assignment history and completion evidence.",
    },
    {
        "code": "G_LEGACY_ORGANIZATION",
        "category": "G",
        "description": "Legacy organization records: intentional shared, orphaned, unexplained NULL, cross-organization, unapproved organizations.",
    },
    {
        "code": "G_EXTENDED_PRESERVATION_REFERENCE",
        "category": "G",
        "description": "Phase 5F.1B.6 preservation/reference coverage: report subscriptions/daily briefing recipients, communication suppressions/consents/governance, deal receipts/expenses/events/handoffs/tasks/collaborators/agreements/readiness/marketing cycles, calendar reschedule history, obligation events and SMS assignment history.",
    },
]


class ReadOnlyEnforcementError(RuntimeError):
    """Raised when PostgreSQL does not confirm the read-only transaction."""


class SchemaCompatibilityError(RuntimeError):
    """Raised when the deployed schema cannot support the full read-only audit."""

    def __init__(
        self,
        *,
        deployed_migration_head: int | None,
        required_migration_head: int,
        missing_tables: list[str],
        missing_columns: dict[str, list[str]],
        issues: list[str],
    ) -> None:
        self.deployed_migration_head = deployed_migration_head
        self.required_migration_head = required_migration_head
        self.missing_tables = missing_tables
        self.missing_columns = missing_columns
        self.issues = issues
        details: list[str] = []
        details.extend(issues)
        if missing_tables:
            details.append("missing tables: " + ", ".join(missing_tables))
        if missing_columns:
            details.append(
                "missing columns: "
                + "; ".join(
                    f"{table}({', '.join(columns)})"
                    for table, columns in sorted(missing_columns.items())
                )
            )
        super().__init__(
            "schema compatibility preflight failed: "
            + ("; ".join(details) if details else "unknown schema incompatibility")
        )


@asynccontextmanager
async def read_only_transaction(conn: asyncpg.Connection):
    """Open a database-enforced READ ONLY repeatable-read transaction."""
    async with conn.transaction(isolation="repeatable_read", readonly=True):
        state = await conn.fetchval("SHOW transaction_read_only")
        if str(state).lower() != "on":
            raise ReadOnlyEnforcementError(
                "PostgreSQL did not enable transaction_read_only; refusing to audit."
            )
        yield conn


def _sha256(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def _canonical_json(payload: Any) -> str:
    return json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=True)


def _safe_target_metadata() -> dict[str, Any]:
    url = os.getenv("DATABASE_URL", "")
    parsed = urlsplit(url)
    return {
        "app_env": resolve_app_env(os.environ),
        "host": parsed.hostname or "",
        "port": parsed.port,
        "database": (parsed.path or "").lstrip("/"),
    }


def evaluate_schema_compatibility(
    *,
    deployed_migration_head: int | None,
    present_columns: dict[str, set[str]],
    required_columns: dict[str, tuple[str, ...]] | None = None,
    required_migration_head: int | None = None,
    migration_reason: str | None = None,
) -> dict[str, Any]:
    """Compare deployed catalog metadata with the required audit schema."""
    required = REQUIRED_SCHEMA_COLUMNS if required_columns is None else required_columns
    required_head = (
        REQUIRED_MIGRATION_HEAD
        if required_migration_head is None
        else int(required_migration_head)
    )
    present = {
        str(table): {str(column) for column in columns}
        for table, columns in present_columns.items()
    }
    missing_tables = sorted(table for table in required if table not in present)
    missing_columns: dict[str, list[str]] = {}
    for table in sorted(required):
        if table not in present:
            continue
        missing = sorted(set(required[table]) - present[table])
        if missing:
            missing_columns[table] = missing
    issues: list[str] = []
    if migration_reason:
        issues.append(migration_reason)
    elif deployed_migration_head is None:
        issues.append("deployed_migration_head_unavailable")
    elif int(deployed_migration_head) < required_head:
        issues.append(
            f"deployed_migration_head_{int(deployed_migration_head)}_below_required_{required_head}"
        )
    compatible = not issues and not missing_tables and not missing_columns
    return {
        "compatible": compatible,
        "deployed_migration_head": deployed_migration_head,
        "required_migration_head": required_head,
        "issues": issues,
        "missing_tables": missing_tables,
        "missing_columns": missing_columns,
        "tables_checked": len(required),
        "columns_checked": sum(len(columns) for columns in required.values()),
    }


async def verify_schema_compatibility(conn: asyncpg.Connection) -> dict[str, Any]:
    """Fail-closed read-only schema preflight run before the full audit."""
    rows = await conn.fetch(
        """
        SELECT table_name, column_name
        FROM information_schema.columns
        WHERE table_schema = ANY (current_schemas(false))
        """
    )
    present_columns: dict[str, set[str]] = defaultdict(set)
    for row in rows:
        present_columns[str(row["table_name"])].add(str(row["column_name"]))
    deployed_migration_head: int | None = None
    migration_reason: str | None = None
    if "_migrations" not in present_columns:
        migration_reason = "migrations_table_missing"
    elif "version" not in present_columns["_migrations"]:
        migration_reason = "migrations_version_column_missing"
    else:
        try:
            raw_head = await conn.fetchval("SELECT MAX(version) FROM _migrations")
        except asyncpg.PostgresError:
            migration_reason = "migrations_table_unreadable"
        else:
            if raw_head is None:
                migration_reason = "migrations_table_has_no_applied_versions"
            else:
                deployed_migration_head = int(raw_head)
    result = evaluate_schema_compatibility(
        deployed_migration_head=deployed_migration_head,
        present_columns=present_columns,
        migration_reason=migration_reason,
    )
    if not result["compatible"]:
        raise SchemaCompatibilityError(
            deployed_migration_head=deployed_migration_head,
            required_migration_head=int(result["required_migration_head"]),
            missing_tables=list(result["missing_tables"]),
            missing_columns={
                str(table): list(columns)
                for table, columns in result["missing_columns"].items()
            },
            issues=list(result["issues"]),
        )
    return result


_SENSITIVE_DISPLAY_TABLES = frozenset(
    {
        "report_subscriptions",
        "expense_items",
        "communication_suppressions",
        "communication_consents",
        "communication_obligation_events",
        "governance_audit_log",
        "global_suppression_grants",
        "system_owner_designations",
        "deal_receipts",
        "deal_events",
        "deal_handoff_events",
        "deal_task_events",
        "deal_collaborators",
        "deal_assignment_agreements",
        "deal_buyer_engagements",
        "deal_readiness_items",
        "deal_marketing_cycles",
        "event_reschedule_history",
        "sms_conversation_assignment_history",
    }
)
_SAFE_NAME_DISPLAY_TABLES = frozenset({"campaign_lists", "organizations"})


def _row_identifier(table: str, row: dict[str, Any]) -> str:
    row_id = row.get("id")
    if row_id is not None and str(row_id).strip():
        return str(row_id)
    if table == "contact_work_state":
        return f"{row.get('entity_type')}:{row.get('entity_id')}"
    # Never serialize arbitrary row columns in a fallback identifier: newly
    # covered domains can contain recipient addresses, expense names, evidence
    # notes and protected provider payloads. A stable digest preserves a useful
    # review identifier without disclosing those values.
    canonical_row = {
        str(key): None if value is None else str(value)
        for key, value in sorted(row.items())
    }
    return f"{table}:row:{_sha256(_canonical_json(canonical_row))[:16]}"


def _display_name(record: dict[str, Any], *, table: str | None = None) -> str:
    if table in _SENSITIVE_DISPLAY_TABLES:
        return str(record.get("id") or "")
    keys = [
        "full_name",
        "address",
        "owner_name",
        "contact_name_snapshot",
        "contact_name",
        "title",
        "username",
        "event_time",
    ]
    if table in _SAFE_NAME_DISPLAY_TABLES:
        keys.append("name")
    for key in keys:
        value = record.get(key)
        if value:
            return str(value)
    row_id = record.get("id")
    if row_id:
        return str(row_id)
    if table:
        return _row_identifier(table, record)
    return ""


_RECORD_TYPE_ALIAS_GROUPS = (
    frozenset({"lead", "lead_opportunity"}),
)


def _record_types_alias_equivalent(left: str, right: str) -> bool:
    if left == right:
        return True
    return any(left in group and right in group for group in _RECORD_TYPE_ALIAS_GROUPS)


def _merge_evidence(existing: Any, incoming: Any) -> Any:
    existing_items = existing if isinstance(existing, list) else [existing]
    incoming_items = incoming if isinstance(incoming, list) else [incoming]
    distinct: dict[str, Any] = {}
    for item in [*existing_items, *incoming_items]:
        distinct.setdefault(_canonical_json(item), item)
    ordered = [distinct[key] for key in sorted(distinct)]
    if len(ordered) == 1:
        return ordered[0]
    return ordered


def _proposal_conflicts_with_ambiguity(
    proposal: dict[str, Any], ambiguity: dict[str, Any]
) -> bool:
    if not _record_types_alias_equivalent(
        proposal["record_type"], ambiguity["record_type"]
    ):
        return False
    if proposal["record_id"] != ambiguity["record_id"]:
        return False
    if ambiguity["category"] == "G":
        # Material organization inconsistency affecting the same record (or its
        # lead/lead_opportunity alias) suppresses deterministic proposals.
        return True
    if proposal["field"] == "organization_id":
        return False
    if proposal["category"] != ambiguity["category"]:
        return False
    if proposal["record_type"] == "deal":
        field = str(proposal.get("field") or "")
        dept = field.split(".")[1] if field.startswith("deal_responsibilities.") else ""
        return bool(dept and dept in ambiguity["issue_code"])
    return True


class Collector:
    """Deterministic accumulator for counts, proposals and ambiguities."""

    def __init__(self) -> None:
        self.record_totals: dict[str, int] = defaultdict(int)
        self.by_record_type: dict[str, int] = defaultdict(int)
        self.by_category: dict[str, dict[str, int]] = defaultdict(lambda: defaultdict(int))
        self.by_discrepancy: dict[str, int] = defaultdict(int)
        self.preserved: dict[str, int] = defaultdict(int)
        self.intentional_shared: dict[str, Any] = {
            "shared_system_list_ids": [],
            "confirmed_public_buyer_ids": [],
            "counts": {},
        }
        self.excluded_scopes: dict[str, Any] = {
            "organization_ids": [],
            "record_counts": {},
        }
        self.extended_coverage: dict[str, Any] = {}
        self.dialing_provenance: dict[str, dict[str, int]] = defaultdict(lambda: defaultdict(int))
        self.cold_inventory: dict[str, Any] = {
            "classification_counts": defaultdict(int),
            "excluded_obligation_contact_ids": [],
            "preserved_fields": [
                "list_id",
                "original_campaign_list_id",
                "no_answer_count",
                "last_contacted_at",
                "contact_work_state",
                "work_allocations",
            ],
        }
        self._proposals: dict[tuple, dict[str, Any]] = {}
        self._ambiguities: dict[tuple, dict[str, Any]] = {}

    def count(self, category: str, record_type: str, discrepancy: str, n: int = 1) -> None:
        if n <= 0:
            return
        self.by_record_type[record_type] += n
        self.by_category[category][record_type] += n
        self.by_discrepancy[discrepancy] += n

    def preserve(self, category: str, record_type: str, discrepancy: str, n: int = 1) -> None:
        if n <= 0:
            return
        self.preserved[discrepancy] += n
        self.count(category, record_type, discrepancy, n)

    def _decrement(
        self, category: str, record_type: str, discrepancy: str, n: int = 1
    ) -> None:
        if n <= 0:
            return
        self.by_record_type[record_type] = max(0, self.by_record_type[record_type] - n)
        self.by_category[category][record_type] = max(
            0, self.by_category[category][record_type] - n
        )
        self.by_discrepancy[discrepancy] = max(0, self.by_discrepancy[discrepancy] - n)

    def add_proposal(
        self,
        *,
        category: str,
        record_type: str,
        record_id: str,
        rule: str,
        discrepancy: str,
        field: str,
        current_value: Any,
        proposed_value: Any,
        evidence: list[dict[str, Any]],
        reason: str,
        requires_management_approval: bool = True,
        display_name: str | None = None,
        organization_id: str | None = None,
    ) -> None:
        key = (record_type, record_id, field)
        if key in self._proposals:
            return
        candidate_view = {
            "category": category,
            "record_type": record_type,
            "record_id": record_id,
            "field": field,
        }
        if any(
            _proposal_conflicts_with_ambiguity(candidate_view, ambiguity)
            for ambiguity in self._ambiguities.values()
        ):
            return
        evidence_sorted = sorted(
            evidence,
            key=lambda item: _canonical_json(item),
        )
        proposal_id = _sha256(
            _canonical_json(
                {
                    "record_type": record_type,
                    "record_id": record_id,
                    "field": field,
                    "proposed_value": proposed_value,
                    "rule": rule,
                }
            )
        )[:16]
        self._proposals[key] = {
            "proposal_id": proposal_id,
            "category": category,
            "record_type": record_type,
            "record_id": record_id,
            "display_name": display_name or record_id,
            "organization_id": organization_id,
            "rule": rule,
            "discrepancy": discrepancy,
            "field": field,
            "current_value": current_value,
            "proposed_value": proposed_value,
            "requires_management_approval": requires_management_approval,
            "reason": reason,
            "evidence": evidence_sorted,
        }
        self.count(category, record_type, discrepancy, 1)

    def add_ambiguity(
        self,
        *,
        category: str,
        record_type: str,
        record_id: str,
        issue_code: str,
        reasons: list[str],
        evidence: Any,
        suggested_action: str,
        priority: str = "medium",
        display_name: str | None = None,
        organization_id: str | None = None,
        classification: str = "management_review_required",
    ) -> None:
        key = (record_type, record_id, issue_code)
        existing = self._ambiguities.get(key)
        cleaned_reasons = sorted({str(r) for r in reasons if r})
        if existing:
            existing["reasons"] = sorted(set(existing["reasons"]) | set(cleaned_reasons))
            existing["priority"] = _max_priority(existing["priority"], priority)
            existing["evidence"] = _merge_evidence(existing["evidence"], evidence)
            return
        ambiguity_id = _sha256(
            _canonical_json(
                {
                    "record_type": record_type,
                    "record_id": record_id,
                    "issue_code": issue_code,
                }
            )
        )[:16]
        self._ambiguities[key] = ambiguity = {
            "ambiguity_id": ambiguity_id,
            "category": category,
            "record_type": record_type,
            "record_id": record_id,
            "display_name": display_name or record_id,
            "organization_id": organization_id,
            "issue_code": issue_code,
            "classification": classification,
            "requires_management_review": True,
            "priority": priority,
            "reasons": cleaned_reasons,
            "evidence": evidence,
            "suggested_action": suggested_action,
        }
        self.count(category, record_type, issue_code, 1)
        for proposal_key, proposal in list(self._proposals.items()):
            if _proposal_conflicts_with_ambiguity(proposal, ambiguity):
                del self._proposals[proposal_key]
                self._decrement(
                    proposal["category"],
                    proposal["record_type"],
                    proposal["discrepancy"],
                    1,
                )

    @property
    def proposals(self) -> list[dict[str, Any]]:
        return sorted(
            self._proposals.values(),
            key=lambda p: (
                p["category"],
                p["record_type"],
                p["record_id"],
                p["field"],
                p["rule"],
            ),
        )

    @property
    def ambiguities(self) -> list[dict[str, Any]]:
        return sorted(
            self._ambiguities.values(),
            key=lambda a: (
                a["category"],
                a["priority"],
                a["record_type"],
                a["record_id"],
                a["issue_code"],
            ),
        )


_PRIORITY_RANK = {"low": 1, "medium": 2, "high": 3}


def _max_priority(a: str, b: str) -> str:
    return a if _PRIORITY_RANK.get(a, 0) >= _PRIORITY_RANK.get(b, 0) else b


async def _count_rows(conn: asyncpg.Connection, sql: str, *params: Any) -> int:
    value = await conn.fetchval(sql, *params)
    return int(value or 0)


async def compute_database_fingerprint(conn: asyncpg.Connection) -> dict[str, Any]:
    table_entries: dict[str, Any] = {}
    for table in FINGERPRINT_TABLES:
        # nosemgrep: python.lang.security.audit.sqli.asyncpg-sqli.asyncpg-sqli
        exists = await conn.fetchval(
            "SELECT to_regclass($1) IS NOT NULL", f"public.{table}"
        )
        if not exists:
            table_entries[table] = {
                "exists": False,
                "row_count": 0,
                "content_digest": "missing",
            }
            continue
        # nosemgrep: python.lang.security.audit.sqli.asyncpg-sqli.asyncpg-sqli
        row = await conn.fetchrow(
            f"""
            SELECT COUNT(*) AS row_count,
                   COALESCE(SUM(('x' || SUBSTR(MD5(t::text), 1, 15))::bit(60)::bigint::numeric), 0)::TEXT AS sum_a,
                   COALESCE(SUM(('x' || SUBSTR(MD5(t::text), 16, 15))::bit(60)::bigint::numeric), 0)::TEXT AS sum_b
            FROM "{table}" t
            """
        )
        row_count = int(row["row_count"] or 0)
        digest = _sha256(f"{row_count}:{row['sum_a']}:{row['sum_b']}")
        table_entries[table] = {
            "exists": True,
            "row_count": row_count,
            "content_digest": digest,
        }
    combined = _sha256(_canonical_json(table_entries))
    return {"tables": table_entries, "combined_sha256": combined}


def _op_review(
    op: dict[str, Any] | None,
    organization_id: str | None,
    *,
    domain: str = "base",
) -> tuple[bool, str | None]:
    if not op:
        return False, "operator_missing"
    if op.get("deleted_at"):
        return False, "operator_deleted"
    if not op.get("is_active"):
        return False, "operator_inactive"
    if organization_id is not None and op.get("organization_id") != organization_id:
        return False, "operator_belongs_to_other_organization"
    if is_training_org(op.get("organization_id")) or op.get("organization_id") == DEMO_ORG_ID:
        return False, "operator_in_excluded_scope"
    if domain in ("opportunity", "dispositions", "transaction_coordination"):
        if is_training_restricted(
            op.get("role"),
            bool(op.get("training_required")),
            op.get("training_qualified_at"),
            bool(op.get("training_requalification_required")),
        ):
            return False, "operator_training_restricted"
    if domain == "opportunity":
        if op.get("role") not in ("admin", "manager", "employee"):
            return False, "operator_ineligible_role"
        if op.get("role") != "admin" and not op.get("prospect_dialer_access"):
            return False, "operator_missing_prospect_dialer_access"
    elif domain == "dispositions":
        if op.get("role") != "admin" and not op.get("can_manage_dispositions"):
            return False, "operator_missing_dispositions_capability"
    elif domain == "transaction_coordination":
        if op.get("role") != "admin" and not op.get("can_coordinate_transactions"):
            return False, "operator_missing_transaction_coordination_capability"
    return True, None


async def build_reconciliation_manifest(
    conn: asyncpg.Connection,
    *,
    mode: str = "audit",
    target_metadata: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Build the deterministic reconciliation manifest inside a read-only transaction."""
    if mode not in READ_ONLY_MODES:
        raise ValueError(f"Unsupported mode: {mode}")

    async with read_only_transaction(conn):
        schema_compatibility = await verify_schema_compatibility(conn)
        collector = Collector()
        fingerprint = await compute_database_fingerprint(conn)
        migration_head = schema_compatibility["deployed_migration_head"]

        org_rows = await conn.fetch(
            "SELECT id, name, is_approved, is_demo, created_at, daily_briefing_emails "
            "FROM organizations ORDER BY id"
        )
        orgs = {r["id"]: dict(r) for r in org_rows}
        excluded_orgs = {
            oid
            for oid, row in orgs.items()
            if is_training_org(oid) or oid == DEMO_ORG_ID or bool(row.get("is_demo"))
        }
        valid_orgs = set(orgs) - excluded_orgs
        proposal_orgs = {
            oid for oid in valid_orgs if bool(orgs[oid].get("is_approved"))
        }
        collector.excluded_scopes["organization_ids"] = sorted(excluded_orgs)

        op_rows = await conn.fetch(
            """
            SELECT id, username, first_name, last_name, role, organization_id,
                   is_active, deleted_at, prospect_dialer_access,
                   agent_dialer_access, buyer_dialer_access, training_required,
                   training_qualified_at, training_requalification_required,
                   can_manage_dispositions, can_coordinate_transactions
            FROM operators
            """
        )
        operators = {r["id"]: dict(r) for r in op_rows}

        # ── Contact inventories ────────────────────────────────────────────
        buyer_rows = await conn.fetch("SELECT * FROM buyers")
        agent_rows = await conn.fetch("SELECT * FROM agents")
        lead_rows = await conn.fetch("SELECT * FROM leads")
        buyers = {r["id"]: dict(r) for r in buyer_rows}
        agents = {r["id"]: dict(r) for r in agent_rows}
        leads = {r["id"]: dict(r) for r in lead_rows}
        contacts_by_type = {"buyer": buyers, "agent": agents, "lead": leads}
        contact_display = {
            "buyer": lambda r: _display_name(r, table="buyers"),
            "agent": lambda r: _display_name(r, table="agents"),
            "lead": lambda r: str(r.get("address") or r.get("owner_name") or r["id"]),
        }

        def in_scope_org(org_id: str | None) -> bool:
            return bool(org_id) and org_id in valid_orgs

        def proposal_org_issue(org_id: str | None) -> str | None:
            if org_id is None:
                return "organization_missing"
            if org_id in excluded_orgs:
                return "organization_in_excluded_scope"
            if org_id not in orgs:
                return "organization_record_missing"
            if org_id not in proposal_orgs:
                return "organization_not_approved_for_restoration_proposal"
            return None

        scope_contacts_by_type: dict[str, dict[str, dict[str, Any]]] = {
            "buyer": {
                cid: row
                for cid, row in buyers.items()
                if not row.get("deleted_at") and in_scope_org(row.get("organization_id"))
            },
            "agent": {
                cid: row
                for cid, row in agents.items()
                if not row.get("deleted_at") and in_scope_org(row.get("organization_id"))
            },
            "lead": {
                cid: row
                for cid, row in leads.items()
                if not row.get("deleted_at") and in_scope_org(row.get("organization_id"))
            },
        }

        for table, rows in (("buyers", buyers), ("agents", agents), ("leads", leads)):
            collector.record_totals[table] = len(rows)
            collector.excluded_scopes["record_counts"][table] = sum(
                1 for r in rows.values() if r.get("organization_id") in excluded_orgs
            )

        # ── Open obligations and SMS commitments ────────────────────────────
        obligation_rows = await conn.fetch(
            f"""
            SELECT o.*, c.assigned_operator_id AS conversation_assigned_operator_id,
                   c.entity_kind AS conversation_entity_kind,
                   c.entity_id AS conversation_entity_id,
                   se.assigned_operator_id AS scheduled_event_assigned_operator_id,
                   COALESCE(
                       ca.owner_operator_id,
                       cb.assigned_representative_id,
                       cl.assigned_representative_id
                   ) AS contact_relationship_operator_id
            FROM communication_obligations o
            LEFT JOIN sms_conversations c ON c.id = o.conversation_id
            LEFT JOIN events se ON se.id = o.scheduled_event_id
                AND se.deleted_at IS NULL
            LEFT JOIN agents ca ON o.contact_type = 'agent'
                AND ca.id = o.contact_id
                AND ca.organization_id = o.organization_id
                AND ca.deleted_at IS NULL
            LEFT JOIN buyers cb ON o.contact_type = 'buyer'
                AND cb.id = o.contact_id
                AND cb.organization_id = o.organization_id
                AND cb.deleted_at IS NULL
            LEFT JOIN leads cl ON o.contact_type = 'lead'
                AND cl.id = o.contact_id
                AND cl.organization_id = o.organization_id
                AND cl.deleted_at IS NULL
            WHERE o.resolved_at IS NULL
              AND o.dismissed_at IS NULL
              AND o.merged_into_obligation_id IS NULL
              AND (
                    (o.kind = 'callback' AND o.state = ANY($1::TEXT[]))
                 OR (o.kind = 'message_response' AND o.state = ANY($2::TEXT[]))
              )
            ORDER BY o.id
            """,
            sorted(OPEN_CALLBACK_STATES),
            sorted(OPEN_MESSAGE_STATES),
        )
        open_obligations = [
            dict(r)
            for r in obligation_rows
            if r["organization_id"] in valid_orgs
        ]
        open_obligation_by_contact: dict[tuple[str, str], list[dict[str, Any]]] = defaultdict(list)
        for ob in open_obligations:
            if ob.get("contact_type") and ob.get("contact_id"):
                open_obligation_by_contact[(ob["contact_type"], ob["contact_id"])].append(ob)

        commitment_rows = await conn.fetch(
            f"""
            SELECT sc.*, c.entity_kind AS conversation_entity_kind,
                   c.entity_id AS conversation_entity_id,
                   c.assigned_operator_id AS conversation_assigned_operator_id,
                   COALESCE(
                       ca.owner_operator_id,
                       cb.assigned_representative_id,
                       cl.assigned_representative_id
                   ) AS contact_relationship_operator_id
            FROM sms_conversation_commitments sc
            LEFT JOIN sms_conversations c ON c.id = sc.conversation_id
            LEFT JOIN agents ca ON c.entity_kind = 'agent'
                AND ca.id = c.entity_id
                AND ca.organization_id = sc.organization_id
                AND ca.deleted_at IS NULL
            LEFT JOIN buyers cb ON c.entity_kind = 'buyer'
                AND cb.id = c.entity_id
                AND cb.organization_id = sc.organization_id
                AND cb.deleted_at IS NULL
            LEFT JOIN leads cl ON c.entity_kind IN ('prospect', 'lead')
                AND cl.id = c.entity_id
                AND cl.organization_id = sc.organization_id
                AND cl.deleted_at IS NULL
            WHERE sc.status = ANY($1::TEXT[])
            ORDER BY sc.id
            """,
            sorted(OPEN_COMMITMENT_STATES),
        )
        open_commitments = [
            dict(r) for r in commitment_rows if r["organization_id"] in valid_orgs
        ]

        def commitment_contact_key(commitment: dict[str, Any]) -> tuple[str, str] | None:
            kind = commitment.get("conversation_entity_kind")
            eid = commitment.get("conversation_entity_id")
            if kind == "prospect":
                kind = "lead"
            if kind in ("agent", "buyer", "lead") and eid:
                return (kind, eid)
            return None

        for commitment in open_commitments:
            key = commitment_contact_key(commitment)
            if key:
                open_obligation_by_contact[key].append(commitment)

        # ── Work state and no-answer evidence ───────────────────────────────
        work_state_rows = await conn.fetch("SELECT * FROM contact_work_state")
        work_states = {
            (r["entity_type"], r["entity_id"]): dict(r) for r in work_state_rows
        }
        call_evidence_counts: dict[str, int] = defaultdict(int)
        call_evidence_ids: dict[str, set[str]] = defaultdict(set)
        for r in await conn.fetch(
            "SELECT lead_id, agent_id, buyer_id FROM call_logs"
        ):
            for kind, column in (("lead", "lead_id"), ("agent", "agent_id"), ("buyer", "buyer_id")):
                if r[column]:
                    call_evidence_counts[kind] += 1
                    call_evidence_ids[kind].add(r[column])
        sms_evidence_counts: dict[str, int] = defaultdict(int)
        sms_evidence_ids: dict[str, set[str]] = defaultdict(set)
        for r in await conn.fetch(
            "SELECT entity_kind, entity_id FROM sms_conversations WHERE entity_id IS NOT NULL"
        ):
            kind = "lead" if r["entity_kind"] == "prospect" else r["entity_kind"]
            sms_evidence_counts[kind] += 1
            sms_evidence_ids[kind].add(r["entity_id"])
        event_evidence_counts: dict[str, int] = defaultdict(int)
        event_evidence_ids: dict[str, set[str]] = defaultdict(set)
        for r in await conn.fetch(
            """
            SELECT lead_id, agent_id, buyer_id FROM events
            WHERE deleted_at IS NULL
              AND (lead_id IS NOT NULL OR agent_id IS NOT NULL OR buyer_id IS NOT NULL)
            """
        ):
            for kind, column in (("lead", "lead_id"), ("agent", "agent_id"), ("buyer", "buyer_id")):
                if r[column]:
                    event_evidence_counts[kind] += 1
                    event_evidence_ids[kind].add(r[column])
        history_evidence_rows = await conn.fetch(
            """
            SELECT entity_type, entity_id FROM relationship_ownership_history
            UNION ALL
            SELECT entity_type, entity_id FROM relationship_status_history
            """
        )
        history_evidence = {(r["entity_type"], r["entity_id"]) for r in history_evidence_rows}

        def has_open_obligation(entity_type: str, entity_id: str) -> bool:
            return bool(open_obligation_by_contact.get((entity_type, entity_id)))

        def no_answer_evidence(entity_type: str, row: dict[str, Any]) -> bool:
            if int(row.get("no_answer_count") or 0) > 0:
                return True
            if row.get("list_id") in NO_ANSWER_LISTS:
                return True
            ws = work_states.get((entity_type, row["id"]))
            if ws and int(ws.get("no_contact_attempt_count") or 0) > 0:
                return True
            return False

        def relationship_record(entity_type: str, row: dict[str, Any]) -> bool:
            if entity_type == "buyer":
                if (row.get("relationship_status") or "Cold") in RELATIONSHIP_STATUSES:
                    return True
                return row.get("list_id") in RELATIONSHIP_LISTS["buyer"]
            if entity_type == "agent":
                if (row.get("connection_status") or "Cold") in RELATIONSHIP_STATUSES:
                    return True
                return row.get("list_id") in RELATIONSHIP_LISTS["agent"]
            return False

        # ── Ownership and assignment history ────────────────────────────────
        ownership_history_rows = await conn.fetch(
            """
            SELECT id, organization_id, entity_type, entity_id,
                   previous_owner_operator_id, new_owner_operator_id,
                   changed_by_operator_id, action, created_at, reason,
                   assignment_purpose
            FROM relationship_ownership_history
            ORDER BY entity_type, entity_id, created_at DESC, id DESC
            """
        )
        ownership_history: dict[tuple[str, str], list[dict[str, Any]]] = defaultdict(list)
        for r in ownership_history_rows:
            ownership_history[(r["entity_type"], r["entity_id"])].append(dict(r))

        relationship_ledger = {
            "agent": "owner_operator_id",
            "buyer": "assigned_representative_id",
        }

        _RELATIONSHIP_RELEASE_ACTIONS = frozenset(
            {
                "removed",
                "unassigned",
                "released",
                "invalidated",
                "reassignment_required",
            }
        )

        def _relationship_ledger_outcome(row: dict[str, Any]) -> tuple[str, str | None]:
            action = (row.get("action") or "").lower()
            candidate = row.get("new_owner_operator_id")
            if action in _RELATIONSHIP_RELEASE_ACTIONS or not candidate:
                return ("release", None)
            return ("assign", candidate)

        def latest_ledger_owner(
            entity_type: str, entity_id: str, organization_id: str | None
        ) -> tuple[dict[str, Any] | None, list[str]]:
            rows = ownership_history.get((entity_type, entity_id), [])
            if not rows:
                return None, ["no_explicit_ownership_ledger_entry"]
            latest = rows[0]
            issues: list[str] = []
            if latest.get("organization_id") != organization_id or latest.get(
                "organization_id"
            ) not in valid_orgs:
                issues.append(
                    "ownership_ledger_organization_does_not_match_contact_or_is_ineligible"
                )
            same_timestamp = [
                row
                for row in rows
                if row.get("created_at") == latest.get("created_at")
            ]
            outcomes = {_relationship_ledger_outcome(row) for row in same_timestamp}
            if len(outcomes) > 1:
                issues.append(
                    "conflicting_ownership_ledger_entries_at_same_timestamp"
                )
            if any(
                row.get("organization_id") != organization_id
                for row in same_timestamp
            ):
                issues.append(
                    "ownership_ledger_same_timestamp_organization_mismatch"
                )
            return latest, sorted(set(issues))

        # ── Category B/D/C/A classification for contacts ────────────────────
        for entity_type in ("buyer", "agent", "lead"):
            for cid, row in sorted(scope_contacts_by_type[entity_type].items()):
                org_id = row.get("organization_id")
                display = contact_display[entity_type](row)
                if has_open_obligation(entity_type, cid):
                    collector.preserve(
                        "D", entity_type, "D_PRESERVE_OUTSTANDING_OBLIGATION", 1
                    )
                    collector.cold_inventory["excluded_obligation_contact_ids"].append(cid)
                    continue
                if row.get("list_id") in CALLBACK_LISTS or row.get("list_id") in TEXTED_BACK_LISTS:
                    # Outstanding legacy callback/texted-back work states remain
                    # obligations; they take precedence over No Answer and are
                    # never ordinary cold inventory.
                    collector.preserve(
                        "D", entity_type, "D_PRESERVE_LEGACY_OBLIGATION_LIST", 1
                    )
                    collector.cold_inventory["excluded_obligation_contact_ids"].append(cid)
                    continue
                if relationship_record(entity_type, row):
                    continue
                if entity_type == "lead" and row.get("kanban_stage") in ACTIVE_OPPORTUNITY_STAGES:
                    continue
                if no_answer_evidence(entity_type, row):
                    collector.preserve("B", entity_type, "B_PRESERVE_NO_ANSWER", 1)
                    continue
                # Category A: untouched contacts and ordinary dialing inventory
                ws = work_states.get((entity_type, cid))
                has_work_evidence = any(
                    [
                        cid in call_evidence_ids.get(entity_type, set()),
                        cid in sms_evidence_ids.get(entity_type, set()),
                        cid in event_evidence_ids.get(entity_type, set()),
                        row.get("last_contacted_at") is not None,
                        row.get("last_meaningful_interaction_at") is not None,
                        ws is not None,
                        (entity_type, cid) in history_evidence,
                        int(row.get("no_answer_count") or 0) > 0,
                    ]
                )
                provenance = row.get("list_id") or "__unassigned__"
                collector.dialing_provenance[entity_type][provenance] += 1
                if not has_work_evidence:
                    collector.preserve("A", entity_type, "A_PRESERVE_UNTOUCHED", 1)
                else:
                    collector.preserve(
                        "A", entity_type, "A_PRESERVE_DIALING_INVENTORY", 1
                    )
                collector.cold_inventory["classification_counts"][entity_type] += 1

        # ── Category B evidence counts ──────────────────────────────────────
        no_answer_counts = {
            "buyers_with_no_answer_count": await _count_rows(
                conn,
                """
                SELECT COUNT(*) FROM buyers
                WHERE deleted_at IS NULL
                  AND (no_answer_count > 0 OR list_id = ANY($1::TEXT[]))
                """,
                sorted(NO_ANSWER_LISTS),
            ),
            "agents_with_no_answer_count": await _count_rows(
                conn,
                """
                SELECT COUNT(*) FROM agents
                WHERE deleted_at IS NULL
                  AND (no_answer_count > 0 OR list_id = ANY($1::TEXT[]))
                """,
                sorted(NO_ANSWER_LISTS),
            ),
            "leads_with_no_answer_list_or_work_state": await _count_rows(
                conn,
                """
                SELECT COUNT(*) FROM leads l
                WHERE l.deleted_at IS NULL
                  AND (
                    l.list_id = ANY($1::TEXT[])
                    OR EXISTS (
                        SELECT 1 FROM contact_work_state ws
                        WHERE ws.entity_type = 'lead' AND ws.entity_id = l.id
                          AND ws.no_contact_attempt_count > 0
                    )
                  )
                """,
                sorted(NO_ANSWER_LISTS),
            ),
            "contact_work_state_rows": len(work_states),
            "no_contact_attempt_rows": sum(
                1
                for ws in work_states.values()
                if int(ws.get("no_contact_attempt_count") or 0) > 0
            ),
        }
        collector.preserved["B_evidence"] = no_answer_counts

        # ── Category C: relationship ownership ──────────────────────────────
        for entity_type in ("buyer", "agent"):
            owner_field = relationship_ledger[entity_type]
            for cid, row in sorted(scope_contacts_by_type[entity_type].items()):
                if not relationship_record(entity_type, row):
                    continue
                org_id = row.get("organization_id")
                display = contact_display[entity_type](row)
                current_owner = row.get(owner_field)
                collector.count(
                    "C", entity_type, "C_RELATIONSHIP_IN_SCOPE", 1
                )
                if not current_owner:
                    latest, ledger_issues = latest_ledger_owner(entity_type, cid, org_id)
                    if latest is not None and ledger_issues:
                        collector.add_ambiguity(
                            category="C",
                            record_type=entity_type,
                            record_id=cid,
                            display_name=display,
                            organization_id=org_id,
                            issue_code="missing_relationship_ownership",
                            reasons=[
                                "relationship_status_in_scope_requires_owner",
                                *ledger_issues,
                            ],
                            evidence={
                                "relationship_status": row.get("relationship_status")
                                or row.get("connection_status"),
                                "list_id": row.get("list_id"),
                                "latest_ledger": latest,
                            },
                            suggested_action=(
                                "Management must review the conflicting or "
                                "cross-organization ownership ledger evidence; no "
                                "deterministic owner restoration is proposed."
                            ),
                            priority="high",
                        )
                    elif latest is not None:
                        action = (latest.get("action") or "").lower()
                        candidate = latest.get("new_owner_operator_id")
                        valid, op_issue = _op_review(
                            operators.get(candidate),
                            org_id,
                            domain="relationship",
                        )
                        if action in _RELATIONSHIP_RELEASE_ACTIONS or not candidate:
                            collector.add_ambiguity(
                                category="C",
                                record_type=entity_type,
                                record_id=cid,
                                display_name=display,
                                organization_id=org_id,
                                issue_code="missing_relationship_ownership",
                                reasons=[
                                    "relationship_status_in_scope_requires_owner",
                                    "latest_explicit_ownership_ledger_entry_is_release_or_empty",
                                ],
                                evidence={
                                    "relationship_status": row.get("relationship_status")
                                    or row.get("connection_status"),
                                    "list_id": row.get("list_id"),
                                    "latest_ledger": latest,
                                },
                                suggested_action=(
                                    "Review the relationship owner with management and "
                                    "assign an owner explicitly; the ledger's last action "
                                    "did not leave an owner in place."
                                ),
                                priority="high",
                            )
                        elif valid and proposal_org_issue(org_id):
                            collector.add_ambiguity(
                                category="C",
                                record_type=entity_type,
                                record_id=cid,
                                display_name=display,
                                organization_id=org_id,
                                issue_code="missing_relationship_ownership",
                                reasons=[
                                    "relationship_status_in_scope_requires_owner",
                                    proposal_org_issue(org_id),
                                    f"proposal_organization_rejected:{proposal_org_issue(org_id)}",
                                ],
                                evidence={
                                    "relationship_status": row.get("relationship_status")
                                    or row.get("connection_status"),
                                    "list_id": row.get("list_id"),
                                    "latest_ledger": latest,
                                    "organization_issue": proposal_org_issue(org_id),
                                },
                                suggested_action=(
                                    "Management must review the unapproved or ineligible "
                                    "organization before any deterministic ownership "
                                    "restoration proposal; preserve the record."
                                ),
                                priority="high",
                            )
                        elif valid:
                            collector.add_proposal(
                                category="C",
                                record_type=entity_type,
                                record_id=cid,
                                display_name=display,
                                organization_id=org_id,
                                rule="restore_relationship_owner_from_explicit_ledger",
                                discrepancy="missing_ownership_restorable_from_ledger",
                                field=owner_field,
                                current_value=None,
                                proposed_value=candidate,
                                evidence=[
                                    {
                                        "source_table": "relationship_ownership_history",
                                        "source_id": latest.get("id"),
                                        "action": latest.get("action"),
                                        "new_owner_operator_id": candidate,
                                        "created_at": latest.get("created_at"),
                                        "organization_id": latest.get("organization_id"),
                                    },
                                    {
                                        "source_table": entity_type + "s",
                                        "source_id": cid,
                                        "organization_id": org_id,
                                        "relationship_status": row.get("relationship_status")
                                        or row.get("connection_status"),
                                    },
                                ],
                                reason=(
                                    "Relationship is in Nurture/Active/Dormant scope with "
                                    "no current owner; the latest explicit ownership ledger "
                                    "entry names a valid active same-organization operator."
                                ),
                            )
                        else:
                            collector.add_ambiguity(
                                category="C",
                                record_type=entity_type,
                                record_id=cid,
                                display_name=display,
                                organization_id=org_id,
                                issue_code="missing_relationship_ownership",
                                reasons=[
                                    "relationship_status_in_scope_requires_owner",
                                    f"ledger_candidate_rejected:{op_issue or 'invalid'}",
                                ],
                                evidence={
                                    "relationship_status": row.get("relationship_status")
                                    or row.get("connection_status"),
                                    "list_id": row.get("list_id"),
                                    "latest_ledger": latest,
                                },
                                suggested_action=(
                                    "Management must confirm ownership; the explicit "
                                    "ledger candidate is not a valid active same-org operator."
                                ),
                                priority="high",
                            )
                    else:
                        collector.add_ambiguity(
                            category="C",
                            record_type=entity_type,
                            record_id=cid,
                            display_name=display,
                            organization_id=org_id,
                            issue_code="missing_relationship_ownership",
                            reasons=[
                                "relationship_status_in_scope_requires_owner",
                                *ledger_issues,
                            ],
                            evidence={
                                "relationship_status": row.get("relationship_status")
                                or row.get("connection_status"),
                                "list_id": row.get("list_id"),
                                "acquisition_credit_operator_id": row.get(
                                    "acquired_by_operator_id"
                                ),
                                "executed_assignment_operator_id": row.get(
                                    "assigned_representative_id"
                                ),
                            },
                            suggested_action=(
                                "Assign the relationship owner after management review. "
                                "Activity, notes, list membership, and acquisition credit "
                                "are not ownership evidence and were not used as proposals."
                            ),
                            priority="high",
                        )
                else:
                    valid, op_issue = _op_review(
                        operators.get(current_owner),
                        org_id,
                        domain="relationship",
                    )
                    if not valid:
                        collector.add_ambiguity(
                            category="C",
                            record_type=entity_type,
                            record_id=cid,
                            display_name=display,
                            organization_id=org_id,
                            issue_code="conflicting_relationship_attribution",
                            reasons=[
                                "current_owner_invalid_or_cross_org",
                                op_issue or "invalid_owner",
                            ],
                            evidence={
                                "current_owner_operator_id": current_owner,
                                "relationship_status": row.get("relationship_status")
                                or row.get("connection_status"),
                            },
                            suggested_action=(
                                "Resolve the current owner reference (missing, inactive, "
                                "deleted, or cross-organization) before any reconciliation."
                            ),
                            priority="high",
                        )
                    latest_rows = ownership_history.get((entity_type, cid), [])
                    if latest_rows:
                        latest, ledger_issues = latest_ledger_owner(
                            entity_type, cid, org_id
                        )
                        if latest is not None and ledger_issues:
                            collector.add_ambiguity(
                                category="C",
                                record_type=entity_type,
                                record_id=cid,
                                display_name=display,
                                organization_id=org_id,
                                issue_code="conflicting_ownership_attribution",
                                reasons=ledger_issues,
                                evidence={
                                    "current_owner_operator_id": current_owner,
                                    "latest_ledger": latest,
                                },
                                suggested_action=(
                                    "Management must resolve the conflicting or "
                                    "cross-organization ownership ledger evidence before "
                                    "any reconciliation."
                                ),
                                priority="high",
                            )
                        elif latest is not None:
                            ledger_candidate = latest.get("new_owner_operator_id")
                            outcome = _relationship_ledger_outcome(latest)
                            if outcome[0] == "release":
                                collector.add_ambiguity(
                                    category="C",
                                    record_type=entity_type,
                                    record_id=cid,
                                    display_name=display,
                                    organization_id=org_id,
                                    issue_code="conflicting_ownership_attribution",
                                    reasons=[
                                        "current_owner_contradicts_latest_release_ledger_entry"
                                    ],
                                    evidence={
                                        "current_owner_operator_id": current_owner,
                                        "latest_ledger_new_owner_operator_id": ledger_candidate,
                                        "latest_ledger_action": latest.get("action"),
                                        "latest_ledger_id": latest.get("id"),
                                        "latest_ledger_created_at": latest.get("created_at"),
                                    },
                                    suggested_action=(
                                        "Confirm which owner is authoritative; the explicit "
                                        "ledger's latest action released ownership."
                                    ),
                                    priority="high",
                                )
                            elif ledger_candidate != current_owner:
                                collector.add_ambiguity(
                                    category="C",
                                    record_type=entity_type,
                                    record_id=cid,
                                    display_name=display,
                                    organization_id=org_id,
                                    issue_code="conflicting_ownership_attribution",
                                    reasons=[
                                        "current_owner_differs_from_latest_explicit_ownership_ledger"
                                    ],
                                    evidence={
                                        "current_owner_operator_id": current_owner,
                                        "latest_ledger_new_owner_operator_id": ledger_candidate,
                                        "latest_ledger_id": latest.get("id"),
                                        "latest_ledger_created_at": latest.get("created_at"),
                                    },
                                    suggested_action=(
                                        "Confirm which owner is authoritative; do not infer "
                                        "from activity or acquisition credit."
                                    ),
                                    priority="high",
                                )

        # ── Category D: outstanding obligations ─────────────────────────────
        def evaluate_effective_responsibility(
            candidates: list[tuple[str, str | None]],
            organization_id: str | None,
            *,
            domain: str,
        ) -> tuple[bool, str | None, str | None, str | None]:
            present = [(source, value) for source, value in candidates if value]
            if not present:
                return (
                    False,
                    None,
                    None,
                    "no_canonical_responsibility_operator_reference",
                )
            source, value = present[0]
            valid, issue = _op_review(
                operators.get(value),
                organization_id,
                domain=domain,
            )
            return valid, source, value, issue

        for ob in sorted(open_obligations, key=lambda r: r["id"]):
            collector.preserve("D", "communication_obligation", "D_PRESERVE_OUTSTANDING_OBLIGATION", 1)
            if ob.get("kind") == "callback":
                candidates = [
                    ("assigned_operator_id", ob.get("assigned_operator_id")),
                    (
                        "scheduled_event_assigned_operator_id",
                        ob.get("scheduled_event_assigned_operator_id"),
                    ),
                    (
                        "contact_relationship_operator_id",
                        ob.get("contact_relationship_operator_id"),
                    ),
                ]
            else:
                candidates = [
                    (
                        "conversation_assigned_operator_id",
                        ob.get("conversation_assigned_operator_id"),
                    ),
                    (
                        "contact_relationship_operator_id",
                        ob.get("contact_relationship_operator_id"),
                    ),
                ]
            valid, resp_source, resp_operator, resp_issue = (
                evaluate_effective_responsibility(
                    candidates, ob.get("organization_id"), domain="obligation"
                )
            )
            non_responsible_actors = {
                "created_by_operator_id": ob.get("created_by_operator_id"),
                "scheduled_by_operator_id": ob.get("scheduled_by_operator_id"),
                "assigned_by_operator_id": ob.get("assigned_by_operator_id"),
                "relationship_owner_snapshot_operator_id": ob.get(
                    "relationship_owner_id"
                ),
                "last_attempt_by_operator_id": ob.get("last_attempt_by_operator_id"),
            }
            if not valid:
                collector.add_ambiguity(
                    category="D",
                    record_type="communication_obligation",
                    record_id=ob["id"],
                    display_name=str(
                        ob.get("contact_type") or ob.get("phone_key") or ob["id"]
                    ),
                    organization_id=ob.get("organization_id"),
                    issue_code="outstanding_obligation_missing_responsibility",
                    reasons=[
                        "unresolved_obligation_has_no_valid_effective_responsible_operator",
                        resp_issue or "effective_responsibility_unresolved",
                        *(
                            [f"effective_responsibility_source:{resp_source}"]
                            if resp_source
                            else []
                        ),
                        "recording_or_creating_actors_are_not_responsible",
                    ],
                    evidence={
                        "kind": ob.get("kind"),
                        "state": ob.get("state"),
                        "scheduled_for": ob.get("scheduled_for"),
                        "scheduled_event_id": ob.get("scheduled_event_id"),
                        "attempt_count": ob.get("attempt_count"),
                        "last_attempt_at": ob.get("last_attempt_at"),
                        "last_attempt_scheduled_for": ob.get(
                            "last_attempt_scheduled_for"
                        ),
                        "reopened_count": ob.get("reopened_count"),
                        "first_required_attention_at": ob.get(
                            "first_required_attention_at"
                        ),
                        "source_count": ob.get("source_count"),
                        "contact_type": ob.get("contact_type"),
                        "contact_id": ob.get("contact_id"),
                        "effective_responsibility": {
                            "source": resp_source,
                            "operator_id": resp_operator,
                            "operator_issue": resp_issue,
                        },
                        "non_responsible_actor_references": non_responsible_actors,
                        "deadline_or_state_preserved": True,
                    },
                    suggested_action=(
                        "Preserve the obligation, deadline, attempts and retry state, "
                        "then assign a valid effective responsible operator as part of "
                        "management review. Recording/creating actors are not treated "
                        "as responsible, and the contact is not moved to cold inventory."
                    ),
                    priority="high",
                )
            if ob.get("contact_type") and ob.get("contact_id"):
                collector.cold_inventory["excluded_obligation_contact_ids"].append(
                    ob["contact_id"]
                )

        for commitment in sorted(open_commitments, key=lambda r: r["id"]):
            collector.preserve("D", "sms_conversation_commitment", "D_PRESERVE_OUTSTANDING_OBLIGATION", 1)
            valid, resp_source, resp_operator, resp_issue = (
                evaluate_effective_responsibility(
                    [
                        ("assigned_operator_id", commitment.get("assigned_operator_id")),
                        (
                            "conversation_assigned_operator_id",
                            commitment.get("conversation_assigned_operator_id"),
                        ),
                        (
                            "contact_relationship_operator_id",
                            commitment.get("contact_relationship_operator_id"),
                        ),
                    ],
                    commitment.get("organization_id"),
                    domain="obligation",
                )
            )
            if not valid:
                collector.add_ambiguity(
                    category="D",
                    record_type="sms_conversation_commitment",
                    record_id=commitment["id"],
                    display_name=str(commitment.get("commitment_type") or commitment["id"]),
                    organization_id=commitment.get("organization_id"),
                    issue_code="outstanding_obligation_missing_responsibility",
                    reasons=[
                        "sms_commitment_has_no_valid_effective_responsible_operator",
                        resp_issue or "effective_responsibility_unresolved",
                        *(
                            [f"effective_responsibility_source:{resp_source}"]
                            if resp_source
                            else []
                        ),
                        "recording_or_creating_actors_are_not_responsible",
                    ],
                    evidence={
                        "commitment_type": commitment.get("commitment_type"),
                        "status": commitment.get("status"),
                        "scheduled_for": commitment.get("scheduled_for"),
                        "conversation_id": commitment.get("conversation_id"),
                        "obligation_id": commitment.get("obligation_id"),
                        "event_id": commitment.get("event_id"),
                        "callback_obligation_id": commitment.get(
                            "callback_obligation_id"
                        ),
                        "created_by_operator_id": commitment.get(
                            "created_by_operator_id"
                        ),
                        "effective_responsibility": {
                            "source": resp_source,
                            "operator_id": resp_operator,
                            "operator_issue": resp_issue,
                        },
                        "non_responsible_actor_references": {
                            "created_by_operator_id": commitment.get(
                                "created_by_operator_id"
                            )
                        },
                        "deadline_or_state_preserved": True,
                    },
                    suggested_action=(
                        "Keep the scheduled commitment, deadline and retry state intact "
                        "and assign a valid effective responsible operator during "
                        "management review. Creating actors are not treated as responsible."
                    ),
                    priority="high",
                )
        collector.cold_inventory["excluded_obligation_contact_ids"] = sorted(
            set(collector.cold_inventory["excluded_obligation_contact_ids"])
        )
        collector.preserved["D_obligation_state_counts"] = {
            "open_obligations": len(open_obligations),
            "open_sms_commitments": len(open_commitments),
        }

        # ── Category E: active opportunities and deals ──────────────────────
        deal_rows = await conn.fetch("SELECT * FROM deals ORDER BY id")
        deals = {r["id"]: dict(r) for r in deal_rows}
        deal_resp_rows = await conn.fetch("SELECT * FROM deal_responsibilities ORDER BY id")
        deal_responsibilities: dict[tuple[str, str], dict[str, Any]] = {}
        for r in deal_resp_rows:
            deal_responsibilities[(r["deal_id"], r["department"])] = dict(r)
        deal_resp_history_rows = await conn.fetch(
            """
            SELECT * FROM deal_responsibility_history
            ORDER BY deal_id, department, created_at DESC, id DESC
            """
        )
        deal_resp_history: dict[tuple[str, str], list[dict[str, Any]]] = defaultdict(list)
        for r in deal_resp_history_rows:
            deal_resp_history[(r["deal_id"], r["department"])].append(dict(r))
        deal_handoff_rows = await conn.fetch(
            """
            SELECT * FROM deal_handoffs
            WHERE status IN ('pending', 'offered')
            ORDER BY id
            """
        )
        pending_deal_handoffs: dict[tuple[str, str], list[dict[str, Any]]] = defaultdict(list)
        for r in deal_handoff_rows:
            pending_deal_handoffs[(r["deal_id"], r["department"])].append(dict(r))

        lead_opp_history_rows = await conn.fetch(
            """
            SELECT * FROM lead_opportunity_responsibility_history
            ORDER BY lead_id, created_at DESC, id DESC
            """
        )
        lead_opp_history: dict[str, list[dict[str, Any]]] = defaultdict(list)
        for r in lead_opp_history_rows:
            lead_opp_history[r["lead_id"]].append(dict(r))
        opportunity_handoff_rows = await conn.fetch(
            """
            SELECT * FROM opportunity_handoffs
            WHERE status IN ('pending', 'offered')
            ORDER BY id
            """
        )
        pending_opp_handoffs: dict[str, list[dict[str, Any]]] = defaultdict(list)
        for r in opportunity_handoff_rows:
            pending_opp_handoffs[r["lead_id"]].append(dict(r))

        active_seller_leads: set[str] = set()
        audited_acquisition_leads: set[str] = set()
        _OPPORTUNITY_RELEASE_SOURCES = frozenset({"responsibility_removed"})

        def evaluate_opportunity_history(
            lead_id: str, organization_id: str | None
        ) -> tuple[dict[str, Any] | None, list[str]]:
            history = lead_opp_history.get(lead_id, [])
            if not history:
                return None, ["no_explicit_responsibility_ledger_entry"]
            latest = history[0]
            issues: list[str] = []
            if latest.get("organization_id") != organization_id or latest.get(
                "organization_id"
            ) not in valid_orgs:
                issues.append(
                    "opportunity_ledger_organization_does_not_match_lead_or_is_ineligible"
                )
            same_timestamp = [
                row
                for row in history
                if row.get("created_at") == latest.get("created_at")
            ]
            outcomes: set[tuple[str, str | None]] = set()
            for row in same_timestamp:
                source = (row.get("change_source") or "").lower()
                candidate = row.get("new_operator_id")
                if source in _OPPORTUNITY_RELEASE_SOURCES or not candidate:
                    outcomes.add(("release", None))
                else:
                    outcomes.add(("assign", candidate))
                if row.get("organization_id") != organization_id:
                    issues.append(
                        "opportunity_ledger_same_timestamp_organization_mismatch"
                    )
            if len(outcomes) > 1:
                issues.append(
                    "conflicting_opportunity_ledger_entries_at_same_timestamp"
                )
            return latest, sorted(set(issues))

        def audit_acquisition_responsibility(lead: dict[str, Any]) -> None:
            lead_id = lead["id"]
            org_id = lead.get("organization_id")
            if not in_scope_org(org_id) or lead.get("deleted_at"):
                return
            if lead_id in audited_acquisition_leads:
                return
            audited_acquisition_leads.add(lead_id)
            if lead.get("agent_id"):
                collector.preserve(
                    "E", "lead_opportunity", "E_PRESERVE_AGENT_LINKED_OPPORTUNITY", 1
                )
                explicit_owner = lead.get("opportunity_owner_operator_id")
                if explicit_owner:
                    valid, op_issue = _op_review(
                        operators.get(explicit_owner), org_id, domain="opportunity"
                    )
                    if not valid:
                        collector.add_ambiguity(
                            category="E",
                            record_type="lead_opportunity",
                            record_id=lead_id,
                            display_name=contact_display["lead"](lead),
                            organization_id=org_id,
                            issue_code="acquisition_responsibility_conflict",
                            reasons=[
                                "agent_linked_explicit_opportunity_owner_invalid_or_cross_org",
                                op_issue or "invalid",
                            ],
                            evidence={
                                "agent_id": lead.get("agent_id"),
                                "opportunity_owner_operator_id": explicit_owner,
                                "kanban_stage": lead.get("kanban_stage"),
                                "agent_relationship_owner_not_substituted": True,
                                "acquisition_credit_operator_id": lead.get(
                                    "acquired_by_operator_id"
                                ),
                            },
                            suggested_action=(
                                "Validate the explicit opportunity owner on this "
                                "agent-linked opportunity during management review; "
                                "agent relationship ownership and acquisition credit "
                                "must not be substituted for it."
                            ),
                            priority="high",
                        )
                    if lead.get("opportunity_reassignment_required"):
                        collector.add_ambiguity(
                            category="E",
                            record_type="lead_opportunity",
                            record_id=lead_id,
                            display_name=contact_display["lead"](lead),
                            organization_id=org_id,
                            issue_code="acquisition_responsibility_conflict",
                            reasons=[
                                "opportunity_reassignment_required_contradicts_explicit_owner"
                            ],
                            evidence={
                                "opportunity_owner_operator_id": explicit_owner,
                                "opportunity_reassignment_required": True,
                            },
                            suggested_action=(
                                "Resolve the contradictory reassignment-required state "
                                "before reconciliation."
                            ),
                            priority="high",
                        )
                return
            collector.count("E", "lead_opportunity", "E_SELLER_OPPORTUNITY_IN_SCOPE", 1)
            active_seller_leads.add(lead_id)
            current_owner = lead.get("opportunity_owner_operator_id")
            if current_owner:
                valid, op_issue = _op_review(
                    operators.get(current_owner), org_id, domain="opportunity"
                )
                if not valid:
                    collector.add_ambiguity(
                        category="E",
                        record_type="lead_opportunity",
                        record_id=lead_id,
                        display_name=contact_display["lead"](lead),
                        organization_id=org_id,
                        issue_code="acquisition_responsibility_conflict",
                        reasons=["opportunity_owner_invalid_or_cross_org", op_issue or "invalid"],
                        evidence={
                            "opportunity_owner_operator_id": current_owner,
                            "kanban_stage": lead.get("kanban_stage"),
                        },
                        suggested_action=(
                            "Confirm acquisition responsibility; the recorded opportunity "
                            "owner is invalid, inactive, deleted, or cross-organization."
                        ),
                        priority="high",
                    )
                    return
                if lead.get("opportunity_reassignment_required"):
                    collector.add_ambiguity(
                        category="E",
                        record_type="lead_opportunity",
                        record_id=lead_id,
                        display_name=contact_display["lead"](lead),
                        organization_id=org_id,
                        issue_code="acquisition_responsibility_conflict",
                        reasons=[
                            "opportunity_reassignment_required_contradicts_explicit_owner"
                        ],
                        evidence={
                            "opportunity_owner_operator_id": current_owner,
                            "opportunity_reassignment_required": True,
                        },
                        suggested_action=(
                            "Resolve the contradictory reassignment-required state "
                            "before reconciliation."
                        ),
                        priority="high",
                    )
                latest, ledger_issues = evaluate_opportunity_history(lead_id, org_id)
                if latest is not None:
                    if ledger_issues:
                        collector.add_ambiguity(
                            category="E",
                            record_type="lead_opportunity",
                            record_id=lead_id,
                            display_name=contact_display["lead"](lead),
                            organization_id=org_id,
                            issue_code="acquisition_responsibility_conflict",
                            reasons=ledger_issues,
                            evidence={
                                "opportunity_owner_operator_id": current_owner,
                                "latest_ledger": latest,
                            },
                            suggested_action=(
                                "Resolve the conflicting ownership ledger evidence "
                                "before reconciliation."
                            ),
                            priority="high",
                        )
                    else:
                        candidate = latest.get("new_operator_id")
                        source = (latest.get("change_source") or "").lower()
                        if source in _OPPORTUNITY_RELEASE_SOURCES or not candidate:
                            collector.add_ambiguity(
                                category="E",
                                record_type="lead_opportunity",
                                record_id=lead_id,
                                display_name=contact_display["lead"](lead),
                                organization_id=org_id,
                                issue_code="acquisition_responsibility_conflict",
                                reasons=[
                                    "current_owner_contradicts_latest_release_ledger_entry"
                                ],
                                evidence={
                                    "opportunity_owner_operator_id": current_owner,
                                    "latest_ledger": latest,
                                },
                                suggested_action=(
                                    "Confirm which owner is authoritative; the latest "
                                    "explicit ledger entry released responsibility."
                                ),
                                priority="high",
                            )
                        elif candidate != current_owner:
                            collector.add_ambiguity(
                                category="E",
                                record_type="lead_opportunity",
                                record_id=lead_id,
                                display_name=contact_display["lead"](lead),
                                organization_id=org_id,
                                issue_code="acquisition_responsibility_conflict",
                                reasons=[
                                    "current_owner_differs_from_latest_explicit_opportunity_ledger"
                                ],
                                evidence={
                                    "opportunity_owner_operator_id": current_owner,
                                    "latest_ledger": latest,
                                },
                                suggested_action=(
                                    "Confirm which owner is authoritative before "
                                    "reconciliation."
                                ),
                                priority="high",
                            )
                return
            if lead.get("opportunity_reassignment_required"):
                collector.add_ambiguity(
                    category="E",
                    record_type="lead_opportunity",
                    record_id=lead_id,
                    display_name=contact_display["lead"](lead),
                    organization_id=org_id,
                    issue_code="missing_acquisition_responsibility",
                    reasons=["manual_opportunity_reassignment_required"],
                    evidence={
                        "kanban_stage": lead.get("kanban_stage"),
                        "assigned_representative_id": lead.get("assigned_representative_id"),
                        "opportunity_reassignment_required": True,
                    },
                    suggested_action=(
                        "Management must assign acquisition responsibility; the record is "
                        "flagged as requiring manual reassignment."
                    ),
                    priority="high",
                )
                return
            if lead_id in pending_opp_handoffs:
                collector.add_ambiguity(
                    category="E",
                    record_type="lead_opportunity",
                    record_id=lead_id,
                    display_name=contact_display["lead"](lead),
                    organization_id=org_id,
                    issue_code="acquisition_responsibility_pending_handoff",
                    reasons=[
                        "pending_opportunity_handoff_preserved",
                        "pending_handoff_requires_management_review_not_deterministic_proposal",
                    ],
                    evidence={"pending_handoffs": pending_opp_handoffs[lead_id]},
                    suggested_action=(
                        "Preserve the pending opportunity handoff and follow up on "
                        "acceptance; do not discard the existing handoff responsibility "
                        "or generate a deterministic restoration proposal."
                    ),
                    priority="high",
                )
                return
            assigned_rep = lead.get("assigned_representative_id")
            if assigned_rep:
                valid, op_issue = _op_review(
                    operators.get(assigned_rep), org_id, domain="opportunity"
                )
                if valid:
                    latest, ledger_issues = evaluate_opportunity_history(
                        lead_id, org_id
                    )
                    if latest is not None:
                        if ledger_issues:
                            collector.add_ambiguity(
                                category="E",
                                record_type="lead_opportunity",
                                record_id=lead_id,
                                display_name=contact_display["lead"](lead),
                                organization_id=org_id,
                                issue_code="acquisition_responsibility_conflict",
                                reasons=[
                                    "assigned_representative_contradicts_conflicting_opportunity_ledger",
                                    *ledger_issues,
                                ],
                                evidence={
                                    "assigned_representative_id": assigned_rep,
                                    "latest_ledger": latest,
                                },
                                suggested_action=(
                                    "Resolve the conflicting opportunity responsibility "
                                    "ledger evidence before reconciliation."
                                ),
                                priority="high",
                            )
                            return
                        candidate = latest.get("new_operator_id")
                        source = (latest.get("change_source") or "").lower()
                        if (
                            source in _OPPORTUNITY_RELEASE_SOURCES
                            or not candidate
                            or candidate != assigned_rep
                        ):
                            collector.add_ambiguity(
                                category="E",
                                record_type="lead_opportunity",
                                record_id=lead_id,
                                display_name=contact_display["lead"](lead),
                                organization_id=org_id,
                                issue_code="acquisition_responsibility_conflict",
                                reasons=[
                                    "assigned_representative_contradicts_latest_opportunity_ledger"
                                ],
                                evidence={
                                    "assigned_representative_id": assigned_rep,
                                    "latest_ledger": latest,
                                },
                                suggested_action=(
                                    "Confirm whether the assigned representative or the "
                                    "latest explicit responsibility ledger entry is "
                                    "authoritative before reconciliation."
                                ),
                                priority="high",
                            )
                            return
                    if proposal_org_issue(org_id):
                        collector.add_ambiguity(
                            category="E",
                            record_type="lead_opportunity",
                            record_id=lead_id,
                            display_name=contact_display["lead"](lead),
                            organization_id=org_id,
                            issue_code="missing_acquisition_responsibility",
                            reasons=[
                                "assigned_representative_restoration_requires_approved_organization",
                                proposal_org_issue(org_id),
                            ],
                            evidence={
                                "assigned_representative_id": assigned_rep,
                                "kanban_stage": lead.get("kanban_stage"),
                                "organization_issue": proposal_org_issue(org_id),
                            },
                            suggested_action=(
                                "Management must review the unapproved or ineligible "
                                "organization before any deterministic acquisition "
                                "responsibility proposal; preserve the record."
                            ),
                            priority="high",
                        )
                        return
                    collector.add_proposal(
                        category="E",
                        record_type="lead_opportunity",
                        record_id=lead_id,
                        display_name=contact_display["lead"](lead),
                        organization_id=org_id,
                        rule="assign_opportunity_owner_from_assigned_representative",
                        discrepancy="missing_acquisition_responsibility_derivable",
                        field="opportunity_owner_operator_id",
                        current_value=None,
                        proposed_value=assigned_rep,
                        evidence=[
                            {
                                "source_table": "leads",
                                "source_id": lead_id,
                                "field": "assigned_representative_id",
                                "value": assigned_rep,
                                "agent_id": None,
                            }
                        ],
                        reason=(
                            "Non-agent seller opportunity has an explicit valid "
                            "assigned_representative_id; migration 113 treats explicit "
                            "assignment as current responsibility for seller-track leads."
                        ),
                    )
                else:
                    collector.add_ambiguity(
                        category="E",
                        record_type="lead_opportunity",
                        record_id=lead_id,
                        display_name=contact_display["lead"](lead),
                        organization_id=org_id,
                        issue_code="acquisition_responsibility_conflict",
                        reasons=[
                            "assigned_representative_invalid_or_ineligible",
                            op_issue or "invalid",
                        ],
                        evidence={
                            "assigned_representative_id": assigned_rep,
                            "kanban_stage": lead.get("kanban_stage"),
                        },
                        suggested_action=(
                            "Resolve the assigned representative reference before "
                            "reconciliation; it is not a live eligible opportunity owner."
                        ),
                        priority="high",
                    )
                return
            history = lead_opp_history.get(lead_id, [])
            if history:
                latest, ledger_issues = evaluate_opportunity_history(lead_id, org_id)
                if latest is not None and ledger_issues:
                    collector.add_ambiguity(
                        category="E",
                        record_type="lead_opportunity",
                        record_id=lead_id,
                        display_name=contact_display["lead"](lead),
                        organization_id=org_id,
                        issue_code="missing_acquisition_responsibility",
                        reasons=["opportunity_ledger_evidence_conflict", *ledger_issues],
                        evidence={"latest_ledger": latest},
                        suggested_action=(
                            "Assign acquisition responsibility after management review; "
                            "the ledger evidence conflicts or does not match the lead organization."
                        ),
                        priority="high",
                    )
                    return
                latest = history[0]
                candidate = latest.get("new_operator_id")
                source = (latest.get("change_source") or "").lower()
                if source in _OPPORTUNITY_RELEASE_SOURCES or not candidate:
                    collector.add_ambiguity(
                        category="E",
                        record_type="lead_opportunity",
                        record_id=lead_id,
                        display_name=contact_display["lead"](lead),
                        organization_id=org_id,
                        issue_code="missing_acquisition_responsibility",
                        reasons=["latest_opportunity_ledger_entry_is_release_or_empty"],
                        evidence={"latest_ledger": latest},
                        suggested_action=(
                            "Assign acquisition responsibility after management review; "
                            "the latest ledger entry released responsibility and earlier "
                            "entries must not be resurrected."
                        ),
                        priority="high",
                    )
                    return
                valid, op_issue = _op_review(
                    operators.get(candidate), org_id, domain="opportunity"
                )
                if valid and proposal_org_issue(org_id):
                    collector.add_ambiguity(
                        category="E",
                        record_type="lead_opportunity",
                        record_id=lead_id,
                        display_name=contact_display["lead"](lead),
                        organization_id=org_id,
                        issue_code="missing_acquisition_responsibility",
                        reasons=[
                            "opportunity_ledger_restoration_requires_approved_organization",
                            proposal_org_issue(org_id),
                        ],
                        evidence={
                            "latest_ledger": latest,
                            "organization_issue": proposal_org_issue(org_id),
                        },
                        suggested_action=(
                            "Management must review the unapproved or ineligible "
                            "organization before any deterministic opportunity "
                            "responsibility proposal; preserve the record."
                        ),
                        priority="high",
                    )
                elif valid:
                    collector.add_proposal(
                        category="E",
                        record_type="lead_opportunity",
                        record_id=lead_id,
                        display_name=contact_display["lead"](lead),
                        organization_id=org_id,
                        rule="restore_opportunity_owner_from_explicit_ledger",
                        discrepancy="missing_acquisition_responsibility_restorable_from_ledger",
                        field="opportunity_owner_operator_id",
                        current_value=None,
                        proposed_value=candidate,
                        evidence=[
                            {
                                "source_table": "lead_opportunity_responsibility_history",
                                "source_id": latest.get("id"),
                                "change_source": latest.get("change_source"),
                                "new_operator_id": candidate,
                                "organization_id": latest.get("organization_id"),
                                "created_at": latest.get("created_at"),
                            }
                        ],
                        reason=(
                            "Latest explicit opportunity-responsibility ledger entry "
                            "names a valid active same-organization eligible operator."
                        ),
                    )
                else:
                    collector.add_ambiguity(
                        category="E",
                        record_type="lead_opportunity",
                        record_id=lead_id,
                        display_name=contact_display["lead"](lead),
                        organization_id=org_id,
                        issue_code="missing_acquisition_responsibility",
                        reasons=["opportunity_ledger_candidate_invalid", op_issue or "invalid"],
                        evidence={"latest_ledger": latest},
                        suggested_action=(
                            "Assign acquisition responsibility after management review; "
                            "the ledger candidate cannot be used deterministically."
                        ),
                        priority="high",
                    )
                return
            collector.add_ambiguity(
                category="E",
                record_type="lead_opportunity",
                record_id=lead_id,
                display_name=contact_display["lead"](lead),
                organization_id=org_id,
                issue_code="missing_acquisition_responsibility",
                reasons=[
                    "active_seller_opportunity_missing_opportunity_owner",
                    "no_explicit_responsibility_ledger_or_assigned_representative",
                ],
                evidence={
                    "kanban_stage": lead.get("kanban_stage"),
                    "assigned_representative_id": None,
                    "acquisition_credit_operator_id": lead.get("acquired_by_operator_id"),
                },
                suggested_action=(
                    "Assign acquisition responsibility during management review. "
                    "Acquisition credit and activity were not treated as ownership."
                ),
                priority="high",
            )

        for lid, lead in sorted(leads.items()):
            if lead.get("deleted_at") or not in_scope_org(lead.get("organization_id")):
                continue
            if lead.get("kanban_stage") in ACTIVE_OPPORTUNITY_STAGES:
                audit_acquisition_responsibility(lead)
            elif (
                lead.get("agent_id")
                and lead.get("kanban_stage") == "Agent Listing"
                and not lead.get("opportunity_owner_operator_id")
            ):
                auditor_id = lead["id"]
                if auditor_id not in audited_acquisition_leads:
                    audited_acquisition_leads.add(auditor_id)
                    collector.preserve(
                        "E", "lead_opportunity", "E_PRESERVE_AGENT_LINKED_OPPORTUNITY", 1
                    )
            if lead.get("opportunity_owner_operator_id"):
                # A deal may exist on a lead whose stage moved out of the board
                # stage set; still audit explicit opportunity ownership validity,
                # including explicit ownership on agent-linked opportunities.
                audit_acquisition_responsibility(lead)

        _DEAL_RELEASE_ACTIONS = frozenset(
            {
                "returned",
                "unassigned",
                "removed",
                "released",
                "invalidated",
                "reassignment_required",
            }
        )

        def evaluate_deal_history(
            deal_id: str, department: str, organization_id: str | None
        ) -> tuple[dict[str, Any] | None, list[str]]:
            history = deal_resp_history.get((deal_id, department), [])
            if not history:
                return None, ["no_explicit_responsibility_ledger_entry"]
            latest = history[0]
            issues: list[str] = []
            if latest.get("organization_id") != organization_id or latest.get(
                "organization_id"
            ) not in valid_orgs:
                issues.append(
                    "responsibility_ledger_organization_does_not_match_deal_or_is_ineligible"
                )
            same_timestamp = [
                row
                for row in history
                if row.get("created_at") == latest.get("created_at")
            ]
            outcomes: set[tuple[str, str | None]] = set()
            for row in same_timestamp:
                action = (row.get("action") or "").lower()
                candidate = row.get("new_operator_id")
                if action in _DEAL_RELEASE_ACTIONS or not candidate:
                    outcomes.add(("release", None))
                else:
                    outcomes.add(("assign", candidate))
                if row.get("organization_id") != organization_id:
                    issues.append(
                        "responsibility_ledger_same_timestamp_organization_mismatch"
                    )
            if len(outcomes) > 1:
                issues.append(
                    "conflicting_responsibility_ledger_entries_at_same_timestamp"
                )
            return latest, sorted(set(issues))

        def audit_department_responsibility(
            deal: dict[str, Any], department: str, *, require: bool
        ) -> None:
            if not require:
                return
            deal_id = deal["id"]
            org_id = deal.get("organization_id")
            current = deal_responsibilities.get((deal_id, department))
            operator_id = current.get("operator_id") if current else None
            if operator_id:
                valid, op_issue = _op_review(
                    operators.get(operator_id), org_id, domain=department
                )
                if not valid:
                    collector.add_ambiguity(
                        category="E",
                        record_type="deal",
                        record_id=deal_id,
                        display_name=str(deal.get("id")),
                        organization_id=org_id,
                        issue_code=f"conflicting_{department}_responsibility",
                        reasons=[
                            "responsible_operator_invalid_or_cross_org",
                            op_issue or "invalid",
                        ],
                        evidence={
                            "department": department,
                            "operator_id": operator_id,
                            "stage": deal.get("stage"),
                        },
                        suggested_action=(
                            f"Resolve conflicting {department} responsibility before "
                            "reconciliation; the assigned operator is not valid in-org."
                        ),
                        priority="high",
                    )
                latest, ledger_issues = evaluate_deal_history(
                    deal_id, department, org_id
                )
                if latest is not None:
                    if ledger_issues:
                        collector.add_ambiguity(
                            category="E",
                            record_type="deal",
                            record_id=deal_id,
                            display_name=str(deal.get("id")),
                            organization_id=org_id,
                            issue_code=f"conflicting_{department}_responsibility",
                            reasons=ledger_issues,
                            evidence={
                                "department": department,
                                "operator_id": operator_id,
                                "latest_ledger": latest,
                            },
                            suggested_action=(
                                f"Resolve conflicting {department} responsibility ledger "
                                "evidence before reconciliation."
                            ),
                            priority="high",
                        )
                    else:
                        candidate = latest.get("new_operator_id")
                        action = (latest.get("action") or "").lower()
                        if action in _DEAL_RELEASE_ACTIONS or not candidate:
                            collector.add_ambiguity(
                                category="E",
                                record_type="deal",
                                record_id=deal_id,
                                display_name=str(deal.get("id")),
                                organization_id=org_id,
                                issue_code=f"conflicting_{department}_responsibility",
                                reasons=[
                                    "current_responsibility_contradicts_latest_release_ledger_entry"
                                ],
                                evidence={
                                    "department": department,
                                    "operator_id": operator_id,
                                    "latest_ledger": latest,
                                },
                                suggested_action=(
                                    f"Confirm {department} responsibility; the latest "
                                    "explicit ledger entry returned or removed responsibility."
                                ),
                                priority="high",
                            )
                        elif candidate != operator_id:
                            collector.add_ambiguity(
                                category="E",
                                record_type="deal",
                                record_id=deal_id,
                                display_name=str(deal.get("id")),
                                organization_id=org_id,
                                issue_code=f"conflicting_{department}_responsibility",
                                reasons=[
                                    "current_responsibility_differs_from_latest_explicit_ledger"
                                ],
                                evidence={
                                    "department": department,
                                    "operator_id": operator_id,
                                    "latest_ledger": latest,
                                },
                                suggested_action=(
                                    f"Confirm which {department} responsible operator "
                                    "is authoritative before reconciliation."
                                ),
                                priority="high",
                            )
                return
            pending = pending_deal_handoffs.get((deal_id, department), [])
            if pending:
                collector.add_ambiguity(
                    category="E",
                    record_type="deal",
                    record_id=deal_id,
                    display_name=str(deal.get("id")),
                    organization_id=org_id,
                    issue_code=f"missing_{department}_responsibility_pending_handoff",
                    reasons=["pending_department_handoff_preserved"],
                    evidence={
                        "department": department,
                        "stage": deal.get("stage"),
                        "pending_handoffs": pending,
                    },
                    suggested_action=(
                        f"Preserve the pending {department} handoff and follow up on "
                        "acceptance; do not reassign or clear the responsibility."
                    ),
                    priority="high",
                )
                return
            history = deal_resp_history.get((deal_id, department), [])
            if history:
                latest, ledger_issues = evaluate_deal_history(
                    deal_id, department, org_id
                )
                if latest is not None and ledger_issues:
                    collector.add_ambiguity(
                        category="E",
                        record_type="deal",
                        record_id=deal_id,
                        display_name=str(deal.get("id")),
                        organization_id=org_id,
                        issue_code=f"missing_{department}_responsibility",
                        reasons=["responsibility_ledger_evidence_conflict", *ledger_issues],
                        evidence={
                            "department": department,
                            "latest_ledger": latest,
                        },
                        suggested_action=(
                            f"Assign {department} responsibility during management "
                            "review; the ledger evidence conflicts or does not match "
                            "the deal organization."
                        ),
                        priority="high",
                    )
                    return
                latest = history[0]
                candidate = latest.get("new_operator_id")
                action = (latest.get("action") or "").lower()
                if action in _DEAL_RELEASE_ACTIONS or not candidate:
                    collector.add_ambiguity(
                        category="E",
                        record_type="deal",
                        record_id=deal_id,
                        display_name=str(deal.get("id")),
                        organization_id=org_id,
                        issue_code=f"missing_{department}_responsibility",
                        reasons=[
                            "latest_explicit_responsibility_ledger_entry_is_release_or_empty"
                        ],
                        evidence={
                            "department": department,
                            "latest_ledger": latest,
                        },
                        suggested_action=(
                            f"Assign {department} responsibility during management "
                            "review; the latest ledger entry returned or removed "
                            "responsibility and earlier entries must not be resurrected."
                        ),
                        priority="high",
                    )
                    return
                valid, op_issue = _op_review(
                    operators.get(candidate), org_id, domain=department
                )
                if valid and proposal_org_issue(org_id):
                    collector.add_ambiguity(
                        category="E",
                        record_type="deal",
                        record_id=deal_id,
                        display_name=str(deal.get("id")),
                        organization_id=org_id,
                        issue_code=f"missing_{department}_responsibility",
                        reasons=[
                            f"{department}_restoration_requires_approved_organization",
                            proposal_org_issue(org_id),
                        ],
                        evidence={
                            "department": department,
                            "latest_ledger": latest,
                            "organization_issue": proposal_org_issue(org_id),
                        },
                        suggested_action=(
                            f"Management must review the unapproved or ineligible "
                            f"organization before any deterministic {department} "
                            "responsibility proposal; preserve the record."
                        ),
                        priority="high",
                    )
                elif valid:
                    collector.add_proposal(
                        category="E",
                        record_type="deal",
                        record_id=deal_id,
                        display_name=str(deal.get("id")),
                        organization_id=org_id,
                        rule=f"restore_{department}_responsibility_from_explicit_ledger",
                        discrepancy=f"missing_{department}_responsibility_restorable_from_ledger",
                        field=f"deal_responsibilities.{department}.operator_id",
                        current_value=None,
                        proposed_value=candidate,
                        evidence=[
                            {
                                "source_table": "deal_responsibility_history",
                                "source_id": latest.get("id"),
                                "department": department,
                                "action": latest.get("action"),
                                "new_operator_id": candidate,
                                "organization_id": latest.get("organization_id"),
                                "created_at": latest.get("created_at"),
                            },
                            {
                                "source_table": "deals",
                                "source_id": deal_id,
                                "stage": deal.get("stage"),
                            },
                        ],
                        reason=(
                            f"Active deal is missing {department} responsibility; the "
                            "latest explicit responsibility ledger entry names a valid "
                            "active same-organization eligible operator."
                        ),
                    )
                else:
                    collector.add_ambiguity(
                        category="E",
                        record_type="deal",
                        record_id=deal_id,
                        display_name=str(deal.get("id")),
                        organization_id=org_id,
                        issue_code=f"missing_{department}_responsibility",
                        reasons=[
                            f"active_deal_missing_{department}_responsibility",
                            f"ledger_candidate_rejected:{op_issue or 'invalid'}",
                        ],
                        evidence={
                            "department": department,
                            "latest_ledger": latest,
                        },
                        suggested_action=(
                            f"Assign {department} responsibility during management "
                            "review; the ledger candidate is not a live eligible "
                            "operator for this department."
                        ),
                        priority="high",
                    )
                return
            collector.add_ambiguity(
                category="E",
                record_type="deal",
                record_id=deal_id,
                display_name=str(deal.get("id")),
                organization_id=org_id,
                issue_code=f"missing_{department}_responsibility",
                reasons=[
                    f"active_deal_missing_{department}_responsibility",
                    "no_explicit_valid_responsibility_ledger_entry",
                ],
                evidence={
                    "department": department,
                    "stage": deal.get("stage"),
                    "ready_for_dispositions_at": deal.get("ready_for_dispositions_at"),
                    "closing_coordinator_operator_id": deal.get("closing_coordinator_operator_id"),
                },
                suggested_action=(
                    f"Assign {department} responsibility during management review. "
                    "Other department responsibilities are tracked separately."
                ),
                priority="high",
            )

        for deal_id, deal in sorted(deals.items()):
            if not in_scope_org(deal.get("organization_id")):
                continue
            if deal.get("closed_at") or deal.get("fell_through_at"):
                continue
            if deal.get("stage") not in ACTIVE_DEAL_STAGES:
                continue
            collector.count("E", "deal", "E_ACTIVE_DEAL_IN_SCOPE", 1)
            audit_department_responsibility(deal, "dispositions", require=True)
            tc_required = (
                deal.get("stage") in POST_CONTRACT_DEAL_STAGES
                or bool(deal.get("contract_execution_evidence_type"))
                or bool(deal.get("contract_execution_evidence_document_id"))
                or bool(deal.get("contract_execution_evidence_reference"))
                or bool(deal.get("assignment_execution_evidence_type"))
                or bool(deal.get("assignment_execution_evidence_document_id"))
                or bool(deal.get("closing_target_date"))
            )
            audit_department_responsibility(
                deal, "transaction_coordination", require=tc_required
            )

        # ── Category F: calendar events and follow-ups ──────────────────────
        event_rows = await conn.fetch("SELECT * FROM events ORDER BY id")
        events = {r["id"]: dict(r) for r in event_rows}
        event_history_rows = await conn.fetch(
            """
            SELECT * FROM event_assignment_history
            ORDER BY event_id, assigned_at DESC, id DESC
            """
        )
        event_history: dict[str, list[dict[str, Any]]] = defaultdict(list)
        for r in event_history_rows:
            event_history[r["event_id"]].append(dict(r))

        def evaluate_event_history(
            event_id: str,
        ) -> tuple[dict[str, Any] | None, list[str]]:
            history = event_history.get(event_id, [])
            if not history:
                return None, ["no_event_assignment_history_entry"]
            latest = history[0]
            issues: list[str] = []
            same_timestamp = [
                row
                for row in history
                if row.get("assigned_at") == latest.get("assigned_at")
            ]
            outcomes: set[tuple[str, str | None]] = set()
            for row in same_timestamp:
                candidate = row.get("new_assignee_operator_id")
                if candidate:
                    outcomes.add(("assign", candidate))
                else:
                    outcomes.add(("release", None))
            if len(outcomes) > 1:
                issues.append(
                    "conflicting_event_assignment_history_entries_at_same_timestamp"
                )
            return latest, sorted(issues)

        event_status_counts: dict[str, int] = defaultdict(int)
        for event_id, event in sorted(events.items()):
            org_id = event.get("organization_id")
            if not in_scope_org(org_id):
                continue
            status = event.get("status") or "Unknown"
            event_status_counts[status] += 1
            if event.get("deleted_at"):
                continue
            collector.preserve("F", "event", "F_EVENT_PRESERVED", 1)
            if status != "Pending":
                continue
            collector.count("F", "event", "F_PENDING_EVENT_IN_SCOPE", 1)
            assignee = event.get("assigned_operator_id")
            if assignee:
                valid, op_issue = _op_review(
                    operators.get(assignee), org_id, domain="event"
                )
                if not valid:
                    collector.add_ambiguity(
                        category="F",
                        record_type="event",
                        record_id=event_id,
                        display_name=str(event.get("event_time") or event_id),
                        organization_id=org_id,
                        issue_code="conflicting_event_assignee",
                        reasons=["event_assignee_invalid_or_cross_org", op_issue or "invalid"],
                        evidence={
                            "assigned_operator_id": assignee,
                            "event_time": event.get("event_time"),
                            "status": status,
                        },
                        suggested_action=(
                            "Resolve the event assignee reference before reconciliation; "
                            "keep the scheduled time and completion evidence intact."
                        ),
                        priority="high",
                    )
                latest, ledger_issues = evaluate_event_history(event_id)
                if latest is not None:
                    if ledger_issues:
                        collector.add_ambiguity(
                            category="F",
                            record_type="event",
                            record_id=event_id,
                            display_name=str(event.get("event_time") or event_id),
                            organization_id=org_id,
                            issue_code="conflicting_event_assignee",
                            reasons=ledger_issues,
                            evidence={
                                "assigned_operator_id": assignee,
                                "latest_assignment_history": latest,
                            },
                            suggested_action=(
                                "Resolve conflicting event assignment history before "
                                "reconciliation."
                            ),
                            priority="high",
                        )
                    else:
                        candidate = latest.get("new_assignee_operator_id")
                        if not candidate:
                            collector.add_ambiguity(
                                category="F",
                                record_type="event",
                                record_id=event_id,
                                display_name=str(event.get("event_time") or event_id),
                                organization_id=org_id,
                                issue_code="conflicting_event_assignee",
                                reasons=[
                                    "current_assignee_contradicts_latest_release_history_entry"
                                ],
                                evidence={
                                    "assigned_operator_id": assignee,
                                    "latest_assignment_history": latest,
                                },
                                suggested_action=(
                                    "Confirm the authoritative event assignee; the latest "
                                    "assignment history entry released the assignee."
                                ),
                                priority="high",
                            )
                        elif candidate != assignee:
                            collector.add_ambiguity(
                                category="F",
                                record_type="event",
                                record_id=event_id,
                                display_name=str(event.get("event_time") or event_id),
                                organization_id=org_id,
                                issue_code="conflicting_event_assignee",
                                reasons=[
                                    "current_assignee_differs_from_latest_assignment_history"
                                ],
                                evidence={
                                    "assigned_operator_id": assignee,
                                    "latest_assignment_history": latest,
                                },
                                suggested_action=(
                                    "Confirm which event assignee is authoritative before "
                                    "reconciliation."
                                ),
                                priority="high",
                            )
                continue
            latest, ledger_issues = evaluate_event_history(event_id)
            if latest is not None:
                if ledger_issues:
                    collector.add_ambiguity(
                        category="F",
                        record_type="event",
                        record_id=event_id,
                        display_name=str(event.get("event_time") or event_id),
                        organization_id=org_id,
                        issue_code="missing_event_responsibility",
                        reasons=["event_assignment_history_conflict", *ledger_issues],
                        evidence={
                            "event_time": event.get("event_time"),
                            "latest_assignment_history": latest,
                        },
                        suggested_action=(
                            "Preserve the event and schedule; resolve the conflicting "
                            "assignment history during management review."
                        ),
                        priority="high",
                    )
                    continue
                latest = event_history[event_id][0]
                candidate = latest.get("new_assignee_operator_id")
                if not candidate:
                    collector.add_ambiguity(
                        category="F",
                        record_type="event",
                        record_id=event_id,
                        display_name=str(event.get("event_time") or event_id),
                        organization_id=org_id,
                        issue_code="missing_event_responsibility",
                        reasons=[
                            "latest_explicit_event_assignment_history_is_release_or_empty"
                        ],
                        evidence={
                            "event_time": event.get("event_time"),
                            "latest_assignment_history": latest,
                        },
                        suggested_action=(
                            "Assign an event responsible operator during management "
                            "review; do not resurrect an earlier assignee past the "
                            "authoritative release."
                        ),
                        priority="high",
                    )
                    continue
                valid, op_issue = _op_review(
                    operators.get(candidate), org_id, domain="event"
                )
                if valid and proposal_org_issue(org_id):
                    collector.add_ambiguity(
                        category="F",
                        record_type="event",
                        record_id=event_id,
                        display_name=str(event.get("event_time") or event_id),
                        organization_id=org_id,
                        issue_code="missing_event_responsibility",
                        reasons=[
                            "event_assignment_restoration_requires_approved_organization",
                            proposal_org_issue(org_id),
                        ],
                        evidence={
                            "event_time": event.get("event_time"),
                            "latest_assignment_history": latest,
                            "organization_issue": proposal_org_issue(org_id),
                        },
                        suggested_action=(
                            "Management must review the unapproved or ineligible "
                            "organization before any deterministic event assignee "
                            "restoration proposal; preserve the record."
                        ),
                        priority="high",
                    )
                elif valid:
                    collector.add_proposal(
                        category="F",
                        record_type="event",
                        record_id=event_id,
                        display_name=str(event.get("event_time") or event_id),
                        organization_id=org_id,
                        rule="restore_event_assignee_from_assignment_history",
                        discrepancy="missing_event_responsibility_restorable_from_history",
                        field="assigned_operator_id",
                        current_value=None,
                        proposed_value=candidate,
                        evidence=[
                            {
                                "source_table": "event_assignment_history",
                                "source_id": latest.get("id"),
                                "new_assignee_operator_id": candidate,
                                "assigned_at": latest.get("assigned_at"),
                            },
                            {
                                "source_table": "events",
                                "source_id": event_id,
                                "event_time": event.get("event_time"),
                                "status": status,
                            },
                        ],
                        reason=(
                            "Pending event has no assignee; the latest explicit assignment "
                            "history entry names a valid active same-organization operator."
                        ),
                    )
                else:
                    collector.add_ambiguity(
                        category="F",
                        record_type="event",
                        record_id=event_id,
                        display_name=str(event.get("event_time") or event_id),
                        organization_id=org_id,
                        issue_code="missing_event_responsibility",
                        reasons=[
                            "pending_event_has_no_assigned_operator",
                            f"assignment_history_candidate_rejected:{op_issue or 'invalid'}",
                        ],
                        evidence={
                            "event_time": event.get("event_time"),
                            "event_purpose": event.get("event_purpose"),
                            "latest_assignment_history": latest,
                        },
                        suggested_action=(
                            "Assign a responsible operator for this scheduled event. "
                            "Preserve event_time, assignment history, and completion evidence."
                        ),
                        priority="high",
                    )
                continue
            collector.add_ambiguity(
                category="F",
                record_type="event",
                record_id=event_id,
                display_name=str(event.get("event_time") or event_id),
                organization_id=org_id,
                issue_code="missing_event_responsibility",
                reasons=[
                    "pending_event_has_no_assigned_operator",
                    "no_explicit_valid_assignment_history",
                ],
                evidence={
                    "event_time": event.get("event_time"),
                    "event_purpose": event.get("event_purpose"),
                    "lead_id": event.get("lead_id"),
                    "agent_id": event.get("agent_id"),
                    "buyer_id": event.get("buyer_id"),
                    "created_by_username": event.get("operator_id"),
                    "assigned_by_operator_id": event.get("assigned_by_operator_id"),
                },
                suggested_action=(
                    "Assign a responsible operator for this scheduled event. "
                    "Preserve event_time, assignment history, and completion evidence."
                ),
                priority="high",
            )
        collector.preserved["F_event_status_counts"] = dict(sorted(event_status_counts.items()))
        collector.preserved["F_assignment_history_rows"] = len(event_history_rows)
        collector.preserved["F_completion_evidence_rows"] = sum(
            1
            for e in events.values()
            if e.get("completion_evidence_type") or e.get("completed_at")
        )

        # ── Category G: legacy organization records ─────────────────────────
        async def add_cross_org_ambiguity(
            *,
            record_type: str,
            record_id: str,
            organization_id: str | None,
            reasons: list[str],
            evidence: Any,
            display_name: str | None = None,
            priority: str = "high",
        ) -> None:
            collector.add_ambiguity(
                category="G",
                record_type=record_type,
                record_id=record_id,
                display_name=display_name or record_id,
                organization_id=organization_id,
                issue_code="cross_organization_inconsistency",
                reasons=sorted(set(reasons)),
                evidence=evidence,
                suggested_action=(
                    "Management review must resolve the conflicting organization "
                    "references; do not blanket-assign to the default organization."
                ),
                priority=priority,
            )

        call_log_org_map = {
            r["id"]: {"id": r["id"], "organization_id": r["organization_id"]}
            for r in await conn.fetch("SELECT id, organization_id FROM call_logs")
        }
        sms_conversation_org_map = {
            r["id"]: {"id": r["id"], "organization_id": r["organization_id"]}
            for r in await conn.fetch(
                "SELECT id, organization_id FROM sms_conversations"
            )
        }
        work_allocation_org_map = {
            r["id"]: {"id": r["id"], "organization_id": r["organization_id"]}
            for r in await conn.fetch(
                "SELECT id, organization_id FROM work_allocations"
            )
        }
        obligation_org_map = {
            r["id"]: {"id": r["id"], "organization_id": r["organization_id"]}
            for r in await conn.fetch(
                "SELECT id, organization_id FROM communication_obligations"
            )
        }

        def operator_reference_issues(
            refs: dict[str, str | None],
            target_org: str | None = None,
            *,
            require_proposal_eligible: bool = True,
        ) -> tuple[list[str], dict[str, str | None]]:
            issues: list[str] = []
            resolved: dict[str, str | None] = {}
            for label, op_id in refs.items():
                if not op_id:
                    continue
                op = operators.get(op_id)
                if op is None:
                    issues.append(f"{label}_operator_record_missing")
                    resolved[label] = None
                    continue
                op_org = op.get("organization_id")
                resolved[label] = op_org
                if not op_org:
                    issues.append(f"{label}_operator_organization_unresolved")
                    continue
                if op_org in excluded_orgs:
                    issues.append(f"{label}_operator_in_excluded_scope")
                    continue
                if op_org not in orgs:
                    issues.append(f"{label}_operator_organization_record_missing")
                    continue
                if require_proposal_eligible and op_org not in proposal_orgs:
                    issues.append(
                        f"{label}_operator_organization_not_approved_for_restoration_proposal"
                    )
                    continue
                if target_org is not None and op_org != target_org:
                    issues.append(f"{label}_operator_belongs_to_other_organization")
            return sorted(set(issues)), resolved

        def parent_reference_issues(
            links: list[tuple],
            target_org: str | None = None,
            *,
            require_proposal_eligible: bool = True,
            allow_shared_null_keys: frozenset[str] = frozenset(),
        ) -> tuple[list[str], dict[str, str | None]]:
            issues: list[str] = []
            resolved: dict[str, str | None] = {}
            for link in links:
                if len(link) == 4:
                    label, parent_id, parent_map, parent_key = link
                else:
                    label, parent_id, parent_map = link
                    parent_key = ""
                if not parent_id:
                    continue
                parent = parent_map.get(parent_id)
                if parent is None:
                    issues.append(f"{label}_record_missing")
                    resolved[label] = None
                    continue
                parent_org = parent.get("organization_id")
                resolved[label] = parent_org
                if not parent_org:
                    if parent_key in allow_shared_null_keys:
                        continue
                    issues.append(f"{label}_organization_unresolved")
                    continue
                if parent_org in excluded_orgs:
                    issues.append(f"{label}_in_excluded_scope")
                    continue
                if parent_org not in orgs:
                    issues.append(f"{label}_organization_record_missing")
                    continue
                if require_proposal_eligible and parent_org not in proposal_orgs:
                    issues.append(
                        f"{label}_organization_not_approved_for_restoration_proposal"
                    )
                    continue
                if target_org is not None and parent_org != target_org:
                    issues.append(f"{label}_belongs_to_other_organization")
            return sorted(set(issues)), resolved

        def label_operator_role_issues(
            issues: list[str],
            refs: dict[str, str | None],
            roles: dict[str, str],
        ) -> list[str]:
            labeled: list[str] = []
            for issue in issues:
                field = next(
                    (name for name in refs if issue.startswith(f"{name}_")), None
                )
                role = (
                    roles.get(field, "historical_recording_actor")
                    if field
                    else "operator_reference"
                )
                labeled.append(f"{role}:{issue}")
            return sorted(set(labeled))

        # Orphan organization references on core tables.
        for table in (
            "operators",
            "buyers",
            "agents",
            "leads",
            "events",
            "campaign_lists",
            "campaign_memberships",
            "communication_obligations",
            "contact_work_state",
            "work_allocations",
            "relationship_ownership_history",
            "relationship_status_history",
            "contact_acquisition_events",
            "relationship_contributions",
            "contact_meaningful_interactions",
            "contact_reservations",
            "call_logs",
            "documents",
            "sms_conversations",
            "sms_conversation_commitments",
            "deals",
            "deal_responsibilities",
            "deal_handoffs",
            "deal_tasks",
            "lead_opportunity_responsibility_history",
            "opportunity_handoffs",
            "buyer_qualification_history",
            "report_subscriptions",
            "expense_items",
            "communication_suppressions",
            "communication_consents",
            "communication_obligation_events",
            "governance_audit_log",
            "deal_receipts",
            "deal_events",
            "deal_handoff_events",
            "deal_task_events",
            "deal_collaborators",
            "deal_assignment_agreements",
            "deal_buyer_engagements",
            "deal_readiness_items",
            "deal_marketing_cycles",
            "event_reschedule_history",
        ):
            # nosemgrep: python.lang.security.audit.sqli.asyncpg-sqli.asyncpg-sqli
            rows = await conn.fetch(
                f"""
                SELECT t.* FROM "{table}" t
                WHERE t.organization_id IS NOT NULL
                  AND NOT EXISTS (SELECT 1 FROM organizations o WHERE o.id = t.organization_id)
                """
            )
            for row in sorted(
                (dict(r) for r in rows),
                key=lambda r: _row_identifier(table, r),
            ):
                r = row
                record_key = _row_identifier(table, r)
                collector.add_ambiguity(
                    category="G",
                    record_type=table,
                    record_id=record_key,
                    display_name=_display_name(r, table=table),
                    organization_id=r.get("organization_id"),
                    issue_code="orphaned_organization_reference",
                    reasons=[
                        "organization_id_references_missing_organization_record",
                    ],
                    evidence={
                        "organization_id": r.get("organization_id"),
                        "row_primary_id": record_key,
                    },
                    suggested_action=(
                        "Management must determine the authoritative organization "
                        "from source records; do not assign the default organization."
                    ),
                    priority="medium",
                )

        # Unapproved organizations remain for management review.
        for org_id, org in sorted(orgs.items()):
            if org_id in excluded_orgs:
                continue
            if not org.get("is_approved"):
                counts = {
                    "operators": sum(
                        1 for op in operators.values() if op.get("organization_id") == org_id
                    ),
                    "buyers": sum(
                        1 for r in buyers.values() if r.get("organization_id") == org_id
                    ),
                    "agents": sum(
                        1 for r in agents.values() if r.get("organization_id") == org_id
                    ),
                    "leads": sum(
                        1 for r in leads.values() if r.get("organization_id") == org_id
                    ),
                }
                collector.add_ambiguity(
                    category="G",
                    record_type="organization",
                    record_id=org_id,
                    display_name=str(org.get("name") or org_id),
                    organization_id=org_id,
                    issue_code="unapproved_organization",
                    reasons=[
                        "organization_is_not_approved",
                        "public_signup_approval_lifecycle_not_supported",
                    ],
                    evidence={"is_approved": 0, "is_demo": bool(org.get("is_demo")), **counts},
                    suggested_action=(
                        "Business owners must decide whether to retain, approve, or "
                        "isolate this organization; no automatic approval is proposed."
                    ),
                    priority="medium",
                )

        # Shared system campaign lists (intentional shared records).
        shared_system_list_ids: list[str] = []
        for list_id, row in sorted(
            ((r["id"], dict(r)) for r in await conn.fetch("SELECT * FROM campaign_lists ORDER BY id"))
        ):
            org_id = row.get("organization_id")
            if org_id in excluded_orgs:
                continue
            if org_id is None:
                if list_id in SYSTEM_LIST_IDS_SET:
                    shared_system_list_ids.append(list_id)
                    collector.preserve(
                        "G", "campaign_list", "G_PRESERVE_SHARED_SYSTEM_LIST", 1
                    )
                else:
                    collector.add_ambiguity(
                        category="G",
                        record_type="campaign_list",
                        record_id=list_id,
                        display_name=str(row.get("name") or list_id),
                        organization_id=None,
                        issue_code="unexplained_null_organization",
                        reasons=["campaign_list_has_null_organization_and_is_not_system_list"],
                        evidence={
                            "list_type": row.get("list_type"),
                            "campaign_role": row.get("campaign_role"),
                            "created_at": row.get("created_at"),
                            "deleted_at": row.get("deleted_at"),
                        },
                        suggested_action=(
                            "Confirm whether this was an intentional shared campaign. "
                            "Never blanket-assign it to the default organization."
                        ),
                        priority="medium",
                    )
        collector.intentional_shared["shared_system_list_ids"] = sorted(
            shared_system_list_ids
        )

        # Confirmed public shared-pool buyers vs ambiguous NULL-org buyers.
        confirmed_public_buyer_ids: list[str] = []
        for buyer_id, row in sorted(buyers.items()):
            org_id = row.get("organization_id")
            if org_id is not None:
                continue
            is_confirmed_public = (
                row.get("source") == "public_form"
                and row.get("acquisition_method") == "website_registration"
                and not row.get("acquired_by_operator_id")
                and not row.get("origin_lead_id")
            )
            if is_confirmed_public:
                confirmed_public_buyer_ids.append(buyer_id)
                collector.preserve(
                    "G", "buyer", "G_PRESERVE_CONFIRMED_PUBLIC_BUYER", 1
                )
            else:
                collector.add_ambiguity(
                    category="G",
                    record_type="buyer",
                    record_id=buyer_id,
                    display_name=_display_name(row, table="buyers"),
                    organization_id=None,
                    issue_code="ambiguous_null_organization",
                    reasons=[
                        "buyer_has_null_organization_without_confirmed_public_signup_provenance",
                    ],
                    evidence={
                        "source": row.get("source"),
                        "acquisition_method": row.get("acquisition_method"),
                        "acquisition_source": row.get("acquisition_source"),
                        "acquired_by_operator_id": row.get("acquired_by_operator_id"),
                        "origin_lead_id": row.get("origin_lead_id"),
                        "list_id": row.get("list_id"),
                        "deleted_at": row.get("deleted_at"),
                    },
                    suggested_action=(
                        "Management must confirm whether this is shared-pool inventory "
                        "or a legacy record missing its organization. Public signup "
                        "provenance was not confirmed; no default-org assignment proposed."
                    ),
                    priority="medium",
                )
        collector.intentional_shared["confirmed_public_buyer_ids"] = sorted(
            confirmed_public_buyer_ids
        )

        for agent_id, row in sorted(agents.items()):
            if row.get("organization_id") is not None:
                continue
            collector.add_ambiguity(
                category="G",
                record_type="agent",
                record_id=agent_id,
                display_name=_display_name(row, table="agents"),
                organization_id=None,
                issue_code="unexplained_null_organization",
                reasons=["agent_has_null_organization_with_no_authoritative_parent"],
                evidence={
                    "source": row.get("source"),
                    "list_id": row.get("list_id"),
                    "owner_operator_id": row.get("owner_operator_id"),
                    "deleted_at": row.get("deleted_at"),
                },
                suggested_action=(
                    "Management must identify the owning organization from source "
                    "evidence; list membership and activity are not authoritative."
                ),
                priority="medium",
            )

        for lead_id, row in sorted(leads.items()):
            if row.get("organization_id") is not None:
                continue
            collector.add_ambiguity(
                category="G",
                record_type="lead",
                record_id=lead_id,
                display_name=contact_display["lead"](row),
                organization_id=None,
                issue_code="unexplained_null_organization",
                reasons=["lead_has_null_organization_with_no_authoritative_parent"],
                evidence={
                    "list_id": row.get("list_id"),
                    "kanban_stage": row.get("kanban_stage"),
                    "agent_id": row.get("agent_id"),
                    "deleted_at": row.get("deleted_at"),
                },
                suggested_action=(
                    "Management must identify the owning organization from source "
                    "evidence; list membership and activity are not authoritative."
                ),
                priority="medium",
            )

        for op_id, row in sorted(operators.items()):
            if row.get("organization_id") is not None:
                continue
            collector.add_ambiguity(
                category="G",
                record_type="operator",
                record_id=op_id,
                display_name=str(row.get("username") or op_id),
                organization_id=None,
                issue_code="unexplained_null_organization",
                reasons=["operator_has_null_organization"],
                evidence={
                    "username": row.get("username"),
                    "role": row.get("role"),
                    "is_active": bool(row.get("is_active")),
                    "deleted_at": row.get("deleted_at"),
                },
                suggested_action=(
                    "Management must confirm the operator's organization and whether "
                    "the account should remain active."
                ),
                priority="high" if row.get("role") == "admin" else "medium",
            )

        # Events: deterministic org derivation only from consistent,
        # organization-matched, eligible references.
        _EVENT_OPERATOR_REF_COLUMNS = (
            "assigned_operator_id",
            "assigned_by_operator_id",
            "completed_by_operator_id",
            "booked_by_operator_id",
            "conducted_by_operator_id",
            "no_show_by_operator_id",
        )
        for event_id, event in sorted(events.items()):
            org_id = event.get("organization_id")
            if org_id in excluded_orgs:
                continue
            linked_orgs: dict[str, str | None] = {}
            missing_linked: list[str] = []
            for kind, table in (("lead", leads), ("agent", agents), ("buyer", buyers)):
                linked_id = event.get(f"{kind}_id") if kind != "agent" else event.get("agent_id")
                if not linked_id:
                    continue
                linked_row = table.get(linked_id)
                if linked_row is None:
                    linked_orgs[kind] = None
                    missing_linked.append(f"event_linked_{kind}_record_missing")
                else:
                    linked_orgs[kind] = linked_row.get("organization_id")
            non_null_linked = {
                kind: value
                for kind, value in linked_orgs.items()
                if value is not None
            }
            if org_id is not None:
                if org_id not in valid_orgs:
                    continue
                if missing_linked:
                    collector.add_ambiguity(
                        category="G",
                        record_type="event",
                        record_id=event_id,
                        display_name=str(event.get("event_time") or event_id),
                        organization_id=org_id,
                        issue_code="orphaned_record_reference",
                        reasons=missing_linked,
                        evidence={
                            "event_organization_id": org_id,
                            "linked_contacts": linked_orgs,
                        },
                        suggested_action=(
                            "Preserve the event; resolve the missing linked contact "
                            "reference during management review."
                        ),
                        priority="medium",
                    )
                for kind, linked_org in sorted(non_null_linked.items()):
                    if linked_org in excluded_orgs or (
                        linked_org in valid_orgs and linked_org != org_id
                    ):
                        await add_cross_org_ambiguity(
                            record_type="event",
                            record_id=event_id,
                            display_name=str(event.get("event_time") or event_id),
                            organization_id=org_id,
                            reasons=[
                                f"event_organization_differs_from_linked_{kind}_organization",
                                *(
                                    [f"event_linked_{kind}_in_excluded_scope"]
                                    if linked_org in excluded_orgs
                                    else []
                                ),
                            ],
                            evidence={
                                "event_organization_id": org_id,
                                "linked_contact_type": kind,
                                "linked_contact_organization_id": linked_org,
                            },
                        )
                        break
                continue

            linked_issue_reasons: list[str] = list(missing_linked)
            for kind, linked_org in sorted(linked_orgs.items()):
                if linked_org is None:
                    if not any(reason.endswith(f"linked_{kind}_record_missing") for reason in linked_issue_reasons):
                        linked_issue_reasons.append(
                            f"event_linked_{kind}_organization_unresolved"
                        )
                elif linked_org in excluded_orgs:
                    linked_issue_reasons.append(
                        f"event_linked_{kind}_in_excluded_scope"
                    )
                elif linked_org not in orgs:
                    linked_issue_reasons.append(
                        f"event_linked_{kind}_organization_record_missing"
                    )
                elif linked_org not in proposal_orgs:
                    linked_issue_reasons.append(
                        f"event_linked_{kind}_organization_not_approved_for_restoration_proposal"
                    )
            existing_linked_orgs = {
                value
                for value in linked_orgs.values()
                if value in orgs and value in valid_orgs
            }
            operator_refs = {
                column: event.get(column)
                for column in _EVENT_OPERATOR_REF_COLUMNS
                if event.get(column)
            }
            parent_links = [
                (
                    "event_source_call_log",
                    event.get("source_call_log_id"),
                    call_log_org_map,
                )
            ]
            if not linked_orgs and not missing_linked:
                collector.add_ambiguity(
                    category="G",
                    record_type="event",
                    record_id=event_id,
                    display_name=str(event.get("event_time") or event_id),
                    organization_id=None,
                    issue_code="unexplained_null_organization",
                    reasons=["event_has_null_organization_and_no_linked_contact"],
                    evidence={
                        "event_time": event.get("event_time"),
                        "status": event.get("status"),
                    },
                    suggested_action=(
                        "Identify the organization from source calendar/scheduling "
                        "records; do not infer from activity notes."
                    ),
                    priority="medium",
                )
            elif len(existing_linked_orgs) > 1:
                await add_cross_org_ambiguity(
                    record_type="event",
                    record_id=event_id,
                    display_name=str(event.get("event_time") or event_id),
                    organization_id=None,
                    reasons=[
                        "event_linked_contacts_do_not_consistently_identify_organization",
                        *linked_issue_reasons,
                    ],
                    evidence={
                        "linked_contacts": linked_orgs,
                        "event_time": event.get("event_time"),
                    },
                    priority="medium",
                )
            elif len(existing_linked_orgs) == 1 and not linked_issue_reasons:
                target_org = next(iter(existing_linked_orgs))
                op_issues, resolved_operators = operator_reference_issues(
                    operator_refs, target_org
                )
                parent_issues, resolved_parents = parent_reference_issues(
                    parent_links, target_org
                )
                if op_issues or parent_issues:
                    collector.add_ambiguity(
                        category="G",
                        record_type="event",
                        record_id=event_id,
                        display_name=str(event.get("event_time") or event_id),
                        organization_id=None,
                        issue_code="ambiguous_null_organization",
                        reasons=[
                            "event_explicit_reference_conflicts_with_linked_contact_organization",
                            *op_issues,
                            *parent_issues,
                        ],
                        evidence={
                            "linked_contacts": linked_orgs,
                            "operator_references": operator_refs,
                            "operator_reference_organizations": resolved_operators,
                            "parent_references": resolved_parents,
                            "event_time": event.get("event_time"),
                        },
                        suggested_action=(
                            "Resolve the event's explicit operator, parent and linked "
                            "contact references during management review; no "
                            "deterministic organization derivation is safe."
                        ),
                        priority="medium",
                    )
                else:
                    collector.add_proposal(
                        category="G",
                        record_type="event",
                        record_id=event_id,
                        display_name=str(event.get("event_time") or event_id),
                        organization_id=None,
                        rule="derive_event_organization_from_linked_contact",
                        discrepancy="unexplained_null_organization_derivable",
                        field="organization_id",
                        current_value=None,
                        proposed_value=target_org,
                        evidence=[
                            {
                                "linked_contacts": linked_orgs,
                                "operator_references": operator_refs,
                                "operator_reference_organizations": resolved_operators,
                                "parent_references": resolved_parents,
                                "event_time": event.get("event_time"),
                                "status": event.get("status"),
                            }
                        ],
                        reason=(
                            "Event has NULL organization but every linked contact, "
                            "explicit operator reference and parent reference is "
                            "consistent with the same approved organization."
                        ),
                    )
            else:
                collector.add_ambiguity(
                    category="G",
                    record_type="event",
                    record_id=event_id,
                    display_name=str(event.get("event_time") or event_id),
                    organization_id=None,
                    issue_code="ambiguous_null_organization",
                    reasons=[
                        "event_linked_contacts_do_not_consistently_identify_organization",
                        *linked_issue_reasons,
                    ],
                    evidence={
                        "linked_contacts": linked_orgs,
                        "event_time": event.get("event_time"),
                    },
                    suggested_action=(
                        "Resolve the event's organization by checking the linked "
                        "contacts and calendar; no deterministic derivation is safe."
                    ),
                    priority="medium",
                )

        # Campaign memberships: org consistency and deterministic NULL derivation.
        def entity_org(entity_type: str, entity_id: str) -> tuple[dict[str, Any] | None, str | None]:
            table = contacts_by_type.get(entity_type)
            if not table:
                return None, None
            row = table.get(entity_id)
            if not row:
                return None, None
            return row, row.get("organization_id")

        list_rows_all = await conn.fetch("SELECT * FROM campaign_lists")
        campaign_lists_map = {r["id"]: dict(r) for r in list_rows_all}
        membership_rows_all = await conn.fetch(
            "SELECT * FROM campaign_memberships ORDER BY id"
        )
        for r in membership_rows_all:
            m = dict(r)
            cm_org = m.get("organization_id")
            if cm_org in excluded_orgs:
                continue
            list_row = campaign_lists_map.get(m.get("campaign_list_id"))
            list_org = list_row.get("organization_id") if list_row else None
            entity_row, ent_org = entity_org(m.get("entity_type"), m.get("entity_id"))
            if list_row is None:
                collector.add_ambiguity(
                    category="G",
                    record_type="campaign_membership",
                    record_id=m["id"],
                    display_name=m["id"],
                    organization_id=cm_org,
                    issue_code="orphaned_campaign_membership",
                    reasons=["campaign_membership_references_missing_campaign_list"],
                    evidence={
                        "campaign_list_id": m.get("campaign_list_id"),
                        "entity_type": m.get("entity_type"),
                        "entity_id": m.get("entity_id"),
                    },
                    suggested_action=(
                        "Determine whether this membership references a retired list "
                        "or corrupt key; preserve history until reviewed."
                    ),
                    priority="medium",
                )
                continue
            if entity_row is None:
                collector.add_ambiguity(
                    category="G",
                    record_type="campaign_membership",
                    record_id=m["id"],
                    display_name=m["id"],
                    organization_id=cm_org,
                    issue_code="orphaned_campaign_membership",
                    reasons=["campaign_membership_references_missing_contact"],
                    evidence={
                        "campaign_list_id": m.get("campaign_list_id"),
                        "entity_type": m.get("entity_type"),
                        "entity_id": m.get("entity_id"),
                    },
                    suggested_action=(
                        "Determine whether this membership references a deleted or "
                        "corrupt contact; preserve history until reviewed."
                    ),
                    priority="medium",
                )
                continue
            membership_operator_refs = {
                "added_by_operator_id": m.get("added_by_operator_id"),
                "removed_by_operator_id": m.get("removed_by_operator_id"),
            }
            op_issues, resolved_ops = operator_reference_issues(
                membership_operator_refs, cm_org or ent_org or list_org
            )
            if cm_org is not None:
                if cm_org not in valid_orgs:
                    continue
                non_null_orgs = {
                    k: v
                    for k, v in (
                        ("membership", cm_org),
                        ("campaign_list", list_org),
                        ("contact", ent_org),
                    )
                    if v
                }
                for label, op_org in resolved_ops.items():
                    if op_org:
                        non_null_orgs[label] = op_org
                if (
                    len(set(non_null_orgs.values())) > 1
                    or any(v in excluded_orgs for v in non_null_orgs.values())
                ):
                    await add_cross_org_ambiguity(
                        record_type="campaign_membership",
                        record_id=m["id"],
                        display_name=m["id"],
                        organization_id=cm_org,
                        reasons=[
                            "campaign_membership_organization_references_disagree",
                            *(
                                ["campaign_membership_cross_sandbox_reference"]
                                if any(
                                    v in excluded_orgs
                                    for v in non_null_orgs.values()
                                )
                                else []
                            ),
                            *[f"{k}_org={v}" for k, v in sorted(non_null_orgs.items())],
                        ],
                        evidence={
                            "membership_id": m["id"],
                            "organization_references": non_null_orgs,
                            "campaign_list_id": m.get("campaign_list_id"),
                            "entity_type": m.get("entity_type"),
                            "entity_id": m.get("entity_id"),
                            "operator_references": membership_operator_refs,
                            "operator_reference_organizations": resolved_ops,
                        },
                    )
                    continue
                continue
            # NULL organization membership
            null_issue_reasons: list[str] = []
            for label, ref_org in (
                ("campaign_list", list_org),
                ("contact", ent_org),
            ):
                if ref_org is None:
                    null_issue_reasons.append(
                        f"campaign_membership_{label}_organization_unresolved"
                    )
                elif ref_org in excluded_orgs:
                    null_issue_reasons.append(
                        f"campaign_membership_{label}_in_excluded_scope"
                    )
                elif ref_org not in orgs:
                    null_issue_reasons.append(
                        f"campaign_membership_{label}_organization_record_missing"
                    )
                elif ref_org not in proposal_orgs:
                    null_issue_reasons.append(
                        f"campaign_membership_{label}_organization_not_approved_for_restoration_proposal"
                    )
            reference_orgs = {
                v for v in (list_org, ent_org) if v in orgs and v in valid_orgs
            }
            reference_orgs.update(
                v for v in resolved_ops.values() if v in orgs and v in valid_orgs
            )
            if len(reference_orgs) > 1:
                await add_cross_org_ambiguity(
                    record_type="campaign_membership",
                    record_id=m["id"],
                    display_name=m["id"],
                    organization_id=None,
                    reasons=[
                        "campaign_membership_organization_references_disagree",
                        *null_issue_reasons,
                        *op_issues,
                    ],
                    evidence={
                        "membership_id": m["id"],
                        "campaign_list_id": m.get("campaign_list_id"),
                        "entity_type": m.get("entity_type"),
                        "entity_id": m.get("entity_id"),
                        "contact_organization_id": ent_org,
                        "campaign_list_organization_id": list_org,
                        "operator_references": membership_operator_refs,
                        "operator_reference_organizations": resolved_ops,
                    },
                )
            elif (
                ent_org
                and list_org
                and ent_org == list_org
                and ent_org in proposal_orgs
                and not null_issue_reasons
                and not op_issues
            ):
                collector.add_proposal(
                    category="G",
                    record_type="campaign_membership",
                    record_id=m["id"],
                    display_name=m["id"],
                    organization_id=ent_org,
                    rule="derive_membership_organization_from_contact_and_list",
                    discrepancy="unexplained_null_organization_derivable",
                    field="organization_id",
                    current_value=None,
                    proposed_value=ent_org,
                    evidence=[
                        {
                            "source_table": "campaign_memberships",
                            "source_id": m["id"],
                            "contact_organization_id": ent_org,
                            "campaign_list_id": m.get("campaign_list_id"),
                            "campaign_list_organization_id": list_org,
                            "operator_references": membership_operator_refs,
                            "operator_reference_organizations": resolved_ops,
                        }
                    ],
                    reason=(
                        "Membership has NULL organization; the linked contact, campaign "
                        "list and explicit operator references consistently belong to "
                        "one approved organization."
                    ),
                )
            else:
                collector.add_ambiguity(
                    category="G",
                    record_type="campaign_membership",
                    record_id=m["id"],
                    display_name=m["id"],
                    organization_id=None,
                    issue_code="ambiguous_null_organization",
                    reasons=sorted(
                        {
                            "campaign_membership_has_null_organization_without_consistent_contact_and_list_org",
                            *null_issue_reasons,
                            *op_issues,
                        }
                    ),
                    evidence={
                        "contact_type": m.get("entity_type"),
                        "contact_id": m.get("entity_id"),
                        "contact_organization_id": ent_org,
                        "campaign_list_id": m.get("campaign_list_id"),
                        "campaign_list_organization_id": list_org,
                        "operator_references": membership_operator_refs,
                        "operator_reference_organizations": resolved_ops,
                    },
                    suggested_action=(
                        "Management must confirm the membership organization from "
                        "source campaign evidence; no blanket assignment proposed."
                    ),
                    priority="medium",
                )

        # Generic contact-linked legacy records: NULL derivation / cross-org / orphan.
        parent_reference_maps = {
            "campaign_list": campaign_lists_map,
            "call_log": call_log_org_map,
            "event": events,
            "sms_conversation": sms_conversation_org_map,
            "work_allocation": work_allocation_org_map,
            "communication_obligation": obligation_org_map,
        }

        async def audit_contact_linked_table(
            *,
            table: str,
            entity_type_column: str | None = None,
            entity_id_column: str | None = None,
            entity_type_aliases: dict[str, str] | None = None,
            contact_links: tuple[tuple[str, str], ...] = (),
            operator_links: tuple[str, ...] = (),
            effective_operator_links: tuple[str, ...] = (),
            parent_links: tuple[tuple[str, str, str], ...] = (),
            intentional_shared_child: bool = False,
        ) -> None:
            # nosemgrep: python.lang.security.audit.sqli.asyncpg-sqli.asyncpg-sqli
            rows = await conn.fetch(f'SELECT * FROM "{table}"')
            for row in sorted(
                (dict(r) for r in rows),
                key=lambda r: _row_identifier(table, r),
            ):
                record_id = _row_identifier(table, row)
                org_id = row.get("organization_id")
                if org_id in excluded_orgs:
                    continue
                related: list[tuple[str, str, dict[str, Any]]] = []
                missing_link_reasons: list[str] = []
                raw_entity_type: str | None = None
                if entity_type_column and entity_id_column:
                    raw_entity_type = row.get(entity_type_column)
                    etype = (
                        (entity_type_aliases or {}).get(raw_entity_type, raw_entity_type)
                        if raw_entity_type
                        else raw_entity_type
                    )
                    eid = row.get(entity_id_column)
                    if etype in contacts_by_type and eid:
                        contact = contacts_by_type[etype].get(eid)
                        if contact is None:
                            collector.add_ambiguity(
                                category="G",
                                record_type=table,
                                record_id=str(record_id),
                                display_name=_display_name(row, table=table),
                                organization_id=org_id,
                                issue_code="orphaned_record_reference",
                                reasons=["record_references_missing_contact"],
                                evidence={
                                    "contact_type": etype,
                                    "contact_type_raw": raw_entity_type,
                                    "contact_id": eid,
                                },
                                suggested_action=(
                                    "Check whether the contact was permanently deleted "
                                    "or the identifier corrupted; preserve the row until reviewed."
                                ),
                                priority="low",
                            )
                            if org_id is None:
                                continue
                        else:
                            related.append((etype, eid, contact))
                for kind, col in contact_links:
                    eid = row.get(col)
                    if not eid:
                        continue
                    contact = contacts_by_type.get(kind, {}).get(eid)
                    if contact is None:
                        missing_link_reasons.append(
                            f"{table}_linked_{kind}_contact_record_missing"
                        )
                    else:
                        related.append((kind, eid, contact))
                related_orgs = {
                    kind: c.get("organization_id")
                    for kind, _, c in related
                    if c.get("organization_id") is not None
                }
                operator_refs = {
                    column: row.get(column)
                    for column in operator_links
                    if row.get(column)
                }
                operator_reference_roles = {
                    column: (
                        "effective_responsibility"
                        if column in effective_operator_links
                        else "historical_recording_actor"
                    )
                    for column in operator_refs
                }
                if org_id is not None:
                    if org_id not in valid_orgs:
                        continue
                    if missing_link_reasons:
                        collector.add_ambiguity(
                            category="G",
                            record_type=table,
                            record_id=str(record_id),
                            display_name=_display_name(row, table=table),
                            organization_id=org_id,
                            issue_code="orphaned_record_reference",
                            reasons=missing_link_reasons,
                            evidence={
                                "record_organization_id": org_id,
                                "linked_contact_organizations": related_orgs,
                            },
                            suggested_action=(
                                "Preserve the record; resolve the missing linked "
                                "contact reference during management review."
                            ),
                            priority="low",
                        )
                    mismatches = {
                        k: v for k, v in related_orgs.items() if v != org_id
                    }
                    if mismatches:
                        await add_cross_org_ambiguity(
                            record_type=table,
                            record_id=str(record_id),
                            display_name=_display_name(row, table=table),
                            organization_id=org_id,
                            reasons=[
                                f"{table}_organization_differs_from_linked_{kind}_organization"
                                for kind in sorted(mismatches)
                            ]
                            + [
                                f"{table}_linked_{kind}_in_excluded_scope"
                                for kind, v in sorted(mismatches.items())
                                if v in excluded_orgs
                            ],
                            evidence={
                                "record_organization_id": org_id,
                                "linked_contact_organizations": related_orgs,
                            },
                            priority="medium",
                        )
                    op_issues_existing, resolved_ops_existing = (
                        operator_reference_issues(
                            operator_refs,
                            org_id,
                            require_proposal_eligible=False,
                        )
                    )
                    labeled_ops_existing = label_operator_role_issues(
                        op_issues_existing,
                        operator_refs,
                        operator_reference_roles,
                    )
                    parent_links_existing = [
                        (
                            label,
                            row.get(column),
                            parent_reference_maps.get(parent_key, {}),
                            parent_key,
                        )
                        for label, column, parent_key in parent_links
                    ]
                    parent_issues_existing, resolved_parents_existing = (
                        parent_reference_issues(
                            parent_links_existing,
                            org_id,
                            require_proposal_eligible=False,
                            allow_shared_null_keys=frozenset({"campaign_list"}),
                        )
                    )
                    existing_reference_reasons = sorted(
                        set([*labeled_ops_existing, *parent_issues_existing])
                    )
                    if existing_reference_reasons:
                        evidence_existing = {
                            "record_organization_id": org_id,
                            "linked_contact_organizations": related_orgs,
                            "operator_references": operator_refs,
                            "operator_reference_roles": operator_reference_roles,
                            "operator_reference_organizations": resolved_ops_existing,
                            "parent_references": resolved_parents_existing,
                            "shared_parent_references_preserved": [
                                label
                                for label, parent_id, parent_map, parent_key in parent_links_existing
                                if parent_id
                                and parent_key in {"campaign_list"}
                                and (parent_map.get(parent_id) or {}).get("organization_id")
                                is None
                            ],
                        }
                        if any(
                            "belongs_to_other_organization" in reason
                            or "in_excluded_scope" in reason
                            for reason in existing_reference_reasons
                        ):
                            await add_cross_org_ambiguity(
                                record_type=table,
                                record_id=str(record_id),
                                display_name=_display_name(row, table=table),
                                organization_id=org_id,
                                reasons=existing_reference_reasons,
                                evidence=evidence_existing,
                                priority="medium",
                            )
                        else:
                            collector.add_ambiguity(
                                category="G",
                                record_type=table,
                                record_id=str(record_id),
                                display_name=_display_name(row, table=table),
                                organization_id=org_id,
                                issue_code="ambiguous_existing_organization_reference",
                                reasons=existing_reference_reasons,
                                evidence=evidence_existing,
                                suggested_action=(
                                    "Management must review the existing organization "
                                    "record's explicit operator and parent references; "
                                    "recording actors are not treated as effective "
                                    "responsibility."
                                ),
                                priority="medium",
                            )
                    continue
                # NULL organization row
                if (
                    intentional_shared_child
                    and related
                    and not missing_link_reasons
                    and all(
                        c.get("organization_id") is None
                        and c.get("source") == "public_form"
                        and c.get("acquisition_method") == "website_registration"
                        and not c.get("acquired_by_operator_id")
                        and not c.get("origin_lead_id")
                        for _, _, c in related
                    )
                    and all(kind == "buyer" for kind, _, _ in related)
                ):
                    collector.preserve(
                        "G", table, "G_PRESERVE_SHARED_PUBLIC_PROVENANCE", 1
                    )
                    continue
                issue_reasons: list[str] = list(missing_link_reasons)
                reference_orgs: set[str] = set()
                for kind, _, contact in related:
                    contact_org = contact.get("organization_id")
                    if contact_org is None:
                        issue_reasons.append(
                            f"{table}_linked_{kind}_organization_unresolved"
                        )
                    elif contact_org in excluded_orgs:
                        issue_reasons.append(
                            f"{table}_linked_{kind}_in_excluded_scope"
                        )
                    elif contact_org not in orgs:
                        issue_reasons.append(
                            f"{table}_linked_{kind}_organization_record_missing"
                        )
                    elif contact_org not in proposal_orgs:
                        issue_reasons.append(
                            f"{table}_linked_{kind}_organization_not_approved_for_restoration_proposal"
                        )
                    else:
                        reference_orgs.add(contact_org)
                op_issues, resolved_operators = operator_reference_issues(
                    operator_refs, None
                )
                issue_reasons.extend(op_issues)
                for op_org in resolved_operators.values():
                    if op_org in orgs and op_org in valid_orgs and op_org not in excluded_orgs:
                        if op_org in proposal_orgs:
                            reference_orgs.add(op_org)
                        else:
                            issue_reasons.append(
                                f"{table}_operator_organization_not_approved_for_restoration_proposal"
                            )
                parent_links_resolved = [
                    (
                        label,
                        row.get(column),
                        parent_reference_maps.get(parent_key, {}),
                        parent_key,
                    )
                    for label, column, parent_key in parent_links
                ]
                parent_issues, resolved_parents = parent_reference_issues(
                    parent_links_resolved, None
                )
                issue_reasons.extend(parent_issues)
                for parent_org in resolved_parents.values():
                    if (
                        parent_org in orgs
                        and parent_org in valid_orgs
                        and parent_org not in excluded_orgs
                    ):
                        if parent_org in proposal_orgs:
                            reference_orgs.add(parent_org)
                        else:
                            issue_reasons.append(
                                f"{table}_parent_organization_not_approved_for_restoration_proposal"
                            )
                evidence_payload = {
                    "linked_contact_organizations": related_orgs,
                    "linked_contacts": [
                        {
                            "type": k,
                            "id": i,
                            "organization_id": c.get("organization_id"),
                        }
                        for k, i, c in related
                    ],
                    "operator_references": operator_refs,
                    "operator_reference_roles": operator_reference_roles,
                    "operator_reference_organizations": resolved_operators,
                    "parent_references": resolved_parents,
                    "list_id": row.get("list_id") or row.get("context_list_id"),
                }
                if len(reference_orgs) > 1:
                    await add_cross_org_ambiguity(
                        record_type=table,
                        record_id=str(record_id),
                        display_name=_display_name(row, table=table),
                        organization_id=None,
                        reasons=[
                            f"{table}_null_organization_with_conflicting_reference_organizations",
                            *sorted(set(issue_reasons)),
                        ],
                        evidence={**evidence_payload, "reference_organizations": sorted(reference_orgs)},
                        priority="medium",
                    )
                elif issue_reasons:
                    collector.add_ambiguity(
                        category="G",
                        record_type=table,
                        record_id=str(record_id),
                        display_name=_display_name(row, table=table),
                        organization_id=None,
                        issue_code="ambiguous_null_organization",
                        reasons=sorted(set(issue_reasons)),
                        evidence={
                            **evidence_payload,
                            "reference_organizations": sorted(reference_orgs),
                        },
                        suggested_action=(
                            "Management must establish the record's organization from "
                            "source evidence; missing, contradictory, unresolved, "
                            "cross-sandbox or unapproved references prevent a "
                            "deterministic organization proposal."
                        ),
                        priority="medium",
                    )
                elif len(reference_orgs) == 1:
                    target_org = next(iter(reference_orgs))
                    collector.add_proposal(
                        category="G",
                        record_type=table,
                        record_id=str(record_id),
                        display_name=_display_name(row, table=table),
                        organization_id=None,
                        rule=f"derive_{table}_organization_from_linked_contact",
                        discrepancy="unexplained_null_organization_derivable",
                        field="organization_id",
                        current_value=None,
                        proposed_value=target_org,
                        evidence=[{"source_table": table, "source_id": record_id, **evidence_payload}],
                        reason=(
                            "Record has NULL organization but all linked contacts, "
                            "explicit operator references and parent references "
                            "consistently belong to one approved organization."
                        ),
                    )
                else:
                    collector.add_ambiguity(
                        category="G",
                        record_type=table,
                        record_id=str(record_id),
                        display_name=_display_name(row, table=table),
                        organization_id=None,
                        issue_code="unexplained_null_organization",
                        reasons=[
                            f"{table}_has_null_organization_with_no_consistent_authoritative_parent"
                        ],
                        evidence=evidence_payload,
                        suggested_action=(
                            "Management must establish the record's organization from "
                            "source evidence; activity, notes, and list membership are "
                            "not treated as authoritative organization evidence."
                        ),
                        priority="medium",
                    )

        await audit_contact_linked_table(
            table="relationship_ownership_history",
            entity_type_column="entity_type",
            entity_id_column="entity_id",
            operator_links=(
                "previous_owner_operator_id",
                "new_owner_operator_id",
                "changed_by_operator_id",
            ),
            effective_operator_links=(
                "previous_owner_operator_id",
                "new_owner_operator_id",
            ),
            parent_links=(
                ("source_campaign_list", "source_campaign_list_id", "campaign_list"),
                ("work_allocation", "work_allocation_id", "work_allocation"),
            ),
        )
        await audit_contact_linked_table(
            table="relationship_status_history",
            entity_type_column="entity_type",
            entity_id_column="entity_id",
            operator_links=("changed_by_operator_id",),
            parent_links=(("source_call_log", "source_call_log_id", "call_log"),),
        )
        await audit_contact_linked_table(
            table="contact_work_state",
            entity_type_column="entity_type",
            entity_id_column="entity_id",
        )
        await audit_contact_linked_table(
            table="relationship_contributions",
            entity_type_column="entity_type",
            entity_id_column="entity_id",
            contact_links=(("lead", "lead_id"),),
            operator_links=("operator_id",),
        )
        await audit_contact_linked_table(
            table="contact_meaningful_interactions",
            entity_type_column="entity_type",
            entity_id_column="entity_id",
            operator_links=("logged_by_operator_id",),
        )
        await audit_contact_linked_table(
            table="contact_reservations",
            entity_type_column="entity_type",
            entity_id_column="entity_id",
            operator_links=("operator_id", "released_by_operator_id"),
            effective_operator_links=("operator_id",),
            parent_links=(
                ("campaign_list", "list_id", "campaign_list"),
                (
                    "communication_obligation",
                    "obligation_id",
                    "communication_obligation",
                ),
            ),
        )
        await audit_contact_linked_table(
            table="contact_acquisition_events",
            entity_type_column="entity_type",
            entity_id_column="entity_id",
            operator_links=("acquired_by_operator_id", "referring_operator_id"),
            intentional_shared_child=True,
        )
        await audit_contact_linked_table(
            table="call_logs",
            contact_links=(("lead", "lead_id"), ("agent", "agent_id"), ("buyer", "buyer_id")),
            operator_links=(
                "initiated_by_operator_id",
                "answered_by_operator_id",
                "outcome_recorded_by_operator_id",
                "forward_reviewed_by_operator_id",
                "outbound_dispatch_resolved_by_operator_id",
                "relationship_owner_operator_id_at_call",
            ),
            parent_links=(("campaign_list", "context_list_id", "campaign_list"),),
        )
        await audit_contact_linked_table(
            table="documents",
            contact_links=(("lead", "lead_id"), ("agent", "agent_id")),
        )
        await audit_contact_linked_table(
            table="buyer_qualification_history",
            contact_links=(("buyer", "buyer_id"),),
            operator_links=("actor_operator_id",),
        )
        await audit_contact_linked_table(
            table="sms_conversations",
            entity_type_column="entity_kind",
            entity_id_column="entity_id",
            entity_type_aliases={"prospect": "lead"},
            operator_links=("assigned_operator_id", "assigned_by_operator_id"),
            effective_operator_links=("assigned_operator_id",),
        )
        # contact_type vocabulary uses lead/buyer/agent directly.
        await audit_contact_linked_table(
            table="communication_obligations",
            entity_type_column="contact_type",
            entity_id_column="contact_id",
            operator_links=(
                "assigned_operator_id",
                "assigned_by_operator_id",
                "created_by_operator_id",
                "scheduled_by_operator_id",
                "relationship_owner_id",
                "last_attempt_by_operator_id",
                "acknowledged_by_operator_id",
                "resolved_by_operator_id",
                "dismissed_by_operator_id",
                "first_addressed_by_operator_id",
                "first_successful_contact_by_operator_id",
            ),
            effective_operator_links=(
                "assigned_operator_id",
                "relationship_owner_id",
            ),
            parent_links=(
                ("sms_conversation", "conversation_id", "sms_conversation"),
                ("legacy_source_list", "legacy_source_list_id", "campaign_list"),
                ("scheduled_event", "scheduled_event_id", "event"),
                (
                    "merged_into_obligation",
                    "merged_into_obligation_id",
                    "communication_obligation",
                ),
            ),
        )
        await audit_contact_linked_table(
            table="work_allocations",
            entity_type_column="entity_type",
            entity_id_column="entity_id",
            operator_links=(
                "allocated_to_operator_id",
                "allocated_by_operator_id",
                "closed_by_operator_id",
            ),
            effective_operator_links=("allocated_to_operator_id",),
            parent_links=(
                ("campaign_list", "campaign_list_id", "campaign_list"),
            ),
        )
        await audit_contact_linked_table(
            table="sms_conversation_commitments",
            operator_links=("assigned_operator_id", "created_by_operator_id"),
            effective_operator_links=("assigned_operator_id",),
            parent_links=(
                (
                    "sms_conversation",
                    "conversation_id",
                    "sms_conversation",
                ),
                ("event", "event_id", "event"),
                (
                    "obligation",
                    "obligation_id",
                    "communication_obligation",
                ),
                (
                    "callback_obligation",
                    "callback_obligation_id",
                    "communication_obligation",
                ),
            ),
        )

        # Deals and deal coordination tables: cross-org / orphan / NULL-org reporting.
        _DEAL_OPERATOR_REF_COLUMNS = (
            "closing_coordinator_operator_id",
            "created_by_operator_id",
            "updated_by_operator_id",
            "ready_for_dispositions_by_operator_id",
            "ready_for_marketing_by_operator_id",
            "contract_evidence_recorded_by_operator_id",
            "stalled_by_operator_id",
            "closing_responsibility_exception_by_operator_id",
            "assignment_execution_evidence_recorded_by_operator_id",
            "assignment_failed_by_operator_id",
            "closing_failed_by_operator_id",
            "closing_delayed_by_operator_id",
            "reopened_by_operator_id",
        )

        def _resolve_contact_parent_issue(
            table_label: str,
            parent: dict[str, Any] | None,
            *,
            record_label: str,
        ) -> tuple[list[str], str | None]:
            if parent is None:
                return [f"{table_label}_{record_label}_record_missing"], None
            parent_org = parent.get("organization_id")
            if parent_org is None:
                return [f"{table_label}_{record_label}_organization_unresolved"], None
            if parent_org in excluded_orgs:
                return [f"{table_label}_{record_label}_in_excluded_scope"], None
            if parent_org not in orgs:
                return [f"{table_label}_{record_label}_organization_record_missing"], None
            if parent_org not in proposal_orgs:
                return [
                    f"{table_label}_{record_label}_organization_not_approved_for_restoration_proposal"
                ], None
            return [], parent_org

        for deal_id, deal in sorted(deals.items()):
            org_id = deal.get("organization_id")
            if org_id in excluded_orgs:
                continue
            if org_id is None:
                issue_reasons: list[str] = []
                reference_orgs: set[str] = set()
                lead = leads.get(deal.get("lead_id"))
                if deal.get("lead_id"):
                    issues, parent_org = _resolve_contact_parent_issue(
                        "deal", lead, record_label="linked_lead_record"
                    )
                    issue_reasons.extend(issues)
                    if parent_org:
                        reference_orgs.add(parent_org)
                for label, field in (
                    ("linked_assignment_buyer", "assignment_buyer_id"),
                    (
                        "linked_assignment_execution_evidence_buyer",
                        "assignment_execution_evidence_buyer_id",
                    ),
                ):
                    buyer_id = deal.get(field)
                    if not buyer_id:
                        continue
                    buyer_row = buyers.get(buyer_id)
                    issues, buyer_org = _resolve_contact_parent_issue(
                        "deal", buyer_row, record_label=label
                    )
                    issue_reasons.extend(issues)
                    if buyer_org:
                        reference_orgs.add(buyer_org)
                deal_operator_refs = {
                    column: deal.get(column)
                    for column in _DEAL_OPERATOR_REF_COLUMNS
                    if deal.get(column)
                }
                op_issues, resolved_ops = operator_reference_issues(
                    deal_operator_refs, None
                )
                issue_reasons.extend(op_issues)
                for op_org in resolved_ops.values():
                    if (
                        op_org in orgs
                        and op_org in valid_orgs
                        and op_org not in excluded_orgs
                    ):
                        if op_org in proposal_orgs:
                            reference_orgs.add(op_org)
                        else:
                            issue_reasons.append(
                                "deal_operator_organization_not_approved_for_restoration_proposal"
                            )
                if len(reference_orgs) > 1:
                    await add_cross_org_ambiguity(
                        record_type="deal",
                        record_id=deal_id,
                        display_name=deal_id,
                        organization_id=None,
                        reasons=[
                            "deal_null_organization_with_conflicting_reference_organizations",
                            *sorted(set(issue_reasons)),
                        ],
                        evidence={
                            "reference_organizations": sorted(reference_orgs),
                            "operator_references": deal_operator_refs,
                            "operator_reference_organizations": resolved_ops,
                            "lead_id": deal.get("lead_id"),
                            "assignment_buyer_id": deal.get("assignment_buyer_id"),
                        },
                        priority="medium",
                    )
                elif issue_reasons:
                    collector.add_ambiguity(
                        category="G",
                        record_type="deal",
                        record_id=deal_id,
                        display_name=deal_id,
                        organization_id=None,
                        issue_code="ambiguous_null_organization",
                        reasons=sorted(set(issue_reasons)),
                        evidence={
                            "reference_organizations": sorted(reference_orgs),
                            "operator_references": deal_operator_refs,
                            "operator_reference_organizations": resolved_ops,
                        },
                        suggested_action=(
                            "Management must resolve the NULL-organization deal from "
                            "its lead, buyer, parent and explicit operator references; "
                            "no deterministic organization proposal is safe."
                        ),
                        priority="high",
                    )
                elif len(reference_orgs) == 1:
                    target_org = next(iter(reference_orgs))
                    collector.add_proposal(
                        category="G",
                        record_type="deal",
                        record_id=deal_id,
                        display_name=deal_id,
                        organization_id=None,
                        rule="derive_deal_organization_from_consistent_references",
                        discrepancy="unexplained_null_organization_derivable",
                        field="organization_id",
                        current_value=None,
                        proposed_value=target_org,
                        evidence=[
                            {
                                "source_table": "deals",
                                "source_id": deal_id,
                                "reference_organizations": sorted(reference_orgs),
                                "operator_references": deal_operator_refs,
                                "operator_reference_organizations": resolved_ops,
                            }
                        ],
                        reason=(
                            "NULL-organization deal has consistent parent, contact and "
                            "explicit operator references to one approved organization."
                        ),
                    )
                else:
                    collector.add_ambiguity(
                        category="G",
                        record_type="deal",
                        record_id=deal_id,
                        display_name=deal_id,
                        organization_id=None,
                        issue_code="unexplained_null_organization",
                        reasons=["deal_has_null_organization_with_no_authoritative_reference"],
                        evidence={
                            "lead_id": deal.get("lead_id"),
                            "assignment_buyer_id": deal.get("assignment_buyer_id"),
                        },
                        suggested_action=(
                            "Management must establish the organization for this "
                            "NULL-organization deal; no deterministic derivation is safe."
                        ),
                        priority="high",
                    )
                continue
            lead = leads.get(deal.get("lead_id"))
            if deal.get("lead_id") and lead is None:
                collector.add_ambiguity(
                    category="G",
                    record_type="deal",
                    record_id=deal_id,
                    display_name=deal_id,
                    organization_id=org_id,
                    issue_code="orphaned_deal_reference",
                    reasons=["deal_references_missing_lead"],
                    evidence={"lead_id": deal.get("lead_id")},
                    suggested_action=(
                        "Confirm whether the lead was permanently deleted; preserve "
                        "financial/deal history until reviewed."
                    ),
                    priority="medium",
                )
            elif (
                lead
                and lead.get("organization_id")
                and (
                    lead.get("organization_id") in valid_orgs
                    or lead.get("organization_id") in excluded_orgs
                )
                and lead.get("organization_id") != org_id
            ):
                await add_cross_org_ambiguity(
                    record_type="deal",
                    record_id=deal_id,
                    display_name=deal_id,
                    organization_id=org_id,
                    reasons=[
                        "deal_organization_differs_from_lead_organization",
                        *(
                            ["deal_linked_lead_in_excluded_scope"]
                            if lead.get("organization_id") in excluded_orgs
                            else []
                        ),
                    ],
                    evidence={
                        "deal_organization_id": org_id,
                        "lead_id": deal.get("lead_id"),
                        "lead_organization_id": lead.get("organization_id"),
                    },
                )
            for label, field in (
                ("assignment_buyer", "assignment_buyer_id"),
                (
                    "assignment_execution_evidence_buyer",
                    "assignment_execution_evidence_buyer_id",
                ),
            ):
                buyer_id = deal.get(field)
                if not buyer_id:
                    continue
                buyer = buyers.get(buyer_id)
                if buyer is None:
                    collector.add_ambiguity(
                        category="G",
                        record_type="deal",
                        record_id=deal_id,
                        display_name=deal_id,
                        organization_id=org_id,
                        issue_code="orphaned_deal_reference",
                        reasons=[f"deal_references_missing_{label}"],
                        evidence={field: buyer_id},
                        suggested_action=(
                            "Confirm whether the buyer was permanently deleted; preserve "
                            "deal history until reviewed."
                        ),
                        priority="medium",
                    )
                elif (
                    buyer.get("organization_id")
                    and (
                        buyer.get("organization_id") in valid_orgs
                        or buyer.get("organization_id") in excluded_orgs
                    )
                    and buyer.get("organization_id") != org_id
                ):
                    await add_cross_org_ambiguity(
                        record_type="deal",
                        record_id=deal_id,
                        display_name=deal_id,
                        organization_id=org_id,
                        reasons=[
                            f"deal_organization_differs_from_{label}_organization",
                            *(
                                [f"deal_{label}_in_excluded_scope"]
                                if buyer.get("organization_id") in excluded_orgs
                                else []
                            ),
                        ],
                        evidence={
                            "deal_organization_id": org_id,
                            field: buyer_id,
                            "buyer_organization_id": buyer.get("organization_id"),
                        },
                    )

        for table, parent_key in (
            ("deal_responsibilities", "deal_id"),
            ("deal_handoffs", "deal_id"),
            ("deal_tasks", "deal_id"),
        ):
            # nosemgrep: python.lang.security.audit.sqli.asyncpg-sqli.asyncpg-sqli
            rows = await conn.fetch(f'SELECT * FROM "{table}" ORDER BY id')
            for raw in rows:
                row = dict(raw)
                org_id = row.get("organization_id")
                if org_id in excluded_orgs:
                    continue
                deal = deals.get(row.get(parent_key))
                if deal is None:
                    collector.add_ambiguity(
                        category="G",
                        record_type=table,
                        record_id=row["id"],
                        display_name=_display_name(row, table=table),
                        organization_id=org_id,
                        issue_code="orphaned_record_reference",
                        reasons=[f"{table}_references_missing_deal"],
                        evidence={parent_key: row.get(parent_key)},
                        suggested_action=(
                            "Preserve the row; confirm whether the deal was permanently "
                            "deleted or the reference is corrupt."
                        ),
                        priority="medium",
                    )
                    continue
                if org_id is None:
                    issue_reasons: list[str] = []
                    reference_orgs: set[str] = set()
                    issues, parent_org = _resolve_contact_parent_issue(
                        table, deal, record_label="linked_deal"
                    )
                    issue_reasons.extend(issues)
                    if parent_org:
                        reference_orgs.add(parent_org)
                    if table == "deal_responsibilities":
                        op_columns = ("operator_id", "assigned_by_operator_id")
                    elif table == "deal_handoffs":
                        op_columns = (
                            "from_operator_id",
                            "to_operator_id",
                            "initiated_by_operator_id",
                            "expected_operator_id",
                            "claimed_by_operator_id",
                        )
                    else:
                        op_columns = (
                            "responsible_operator_id",
                            "completed_by_operator_id",
                            "created_by_operator_id",
                            "updated_by_operator_id",
                        )
                    op_refs = {
                        column: row.get(column)
                        for column in op_columns
                        if row.get(column)
                    }
                    op_issues, resolved_ops = operator_reference_issues(op_refs, None)
                    issue_reasons.extend(op_issues)
                    for op_org in resolved_ops.values():
                        if (
                            op_org in orgs
                            and op_org in valid_orgs
                            and op_org not in excluded_orgs
                        ):
                            if op_org in proposal_orgs:
                                reference_orgs.add(op_org)
                            else:
                                issue_reasons.append(
                                    f"{table}_operator_organization_not_approved_for_restoration_proposal"
                                )
                    if len(reference_orgs) > 1:
                        await add_cross_org_ambiguity(
                            record_type=table,
                            record_id=row["id"],
                            display_name=_display_name(row, table=table),
                            organization_id=None,
                            reasons=[
                                f"{table}_null_organization_with_conflicting_reference_organizations",
                                *sorted(set(issue_reasons)),
                            ],
                            evidence={
                                "reference_organizations": sorted(reference_orgs),
                                "operator_references": op_refs,
                                "operator_reference_organizations": resolved_ops,
                                "deal_organization_id": deal.get("organization_id"),
                            },
                            priority="medium",
                        )
                    elif issue_reasons:
                        collector.add_ambiguity(
                            category="G",
                            record_type=table,
                            record_id=row["id"],
                            display_name=_display_name(row, table=table),
                            organization_id=None,
                            issue_code="ambiguous_null_organization",
                            reasons=sorted(set(issue_reasons)),
                            evidence={
                                "reference_organizations": sorted(reference_orgs),
                                "operator_references": op_refs,
                                "operator_reference_organizations": resolved_ops,
                            },
                            suggested_action=(
                                "Management must resolve the NULL-organization dependent "
                                "record from its parent deal and explicit operator "
                                "references; no deterministic proposal is safe."
                            ),
                            priority="medium",
                        )
                    elif len(reference_orgs) == 1:
                        target_org = next(iter(reference_orgs))
                        collector.add_proposal(
                            category="G",
                            record_type=table,
                            record_id=row["id"],
                            display_name=_display_name(row, table=table),
                            organization_id=None,
                            rule=f"derive_{table}_organization_from_parent_deal",
                            discrepancy="unexplained_null_organization_derivable",
                            field="organization_id",
                            current_value=None,
                            proposed_value=target_org,
                            evidence=[
                                {
                                    "source_table": table,
                                    "source_id": row["id"],
                                    "parent_deal_id": deal.get("id"),
                                    "parent_deal_organization_id": deal.get(
                                        "organization_id"
                                    ),
                                    "operator_references": op_refs,
                                    "operator_reference_organizations": resolved_ops,
                                }
                            ],
                            reason=(
                                "Dependent record has NULL organization but its parent "
                                "deal and explicit operator references consistently "
                                "belong to one approved organization."
                            ),
                        )
                    else:
                        collector.add_ambiguity(
                            category="G",
                            record_type=table,
                            record_id=row["id"],
                            display_name=_display_name(row, table=table),
                            organization_id=None,
                            issue_code="unexplained_null_organization",
                            reasons=[
                                f"{table}_has_null_organization_with_no_authoritative_reference"
                            ],
                            evidence={"deal_id": row.get(parent_key)},
                            suggested_action=(
                                "Management must establish the organization for this "
                                "dependent deal record; no deterministic derivation is safe."
                            ),
                            priority="medium",
                        )
                    continue
                if deal.get("organization_id") in valid_orgs and org_id != deal.get("organization_id"):
                    await add_cross_org_ambiguity(
                        record_type=table,
                        record_id=row["id"],
                        display_name=_display_name(row, table=table),
                        organization_id=org_id,
                        reasons=[f"{table}_organization_differs_from_deal_organization"],
                        evidence={
                            "record_organization_id": org_id,
                            "deal_organization_id": deal.get("organization_id"),
                        },
                        priority="medium",
                    )
                responsible = row.get("operator_id") or row.get("responsible_operator_id")
                if responsible and org_id and responsible in operators:
                    op_org = operators[responsible].get("organization_id")
                    if (
                        op_org in valid_orgs or op_org in excluded_orgs
                    ) and op_org != org_id:
                        await add_cross_org_ambiguity(
                            record_type=table,
                            record_id=row["id"],
                            display_name=_display_name(row, table=table),
                            organization_id=org_id,
                            reasons=[
                                f"{table}_operator_belongs_to_other_organization",
                                *(
                                    [f"{table}_operator_in_excluded_scope"]
                                    if op_org in excluded_orgs
                                    else []
                                ),
                            ],
                            evidence={
                                "responsible_operator_id": responsible,
                                "operator_organization_id": op_org,
                            },
                            priority="medium",
                        )

        for table in (
            "deal_responsibility_history",
            "lead_opportunity_responsibility_history",
        ):
            # nosemgrep: python.lang.security.audit.sqli.asyncpg-sqli.asyncpg-sqli
            rows = await conn.fetch(f'SELECT * FROM "{table}" ORDER BY id')
            for raw in rows:
                row = dict(raw)
                org_id = row.get("organization_id")
                if org_id in excluded_orgs:
                    continue
                if table == "deal_responsibility_history":
                    parent = deals.get(row.get("deal_id"))
                    parent_org = parent.get("organization_id") if parent else None
                else:
                    parent = leads.get(row.get("lead_id"))
                    parent_org = parent.get("organization_id") if parent else None
                if parent is None and (row.get("deal_id") or row.get("lead_id")):
                    collector.add_ambiguity(
                        category="G",
                        record_type=table,
                        record_id=row["id"],
                        display_name=row["id"],
                        organization_id=org_id,
                        issue_code="orphaned_record_reference",
                        reasons=[f"{table}_references_missing_parent"],
                        evidence={
                            "deal_id": row.get("deal_id"),
                            "lead_id": row.get("lead_id"),
                        },
                        suggested_action=(
                            "Preserve append-only responsibility history; confirm "
                            "parent existence with management."
                        ),
                        priority="medium",
                    )
                elif org_id is None:
                    issue_reasons: list[str] = []
                    reference_orgs: set[str] = set()
                    issues, parent_org = _resolve_contact_parent_issue(
                        table, parent, record_label="linked_parent"
                    )
                    issue_reasons.extend(issues)
                    if parent_org:
                        reference_orgs.add(parent_org)
                    op_refs = {
                        column: row.get(column)
                        for column in (
                            "previous_operator_id",
                            "new_operator_id",
                            "changed_by_operator_id",
                        )
                        if row.get(column)
                    }
                    op_issues, resolved_ops = operator_reference_issues(op_refs, None)
                    issue_reasons.extend(op_issues)
                    for op_org in resolved_ops.values():
                        if (
                            op_org in orgs
                            and op_org in valid_orgs
                            and op_org not in excluded_orgs
                        ):
                            if op_org in proposal_orgs:
                                reference_orgs.add(op_org)
                            else:
                                issue_reasons.append(
                                    f"{table}_operator_organization_not_approved_for_restoration_proposal"
                                )
                    if len(reference_orgs) > 1:
                        await add_cross_org_ambiguity(
                            record_type=table,
                            record_id=row["id"],
                            display_name=row["id"],
                            organization_id=None,
                            reasons=[
                                f"{table}_null_organization_with_conflicting_reference_organizations",
                                *sorted(set(issue_reasons)),
                            ],
                            evidence={
                                "reference_organizations": sorted(reference_orgs),
                                "operator_references": op_refs,
                                "operator_reference_organizations": resolved_ops,
                            },
                            priority="medium",
                        )
                    elif issue_reasons:
                        collector.add_ambiguity(
                            category="G",
                            record_type=table,
                            record_id=row["id"],
                            display_name=row["id"],
                            organization_id=None,
                            issue_code="ambiguous_null_organization",
                            reasons=sorted(set(issue_reasons)),
                            evidence={
                                "reference_organizations": sorted(reference_orgs),
                                "operator_references": op_refs,
                                "operator_reference_organizations": resolved_ops,
                            },
                            suggested_action=(
                                "Management must resolve the NULL-organization "
                                "responsibility history row from its parent and explicit "
                                "operator references; preserve append-only history."
                            ),
                            priority="medium",
                        )
                    elif len(reference_orgs) == 1:
                        target_org = next(iter(reference_orgs))
                        collector.add_proposal(
                            category="G",
                            record_type=table,
                            record_id=row["id"],
                            display_name=row["id"],
                            organization_id=None,
                            rule=f"derive_{table}_organization_from_parent",
                            discrepancy="unexplained_null_organization_derivable",
                            field="organization_id",
                            current_value=None,
                            proposed_value=target_org,
                            evidence=[
                                {
                                    "source_table": table,
                                    "source_id": row["id"],
                                    "parent_organization_id": parent_org,
                                    "operator_references": op_refs,
                                    "operator_reference_organizations": resolved_ops,
                                }
                            ],
                            reason=(
                                "Responsibility history row has NULL organization but "
                                "its parent and explicit operator references consistently "
                                "belong to one approved organization."
                            ),
                        )
                    else:
                        collector.add_ambiguity(
                            category="G",
                            record_type=table,
                            record_id=row["id"],
                            display_name=row["id"],
                            organization_id=None,
                            issue_code="unexplained_null_organization",
                            reasons=[
                                f"{table}_has_null_organization_with_no_authoritative_reference"
                            ],
                            evidence={
                                "deal_id": row.get("deal_id"),
                                "lead_id": row.get("lead_id"),
                            },
                            suggested_action=(
                                "Management must establish the organization for this "
                                "responsibility history row; preserve append-only history."
                            ),
                            priority="medium",
                        )
                elif parent_org in valid_orgs and org_id != parent_org:
                    await add_cross_org_ambiguity(
                        record_type=table,
                        record_id=row["id"],
                        display_name=row["id"],
                        organization_id=org_id,
                        reasons=[f"{table}_organization_differs_from_parent_organization"],
                        evidence={
                            "record_organization_id": org_id,
                            "parent_organization_id": parent_org,
                        },
                        priority="medium",
                    )

        opportunity_handoff_rows = await conn.fetch("SELECT * FROM opportunity_handoffs ORDER BY id")
        for raw in opportunity_handoff_rows:
            row = dict(raw)
            org_id = row.get("organization_id")
            if org_id in excluded_orgs:
                continue
            lead = leads.get(row.get("lead_id"))
            if lead is None:
                collector.add_ambiguity(
                    category="G",
                    record_type="opportunity_handoff",
                    record_id=row["id"],
                    display_name=row["id"],
                    organization_id=org_id,
                    issue_code="orphaned_record_reference",
                    reasons=["opportunity_handoff_references_missing_lead"],
                    evidence={"lead_id": row.get("lead_id")},
                    suggested_action=(
                        "Preserve handoff history; confirm lead existence with management."
                    ),
                    priority="medium",
                )
            elif org_id is None:
                issue_reasons: list[str] = []
                reference_orgs: set[str] = set()
                issues, lead_org = _resolve_contact_parent_issue(
                    "opportunity_handoff", lead, record_label="linked_lead_record"
                )
                issue_reasons.extend(issues)
                if lead_org:
                    reference_orgs.add(lead_org)
                op_refs = {
                    column: row.get(column)
                    for column in (
                        "from_operator_id",
                        "to_operator_id",
                        "initiated_by_operator_id",
                        "offered_to_operator_id",
                        "accepted_by_operator_id",
                        "returned_by_operator_id",
                        "resolved_by_operator_id",
                    )
                    if row.get(column)
                }
                op_issues, resolved_ops = operator_reference_issues(op_refs, None)
                issue_reasons.extend(op_issues)
                for op_org in resolved_ops.values():
                    if (
                        op_org in orgs
                        and op_org in valid_orgs
                        and op_org not in excluded_orgs
                    ):
                        if op_org in proposal_orgs:
                            reference_orgs.add(op_org)
                        else:
                            issue_reasons.append(
                                "opportunity_handoff_operator_organization_not_approved_for_restoration_proposal"
                            )
                if len(reference_orgs) > 1:
                    await add_cross_org_ambiguity(
                        record_type="opportunity_handoff",
                        record_id=row["id"],
                        display_name=row["id"],
                        organization_id=None,
                        reasons=[
                            "opportunity_handoff_null_organization_with_conflicting_reference_organizations",
                            *sorted(set(issue_reasons)),
                        ],
                        evidence={
                            "reference_organizations": sorted(reference_orgs),
                            "operator_references": op_refs,
                            "operator_reference_organizations": resolved_ops,
                        },
                        priority="medium",
                    )
                elif issue_reasons:
                    collector.add_ambiguity(
                        category="G",
                        record_type="opportunity_handoff",
                        record_id=row["id"],
                        display_name=row["id"],
                        organization_id=None,
                        issue_code="ambiguous_null_organization",
                        reasons=sorted(set(issue_reasons)),
                        evidence={
                            "reference_organizations": sorted(reference_orgs),
                            "operator_references": op_refs,
                            "operator_reference_organizations": resolved_ops,
                        },
                        suggested_action=(
                            "Management must resolve this NULL-organization handoff "
                            "from its lead and explicit operator references."
                        ),
                        priority="medium",
                    )
                elif len(reference_orgs) == 1:
                    target_org = next(iter(reference_orgs))
                    collector.add_proposal(
                        category="G",
                        record_type="opportunity_handoff",
                        record_id=row["id"],
                        display_name=row["id"],
                        organization_id=None,
                        rule="derive_opportunity_handoff_organization_from_lead",
                        discrepancy="unexplained_null_organization_derivable",
                        field="organization_id",
                        current_value=None,
                        proposed_value=target_org,
                        evidence=[
                            {
                                "source_table": "opportunity_handoffs",
                                "source_id": row["id"],
                                "lead_organization_id": lead_org,
                                "operator_references": op_refs,
                                "operator_reference_organizations": resolved_ops,
                            }
                        ],
                        reason=(
                            "Opportunity handoff has NULL organization but its lead "
                            "and explicit operator references consistently belong to "
                            "one approved organization."
                        ),
                    )
                else:
                    collector.add_ambiguity(
                        category="G",
                        record_type="opportunity_handoff",
                        record_id=row["id"],
                        display_name=row["id"],
                        organization_id=None,
                        issue_code="unexplained_null_organization",
                        reasons=[
                            "opportunity_handoff_has_null_organization_with_no_authoritative_reference"
                        ],
                        evidence={"lead_id": row.get("lead_id")},
                        suggested_action=(
                            "Management must establish the organization for this handoff."
                        ),
                        priority="medium",
                    )
            elif (
                lead.get("organization_id") in valid_orgs
                and org_id != lead.get("organization_id")
            ):
                await add_cross_org_ambiguity(
                    record_type="opportunity_handoff",
                    record_id=row["id"],
                    display_name=row["id"],
                    organization_id=org_id,
                    reasons=["opportunity_handoff_organization_differs_from_lead_organization"],
                    evidence={
                        "record_organization_id": org_id,
                        "lead_organization_id": lead.get("organization_id"),
                    },
                    priority="medium",
                )

        # ── Extended preservation and reference coverage (5F.1B.6) ──────────
        valid_org_list = sorted(valid_orgs)
        excluded_org_list = sorted(excluded_orgs)
        extended_coverage = collector.extended_coverage

        def emit_reference_issues(
            *,
            record_type: str,
            record_id: str,
            organization_id: str | None,
            missing: list[dict[str, Any]] | None = None,
            cross: list[dict[str, Any]] | None = None,
            priority: str = "medium",
            display_name: str | None = None,
        ) -> None:
            missing_refs = sorted(missing or [], key=_canonical_json)
            cross_refs = sorted(cross or [], key=_canonical_json)
            if missing_refs:
                collector.add_ambiguity(
                    category="G",
                    record_type=record_type,
                    record_id=record_id,
                    display_name=display_name or record_id,
                    organization_id=organization_id,
                    issue_code="orphaned_record_reference",
                    reasons=sorted(
                        {
                            f"{ref.get('role', 'reference')}:"
                            f"{ref.get('reference', 'parent')}_record_missing"
                            for ref in missing_refs
                        }
                    ),
                    evidence={
                        "missing_references": missing_refs,
                        "historical_record_preserved": True,
                        "attribution_proposed": False,
                    },
                    suggested_action=(
                        "Management must review the unresolved historical reference; "
                        "preserve the record and do not fabricate attribution or rewrite "
                        "historical actors without approval."
                    ),
                    priority=priority,
                )
            if cross_refs:
                collector.add_ambiguity(
                    category="G",
                    record_type=record_type,
                    record_id=record_id,
                    display_name=display_name or record_id,
                    organization_id=organization_id,
                    issue_code="cross_organization_inconsistency",
                    reasons=sorted(
                        {
                            f"{ref.get('role', 'reference')}:"
                            f"{ref.get('reference', 'parent')}_belongs_to_other_organization"
                            for ref in cross_refs
                        }
                    ),
                    evidence={
                        "cross_organization_references": cross_refs,
                        "historical_record_preserved": True,
                        "attribution_proposed": False,
                    },
                    suggested_action=(
                        "Management review must resolve the conflicting organization "
                        "references; do not blanket-assign to the default organization."
                    ),
                    priority=priority,
                )

        def operator_union_sql(
            table: str,
            org_expr: str,
            columns: tuple[str, ...],
            *,
            join_sql: str = "",
        ) -> str:
            selects: list[str] = []
            for column in columns:
                selects.append(
                    f"""
                    SELECT t.id::TEXT AS record_id,
                           {org_expr} AS organization_id,
                           '{column}' AS column_name,
                           t."{column}" AS operator_id,
                           (o.id IS NULL) AS operator_missing,
                           o.organization_id AS operator_organization_id
                    FROM "{table}" t
                    {join_sql}
                    LEFT JOIN operators o ON o.id = t."{column}"
                    WHERE t."{column}" IS NOT NULL
                      AND {org_expr} = ANY($1::TEXT[])
                      AND (
                          o.id IS NULL
                          OR o.organization_id IS DISTINCT FROM {org_expr}
                      )
                    """
                )
            return " UNION ALL ".join(selects) + " ORDER BY record_id, column_name"

        async def collect_operator_anomalies(
            *,
            record_type: str,
            table: str,
            org_expr: str,
            columns: tuple[str, ...],
            role_by_column: dict[str, str],
            join_sql: str = "",
            priority: str = "medium",
        ) -> None:
            sql = operator_union_sql(table, org_expr, columns, join_sql=join_sql)
            # nosemgrep: python.lang.security.audit.sqli.asyncpg-sqli.asyncpg-sqli
            rows = await conn.fetch(sql, valid_org_list)
            grouped: dict[tuple[str, str], dict[str, Any]] = {}
            for row in rows:
                rid = str(row["record_id"])
                column = str(row["column_name"])
                role = role_by_column.get(column, "historical_recording_actor")
                missing = bool(row["operator_missing"])
                issue = "orphaned_record_reference" if missing else "cross_organization_inconsistency"
                bucket = grouped.setdefault(
                    (rid, issue),
                    {
                        "record_id": rid,
                        "organization_id": row["organization_id"],
                        "missing": [],
                        "cross": [],
                    },
                )
                ref: dict[str, Any] = {
                    "reference": column,
                    "parent_id": row["operator_id"],
                    "role": role,
                }
                if row.get("operator_organization_id") is not None:
                    ref["parent_organization_id"] = row["operator_organization_id"]
                if missing:
                    bucket["missing"].append(ref)
                else:
                    bucket["cross"].append(ref)
            for (rid, issue), bucket in sorted(grouped.items()):
                if issue == "orphaned_record_reference":
                    emit_reference_issues(
                        record_type=record_type,
                        record_id=rid,
                        organization_id=bucket["organization_id"],
                        missing=bucket["missing"],
                        priority=priority,
                    )
                else:
                    emit_reference_issues(
                        record_type=record_type,
                        record_id=rid,
                        organization_id=bucket["organization_id"],
                        cross=bucket["cross"],
                        priority=priority,
                    )

        # ── Report subscriptions and legacy organization daily briefing ─────
        report_subscription_rows = await conn.fetch(
            "SELECT id, organization_id, report_type, schedule, enabled, "
            "recipients_json, deleted_at FROM report_subscriptions ORDER BY id"
        )
        active_global_report_ids: dict[str, list[str]] = defaultdict(list)
        active_daily_briefing_org_ids: set[str] = set()
        report_invalid_payload_rows = 0
        report_invalid_recipient_rows = 0
        report_incompatible_schedule_rows = 0
        report_unknown_type_rows = 0
        report_enabled_empty_org_rows = 0
        report_recipient_entry_count = 0
        report_global_rows = 0
        report_org_rows = 0
        report_soft_deleted_rows = 0
        report_excluded_rows = 0
        for row in report_subscription_rows:
            rid = str(row["id"])
            org_id = row["organization_id"]
            active = row["deleted_at"] is None
            if org_id is None:
                report_global_rows += 1
            else:
                report_org_rows += 1
            if not active:
                report_soft_deleted_rows += 1
            if org_id in excluded_orgs:
                report_excluded_rows += 1
                continue
            payload_valid = True
            entries: list[str] = []
            try:
                parsed = json.loads(row["recipients_json"] or "[]")
            except (TypeError, ValueError):
                parsed = None
                payload_valid = False
            if payload_valid and (
                not isinstance(parsed, list)
                or not all(isinstance(item, str) for item in parsed)
            ):
                payload_valid = False
            if not payload_valid:
                report_invalid_payload_rows += 1
                if active:
                    collector.add_ambiguity(
                        category="G",
                        record_type="report_subscription",
                        record_id=rid,
                        organization_id=org_id,
                        issue_code="invalid_report_subscription_recipients",
                        reasons=["report_subscription_recipients_not_a_json_string_list"],
                        evidence={
                            "organization_id": org_id,
                            "report_type": row["report_type"],
                            "recipients_payload_valid": False,
                            "preserve_historical_configuration": True,
                        },
                        suggested_action=(
                            "Management must review the malformed recipient configuration; "
                            "do not copy recipient values into audit output or rewrite "
                            "historical configuration without approval."
                        ),
                        priority="medium",
                    )
            else:
                entries = [item.strip() for item in parsed]
                report_recipient_entry_count += len(entries)
                invalid_entries = sum(
                    1 for item in entries if not item or not EMAIL_RE.match(item)
                )
                if invalid_entries:
                    report_invalid_recipient_rows += 1
                    if active:
                        collector.add_ambiguity(
                            category="G",
                            record_type="report_subscription",
                            record_id=rid,
                            organization_id=org_id,
                            issue_code="invalid_report_subscription_recipient_entries",
                            reasons=["report_subscription_contains_invalid_recipient_entry"],
                            evidence={
                                "organization_id": org_id,
                                "report_type": row["report_type"],
                                "recipient_entry_count": len(entries),
                                "invalid_recipient_entry_count": invalid_entries,
                                "recipient_values_redacted": True,
                                "preserve_historical_configuration": True,
                            },
                            suggested_action=(
                                "Management must review the invalid recipient entries; "
                                "recipient values are intentionally excluded from the "
                                "audit manifest."
                            ),
                            priority="medium",
                        )
            if (
                active
                and org_id is not None
                and row["enabled"]
                and payload_valid
                and not entries
            ):
                report_enabled_empty_org_rows += 1
                collector.add_ambiguity(
                    category="G",
                    record_type="report_subscription",
                    record_id=rid,
                    organization_id=org_id,
                    issue_code="enabled_report_subscription_without_recipients",
                    reasons=["enabled_organization_report_subscription_has_no_recipients"],
                    evidence={
                        "organization_id": org_id,
                        "report_type": row["report_type"],
                        "enabled": bool(row["enabled"]),
                        "recipient_entry_count": 0,
                    },
                    suggested_action=(
                        "Review the enabled subscription with no recipients; preserve "
                        "the historical configuration until management decides."
                    ),
                    priority="low",
                )
            catalog_entry = REPORT_CATALOG.get(row["report_type"])
            expected_schedule = (
                catalog_entry.get("default_schedule") if catalog_entry else None
            )
            if expected_schedule is None:
                report_unknown_type_rows += 1
                if active:
                    collector.add_ambiguity(
                        category="G",
                        record_type="report_subscription",
                        record_id=rid,
                        organization_id=org_id,
                        issue_code="unknown_report_subscription_type",
                        reasons=["report_subscription_type_not_in_report_catalog"],
                        evidence={
                            "organization_id": org_id,
                            "report_type": row["report_type"],
                            "stored_schedule": row["schedule"],
                        },
                        suggested_action=(
                            "Management must confirm the legacy report type; preserve "
                            "the row and do not rewrite it automatically."
                        ),
                        priority="medium",
                    )
            elif row["schedule"] != expected_schedule:
                report_incompatible_schedule_rows += 1
                if active:
                    collector.add_ambiguity(
                        category="G",
                        record_type="report_subscription",
                        record_id=rid,
                        organization_id=org_id,
                        issue_code="incompatible_report_subscription_schedule",
                        reasons=["stored_report_schedule_differs_from_fixed_schedule"],
                        evidence={
                            "organization_id": org_id,
                            "report_type": row["report_type"],
                            "stored_schedule": row["schedule"],
                            "fixed_schedule": expected_schedule,
                            "preserve_historical_configuration": True,
                        },
                        suggested_action=(
                            "Historical schedule value is preserved; confirm whether "
                            "the subscription should remain disabled or be updated "
                            "through management approval."
                        ),
                        priority="low",
                    )
            if org_id is None and active:
                active_global_report_ids[str(row["report_type"])].append(rid)
            if org_id is None:
                collector.preserve(
                    "G",
                    "report_subscription",
                    "G_PRESERVE_REPORT_SUBSCRIPTION_GLOBAL_DEFAULT",
                    1,
                )
                if row["report_type"] == "daily_briefing" and active:
                    collector.preserve(
                        "G",
                        "report_subscription",
                        "G_PRESERVE_GLOBAL_DAILY_BRIEFING_DEFAULT",
                        1,
                    )
            else:
                collector.preserve(
                    "G",
                    "report_subscription",
                    "G_PRESERVE_REPORT_SUBSCRIPTION",
                    1,
                )
                if row["report_type"] == "daily_briefing" and active:
                    active_daily_briefing_org_ids.add(str(org_id))

        for report_type, ids in sorted(active_global_report_ids.items()):
            if len(ids) <= 1:
                continue
            for rid in sorted(ids):
                collector.add_ambiguity(
                    category="G",
                    record_type="report_subscription",
                    record_id=rid,
                    organization_id=None,
                    issue_code="duplicate_active_global_report_subscription",
                    reasons=[
                        "multiple_active_global_report_subscriptions_for_same_report_type"
                    ],
                    evidence={
                        "report_type": report_type,
                        "active_global_sibling_ids": sorted(ids),
                        "preserve_global_default_rows": True,
                    },
                    suggested_action=(
                        "Management must determine which global default, if any, is "
                        "authoritative; preserve all rows and do not delete or assign "
                        "them to a default organization automatically."
                    ),
                    priority="medium",
                )

        legacy_daily_briefing_org_count = 0
        legacy_daily_briefing_recipient_entries = 0
        legacy_daily_briefing_without_subscription = 0
        for org_id, org in sorted(orgs.items()):
            if org_id in excluded_orgs:
                continue
            raw_recipients = str(org.get("daily_briefing_emails") or "").strip()
            if not raw_recipients or raw_recipients == "[]":
                continue
            legacy_daily_briefing_org_count += 1
            entries = [part.strip() for part in raw_recipients.split(",") if part.strip()]
            legacy_daily_briefing_recipient_entries += len(entries)
            if org_id not in active_daily_briefing_org_ids:
                legacy_daily_briefing_without_subscription += 1
                collector.add_ambiguity(
                    category="G",
                    record_type="organization",
                    record_id=org_id,
                    display_name=str(org.get("name") or org_id),
                    organization_id=org_id,
                    issue_code=(
                        "legacy_daily_briefing_recipients_without_active_subscription"
                    ),
                    reasons=[
                        "retired_daily_briefing_emails_present_without_active_daily_briefing_subscription"
                    ],
                    evidence={
                        "legacy_recipient_count": len(entries),
                        "retired_column_preserved": True,
                        "active_daily_briefing_subscription": False,
                        "recipient_values_redacted": True,
                    },
                    suggested_action=(
                        "Review whether an active daily_briefing subscription is "
                        "required; preserve organizations.daily_briefing_emails and "
                        "do not rewrite historical recipient configuration without "
                        "approval."
                    ),
                    priority="low",
                )

        collector.record_totals["report_subscriptions"] = len(report_subscription_rows)
        collector.excluded_scopes["record_counts"]["report_subscriptions"] = report_excluded_rows
        extended_coverage["report_subscriptions"] = {
            "total_rows": len(report_subscription_rows),
            "global_rows": report_global_rows,
            "organization_rows": report_org_rows,
            "soft_deleted_rows": report_soft_deleted_rows,
            "excluded_scope_rows": report_excluded_rows,
            "recipient_entry_count": report_recipient_entry_count,
            "invalid_payload_rows": report_invalid_payload_rows,
            "invalid_recipient_entry_rows": report_invalid_recipient_rows,
            "incompatible_schedule_rows": report_incompatible_schedule_rows,
            "unknown_report_type_rows": report_unknown_type_rows,
            "enabled_organization_subscription_without_recipients_rows": report_enabled_empty_org_rows,
            "duplicate_active_global_report_types": sorted(
                rt for rt, ids in active_global_report_ids.items() if len(ids) > 1
            ),
            "recipient_values_redacted": True,
        }
        extended_coverage["organization_daily_briefing_legacy"] = {
            "organizations_with_legacy_recipients": legacy_daily_briefing_org_count,
            "legacy_recipient_entry_count": legacy_daily_briefing_recipient_entries,
            "approved_in_scope_without_active_subscription": legacy_daily_briefing_without_subscription,
            "recipient_values_redacted": True,
            "retired_column_preserved": True,
        }

        # ── Communication suppressions, consents and governance ─────────────
        suppression_stats = await conn.fetchrow(
            """
            SELECT COUNT(*)::int AS total_rows,
                   COUNT(*) FILTER (WHERE organization_id IS NULL)::int AS global_rows,
                   COUNT(*) FILTER (WHERE organization_id IS NOT NULL)::int AS organization_rows,
                   COUNT(*) FILTER (WHERE organization_id = ANY($1::TEXT[]))::int AS excluded_scope_rows,
                   COUNT(*) FILTER (WHERE revoked_at IS NULL)::int AS active_rows,
                   COUNT(*) FILTER (WHERE revoked_at IS NOT NULL)::int AS revoked_rows,
                   COUNT(*) FILTER (WHERE revoked_at IS NOT NULL AND revoked_by_operator_id IS NOT NULL)::int AS revoked_with_operator_evidence,
                   COUNT(*) FILTER (WHERE revoked_at IS NOT NULL AND revoked_by_operator_id IS NULL)::int AS legacy_revoked_without_operator_evidence
            FROM communication_suppressions
            """,
            excluded_org_list,
        )
        suppression_groups = await conn.fetch(
            """
            SELECT (revoked_at IS NULL) AS active, source, reason,
                   COUNT(*)::int AS row_count
            FROM communication_suppressions
            GROUP BY 1, 2, 3
            ORDER BY 1, 2, 3 NULLS LAST
            """
        )
        suppression_provenance: dict[str, dict[str, int]] = {
            "protected_consent": {"active": 0, "revoked": 0},
            "unknown_provenance": {"active": 0, "revoked": 0},
            "administrative_manual": {"active": 0, "revoked": 0},
        }
        for group in suppression_groups:
            policy = classify_suppression_revocation(
                {"source": group["source"], "reason": group["reason"]}
            )
            slot = "active" if group["active"] else "revoked"
            suppression_provenance.setdefault(policy.category, {"active": 0, "revoked": 0})
            suppression_provenance[policy.category][slot] += int(group["row_count"])
        collector.preserve(
            "G",
            "communication_suppression",
            "G_PRESERVE_COMMUNICATION_SUPPRESSION",
            max(0, int(suppression_stats["total_rows"]) - int(suppression_stats["excluded_scope_rows"])),
        )
        suppression_operator_anomalies = await conn.fetch(
            """
            SELECT s.id AS record_id, s.organization_id,
                   s.revoked_by_operator_id AS operator_id,
                   (o.id IS NULL) AS operator_missing,
                   o.organization_id AS operator_organization_id
            FROM communication_suppressions s
            LEFT JOIN operators o ON o.id = s.revoked_by_operator_id
            WHERE s.revoked_by_operator_id IS NOT NULL
              AND (s.organization_id IS NULL OR s.organization_id = ANY($1::TEXT[]))
              AND (
                  o.id IS NULL
                  OR (
                      s.organization_id IS NOT NULL
                      AND o.organization_id IS DISTINCT FROM s.organization_id
                  )
              )
            ORDER BY s.id
            """,
            valid_org_list,
        )
        for row in suppression_operator_anomalies:
            ref = {
                "reference": "revoked_by_operator_id",
                "parent_id": row["operator_id"],
                "role": "historical_revocation_actor",
            }
            if row["operator_organization_id"] is not None:
                ref["parent_organization_id"] = row["operator_organization_id"]
            if row["operator_missing"]:
                emit_reference_issues(
                    record_type="communication_suppression",
                    record_id=str(row["record_id"]),
                    organization_id=row["organization_id"],
                    missing=[ref],
                    priority="medium",
                )
            else:
                emit_reference_issues(
                    record_type="communication_suppression",
                    record_id=str(row["record_id"]),
                    organization_id=row["organization_id"],
                    cross=[ref],
                    priority="medium",
                )
        suppression_source_anomalies = await conn.fetch(
            """
            SELECT s.id AS record_id, s.organization_id,
                   s.source_entity_type, s.source_entity_id,
                   l.id IS NULL AS lead_missing,
                   a.id IS NULL AS agent_missing,
                   b.id IS NULL AS buyer_missing,
                   l.organization_id AS lead_organization_id,
                   a.organization_id AS agent_organization_id,
                   b.organization_id AS buyer_organization_id
            FROM communication_suppressions s
            LEFT JOIN leads l
              ON s.source_entity_type IN ('lead', 'prospect')
             AND l.id = s.source_entity_id
            LEFT JOIN agents a
              ON s.source_entity_type = 'agent'
             AND a.id = s.source_entity_id
            LEFT JOIN buyers b
              ON s.source_entity_type = 'buyer'
             AND b.id = s.source_entity_id
            WHERE s.source_entity_id IS NOT NULL
              AND s.source_entity_type IN ('lead', 'prospect', 'agent', 'buyer')
              AND (s.organization_id IS NULL OR s.organization_id = ANY($1::TEXT[]))
              AND (
                  (s.source_entity_type IN ('lead', 'prospect') AND l.id IS NULL)
                  OR (s.source_entity_type = 'agent' AND a.id IS NULL)
                  OR (s.source_entity_type = 'buyer' AND b.id IS NULL)
                  OR (
                      s.organization_id IS NOT NULL
                      AND l.organization_id IS NOT NULL
                      AND l.organization_id <> s.organization_id
                  )
                  OR (
                      s.organization_id IS NOT NULL
                      AND a.organization_id IS NOT NULL
                      AND a.organization_id <> s.organization_id
                  )
                  OR (
                      s.organization_id IS NOT NULL
                      AND b.organization_id IS NOT NULL
                      AND b.organization_id <> s.organization_id
                  )
              )
            ORDER BY s.id
            """,
            valid_org_list,
        )
        for row in suppression_source_anomalies:
            entity_type = row["source_entity_type"]
            parent_org = row["lead_organization_id"]
            parent_missing = bool(row["lead_missing"])
            if entity_type == "agent":
                parent_org = row["agent_organization_id"]
                parent_missing = bool(row["agent_missing"])
            elif entity_type == "buyer":
                parent_org = row["buyer_organization_id"]
                parent_missing = bool(row["buyer_missing"])
            ref = {
                "reference": f"source_entity_{entity_type}",
                "parent_id": row["source_entity_id"],
                "role": "suppression_source_reference",
            }
            if parent_org is not None:
                ref["parent_organization_id"] = parent_org
            if parent_missing:
                emit_reference_issues(
                    record_type="communication_suppression",
                    record_id=str(row["record_id"]),
                    organization_id=row["organization_id"],
                    missing=[ref],
                    priority="low",
                )
            elif parent_org is not None and row["organization_id"] is not None:
                emit_reference_issues(
                    record_type="communication_suppression",
                    record_id=str(row["record_id"]),
                    organization_id=row["organization_id"],
                    cross=[ref],
                    priority="medium",
                )

        consent_stats = await conn.fetchrow(
            """
            SELECT COUNT(*)::int AS total_rows,
                   COUNT(*) FILTER (WHERE organization_id IS NULL)::int AS global_rows,
                   COUNT(*) FILTER (WHERE organization_id IS NOT NULL)::int AS organization_rows,
                   COUNT(*) FILTER (WHERE organization_id = ANY($1::TEXT[]))::int AS excluded_scope_rows,
                   COUNT(*) FILTER (WHERE status = 'granted')::int AS granted_rows,
                   COUNT(*) FILTER (WHERE status = 'revoked')::int AS revoked_rows
            FROM communication_consents
            """,
            excluded_org_list,
        )
        consent_channel_rows = await conn.fetch(
            """
            SELECT channel, status, COUNT(*)::int AS row_count
            FROM communication_consents
            GROUP BY 1, 2
            ORDER BY 1, 2
            """
        )
        collector.preserve(
            "G",
            "communication_consent",
            "G_PRESERVE_COMMUNICATION_CONSENT",
            max(0, int(consent_stats["total_rows"]) - int(consent_stats["excluded_scope_rows"])),
        )
        consent_state_anomalies = await conn.fetch(
            """
            SELECT id AS record_id, organization_id, status,
                   revoked_at IS NOT NULL AS has_revocation_timestamp
            FROM communication_consents
            WHERE (organization_id IS NULL OR organization_id = ANY($1::TEXT[]))
              AND (
                  (status = 'revoked' AND revoked_at IS NULL)
                  OR (status = 'granted' AND revoked_at IS NOT NULL)
              )
            ORDER BY id
            """,
            valid_org_list,
        )
        for row in consent_state_anomalies:
            collector.add_ambiguity(
                category="G",
                record_type="communication_consent",
                record_id=str(row["record_id"]),
                organization_id=row["organization_id"],
                issue_code="inconsistent_consent_revocation_state",
                reasons=[
                    "consent_status_disagrees_with_revocation_timestamp_presence"
                ],
                evidence={
                    "status": row["status"],
                    "has_revocation_timestamp": bool(row["has_revocation_timestamp"]),
                    "historical_record_preserved": True,
                    "address_key_redacted": True,
                },
                suggested_action=(
                    "Management must determine the authoritative consent state; "
                    "preserve the record and do not fabricate revocation evidence."
                ),
                priority="high",
            )
        consent_entity_anomalies = await conn.fetch(
            """
            SELECT c.id AS record_id, c.organization_id, c.entity_type, c.entity_id,
                   l.id IS NULL AS lead_missing,
                   a.id IS NULL AS agent_missing,
                   b.id IS NULL AS buyer_missing,
                   l.organization_id AS lead_organization_id,
                   a.organization_id AS agent_organization_id,
                   b.organization_id AS buyer_organization_id
            FROM communication_consents c
            LEFT JOIN leads l
              ON c.entity_type IN ('lead', 'prospect')
             AND l.id = c.entity_id
            LEFT JOIN agents a
              ON c.entity_type = 'agent'
             AND a.id = c.entity_id
            LEFT JOIN buyers b
              ON c.entity_type = 'buyer'
             AND b.id = c.entity_id
            WHERE c.entity_id IS NOT NULL
              AND c.entity_type IN ('lead', 'prospect', 'agent', 'buyer')
              AND (c.organization_id IS NULL OR c.organization_id = ANY($1::TEXT[]))
              AND (
                  (c.entity_type IN ('lead', 'prospect') AND l.id IS NULL)
                  OR (c.entity_type = 'agent' AND a.id IS NULL)
                  OR (c.entity_type = 'buyer' AND b.id IS NULL)
                  OR (
                      c.organization_id IS NOT NULL
                      AND l.organization_id IS NOT NULL
                      AND l.organization_id <> c.organization_id
                  )
                  OR (
                      c.organization_id IS NOT NULL
                      AND a.organization_id IS NOT NULL
                      AND a.organization_id <> c.organization_id
                  )
                  OR (
                      c.organization_id IS NOT NULL
                      AND b.organization_id IS NOT NULL
                      AND b.organization_id <> c.organization_id
                  )
              )
            ORDER BY c.id
            """,
            valid_org_list,
        )
        for row in consent_entity_anomalies:
            entity_type = row["entity_type"]
            parent_org = row["lead_organization_id"]
            parent_missing = bool(row["lead_missing"])
            if entity_type == "agent":
                parent_org = row["agent_organization_id"]
                parent_missing = bool(row["agent_missing"])
            elif entity_type == "buyer":
                parent_org = row["buyer_organization_id"]
                parent_missing = bool(row["buyer_missing"])
            ref = {
                "reference": f"entity_{entity_type}",
                "parent_id": row["entity_id"],
                "role": "consent_entity_reference",
            }
            if parent_org is not None:
                ref["parent_organization_id"] = parent_org
            if parent_missing:
                emit_reference_issues(
                    record_type="communication_consent",
                    record_id=str(row["record_id"]),
                    organization_id=row["organization_id"],
                    missing=[ref],
                    priority="low",
                )
            elif parent_org is not None and row["organization_id"] is not None:
                emit_reference_issues(
                    record_type="communication_consent",
                    record_id=str(row["record_id"]),
                    organization_id=row["organization_id"],
                    cross=[ref],
                    priority="medium",
                )

        designation_stats = await conn.fetchrow(
            """
            SELECT COUNT(*)::int AS total_rows,
                   COUNT(*) FILTER (WHERE removed_at IS NULL AND suspended_at IS NULL)::int AS active_rows,
                   COUNT(*) FILTER (WHERE removed_at IS NULL AND suspended_at IS NOT NULL)::int AS suspended_rows,
                   COUNT(*) FILTER (WHERE removed_at IS NOT NULL)::int AS removed_rows
            FROM system_owner_designations
            """
        )
        designation_operator_anomalies = await conn.fetch(
            """
            SELECT d.id AS record_id, d.operator_id AS operator_id
            FROM system_owner_designations d
            LEFT JOIN operators o ON o.id = d.operator_id
            WHERE o.id IS NULL
            ORDER BY d.id
            """
        )
        for row in designation_operator_anomalies:
            emit_reference_issues(
                record_type="system_owner_designation",
                record_id=str(row["record_id"]),
                organization_id=None,
                missing=[
                    {
                        "reference": "operator_id",
                        "parent_id": row["operator_id"],
                        "role": "governance_designation_reference",
                    }
                ],
                priority="medium",
            )
        # nosemgrep: python.lang.security.audit.sqli.asyncpg-sqli.asyncpg-sqli
        grant_classification_rows = await conn.fetch(
            f"""
            SELECT grant_row.effective_status,
                   grant_row.outstanding,
                   grant_row.effective,
                   COUNT(*)::int AS row_count
            FROM ({_GRANT_SELECT_SQL}) AS grant_row
            GROUP BY grant_row.effective_status,
                     grant_row.outstanding,
                     grant_row.effective
            ORDER BY grant_row.effective_status,
                     grant_row.outstanding,
                     grant_row.effective
            """
        )
        grant_status_counts: dict[str, int] = defaultdict(int)
        grant_total_rows = 0
        grant_outstanding_rows = 0
        grant_effective_rows = 0
        for row in grant_classification_rows:
            count = int(row["row_count"])
            grant_total_rows += count
            grant_status_counts[str(row["effective_status"])] += count
            if row["outstanding"]:
                grant_outstanding_rows += count
            if row["effective"]:
                grant_effective_rows += count
        grant_historical_ineffective_rows = sum(
            grant_status_counts.get(status, 0)
            for status in (
                "designation_unbound",
                "designation_missing",
                "designation_mismatch",
                "designation_removed",
                "designation_suspended",
                "grantor_ineligible",
                "delegate_ineligible",
            )
        )
        grant_stats = {
            "total_rows": grant_total_rows,
            "outstanding_rows": grant_outstanding_rows,
            "active_rows": grant_effective_rows,
            "effective_rows": grant_effective_rows,
            "suspended_rows": grant_status_counts.get("suspended", 0),
            "revoked_rows": grant_status_counts.get("revoked", 0),
            "legacy_unbound_designation_rows": grant_status_counts.get(
                "designation_unbound", 0
            ),
            "historical_ineffective_rows": grant_historical_ineffective_rows,
            "effective_status_counts": dict(sorted(grant_status_counts.items())),
        }
        grant_operator_anomalies = await conn.fetch(
            """
            SELECT g.id AS record_id, 'delegate_operator_id' AS column_name,
                   g.delegate_operator_id AS operator_id
            FROM global_suppression_grants g
            LEFT JOIN operators o ON o.id = g.delegate_operator_id
            WHERE o.id IS NULL
            UNION ALL
            SELECT g.id, 'granted_by_operator_id', g.granted_by_operator_id
            FROM global_suppression_grants g
            LEFT JOIN operators o ON o.id = g.granted_by_operator_id
            WHERE o.id IS NULL
            UNION ALL
            SELECT g.id, 'revoked_by_operator_id', g.revoked_by_operator_id
            FROM global_suppression_grants g
            LEFT JOIN operators o ON o.id = g.revoked_by_operator_id
            WHERE g.revoked_by_operator_id IS NOT NULL AND o.id IS NULL
            ORDER BY 1, 2
            """
        )
        grant_operator_grouped: dict[str, list[dict[str, Any]]] = defaultdict(list)
        for row in grant_operator_anomalies:
            grant_operator_grouped[str(row["record_id"])].append(
                {
                    "reference": row["column_name"],
                    "parent_id": row["operator_id"],
                    "role": "governance_grant_operator_reference",
                }
            )
        for rid, missing_refs in sorted(grant_operator_grouped.items()):
            emit_reference_issues(
                record_type="global_suppression_grant",
                record_id=rid,
                organization_id=None,
                missing=missing_refs,
                priority="medium",
            )
        # nosemgrep: python.lang.security.audit.sqli.asyncpg-sqli.asyncpg-sqli
        grant_designation_anomalies = await conn.fetch(
            f"""
            SELECT g.id AS record_id,
                   g.granted_by_designation_id,
                   g.granted_by_operator_id,
                   g.granted_at, g.suspended_at, g.revoked_at,
                   d.id IS NULL AS designation_missing,
                   d.operator_id AS designation_operator_id,
                   d.removed_at AS designation_removed_at,
                   d.suspended_at AS designation_suspended_at,
                   ({_GRANT_EFFECTIVE_STATUS_SQL}) AS effective_status
            FROM global_suppression_grants g
            LEFT JOIN system_owner_designations d
              ON d.id = g.granted_by_designation_id
            LEFT JOIN operators go ON go.id = g.granted_by_operator_id
            LEFT JOIN organizations gorg ON gorg.id = go.organization_id
            LEFT JOIN operators de ON de.id = g.delegate_operator_id
            LEFT JOIN organizations dorg ON dorg.id = de.organization_id
            WHERE ({_GRANT_EFFECTIVE_STATUS_SQL})
                  IN ('designation_missing', 'designation_mismatch')
            ORDER BY g.id
            """
        )
        for row in grant_designation_anomalies:
            reasons: list[str] = []
            if row["effective_status"] == "designation_missing":
                reasons.append("grant_designation_record_missing")
            elif row["effective_status"] == "designation_mismatch":
                reasons.append("grant_designation_operator_differs_from_grantor")
            else:
                continue
            collector.add_ambiguity(
                category="G",
                record_type="global_suppression_grant",
                record_id=str(row["record_id"]),
                organization_id=None,
                issue_code="governance_grant_designation_inconsistency",
                reasons=reasons,
                evidence={
                    "granted_by_designation_id": row["granted_by_designation_id"],
                    "granted_by_operator_id": row["granted_by_operator_id"],
                    "designation_operator_id": row["designation_operator_id"],
                    "effective_status": row["effective_status"],
                    "granted_at": row["granted_at"],
                    "grant_suspended_at": row["suspended_at"],
                    "grant_revoked_at": row["revoked_at"],
                    "designation_removed_at": row["designation_removed_at"],
                    "designation_suspended_at": row["designation_suspended_at"],
                    "historical_record_preserved": True,
                },
                suggested_action=(
                    "Management must review the global suppression grant "
                    "authorization provenance; do not fabricate designations or "
                    "silently reactivate the grant."
                ),
                priority="high",
            )
        governance_log_stats = await conn.fetchrow(
            """
            SELECT COUNT(*)::int AS total_rows,
                   COUNT(*) FILTER (WHERE organization_id IS NULL)::int AS global_rows,
                   COUNT(*) FILTER (WHERE organization_id = ANY($1::TEXT[]))::int AS excluded_scope_rows
            FROM governance_audit_log
            """,
            excluded_org_list,
        )
        governance_log_action_rows = await conn.fetch(
            """
            SELECT action, COUNT(*)::int AS row_count
            FROM governance_audit_log
            GROUP BY action
            ORDER BY action
            """
        )
        collector.preserve(
            "G",
            "governance_audit_log",
            "G_PRESERVE_GOVERNANCE_AUDIT_LOG",
            max(0, int(governance_log_stats["total_rows"]) - int(governance_log_stats["excluded_scope_rows"])),
        )
        collector.preserve(
            "G",
            "system_owner_designation",
            "G_PRESERVE_SYSTEM_OWNER_DESIGNATION",
            int(designation_stats["total_rows"]),
        )
        collector.preserve(
            "G",
            "global_suppression_grant",
            "G_PRESERVE_GLOBAL_SUPPRESSION_GRANT",
            int(grant_stats["total_rows"]),
        )
        governance_log_operator_anomalies = await conn.fetch(
            """
            SELECT g.id AS record_id, g.organization_id,
                   'actor_operator_id' AS column_name,
                   g.actor_operator_id AS operator_id
            FROM governance_audit_log g
            LEFT JOIN operators o ON o.id = g.actor_operator_id
            WHERE g.actor_operator_id IS NOT NULL
              AND (g.organization_id IS NULL OR g.organization_id = ANY($1::TEXT[]))
              AND o.id IS NULL
            UNION ALL
            SELECT g.id, g.organization_id, 'target_operator_id',
                   g.target_operator_id
            FROM governance_audit_log g
            LEFT JOIN operators o ON o.id = g.target_operator_id
            WHERE g.target_operator_id IS NOT NULL
              AND (g.organization_id IS NULL OR g.organization_id = ANY($1::TEXT[]))
              AND o.id IS NULL
            ORDER BY 1, 3
            """,
            valid_org_list,
        )
        governance_log_grouped: dict[str, dict[str, Any]] = {}
        for row in governance_log_operator_anomalies:
            rid = str(row["record_id"])
            bucket = governance_log_grouped.setdefault(
                rid,
                {"organization_id": row["organization_id"], "refs": []},
            )
            bucket["refs"].append(
                {
                    "reference": row["column_name"],
                    "parent_id": row["operator_id"],
                    "role": "historical_audit_actor_reference",
                }
            )
        for rid, bucket in sorted(governance_log_grouped.items()):
            emit_reference_issues(
                record_type="governance_audit_log",
                record_id=rid,
                organization_id=bucket["organization_id"],
                missing=bucket["refs"],
                priority="low",
            )

        collector.record_totals["communication_suppressions"] = int(
            suppression_stats["total_rows"]
        )
        collector.record_totals["communication_consents"] = int(
            consent_stats["total_rows"]
        )
        collector.record_totals["system_owner_designations"] = int(
            designation_stats["total_rows"]
        )
        collector.record_totals["global_suppression_grants"] = int(
            grant_stats["total_rows"]
        )
        collector.record_totals["governance_audit_log"] = int(
            governance_log_stats["total_rows"]
        )
        for key, stats in (
            ("communication_suppressions", suppression_stats),
            ("communication_consents", consent_stats),
            ("governance_audit_log", governance_log_stats),
        ):
            collector.excluded_scopes["record_counts"][key] = int(
                stats["excluded_scope_rows"]
            )
        extended_coverage["communication_governance"] = {
            "suppressions": {
                "total_rows": int(suppression_stats["total_rows"]),
                "global_rows": int(suppression_stats["global_rows"]),
                "organization_rows": int(suppression_stats["organization_rows"]),
                "excluded_scope_rows": int(suppression_stats["excluded_scope_rows"]),
                "active_rows": int(suppression_stats["active_rows"]),
                "revoked_rows": int(suppression_stats["revoked_rows"]),
                "revocation_history": {
                    "revoked_with_operator_evidence_rows": int(
                        suppression_stats["revoked_with_operator_evidence"]
                    ),
                    "legacy_revoked_without_operator_evidence_rows": int(
                        suppression_stats["legacy_revoked_without_operator_evidence"]
                    ),
                },
                "protected_provenance": {
                    key: dict(sorted(slot_counts.items()))
                    for key, slot_counts in sorted(suppression_provenance.items())
                },
                "address_key_redacted": True,
            },
            "consents": {
                "total_rows": int(consent_stats["total_rows"]),
                "global_rows": int(consent_stats["global_rows"]),
                "organization_rows": int(consent_stats["organization_rows"]),
                "excluded_scope_rows": int(consent_stats["excluded_scope_rows"]),
                "granted_rows": int(consent_stats["granted_rows"]),
                "revoked_rows": int(consent_stats["revoked_rows"]),
                "channel_status_counts": {
                    f"{row['channel']}:{row['status']}": int(row["row_count"])
                    for row in consent_channel_rows
                },
                "address_key_redacted": True,
            },
            "governance": {
                "system_owner_designations": {
                    "total_rows": int(designation_stats["total_rows"]),
                    "active_rows": int(designation_stats["active_rows"]),
                    "suspended_rows": int(designation_stats["suspended_rows"]),
                    "removed_rows": int(designation_stats["removed_rows"]),
                },
                "global_suppression_grants": {
                    "total_rows": int(grant_stats["total_rows"]),
                    "outstanding_rows": int(grant_stats["outstanding_rows"]),
                    "active_rows": int(grant_stats["active_rows"]),
                    "effective_rows": int(grant_stats["effective_rows"]),
                    "suspended_rows": int(grant_stats["suspended_rows"]),
                    "revoked_rows": int(grant_stats["revoked_rows"]),
                    "historical_ineffective_rows": int(
                        grant_stats["historical_ineffective_rows"]
                    ),
                    "legacy_unbound_designation_rows": int(
                        grant_stats["legacy_unbound_designation_rows"]
                    ),
                    "effective_status_counts": grant_stats["effective_status_counts"],
                },
                "governance_audit_log": {
                    "total_rows": int(governance_log_stats["total_rows"]),
                    "global_rows": int(governance_log_stats["global_rows"]),
                    "excluded_scope_rows": int(governance_log_stats["excluded_scope_rows"]),
                    "action_counts": {
                        str(row["action"]): int(row["row_count"])
                        for row in governance_log_action_rows
                    },
                },
            },
        }

        # ── Deal receipts, expenses and deal coordination/history records ────
        receipt_stats = await conn.fetchrow(
            """
            SELECT COUNT(*)::int AS total_rows,
                   COUNT(*) FILTER (WHERE organization_id = ANY($1::TEXT[]))::int AS excluded_scope_rows,
                   COUNT(*) FILTER (WHERE status = 'active')::int AS active_rows,
                   COUNT(*) FILTER (WHERE status = 'voided')::int AS voided_rows,
                   COUNT(*) FILTER (
                       WHERE status = 'voided'
                         AND (
                             voided_at IS NULL
                             OR void_reason IS NULL
                             OR length(btrim(void_reason)) = 0
                         )
                   )::int AS voided_missing_evidence_rows
            FROM deal_receipts
            """,
            excluded_org_list,
        )
        collector.preserve(
            "G",
            "deal_receipt",
            "G_PRESERVE_DEAL_RECEIPT",
            max(0, int(receipt_stats["total_rows"]) - int(receipt_stats["excluded_scope_rows"])),
        )
        receipt_reference_anomalies = await conn.fetch(
            """
            SELECT r.id AS record_id, r.organization_id, r.deal_id, r.lead_id,
                   r.status,
                   d.id IS NULL AS deal_missing,
                   l.id IS NULL AS lead_missing,
                   d.organization_id AS deal_organization_id,
                   l.organization_id AS lead_organization_id,
                   d.lead_id AS deal_lead_id
            FROM deal_receipts r
            LEFT JOIN deals d ON d.id = r.deal_id
            LEFT JOIN leads l ON l.id = r.lead_id
            WHERE r.organization_id = ANY($1::TEXT[])
              AND (
                  d.id IS NULL
                  OR l.id IS NULL
                  OR d.organization_id IS DISTINCT FROM r.organization_id
                  OR l.organization_id IS DISTINCT FROM r.organization_id
                  OR (
                      d.id IS NOT NULL
                      AND l.id IS NOT NULL
                      AND d.lead_id IS DISTINCT FROM r.lead_id
                  )
              )
            ORDER BY r.id
            """,
            valid_org_list,
        )
        for row in receipt_reference_anomalies:
            missing: list[dict[str, Any]] = []
            cross: list[dict[str, Any]] = []
            if row["deal_missing"]:
                missing.append(
                    {
                        "reference": "deal",
                        "parent_id": row["deal_id"],
                        "role": "financial_reference",
                    }
                )
            if row["lead_missing"]:
                missing.append(
                    {
                        "reference": "lead",
                        "parent_id": row["lead_id"],
                        "role": "financial_reference",
                    }
                )
            if (
                not row["deal_missing"]
                and row["deal_organization_id"] != row["organization_id"]
            ):
                cross.append(
                    {
                        "reference": "deal",
                        "parent_id": row["deal_id"],
                        "role": "financial_reference",
                        "parent_organization_id": row["deal_organization_id"],
                    }
                )
            if (
                not row["lead_missing"]
                and row["lead_organization_id"] is not None
                and row["lead_organization_id"] != row["organization_id"]
            ):
                cross.append(
                    {
                        "reference": "lead",
                        "parent_id": row["lead_id"],
                        "role": "financial_reference",
                        "parent_organization_id": row["lead_organization_id"],
                    }
                )
            emit_reference_issues(
                record_type="deal_receipt",
                record_id=str(row["record_id"]),
                organization_id=row["organization_id"],
                missing=missing,
                cross=cross,
                priority="high",
            )
            if (
                not row["deal_missing"]
                and not row["lead_missing"]
                and row["deal_lead_id"] is not None
                and row["deal_lead_id"] != row["lead_id"]
            ):
                collector.add_ambiguity(
                    category="G",
                    record_type="deal_receipt",
                    record_id=str(row["record_id"]),
                    organization_id=row["organization_id"],
                    issue_code="financial_integrity_inconsistency",
                    reasons=["deal_receipt_lead_id_differs_from_deal_lead_id"],
                    evidence={
                        "deal_id": row["deal_id"],
                        "receipt_lead_id": row["lead_id"],
                        "deal_lead_id": row["deal_lead_id"],
                        "financial_values_redacted": True,
                    },
                    suggested_action=(
                        "Management must review the receipt-to-deal/lead association "
                        "before any reconciliation or schema hardening; preserve "
                        "financial records and do not rewrite amounts or history."
                    ),
                    priority="high",
                )
        receipt_void_anomalies = await conn.fetch(
            """
            SELECT id AS record_id, organization_id, status,
                   voided_at IS NOT NULL AS has_voided_at,
                   (void_reason IS NOT NULL AND length(btrim(void_reason)) > 0)
                       AS has_void_reason,
                   voided_by_operator_id IS NOT NULL AS has_voided_by
            FROM deal_receipts
            WHERE organization_id = ANY($1::TEXT[])
              AND (
                  (
                      status = 'voided'
                      AND (
                          voided_at IS NULL
                          OR void_reason IS NULL
                          OR length(btrim(void_reason)) = 0
                      )
                  )
                  OR (
                      status = 'active'
                      AND (
                          voided_at IS NOT NULL
                          OR void_reason IS NOT NULL
                          OR voided_by_operator_id IS NOT NULL
                      )
                  )
              )
            ORDER BY id
            """,
            valid_org_list,
        )
        for row in receipt_void_anomalies:
            collector.add_ambiguity(
                category="G",
                record_type="deal_receipt",
                record_id=str(row["record_id"]),
                organization_id=row["organization_id"],
                issue_code="financial_integrity_inconsistency",
                reasons=["deal_receipt_void_state_and_void_evidence_are_inconsistent"],
                evidence={
                    "status": row["status"],
                    "has_voided_at": bool(row["has_voided_at"]),
                    "has_void_reason": bool(row["has_void_reason"]),
                    "has_voided_by": bool(row["has_voided_by"]),
                    "financial_values_redacted": True,
                    "historical_record_preserved": True,
                },
                suggested_action=(
                    "Management must review receipt void state and audit evidence "
                    "before reconciliation; preserve financial history and do not "
                    "fabricate void evidence."
                ),
                priority="high" if row["status"] == "active" else "medium",
            )

        expense_stats = await conn.fetchrow(
            """
            SELECT COUNT(*)::int AS total_rows,
                   COUNT(*) FILTER (WHERE organization_id IS NULL)::int AS null_organization_rows,
                   COUNT(*) FILTER (WHERE deleted_at IS NOT NULL)::int AS soft_deleted_rows,
                   COUNT(*) FILTER (WHERE organization_id = ANY($1::TEXT[]))::int AS excluded_scope_rows
            FROM expense_items
            """,
            excluded_org_list,
        )
        expense_null_org_rows = await conn.fetch(
            "SELECT id, deleted_at FROM expense_items "
            "WHERE organization_id IS NULL ORDER BY id"
        )
        collector.preserve(
            "G",
            "expense_item",
            "G_PRESERVE_EXPENSE_ITEM",
            max(0, int(expense_stats["total_rows"]) - int(expense_stats["excluded_scope_rows"])),
        )
        for row in expense_null_org_rows:
            collector.add_ambiguity(
                category="G",
                record_type="expense_item",
                record_id=str(row["id"]),
                organization_id=None,
                issue_code="unexplained_null_organization",
                reasons=["expense_item_has_null_organization"],
                evidence={
                    "deleted_at": row["deleted_at"],
                    "financial_values_redacted": True,
                    "historical_record_preserved": True,
                },
                suggested_action=(
                    "Management must identify the owning organization from source "
                    "records; preserve the expense row and do not blanket-assign "
                    "to the default organization."
                ),
                priority="medium",
            )

        deal_event_stats = await conn.fetchrow(
            """
            SELECT COUNT(*)::int AS total_rows,
                   COUNT(*) FILTER (WHERE organization_id = ANY($1::TEXT[]))::int AS excluded_scope_rows
            FROM deal_events
            """,
            excluded_org_list,
        )
        deal_event_type_rows = await conn.fetch(
            """
            SELECT event_type, COUNT(*)::int AS row_count
            FROM deal_events GROUP BY event_type ORDER BY event_type
            """
        )
        deal_event_anomalies = await conn.fetch(
            """
            SELECT e.id AS record_id, e.organization_id,
                   e.deal_id, e.lead_id, e.buyer_id,
                   d.id IS NULL AS deal_missing,
                   l.id IS NULL AS lead_missing,
                   b.id IS NULL AS buyer_missing,
                   d.organization_id AS deal_organization_id,
                   d.lead_id AS deal_lead_id,
                   l.organization_id AS lead_organization_id,
                   b.organization_id AS buyer_organization_id
            FROM deal_events e
            LEFT JOIN deals d ON d.id = e.deal_id
            LEFT JOIN leads l ON l.id = e.lead_id
            LEFT JOIN buyers b ON b.id = e.buyer_id
            WHERE e.organization_id = ANY($1::TEXT[])
              AND (
                  d.id IS NULL OR l.id IS NULL
                  OR d.organization_id IS DISTINCT FROM e.organization_id
                  OR l.organization_id IS DISTINCT FROM e.organization_id
                  OR (
                      d.id IS NOT NULL
                      AND e.lead_id IS DISTINCT FROM d.lead_id
                  )
                  OR (
                      e.buyer_id IS NOT NULL
                      AND (
                          b.id IS NULL
                          OR (
                              b.organization_id IS NOT NULL
                              AND b.organization_id <> e.organization_id
                          )
                      )
                  )
              )
            ORDER BY e.id
            """,
            valid_org_list,
        )
        for row in deal_event_anomalies:
            missing: list[dict[str, Any]] = []
            cross: list[dict[str, Any]] = []
            for reference, flag, parent_id, parent_org in (
                ("deal", row["deal_missing"], row["deal_id"], row["deal_organization_id"]),
                ("lead", row["lead_missing"], row["lead_id"], row["lead_organization_id"]),
                ("buyer", row["buyer_missing"], row["buyer_id"], row["buyer_organization_id"]),
            ):
                if parent_id is None:
                    continue
                if flag:
                    missing.append(
                        {
                            "reference": reference,
                            "parent_id": parent_id,
                            "role": "event_parent_reference",
                        }
                    )
                elif (
                    parent_org is not None
                    and parent_org != row["organization_id"]
                ):
                    cross.append(
                        {
                            "reference": reference,
                            "parent_id": parent_id,
                            "role": "event_parent_reference",
                            "parent_organization_id": parent_org,
                        }
                    )
            emit_reference_issues(
                record_type="deal_event",
                record_id=str(row["record_id"]),
                organization_id=row["organization_id"],
                missing=missing,
                cross=cross,
                priority="medium",
            )
            if (
                not row["deal_missing"]
                and row["deal_lead_id"] is not None
                and row["lead_id"] is not None
                and row["lead_id"] != row["deal_lead_id"]
            ):
                collector.add_ambiguity(
                    category="G",
                    record_type="deal_event",
                    record_id=str(row["record_id"]),
                    organization_id=row["organization_id"],
                    issue_code="inconsistent_record_reference",
                    reasons=["deal_event_lead_id_differs_from_deal_lead_id"],
                    evidence={
                        "deal_id": row["deal_id"],
                        "event_lead_id": row["lead_id"],
                        "deal_lead_id": row["deal_lead_id"],
                        "historical_record_preserved": True,
                    },
                    suggested_action=(
                        "Management must review the historical deal event "
                        "deal/lead association; preserve the event and do not "
                        "rewrite history without approval."
                    ),
                    priority="medium",
                )

        handoff_event_stats = await conn.fetchrow(
            """
            SELECT COUNT(*)::int AS total_rows,
                   COUNT(*) FILTER (WHERE organization_id = ANY($1::TEXT[]))::int AS excluded_scope_rows
            FROM deal_handoff_events
            """,
            excluded_org_list,
        )
        handoff_event_type_rows = await conn.fetch(
            """
            SELECT event_type, COUNT(*)::int AS row_count
            FROM deal_handoff_events GROUP BY event_type ORDER BY event_type
            """
        )
        handoff_event_anomalies = await conn.fetch(
            """
            SELECT e.id AS record_id, e.organization_id,
                   e.handoff_id, e.deal_id, e.lead_id,
                   h.id IS NULL AS handoff_missing,
                   d.id IS NULL AS deal_missing,
                   l.id IS NULL AS lead_missing,
                   h.organization_id AS handoff_organization_id,
                   d.organization_id AS deal_organization_id,
                   l.organization_id AS lead_organization_id,
                   h.deal_id AS handoff_deal_id,
                   h.lead_id AS handoff_lead_id,
                   d.lead_id AS deal_lead_id
            FROM deal_handoff_events e
            LEFT JOIN deal_handoffs h ON h.id = e.handoff_id
            LEFT JOIN deals d ON d.id = e.deal_id
            LEFT JOIN leads l ON l.id = e.lead_id
            WHERE e.organization_id = ANY($1::TEXT[])
              AND (
                  h.id IS NULL OR d.id IS NULL OR l.id IS NULL
                  OR h.organization_id IS DISTINCT FROM e.organization_id
                  OR d.organization_id IS DISTINCT FROM e.organization_id
                  OR l.organization_id IS DISTINCT FROM e.organization_id
                  OR (
                      h.id IS NOT NULL
                      AND h.deal_id IS DISTINCT FROM e.deal_id
                  )
                  OR (
                      h.id IS NOT NULL
                      AND h.lead_id IS DISTINCT FROM e.lead_id
                  )
                  OR (
                      d.id IS NOT NULL
                      AND d.lead_id IS DISTINCT FROM e.lead_id
                  )
              )
            ORDER BY e.id
            """,
            valid_org_list,
        )
        for row in handoff_event_anomalies:
            missing: list[dict[str, Any]] = []
            cross: list[dict[str, Any]] = []
            for reference, flag, parent_id, parent_org in (
                ("handoff", row["handoff_missing"], row["handoff_id"], row["handoff_organization_id"]),
                ("deal", row["deal_missing"], row["deal_id"], row["deal_organization_id"]),
                ("lead", row["lead_missing"], row["lead_id"], row["lead_organization_id"]),
            ):
                if parent_id is None:
                    continue
                if flag:
                    missing.append(
                        {
                            "reference": reference,
                            "parent_id": parent_id,
                            "role": "handoff_event_reference",
                        }
                    )
                elif parent_org is not None and parent_org != row["organization_id"]:
                    cross.append(
                        {
                            "reference": reference,
                            "parent_id": parent_id,
                            "role": "handoff_event_reference",
                            "parent_organization_id": parent_org,
                        }
                    )
            emit_reference_issues(
                record_type="deal_handoff_event",
                record_id=str(row["record_id"]),
                organization_id=row["organization_id"],
                missing=missing,
                cross=cross,
                priority="medium",
            )
            if (
                not row["handoff_missing"]
                and row["handoff_deal_id"] is not None
                and row["deal_id"] is not None
                and row["handoff_deal_id"] != row["deal_id"]
            ):
                collector.add_ambiguity(
                    category="G",
                    record_type="deal_handoff_event",
                    record_id=str(row["record_id"]),
                    organization_id=row["organization_id"],
                    issue_code="inconsistent_record_reference",
                    reasons=[
                        "deal_handoff_event_deal_id_differs_from_handoff_deal_id"
                    ],
                    evidence={
                        "handoff_id": row["handoff_id"],
                        "handoff_deal_id": row["handoff_deal_id"],
                        "event_deal_id": row["deal_id"],
                        "historical_record_preserved": True,
                    },
                    suggested_action=(
                        "Management must review the handoff event deal "
                        "association; preserve history without rewriting it."
                    ),
                    priority="medium",
                )
            if (
                not row["handoff_missing"]
                and row["handoff_lead_id"] is not None
                and row["lead_id"] is not None
                and row["handoff_lead_id"] != row["lead_id"]
            ):
                collector.add_ambiguity(
                    category="G",
                    record_type="deal_handoff_event",
                    record_id=str(row["record_id"]),
                    organization_id=row["organization_id"],
                    issue_code="inconsistent_record_reference",
                    reasons=[
                        "deal_handoff_event_lead_id_differs_from_handoff_lead_id"
                    ],
                    evidence={
                        "handoff_id": row["handoff_id"],
                        "handoff_lead_id": row["handoff_lead_id"],
                        "event_lead_id": row["lead_id"],
                        "historical_record_preserved": True,
                    },
                    suggested_action=(
                        "Management must review the handoff event lead "
                        "association; preserve history without rewriting it."
                    ),
                    priority="medium",
                )
            if (
                not row["deal_missing"]
                and row["deal_lead_id"] is not None
                and row["lead_id"] is not None
                and row["deal_lead_id"] != row["lead_id"]
            ):
                collector.add_ambiguity(
                    category="G",
                    record_type="deal_handoff_event",
                    record_id=str(row["record_id"]),
                    organization_id=row["organization_id"],
                    issue_code="inconsistent_record_reference",
                    reasons=["deal_handoff_event_lead_id_differs_from_deal_lead_id"],
                    evidence={
                        "deal_id": row["deal_id"],
                        "deal_lead_id": row["deal_lead_id"],
                        "event_lead_id": row["lead_id"],
                        "historical_record_preserved": True,
                    },
                    suggested_action=(
                        "Management must review the handoff event deal/lead "
                        "association; preserve history without rewriting it."
                    ),
                    priority="medium",
                )

        task_event_stats = await conn.fetchrow(
            """
            SELECT COUNT(*)::int AS total_rows,
                   COUNT(*) FILTER (WHERE organization_id = ANY($1::TEXT[]))::int AS excluded_scope_rows
            FROM deal_task_events
            """,
            excluded_org_list,
        )
        task_event_type_rows = await conn.fetch(
            """
            SELECT event_type, COUNT(*)::int AS row_count
            FROM deal_task_events GROUP BY event_type ORDER BY event_type
            """
        )
        task_event_anomalies = await conn.fetch(
            """
            SELECT e.id AS record_id, e.organization_id,
                   e.task_id, e.deal_id,
                   t.id IS NULL AS task_missing,
                   d.id IS NULL AS deal_missing,
                   t.organization_id AS task_organization_id,
                   t.deal_id AS task_deal_id,
                   d.organization_id AS deal_organization_id
            FROM deal_task_events e
            LEFT JOIN deal_tasks t ON t.id = e.task_id
            LEFT JOIN deals d ON d.id = e.deal_id
            WHERE e.organization_id = ANY($1::TEXT[])
              AND (
                  t.id IS NULL OR d.id IS NULL
                  OR t.organization_id IS DISTINCT FROM e.organization_id
                  OR d.organization_id IS DISTINCT FROM e.organization_id
                  OR (
                      t.id IS NOT NULL
                      AND t.deal_id IS DISTINCT FROM e.deal_id
                  )
              )
            ORDER BY e.id
            """,
            valid_org_list,
        )
        for row in task_event_anomalies:
            missing: list[dict[str, Any]] = []
            cross: list[dict[str, Any]] = []
            for reference, flag, parent_id, parent_org in (
                ("task", row["task_missing"], row["task_id"], row["task_organization_id"]),
                ("deal", row["deal_missing"], row["deal_id"], row["deal_organization_id"]),
            ):
                if parent_id is None:
                    continue
                if flag:
                    missing.append(
                        {
                            "reference": reference,
                            "parent_id": parent_id,
                            "role": "task_event_reference",
                        }
                    )
                elif parent_org is not None and parent_org != row["organization_id"]:
                    cross.append(
                        {
                            "reference": reference,
                            "parent_id": parent_id,
                            "role": "task_event_reference",
                            "parent_organization_id": parent_org,
                        }
                    )
            emit_reference_issues(
                record_type="deal_task_event",
                record_id=str(row["record_id"]),
                organization_id=row["organization_id"],
                missing=missing,
                cross=cross,
                priority="medium",
            )
            if (
                not row["task_missing"]
                and row["task_deal_id"] is not None
                and row["task_deal_id"] != row["deal_id"]
            ):
                collector.add_ambiguity(
                    category="G",
                    record_type="deal_task_event",
                    record_id=str(row["record_id"]),
                    organization_id=row["organization_id"],
                    issue_code="inconsistent_record_reference",
                    reasons=["deal_task_event_deal_id_differs_from_task_deal_id"],
                    evidence={
                        "event_deal_id": row["deal_id"],
                        "task_deal_id": row["task_deal_id"],
                        "historical_record_preserved": True,
                    },
                    suggested_action=(
                        "Management must review the historical task/event deal "
                        "association; preserve the event and do not rewrite history "
                        "without approval."
                    ),
                    priority="medium",
                )

        collaborator_stats = await conn.fetchrow(
            """
            SELECT COUNT(*)::int AS total_rows,
                   COUNT(*) FILTER (WHERE organization_id = ANY($1::TEXT[]))::int AS excluded_scope_rows,
                   COUNT(*) FILTER (WHERE removed_at IS NULL)::int AS active_rows,
                   COUNT(*) FILTER (WHERE removed_at IS NOT NULL)::int AS removed_rows
            FROM deal_collaborators
            """,
            excluded_org_list,
        )
        collaborator_anomalies = await conn.fetch(
            """
            SELECT c.id AS record_id, c.organization_id,
                   c.deal_id, c.lead_id,
                   d.id IS NULL AS deal_missing,
                   l.id IS NULL AS lead_missing,
                   d.organization_id AS deal_organization_id,
                   d.lead_id AS deal_lead_id,
                   l.organization_id AS lead_organization_id
            FROM deal_collaborators c
            LEFT JOIN deals d ON d.id = c.deal_id
            LEFT JOIN leads l ON l.id = c.lead_id
            WHERE c.organization_id = ANY($1::TEXT[])
              AND (
                  d.id IS NULL OR l.id IS NULL
                  OR d.organization_id IS DISTINCT FROM c.organization_id
                  OR l.organization_id IS DISTINCT FROM c.organization_id
                  OR (
                      d.id IS NOT NULL
                      AND c.lead_id IS NOT NULL
                      AND d.lead_id IS DISTINCT FROM c.lead_id
                  )
              )
            ORDER BY c.id
            """,
            valid_org_list,
        )
        for row in collaborator_anomalies:
            missing: list[dict[str, Any]] = []
            cross: list[dict[str, Any]] = []
            for reference, flag, parent_id, parent_org in (
                ("deal", row["deal_missing"], row["deal_id"], row["deal_organization_id"]),
                ("lead", row["lead_missing"], row["lead_id"], row["lead_organization_id"]),
            ):
                if parent_id is None:
                    continue
                if flag:
                    missing.append(
                        {
                            "reference": reference,
                            "parent_id": parent_id,
                            "role": "collaborator_parent_reference",
                        }
                    )
                elif parent_org is not None and parent_org != row["organization_id"]:
                    cross.append(
                        {
                            "reference": reference,
                            "parent_id": parent_id,
                            "role": "collaborator_parent_reference",
                            "parent_organization_id": parent_org,
                        }
                    )
            emit_reference_issues(
                record_type="deal_collaborator",
                record_id=str(row["record_id"]),
                organization_id=row["organization_id"],
                missing=missing,
                cross=cross,
                priority="medium",
            )
            if (
                not row["deal_missing"]
                and row["deal_lead_id"] is not None
                and row["deal_lead_id"] != row["lead_id"]
            ):
                collector.add_ambiguity(
                    category="G",
                    record_type="deal_collaborator",
                    record_id=str(row["record_id"]),
                    organization_id=row["organization_id"],
                    issue_code="inconsistent_record_reference",
                    reasons=["deal_collaborator_lead_id_differs_from_deal_lead_id"],
                    evidence={
                        "deal_id": row["deal_id"],
                        "collaborator_lead_id": row["lead_id"],
                        "deal_lead_id": row["deal_lead_id"],
                        "historical_record_preserved": True,
                    },
                    suggested_action=(
                        "Management must review the collaborator deal/lead "
                        "association; preserve history without fabrication."
                    ),
                    priority="medium",
                )

        buyer_engagement_stats = await conn.fetchrow(
            """
            SELECT COUNT(*)::int AS total_rows,
                   COUNT(*) FILTER (WHERE organization_id = ANY($1::TEXT[]))::int AS excluded_scope_rows
            FROM deal_buyer_engagements
            """,
            excluded_org_list,
        )
        agreement_stats = await conn.fetchrow(
            """
            SELECT COUNT(*)::int AS total_rows,
                   COUNT(*) FILTER (WHERE organization_id = ANY($1::TEXT[]))::int AS excluded_scope_rows
            FROM deal_assignment_agreements
            """,
            excluded_org_list,
        )
        agreement_status_rows = await conn.fetch(
            """
            SELECT status, source_type, COUNT(*)::int AS row_count
            FROM deal_assignment_agreements
            GROUP BY status, source_type
            ORDER BY status, source_type
            """
        )
        agreement_anomalies = await conn.fetch(
            """
            SELECT a.id AS record_id, a.organization_id,
                   a.deal_id, a.lead_id, a.buyer_id, a.document_id,
                   a.marketing_cycle_id, a.buyer_engagement_id,
                   d.id IS NULL AS deal_missing,
                   l.id IS NULL AS lead_missing,
                   b.id IS NULL AS buyer_missing,
                   doc.id IS NULL AS document_missing,
                   mc.id IS NULL AS marketing_cycle_missing,
                   be.id IS NULL AS buyer_engagement_missing,
                   d.organization_id AS deal_organization_id,
                   d.lead_id AS deal_lead_id,
                   l.organization_id AS lead_organization_id,
                   b.organization_id AS buyer_organization_id,
                   doc.organization_id AS document_organization_id,
                   mc.organization_id AS marketing_cycle_organization_id,
                   mc.deal_id AS marketing_cycle_deal_id,
                   be.organization_id AS buyer_engagement_organization_id,
                   be.deal_id AS buyer_engagement_deal_id,
                   be.lead_id AS buyer_engagement_lead_id,
                   be.buyer_id AS buyer_engagement_buyer_id
            FROM deal_assignment_agreements a
            LEFT JOIN deals d ON d.id = a.deal_id
            LEFT JOIN leads l ON l.id = a.lead_id
            LEFT JOIN buyers b ON b.id = a.buyer_id
            LEFT JOIN documents doc ON doc.id = a.document_id
            LEFT JOIN deal_marketing_cycles mc ON mc.id = a.marketing_cycle_id
            LEFT JOIN deal_buyer_engagements be ON be.id = a.buyer_engagement_id
            WHERE a.organization_id = ANY($1::TEXT[])
              AND (
                  d.id IS NULL OR l.id IS NULL
                  OR d.organization_id IS DISTINCT FROM a.organization_id
                  OR l.organization_id IS DISTINCT FROM a.organization_id
                  OR (a.deal_id IS NOT NULL AND d.id IS NOT NULL AND d.lead_id IS DISTINCT FROM a.lead_id)
                  OR (
                      a.buyer_id IS NOT NULL
                      AND (
                          b.id IS NULL
                          OR (
                              b.organization_id IS NOT NULL
                              AND b.organization_id <> a.organization_id
                          )
                      )
                  )
                  OR (
                      a.document_id IS NOT NULL
                      AND (
                          doc.id IS NULL
                          OR (
                              doc.organization_id IS NOT NULL
                              AND doc.organization_id <> a.organization_id
                          )
                      )
                  )
                  OR (
                      a.marketing_cycle_id IS NOT NULL
                      AND (
                          mc.id IS NULL
                          OR mc.organization_id IS DISTINCT FROM a.organization_id
                          OR mc.deal_id IS DISTINCT FROM a.deal_id
                      )
                  )
                   OR (
                       a.buyer_engagement_id IS NOT NULL
                       AND (
                           be.id IS NULL
                           OR be.organization_id IS DISTINCT FROM a.organization_id
                           OR be.deal_id IS DISTINCT FROM a.deal_id
                           OR be.lead_id IS DISTINCT FROM a.lead_id
                           OR (
                               a.buyer_id IS NOT NULL
                               AND be.buyer_id IS DISTINCT FROM a.buyer_id
                           )
                       )
                   )
              )
            ORDER BY a.id
            """,
            valid_org_list,
        )
        for row in agreement_anomalies:
            missing: list[dict[str, Any]] = []
            cross: list[dict[str, Any]] = []
            refs = (
                ("deal", row["deal_missing"], row["deal_id"], row["deal_organization_id"], None),
                ("lead", row["lead_missing"], row["lead_id"], row["lead_organization_id"], None),
                ("buyer", row["buyer_missing"], row["buyer_id"], row["buyer_organization_id"], None),
                ("document", row["document_missing"], row["document_id"], row["document_organization_id"], None),
                ("marketing_cycle", row["marketing_cycle_missing"], row["marketing_cycle_id"], row["marketing_cycle_organization_id"], row["marketing_cycle_deal_id"]),
                ("buyer_engagement", row["buyer_engagement_missing"], row["buyer_engagement_id"], row["buyer_engagement_organization_id"], row["buyer_engagement_deal_id"]),
            )
            for reference, flag, parent_id, parent_org, parent_deal_id in refs:
                if parent_id is None:
                    continue
                ref = {
                    "reference": reference,
                    "parent_id": parent_id,
                    "role": "agreement_parent_reference",
                }
                if flag:
                    missing.append(ref)
                    continue
                if parent_org is not None and parent_org != row["organization_id"]:
                    ref["parent_organization_id"] = parent_org
                    cross.append(ref)
                if (
                    reference in ("marketing_cycle", "buyer_engagement")
                    and parent_deal_id is not None
                    and parent_deal_id != row["deal_id"]
                ):
                    collector.add_ambiguity(
                        category="G",
                        record_type="deal_assignment_agreement",
                        record_id=str(row["record_id"]),
                        organization_id=row["organization_id"],
                        issue_code="inconsistent_record_reference",
                        reasons=[
                            f"deal_assignment_agreement_{reference}_deal_id_differs_from_agreement_deal_id"
                        ],
                        evidence={
                            "agreement_deal_id": row["deal_id"],
                            "reference": reference,
                            "parent_id": parent_id,
                            "parent_deal_id": parent_deal_id,
                            "historical_record_preserved": True,
                        },
                        suggested_action=(
                            "Management must review the agreement parent "
                            "association; preserve the agreement and redacted "
                            "provider/payload history."
                        ),
                        priority="medium",
                    )
                if reference == "buyer_engagement":
                    if (
                        row["buyer_engagement_lead_id"] is not None
                        and row["lead_id"] is not None
                        and row["buyer_engagement_lead_id"] != row["lead_id"]
                    ):
                        collector.add_ambiguity(
                            category="G",
                            record_type="deal_assignment_agreement",
                            record_id=str(row["record_id"]),
                            organization_id=row["organization_id"],
                            issue_code="inconsistent_record_reference",
                            reasons=[
                                "deal_assignment_agreement_buyer_engagement_lead_id_differs_from_agreement_lead_id"
                            ],
                            evidence={
                                "agreement_lead_id": row["lead_id"],
                                "reference": reference,
                                "parent_id": parent_id,
                                "parent_lead_id": row["buyer_engagement_lead_id"],
                                "historical_record_preserved": True,
                            },
                            suggested_action=(
                                "Management must review the agreement buyer "
                                "engagement lead association; preserve history "
                                "without rewriting it."
                            ),
                            priority="medium",
                        )
                    if (
                        row["buyer_id"] is not None
                        and row["buyer_engagement_buyer_id"] is not None
                        and row["buyer_engagement_buyer_id"] != row["buyer_id"]
                    ):
                        collector.add_ambiguity(
                            category="G",
                            record_type="deal_assignment_agreement",
                            record_id=str(row["record_id"]),
                            organization_id=row["organization_id"],
                            issue_code="inconsistent_record_reference",
                            reasons=[
                                "deal_assignment_agreement_buyer_engagement_buyer_id_differs_from_agreement_buyer_id"
                            ],
                            evidence={
                                "agreement_buyer_id": row["buyer_id"],
                                "reference": reference,
                                "parent_id": parent_id,
                                "parent_buyer_id": row["buyer_engagement_buyer_id"],
                                "historical_record_preserved": True,
                            },
                            suggested_action=(
                                "Management must review the agreement buyer "
                                "engagement buyer association; preserve history "
                                "without rewriting it."
                            ),
                            priority="medium",
                        )
            if (
                row["deal_id"] is not None
                and not row["deal_missing"]
                and row["deal_lead_id"] is not None
                and row["deal_lead_id"] != row["lead_id"]
            ):
                collector.add_ambiguity(
                    category="G",
                    record_type="deal_assignment_agreement",
                    record_id=str(row["record_id"]),
                    organization_id=row["organization_id"],
                    issue_code="inconsistent_record_reference",
                    reasons=["deal_assignment_agreement_lead_id_differs_from_deal_lead_id"],
                    evidence={
                        "deal_id": row["deal_id"],
                        "agreement_lead_id": row["lead_id"],
                        "deal_lead_id": row["deal_lead_id"],
                        "historical_record_preserved": True,
                    },
                    suggested_action=(
                        "Management must review the agreement deal/lead "
                        "association; preserve historical evidence."
                    ),
                    priority="medium",
                )
            emit_reference_issues(
                record_type="deal_assignment_agreement",
                record_id=str(row["record_id"]),
                organization_id=row["organization_id"],
                missing=missing,
                cross=cross,
                priority="medium",
            )

        readiness_stats = await conn.fetchrow(
            """
            SELECT COUNT(*)::int AS total_rows,
                   COUNT(*) FILTER (WHERE organization_id = ANY($1::TEXT[]))::int AS excluded_scope_rows
            FROM deal_readiness_items
            """,
            excluded_org_list,
        )
        readiness_status_rows = await conn.fetch(
            """
            SELECT status, COUNT(*)::int AS row_count
            FROM deal_readiness_items GROUP BY status ORDER BY status
            """
        )
        readiness_anomalies = await conn.fetch(
            """
            SELECT i.id AS record_id, i.organization_id,
                   i.deal_id, i.lead_id,
                   d.id IS NULL AS deal_missing,
                   l.id IS NULL AS lead_missing,
                   d.organization_id AS deal_organization_id,
                   d.lead_id AS deal_lead_id,
                   l.organization_id AS lead_organization_id
            FROM deal_readiness_items i
            LEFT JOIN deals d ON d.id = i.deal_id
            LEFT JOIN leads l ON l.id = i.lead_id
            WHERE i.organization_id = ANY($1::TEXT[])
              AND (
                  d.id IS NULL OR l.id IS NULL
                  OR d.organization_id IS DISTINCT FROM i.organization_id
                  OR l.organization_id IS DISTINCT FROM i.organization_id
                  OR (
                      d.id IS NOT NULL
                      AND i.lead_id IS NOT NULL
                      AND d.lead_id IS DISTINCT FROM i.lead_id
                  )
              )
            ORDER BY i.id
            """,
            valid_org_list,
        )
        for row in readiness_anomalies:
            missing: list[dict[str, Any]] = []
            cross: list[dict[str, Any]] = []
            for reference, flag, parent_id, parent_org in (
                ("deal", row["deal_missing"], row["deal_id"], row["deal_organization_id"]),
                ("lead", row["lead_missing"], row["lead_id"], row["lead_organization_id"]),
            ):
                if parent_id is None:
                    continue
                if flag:
                    missing.append(
                        {
                            "reference": reference,
                            "parent_id": parent_id,
                            "role": "readiness_parent_reference",
                        }
                    )
                elif parent_org is not None and parent_org != row["organization_id"]:
                    cross.append(
                        {
                            "reference": reference,
                            "parent_id": parent_id,
                            "role": "readiness_parent_reference",
                            "parent_organization_id": parent_org,
                        }
                    )
            emit_reference_issues(
                record_type="deal_readiness_item",
                record_id=str(row["record_id"]),
                organization_id=row["organization_id"],
                missing=missing,
                cross=cross,
                priority="medium",
            )
            if (
                not row["deal_missing"]
                and row["deal_lead_id"] is not None
                and row["deal_lead_id"] != row["lead_id"]
            ):
                collector.add_ambiguity(
                    category="G",
                    record_type="deal_readiness_item",
                    record_id=str(row["record_id"]),
                    organization_id=row["organization_id"],
                    issue_code="inconsistent_record_reference",
                    reasons=["deal_readiness_item_lead_id_differs_from_deal_lead_id"],
                    evidence={
                        "deal_id": row["deal_id"],
                        "readiness_lead_id": row["lead_id"],
                        "deal_lead_id": row["deal_lead_id"],
                        "historical_record_preserved": True,
                    },
                    suggested_action=(
                        "Management must review readiness item association; "
                        "preserve history without fabrication."
                    ),
                    priority="medium",
                )

        marketing_cycle_stats = await conn.fetchrow(
            """
            SELECT COUNT(*)::int AS total_rows,
                   COUNT(*) FILTER (WHERE organization_id = ANY($1::TEXT[]))::int AS excluded_scope_rows
            FROM deal_marketing_cycles
            """,
            excluded_org_list,
        )
        marketing_cycle_status_rows = await conn.fetch(
            """
            SELECT status, COUNT(*)::int AS row_count
            FROM deal_marketing_cycles GROUP BY status ORDER BY status
            """
        )
        marketing_cycle_anomalies = await conn.fetch(
            """
            SELECT c.id AS record_id, c.organization_id,
                   c.deal_id, c.lead_id, c.status,
                   d.id IS NULL AS deal_missing,
                   l.id IS NULL AS lead_missing,
                   d.organization_id AS deal_organization_id,
                   d.lead_id AS deal_lead_id,
                   l.organization_id AS lead_organization_id,
                   c.closed_at IS NOT NULL AS has_closed_at
            FROM deal_marketing_cycles c
            LEFT JOIN deals d ON d.id = c.deal_id
            LEFT JOIN leads l ON l.id = c.lead_id
            WHERE c.organization_id = ANY($1::TEXT[])
              AND (
                  d.id IS NULL OR l.id IS NULL
                  OR d.organization_id IS DISTINCT FROM c.organization_id
                  OR l.organization_id IS DISTINCT FROM c.organization_id
                  OR (
                      d.id IS NOT NULL
                      AND c.lead_id IS NOT NULL
                      AND d.lead_id IS DISTINCT FROM c.lead_id
                  )
                  OR (
                      c.status IN ('closed', 'cancelled')
                      AND c.closed_at IS NULL
                  )
                  OR (
                      c.status IN ('open', 'active')
                      AND c.closed_at IS NOT NULL
                  )
              )
            ORDER BY c.id
            """,
            valid_org_list,
        )
        for row in marketing_cycle_anomalies:
            missing: list[dict[str, Any]] = []
            cross: list[dict[str, Any]] = []
            for reference, flag, parent_id, parent_org in (
                ("deal", row["deal_missing"], row["deal_id"], row["deal_organization_id"]),
                ("lead", row["lead_missing"], row["lead_id"], row["lead_organization_id"]),
            ):
                if parent_id is None:
                    continue
                if flag:
                    missing.append(
                        {
                            "reference": reference,
                            "parent_id": parent_id,
                            "role": "marketing_cycle_parent_reference",
                        }
                    )
                elif parent_org is not None and parent_org != row["organization_id"]:
                    cross.append(
                        {
                            "reference": reference,
                            "parent_id": parent_id,
                            "role": "marketing_cycle_parent_reference",
                            "parent_organization_id": parent_org,
                        }
                    )
            emit_reference_issues(
                record_type="deal_marketing_cycle",
                record_id=str(row["record_id"]),
                organization_id=row["organization_id"],
                missing=missing,
                cross=cross,
                priority="medium",
            )
            if (
                not row["deal_missing"]
                and row["deal_lead_id"] is not None
                and row["deal_lead_id"] != row["lead_id"]
            ):
                collector.add_ambiguity(
                    category="G",
                    record_type="deal_marketing_cycle",
                    record_id=str(row["record_id"]),
                    organization_id=row["organization_id"],
                    issue_code="inconsistent_record_reference",
                    reasons=["deal_marketing_cycle_lead_id_differs_from_deal_lead_id"],
                    evidence={
                        "deal_id": row["deal_id"],
                        "cycle_lead_id": row["lead_id"],
                        "deal_lead_id": row["deal_lead_id"],
                        "historical_record_preserved": True,
                    },
                    suggested_action=(
                        "Management must review marketing cycle association; "
                        "preserve history without fabrication."
                    ),
                    priority="medium",
                )
            status = row["status"]
            has_closed_at = bool(row["has_closed_at"])
            if (status in ("closed", "cancelled") and not has_closed_at) or (
                status in ("open", "active") and has_closed_at
            ):
                collector.add_ambiguity(
                    category="G",
                    record_type="deal_marketing_cycle",
                    record_id=str(row["record_id"]),
                    organization_id=row["organization_id"],
                    issue_code="lifecycle_state_inconsistency",
                    reasons=["deal_marketing_cycle_status_disagrees_with_closed_at_presence"],
                    evidence={
                        "status": status,
                        "has_closed_at": has_closed_at,
                        "historical_record_preserved": True,
                    },
                    suggested_action=(
                        "Management must review the marketing cycle lifecycle "
                        "evidence; preserve the row and do not fabricate timestamps."
                    ),
                    priority="medium",
                )

        collector.preserve(
            "G",
            "deal_event",
            "G_PRESERVE_DEAL_EVENT_HISTORY",
            max(0, int(deal_event_stats["total_rows"]) - int(deal_event_stats["excluded_scope_rows"])),
        )
        collector.preserve(
            "G",
            "deal_handoff_event",
            "G_PRESERVE_DEAL_HANDOFF_EVENT_HISTORY",
            max(0, int(handoff_event_stats["total_rows"]) - int(handoff_event_stats["excluded_scope_rows"])),
        )
        collector.preserve(
            "G",
            "deal_task_event",
            "G_PRESERVE_DEAL_TASK_EVENT_HISTORY",
            max(0, int(task_event_stats["total_rows"]) - int(task_event_stats["excluded_scope_rows"])),
        )
        collector.preserve(
            "G",
            "deal_collaborator",
            "G_PRESERVE_DEAL_COLLABORATOR",
            max(0, int(collaborator_stats["total_rows"]) - int(collaborator_stats["excluded_scope_rows"])),
        )
        collector.preserve(
            "G",
            "deal_assignment_agreement",
            "G_PRESERVE_DEAL_ASSIGNMENT_AGREEMENT",
            max(0, int(agreement_stats["total_rows"]) - int(agreement_stats["excluded_scope_rows"])),
        )
        collector.preserve(
            "G",
            "deal_buyer_engagement",
            "G_PRESERVE_DEAL_BUYER_ENGAGEMENT",
            max(
                0,
                int(buyer_engagement_stats["total_rows"])
                - int(buyer_engagement_stats["excluded_scope_rows"]),
            ),
        )
        collector.preserve(
            "G",
            "deal_readiness_item",
            "G_PRESERVE_DEAL_READINESS_ITEM",
            max(0, int(readiness_stats["total_rows"]) - int(readiness_stats["excluded_scope_rows"])),
        )
        collector.preserve(
            "G",
            "deal_marketing_cycle",
            "G_PRESERVE_DEAL_MARKETING_CYCLE",
            max(0, int(marketing_cycle_stats["total_rows"]) - int(marketing_cycle_stats["excluded_scope_rows"])),
        )

        for table_name, stats in (
            ("deal_receipts", receipt_stats),
            ("expense_items", expense_stats),
            ("deal_events", deal_event_stats),
            ("deal_handoff_events", handoff_event_stats),
            ("deal_task_events", task_event_stats),
            ("deal_collaborators", collaborator_stats),
            ("deal_assignment_agreements", agreement_stats),
            ("deal_buyer_engagements", buyer_engagement_stats),
            ("deal_readiness_items", readiness_stats),
            ("deal_marketing_cycles", marketing_cycle_stats),
        ):
            collector.record_totals[table_name] = int(stats["total_rows"])
            collector.excluded_scopes["record_counts"][table_name] = int(
                stats["excluded_scope_rows"]
            )
        extended_coverage["deal_records"] = {
            "deal_receipts": {
                "total_rows": int(receipt_stats["total_rows"]),
                "excluded_scope_rows": int(receipt_stats["excluded_scope_rows"]),
                "active_rows": int(receipt_stats["active_rows"]),
                "voided_rows": int(receipt_stats["voided_rows"]),
                "voided_missing_evidence_rows": int(
                    receipt_stats["voided_missing_evidence_rows"]
                ),
                "financial_values_redacted": True,
            },
            "expense_items": {
                "total_rows": int(expense_stats["total_rows"]),
                "null_organization_rows": int(expense_stats["null_organization_rows"]),
                "soft_deleted_rows": int(expense_stats["soft_deleted_rows"]),
                "excluded_scope_rows": int(expense_stats["excluded_scope_rows"]),
                "financial_values_redacted": True,
            },
            "deal_events": {
                "total_rows": int(deal_event_stats["total_rows"]),
                "excluded_scope_rows": int(deal_event_stats["excluded_scope_rows"]),
                "event_type_counts": {
                    str(row["event_type"]): int(row["row_count"])
                    for row in deal_event_type_rows
                },
            },
            "deal_handoff_events": {
                "total_rows": int(handoff_event_stats["total_rows"]),
                "excluded_scope_rows": int(handoff_event_stats["excluded_scope_rows"]),
                "event_type_counts": {
                    str(row["event_type"]): int(row["row_count"])
                    for row in handoff_event_type_rows
                },
            },
            "deal_task_events": {
                "total_rows": int(task_event_stats["total_rows"]),
                "excluded_scope_rows": int(task_event_stats["excluded_scope_rows"]),
                "event_type_counts": {
                    str(row["event_type"]): int(row["row_count"])
                    for row in task_event_type_rows
                },
            },
            "deal_collaborators": {
                "total_rows": int(collaborator_stats["total_rows"]),
                "excluded_scope_rows": int(collaborator_stats["excluded_scope_rows"]),
                "active_rows": int(collaborator_stats["active_rows"]),
                "removed_rows": int(collaborator_stats["removed_rows"]),
            },
            "deal_assignment_agreements": {
                "total_rows": int(agreement_stats["total_rows"]),
                "excluded_scope_rows": int(agreement_stats["excluded_scope_rows"]),
                "status_source_type_counts": {
                    f"{row['status']}:{row['source_type']}": int(row["row_count"])
                    for row in agreement_status_rows
                },
                "payloads_provider_responses_redacted": True,
            },
            "deal_buyer_engagements": {
                "total_rows": int(buyer_engagement_stats["total_rows"]),
                "excluded_scope_rows": int(
                    buyer_engagement_stats["excluded_scope_rows"]
                ),
            },
            "deal_readiness_items": {
                "total_rows": int(readiness_stats["total_rows"]),
                "excluded_scope_rows": int(readiness_stats["excluded_scope_rows"]),
                "status_counts": {
                    str(row["status"]): int(row["row_count"])
                    for row in readiness_status_rows
                },
            },
            "deal_marketing_cycles": {
                "total_rows": int(marketing_cycle_stats["total_rows"]),
                "excluded_scope_rows": int(marketing_cycle_stats["excluded_scope_rows"]),
                "status_counts": {
                    str(row["status"]): int(row["row_count"])
                    for row in marketing_cycle_status_rows
                },
            },
        }

        await collect_operator_anomalies(
            record_type="deal_receipt",
            table="deal_receipts",
            org_expr="t.organization_id",
            columns=("recorded_by_operator_id", "voided_by_operator_id"),
            role_by_column={
                "recorded_by_operator_id": "historical_recording_actor",
                "voided_by_operator_id": "historical_recording_actor",
            },
            priority="medium",
        )
        await collect_operator_anomalies(
            record_type="deal_event",
            table="deal_events",
            org_expr="t.organization_id",
            columns=("actor_operator_id", "performed_by_operator_id"),
            role_by_column={
                "actor_operator_id": "historical_recording_actor",
                "performed_by_operator_id": "historical_recording_actor",
            },
            priority="low",
        )
        await collect_operator_anomalies(
            record_type="deal_handoff_event",
            table="deal_handoff_events",
            org_expr="t.organization_id",
            columns=("actor_operator_id", "from_operator_id", "to_operator_id"),
            role_by_column={
                "actor_operator_id": "historical_recording_actor",
                "from_operator_id": "historical_assignment_reference",
                "to_operator_id": "historical_assignment_reference",
            },
            priority="medium",
        )
        await collect_operator_anomalies(
            record_type="deal_task_event",
            table="deal_task_events",
            org_expr="t.organization_id",
            columns=("actor_operator_id",),
            role_by_column={"actor_operator_id": "historical_recording_actor"},
            priority="low",
        )
        await collect_operator_anomalies(
            record_type="deal_collaborator",
            table="deal_collaborators",
            org_expr="t.organization_id",
            columns=(
                "operator_id",
                "added_by_operator_id",
                "removed_by_operator_id",
            ),
            role_by_column={
                "operator_id": "collaboration_participant",
                "added_by_operator_id": "historical_recording_actor",
                "removed_by_operator_id": "historical_recording_actor",
            },
            priority="medium",
        )
        await collect_operator_anomalies(
            record_type="deal_assignment_agreement",
            table="deal_assignment_agreements",
            org_expr="t.organization_id",
            columns=(
                "created_by_operator_id",
                "executed_recorded_by_operator_id",
                "dispatched_by_operator_id",
            ),
            role_by_column={
                "created_by_operator_id": "historical_recording_actor",
                "executed_recorded_by_operator_id": "historical_recording_actor",
                "dispatched_by_operator_id": "historical_recording_actor",
            },
            priority="medium",
        )
        await collect_operator_anomalies(
            record_type="deal_readiness_item",
            table="deal_readiness_items",
            org_expr="t.organization_id",
            columns=("updated_by_operator_id",),
            role_by_column={"updated_by_operator_id": "historical_recording_actor"},
            priority="low",
        )
        await collect_operator_anomalies(
            record_type="deal_marketing_cycle",
            table="deal_marketing_cycles",
            org_expr="t.organization_id",
            columns=("opened_by_operator_id",),
            role_by_column={"opened_by_operator_id": "historical_recording_actor"},
            priority="low",
        )

        # ── Calendar reschedule history ─────────────────────────────────────
        reschedule_stats = await conn.fetchrow(
            """
            SELECT COUNT(*)::int AS total_rows,
                   COUNT(*) FILTER (WHERE organization_id IS NULL)::int AS null_organization_rows,
                   COUNT(*) FILTER (WHERE organization_id = ANY($1::TEXT[]))::int AS excluded_scope_rows
            FROM event_reschedule_history
            """,
            excluded_org_list,
        )
        reschedule_anomalies = await conn.fetch(
            """
            SELECT h.id AS record_id, h.organization_id, h.event_id,
                   e.id IS NULL AS event_missing,
                   e.organization_id AS event_organization_id
            FROM event_reschedule_history h
            LEFT JOIN events e ON e.id = h.event_id
            WHERE (h.organization_id IS NULL OR h.organization_id = ANY($1::TEXT[]))
              AND (
                  e.id IS NULL
                  OR h.organization_id IS NULL
                  OR (
                      e.organization_id IS NOT NULL
                      AND e.organization_id <> h.organization_id
                  )
              )
            ORDER BY h.id
            """,
            valid_org_list,
        )
        for row in reschedule_anomalies:
            if row["event_missing"]:
                emit_reference_issues(
                    record_type="event_reschedule_history",
                    record_id=str(row["record_id"]),
                    organization_id=row["organization_id"],
                    missing=[
                        {
                            "reference": "event",
                            "parent_id": row["event_id"],
                            "role": "calendar_history_reference",
                        }
                    ],
                    priority="medium",
                )
            elif row["organization_id"] is None:
                event_org = row["event_organization_id"]
                if event_org in excluded_orgs or not event_org:
                    continue
                collector.add_ambiguity(
                    category="G",
                    record_type="event_reschedule_history",
                    record_id=str(row["record_id"]),
                    organization_id=None,
                    issue_code="ambiguous_null_organization",
                    reasons=[
                        "event_reschedule_history_has_null_organization_with_linked_event"
                    ],
                    evidence={
                        "event_id": row["event_id"],
                        "event_organization_id": event_org,
                        "historical_record_preserved": True,
                        "organization_assignment_proposed": False,
                    },
                    suggested_action=(
                        "Preserve the historical reschedule record; management must "
                        "confirm whether organization backfill is necessary rather "
                        "than automatically rewriting history."
                    ),
                    priority="low",
                )
            elif (
                row["event_organization_id"] is not None
                and row["event_organization_id"] != row["organization_id"]
            ):
                emit_reference_issues(
                    record_type="event_reschedule_history",
                    record_id=str(row["record_id"]),
                    organization_id=row["organization_id"],
                    cross=[
                        {
                            "reference": "event",
                            "parent_id": row["event_id"],
                            "role": "calendar_history_reference",
                            "parent_organization_id": row["event_organization_id"],
                        }
                    ],
                    priority="medium",
                )
        collector.preserve(
            "G",
            "event_reschedule_history",
            "G_PRESERVE_EVENT_RESCHEDULE_HISTORY",
            max(0, int(reschedule_stats["total_rows"]) - int(reschedule_stats["excluded_scope_rows"])),
        )
        collector.record_totals["event_reschedule_history"] = int(
            reschedule_stats["total_rows"]
        )
        collector.excluded_scopes["record_counts"]["event_reschedule_history"] = int(
            reschedule_stats["excluded_scope_rows"]
        )
        await collect_operator_anomalies(
            record_type="event_reschedule_history",
            table="event_reschedule_history",
            org_expr="COALESCE(t.organization_id, e.organization_id)",
            columns=(
                "rescheduled_by_operator_id",
                "previous_assigned_operator_id",
                "new_assigned_operator_id",
            ),
            role_by_column={
                "rescheduled_by_operator_id": "historical_recording_actor",
                "previous_assigned_operator_id": "historical_assignment_reference",
                "new_assigned_operator_id": "historical_assignment_reference",
            },
            join_sql="LEFT JOIN events e ON e.id = t.event_id",
            priority="low",
        )
        extended_coverage["event_reschedule_history"] = {
            "total_rows": int(reschedule_stats["total_rows"]),
            "null_organization_rows": int(reschedule_stats["null_organization_rows"]),
            "excluded_scope_rows": int(reschedule_stats["excluded_scope_rows"]),
            "historical_assignees_are_not_current_owners": True,
        }

        # ── Communication obligation events ─────────────────────────────────
        obligation_event_stats = await conn.fetchrow(
            """
            SELECT COUNT(*)::int AS total_rows,
                   COUNT(*) FILTER (WHERE organization_id = ANY($1::TEXT[]))::int AS excluded_scope_rows
            FROM communication_obligation_events
            """,
            excluded_org_list,
        )
        obligation_event_type_rows = await conn.fetch(
            """
            SELECT event_type, COUNT(*)::int AS row_count
            FROM communication_obligation_events GROUP BY event_type ORDER BY event_type
            """
        )
        obligation_event_anomalies = await conn.fetch(
            """
            SELECT ev.id AS record_id, ev.organization_id, ev.obligation_id,
                   o.id IS NULL AS obligation_missing,
                   o.organization_id AS obligation_organization_id
            FROM communication_obligation_events ev
            LEFT JOIN communication_obligations o ON o.id = ev.obligation_id
            WHERE ev.organization_id = ANY($1::TEXT[])
              AND (
                  o.id IS NULL
                  OR o.organization_id IS DISTINCT FROM ev.organization_id
              )
            ORDER BY ev.id
            """,
            valid_org_list,
        )
        for row in obligation_event_anomalies:
            ref = {
                "reference": "obligation",
                "parent_id": row["obligation_id"],
                "role": "obligation_event_reference",
            }
            if row["obligation_missing"]:
                emit_reference_issues(
                    record_type="communication_obligation_event",
                    record_id=str(row["record_id"]),
                    organization_id=row["organization_id"],
                    missing=[ref],
                    priority="medium",
                )
            else:
                ref["parent_organization_id"] = row["obligation_organization_id"]
                emit_reference_issues(
                    record_type="communication_obligation_event",
                    record_id=str(row["record_id"]),
                    organization_id=row["organization_id"],
                    cross=[ref],
                    priority="medium",
                )
        collector.preserve(
            "G",
            "communication_obligation_event",
            "G_PRESERVE_COMMUNICATION_OBLIGATION_EVENT",
            max(0, int(obligation_event_stats["total_rows"]) - int(obligation_event_stats["excluded_scope_rows"])),
        )
        collector.record_totals["communication_obligation_events"] = int(
            obligation_event_stats["total_rows"]
        )
        collector.excluded_scopes["record_counts"]["communication_obligation_events"] = int(
            obligation_event_stats["excluded_scope_rows"]
        )
        await collect_operator_anomalies(
            record_type="communication_obligation_event",
            table="communication_obligation_events",
            org_expr="t.organization_id",
            columns=(
                "actor_operator_id",
                "previous_assignee_operator_id",
                "new_assignee_operator_id",
            ),
            role_by_column={
                "actor_operator_id": "historical_recording_actor",
                "previous_assignee_operator_id": "historical_assignment_reference",
                "new_assignee_operator_id": "historical_assignment_reference",
            },
            priority="low",
        )
        extended_coverage["communication_obligation_events"] = {
            "total_rows": int(obligation_event_stats["total_rows"]),
            "excluded_scope_rows": int(obligation_event_stats["excluded_scope_rows"]),
            "event_type_counts": {
                str(row["event_type"]): int(row["row_count"])
                for row in obligation_event_type_rows
            },
            "historical_assignees_are_not_current_owners": True,
        }

        # ── SMS conversation assignment history ─────────────────────────────
        sms_history_stats = await conn.fetchrow(
            """
            SELECT COUNT(*)::int AS total_rows,
                   COUNT(DISTINCT conversation_id)::int AS conversation_count
            FROM sms_conversation_assignment_history
            """
        )
        sms_history_anomalies = await conn.fetch(
            """
            SELECT h.id AS record_id, h.conversation_id,
                   c.id IS NULL AS conversation_missing,
                   c.organization_id AS conversation_organization_id
            FROM sms_conversation_assignment_history h
            LEFT JOIN sms_conversations c ON c.id = h.conversation_id
            WHERE c.id IS NULL
            ORDER BY h.id
            """
        )
        for row in sms_history_anomalies:
            emit_reference_issues(
                record_type="sms_conversation_assignment_history",
                record_id=str(row["record_id"]),
                organization_id=None,
                missing=[
                    {
                        "reference": "conversation",
                        "parent_id": row["conversation_id"],
                        "role": "sms_assignment_history_reference",
                    }
                ],
                priority="medium",
            )
        collector.record_totals["sms_conversation_assignment_history"] = int(
            sms_history_stats["total_rows"]
        )
        collector.preserve(
            "G",
            "sms_conversation_assignment_history",
            "G_PRESERVE_SMS_CONVERSATION_ASSIGNMENT_HISTORY",
            int(sms_history_stats["total_rows"]),
        )
        await collect_operator_anomalies(
            record_type="sms_conversation_assignment_history",
            table="sms_conversation_assignment_history",
            org_expr="c.organization_id",
            columns=(
                "previous_operator_id",
                "new_operator_id",
                "assigned_by_operator_id",
            ),
            role_by_column={
                "previous_operator_id": "historical_assignment_reference",
                "new_operator_id": "historical_assignment_reference",
                "assigned_by_operator_id": "historical_recording_actor",
            },
            join_sql="JOIN sms_conversations c ON c.id = t.conversation_id",
            priority="low",
        )
        extended_coverage["sms_conversation_assignment_history"] = {
            "total_rows": int(sms_history_stats["total_rows"]),
            "conversation_count": int(sms_history_stats["conversation_count"]),
            "historical_assignees_are_not_current_owners": True,
        }
        extended_coverage["historical_actor_semantics"] = {
            "recording_actors_are_not_responsible_owners": True,
            "historical_assignment_references_are_not_current_responsibility": True,
            "automatic_attribution_or_history_rewrite_proposed": False,
        }

        # Preserved shared/record summaries.
        collector.intentional_shared["counts"] = {
            "shared_system_lists": len(shared_system_list_ids),
            "confirmed_public_buyers": len(confirmed_public_buyer_ids),
        }

        # ── Build worklist ──────────────────────────────────────────────────
        worklist: list[dict[str, Any]] = []
        for ambiguity in collector.ambiguities:
            worklist.append(
                {
                    "worklist_id": "amb:" + ambiguity["ambiguity_id"],
                    "item_kind": "ambiguity",
                    "priority": ambiguity["priority"],
                    "category": ambiguity["category"],
                    "record_type": ambiguity["record_type"],
                    "record_id": ambiguity["record_id"],
                    "display_name": ambiguity["display_name"],
                    "organization_id": ambiguity["organization_id"],
                    "issue_code": ambiguity["issue_code"],
                    "reasons": ambiguity["reasons"],
                    "suggested_action": ambiguity["suggested_action"],
                    "requires_management_approval": ambiguity["requires_management_review"],
                }
            )
        for proposal in collector.proposals:
            worklist.append(
                {
                    "worklist_id": "prop:" + proposal["proposal_id"],
                    "item_kind": "proposal_review",
                    "priority": "medium",
                    "category": proposal["category"],
                    "record_type": proposal["record_type"],
                    "record_id": proposal["record_id"],
                    "display_name": proposal["display_name"],
                    "organization_id": proposal["organization_id"],
                    "issue_code": proposal["discrepancy"],
                    "reasons": [proposal["reason"]],
                    "suggested_action": (
                        f"Review proposed correction {proposal['field']}="
                        f"{proposal['proposed_value']!r} based on explicit evidence; "
                        "approve or reject during management review."
                    ),
                    "requires_management_approval": proposal["requires_management_approval"],
                }
            )
        worklist.sort(
            key=lambda item: (
                -_PRIORITY_RANK.get(item["priority"], 0),
                item["category"],
                item["record_type"],
                item["record_id"],
                item["issue_code"],
                item["worklist_id"],
            )
        )

        # ── Assemble deterministic manifest ─────────────────────────────────
        manifest: dict[str, Any] = {
            "schema_version": MANIFEST_SCHEMA_VERSION,
            "tool": TOOL_NAME,
            "mode": mode,
            "read_only": True,
            "rule_catalog": RULE_CATALOG,
            "target": {
                **(target_metadata or _safe_target_metadata()),
                "migration_head": int(migration_head or 0),
                "schema_compatibility": schema_compatibility,
                "fingerprint": fingerprint,
            },
            "excluded_scopes": collector.excluded_scopes,
            "record_totals": dict(sorted(collector.record_totals.items())),
            "intentional_shared": collector.intentional_shared,
            "preserved": dict(sorted(collector.preserved.items())),
            "extended_coverage": collector.extended_coverage,
            "dialing_provenance": {
                k: dict(sorted(v.items()))
                for k, v in sorted(collector.dialing_provenance.items())
            },
            "cold_inventory": {
                "measurement": "preservation_classification_counts_not_dial_eligible",
                "dial_eligible_inventory": False,
                "counts_semantics": (
                    "Category A preservation/classification counts only. These are "
                    "not canonical dial-eligible inventory counts; list eligibility, "
                    "contactability, suppression and dialing policy are not evaluated."
                ),
                "classification_counts": dict(
                    sorted(collector.cold_inventory["classification_counts"].items())
                ),
                "excluded_obligation_contact_ids": collector.cold_inventory[
                    "excluded_obligation_contact_ids"
                ],
                "preserved_fields": collector.cold_inventory["preserved_fields"],
            },
            "counts": {
                "by_record_type": dict(sorted(collector.by_record_type.items())),
                "by_category": {
                    cat: dict(sorted(rows.items()))
                    for cat, rows in sorted(collector.by_category.items())
                },
                "by_discrepancy": dict(sorted(collector.by_discrepancy.items())),
            },
            "proposals": collector.proposals,
            "ambiguities": collector.ambiguities,
            "management_review": {
                "total_items": len(worklist),
                "by_priority": {
                    priority: sum(1 for item in worklist if item["priority"] == priority)
                    for priority in ("high", "medium", "low")
                },
                "by_category": {
                    cat: sum(1 for item in worklist if item["category"] == cat)
                    for cat in ("A", "B", "C", "D", "E", "F", "G")
                },
                "worklist": worklist,
            },
        }
        checksum_payload = dict(manifest)
        manifest["manifest_checksum"] = "sha256:" + _sha256(
            _canonical_json(checksum_payload)
        )
        return manifest


def render_summary(manifest: dict[str, Any]) -> str:
    lines: list[str] = []
    lines.append("Phase 5F.1B.6 Reconciliation Audit (READ-ONLY)")
    lines.append("=" * 58)
    target = manifest.get("target", {})
    lines.append(f"mode: {manifest.get('mode')} (read_only={manifest.get('read_only')})")
    lines.append(f"target: {target.get('app_env')} / {target.get('host')}:{target.get('port')} / {target.get('database')}")
    lines.append(f"migration head: {target.get('migration_head')}")
    schema_compat = target.get("schema_compatibility") or {}
    if schema_compat:
        lines.append(
            "schema compatibility: "
            f"required_head={schema_compat.get('required_migration_head')} "
            f"deployed_head={schema_compat.get('deployed_migration_head')} "
            f"tables_checked={schema_compat.get('tables_checked')} "
            f"columns_checked={schema_compat.get('columns_checked')}"
        )
    fingerprint = target.get("fingerprint", {})
    lines.append(f"database fingerprint: {fingerprint.get('combined_sha256')}")
    lines.append(f"manifest checksum: {manifest.get('manifest_checksum')}")
    lines.append("")
    lines.append("Counts by category / record type:")
    for cat in ("A", "B", "C", "D", "E", "F", "G"):
        rows = manifest.get("counts", {}).get("by_category", {}).get(cat, {})
        total = sum(rows.values())
        detail = ", ".join(f"{k}={v}" for k, v in rows.items()) or "-"
        lines.append(f"  {cat}: total={total} ({detail})")
    lines.append("")
    lines.append("Discrepancy counts:")
    for code, value in manifest.get("counts", {}).get("by_discrepancy", {}).items():
        lines.append(f"  {code}: {value}")
    lines.append("")
    shared = manifest.get("intentional_shared", {}).get("counts", {})
    lines.append(
        "Intentional shared preserved: "
        f"system_lists={shared.get('shared_system_lists', 0)}, "
        f"confirmed_public_buyers={shared.get('confirmed_public_buyers', 0)}"
    )
    extended = manifest.get("extended_coverage", {})
    if extended:
        lines.append(
            "Extended preservation/reference coverage: "
            f"report_subscriptions={extended.get('report_subscriptions', {}).get('total_rows', 0)}, "
            f"suppressions={extended.get('communication_governance', {}).get('suppressions', {}).get('total_rows', 0)}, "
            f"consents={extended.get('communication_governance', {}).get('consents', {}).get('total_rows', 0)}, "
            f"deal_receipts={extended.get('deal_records', {}).get('deal_receipts', {}).get('total_rows', 0)}, "
            f"expenses={extended.get('deal_records', {}).get('expense_items', {}).get('total_rows', 0)}, "
            f"reschedule_history={extended.get('event_reschedule_history', {}).get('total_rows', 0)}, "
            f"obligation_events={extended.get('communication_obligation_events', {}).get('total_rows', 0)}, "
            f"sms_assignment_history={extended.get('sms_conversation_assignment_history', {}).get('total_rows', 0)}"
        )
    lines.append(
        f"Proposals: {len(manifest.get('proposals', []))} "
        "(all require management approval; nothing applied)"
    )
    lines.append(f"Ambiguities: {len(manifest.get('ambiguities', []))}")
    review = manifest.get("management_review", {})
    lines.append(
        "Management worklist: "
        f"total={review.get('total_items', 0)} "
        f"high={review.get('by_priority', {}).get('high', 0)} "
        f"medium={review.get('by_priority', {}).get('medium', 0)} "
        f"low={review.get('by_priority', {}).get('low', 0)}"
    )
    worklist = review.get("worklist", [])
    if worklist:
        lines.append("")
        lines.append("Top management review items:")
        for item in worklist[:15]:
            lines.append(
                f"  [{item['priority'].upper()}] {item['category']} {item['record_type']} "
                f"{item['record_id']} ({item['display_name']}): {item['issue_code']} -> "
                f"{item['suggested_action']}"
            )
    return "\n".join(lines) + "\n"


def render_worklist_markdown(manifest: dict[str, Any]) -> str:
    review = manifest.get("management_review", {})
    lines = [
        "# Phase 5F.1B.6 Management Review Worklist",
        "",
        f"- Mode: `{manifest.get('mode')}` (database-enforced read-only)",
        f"- Manifest checksum: `{manifest.get('manifest_checksum')}`",
        f"- Database fingerprint: `{manifest.get('target', {}).get('fingerprint', {}).get('combined_sha256')}`",
        f"- Items: {review.get('total_items', 0)}",
        "",
        "No data has been changed. Review each item and the proposal manifest before any",
        "future approved reconciliation. Do not use activity, notes, list membership, or",
        "acquisition credit as ownership evidence.",
        "",
    ]
    for item in review.get("worklist", []):
        lines.append(
            f"## [{item['priority'].upper()}] {item['category']} / {item['record_type']} "
            f"`{item['record_id']}`"
        )
        lines.append(f"- Display: {item['display_name']}")
        lines.append(f"- Organization: `{item.get('organization_id') or 'NULL'}`")
        lines.append(f"- Item: {item['item_kind']} / {item['issue_code']}")
        lines.append(f"- Reasons: {'; '.join(item['reasons'])}")
        lines.append(f"- Action: {item['suggested_action']}")
        lines.append("")
    return "\n".join(lines)


async def run_cli(
    *,
    mode: str,
    output_dir: str | None = None,
    print_json: bool = False,
) -> int:
    if mode not in READ_ONLY_MODES:
        print(f"phase5f_reconciliation_audit: unsupported mode '{mode}'.")
        return 2
    assert_safe_database_environment("read")
    metadata = _safe_target_metadata()
    try:
        async with get_db_context(operation="read") as conn:
            manifest = await build_reconciliation_manifest(
                conn, mode=mode, target_metadata=metadata
            )
    except SchemaCompatibilityError as exc:
        print(f"phase5f_reconciliation_audit: {exc}", file=sys.stderr)
        return 3
    except asyncpg.PostgresConnectionError as exc:
        print(
            "phase5f_reconciliation_audit: database connection failed "
            f"({type(exc).__name__}); raw connection details suppressed.",
            file=sys.stderr,
        )
        return 4
    except asyncpg.PostgresError as exc:
        sqlstate = str(getattr(exc, "sqlstate", "") or "unknown")
        if len(sqlstate) != 5 or not sqlstate.isalnum():
            sqlstate = "unknown"
        print(
            "phase5f_reconciliation_audit: database error "
            f"(type={type(exc).__name__}, sqlstate={sqlstate}); raw error text suppressed.",
            file=sys.stderr,
        )
        return 4
    except (OSError, TimeoutError) as exc:
        print(
            "phase5f_reconciliation_audit: io/timeout failure "
            f"({type(exc).__name__}); raw details suppressed.",
            file=sys.stderr,
        )
        return 4
    except Exception as exc:
        print(
            "phase5f_reconciliation_audit: audit failed "
            f"({type(exc).__name__}); raw details suppressed.",
            file=sys.stderr,
        )
        return 4
    if print_json:
        print(json.dumps(manifest, sort_keys=True, indent=2, ensure_ascii=True))
    else:
        print(render_summary(manifest), end="")
    if output_dir:
        out = Path(output_dir)
        out.mkdir(parents=True, exist_ok=True)
        (out / "reconciliation_manifest.json").write_text(
            json.dumps(manifest, sort_keys=True, indent=2, ensure_ascii=True) + "\n",
            encoding="utf-8",
        )
        (out / "management_review_worklist.md").write_text(
            render_worklist_markdown(manifest), encoding="utf-8"
        )
        (out / "summary.txt").write_text(render_summary(manifest), encoding="utf-8")
        if not print_json:
            print(f"Wrote audit artifacts to {out}")
    return 0


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=(
            "Read-only Phase 5F.1B.5 legacy-data reconciliation audit. "
            "Both audit and dry-run modes are database-enforced read-only."
        )
    )
    parser.add_argument(
        "--mode",
        choices=READ_ONLY_MODES,
        default="audit",
        help="audit (full report) or dry-run (proposal manifest review); both read-only.",
    )
    parser.add_argument(
        "--output-dir",
        default=None,
        help="Optional directory for manifest JSON, summary, and management worklist.",
    )
    parser.add_argument(
        "--json",
        action="store_true",
        help="Print the deterministic manifest JSON to stdout instead of summary.",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    try:
        return asyncio.run(
            run_cli(mode=args.mode, output_dir=args.output_dir, print_json=args.json)
        )
    except Exception as exc:
        print(
            "phase5f_reconciliation_audit: failed "
            f"({type(exc).__name__}); raw details suppressed.",
            file=sys.stderr,
        )
        return 4


if __name__ == "__main__":
    raise SystemExit(main())
