-- backend/scripts/phase5f_source_aggregates.sql
--
-- Read-only aggregate-only source capture for Phase 5F.1B.7 backup/restore
-- preservation checks. Prints ONLY material business table names and exact row
-- counts (table|count); no individual rows or column values are selected.
--
-- Run immediately before and immediately after the production pg_dump using
-- psql with sslmode=verify-full and the downloaded Supabase root certificate.
-- If a material table does not exist yet in the source schema it is skipped.
-- Run with psql flags: -q -t -A -F '|' -v ON_ERROR_STOP=1 -f phase5f_source_aggregates.sql


SELECT format(
    'SELECT %L || ''|'' || count(*)::text FROM public.%I',
    table_name,
    table_name
)
FROM information_schema.tables
WHERE table_schema = 'public'
  AND table_type = 'BASE TABLE'
  AND table_name = ANY (ARRAY[
    'organizations',
    'operators',
    'buyers',
    'agents',
    'leads',
    'events',
    'call_logs',
    'campaign_lists',
    'campaign_memberships',
    'contact_work_state',
    'work_allocations',
    'communication_obligations',
    'relationship_ownership_history',
    'relationship_status_history',
    'contact_acquisition_events',
    'relationship_contributions',
    'contact_meaningful_interactions',
    'contact_reservations',
    'documents',
    'sms_conversations',
    'sms_messages',
    'sms_conversation_commitments',
    'deals',
    'deal_responsibilities',
    'deal_handoffs',
    'deal_tasks',
    'deal_receipts',
    'deal_events',
    'deal_collaborators',
    'deal_assignment_agreements',
    'deal_buyer_engagements',
    'deal_marketing_cycles',
    'lead_opportunity_responsibility_history',
    'opportunity_handoffs',
    'report_subscriptions',
    'expense_items',
    'communication_suppressions',
    'communication_consents',
    'communication_obligation_events',
    'event_reschedule_history',
    'sms_conversation_assignment_history'
  ])
ORDER BY table_name
\gexec
