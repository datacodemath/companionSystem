-- Apply as the schema owner after bootstrap, in the isolated application DB.
-- The operator provisions this dedicated login independently. No secrets here.
BEGIN;
SET LOCAL search_path = pg_catalog;
DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_roles WHERE rolname = 'autonomy_controller'
        AND rolcanlogin AND NOT (rolsuper OR rolcreatedb OR rolcreaterole
            OR rolreplication OR rolbypassrls)
    ) OR EXISTS (
        SELECT 1 FROM pg_auth_members WHERE 'autonomy_controller'::regrole IN (member, roleid)
    ) OR has_schema_privilege('autonomy_controller', 'public', 'CREATE')
      OR has_database_privilege('autonomy_controller', current_database(), 'CREATE')
    THEN
        RAISE EXCEPTION 'Independent unprivileged controller login required';
    END IF;
END $$;

GRANT USAGE ON SCHEMA public TO autonomy_controller;
GRANT SELECT, UPDATE (admission_open, generation, drained, hlb_ledger_identity)
    ON public.autonomy_maintenance TO autonomy_controller;
GRANT SELECT (state) ON public.autonomy_runs TO autonomy_controller;
GRANT SELECT (state) ON public.autonomy_outbox TO autonomy_controller;
GRANT SELECT (enabled) ON public.autonomy_schedules TO autonomy_controller;
GRANT SELECT (attempt_id, finished_at, cleanup_state, cleanup_verified, receipt_hash)
    ON public.autonomy_attempts TO autonomy_controller;
GRANT SELECT (state) ON public.autonomy_turn_admissions TO autonomy_controller;
GRANT SELECT (attempt_id) ON public.autonomy_native_attempt_registrations TO autonomy_controller;
GRANT SELECT (committed_at) ON public.autonomy_turn_capabilities TO autonomy_controller;
COMMIT;
