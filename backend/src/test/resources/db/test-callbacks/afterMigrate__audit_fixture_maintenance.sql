-- TEST RESOURCES ONLY.
-- Existing integration tests need explicit fixture maintenance.
-- Never package this callback in the production application.

DO $$
BEGIN
    IF current_database() <> 'taskmesh_test'
       OR current_user <> session_user
       OR NOT EXISTS (
           SELECT 1
           FROM pg_catalog.pg_roles
           WHERE rolname = current_user
             AND rolsuper
       )
    THEN
        RAISE EXCEPTION
            'Audit fixture maintenance requires the isolated test database owner';
    END IF;
END;
$$;

ALTER TABLE public.audit_logs
    DISABLE TRIGGER trg_audit_logs_append_only;
