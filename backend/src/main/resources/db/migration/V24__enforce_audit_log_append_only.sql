-- Database-level append-only audit records.
-- INSERT and SELECT remain unaffected.
-- This migration contains no runtime bypass.

CREATE FUNCTION public.reject_audit_log_mutation()
RETURNS TRIGGER
LANGUAGE plpgsql
SET search_path = pg_catalog, pg_temp
AS $$
BEGIN
    RAISE EXCEPTION USING
        ERRCODE = '55000',
        MESSAGE = 'Audit records are append-only';
END;
$$;

CREATE TRIGGER trg_audit_logs_append_only
BEFORE UPDATE OR DELETE OR TRUNCATE
ON public.audit_logs
FOR EACH STATEMENT
EXECUTE FUNCTION public.reject_audit_log_mutation();

ALTER TABLE public.audit_logs
    ENABLE ALWAYS TRIGGER trg_audit_logs_append_only;

COMMENT ON FUNCTION public.reject_audit_log_mutation()
IS 'Rejects modification and removal of persisted audit records.';

COMMENT ON TRIGGER trg_audit_logs_append_only
ON public.audit_logs
IS 'Append-only audit protection for update, delete and truncate.';
