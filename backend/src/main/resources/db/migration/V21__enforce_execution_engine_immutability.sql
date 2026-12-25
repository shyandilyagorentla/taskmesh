CREATE FUNCTION enforce_execution_engine_immutability()

RETURNS TRIGGER

LANGUAGE plpgsql

AS $$
BEGIN

    IF OLD.execution_engine IS NOT NULL

       AND NEW.execution_engine IS DISTINCT FROM
           OLD.execution_engine

    THEN

        RAISE EXCEPTION
            'Execution engine ownership cannot be changed'

            USING ERRCODE = '23514';

    END IF;

    RETURN NEW;

END;
$$;


CREATE TRIGGER trg_execution_engine_immutable

    BEFORE UPDATE OF execution_engine

    ON job_executions

    FOR EACH ROW

    EXECUTE FUNCTION
        enforce_execution_engine_immutability();


COMMENT ON FUNCTION
    enforce_execution_engine_immutability()

IS
    'Prevents reassignment or removal of established '
    'execution engine ownership.';
