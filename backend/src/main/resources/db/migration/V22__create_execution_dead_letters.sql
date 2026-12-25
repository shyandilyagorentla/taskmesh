
ALTER TABLE job_executions
    ADD CONSTRAINT uq_job_executions_id_job
        UNIQUE (id, job_id);


CREATE TABLE execution_dead_letters (

    execution_row_id BIGINT PRIMARY KEY,

    job_id BIGINT NOT NULL,

    dead_lettered_at TIMESTAMPTZ NOT NULL,

    status VARCHAR(20) NOT NULL DEFAULT 'OPEN',

    replay_execution_row_id BIGINT,

    replay_requested_by BIGINT,

    replay_request_id UUID,

    replayed_at TIMESTAMPTZ,

    version BIGINT NOT NULL DEFAULT 0,


    -- Original execution identity and job ownership.

    CONSTRAINT fk_dead_letters_original_execution
        FOREIGN KEY (
            execution_row_id,
            job_id
        )
        REFERENCES job_executions (
            id,
            job_id
        )
        ON DELETE CASCADE,


    -- Replacement execution must belong to the same job.

    CONSTRAINT fk_dead_letters_replay_execution
        FOREIGN KEY (
            replay_execution_row_id,
            job_id
        )
        REFERENCES job_executions (
            id,
            job_id
        )
        ON DELETE NO ACTION
        DEFERRABLE INITIALLY DEFERRED,


    CONSTRAINT fk_dead_letters_replay_actor
        FOREIGN KEY (replay_requested_by)
        REFERENCES app_users (id)
        ON DELETE RESTRICT,


    -- A replacement execution cannot belong to multiple
    -- original dead-letter entries.

    CONSTRAINT uq_dead_letters_replay_execution
        UNIQUE (replay_execution_row_id),


    -- Global replay request identity prevents a request
    -- identifier from authorizing multiple replays.

    CONSTRAINT uq_dead_letters_replay_request
        UNIQUE (replay_request_id),


    CONSTRAINT chk_dead_letters_status
        CHECK (
            status IN (
                'OPEN',
                'REPLAYED'
            )
        ),


    CONSTRAINT chk_dead_letters_version
        CHECK (version >= 0),


    CONSTRAINT chk_dead_letters_no_self_replay
        CHECK (
            replay_execution_row_id IS NULL
            OR replay_execution_row_id <> execution_row_id
        ),


    CONSTRAINT chk_dead_letters_replay_request
        CHECK (
            replay_request_id IS NULL
            OR replay_request_id <>
                '00000000-0000-0000-0000-000000000000'::uuid
        ),


    CONSTRAINT chk_dead_letters_replay_timestamp
        CHECK (
            replayed_at IS NULL
            OR replayed_at >= dead_lettered_at
        ),


    -- OPEN records cannot contain partial replay metadata.
    -- REPLAYED records require complete replay metadata.

    CONSTRAINT chk_dead_letters_replay_state
        CHECK (

            (
                status = 'OPEN'

                AND replay_execution_row_id IS NULL

                AND replay_requested_by IS NULL

                AND replay_request_id IS NULL

                AND replayed_at IS NULL
            )

            OR

            (
                status = 'REPLAYED'

                AND replay_execution_row_id IS NOT NULL

                AND replay_requested_by IS NOT NULL

                AND replay_request_id IS NOT NULL

                AND replayed_at IS NOT NULL
            )
        )
);


-- Efficient management listing and pagination.

CREATE INDEX idx_dead_letters_status_time

    ON execution_dead_letters (
        status,
        dead_lettered_at DESC,
        execution_row_id DESC
    );


CREATE INDEX idx_dead_letters_job_time

    ON execution_dead_letters (
        job_id,
        dead_lettered_at DESC,
        execution_row_id DESC
    );


-- =========================================================
-- HISTORICAL BACKFILL
-- =========================================================

-- Preserve the original terminal execution timestamp.
-- Do not alter execution status, ownership or attempt count.

INSERT INTO execution_dead_letters (

    execution_row_id,

    job_id,

    dead_lettered_at,

    status
)

SELECT

    e.id,

    e.job_id,

    e.completed_at,

    'OPEN'

FROM job_executions e

WHERE e.status = 'DEAD_LETTER';


-- =========================================================
-- AUTOMATIC TRANSACTIONAL REGISTRATION
-- =========================================================

CREATE FUNCTION register_execution_dead_letter()

RETURNS TRIGGER

LANGUAGE plpgsql

AS $function$

BEGIN

    IF NEW.status = 'DEAD_LETTER' THEN

        INSERT INTO execution_dead_letters (

            execution_row_id,

            job_id,

            dead_lettered_at,

            status
        )

        VALUES (

            NEW.id,

            NEW.job_id,

            NEW.completed_at,

            'OPEN'
        )

        ON CONFLICT (execution_row_id)
            DO NOTHING;

    END IF;

    RETURN NEW;

END;

$function$;


CREATE TRIGGER trg_register_execution_dead_letter

AFTER INSERT OR UPDATE OF status

ON job_executions

FOR EACH ROW

WHEN (NEW.status = 'DEAD_LETTER')

EXECUTE FUNCTION register_execution_dead_letter();


-- =========================================================
-- SCHEMA DOCUMENTATION
-- =========================================================

COMMENT ON TABLE execution_dead_letters IS

    'Durable management registry for terminal dead-letter executions';


COMMENT ON COLUMN execution_dead_letters.execution_row_id IS

    'Original execution that reached DEAD_LETTER';


COMMENT ON COLUMN execution_dead_letters.dead_lettered_at IS

    'Original terminal execution completion timestamp';


COMMENT ON COLUMN execution_dead_letters.replay_execution_row_id IS

    'New execution created by an authorized manual replay';


COMMENT ON COLUMN execution_dead_letters.replay_request_id IS

    'Unique durable identity of the accepted replay request';


COMMENT ON COLUMN execution_dead_letters.status IS

    'OPEN or REPLAYED; does not represent replacement execution outcome';


COMMENT ON COLUMN execution_dead_letters.version IS

    'Optimistic concurrency version for management transitions';
