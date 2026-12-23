CREATE TABLE execution_attempts (

    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,

    attempt_id UUID NOT NULL DEFAULT gen_random_uuid(),

    execution_id BIGINT NOT NULL,

    worker_id BIGINT NOT NULL,

    worker_instance_id UUID NOT NULL,

    attempt_number INTEGER NOT NULL,

    status VARCHAR(20) NOT NULL DEFAULT 'RUNNING',

    fencing_token BIGINT NOT NULL,

    started_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,

    completed_at TIMESTAMPTZ,

    duration_ms BIGINT,

    result_payload JSONB,

    error_code VARCHAR(100),

    error_message VARCHAR(4000),

    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,

    updated_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,

    version BIGINT NOT NULL DEFAULT 0,

    CONSTRAINT uq_execution_attempts_attempt_id
        UNIQUE (attempt_id),

    CONSTRAINT uq_execution_attempts_number
        UNIQUE (execution_id, attempt_number),

    CONSTRAINT uq_execution_attempts_fencing
        UNIQUE (execution_id, fencing_token),

    CONSTRAINT uq_execution_attempts_ownership
        UNIQUE (
            id,
            execution_id,
            worker_id,
            worker_instance_id,
            fencing_token
        ),

    CONSTRAINT fk_execution_attempts_execution
        FOREIGN KEY (execution_id)
        REFERENCES job_executions (id)
        ON DELETE RESTRICT,

    CONSTRAINT fk_execution_attempts_worker
        FOREIGN KEY (worker_id)
        REFERENCES workers (id)
        ON DELETE RESTRICT,

    CONSTRAINT chk_execution_attempts_number
        CHECK (attempt_number BETWEEN 1 AND 11),

    CONSTRAINT chk_execution_attempts_status
        CHECK (
            status IN (
                'RUNNING',
                'SUCCEEDED',
                'FAILED',
                'CANCELLED',
                'TIMED_OUT',
                'ABANDONED'
            )
        ),

    CONSTRAINT chk_execution_attempts_fencing
        CHECK (fencing_token > 0),

    CONSTRAINT chk_execution_attempts_completion
        CHECK (
            (
                status = 'RUNNING'
                AND completed_at IS NULL
            )
            OR
            (
                status <> 'RUNNING'
                AND completed_at IS NOT NULL
            )
        ),

    CONSTRAINT chk_execution_attempts_completed_at
        CHECK (
            completed_at IS NULL
            OR completed_at >= started_at
        ),

    CONSTRAINT chk_execution_attempts_duration
        CHECK (
            duration_ms IS NULL
            OR duration_ms >= 0
        ),

    CONSTRAINT chk_execution_attempts_running_duration
        CHECK (
            status <> 'RUNNING'
            OR duration_ms IS NULL
        ),

    CONSTRAINT chk_execution_attempts_result_size
        CHECK (
            result_payload IS NULL
            OR OCTET_LENGTH(result_payload::TEXT) <= 1048576
        ),

    CONSTRAINT chk_execution_attempts_version
        CHECK (version >= 0),

    CONSTRAINT chk_execution_attempts_timestamps
        CHECK (updated_at >= created_at)
);

CREATE INDEX idx_execution_attempts_worker
    ON execution_attempts (
        worker_id,
        started_at DESC,
        id DESC
    );

CREATE INDEX idx_execution_attempts_status
    ON execution_attempts (status);

CREATE INDEX idx_execution_attempts_started_at
    ON execution_attempts (started_at DESC);

CREATE UNIQUE INDEX uq_execution_attempts_single_running
    ON execution_attempts (execution_id)
    WHERE status = 'RUNNING';

COMMENT ON TABLE execution_attempts IS
    'Historical records of individual execution attempts';

COMMENT ON COLUMN execution_attempts.attempt_number IS
    'Sequential attempt number beginning at one';

COMMENT ON COLUMN execution_attempts.fencing_token IS
    'Monotonically increasing ownership token assigned during execution claiming';

COMMENT ON COLUMN execution_attempts.worker_instance_id IS
    'Worker process incarnation responsible for this attempt';

COMMENT ON COLUMN execution_attempts.duration_ms IS
    'Measured execution duration in milliseconds';

