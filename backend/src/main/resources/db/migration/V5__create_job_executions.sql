CREATE TABLE job_executions (

    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,

    execution_id UUID NOT NULL DEFAULT gen_random_uuid(),

    job_id BIGINT NOT NULL,

    schedule_id BIGINT,

    triggered_by BIGINT,

    trigger_type VARCHAR(20) NOT NULL,

    status VARCHAR(30) NOT NULL DEFAULT 'SCHEDULED',

    job_type VARCHAR(40) NOT NULL,

    priority VARCHAR(20) NOT NULL,

    priority_weight INTEGER GENERATED ALWAYS AS (
        CASE priority
            WHEN 'LOW' THEN 10
            WHEN 'NORMAL' THEN 20
            WHEN 'HIGH' THEN 30
            WHEN 'CRITICAL' THEN 40
        END
    ) STORED,

    payload JSONB NOT NULL DEFAULT '{}'::JSONB,

    timeout_seconds INTEGER NOT NULL,

    max_retries INTEGER NOT NULL,

    retry_delay_seconds INTEGER NOT NULL,

    attempt_count INTEGER NOT NULL DEFAULT 0,

    scheduled_at TIMESTAMPTZ NOT NULL,

    available_at TIMESTAMPTZ NOT NULL,

    queued_at TIMESTAMPTZ,

    started_at TIMESTAMPTZ,

    completed_at TIMESTAMPTZ,

    next_retry_at TIMESTAMPTZ,

    result_payload JSONB,

    error_message VARCHAR(4000),

    cancellation_requested_at TIMESTAMPTZ,

    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,

    updated_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,

    version BIGINT NOT NULL DEFAULT 0,

    CONSTRAINT uq_job_executions_execution_id
        UNIQUE (execution_id),

    CONSTRAINT fk_job_executions_job
        FOREIGN KEY (job_id)
        REFERENCES jobs (id)
        ON DELETE RESTRICT,

    CONSTRAINT fk_job_executions_schedule_job
        FOREIGN KEY (schedule_id, job_id)
        REFERENCES job_schedules (id, job_id)
        ON DELETE RESTRICT,

    CONSTRAINT fk_job_executions_triggered_by
        FOREIGN KEY (triggered_by)
        REFERENCES app_users (id)
        ON DELETE RESTRICT,

    CONSTRAINT chk_job_executions_trigger_type
        CHECK (
            trigger_type IN (
                'MANUAL',
                'SCHEDULED',
                'DEPENDENCY'
            )
        ),

    CONSTRAINT chk_job_executions_trigger_source
        CHECK (
            (
                trigger_type = 'MANUAL'
                AND triggered_by IS NOT NULL
                AND schedule_id IS NULL
            )
            OR
            (
                trigger_type = 'SCHEDULED'
                AND schedule_id IS NOT NULL
            )
            OR
            (
                trigger_type = 'DEPENDENCY'
                AND schedule_id IS NULL
            )
        ),

    CONSTRAINT chk_job_executions_status
        CHECK (
            status IN (
                'SCHEDULED',
                'QUEUED',
                'RUNNING',
                'SUCCEEDED',
                'FAILED',
                'RETRY_SCHEDULED',
                'CANCEL_REQUESTED',
                'CANCELLED',
                'TIMED_OUT',
                'DEAD_LETTER'
            )
        ),

    CONSTRAINT chk_job_executions_type
        CHECK (
            job_type IN (
                'SIMULATION',
                'DATA_PROCESSING',
                'REPORT_GENERATION',
                'CHECKSUM',
                'BATCH_PROCESSING',
                'HEALTH_CHECK'
            )
        ),

    CONSTRAINT chk_job_executions_priority
        CHECK (
            priority IN (
                'LOW',
                'NORMAL',
                'HIGH',
                'CRITICAL'
            )
        ),

    CONSTRAINT chk_job_executions_payload
        CHECK (
            JSONB_TYPEOF(payload) = 'object'
            AND OCTET_LENGTH(payload::TEXT) <= 65536
        ),

    CONSTRAINT chk_job_executions_timeout
        CHECK (
            timeout_seconds BETWEEN 1 AND 86400
        ),

    CONSTRAINT chk_job_executions_max_retries
        CHECK (
            max_retries BETWEEN 0 AND 10
        ),

    CONSTRAINT chk_job_executions_retry_delay
        CHECK (
            retry_delay_seconds BETWEEN 1 AND 3600
        ),

    CONSTRAINT chk_job_executions_attempt_count
        CHECK (
            attempt_count >= 0
            AND attempt_count <= max_retries + 1
        ),

    CONSTRAINT chk_job_executions_availability
        CHECK (
            available_at >= scheduled_at
        ),

    CONSTRAINT chk_job_executions_retry_timestamp
        CHECK (
            (
                status = 'RETRY_SCHEDULED'
                AND next_retry_at IS NOT NULL
            )
            OR
            (
                status <> 'RETRY_SCHEDULED'
                AND next_retry_at IS NULL
            )
        ),

    CONSTRAINT chk_job_executions_terminal_timestamp
        CHECK (
            (
                status IN (
                    'SUCCEEDED',
                    'CANCELLED',
                    'DEAD_LETTER'
                )
                AND completed_at IS NOT NULL
            )
            OR
            (
                status NOT IN (
                    'SUCCEEDED',
                    'CANCELLED',
                    'DEAD_LETTER'
                )
                AND completed_at IS NULL
            )
        ),

    CONSTRAINT chk_job_executions_cancellation
        CHECK (
            status <> 'CANCEL_REQUESTED'
            OR cancellation_requested_at IS NOT NULL
        ),

    CONSTRAINT chk_job_executions_result_size
        CHECK (
            result_payload IS NULL
            OR OCTET_LENGTH(
                result_payload::TEXT
            ) <= 1048576
        ),

    CONSTRAINT chk_job_executions_version
        CHECK (version >= 0),

    CONSTRAINT chk_job_executions_timestamps
        CHECK (updated_at >= created_at)
);

CREATE INDEX idx_job_executions_job
    ON job_executions (
        job_id,
        created_at DESC,
        id DESC
    );

CREATE INDEX idx_job_executions_schedule
    ON job_executions (schedule_id);

CREATE INDEX idx_job_executions_triggered_by
    ON job_executions (triggered_by);

CREATE INDEX idx_job_executions_status
    ON job_executions (status);

CREATE INDEX idx_job_executions_dispatch
    ON job_executions (
        priority_weight DESC,
        available_at,
        id
    )
    WHERE status = 'QUEUED';

CREATE INDEX idx_job_executions_scheduled
    ON job_executions (available_at, id)
    WHERE status = 'SCHEDULED';

CREATE INDEX idx_job_executions_retry
    ON job_executions (next_retry_at, id)
    WHERE status = 'RETRY_SCHEDULED';

CREATE INDEX idx_job_executions_created_at
    ON job_executions (
        created_at DESC,
        id DESC
    );

CREATE UNIQUE INDEX uq_job_executions_schedule_occurrence
    ON job_executions (
        schedule_id,
        scheduled_at
    )
    WHERE schedule_id IS NOT NULL;

COMMENT ON TABLE job_executions IS
    'Individual job executions and their lifecycle state';

COMMENT ON COLUMN job_executions.execution_id IS
    'Public execution identifier for API and event messages';

COMMENT ON COLUMN job_executions.payload IS
    'Snapshot of job configuration at execution creation';

COMMENT ON COLUMN job_executions.attempt_count IS
    'Number of execution attempts started';

COMMENT ON COLUMN job_executions.available_at IS
    'Earliest timestamp at which execution can be dispatched';

COMMENT ON COLUMN job_executions.priority_weight IS
    'Database-generated numeric scheduling priority';

COMMENT ON COLUMN job_executions.version IS
    'Optimistic locking version';

