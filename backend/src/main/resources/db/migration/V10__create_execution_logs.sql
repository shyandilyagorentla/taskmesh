CREATE TABLE execution_logs (

    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,

    log_id UUID NOT NULL DEFAULT gen_random_uuid(),

    execution_id BIGINT NOT NULL,

    attempt_id BIGINT,

    log_level VARCHAR(10) NOT NULL DEFAULT 'INFO',

    source VARCHAR(100) NOT NULL,

    message VARCHAR(8000) NOT NULL,

    context JSONB NOT NULL DEFAULT '{}'::JSONB,

    correlation_id UUID,

    logged_at TIMESTAMPTZ NOT NULL
        DEFAULT CURRENT_TIMESTAMP,

    created_at TIMESTAMPTZ NOT NULL
        DEFAULT CURRENT_TIMESTAMP,

    CONSTRAINT uq_execution_logs_log_id
        UNIQUE (log_id),

    CONSTRAINT fk_execution_logs_execution
        FOREIGN KEY (execution_id)
        REFERENCES job_executions (id)
        ON DELETE RESTRICT,

    CONSTRAINT fk_execution_logs_attempt
        FOREIGN KEY (attempt_id)
        REFERENCES execution_attempts (id)
        ON DELETE RESTRICT,

    CONSTRAINT chk_execution_logs_level
        CHECK (
            log_level IN (
                'TRACE',
                'DEBUG',
                'INFO',
                'WARN',
                'ERROR'
            )
        ),

    CONSTRAINT chk_execution_logs_source
        CHECK (CHAR_LENGTH(BTRIM(source)) > 0),

    CONSTRAINT chk_execution_logs_message
        CHECK (CHAR_LENGTH(BTRIM(message)) > 0),

    CONSTRAINT chk_execution_logs_context
        CHECK (
            JSONB_TYPEOF(context) = 'object'
            AND OCTET_LENGTH(context::TEXT) <= 16384
        )
);

ALTER TABLE execution_attempts
    ADD CONSTRAINT uq_execution_attempts_id_execution
    UNIQUE (id, execution_id);

ALTER TABLE execution_logs
    ADD CONSTRAINT fk_execution_logs_attempt_execution
    FOREIGN KEY (attempt_id, execution_id)
    REFERENCES execution_attempts (id, execution_id)
    ON DELETE RESTRICT;

CREATE INDEX idx_execution_logs_execution_time
    ON execution_logs (
        execution_id,
        logged_at,
        id
    );

CREATE INDEX idx_execution_logs_attempt_time
    ON execution_logs (
        attempt_id,
        logged_at,
        id
    )
    WHERE attempt_id IS NOT NULL;

CREATE INDEX idx_execution_logs_level_time
    ON execution_logs (
        log_level,
        logged_at DESC
    );

CREATE INDEX idx_execution_logs_logged_at
    ON execution_logs (logged_at DESC, id DESC);

CREATE INDEX idx_execution_logs_correlation
    ON execution_logs (correlation_id)
    WHERE correlation_id IS NOT NULL;

COMMENT ON TABLE execution_logs IS
    'Structured runtime logs associated with job executions';

COMMENT ON COLUMN execution_logs.context IS
    'Additional structured execution log attributes';

COMMENT ON COLUMN execution_logs.correlation_id IS
    'Identifier used to correlate related execution events';

COMMENT ON COLUMN execution_logs.logged_at IS
    'Timestamp at which the log event occurred';

