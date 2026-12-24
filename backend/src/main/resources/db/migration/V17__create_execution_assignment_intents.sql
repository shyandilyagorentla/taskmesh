CREATE TABLE execution_assignment_intents (

    event_id UUID PRIMARY KEY,

    execution_row_id BIGINT NOT NULL,

    worker_registry_id BIGINT NOT NULL,

    worker_instance_id UUID NOT NULL,

    job_type VARCHAR(40) NOT NULL,

    expected_execution_version BIGINT NOT NULL,

    status VARCHAR(20) NOT NULL DEFAULT 'OPEN',

    expires_at TIMESTAMPTZ NOT NULL,

    closed_at TIMESTAMPTZ,

    close_reason VARCHAR(100),

    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,

    updated_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,

    version BIGINT NOT NULL DEFAULT 0,

    CONSTRAINT fk_assignment_intent_outbox
        FOREIGN KEY (event_id)
        REFERENCES outbox_events (event_id)
        ON DELETE RESTRICT,

    CONSTRAINT fk_assignment_intent_execution
        FOREIGN KEY (execution_row_id)
        REFERENCES job_executions (id)
        ON DELETE RESTRICT,

    CONSTRAINT fk_assignment_intent_worker
        FOREIGN KEY (worker_registry_id)
        REFERENCES workers (id)
        ON DELETE RESTRICT,

    CONSTRAINT chk_assignment_intent_event_id
        CHECK (
            event_id <>
            '00000000-0000-0000-0000-000000000000'::UUID
        ),

    CONSTRAINT chk_assignment_intent_instance
        CHECK (
            worker_instance_id <>
            '00000000-0000-0000-0000-000000000000'::UUID
        ),

    CONSTRAINT chk_assignment_intent_job_type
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

    CONSTRAINT chk_assignment_intent_execution_version
        CHECK (expected_execution_version >= 0),

    CONSTRAINT chk_assignment_intent_status
        CHECK (
            status IN (
                'OPEN',
                'CLAIMED',
                'EXPIRED',
                'OBSOLETE'
            )
        ),

    CONSTRAINT chk_assignment_intent_expiry
        CHECK (expires_at > created_at),

    CONSTRAINT chk_assignment_intent_closure
        CHECK (
            (
                status = 'OPEN'
                AND closed_at IS NULL
                AND close_reason IS NULL
            )
            OR
            (
                status = 'CLAIMED'
                AND closed_at IS NOT NULL
                AND closed_at < expires_at
                AND close_reason IS NULL
            )
            OR
            (
                status IN ('EXPIRED', 'OBSOLETE')
                AND closed_at IS NOT NULL
                AND close_reason IS NOT NULL
                AND length(btrim(close_reason)) > 0
            )
        ),

    CONSTRAINT chk_assignment_intent_expired_closure
        CHECK (
            status <> 'EXPIRED'
            OR closed_at >= expires_at
        ),

    CONSTRAINT chk_assignment_intent_timestamps
        CHECK (
            updated_at >= created_at
            AND (
                closed_at IS NULL
                OR (
                    closed_at >= created_at
                    AND updated_at >= closed_at
                )
            )
        ),

    CONSTRAINT chk_assignment_intent_version
        CHECK (version >= 0)
);

CREATE UNIQUE INDEX uq_assignment_intent_open_execution
    ON execution_assignment_intents (execution_row_id)
    WHERE status = 'OPEN';

CREATE INDEX idx_assignment_intent_open_worker
    ON execution_assignment_intents (
        worker_registry_id,
        worker_instance_id,
        created_at,
        event_id
    )
    WHERE status = 'OPEN';

CREATE INDEX idx_assignment_intent_expiry
    ON execution_assignment_intents (
        expires_at,
        event_id
    )
    WHERE status = 'OPEN';

CREATE INDEX idx_assignment_intent_execution_history
    ON execution_assignment_intents (
        execution_row_id,
        created_at DESC,
        event_id
    );

CREATE INDEX idx_assignment_intent_worker_history
    ON execution_assignment_intents (
        worker_registry_id,
        created_at DESC,
        event_id
    );

COMMENT ON TABLE execution_assignment_intents IS
    'Durable assignment publication intent and dispatch history';

COMMENT ON COLUMN execution_assignment_intents.event_id IS
    'Canonical assignment event identity shared with the transactional outbox';

COMMENT ON COLUMN execution_assignment_intents.expected_execution_version IS
    'Queued execution version authorized for assignment';

COMMENT ON COLUMN execution_assignment_intents.expires_at IS
    'Deadline for establishing execution ownership from this assignment';

COMMENT ON COLUMN execution_assignment_intents.worker_instance_id IS
    'Worker process incarnation targeted when the assignment was created';
