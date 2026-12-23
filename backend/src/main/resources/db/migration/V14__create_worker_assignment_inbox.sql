CREATE TABLE worker_assignment_inbox (

    event_id UUID PRIMARY KEY,

    event_version INTEGER NOT NULL DEFAULT 1,

    execution_id UUID NOT NULL,

    job_id BIGINT NOT NULL,

    worker_id VARCHAR(100) NOT NULL,

    worker_instance_id UUID NOT NULL,

    job_type VARCHAR(40) NOT NULL,

    expected_execution_version BIGINT NOT NULL,

    correlation_id UUID NOT NULL,

    causation_id UUID,

    occurred_at TIMESTAMPTZ NOT NULL,

    kafka_partition INTEGER NOT NULL,

    kafka_offset BIGINT NOT NULL,

    status VARCHAR(20) NOT NULL DEFAULT 'PENDING',

    obsolete_reason VARCHAR(100),

    received_at TIMESTAMPTZ NOT NULL
        DEFAULT CURRENT_TIMESTAMP,

    updated_at TIMESTAMPTZ NOT NULL
        DEFAULT CURRENT_TIMESTAMP,

    version BIGINT NOT NULL DEFAULT 0,

    CONSTRAINT fk_assignment_inbox_worker
        FOREIGN KEY (worker_id)
        REFERENCES workers(worker_id)
        ON DELETE RESTRICT,

    CONSTRAINT uq_assignment_inbox_worker_offset
        UNIQUE (
            worker_id,
            kafka_partition,
            kafka_offset
        ),

    CONSTRAINT chk_assignment_inbox_event_version
        CHECK (event_version = 1),

    CONSTRAINT chk_assignment_inbox_execution_id
        CHECK (
            execution_id <>
            '00000000-0000-0000-0000-000000000000'::UUID
        ),

    CONSTRAINT chk_assignment_inbox_instance_id
        CHECK (
            worker_instance_id <>
            '00000000-0000-0000-0000-000000000000'::UUID
        ),

    CONSTRAINT chk_assignment_inbox_job_id
        CHECK (job_id > 0),

    CONSTRAINT chk_assignment_inbox_worker_id
        CHECK (
            worker_id ~
            '^[A-Za-z0-9][A-Za-z0-9._-]{0,99}$'
        ),

    CONSTRAINT chk_assignment_inbox_job_type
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

    CONSTRAINT chk_assignment_inbox_execution_version
        CHECK (expected_execution_version >= 0),

    CONSTRAINT chk_assignment_inbox_causation
        CHECK (
            causation_id IS NULL
            OR causation_id <> event_id
        ),

    CONSTRAINT chk_assignment_inbox_partition
        CHECK (kafka_partition >= 0),

    CONSTRAINT chk_assignment_inbox_offset
        CHECK (kafka_offset >= 0),

    CONSTRAINT chk_assignment_inbox_status
        CHECK (
            status IN (
                'PENDING',
                'OBSOLETE'
            )
        ),

    CONSTRAINT chk_assignment_inbox_disposition
        CHECK (
            (
                status = 'PENDING'
                AND obsolete_reason IS NULL
            )
            OR
            (
                status = 'OBSOLETE'
                AND obsolete_reason IS NOT NULL
                AND length(btrim(obsolete_reason)) > 0
            )
        ),

    CONSTRAINT chk_assignment_inbox_timestamps
        CHECK (updated_at >= received_at),

    CONSTRAINT chk_assignment_inbox_version
        CHECK (version >= 0)
);

CREATE INDEX idx_assignment_inbox_pending_worker
    ON worker_assignment_inbox (
        worker_id,
        worker_instance_id,
        received_at,
        event_id
    )
    WHERE status = 'PENDING';

CREATE INDEX idx_assignment_inbox_execution
    ON worker_assignment_inbox (
        execution_id,
        expected_execution_version
    );

CREATE INDEX idx_assignment_inbox_received
    ON worker_assignment_inbox (
        received_at,
        event_id
    );

COMMENT ON TABLE worker_assignment_inbox IS
    'Durable receipt of versioned Kafka execution assignment requests';

COMMENT ON COLUMN worker_assignment_inbox.event_id IS
    'Canonical event identity used for durable duplicate detection';

COMMENT ON COLUMN worker_assignment_inbox.worker_instance_id IS
    'Target worker process incarnation at assignment creation';

COMMENT ON COLUMN worker_assignment_inbox.expected_execution_version IS
    'Execution version expected when obtaining authoritative ownership';

COMMENT ON COLUMN worker_assignment_inbox.status IS
    'Receipt disposition; PENDING does not grant execution ownership';

COMMENT ON COLUMN worker_assignment_inbox.execution_id IS
    'Public execution UUID retained even for obsolete assignment references';
