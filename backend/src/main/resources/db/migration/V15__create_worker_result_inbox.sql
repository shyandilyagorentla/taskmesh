CREATE TABLE worker_result_inbox (

    report_id UUID PRIMARY KEY,

    report_version INTEGER NOT NULL DEFAULT 1,

    assignment_event_id UUID NOT NULL,

    attempt_id BIGINT NOT NULL,

    execution_row_id BIGINT NOT NULL,

    worker_registry_id BIGINT NOT NULL,

    worker_instance_id UUID NOT NULL,

    fencing_token BIGINT NOT NULL,

    execution_version BIGINT NOT NULL,

    started_at TIMESTAMPTZ NOT NULL,

    finished_at TIMESTAMPTZ NOT NULL,

    reported_status VARCHAR(20) NOT NULL,

    result_payload JSONB,

    error_code VARCHAR(100),

    error_message VARCHAR(4000),

    status VARCHAR(20) NOT NULL DEFAULT 'PENDING',

    rejection_reason VARCHAR(100),

    received_at TIMESTAMPTZ NOT NULL
        DEFAULT CURRENT_TIMESTAMP,

    processed_at TIMESTAMPTZ,

    updated_at TIMESTAMPTZ NOT NULL
        DEFAULT CURRENT_TIMESTAMP,

    version BIGINT NOT NULL DEFAULT 0,

    CONSTRAINT uq_result_inbox_attempt
        UNIQUE (attempt_id),

    CONSTRAINT fk_result_inbox_assignment
        FOREIGN KEY (assignment_event_id)
        REFERENCES worker_assignment_inbox(event_id)
        ON DELETE RESTRICT,

    CONSTRAINT fk_result_inbox_attempt_ownership
        FOREIGN KEY (
            attempt_id,
            execution_row_id,
            worker_registry_id,
            worker_instance_id,
            fencing_token
        )
        REFERENCES execution_attempts (
            id,
            execution_id,
            worker_id,
            worker_instance_id,
            fencing_token
        )
        ON DELETE RESTRICT,

    CONSTRAINT chk_result_inbox_report_id
        CHECK (
            report_id <>
            '00000000-0000-0000-0000-000000000000'::UUID
        ),

    CONSTRAINT chk_result_inbox_instance_id
        CHECK (
            worker_instance_id <>
            '00000000-0000-0000-0000-000000000000'::UUID
        ),

    CONSTRAINT chk_result_inbox_report_version
        CHECK (report_version = 1),

    CONSTRAINT chk_result_inbox_identifiers
        CHECK (
            attempt_id > 0
            AND execution_row_id > 0
            AND worker_registry_id > 0
        ),

    CONSTRAINT chk_result_inbox_fencing
        CHECK (fencing_token > 0),

    CONSTRAINT chk_result_inbox_execution_version
        CHECK (execution_version >= 0),

    CONSTRAINT chk_result_inbox_execution_timestamps
        CHECK (finished_at >= started_at),

    CONSTRAINT chk_result_inbox_reported_status
        CHECK (
            reported_status IN (
                'SUCCEEDED',
                'FAILED',
                'TIMED_OUT',
                'CANCELLED'
            )
        ),

    CONSTRAINT chk_result_inbox_payload
        CHECK (
            result_payload IS NULL
            OR (
                jsonb_typeof(result_payload) = 'object'
                AND octet_length(
                    result_payload::TEXT
                ) <= 1048576
            )
        ),

    CONSTRAINT chk_result_inbox_outcome
        CHECK (
            (
                reported_status = 'SUCCEEDED'
                AND result_payload IS NOT NULL
                AND error_code IS NULL
                AND error_message IS NULL
            )
            OR
            (
                reported_status <> 'SUCCEEDED'
                AND result_payload IS NULL
                AND error_code IS NOT NULL
                AND error_message IS NOT NULL
                AND length(btrim(error_message)) > 0
                AND (
                    (
                        reported_status = 'FAILED'
                        AND error_code IN (
                            'INVALID_PAYLOAD',
                            'HANDLER_NOT_FOUND',
                            'PERMANENT_FAILURE',
                            'TRANSIENT_FAILURE'
                        )
                    )
                    OR
                    (
                        reported_status = 'TIMED_OUT'
                        AND error_code = 'TIMED_OUT'
                    )
                    OR
                    (
                        reported_status = 'CANCELLED'
                        AND error_code = 'CANCELLED'
                    )
                )
            )
        ),

    CONSTRAINT chk_result_inbox_status
        CHECK (
            status IN (
                'PENDING',
                'APPLIED',
                'REJECTED'
            )
        ),

    CONSTRAINT chk_result_inbox_disposition
        CHECK (
            (
                status = 'PENDING'
                AND processed_at IS NULL
                AND rejection_reason IS NULL
            )
            OR
            (
                status = 'APPLIED'
                AND processed_at IS NOT NULL
                AND rejection_reason IS NULL
            )
            OR
            (
                status = 'REJECTED'
                AND processed_at IS NOT NULL
                AND rejection_reason IS NOT NULL
                AND length(btrim(rejection_reason)) > 0
            )
        ),

    CONSTRAINT chk_result_inbox_timestamps
        CHECK (
            updated_at >= received_at
            AND (
                processed_at IS NULL
                OR (
                    processed_at >= received_at
                    AND updated_at >= processed_at
                )
            )
        ),

    CONSTRAINT chk_result_inbox_version
        CHECK (version >= 0)
);

CREATE INDEX idx_result_inbox_pending
    ON worker_result_inbox (
        received_at,
        report_id
    )
    WHERE status = 'PENDING';

CREATE INDEX idx_result_inbox_worker
    ON worker_result_inbox (
        worker_registry_id,
        worker_instance_id,
        received_at DESC
    );

CREATE INDEX idx_result_inbox_execution
    ON worker_result_inbox (
        execution_row_id,
        received_at DESC
    );

CREATE INDEX idx_result_inbox_assignment
    ON worker_result_inbox (
        assignment_event_id
    );

COMMENT ON TABLE worker_result_inbox IS
    'Durable receipt and processing disposition of worker execution reports';

COMMENT ON COLUMN worker_result_inbox.report_id IS
    'Stable result report identity reused across submission retries';

COMMENT ON COLUMN worker_result_inbox.attempt_id IS
    'Internal execution attempt primary key';

COMMENT ON COLUMN worker_result_inbox.fencing_token IS
    'Historical fencing token associated with the reported attempt';

COMMENT ON COLUMN worker_result_inbox.reported_status IS
    'Handler outcome reported by the worker, not authoritative execution state';

COMMENT ON COLUMN worker_result_inbox.status IS
    'Receipt processing disposition; PENDING does not indicate execution completion';
