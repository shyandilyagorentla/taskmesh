CREATE TABLE execution_leases (

    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,

    lease_id UUID NOT NULL DEFAULT gen_random_uuid(),

    execution_id BIGINT NOT NULL,

    attempt_id BIGINT NOT NULL,

    worker_id BIGINT NOT NULL,

    worker_instance_id UUID NOT NULL,

    fencing_token BIGINT NOT NULL,

    status VARCHAR(20) NOT NULL DEFAULT 'ACTIVE',

    acquired_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,

    renewed_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,

    expires_at TIMESTAMPTZ NOT NULL,

    released_at TIMESTAMPTZ,

    release_reason VARCHAR(500),

    renewal_count BIGINT NOT NULL DEFAULT 0,

    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,

    updated_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,

    version BIGINT NOT NULL DEFAULT 0,

    CONSTRAINT uq_execution_leases_lease_id
        UNIQUE (lease_id),

    CONSTRAINT uq_execution_leases_execution
        UNIQUE (execution_id),

    CONSTRAINT uq_execution_leases_attempt
        UNIQUE (attempt_id),

    CONSTRAINT fk_execution_leases_ownership
        FOREIGN KEY (
            attempt_id,
            execution_id,
            worker_id,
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

    CONSTRAINT chk_execution_leases_status
        CHECK (
            status IN (
                'ACTIVE',
                'RELEASED',
                'EXPIRED',
                'REVOKED'
            )
        ),

    CONSTRAINT chk_execution_leases_fencing
        CHECK (fencing_token > 0),

    CONSTRAINT chk_execution_leases_renewed_at
        CHECK (renewed_at >= acquired_at),

    CONSTRAINT chk_execution_leases_expiry
        CHECK (expires_at > renewed_at),

    CONSTRAINT chk_execution_leases_release
        CHECK (
            (
                status = 'ACTIVE'
                AND released_at IS NULL
            )
            OR
            (
                status <> 'ACTIVE'
                AND released_at IS NOT NULL
            )
        ),

    CONSTRAINT chk_execution_leases_release_timestamp
        CHECK (
            released_at IS NULL
            OR released_at >= renewed_at
        ),

    CONSTRAINT chk_execution_leases_renewal_count
        CHECK (renewal_count >= 0),

    CONSTRAINT chk_execution_leases_version
        CHECK (version >= 0),

    CONSTRAINT chk_execution_leases_timestamps
        CHECK (updated_at >= created_at)
);

CREATE INDEX idx_execution_leases_worker
    ON execution_leases (worker_id);

CREATE INDEX idx_execution_leases_expiry
    ON execution_leases (expires_at, id)
    WHERE status = 'ACTIVE';

CREATE INDEX idx_execution_leases_worker_active
    ON execution_leases (
        worker_id,
        worker_instance_id
    )
    WHERE status = 'ACTIVE';

COMMENT ON TABLE execution_leases IS
    'Current execution ownership and lease expiration information';

COMMENT ON COLUMN execution_leases.fencing_token IS
    'Ownership token used to reject stale worker updates';

COMMENT ON COLUMN execution_leases.expires_at IS
    'Deadline after which execution ownership must be recovered';

COMMENT ON COLUMN execution_leases.renewal_count IS
    'Number of successful lease renewals';

