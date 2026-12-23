CREATE TABLE workers (

    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,

    worker_id VARCHAR(100) NOT NULL,

    instance_id UUID NOT NULL DEFAULT gen_random_uuid(),

    worker_name VARCHAR(150) NOT NULL,

    hostname VARCHAR(255),

    status VARCHAR(20) NOT NULL DEFAULT 'REGISTERING',

    software_version VARCHAR(50) NOT NULL,

    max_concurrent_jobs INTEGER NOT NULL DEFAULT 4,

    active_jobs INTEGER NOT NULL DEFAULT 0,

    heartbeat_interval_seconds INTEGER NOT NULL DEFAULT 10,

    supported_job_types JSONB NOT NULL DEFAULT '[]'::JSONB,

    metadata JSONB NOT NULL DEFAULT '{}'::JSONB,

    registered_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,

    last_heartbeat_at TIMESTAMPTZ,

    disconnected_at TIMESTAMPTZ,

    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,

    updated_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,

    version BIGINT NOT NULL DEFAULT 0,

    CONSTRAINT uq_workers_worker_id
        UNIQUE (worker_id),

    CONSTRAINT uq_workers_instance_id
        UNIQUE (instance_id),

    CONSTRAINT chk_workers_id
        CHECK (CHAR_LENGTH(BTRIM(worker_id)) > 0),

    CONSTRAINT chk_workers_name
        CHECK (CHAR_LENGTH(BTRIM(worker_name)) > 0),

    CONSTRAINT chk_workers_software_version
        CHECK (CHAR_LENGTH(BTRIM(software_version)) > 0),

    CONSTRAINT chk_workers_status
        CHECK (
            status IN (
                'REGISTERING',
                'ONLINE',
                'BUSY',
                'DRAINING',
                'OFFLINE',
                'UNHEALTHY'
            )
        ),

    CONSTRAINT chk_workers_concurrency
        CHECK (
            max_concurrent_jobs BETWEEN 1 AND 64
        ),

    CONSTRAINT chk_workers_active_jobs
        CHECK (
            active_jobs >= 0
            AND active_jobs <= max_concurrent_jobs
        ),

    CONSTRAINT chk_workers_heartbeat_interval
        CHECK (
            heartbeat_interval_seconds BETWEEN 1 AND 300
        ),

    CONSTRAINT chk_workers_supported_types
        CHECK (
            JSONB_TYPEOF(supported_job_types) = 'array'
            AND supported_job_types <@ '[
                "SIMULATION",
                "DATA_PROCESSING",
                "REPORT_GENERATION",
                "CHECKSUM",
                "BATCH_PROCESSING",
                "HEALTH_CHECK"
            ]'::JSONB
        ),

    CONSTRAINT chk_workers_metadata
        CHECK (
            JSONB_TYPEOF(metadata) = 'object'
            AND OCTET_LENGTH(metadata::TEXT) <= 16384
        ),

    CONSTRAINT chk_workers_heartbeat_timestamp
        CHECK (
            last_heartbeat_at IS NULL
            OR last_heartbeat_at >= registered_at
        ),

    CONSTRAINT chk_workers_disconnect_timestamp
        CHECK (
            disconnected_at IS NULL
            OR disconnected_at >= registered_at
        ),

    CONSTRAINT chk_workers_version
        CHECK (version >= 0),

    CONSTRAINT chk_workers_timestamps
        CHECK (updated_at >= created_at)
);

CREATE INDEX idx_workers_status
    ON workers (status);

CREATE INDEX idx_workers_last_heartbeat
    ON workers (last_heartbeat_at);

CREATE INDEX idx_workers_available
    ON workers (active_jobs, id)
    WHERE status IN ('ONLINE', 'BUSY')
      AND active_jobs < max_concurrent_jobs;

COMMENT ON TABLE workers IS
    'Registry of distributed execution workers';

COMMENT ON COLUMN workers.worker_id IS
    'Stable logical worker identifier';

COMMENT ON COLUMN workers.instance_id IS
    'Unique identifier for the current worker process incarnation';

COMMENT ON COLUMN workers.active_jobs IS
    'Worker execution counter maintained transactionally';

COMMENT ON COLUMN workers.version IS
    'Optimistic locking version';

