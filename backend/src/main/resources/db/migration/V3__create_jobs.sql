CREATE TABLE jobs (

    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,

    created_by BIGINT NOT NULL,

    name VARCHAR(150) NOT NULL,

    description VARCHAR(2000),

    job_type VARCHAR(40) NOT NULL,

    status VARCHAR(20) NOT NULL DEFAULT 'DRAFT',

    priority VARCHAR(20) NOT NULL DEFAULT 'NORMAL',

    payload JSONB NOT NULL DEFAULT '{}'::JSONB,

    timeout_seconds INTEGER NOT NULL DEFAULT 300,

    max_retries INTEGER NOT NULL DEFAULT 3,

    retry_delay_seconds INTEGER NOT NULL DEFAULT 10,

    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,

    updated_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,

    version BIGINT NOT NULL DEFAULT 0,

    CONSTRAINT fk_jobs_created_by
        FOREIGN KEY (created_by)
        REFERENCES app_users (id)
        ON DELETE RESTRICT,

    CONSTRAINT chk_jobs_name_not_blank
        CHECK (CHAR_LENGTH(BTRIM(name)) > 0),

    CONSTRAINT chk_jobs_type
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

    CONSTRAINT chk_jobs_status
        CHECK (
            status IN (
                'DRAFT',
                'ACTIVE',
                'PAUSED',
                'ARCHIVED'
            )
        ),

    CONSTRAINT chk_jobs_priority
        CHECK (
            priority IN (
                'LOW',
                'NORMAL',
                'HIGH',
                'CRITICAL'
            )
        ),

    CONSTRAINT chk_jobs_payload_object
        CHECK (JSONB_TYPEOF(payload) = 'object'),

    CONSTRAINT chk_jobs_payload_size
        CHECK (OCTET_LENGTH(payload::TEXT) <= 65536),

    CONSTRAINT chk_jobs_timeout
        CHECK (timeout_seconds BETWEEN 1 AND 86400),

    CONSTRAINT chk_jobs_max_retries
        CHECK (max_retries BETWEEN 0 AND 10),

    CONSTRAINT chk_jobs_retry_delay
        CHECK (retry_delay_seconds BETWEEN 1 AND 3600),

    CONSTRAINT chk_jobs_version
        CHECK (version >= 0),

    CONSTRAINT chk_jobs_timestamps
        CHECK (updated_at >= created_at)
);

CREATE INDEX idx_jobs_created_by
    ON jobs (created_by);

CREATE INDEX idx_jobs_status_created_at
    ON jobs (status, created_at DESC, id DESC);

CREATE INDEX idx_jobs_type_status
    ON jobs (job_type, status);

CREATE INDEX idx_jobs_created_at
    ON jobs (created_at DESC, id DESC);

COMMENT ON TABLE jobs IS
    'Reusable computational job definitions';

COMMENT ON COLUMN jobs.payload IS
    'Validated job-specific configuration stored as JSON';

COMMENT ON COLUMN jobs.max_retries IS
    'Maximum additional attempts after the initial execution';

COMMENT ON COLUMN jobs.timeout_seconds IS
    'Maximum permitted duration of an individual execution attempt';

COMMENT ON COLUMN jobs.version IS
    'Optimistic locking version';

