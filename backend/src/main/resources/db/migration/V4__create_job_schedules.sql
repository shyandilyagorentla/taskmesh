CREATE TABLE job_schedules (

    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,

    job_id BIGINT NOT NULL,

    schedule_type VARCHAR(20) NOT NULL,

    status VARCHAR(20) NOT NULL DEFAULT 'ACTIVE',

    cron_expression VARCHAR(120),

    interval_seconds BIGINT,

    timezone VARCHAR(100) NOT NULL DEFAULT 'UTC',

    start_at TIMESTAMPTZ NOT NULL,

    end_at TIMESTAMPTZ,

    next_run_at TIMESTAMPTZ,

    last_run_at TIMESTAMPTZ,

    total_runs BIGINT NOT NULL DEFAULT 0,

    max_runs BIGINT,

    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,

    updated_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,

    version BIGINT NOT NULL DEFAULT 0,

    CONSTRAINT fk_job_schedules_job
        FOREIGN KEY (job_id)
        REFERENCES jobs (id)
        ON DELETE RESTRICT,

    CONSTRAINT uq_job_schedules_id_job
        UNIQUE (id, job_id),

    CONSTRAINT chk_job_schedules_type
        CHECK (
            schedule_type IN (
                'ONE_TIME',
                'FIXED_RATE',
                'FIXED_DELAY',
                'CRON'
            )
        ),

    CONSTRAINT chk_job_schedules_status
        CHECK (
            status IN (
                'ACTIVE',
                'PAUSED',
                'COMPLETED',
                'CANCELLED'
            )
        ),

    CONSTRAINT chk_job_schedules_configuration
        CHECK (
            (
                schedule_type = 'ONE_TIME'
                AND cron_expression IS NULL
                AND interval_seconds IS NULL
                AND max_runs = 1
                AND max_runs IS NOT NULL
            )
            OR
            (
                schedule_type IN (
                    'FIXED_RATE',
                    'FIXED_DELAY'
                )
                AND cron_expression IS NULL
                AND interval_seconds IS NOT NULL
                AND interval_seconds > 0
            )
            OR
            (
                schedule_type = 'CRON'
                AND cron_expression IS NOT NULL
                AND CHAR_LENGTH(
                    BTRIM(cron_expression)
                ) > 0
                AND interval_seconds IS NULL
            )
        ),

    CONSTRAINT chk_job_schedules_timezone
        CHECK (
            CHAR_LENGTH(BTRIM(timezone)) > 0
        ),

    CONSTRAINT chk_job_schedules_date_range
        CHECK (
            end_at IS NULL
            OR end_at >= start_at
        ),

    CONSTRAINT chk_job_schedules_next_run
        CHECK (
            next_run_at IS NULL
            OR (
                next_run_at >= start_at
                AND (
                    end_at IS NULL
                    OR next_run_at <= end_at
                )
            )
        ),

    CONSTRAINT chk_job_schedules_last_run
        CHECK (
            last_run_at IS NULL
            OR last_run_at >= start_at
        ),

    CONSTRAINT chk_job_schedules_total_runs
        CHECK (total_runs >= 0),

    CONSTRAINT chk_job_schedules_max_runs
        CHECK (
            max_runs IS NULL
            OR max_runs > 0
        ),

    CONSTRAINT chk_job_schedules_run_limit
        CHECK (
            max_runs IS NULL
            OR total_runs <= max_runs
        ),

    CONSTRAINT chk_job_schedules_terminal_next_run
        CHECK (
            status NOT IN ('COMPLETED', 'CANCELLED')
            OR next_run_at IS NULL
        ),

    CONSTRAINT chk_job_schedules_version
        CHECK (version >= 0),

    CONSTRAINT chk_job_schedules_timestamps
        CHECK (updated_at >= created_at)
);

CREATE INDEX idx_job_schedules_job_id
    ON job_schedules (job_id);

CREATE INDEX idx_job_schedules_status
    ON job_schedules (status);

CREATE INDEX idx_job_schedules_due
    ON job_schedules (next_run_at, id)
    WHERE status = 'ACTIVE'
      AND next_run_at IS NOT NULL;

COMMENT ON TABLE job_schedules IS
    'Scheduling configuration for reusable job definitions';

COMMENT ON COLUMN job_schedules.next_run_at IS
    'Next eligible scheduling timestamp';

COMMENT ON COLUMN job_schedules.timezone IS
    'IANA timezone identifier used for schedule calculations';

COMMENT ON COLUMN job_schedules.total_runs IS
    'Number of execution occurrences created by this schedule';

COMMENT ON COLUMN job_schedules.version IS
    'Optimistic locking version';

