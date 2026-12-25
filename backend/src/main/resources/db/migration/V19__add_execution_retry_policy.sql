-- Introduce backward-compatible execution retry policies.
-- Existing records retain fixed-delay retry semantics.


ALTER TABLE jobs

    ADD COLUMN retry_strategy VARCHAR(20)
        NOT NULL DEFAULT 'FIXED',

    ADD COLUMN retry_max_delay_seconds INTEGER
        NOT NULL DEFAULT 3600,

    ADD COLUMN retry_jitter_percent INTEGER
        NOT NULL DEFAULT 0;

ALTER TABLE jobs

    ADD CONSTRAINT chk_jobs_retry_strategy
        CHECK (
            retry_strategy IN ('FIXED', 'EXPONENTIAL')
        ),

    ADD CONSTRAINT chk_jobs_retry_max_delay
        CHECK (
            retry_max_delay_seconds BETWEEN 1 AND 3600
            AND retry_max_delay_seconds >= retry_delay_seconds
        ),

    ADD CONSTRAINT chk_jobs_retry_jitter
        CHECK (
            retry_jitter_percent BETWEEN 0 AND 50
        ),

    ADD CONSTRAINT chk_jobs_retry_strategy_jitter
        CHECK (
            retry_strategy <> 'FIXED'
            OR retry_jitter_percent = 0
        );

COMMENT ON COLUMN jobs.retry_strategy IS
    'Delay calculation strategy for automatic execution retries';

COMMENT ON COLUMN jobs.retry_max_delay_seconds IS
    'Maximum permitted retry delay including jitter';

COMMENT ON COLUMN jobs.retry_jitter_percent IS
    'Maximum additive jitter percentage for exponential retries';


ALTER TABLE job_executions

    ADD COLUMN retry_strategy VARCHAR(20)
        NOT NULL DEFAULT 'FIXED',

    ADD COLUMN retry_max_delay_seconds INTEGER
        NOT NULL DEFAULT 3600,

    ADD COLUMN retry_jitter_percent INTEGER
        NOT NULL DEFAULT 0;

ALTER TABLE job_executions

    ADD CONSTRAINT chk_job_executions_retry_strategy
        CHECK (
            retry_strategy IN ('FIXED', 'EXPONENTIAL')
        ),

    ADD CONSTRAINT chk_job_executions_retry_max_delay
        CHECK (
            retry_max_delay_seconds BETWEEN 1 AND 3600
            AND retry_max_delay_seconds >= retry_delay_seconds
        ),

    ADD CONSTRAINT chk_job_executions_retry_jitter
        CHECK (
            retry_jitter_percent BETWEEN 0 AND 50
        ),

    ADD CONSTRAINT chk_job_executions_retry_strategy_jitter
        CHECK (
            retry_strategy <> 'FIXED'
            OR retry_jitter_percent = 0
        );

COMMENT ON COLUMN job_executions.retry_strategy IS
    'Delay calculation strategy for automatic execution retries';

COMMENT ON COLUMN job_executions.retry_max_delay_seconds IS
    'Maximum permitted retry delay including jitter';

COMMENT ON COLUMN job_executions.retry_jitter_percent IS
    'Maximum additive jitter percentage for exponential retries';
