CREATE TABLE job_dependencies (

    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,

    job_id BIGINT NOT NULL,

    depends_on_job_id BIGINT NOT NULL,

    dependency_type VARCHAR(30) NOT NULL
        DEFAULT 'ON_SUCCESS',

    enabled BOOLEAN NOT NULL DEFAULT TRUE,

    created_by BIGINT NOT NULL,

    created_at TIMESTAMPTZ NOT NULL
        DEFAULT CURRENT_TIMESTAMP,

    updated_at TIMESTAMPTZ NOT NULL
        DEFAULT CURRENT_TIMESTAMP,

    version BIGINT NOT NULL DEFAULT 0,

    CONSTRAINT uq_job_dependencies_relationship
        UNIQUE (job_id, depends_on_job_id),

    CONSTRAINT fk_job_dependencies_job
        FOREIGN KEY (job_id)
        REFERENCES jobs (id)
        ON DELETE RESTRICT,

    CONSTRAINT fk_job_dependencies_parent
        FOREIGN KEY (depends_on_job_id)
        REFERENCES jobs (id)
        ON DELETE RESTRICT,

    CONSTRAINT fk_job_dependencies_created_by
        FOREIGN KEY (created_by)
        REFERENCES app_users (id)
        ON DELETE RESTRICT,

    CONSTRAINT chk_job_dependencies_self_reference
        CHECK (job_id <> depends_on_job_id),

    CONSTRAINT chk_job_dependencies_type
        CHECK (
            dependency_type IN (
                'ON_SUCCESS',
                'ON_COMPLETION'
            )
        ),

    CONSTRAINT chk_job_dependencies_version
        CHECK (version >= 0),

    CONSTRAINT chk_job_dependencies_timestamps
        CHECK (updated_at >= created_at)
);

CREATE INDEX idx_job_dependencies_parent
    ON job_dependencies (depends_on_job_id);

CREATE INDEX idx_job_dependencies_enabled_job
    ON job_dependencies (job_id)
    WHERE enabled = TRUE;

CREATE INDEX idx_job_dependencies_enabled_parent
    ON job_dependencies (depends_on_job_id)
    WHERE enabled = TRUE;

CREATE INDEX idx_job_dependencies_created_by
    ON job_dependencies (created_by);

COMMENT ON TABLE job_dependencies IS
    'Directed dependency relationships between job definitions';

COMMENT ON COLUMN job_dependencies.job_id IS
    'Dependent job that waits for its prerequisite';

COMMENT ON COLUMN job_dependencies.depends_on_job_id IS
    'Prerequisite job definition';

COMMENT ON COLUMN job_dependencies.dependency_type IS
    'Required prerequisite execution outcome';

