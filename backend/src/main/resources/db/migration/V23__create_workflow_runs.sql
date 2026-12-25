CREATE TABLE workflow_runs (

    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,

    workflow_id UUID NOT NULL DEFAULT gen_random_uuid(),

    request_id UUID NOT NULL,

    requested_by BIGINT NOT NULL,

    target_job_id BIGINT NOT NULL,

    status VARCHAR(30) NOT NULL DEFAULT 'RUNNING',

    cancellation_requested_at TIMESTAMPTZ,

    completed_at TIMESTAMPTZ,

    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,

    updated_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,

    version BIGINT NOT NULL DEFAULT 0,

    CONSTRAINT uq_workflow_runs_public_id
        UNIQUE (workflow_id),

    CONSTRAINT uq_workflow_runs_request
        UNIQUE (requested_by, request_id),

    CONSTRAINT fk_workflow_runs_requested_by
        FOREIGN KEY (requested_by)
        REFERENCES app_users (id)
        ON DELETE RESTRICT,

    CONSTRAINT fk_workflow_runs_target_job
        FOREIGN KEY (target_job_id)
        REFERENCES jobs (id)
        ON DELETE RESTRICT,

    CONSTRAINT chk_workflow_runs_status
        CHECK (
            status IN (
                'RUNNING',
                'SUCCEEDED',
                'FAILED',
                'CANCEL_REQUESTED',
                'CANCELLED'
            )
        ),

    CONSTRAINT chk_workflow_runs_completion
        CHECK (
            (
                status IN (
                    'SUCCEEDED',
                    'FAILED',
                    'CANCELLED'
                )
                AND completed_at IS NOT NULL
            )
            OR
            (
                status IN (
                    'RUNNING',
                    'CANCEL_REQUESTED'
                )
                AND completed_at IS NULL
            )
        ),

    CONSTRAINT chk_workflow_runs_cancellation
        CHECK (
            status NOT IN (
                'CANCEL_REQUESTED',
                'CANCELLED'
            )
            OR cancellation_requested_at IS NOT NULL
        ),

    CONSTRAINT chk_workflow_runs_timestamps
        CHECK (
            updated_at >= created_at
            AND (
                completed_at IS NULL
                OR completed_at >= created_at
            )
            AND (
                cancellation_requested_at IS NULL
                OR cancellation_requested_at >= created_at
            )
        ),

    CONSTRAINT chk_workflow_runs_version
        CHECK (version >= 0)
);


CREATE TABLE workflow_run_nodes (

    run_id BIGINT NOT NULL,

    job_id BIGINT NOT NULL,

    topological_index INTEGER NOT NULL,

    job_name VARCHAR(150) NOT NULL,

    job_version BIGINT NOT NULL,

    job_type VARCHAR(40) NOT NULL,

    priority VARCHAR(20) NOT NULL,

    payload JSONB NOT NULL,

    timeout_seconds INTEGER NOT NULL,

    max_retries INTEGER NOT NULL,

    retry_delay_seconds INTEGER NOT NULL,

    retry_strategy VARCHAR(20) NOT NULL,

    retry_max_delay_seconds INTEGER NOT NULL,

    retry_jitter_percent INTEGER NOT NULL,

    status VARCHAR(30) NOT NULL DEFAULT 'WAITING',

    execution_row_id BIGINT,

    released_at TIMESTAMPTZ,

    completed_at TIMESTAMPTZ,

    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,

    updated_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,

    version BIGINT NOT NULL DEFAULT 0,

    CONSTRAINT pk_workflow_run_nodes
        PRIMARY KEY (run_id, job_id),

    CONSTRAINT uq_workflow_nodes_topological_index
        UNIQUE (run_id, topological_index),

    CONSTRAINT uq_workflow_nodes_position
        UNIQUE (
            run_id,
            job_id,
            topological_index
        ),

    CONSTRAINT uq_workflow_nodes_execution
        UNIQUE (execution_row_id),

    CONSTRAINT fk_workflow_nodes_run
        FOREIGN KEY (run_id)
        REFERENCES workflow_runs (id)
        ON DELETE RESTRICT,

    CONSTRAINT fk_workflow_nodes_job
        FOREIGN KEY (job_id)
        REFERENCES jobs (id)
        ON DELETE RESTRICT,

    CONSTRAINT fk_workflow_nodes_execution
        FOREIGN KEY (
            execution_row_id,
            job_id
        )
        REFERENCES job_executions (
            id,
            job_id
        )
        ON DELETE RESTRICT,

    CONSTRAINT chk_workflow_nodes_topology
        CHECK (topological_index >= 0),

    CONSTRAINT chk_workflow_nodes_job_version
        CHECK (job_version >= 0),

    CONSTRAINT chk_workflow_nodes_name
        CHECK (char_length(btrim(job_name)) > 0),

    CONSTRAINT chk_workflow_nodes_job_type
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

    CONSTRAINT chk_workflow_nodes_priority
        CHECK (
            priority IN (
                'LOW',
                'NORMAL',
                'HIGH',
                'CRITICAL'
            )
        ),

    CONSTRAINT chk_workflow_nodes_payload
        CHECK (
            jsonb_typeof(payload) = 'object'
            AND octet_length(payload::text) <= 65536
        ),

    CONSTRAINT chk_workflow_nodes_timeout
        CHECK (
            timeout_seconds BETWEEN 1 AND 86400
        ),

    CONSTRAINT chk_workflow_nodes_max_retries
        CHECK (
            max_retries BETWEEN 0 AND 10
        ),

    CONSTRAINT chk_workflow_nodes_retry_delay
        CHECK (
            retry_delay_seconds BETWEEN 1 AND 3600
        ),

    CONSTRAINT chk_workflow_nodes_retry_strategy
        CHECK (
            retry_strategy IN (
                'FIXED',
                'EXPONENTIAL'
            )
        ),

    CONSTRAINT chk_workflow_nodes_retry_max_delay
        CHECK (
            retry_max_delay_seconds BETWEEN 1 AND 3600
            AND retry_max_delay_seconds >= retry_delay_seconds
        ),

    CONSTRAINT chk_workflow_nodes_retry_jitter
        CHECK (
            retry_jitter_percent BETWEEN 0 AND 50
            AND (
                retry_strategy <> 'FIXED'
                OR retry_jitter_percent = 0
            )
        ),

    CONSTRAINT chk_workflow_nodes_status
        CHECK (
            status IN (
                'WAITING',
                'RELEASED',
                'SUCCEEDED',
                'FAILED',
                'SKIPPED',
                'CANCELLED'
            )
        ),

    CONSTRAINT chk_workflow_nodes_release
        CHECK (
            (
                execution_row_id IS NULL
                AND released_at IS NULL
            )
            OR
            (
                execution_row_id IS NOT NULL
                AND released_at IS NOT NULL
            )
        ),

    CONSTRAINT chk_workflow_nodes_execution_state
        CHECK (
            (
                status IN (
                    'WAITING',
                    'SKIPPED'
                )
                AND execution_row_id IS NULL
            )
            OR
            (
                status IN (
                    'RELEASED',
                    'SUCCEEDED',
                    'FAILED'
                )
                AND execution_row_id IS NOT NULL
            )
            OR status = 'CANCELLED'
        ),

    CONSTRAINT chk_workflow_nodes_completion
        CHECK (
            (
                status IN (
                    'SUCCEEDED',
                    'FAILED',
                    'SKIPPED',
                    'CANCELLED'
                )
                AND completed_at IS NOT NULL
            )
            OR
            (
                status IN (
                    'WAITING',
                    'RELEASED'
                )
                AND completed_at IS NULL
            )
        ),

    CONSTRAINT chk_workflow_nodes_timestamps
        CHECK (
            updated_at >= created_at
            AND (
                released_at IS NULL
                OR released_at >= created_at
            )
            AND (
                completed_at IS NULL
                OR completed_at >= created_at
            )
            AND (
                completed_at IS NULL
                OR released_at IS NULL
                OR completed_at >= released_at
            )
        ),

    CONSTRAINT chk_workflow_nodes_version
        CHECK (version >= 0)
);


CREATE TABLE workflow_run_edges (

    run_id BIGINT NOT NULL,

    job_id BIGINT NOT NULL,

    depends_on_job_id BIGINT NOT NULL,

    dependent_index INTEGER NOT NULL,

    prerequisite_index INTEGER NOT NULL,

    dependency_type VARCHAR(30) NOT NULL,

    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,

    CONSTRAINT pk_workflow_run_edges
        PRIMARY KEY (
            run_id,
            job_id,
            depends_on_job_id
        ),

    CONSTRAINT fk_workflow_edges_dependent
        FOREIGN KEY (
            run_id,
            job_id,
            dependent_index
        )
        REFERENCES workflow_run_nodes (
            run_id,
            job_id,
            topological_index
        )
        ON DELETE RESTRICT,

    CONSTRAINT fk_workflow_edges_prerequisite
        FOREIGN KEY (
            run_id,
            depends_on_job_id,
            prerequisite_index
        )
        REFERENCES workflow_run_nodes (
            run_id,
            job_id,
            topological_index
        )
        ON DELETE RESTRICT,

    CONSTRAINT chk_workflow_edges_self_reference
        CHECK (
            job_id <> depends_on_job_id
        ),

    CONSTRAINT chk_workflow_edges_topology
        CHECK (
            prerequisite_index < dependent_index
        ),

    CONSTRAINT chk_workflow_edges_type
        CHECK (
            dependency_type IN (
                'ON_SUCCESS',
                'ON_COMPLETION'
            )
        )
);


CREATE INDEX idx_workflow_runs_requested_by
    ON workflow_runs (
        requested_by,
        created_at DESC,
        id DESC
    );


CREATE INDEX idx_workflow_runs_active
    ON workflow_runs (id)
    WHERE status IN (
        'RUNNING',
        'CANCEL_REQUESTED'
    );


CREATE INDEX idx_workflow_runs_target
    ON workflow_runs (
        target_job_id,
        id DESC
    );


CREATE INDEX idx_workflow_nodes_job
    ON workflow_run_nodes (job_id);


CREATE INDEX idx_workflow_nodes_waiting
    ON workflow_run_nodes (
        run_id,
        topological_index
    )
    WHERE status = 'WAITING';


CREATE INDEX idx_workflow_nodes_released
    ON workflow_run_nodes (
        run_id,
        execution_row_id
    )
    WHERE status = 'RELEASED';


CREATE INDEX idx_workflow_edges_prerequisite
    ON workflow_run_edges (
        run_id,
        depends_on_job_id,
        job_id
    );


COMMENT ON TABLE workflow_runs IS
    'Durable independently identifiable executions of dependency graphs';


COMMENT ON TABLE workflow_run_nodes IS
    'Per-run job configuration snapshots and execution bindings';


COMMENT ON TABLE workflow_run_edges IS
    'Per-run prerequisite graph with database-enforced topological ordering';


COMMENT ON COLUMN workflow_run_nodes.execution_row_id IS
    'Unique execution binding assigned only after dependency release';


COMMENT ON COLUMN workflow_run_nodes.topological_index IS
    'Deterministic prerequisite-first position within a workflow run';


COMMENT ON COLUMN workflow_run_nodes.status IS
    'Workflow-level node state; retryable attempt failures do not finalize nodes';
