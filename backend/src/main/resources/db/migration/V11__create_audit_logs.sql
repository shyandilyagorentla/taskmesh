CREATE TABLE audit_logs (

    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,

    audit_id UUID NOT NULL DEFAULT gen_random_uuid(),

    actor_type VARCHAR(20) NOT NULL,

    actor_user_id BIGINT,

    actor_identifier VARCHAR(150) NOT NULL,

    action VARCHAR(100) NOT NULL,

    resource_type VARCHAR(100) NOT NULL,

    resource_id VARCHAR(150),

    outcome VARCHAR(20) NOT NULL DEFAULT 'SUCCESS',

    description VARCHAR(2000),

    previous_state JSONB,

    new_state JSONB,

    metadata JSONB NOT NULL DEFAULT '{}'::JSONB,

    correlation_id UUID,

    ip_address INET,

    user_agent VARCHAR(1000),

    occurred_at TIMESTAMPTZ NOT NULL
        DEFAULT CURRENT_TIMESTAMP,

    created_at TIMESTAMPTZ NOT NULL
        DEFAULT CURRENT_TIMESTAMP,

    CONSTRAINT uq_audit_logs_audit_id
        UNIQUE (audit_id),

    CONSTRAINT fk_audit_logs_actor
        FOREIGN KEY (actor_user_id)
        REFERENCES app_users (id)
        ON DELETE RESTRICT,

    CONSTRAINT chk_audit_logs_actor_type
        CHECK (
            actor_type IN (
                'USER',
                'SYSTEM',
                'WORKER',
                'ANONYMOUS'
            )
        ),

    CONSTRAINT chk_audit_logs_actor_source
        CHECK (
            (
                actor_type = 'USER'
                AND actor_user_id IS NOT NULL
            )
            OR
            (
                actor_type <> 'USER'
                AND actor_user_id IS NULL
            )
        ),

    CONSTRAINT chk_audit_logs_actor_identifier
        CHECK (
            CHAR_LENGTH(BTRIM(actor_identifier)) > 0
        ),

    CONSTRAINT chk_audit_logs_action
        CHECK (CHAR_LENGTH(BTRIM(action)) > 0),

    CONSTRAINT chk_audit_logs_resource_type
        CHECK (CHAR_LENGTH(BTRIM(resource_type)) > 0),

    CONSTRAINT chk_audit_logs_outcome
        CHECK (
            outcome IN (
                'SUCCESS',
                'FAILURE',
                'DENIED'
            )
        ),

    CONSTRAINT chk_audit_logs_previous_state
        CHECK (
            previous_state IS NULL
            OR (
                JSONB_TYPEOF(previous_state) = 'object'
                AND OCTET_LENGTH(previous_state::TEXT)
                    <= 65536
            )
        ),

    CONSTRAINT chk_audit_logs_new_state
        CHECK (
            new_state IS NULL
            OR (
                JSONB_TYPEOF(new_state) = 'object'
                AND OCTET_LENGTH(new_state::TEXT)
                    <= 65536
            )
        ),

    CONSTRAINT chk_audit_logs_metadata
        CHECK (
            JSONB_TYPEOF(metadata) = 'object'
            AND OCTET_LENGTH(metadata::TEXT) <= 16384
        )
);

CREATE INDEX idx_audit_logs_actor_time
    ON audit_logs (
        actor_user_id,
        occurred_at DESC,
        id DESC
    )
    WHERE actor_user_id IS NOT NULL;

CREATE INDEX idx_audit_logs_resource
    ON audit_logs (
        resource_type,
        resource_id,
        occurred_at DESC
    );

CREATE INDEX idx_audit_logs_action_time
    ON audit_logs (
        action,
        occurred_at DESC
    );

CREATE INDEX idx_audit_logs_outcome_time
    ON audit_logs (
        outcome,
        occurred_at DESC
    );

CREATE INDEX idx_audit_logs_occurred_at
    ON audit_logs (
        occurred_at DESC,
        id DESC
    );

CREATE INDEX idx_audit_logs_correlation
    ON audit_logs (correlation_id)
    WHERE correlation_id IS NOT NULL;

COMMENT ON TABLE audit_logs IS
    'Historical administrative, security and operational events';

COMMENT ON COLUMN audit_logs.previous_state IS
    'Sanitized resource state before an audited operation';

COMMENT ON COLUMN audit_logs.new_state IS
    'Sanitized resource state after an audited operation';

COMMENT ON COLUMN audit_logs.actor_identifier IS
    'Historical identifier of the user, system or worker';

