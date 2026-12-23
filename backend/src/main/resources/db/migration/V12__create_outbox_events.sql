CREATE TABLE outbox_events (

    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,

    event_id UUID NOT NULL DEFAULT gen_random_uuid(),

    aggregate_type VARCHAR(100) NOT NULL,

    aggregate_id VARCHAR(150) NOT NULL,

    event_type VARCHAR(100) NOT NULL,

    event_version INTEGER NOT NULL DEFAULT 1,

    topic VARCHAR(249) NOT NULL,

    partition_key VARCHAR(255) NOT NULL,

    payload JSONB NOT NULL,

    headers JSONB NOT NULL DEFAULT '{}'::JSONB,

    correlation_id UUID,

    causation_id UUID,

    status VARCHAR(20) NOT NULL DEFAULT 'PENDING',

    publish_attempts INTEGER NOT NULL DEFAULT 0,

    max_publish_attempts INTEGER NOT NULL DEFAULT 10,

    next_attempt_at TIMESTAMPTZ NOT NULL
        DEFAULT CURRENT_TIMESTAMP,

    claimed_by VARCHAR(150),

    claim_token UUID,

    claimed_at TIMESTAMPTZ,

    claim_expires_at TIMESTAMPTZ,

    published_at TIMESTAMPTZ,

    kafka_partition INTEGER,

    kafka_offset BIGINT,

    last_error VARCHAR(4000),

    occurred_at TIMESTAMPTZ NOT NULL
        DEFAULT CURRENT_TIMESTAMP,

    created_at TIMESTAMPTZ NOT NULL
        DEFAULT CURRENT_TIMESTAMP,

    updated_at TIMESTAMPTZ NOT NULL
        DEFAULT CURRENT_TIMESTAMP,

    version BIGINT NOT NULL DEFAULT 0,

    CONSTRAINT uq_outbox_events_event_id
        UNIQUE (event_id),

    CONSTRAINT chk_outbox_events_aggregate_type
        CHECK (
            CHAR_LENGTH(BTRIM(aggregate_type)) > 0
        ),

    CONSTRAINT chk_outbox_events_aggregate_id
        CHECK (
            CHAR_LENGTH(BTRIM(aggregate_id)) > 0
        ),

    CONSTRAINT chk_outbox_events_event_type
        CHECK (
            CHAR_LENGTH(BTRIM(event_type)) > 0
        ),

    CONSTRAINT chk_outbox_events_event_version
        CHECK (event_version >= 1),

    CONSTRAINT chk_outbox_events_topic
        CHECK (
            topic ~ '^[a-zA-Z0-9._-]+$'
            AND topic NOT IN ('.', '..')
        ),

    CONSTRAINT chk_outbox_events_partition_key
        CHECK (
            CHAR_LENGTH(BTRIM(partition_key)) > 0
        ),

    CONSTRAINT chk_outbox_events_payload
        CHECK (
            JSONB_TYPEOF(payload) = 'object'
            AND OCTET_LENGTH(payload::TEXT) <= 524288
        ),

    CONSTRAINT chk_outbox_events_headers
        CHECK (
            JSONB_TYPEOF(headers) = 'object'
            AND OCTET_LENGTH(headers::TEXT) <= 16384
        ),

    CONSTRAINT chk_outbox_events_status
        CHECK (
            status IN (
                'PENDING',
                'PROCESSING',
                'PUBLISHED',
                'FAILED'
            )
        ),

    CONSTRAINT chk_outbox_events_attempts
        CHECK (
            publish_attempts >= 0
            AND publish_attempts <= max_publish_attempts
        ),

    CONSTRAINT chk_outbox_events_max_attempts
        CHECK (
            max_publish_attempts BETWEEN 1 AND 100
        ),

    CONSTRAINT chk_outbox_events_claim
        CHECK (
            (
                status = 'PROCESSING'
                AND claimed_by IS NOT NULL
                AND claim_token IS NOT NULL
                AND claimed_at IS NOT NULL
                AND claim_expires_at IS NOT NULL
                AND claim_expires_at > claimed_at
            )
            OR
            (
                status <> 'PROCESSING'
                AND claimed_by IS NULL
                AND claim_token IS NULL
                AND claimed_at IS NULL
                AND claim_expires_at IS NULL
            )
        ),

    CONSTRAINT chk_outbox_events_publication
        CHECK (
            (
                status = 'PUBLISHED'
                AND published_at IS NOT NULL
                AND kafka_partition IS NOT NULL
                AND kafka_offset IS NOT NULL
            )
            OR
            (
                status <> 'PUBLISHED'
                AND published_at IS NULL
                AND kafka_partition IS NULL
                AND kafka_offset IS NULL
            )
        ),

    CONSTRAINT chk_outbox_events_kafka_partition
        CHECK (
            kafka_partition IS NULL
            OR kafka_partition >= 0
        ),

    CONSTRAINT chk_outbox_events_kafka_offset
        CHECK (
            kafka_offset IS NULL
            OR kafka_offset >= 0
        ),

    CONSTRAINT chk_outbox_events_version
        CHECK (version >= 0),

    CONSTRAINT chk_outbox_events_timestamps
        CHECK (updated_at >= created_at)
);

CREATE INDEX idx_outbox_events_pending
    ON outbox_events (next_attempt_at, id)
    WHERE status = 'PENDING';

CREATE INDEX idx_outbox_events_expired_claims
    ON outbox_events (claim_expires_at, id)
    WHERE status = 'PROCESSING';

CREATE INDEX idx_outbox_events_aggregate
    ON outbox_events (
        aggregate_type,
        aggregate_id,
        created_at,
        id
    );

CREATE INDEX idx_outbox_events_type
    ON outbox_events (
        event_type,
        created_at DESC
    );

CREATE INDEX idx_outbox_events_published
    ON outbox_events (published_at, id)
    WHERE status = 'PUBLISHED';

CREATE INDEX idx_outbox_events_failed
    ON outbox_events (updated_at DESC, id)
    WHERE status = 'FAILED';

CREATE INDEX idx_outbox_events_correlation
    ON outbox_events (correlation_id)
    WHERE correlation_id IS NOT NULL;

COMMENT ON TABLE outbox_events IS
    'Transactional outbox for reliable Kafka event publication';

COMMENT ON COLUMN outbox_events.event_id IS
    'Stable event identifier used for consumer deduplication';

COMMENT ON COLUMN outbox_events.event_version IS
    'Version of the event payload contract';

COMMENT ON COLUMN outbox_events.partition_key IS
    'Kafka message key used for partition routing';

COMMENT ON COLUMN outbox_events.claim_token IS
    'Unique publication claim token used to reject stale publisher updates';

COMMENT ON COLUMN outbox_events.claim_expires_at IS
    'Deadline for recovering abandoned publication claims';

COMMENT ON COLUMN outbox_events.publish_attempts IS
    'Number of publication attempts initiated';

COMMENT ON COLUMN outbox_events.version IS
    'Optimistic locking version';

