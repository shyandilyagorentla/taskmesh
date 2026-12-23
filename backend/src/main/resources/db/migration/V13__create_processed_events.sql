CREATE TABLE processed_events (

    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,

    event_id UUID NOT NULL,

    consumer_name VARCHAR(150) NOT NULL,

    event_type VARCHAR(100) NOT NULL,

    event_version INTEGER NOT NULL DEFAULT 1,

    topic VARCHAR(249) NOT NULL,

    kafka_partition INTEGER NOT NULL,

    kafka_offset BIGINT NOT NULL,

    aggregate_type VARCHAR(100),

    aggregate_id VARCHAR(150),

    correlation_id UUID,

    processing_duration_ms BIGINT,

    processed_at TIMESTAMPTZ NOT NULL
        DEFAULT CURRENT_TIMESTAMP,

    CONSTRAINT uq_processed_events_consumer_event
        UNIQUE (consumer_name, event_id),

    CONSTRAINT uq_processed_events_consumer_offset
        UNIQUE (
            consumer_name,
            topic,
            kafka_partition,
            kafka_offset
        ),

    CONSTRAINT chk_processed_events_consumer
        CHECK (
            CHAR_LENGTH(BTRIM(consumer_name)) > 0
        ),

    CONSTRAINT chk_processed_events_type
        CHECK (
            CHAR_LENGTH(BTRIM(event_type)) > 0
        ),

    CONSTRAINT chk_processed_events_version
        CHECK (event_version >= 1),

    CONSTRAINT chk_processed_events_topic
        CHECK (
            topic ~ '^[a-zA-Z0-9._-]+$'
            AND topic NOT IN ('.', '..')
        ),

    CONSTRAINT chk_processed_events_partition
        CHECK (kafka_partition >= 0),

    CONSTRAINT chk_processed_events_offset
        CHECK (kafka_offset >= 0),

    CONSTRAINT chk_processed_events_duration
        CHECK (
            processing_duration_ms IS NULL
            OR processing_duration_ms >= 0
        )
);

CREATE INDEX idx_processed_events_processed_at
    ON processed_events (processed_at, id);

CREATE INDEX idx_processed_events_event_id
    ON processed_events (event_id);

CREATE INDEX idx_processed_events_type_time
    ON processed_events (
        event_type,
        processed_at DESC
    );

CREATE INDEX idx_processed_events_correlation
    ON processed_events (correlation_id)
    WHERE correlation_id IS NOT NULL;

COMMENT ON TABLE processed_events IS
    'Consumer-level event deduplication and processing history';

COMMENT ON COLUMN processed_events.consumer_name IS
    'Stable logical consumer identity shared by consumer replicas';

COMMENT ON COLUMN processed_events.event_id IS
    'Original event identifier used for idempotency';

COMMENT ON COLUMN processed_events.processing_duration_ms IS
    'Duration of successful event processing';

