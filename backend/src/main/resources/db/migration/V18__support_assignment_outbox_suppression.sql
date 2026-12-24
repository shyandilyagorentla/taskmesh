ALTER TABLE outbox_events
    DROP CONSTRAINT chk_outbox_events_status;

ALTER TABLE outbox_events
    ADD CONSTRAINT chk_outbox_events_status
    CHECK (
        status IN (
            'PENDING',
            'PROCESSING',
            'PUBLISHED',
            'FAILED',
            'SUPPRESSED'
        )
    );

ALTER TABLE outbox_events
    ADD COLUMN suppressed_at TIMESTAMPTZ,
    ADD COLUMN suppression_reason VARCHAR(100);

ALTER TABLE outbox_events
    ADD CONSTRAINT chk_outbox_events_suppression
    CHECK (
        (
            status = 'SUPPRESSED'

            AND event_type =
                'EXECUTION_ASSIGNMENT_REQUESTED'

            AND suppressed_at IS NOT NULL

            AND suppression_reason IS NOT NULL

            AND suppression_reason IN (
                'ASSIGNMENT_EXPIRED',
                'ASSIGNMENT_OBSOLETE'
            )

            AND suppressed_at >= created_at

            AND updated_at >= suppressed_at
        )

        OR

        (
            status <> 'SUPPRESSED'

            AND suppressed_at IS NULL

            AND suppression_reason IS NULL
        )
    );

CREATE INDEX idx_outbox_events_suppression_candidates
    ON outbox_events (id)
    WHERE event_type = 'EXECUTION_ASSIGNMENT_REQUESTED'
      AND status IN (
          'PENDING',
          'PROCESSING',
          'FAILED'
      );

COMMENT ON COLUMN outbox_events.suppressed_at IS
    'Timestamp when further assignment publication was suppressed';

COMMENT ON COLUMN outbox_events.suppression_reason IS
    'Durable assignment authorization closure reason';

COMMENT ON CONSTRAINT chk_outbox_events_suppression
    ON outbox_events IS
    'Suppression is restricted to assignment events and does not represent successful Kafka publication';
