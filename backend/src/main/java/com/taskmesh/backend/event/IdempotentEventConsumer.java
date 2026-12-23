package com.taskmesh.backend.event;

import com.taskmesh.common.event.EventEnvelope;
import com.taskmesh.common.event.EventJsonCodec;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Isolation;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

@Service
public class IdempotentEventConsumer {

    private static final String INSERT_SQL = """
            INSERT INTO processed_events (
                consumer_name,
                event_id,
                event_type,
                event_version,
                topic,
                kafka_partition,
                kafka_offset,
                aggregate_type,
                aggregate_id,
                correlation_id,
                processed_at
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, clock_timestamp())
            ON CONFLICT DO NOTHING
            """;

    private static final String FIND_EVENT_SQL = """
            SELECT event_type,
                   event_version,
                   topic,
                   aggregate_type,
                   aggregate_id,
                   correlation_id
            FROM processed_events
            WHERE consumer_name = ?
              AND event_id = ?
            """;

    private static final String FIND_OFFSET_SQL = """
            SELECT event_id
            FROM processed_events
            WHERE consumer_name = ?
              AND topic = ?
              AND kafka_partition = ?
              AND kafka_offset = ?
            """;

    public enum Result {
        PROCESSED,
        DUPLICATE
    }

    private record StoredIdentity(
            String eventType,
            int eventVersion,
            String topic,
            String aggregateType,
            String aggregateId,
            UUID correlationId
    ) {}

    private final JdbcTemplate jdbcTemplate;

    private final EventJsonCodec codec =
            new EventJsonCodec();

    public IdempotentEventConsumer(
            JdbcTemplate jdbcTemplate
    ) {
        this.jdbcTemplate = jdbcTemplate;
    }

    @Transactional(
            propagation = Propagation.REQUIRES_NEW,
            isolation = Isolation.READ_COMMITTED
    )
    public Result process(
            String consumerName,
            String topic,
            String partitionKey,
            int partition,
            long offset,
            String json,
            Consumer<EventEnvelope> handler
    ) {

        validateMetadata(
                consumerName,
                partition,
                offset
        );

        Objects.requireNonNull(handler);

        long started = System.nanoTime();

        EventEnvelope event = codec.decode(
                topic,
                partitionKey,
                json
        );

        int inserted = jdbcTemplate.update(
                INSERT_SQL,
                consumerName,
                event.eventId(),
                event.eventType().name(),
                event.eventVersion(),
                topic,
                partition,
                offset,
                event.aggregateType().name(),
                event.aggregateId(),
                event.correlationId()
        );

        if (inserted == 0) {

            verifyDuplicateIdentity(
                    consumerName,
                    topic,
                    partition,
                    offset,
                    event
            );

            return Result.DUPLICATE;
        }

        // The handler must perform transactional
        // database operations only.
        //
        // Any RuntimeException rolls back both the
        // deduplication record and its business effects.
        handler.accept(event);

        long durationMs = TimeUnit.NANOSECONDS.toMillis(
                Math.max(0L, System.nanoTime() - started)
        );

        int updated = jdbcTemplate.update(
                """
                UPDATE processed_events
                SET processing_duration_ms = ?,
                    processed_at = clock_timestamp()
                WHERE consumer_name = ?
                  AND event_id = ?
                """,
                durationMs,
                consumerName,
                event.eventId()
        );

        if (updated != 1) {
            throw new IllegalStateException(
                    "Consumer processing record disappeared"
            );
        }

        return Result.PROCESSED;
    }

    private void verifyDuplicateIdentity(
            String consumerName,
            String topic,
            int partition,
            long offset,
            EventEnvelope event
    ) {

        var existingAtOffset = jdbcTemplate.query(
                FIND_OFFSET_SQL,
                (rs, rowNum) ->
                        rs.getObject("event_id", UUID.class),
                consumerName,
                topic,
                partition,
                offset
        );

        if (!existingAtOffset.isEmpty()
                && !event.eventId().equals(
                        existingAtOffset.getFirst()
                )) {

            throw new IllegalStateException(
                    "Kafka offset belongs to a different event"
            );
        }

        var identities = jdbcTemplate.query(
                FIND_EVENT_SQL,
                (rs, rowNum) -> new StoredIdentity(
                        rs.getString("event_type"),
                        rs.getInt("event_version"),
                        rs.getString("topic"),
                        rs.getString("aggregate_type"),
                        rs.getString("aggregate_id"),
                        rs.getObject(
                                "correlation_id",
                                UUID.class
                        )
                ),
                consumerName,
                event.eventId()
        );

        if (identities.size() != 1) {

            throw new IllegalStateException(
                    "Processed event identity could not be verified"
            );
        }

        var expected = new StoredIdentity(
                event.eventType().name(),
                event.eventVersion(),
                topic,
                event.aggregateType().name(),
                event.aggregateId(),
                event.correlationId()
        );

        if (!expected.equals(identities.getFirst())) {

            throw new IllegalStateException(
                    "Conflicting metadata for existing event UUID"
            );
        }
    }

    private static void validateMetadata(
            String consumerName,
            int partition,
            long offset
    ) {

        if (consumerName == null
                || !consumerName.matches(
                        "[A-Za-z0-9][A-Za-z0-9._:-]{0,99}"
                )) {

            throw new IllegalArgumentException(
                    "Invalid consumer identity"
            );
        }

        if (partition < 0 || offset < 0) {

            throw new IllegalArgumentException(
                    "Invalid Kafka record location"
            );
        }
    }
}
