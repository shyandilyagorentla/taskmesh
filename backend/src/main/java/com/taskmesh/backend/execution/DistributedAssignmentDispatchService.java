package com.taskmesh.backend.execution;

import com.taskmesh.common.event.EventEnvelope;
import com.taskmesh.common.event.EventJsonCodec;

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;

import org.springframework.transaction.annotation.Isolation;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;

import java.util.Objects;
import java.util.Optional;

@Service
@ConditionalOnProperty(
        prefix = "taskmesh.execution.distributed",
        name = "enabled",
        havingValue = "true"
)
public class DistributedAssignmentDispatchService {

    public static final int ASSIGNMENT_VALIDITY_SECONDS = 60;

    private static final int MAX_PUBLISH_ATTEMPTS = 10;

    public record DispatchResult(
            EventEnvelope event,
            long executionRowId,
            long workerRegistryId,
            Instant expiresAt
    ) {}

    private final JdbcTemplate jdbc;

    private final DistributedDispatchEligibilityService eligibility;

    private final DistributedAssignmentEventFactory eventFactory;

    private final EventJsonCodec codec =
            new EventJsonCodec();

    public DistributedAssignmentDispatchService(
            JdbcTemplate jdbc,

            DistributedDispatchEligibilityService eligibility,

            DistributedAssignmentEventFactory eventFactory
    ) {

        this.jdbc = Objects.requireNonNull(jdbc);

        this.eligibility = Objects.requireNonNull(
                eligibility
        );

        this.eventFactory = Objects.requireNonNull(
                eventFactory
        );
    }

    /**
     * Creates one durable assignment intent and its
     * corresponding outbox event in the same transaction.
     *
     * No execution ownership or durable worker capacity
     * is established by assignment dispatch.
     *
     * Results must not be acted upon until the enclosing
     * transaction has successfully committed.
     */
    @Transactional(
            isolation = Isolation.READ_COMMITTED
    )
    public Optional<DispatchResult> dispatch(
            DistributedDispatchEligibilityService.DispatchRequest request
    ) {

        Objects.requireNonNull(request);

        var validated = eligibility.validate(request);

        if (validated.isEmpty()) {

            return Optional.empty();
        }

        var eligible = validated.orElseThrow();

        // Ownership is revalidated inside the
        // existing dispatch transaction.
        // Never dispatch local-owned executions
        // or unresolved historical executions.

        Boolean engineEligible = jdbc.queryForObject(
                """
                SELECT EXISTS (
                    SELECT 1
                    FROM job_executions e
                    WHERE e.id = ?
                      AND (
                          e.execution_engine = 'DISTRIBUTED'
                          OR (
                              e.execution_engine IS NULL
                              AND e.attempt_count = 0
                          )
                      )
                )
                """,

                Boolean.class,

                request.executionRowId()
        );

        if (!Boolean.TRUE.equals(engineEligible)) {

            return Optional.empty();
        }

        /*
         * Obtain database time after acquiring the
         * eligibility locks. Lock waiting must not
         * consume the entire assignment validity window.
         */
        OffsetDateTime createdAt =
                Objects.requireNonNull(
                        jdbc.queryForObject(
                                "SELECT clock_timestamp()",
                                OffsetDateTime.class
                        )
                );

        EventEnvelope event = eventFactory.create(
                eligible,
                createdAt.toInstant()
        );

        OffsetDateTime occurredAt =
                OffsetDateTime.ofInstant(
                        event.occurredAt(),
                        ZoneOffset.UTC
                );

        OffsetDateTime expiresAt =
                occurredAt.plusSeconds(
                        ASSIGNMENT_VALIDITY_SECONDS
                );

        persistOutboxEvent(
                event,
                occurredAt
        );

        persistAssignmentIntent(
                eligible,
                event,
                occurredAt,
                expiresAt
        );

        /*
         * Reject a transaction whose assignment
         * validity has already elapsed before returning.
         */
        Boolean valid = jdbc.queryForObject(
                """
                SELECT clock_timestamp()
                       < CAST(? AS timestamptz)
                """,

                Boolean.class,

                expiresAt
        );

        if (!Boolean.TRUE.equals(valid)) {

            throw new IllegalStateException(
                    "Assignment validity elapsed during dispatch"
            );
        }

        return Optional.of(
                new DispatchResult(
                        event,
                        request.executionRowId(),
                        eligible.workerRegistryId(),
                        expiresAt.toInstant()
                )
        );
    }

    private void persistOutboxEvent(
            EventEnvelope event,
            OffsetDateTime occurredAt
    ) {

        var route = event.route();

        /*
         * Extract the payload from the validated wire
         * envelope instead of reconstructing its fields.
         *
         * The outbox stores the payload and envelope
         * metadata separately.
         */
        int inserted = jdbc.update(
                """
                INSERT INTO outbox_events (
                    event_id,
                    aggregate_type,
                    aggregate_id,
                    event_type,
                    event_version,
                    topic,
                    partition_key,
                    payload,
                    headers,
                    correlation_id,
                    causation_id,
                    occurred_at,
                    status,
                    publish_attempts,
                    max_publish_attempts,
                    next_attempt_at,
                    created_at,
                    updated_at
                )
                VALUES (
                    ?, ?, ?, ?, ?, ?, ?,

                    CAST(? AS jsonb) -> 'payload',

                    jsonb_build_object(
                        'producer', CAST(? AS text)
                    ),

                    ?, ?, ?,

                    'PENDING',

                    0,

                    ?,

                    ?, ?, ?
                )
                """,

                event.eventId(),

                event.aggregateType().name(),

                event.aggregateId(),

                event.eventType().name(),

                event.eventVersion(),

                route.topic().topicName(),

                route.partitionKey(),

                codec.encode(event),

                event.producer(),

                event.correlationId(),

                event.causationId(),

                occurredAt,

                MAX_PUBLISH_ATTEMPTS,

                occurredAt,

                occurredAt,

                occurredAt
        );

        requireSingleInsert(
                inserted,
                "Outbox event"
        );
    }

    private void persistAssignmentIntent(
            DistributedDispatchEligibilityService.EligibleDispatch eligible,

            EventEnvelope event,

            OffsetDateTime createdAt,

            OffsetDateTime expiresAt
    ) {

        var request = eligible.request();

        int inserted = jdbc.update(
                """
                INSERT INTO execution_assignment_intents (
                    event_id,
                    execution_row_id,
                    worker_registry_id,
                    worker_instance_id,
                    job_type,
                    expected_execution_version,
                    status,
                    expires_at,
                    created_at,
                    updated_at,
                    version
                )
                VALUES (
                    ?, ?, ?, ?, ?, ?,

                    'OPEN',

                    ?, ?, ?,

                    0
                )
                """,

                event.eventId(),

                request.executionRowId(),

                eligible.workerRegistryId(),

                request.workerInstanceId(),

                request.jobType().name(),

                request.expectedExecutionVersion(),

                expiresAt,

                createdAt,

                createdAt
        );

        requireSingleInsert(
                inserted,
                "Assignment intent"
        );
    }

    private static void requireSingleInsert(
            int inserted,
            String resource
    ) {

        if (inserted != 1) {

            throw new IllegalStateException(
                    resource + " insertion failed"
            );
        }
    }
}
