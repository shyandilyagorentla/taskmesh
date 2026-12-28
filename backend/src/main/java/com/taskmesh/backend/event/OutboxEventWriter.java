package com.taskmesh.backend.event;

import com.taskmesh.backend.entity.OutboxEvent;
import com.taskmesh.backend.repository.OutboxEventRepository;

import com.taskmesh.common.domain.AggregateType;
import com.taskmesh.common.domain.EventType;
import com.taskmesh.common.domain.OutboxStatus;

import com.taskmesh.common.event.EventEnvelope;
import com.taskmesh.common.event.EventJsonCodec;
import com.taskmesh.common.event.LifecycleEventPayloads;

import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.time.OffsetDateTime;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;

@Service
@Transactional(propagation = Propagation.MANDATORY)
public class OutboxEventWriter {

    private com.taskmesh.backend.realtime.RealtimeSignals realtimeSignals;

    @org.springframework.beans.factory.annotation.Autowired(required = false)
    void configureRealtimeSignals(
            com.taskmesh.backend.realtime.RealtimeSignals signals
    ) {
        this.realtimeSignals = signals;
    }


    private static final String PRODUCER =
            "taskmesh-backend";

    private static final int MAX_PUBLISH_ATTEMPTS = 10;

    private final OutboxEventRepository repository;

    private final JdbcTemplate jdbcTemplate;

    private ExecutionLifecycleMetrics lifecycleMetrics =
            ExecutionLifecycleMetrics.disabled();

    private final EventJsonCodec codec =
            new EventJsonCodec();

    public OutboxEventWriter(
            OutboxEventRepository repository,
            JdbcTemplate jdbcTemplate
    ) {

        this.repository = repository;
        this.jdbcTemplate = jdbcTemplate;
    }

    @Autowired(required = false)
    void configureMetrics(MeterRegistry registry) {

        this.lifecycleMetrics =
                new ExecutionLifecycleMetrics(registry);
    }

    public EventEnvelope append(
            EventType eventType,
            LifecycleEventPayloads.Payload payload,
            Instant occurredAt
    ) {

        return write(
                eventType,
                payload,
                occurredAt,
                null
        );
    }

    public EventEnvelope appendCausedBy(
            EventEnvelope parent,
            EventType eventType,
            LifecycleEventPayloads.Payload payload,
            Instant occurredAt
    ) {

        Objects.requireNonNull(parent);

        return write(
                eventType,
                payload,
                occurredAt,
                parent
        );
    }

    private EventEnvelope write(
            EventType eventType,
            LifecycleEventPayloads.Payload payload,
            Instant occurredAt,
            EventEnvelope parent
    ) {

        Objects.requireNonNull(eventType);
        Objects.requireNonNull(payload);
        Objects.requireNonNull(occurredAt);

        AggregateType aggregateType;
        String aggregateId;

        switch (payload) {

            case LifecycleEventPayloads.JobLifecycle job -> {

                aggregateType = AggregateType.JOB;

                aggregateId =
                        Long.toString(job.jobId());
            }

            case LifecycleEventPayloads.ScheduleLifecycle schedule -> {

                aggregateType = AggregateType.SCHEDULE;

                aggregateId =
                        Long.toString(schedule.scheduleId());
            }

            case LifecycleEventPayloads.DeadLetterReplayLifecycle replay -> {

                aggregateType = AggregateType.EXECUTION;

                aggregateId =
                        replay.executionId().toString();
            }

            case LifecycleEventPayloads.ExecutionLifecycle execution -> {

                aggregateType = AggregateType.EXECUTION;

                aggregateId =
                        execution.executionId().toString();
            }
        }

        OutboxEvent stored = new OutboxEvent();

        // Reuse the entity's preassigned public UUID
        // as the canonical event delivery identity.
        UUID eventId = stored.getEventId();

        EventEnvelope envelope = new EventEnvelope(
                eventId,
                eventType,
                EventEnvelope.CURRENT_VERSION,
                aggregateType,
                aggregateId,

                parent == null
                        ? eventId
                        : parent.correlationId(),

                parent == null
                        ? null
                        : parent.eventId(),

                occurredAt,
                PRODUCER,
                payload.toPayload()
        );

        // Validate the complete wire contract before
        // allowing an event to enter the outbox.
        envelope = codec.decode(
                codec.encode(envelope)
        );

        var route = envelope.route();

        stored.setAggregateType(
                envelope.aggregateType()
        );

        stored.setAggregateId(
                envelope.aggregateId()
        );

        stored.setEventType(
                envelope.eventType()
        );

        stored.setEventVersion(
                envelope.eventVersion()
        );

        stored.setTopic(
                route.topic().topicName()
        );

        stored.setPartitionKey(
                route.partitionKey()
        );

        stored.setPayload(
                envelope.payload()
        );

        stored.setHeaders(
                Map.of("producer", PRODUCER)
        );

        stored.setCorrelationId(
                envelope.correlationId()
        );

        stored.setCausationId(
                envelope.causationId()
        );

        stored.setOccurredAt(
                envelope.occurredAt()
        );

        stored.setStatus(OutboxStatus.PENDING);
        stored.setPublishAttempts(0);

        stored.setMaxPublishAttempts(
                MAX_PUBLISH_ATTEMPTS
        );

        // PostgreSQL is authoritative for publication
        // eligibility. The event becomes visible on commit.
        OffsetDateTime databaseTime =
                jdbcTemplate.queryForObject(
                        "SELECT transaction_timestamp()",
                        OffsetDateTime.class
                );

        stored.setNextAttemptAt(
                Objects.requireNonNull(databaseTime)
                        .toInstant()
        );

        repository.saveAndFlush(stored);

        lifecycleMetrics.recordAfterCommit(
                envelope.eventType(),
                payload
        );

        if (realtimeSignals != null) {

            realtimeSignals.afterCommit(
                    payload instanceof
                            LifecycleEventPayloads.ExecutionLifecycle
                            ? com.taskmesh.backend.realtime.RealtimeSignals
                                    .Change.EXECUTION
                            : com.taskmesh.backend.realtime.RealtimeSignals
                                    .Change.CONTROL_PLANE
            );
        }

        return envelope;
    }
}
