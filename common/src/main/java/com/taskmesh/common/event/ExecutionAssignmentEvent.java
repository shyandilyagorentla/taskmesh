package com.taskmesh.common.event;

import com.taskmesh.common.domain.AggregateType;
import com.taskmesh.common.domain.EventType;

import java.time.Instant;
import java.util.Objects;

public final class ExecutionAssignmentEvent {

    public static final EventType EVENT_TYPE =
            EventType.EXECUTION_ASSIGNMENT_REQUESTED;

    public static final String PRODUCER =
            "taskmesh-backend";

    private ExecutionAssignmentEvent() {
    }

    public static EventEnvelope create(
            ExecutionAssignmentPayload assignment,
            Instant occurredAt
    ) {

        Objects.requireNonNull(assignment);

        return EventEnvelope.root(
                EVENT_TYPE,
                AggregateType.EXECUTION,
                assignment.executionId().toString(),
                occurredAt,
                PRODUCER,
                assignment.toPayload()
        );
    }

    public static EventEnvelope causedBy(
            EventEnvelope parent,
            ExecutionAssignmentPayload assignment,
            Instant occurredAt
    ) {

        Objects.requireNonNull(parent);
        Objects.requireNonNull(assignment);

        return EventEnvelope.causedBy(
                parent,
                EVENT_TYPE,
                AggregateType.EXECUTION,
                assignment.executionId().toString(),
                occurredAt,
                PRODUCER,
                assignment.toPayload()
        );
    }

    public static ExecutionAssignmentPayload fromEnvelope(
            EventEnvelope event
    ) {

        Objects.requireNonNull(event);

        if (event.eventType() != EVENT_TYPE) {

            throw new IllegalArgumentException(
                    "Expected execution assignment event"
            );
        }

        if (event.aggregateType()
                != AggregateType.EXECUTION) {

            throw new IllegalArgumentException(
                    "Invalid assignment aggregate type"
            );
        }

        if (!PRODUCER.equals(event.producer())) {

            throw new IllegalArgumentException(
                    "Invalid assignment producer"
            );
        }

        var assignment =
                ExecutionAssignmentPayload.fromPayload(
                        event.payload()
                );

        if (!assignment.executionId().toString()
                .equals(event.aggregateId())) {

            throw new IllegalArgumentException(
                    "Assignment aggregate identity mismatch"
            );
        }

        return assignment;
    }
}
