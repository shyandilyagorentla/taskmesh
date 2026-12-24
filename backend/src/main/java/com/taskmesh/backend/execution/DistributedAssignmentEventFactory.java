package com.taskmesh.backend.execution;

import com.taskmesh.common.event.EventEnvelope;
import com.taskmesh.common.event.EventJsonCodec;
import com.taskmesh.common.event.ExecutionAssignmentEvent;
import com.taskmesh.common.event.ExecutionAssignmentPayload;

import org.springframework.stereotype.Component;

import java.time.Instant;
import java.util.Objects;

/**
 * Constructs validated assignment events using the
 * shared TaskMesh event contract.
 *
 * Event construction does not persist an outbox event,
 * create an assignment intent or establish ownership.
 */
@Component
public class DistributedAssignmentEventFactory {

    private final EventJsonCodec codec =
            new EventJsonCodec();

    public EventEnvelope create(
            DistributedDispatchEligibilityService.EligibleDispatch eligible,
            Instant occurredAt
    ) {

        Objects.requireNonNull(eligible);
        Objects.requireNonNull(occurredAt);

        if (eligible.workerRegistryId() <= 0) {

            throw new IllegalArgumentException(
                    "Invalid worker registry identity"
            );
        }

        if (eligible.dispatchAllowance() < 1
                || eligible.dispatchAllowance() > 64) {

            throw new IllegalArgumentException(
                    "Invalid dispatch allowance"
            );
        }

        var request = Objects.requireNonNull(
                eligible.request()
        );

        var assignment = new ExecutionAssignmentPayload(
                request.executionId(),
                request.jobId(),
                request.workerId(),
                request.workerInstanceId(),
                request.jobType(),
                request.expectedExecutionVersion()
        );

        EventEnvelope event =
                ExecutionAssignmentEvent.create(
                        assignment,
                        occurredAt
                );

        /*
         * Validate the complete serialized event using
         * the same codec used by assignment consumers.
         */
        EventEnvelope validated = codec.decode(
                codec.encode(event)
        );

        /*
         * Verify that serialization preserves all
         * assignment identity fields.
         */
        var decodedAssignment =
                ExecutionAssignmentEvent.fromEnvelope(
                        validated
                );

        if (!assignment.equals(decodedAssignment)
                || !event.eventId().equals(validated.eventId())
                || !event.correlationId().equals(
                        validated.correlationId()
                )
                || !event.occurredAt().equals(
                        validated.occurredAt()
                )) {

            throw new IllegalStateException(
                    "Assignment event serialization changed identity"
            );
        }

        return validated;
    }
}
