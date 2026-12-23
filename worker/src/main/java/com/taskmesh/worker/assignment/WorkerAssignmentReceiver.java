package com.taskmesh.worker.assignment;

import com.taskmesh.common.event.EventEnvelope;
import com.taskmesh.common.event.EventJsonCodec;
import com.taskmesh.common.event.ExecutionAssignmentEvent;
import com.taskmesh.common.event.ExecutionAssignmentPayload;
import com.taskmesh.common.event.KafkaTopic;

import org.apache.kafka.clients.consumer.ConsumerRecord;

import org.springframework.kafka.support.Acknowledgment;

import java.util.Objects;
import java.util.UUID;
import java.util.function.BooleanSupplier;

public final class WorkerAssignmentReceiver {

    public enum Disposition {

        DURABLY_QUEUED,
        DURABLE_DUPLICATE,
        OBSOLETE_CONFIRMED
    }

    public enum Decision {

        ACCEPTED,
        DUPLICATE,
        OBSOLETE,
        IGNORED_OTHER_WORKER,
        IGNORED_STALE_INSTANCE
    }

    public record Delivery(
            EventEnvelope event,
            ExecutionAssignmentPayload assignment,
            String topic,
            String partitionKey,
            int partition,
            long offset
    ) {}

    @FunctionalInterface
    public interface DurableHandler {

        // Return a disposition only after the
        // authoritative backend transaction commits.
        Disposition handle(Delivery delivery);
    }

    private final String workerId;

    private final UUID instanceId;

    private final BooleanSupplier readiness;

    private final DurableHandler handler;

    private final EventJsonCodec codec =
            new EventJsonCodec();

    public WorkerAssignmentReceiver(
            String workerId,
            UUID instanceId,
            BooleanSupplier readiness,
            DurableHandler handler
    ) {

        this.workerId =
                new WorkerAssignmentConsumerIdentity(
                        workerId
                ).workerId();

        this.instanceId =
                Objects.requireNonNull(instanceId);

        if (instanceId.equals(new UUID(0L, 0L))) {

            throw new IllegalArgumentException(
                    "Invalid worker process instance"
            );
        }

        this.readiness =
                Objects.requireNonNull(readiness);

        this.handler =
                Objects.requireNonNull(handler);
    }

    public Decision receive(
            ConsumerRecord<String, String> record,
            Acknowledgment acknowledgment
    ) {

        Objects.requireNonNull(record);
        Objects.requireNonNull(acknowledgment);

        if (!readiness.getAsBoolean()) {

            throw new IllegalStateException(
                    "Worker is not ready to receive assignments"
            );
        }

        if (!KafkaTopic.ASSIGNMENTS.topicName()
                .equals(record.topic())
                || record.partition() < 0
                || record.offset() < 0) {

            throw new IllegalArgumentException(
                    "Invalid assignment delivery metadata"
            );
        }

        EventEnvelope event = codec.decode(
                record.topic(),
                record.key(),
                record.value()
        );

        ExecutionAssignmentPayload assignment =
                ExecutionAssignmentEvent.fromEnvelope(event);

        if (!workerId.equals(assignment.workerId())) {

            acknowledgment.acknowledge();

            return Decision.IGNORED_OTHER_WORKER;
        }

        if (!instanceId.equals(
                assignment.workerInstanceId()
        )) {

            acknowledgment.acknowledge();

            return Decision.IGNORED_STALE_INSTANCE;
        }

        var delivery = new Delivery(
                event,
                assignment,
                record.topic(),
                record.key(),
                record.partition(),
                record.offset()
        );

        // Do not acknowledge on a handler exception,
        // an unavailable backend, or an uncertain result.
        Disposition disposition = Objects.requireNonNull(
                handler.handle(delivery),
                "Durable assignment disposition is required"
        );

        Decision decision = switch (disposition) {

            case DURABLY_QUEUED ->
                    Decision.ACCEPTED;

            case DURABLE_DUPLICATE ->
                    Decision.DUPLICATE;

            case OBSOLETE_CONFIRMED ->
                    Decision.OBSOLETE;
        };

        acknowledgment.acknowledge();

        return decision;
    }
}
