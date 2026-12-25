package com.taskmesh.common.event;

import com.taskmesh.common.domain.AggregateType;
import com.taskmesh.common.domain.EventType;

import java.util.Objects;
import java.util.UUID;

public final class EventRouting {

    private EventRouting() {
    }

    public record Route(
            KafkaTopic topic,
            String partitionKey
    ) {

        public Route {

            Objects.requireNonNull(topic);
            Objects.requireNonNull(partitionKey);
        }
    }

    public static Route resolve(
            EventType eventType,
            AggregateType aggregateType,
            String aggregateId
    ) {

        Objects.requireNonNull(eventType);
        Objects.requireNonNull(aggregateType);
        Objects.requireNonNull(aggregateId);

        return switch (eventType) {

            case JOB_CREATED,
                 JOB_UPDATED,
                 JOB_ACTIVATED,
                 JOB_PAUSED,
                 JOB_ARCHIVED -> {

                requireAggregate(
                        aggregateType,
                        AggregateType.JOB
                );

                yield new Route(
                        KafkaTopic.JOBS,
                        numericId(aggregateId)
                );
            }

            case SCHEDULE_CREATED,
                 SCHEDULE_UPDATED,
                 SCHEDULE_PAUSED,
                 SCHEDULE_RESUMED,
                 SCHEDULE_COMPLETED,
                 SCHEDULE_CANCELLED -> {

                requireAggregate(
                        aggregateType,
                        AggregateType.SCHEDULE
                );

                yield new Route(
                        KafkaTopic.SCHEDULES,
                        numericId(aggregateId)
                );
            }

            case EXECUTION_CREATED,
                 EXECUTION_SCHEDULED,
                 EXECUTION_QUEUED,
                 EXECUTION_STARTED,
                 EXECUTION_SUCCEEDED,
                 EXECUTION_FAILED,
                 EXECUTION_TIMED_OUT,
                 EXECUTION_RETRY_SCHEDULED,
                 EXECUTION_CANCEL_REQUESTED,
                 EXECUTION_CANCELLED,
                 EXECUTION_DEAD_LETTERED,
                 EXECUTION_DEAD_LETTER_REPLAYED -> {

                requireAggregate(
                        aggregateType,
                        AggregateType.EXECUTION
                );

                yield new Route(
                        KafkaTopic.EXECUTIONS,
                        uuidId(aggregateId)
                );
            }


            case EXECUTION_ASSIGNMENT_REQUESTED -> {

                requireAggregate(
                        aggregateType,
                        AggregateType.EXECUTION
                );

                yield new Route(
                        KafkaTopic.ASSIGNMENTS,
                        uuidId(aggregateId)
                );
            }

            case WORKER_REGISTERED,
                 WORKER_ONLINE,
                 WORKER_OFFLINE,
                 WORKER_UNHEALTHY,
                 WORKER_DRAINING -> {

                requireAggregate(
                        aggregateType,
                        AggregateType.WORKER
                );

                yield new Route(
                        KafkaTopic.WORKERS,
                        workerId(aggregateId)
                );
            }

            default -> throw new IllegalArgumentException(
                    "Event routing is not implemented for: "
                    + eventType
            );
        };
    }

    private static void requireAggregate(
            AggregateType actual,
            AggregateType expected
    ) {

        if (actual != expected) {

            throw new IllegalArgumentException(
                    "Event type and aggregate type do not match"
            );
        }
    }

    private static String numericId(String value) {

        try {

            long id = Long.parseLong(value);

            if (id < 1
                    || !Long.toString(id).equals(value)) {

                throw new IllegalArgumentException(
                        "Aggregate ID must be a canonical positive integer"
                );
            }

            return value;

        } catch (NumberFormatException exception) {

            throw new IllegalArgumentException(
                    "Invalid numeric aggregate ID"
            );
        }
    }

    private static String uuidId(String value) {

        UUID id;

        try {

            id = UUID.fromString(value);

        } catch (IllegalArgumentException exception) {

            throw new IllegalArgumentException(
                    "Invalid execution UUID"
            );
        }

        if (!id.toString().equals(value)) {

            throw new IllegalArgumentException(
                    "Execution UUID must use canonical representation"
            );
        }

        return value;
    }

    private static String workerId(String value) {

        if (!value.matches(
                "[A-Za-z0-9][A-Za-z0-9._:-]{0,99}"
        )) {

            throw new IllegalArgumentException(
                    "Invalid logical worker ID"
            );
        }

        return value;
    }
}
