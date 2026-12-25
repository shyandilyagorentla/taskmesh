package com.taskmesh.common.event;

import com.taskmesh.common.domain.*;

import java.math.BigInteger;
import java.time.Instant;
import java.time.DateTimeException;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

import static com.taskmesh.common.event.LifecycleEventPayloads.*;

public final class LifecycleEventValidator {

    private LifecycleEventValidator() {
    }

    public static Map<String, Object> validate(
            EventEnvelope event
    ) {

        Map<String, Object> payload = event.payload();

        if (event.eventType()
                == EventType.EXECUTION_ASSIGNMENT_REQUESTED) {

            return ExecutionAssignmentEvent
                    .fromEnvelope(event)
                    .toPayload();
        }


        return switch (event.aggregateType()) {

            case JOB -> validateJob(event, payload);

            case SCHEDULE -> validateSchedule(event, payload);

            case EXECUTION -> validateExecution(event, payload);

            default -> throw invalid(
                    "Unsupported lifecycle aggregate"
            );
        };
    }

    private static Map<String, Object> validateJob(
            EventEnvelope event,
            Map<String, Object> payload
    ) {

        requireFields(
                payload,
                "jobId",
                "jobType",
                "status",
                "priority",
                "version"
        );

        JobLifecycle job = new JobLifecycle(
                integer(payload, "jobId"),
                enumeration(payload, "jobType", JobType.class),
                enumeration(payload, "status", JobStatus.class),
                enumeration(payload, "priority", JobPriority.class),
                integer(payload, "version")
        );

        requireIdentity(
                event.aggregateId(),
                Long.toString(job.jobId())
        );

        boolean valid = switch (event.eventType()) {

            case JOB_CREATED ->
                    job.status() == JobStatus.DRAFT;

            case JOB_UPDATED ->
                    job.status() == JobStatus.DRAFT
                    || job.status() == JobStatus.PAUSED;

            case JOB_ACTIVATED ->
                    job.status() == JobStatus.ACTIVE;

            case JOB_PAUSED ->
                    job.status() == JobStatus.PAUSED;

            case JOB_ARCHIVED ->
                    job.status() == JobStatus.ARCHIVED;

            default -> false;
        };

        if (!valid) {

            throw invalid(
                    "Job event type and status do not match"
            );
        }

        return job.toPayload();
    }

    private static Map<String, Object> validateSchedule(
            EventEnvelope event,
            Map<String, Object> payload
    ) {

        requireFields(
                payload,
                "scheduleId",
                "jobId",
                "scheduleType",
                "status",
                "totalRuns",
                "maxRuns",
                "nextRunAt",
                "version"
        );

        ScheduleLifecycle schedule = new ScheduleLifecycle(
                integer(payload, "scheduleId"),
                integer(payload, "jobId"),
                enumeration(
                        payload,
                        "scheduleType",
                        ScheduleType.class
                ),
                enumeration(
                        payload,
                        "status",
                        ScheduleStatus.class
                ),
                integer(payload, "totalRuns"),
                nullableInteger(payload, "maxRuns"),
                nullableTimestamp(payload, "nextRunAt"),
                integer(payload, "version")
        );

        requireIdentity(
                event.aggregateId(),
                Long.toString(schedule.scheduleId())
        );

        boolean valid = switch (event.eventType()) {

            case SCHEDULE_CREATED,
                 SCHEDULE_PAUSED ->
                    schedule.status() == ScheduleStatus.PAUSED;

            case SCHEDULE_UPDATED ->
                    schedule.status() == ScheduleStatus.PAUSED
                    || schedule.status() == ScheduleStatus.ACTIVE;

            case SCHEDULE_RESUMED ->
                    schedule.status() == ScheduleStatus.ACTIVE;

            case SCHEDULE_COMPLETED ->
                    schedule.status() == ScheduleStatus.COMPLETED;

            case SCHEDULE_CANCELLED ->
                    schedule.status() == ScheduleStatus.CANCELLED;

            default -> false;
        };

        if (!valid) {

            throw invalid(
                    "Schedule event type and status do not match"
            );
        }

        return schedule.toPayload();
    }


    private static Map<String, Object> validateDeadLetterReplay(

            EventEnvelope event,

            Map<String, Object> payload

    ) {

        requireFields(

                payload,

                "executionId",

                "replayExecutionId",

                "jobId",

                "replayRequestId",

                "replayRequestedBy",

                "deadLetteredAt",

                "replayedAt",

                "deadLetterVersion"
        );

        DeadLetterReplayLifecycle replay =
                new DeadLetterReplayLifecycle(

                        uuid(payload, "executionId"),

                        uuid(payload, "replayExecutionId"),

                        integer(payload, "jobId"),

                        uuid(payload, "replayRequestId"),

                        integer(payload, "replayRequestedBy"),

                        timestamp(payload, "deadLetteredAt"),

                        timestamp(payload, "replayedAt"),

                        integer(payload, "deadLetterVersion")
                );

        requireIdentity(

                event.aggregateId(),

                replay.executionId().toString()
        );

        if (!event.occurredAt().equals(
                replay.replayedAt()
        )) {

            throw invalid(
                    "Replay event timestamp mismatch"
            );
        }

        return replay.toPayload();
    }

    private static Map<String, Object> validateExecution(
            EventEnvelope event,
            Map<String, Object> payload
    ) {

        if (event.eventType()
                == EventType.EXECUTION_DEAD_LETTER_REPLAYED) {

            return validateDeadLetterReplay(
                    event,
                    payload
            );
        }


        requireFields(
                payload,
                "executionId",
                "jobId",
                "scheduleId",
                "jobType",
                "priority",
                "triggerType",
                "status",
                "attemptCount",
                "scheduledAt",
                "completedAt",
                "version"
        );

        ExecutionLifecycle execution =
                new ExecutionLifecycle(
                        uuid(payload, "executionId"),
                        integer(payload, "jobId"),
                        nullableInteger(payload, "scheduleId"),
                        enumeration(
                                payload, "jobType", JobType.class
                        ),
                        enumeration(
                                payload, "priority", JobPriority.class
                        ),
                        enumeration(
                                payload, "triggerType", TriggerType.class
                        ),
                        enumeration(
                                payload, "status", ExecutionStatus.class
                        ),
                        intValue(payload, "attemptCount"),
                        timestamp(payload, "scheduledAt"),
                        nullableTimestamp(payload, "completedAt"),
                        integer(payload, "version")
                );

        requireIdentity(
                event.aggregateId(),
                execution.executionId().toString()
        );

        ExecutionStatus expected = switch (event.eventType()) {

            case EXECUTION_CREATED,
                 EXECUTION_SCHEDULED ->
                    ExecutionStatus.SCHEDULED;

            case EXECUTION_QUEUED ->
                    ExecutionStatus.QUEUED;

            case EXECUTION_STARTED ->
                    ExecutionStatus.RUNNING;

            case EXECUTION_SUCCEEDED ->
                    ExecutionStatus.SUCCEEDED;

            case EXECUTION_FAILED ->
                    ExecutionStatus.FAILED;

            case EXECUTION_TIMED_OUT ->
                    ExecutionStatus.TIMED_OUT;

            case EXECUTION_RETRY_SCHEDULED ->
                    ExecutionStatus.RETRY_SCHEDULED;

            case EXECUTION_CANCEL_REQUESTED ->
                    ExecutionStatus.CANCEL_REQUESTED;

            case EXECUTION_CANCELLED ->
                    ExecutionStatus.CANCELLED;

            case EXECUTION_DEAD_LETTERED ->
                    ExecutionStatus.DEAD_LETTER;

            default -> throw invalid(
                    "Unsupported execution event type"
            );
        };

        if (execution.status() != expected) {

            throw invalid(
                    "Execution event type and status do not match"
            );
        }

        return execution.toPayload();
    }

    static void requireFields(
            Map<?, ?> values,
            String... fields
    ) {

        if (!values.keySet().equals(Set.of(fields))) {

            throw invalid(
                    "Missing or unexpected event fields"
            );
        }
    }

    static String text(
            Map<?, ?> values,
            String field
    ) {

        Object value = values.get(field);

        if (!(value instanceof String text)
                || text.isBlank()
                || text.indexOf(0) >= 0) {

            throw invalid("Invalid text field: " + field);
        }

        return text;
    }

    static long integer(
            Map<?, ?> values,
            String field
    ) {

        Object value = values.get(field);

        if (value instanceof Byte
                || value instanceof Short
                || value instanceof Integer
                || value instanceof Long) {

            return ((Number) value).longValue();
        }

        if (value instanceof BigInteger number) {

            try {

                return number.longValueExact();

            } catch (ArithmeticException exception) {

                throw invalid(
                        "Integer outside supported range: " + field
                );
            }
        }

        throw invalid("Invalid integer field: " + field);
    }

    static int intValue(
            Map<?, ?> values,
            String field
    ) {

        try {

            return Math.toIntExact(integer(values, field));

        } catch (ArithmeticException exception) {

            throw invalid("Integer outside range: " + field);
        }
    }

    static Long nullableInteger(
            Map<?, ?> values,
            String field
    ) {

        return values.get(field) == null
                ? null
                : integer(values, field);
    }

    static UUID uuid(
            Map<?, ?> values,
            String field
    ) {

        String value = text(values, field);

        UUID uuid;

        try {

            uuid = UUID.fromString(value);

        } catch (IllegalArgumentException exception) {

            throw invalid("Invalid UUID field: " + field);
        }

        if (!uuid.toString().equals(value)) {

            throw invalid("Noncanonical UUID field: " + field);
        }

        return uuid;
    }

    static Instant timestamp(
            Map<?, ?> values,
            String field
    ) {

        String value = text(values, field);

        try {

            Instant timestamp = Instant.parse(value);

            if (!timestamp.toString().equals(value)) {

                throw invalid(
                        "Noncanonical timestamp: " + field
                );
            }

            return timestamp;

        } catch (DateTimeException exception) {

            throw invalid(
                    "Invalid timestamp field: " + field
            );
        }
    }

    static Instant nullableTimestamp(
            Map<?, ?> values,
            String field
    ) {

        return values.get(field) == null
                ? null
                : timestamp(values, field);
    }

    static <E extends Enum<E>> E enumeration(
            Map<?, ?> values,
            String field,
            Class<E> type
    ) {

        try {

            return Enum.valueOf(
                    type,
                    text(values, field)
            );

        } catch (IllegalArgumentException exception) {

            throw invalid(
                    "Invalid enumeration field: " + field
            );
        }
    }

    private static void requireIdentity(
            String expected,
            String actual
    ) {

        if (!expected.equals(actual)) {

            throw invalid(
                    "Envelope and payload aggregate identities differ"
            );
        }
    }

    private static IllegalArgumentException invalid(
            String message
    ) {

        return new IllegalArgumentException(message);
    }
}
