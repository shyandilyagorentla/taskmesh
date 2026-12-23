package com.taskmesh.common.event;

import com.taskmesh.common.domain.JobType;

import java.math.BigInteger;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

public record ExecutionAssignmentPayload(

        UUID executionId,

        long jobId,

        String workerId,

        UUID workerInstanceId,

        JobType jobType,

        long expectedExecutionVersion

) {

    private static final Set<String> FIELDS = Set.of(
            "executionId",
            "jobId",
            "workerId",
            "workerInstanceId",
            "jobType",
            "expectedExecutionVersion"
    );

    private static final UUID NIL_UUID =
            new UUID(0L, 0L);

    public ExecutionAssignmentPayload {

        requireUuid(executionId, "executionId");

        requireUuid(
                workerInstanceId,
                "workerInstanceId"
        );

        if (jobId <= 0) {

            throw new IllegalArgumentException(
                    "Job ID must be positive"
            );
        }

        if (workerId == null
                || !workerId.matches(
                        "[A-Za-z0-9][A-Za-z0-9._-]{0,99}"
                )) {

            throw new IllegalArgumentException(
                    "Invalid assignment worker ID"
            );
        }

        if (jobType == null) {

            throw new IllegalArgumentException(
                    "Assignment job type is required"
            );
        }

        if (expectedExecutionVersion < 0) {

            throw new IllegalArgumentException(
                    "Execution version must not be negative"
            );
        }
    }

    public Map<String, Object> toPayload() {

        return Map.of(
                "executionId",
                executionId.toString(),

                "jobId",
                jobId,

                "workerId",
                workerId,

                "workerInstanceId",
                workerInstanceId.toString(),

                "jobType",
                jobType.name(),

                "expectedExecutionVersion",
                expectedExecutionVersion
        );
    }

    public static ExecutionAssignmentPayload fromPayload(
            Map<String, Object> payload
    ) {

        if (payload == null
                || !payload.keySet().equals(FIELDS)) {

            throw new IllegalArgumentException(
                    "Invalid assignment payload fields"
            );
        }

        return new ExecutionAssignmentPayload(
                uuid(payload, "executionId"),
                integer(payload, "jobId"),
                string(payload, "workerId"),
                uuid(payload, "workerInstanceId"),
                jobType(payload),
                integer(
                        payload,
                        "expectedExecutionVersion"
                )
        );
    }

    public boolean targets(
            String expectedWorkerId,
            UUID expectedInstanceId
    ) {

        return workerId.equals(expectedWorkerId)
                && workerInstanceId.equals(
                        expectedInstanceId
                );
    }

    private static String string(
            Map<String, Object> payload,
            String field
    ) {

        if (!(payload.get(field) instanceof String value)
                || value.isBlank()) {

            throw new IllegalArgumentException(
                    "Invalid assignment field: " + field
            );
        }

        return value;
    }

    private static long integer(
            Map<String, Object> payload,
            String field
    ) {

        Object value = payload.get(field);

        if (value instanceof Byte
                || value instanceof Short
                || value instanceof Integer
                || value instanceof Long) {

            return ((Number) value).longValue();
        }

        if (value instanceof BigInteger integer) {

            try {

                return integer.longValueExact();

            } catch (ArithmeticException exception) {

                throw new IllegalArgumentException(
                        "Assignment integer overflow: "
                                + field
                );
            }
        }

        throw new IllegalArgumentException(
                "Assignment field must be an integer: "
                        + field
        );
    }

    private static UUID uuid(
            Map<String, Object> payload,
            String field
    ) {

        String value = string(payload, field);

        UUID id;

        try {

            id = UUID.fromString(value);

        } catch (IllegalArgumentException exception) {

            throw new IllegalArgumentException(
                    "Invalid assignment UUID: " + field
            );
        }

        if (!id.toString().equals(value)) {

            throw new IllegalArgumentException(
                    "Assignment UUID must be canonical: "
                            + field
            );
        }

        requireUuid(id, field);

        return id;
    }

    private static void requireUuid(
            UUID value,
            String field
    ) {

        if (value == null || NIL_UUID.equals(value)) {

            throw new IllegalArgumentException(
                    "Assignment UUID is required: " + field
            );
        }
    }

    private static JobType jobType(
            Map<String, Object> payload
    ) {

        String value = string(payload, "jobType");

        try {

            return JobType.valueOf(value);

        } catch (IllegalArgumentException exception) {

            throw new IllegalArgumentException(
                    "Unsupported assignment job type"
            );
        }
    }
}
