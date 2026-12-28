package com.taskmesh.common.execution;

import java.nio.charset.StandardCharsets;
import java.util.UUID;

/**
 * Compact identity-only request for execution diagnostics.
 *
 * Diagnostic content is reconstructed from the durable
 * result receipt rather than trusted from a network caller.
 */
public record WorkerExecutionLogReceipt(

        UUID batchId,

        UUID assignmentEventId,

        UUID executionId,

        long jobId,

        long attemptId,

        int attemptNumber,

        String workerId,

        UUID workerInstanceId,

        long fencingToken,

        long executionVersion

) {

    public static final String PATH =
            "/api/internal/workers/logs/receipt";

    public static final int MAX_REQUEST_BYTES = 4096;

    private static final UUID NIL_UUID =
            new UUID(0L, 0L);

    public enum Disposition {

        DURABLY_RECEIVED,

        DURABLE_DUPLICATE
    }

    public record Acknowledgment(

            UUID batchId,

            Disposition disposition

    ) {

        public Acknowledgment {

            requireUuid(batchId);

            if (disposition == null) {

                throw invalid();
            }
        }
    }

    public enum Event {

        ATTEMPT_STARTED,

        ATTEMPT_OUTCOME_READY
    }

    public WorkerExecutionLogReceipt {

        requireUuid(batchId);

        requireUuid(assignmentEventId);

        requireUuid(executionId);

        requireUuid(workerInstanceId);

        if (jobId <= 0

                || attemptId <= 0

                || attemptNumber < 1

                || attemptNumber > 11

                || fencingToken <= 0

                || executionVersion <= 0

                || workerId == null

                || !workerId.matches(
                        "[A-Za-z0-9][A-Za-z0-9._-]{0,99}"
                )) {

            throw invalid();
        }
    }

    /**
     * Derive one immutable log identity per execution,
     * durable attempt and diagnostic event.
     *
     * A changed transport batch UUID cannot generate
     * a new diagnostic row for the same event.
     */
    public UUID logId(Event event) {

        if (event == null) {

            throw invalid();
        }

        String identity =

                "taskmesh.worker.log.v1:"

                + executionId

                + ":"

                + attemptId

                + ":"

                + event.name();

        return UUID.nameUUIDFromBytes(

                identity.getBytes(
                        StandardCharsets.UTF_8
                )
        );
    }

    private static void requireUuid(UUID value) {

        if (value == null
                || NIL_UUID.equals(value)) {

            throw invalid();
        }
    }

    private static IllegalArgumentException invalid() {

        return new IllegalArgumentException(
                "Invalid worker log receipt"
        );
    }
}
