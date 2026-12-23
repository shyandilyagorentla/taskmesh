package com.taskmesh.common.worker;

import java.util.Objects;
import java.util.UUID;
import java.util.regex.Pattern;

public record WorkerPresenceSnapshot(
        String workerId,
        UUID workerInstanceId,
        long heartbeatSequence,
        int maxConcurrentJobs,
        int occupiedExecutionSlots,
        int pendingResultCapacity,
        int occupiedPendingResultSlots,
        boolean acceptingWork
) {

    public static final int MAX_EXECUTION_CAPACITY = 64;

    public static final int MAX_PENDING_RESULT_CAPACITY = 1024;

    private static final Pattern WORKER_ID_PATTERN =
            Pattern.compile(
                    "^[A-Za-z0-9][A-Za-z0-9._-]{0,99}$"
            );

    private static final UUID NIL_UUID = new UUID(0L, 0L);

    public WorkerPresenceSnapshot {

        Objects.requireNonNull(workerId, "workerId");

        Objects.requireNonNull(
                workerInstanceId,
                "workerInstanceId"
        );

        if (!WORKER_ID_PATTERN.matcher(workerId).matches()) {

            throw new IllegalArgumentException(
                    "Invalid worker identity"
            );
        }

        if (NIL_UUID.equals(workerInstanceId)) {

            throw new IllegalArgumentException(
                    "Invalid worker instance identity"
            );
        }

        if (heartbeatSequence <= 0) {

            throw new IllegalArgumentException(
                    "Heartbeat sequence must be positive"
            );
        }

        if (maxConcurrentJobs < 1
                || maxConcurrentJobs > MAX_EXECUTION_CAPACITY) {

            throw new IllegalArgumentException(
                    "Invalid execution capacity"
            );
        }

        if (occupiedExecutionSlots < 0
                || occupiedExecutionSlots > maxConcurrentJobs) {

            throw new IllegalArgumentException(
                    "Invalid occupied execution slots"
            );
        }

        if (pendingResultCapacity < 1
                || pendingResultCapacity
                        > MAX_PENDING_RESULT_CAPACITY) {

            throw new IllegalArgumentException(
                    "Invalid pending-result capacity"
            );
        }

        if (occupiedPendingResultSlots < 0
                || occupiedPendingResultSlots
                        > pendingResultCapacity) {

            throw new IllegalArgumentException(
                    "Invalid occupied pending-result slots"
            );
        }
    }

    public int freeExecutionSlots() {

        return maxConcurrentJobs - occupiedExecutionSlots;
    }

    public int freePendingResultSlots() {

        return pendingResultCapacity
                - occupiedPendingResultSlots;
    }

    public int availableExecutionSlots() {

        if (!acceptingWork) {

            return 0;
        }

        return Math.min(
                freeExecutionSlots(),
                freePendingResultSlots()
        );
    }

    public boolean hasAvailableCapacity() {

        return availableExecutionSlots() > 0;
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
}
