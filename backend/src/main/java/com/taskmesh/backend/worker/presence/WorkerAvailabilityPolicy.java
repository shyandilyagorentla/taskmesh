package com.taskmesh.backend.worker.presence;

import com.taskmesh.backend.entity.Worker;
import com.taskmesh.common.domain.JobType;
import com.taskmesh.common.domain.WorkerStatus;
import com.taskmesh.common.worker.WorkerPresenceSnapshot;

import java.util.Objects;
import java.util.Optional;

public final class WorkerAvailabilityPolicy {

    private WorkerAvailabilityPolicy() {}

    public enum Reason {

        AVAILABLE,

        INVALID_WORKER_STATUS,

        UNSUPPORTED_JOB_TYPE,

        INVALID_REGISTERED_CAPACITY,

        WORKER_NOT_FOUND,

        PRESENCE_LOOKUP_FAILED,

        PRESENCE_MISSING,

        INSTANCE_MISMATCH,

        CAPACITY_MISMATCH,

        ADMISSION_CLOSED,

        DATABASE_CAPACITY_EXHAUSTED,

        EXECUTION_CAPACITY_EXHAUSTED,

        RESULT_CAPACITY_EXHAUSTED
    }

    public record Decision(
            Reason reason,
            int availableSlots
    ) {

        public Decision {

            Objects.requireNonNull(reason);

            if (availableSlots < 0) {

                throw new IllegalArgumentException(
                        "Available slots cannot be negative"
                );
            }

            if ((reason == Reason.AVAILABLE)
                    != (availableSlots > 0)) {

                throw new IllegalArgumentException(
                        "Inconsistent availability decision"
                );
            }
        }

        public boolean available() {

            return reason == Reason.AVAILABLE;
        }
    }

    public static Decision evaluate(
            Worker worker,
            JobType jobType,
            Optional<WorkerPresenceSnapshot> presence
    ) {

        Objects.requireNonNull(worker);
        Objects.requireNonNull(jobType);
        Objects.requireNonNull(presence);

        WorkerStatus status = worker.getStatus();

        if (status != WorkerStatus.ONLINE
                && status != WorkerStatus.BUSY) {

            return unavailable(
                    Reason.INVALID_WORKER_STATUS
            );
        }

        if (!worker.supportsJobType(jobType)) {

            return unavailable(
                    Reason.UNSUPPORTED_JOB_TYPE
            );
        }

        int maximum = worker.getMaxConcurrentJobs();
        int active = worker.getActiveJobs();

        if (maximum < 1
                || maximum >
                    WorkerPresenceSnapshot.MAX_EXECUTION_CAPACITY
                || active < 0
                || active > maximum) {

            return unavailable(
                    Reason.INVALID_REGISTERED_CAPACITY
            );
        }

        if (presence.isEmpty()) {

            return unavailable(
                    Reason.PRESENCE_MISSING
            );
        }

        var snapshot = presence.get();

        if (!snapshot.targets(
                worker.getWorkerId(),
                worker.getInstanceId()
        )) {

            return unavailable(
                    Reason.INSTANCE_MISMATCH
            );
        }

        if (snapshot.maxConcurrentJobs() != maximum) {

            return unavailable(
                    Reason.CAPACITY_MISMATCH
            );
        }

        if (!snapshot.acceptingWork()) {

            return unavailable(
                    Reason.ADMISSION_CLOSED
            );
        }

        int databaseSlots = worker.getAvailableSlots();

        if (databaseSlots == 0) {

            return unavailable(
                    Reason.DATABASE_CAPACITY_EXHAUSTED
            );
        }

        if (snapshot.freeExecutionSlots() == 0) {

            return unavailable(
                    Reason.EXECUTION_CAPACITY_EXHAUSTED
            );
        }

        if (snapshot.freePendingResultSlots() == 0) {

            return unavailable(
                    Reason.RESULT_CAPACITY_EXHAUSTED
            );
        }

        int effectiveSlots = Math.min(
                databaseSlots,
                snapshot.availableExecutionSlots()
        );

        return new Decision(
                Reason.AVAILABLE,
                effectiveSlots
        );
    }

    private static Decision unavailable(
            Reason reason
    ) {

        return new Decision(reason, 0);
    }
}
