package com.taskmesh.worker.execution;

import com.taskmesh.common.worker.WorkerPresenceSnapshot;

import java.util.Objects;
import java.util.UUID;

public final class WorkerHeartbeatSnapshotFactory {

    private final String workerId;

    private final UUID instanceId;

    private final int maxConcurrentJobs;

    private final WorkerExecutionRuntime runtime;

    private long lastSequence;

    public WorkerHeartbeatSnapshotFactory(
            String workerId,
            UUID instanceId,
            int maxConcurrentJobs,
            WorkerExecutionRuntime runtime
    ) {

        this(
                workerId,
                instanceId,
                maxConcurrentJobs,
                runtime,
                0L
        );
    }

    WorkerHeartbeatSnapshotFactory(
            String workerId,
            UUID instanceId,
            int maxConcurrentJobs,
            WorkerExecutionRuntime runtime,
            long lastSequence
    ) {

        // Validate identity and configured capacity
        // using the shared presence contract.
        new WorkerPresenceSnapshot(
                workerId,
                instanceId,
                1L,
                maxConcurrentJobs,
                0,
                1,
                0,
                false
        );

        if (lastSequence < 0) {

            throw new IllegalArgumentException(
                    "Invalid initial heartbeat sequence"
            );
        }

        this.workerId = workerId;

        this.instanceId = instanceId;

        this.maxConcurrentJobs = maxConcurrentJobs;

        this.runtime = Objects.requireNonNull(runtime);

        this.lastSequence = lastSequence;
    }

    public synchronized WorkerPresenceSnapshot nextSnapshot() {

        long sequence = Math.incrementExact(lastSequence);

        var capacity = runtime.capacitySnapshot();

        var snapshot = new WorkerPresenceSnapshot(
                workerId,
                instanceId,
                sequence,
                maxConcurrentJobs,
                capacity.occupiedExecutionSlots(),
                capacity.pendingResultCapacity(),
                capacity.occupiedPendingResultSlots(),
                capacity.acceptingWork()
        );

        // Advance the sequence only after successful
        // measurement and snapshot validation.
        lastSequence = sequence;

        return snapshot;
    }

    void beginDrain() {

        runtime.beginDrain();
    }

    boolean isDrainCompleted() {

        return runtime.isDrainCompleted();
    }

    boolean tryCompleteDrain() {

        return runtime.tryCompleteDrain();
    }

    public synchronized long lastSequence() {

        return lastSequence;
    }
}
