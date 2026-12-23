package com.taskmesh.backend.worker.presence;

import com.taskmesh.backend.entity.Worker;
import com.taskmesh.common.domain.WorkerStatus;
import com.taskmesh.common.worker.WorkerPresenceSnapshot;

import java.time.Duration;
import java.time.Instant;
import java.util.Objects;

public final class WorkerPresenceReconciliationPolicy {

    private WorkerPresenceReconciliationPolicy() {}

    public enum Outcome {

        CONSISTENT,

        NOT_MONITORED,

        MISSING_WITHIN_GRACE,

        MISSING_BEYOND_GRACE,

        LOOKUP_FAILED,

        INVALID_PRESENCE,

        INSTANCE_MISMATCH,

        CAPACITY_MISMATCH,

        ADMISSION_CONFLICT,

        INVALID_DURABLE_STATE
    }

    public static boolean monitors(WorkerStatus status) {

        return status == WorkerStatus.ONLINE
                || status == WorkerStatus.BUSY
                || status == WorkerStatus.DRAINING;
    }

    public static Outcome evaluate(
            Worker worker,
            WorkerPresenceLookup.Observation observation,
            Instant referenceTime,
            WorkerPresenceRedisPolicy redisPolicy
    ) {

        Objects.requireNonNull(worker);
        Objects.requireNonNull(observation);
        Objects.requireNonNull(referenceTime);
        Objects.requireNonNull(redisPolicy);

        if (worker.getStatus() == null) {

            return Outcome.INVALID_DURABLE_STATE;
        }

        if (!monitors(worker.getStatus())) {

            return Outcome.NOT_MONITORED;
        }

        if (!validRegistration(worker)) {

            return Outcome.INVALID_DURABLE_STATE;
        }

        return switch (observation.status()) {

            case LOOKUP_FAILED ->
                    Outcome.LOOKUP_FAILED;

            case INVALID_PRESENCE ->
                    Outcome.INVALID_PRESENCE;

            case PRESENT -> evaluatePresent(
                    worker,
                    observation.snapshot().orElseThrow()
            );

            case MISSING -> evaluateMissing(
                    worker,
                    referenceTime,
                    redisPolicy
            );
        };
    }

    private static boolean validRegistration(
            Worker worker
    ) {

        int maximum = worker.getMaxConcurrentJobs();

        int active = worker.getActiveJobs();

        int heartbeatInterval =
                worker.getHeartbeatIntervalSeconds();

        return worker.getWorkerId() != null
                && !worker.getWorkerId().isBlank()
                && worker.getInstanceId() != null
                && maximum >= 1
                && maximum <= WorkerPresenceSnapshot
                        .MAX_EXECUTION_CAPACITY
                && active >= 0
                && active <= maximum
                && heartbeatInterval >=
                        WorkerPresenceRedisPolicy
                                .MIN_HEARTBEAT_INTERVAL
                && heartbeatInterval <=
                        WorkerPresenceRedisPolicy
                                .MAX_HEARTBEAT_INTERVAL;
    }

    private static Outcome evaluatePresent(
            Worker worker,
            WorkerPresenceSnapshot snapshot
    ) {

        if (!snapshot.targets(
                worker.getWorkerId(),
                worker.getInstanceId()
        )) {

            return Outcome.INSTANCE_MISMATCH;
        }

        if (snapshot.maxConcurrentJobs()
                != worker.getMaxConcurrentJobs()) {

            return Outcome.CAPACITY_MISMATCH;
        }

        if (worker.getStatus() == WorkerStatus.DRAINING
                && snapshot.acceptingWork()) {

            return Outcome.ADMISSION_CONFLICT;
        }

        return Outcome.CONSISTENT;
    }

    private static Outcome evaluateMissing(
            Worker worker,
            Instant referenceTime,
            WorkerPresenceRedisPolicy redisPolicy
    ) {

        Instant registeredAt = worker.getRegisteredAt();

        Instant lastHeartbeatAt =
                worker.getLastHeartbeatAt();

        if (registeredAt == null
                || registeredAt.isAfter(referenceTime)) {

            return Outcome.INVALID_DURABLE_STATE;
        }

        if (lastHeartbeatAt != null
                && (
                    lastHeartbeatAt.isBefore(registeredAt)
                    || lastHeartbeatAt.isAfter(referenceTime)
                )) {

            return Outcome.INVALID_DURABLE_STATE;
        }

        Instant baseline = lastHeartbeatAt == null
                ? registeredAt
                : lastHeartbeatAt;

        Duration elapsed = Duration.between(
                baseline,
                referenceTime
        );

        Duration grace = redisPolicy.presenceTtl(
                worker.getHeartbeatIntervalSeconds()
        );

        if (elapsed.compareTo(grace) < 0) {

            return Outcome.MISSING_WITHIN_GRACE;
        }

        return Outcome.MISSING_BEYOND_GRACE;
    }
}
