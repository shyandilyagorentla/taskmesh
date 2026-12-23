package com.taskmesh.backend.worker.presence;

import com.taskmesh.backend.entity.Worker;
import com.taskmesh.common.domain.WorkerStatus;
import com.taskmesh.common.worker.WorkerPresenceSnapshot;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import static com.taskmesh.backend.worker.presence
        .WorkerPresenceReconciliationPolicy.Outcome.*;

import static org.junit.jupiter.api.Assertions.*;

class WorkerPresenceReconciliationPolicyTest {

    private static final String WORKER_ID =
            "reconciliation-worker";

    private static final UUID INSTANCE_ID =
            UUID.fromString(
                    "11111111-2222-4333-8444-555555555555"
            );

    private static final Instant NOW =
            Instant.parse("2026-12-23T12:00:00Z");

    private final WorkerPresenceRedisPolicy redisPolicy =
            new WorkerPresenceRedisPolicy(
                    "test-reconciliation"
            );

    private Worker worker;

    @BeforeEach
    void initialize() {

        worker = new Worker();

        worker.setWorkerId(WORKER_ID);
        worker.setInstanceId(INSTANCE_ID);

        worker.setStatus(WorkerStatus.ONLINE);

        worker.setMaxConcurrentJobs(4);
        worker.setActiveJobs(0);

        worker.setHeartbeatIntervalSeconds(10);

        worker.setRegisteredAt(
                NOW.minusSeconds(120)
        );

        worker.setLastHeartbeatAt(
                NOW.minusSeconds(5)
        );
    }

    private WorkerPresenceSnapshot snapshot(
            UUID instanceId,
            int capacity,
            boolean accepting
    ) {

        return new WorkerPresenceSnapshot(
                WORKER_ID,
                instanceId,
                1L,
                capacity,
                0,
                16,
                0,
                accepting
        );
    }

    private WorkerPresenceReconciliationPolicy.Outcome
    evaluate(WorkerPresenceSnapshot snapshot) {

        return WorkerPresenceReconciliationPolicy.evaluate(
                worker,

                new WorkerPresenceLookup.Observation(
                        WorkerPresenceLookup.Status.PRESENT,
                        Optional.of(snapshot)
                ),

                NOW,
                redisPolicy
        );
    }

    private WorkerPresenceReconciliationPolicy.Outcome
    evaluate(WorkerPresenceLookup.Status status) {

        return WorkerPresenceReconciliationPolicy.evaluate(
                worker,

                new WorkerPresenceLookup.Observation(
                        status,
                        Optional.empty()
                ),

                NOW,
                redisPolicy
        );
    }

    @Test
    void shouldRecognizeConsistentOnlineWorker() {

        assertEquals(
                CONSISTENT,
                evaluate(snapshot(INSTANCE_ID, 4, true))
        );
    }

    @Test
    void shouldRecognizeConsistentBusyWorker() {

        worker.setStatus(WorkerStatus.BUSY);
        worker.setActiveJobs(3);

        assertEquals(
                CONSISTENT,
                evaluate(snapshot(INSTANCE_ID, 4, true))
        );
    }

    @Test
    void shouldRecognizeDrainingWorkerWithClosedAdmission() {

        worker.setStatus(WorkerStatus.DRAINING);

        assertEquals(
                CONSISTENT,
                evaluate(snapshot(INSTANCE_ID, 4, false))
        );
    }

    @Test
    void shouldIgnoreNonMonitoredStatuses() {

        for (var status : List.of(
                WorkerStatus.REGISTERING,
                WorkerStatus.OFFLINE,
                WorkerStatus.UNHEALTHY
        )) {

            worker.setStatus(status);

            assertEquals(
                    NOT_MONITORED,
                    evaluate(WorkerPresenceLookup.Status.MISSING)
            );
        }
    }

    @Test
    void shouldClassifyMissingPresenceWithinGrace() {

        worker.setLastHeartbeatAt(
                NOW.minusSeconds(29)
        );

        assertEquals(
                MISSING_WITHIN_GRACE,
                evaluate(WorkerPresenceLookup.Status.MISSING)
        );
    }

    @Test
    void shouldClassifyMissingPresenceAtGraceBoundary() {

        worker.setLastHeartbeatAt(
                NOW.minusSeconds(30)
        );

        assertEquals(
                MISSING_BEYOND_GRACE,
                evaluate(WorkerPresenceLookup.Status.MISSING)
        );
    }

    @Test
    void shouldClassifyMissingPresenceBeyondGrace() {

        worker.setLastHeartbeatAt(
                NOW.minusSeconds(90)
        );

        assertEquals(
                MISSING_BEYOND_GRACE,
                evaluate(WorkerPresenceLookup.Status.MISSING)
        );
    }

    @Test
    void shouldUseRegistrationTimeWhenHeartbeatIsMissing() {

        worker.setLastHeartbeatAt(null);

        worker.setRegisteredAt(
                NOW.minusSeconds(10)
        );

        assertEquals(
                MISSING_WITHIN_GRACE,
                evaluate(WorkerPresenceLookup.Status.MISSING)
        );

        worker.setRegisteredAt(
                NOW.minusSeconds(31)
        );

        assertEquals(
                MISSING_BEYOND_GRACE,
                evaluate(WorkerPresenceLookup.Status.MISSING)
        );
    }

    @Test
    void shouldRespectMinimumPresenceTtl() {

        worker.setHeartbeatIntervalSeconds(1);

        worker.setLastHeartbeatAt(
                NOW.minusSeconds(4)
        );

        assertEquals(
                MISSING_WITHIN_GRACE,
                evaluate(WorkerPresenceLookup.Status.MISSING)
        );

        worker.setLastHeartbeatAt(
                NOW.minusSeconds(5)
        );

        assertEquals(
                MISSING_BEYOND_GRACE,
                evaluate(WorkerPresenceLookup.Status.MISSING)
        );
    }

    @Test
    void shouldDistinguishLookupFailureFromExpiredPresence() {

        worker.setLastHeartbeatAt(
                NOW.minusSeconds(100)
        );

        assertEquals(
                LOOKUP_FAILED,
                evaluate(
                        WorkerPresenceLookup.Status.LOOKUP_FAILED
                )
        );
    }

    @Test
    void shouldClassifyInvalidPresence() {

        assertEquals(
                INVALID_PRESENCE,
                evaluate(
                        WorkerPresenceLookup.Status.INVALID_PRESENCE
                )
        );
    }

    @Test
    void shouldRejectDifferentWorkerInstance() {

        assertEquals(
                INSTANCE_MISMATCH,

                evaluate(
                        snapshot(
                                UUID.randomUUID(),
                                4,
                                true
                        )
                )
        );
    }

    @Test
    void shouldRejectCapacityMismatch() {

        assertEquals(
                CAPACITY_MISMATCH,
                evaluate(snapshot(INSTANCE_ID, 8, true))
        );
    }

    @Test
    void shouldDetectDrainingAdmissionConflict() {

        worker.setStatus(WorkerStatus.DRAINING);

        assertEquals(
                ADMISSION_CONFLICT,
                evaluate(snapshot(INSTANCE_ID, 4, true))
        );
    }

    @Test
    void shouldRejectInvalidDurableCapacityAndInterval() {

        worker.setActiveJobs(5);

        assertEquals(
                INVALID_DURABLE_STATE,
                evaluate(snapshot(INSTANCE_ID, 4, true))
        );

        worker.setActiveJobs(0);

        worker.setMaxConcurrentJobs(0);

        assertEquals(
                INVALID_DURABLE_STATE,
                evaluate(snapshot(INSTANCE_ID, 4, true))
        );

        worker.setMaxConcurrentJobs(4);

        worker.setHeartbeatIntervalSeconds(301);

        assertEquals(
                INVALID_DURABLE_STATE,
                evaluate(snapshot(INSTANCE_ID, 4, true))
        );
    }

    @Test
    void shouldRejectInvalidDurableTimestamps() {

        worker.setLastHeartbeatAt(
                NOW.plusSeconds(1)
        );

        assertEquals(
                INVALID_DURABLE_STATE,
                evaluate(WorkerPresenceLookup.Status.MISSING)
        );

        worker.setLastHeartbeatAt(
                worker.getRegisteredAt().minusSeconds(1)
        );

        assertEquals(
                INVALID_DURABLE_STATE,
                evaluate(WorkerPresenceLookup.Status.MISSING)
        );

        worker.setLastHeartbeatAt(null);

        worker.setRegisteredAt(null);

        assertEquals(
                INVALID_DURABLE_STATE,
                evaluate(WorkerPresenceLookup.Status.MISSING)
        );
    }

    @Test
    void shouldNotMutateDurableWorkerState() {

        Instant originalHeartbeat =
                worker.getLastHeartbeatAt();

        worker.setActiveJobs(2);

        for (var status : List.of(
                WorkerPresenceLookup.Status.MISSING,
                WorkerPresenceLookup.Status.LOOKUP_FAILED,
                WorkerPresenceLookup.Status.INVALID_PRESENCE
        )) {

            evaluate(status);

            assertEquals(
                    WorkerStatus.ONLINE,
                    worker.getStatus()
            );

            assertEquals(2, worker.getActiveJobs());

            assertEquals(
                    INSTANCE_ID,
                    worker.getInstanceId()
            );

            assertEquals(
                    originalHeartbeat,
                    worker.getLastHeartbeatAt()
            );

            assertNull(worker.getDisconnectedAt());
        }
    }


    @Test
    void shouldRespectEverySupportedHeartbeatGraceBoundary() {

        worker.setRegisteredAt(
                NOW.minusSeconds(1000)
        );

        for (int interval = 1;
                interval <= 300;
                interval++) {

            worker.setHeartbeatIntervalSeconds(
                    interval
            );

            long expectedGrace =
                    Math.max(5L, interval * 3L);

            assertEquals(
                    expectedGrace,

                    redisPolicy.presenceTtl(interval)
                            .toSeconds(),

                    "Incorrect TTL for interval " + interval
            );

            // One nanosecond before expiration.
            worker.setLastHeartbeatAt(
                    NOW.minusSeconds(expectedGrace)
                            .plusNanos(1)
            );

            assertEquals(
                    MISSING_WITHIN_GRACE,

                    evaluate(
                            WorkerPresenceLookup.Status.MISSING
                    ),

                    "Before boundary: " + interval
            );

            // Exact expiration boundary.
            worker.setLastHeartbeatAt(
                    NOW.minusSeconds(expectedGrace)
            );

            assertEquals(
                    MISSING_BEYOND_GRACE,

                    evaluate(
                            WorkerPresenceLookup.Status.MISSING
                    ),

                    "Exact boundary: " + interval
            );

            // One nanosecond after expiration.
            worker.setLastHeartbeatAt(
                    NOW.minusSeconds(expectedGrace)
                            .minusNanos(1)
            );

            assertEquals(
                    MISSING_BEYOND_GRACE,

                    evaluate(
                            WorkerPresenceLookup.Status.MISSING
                    ),

                    "After boundary: " + interval
            );
        }
    }

}
