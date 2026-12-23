package com.taskmesh.common.execution;

import com.taskmesh.common.domain.JobType;
import com.taskmesh.common.domain.JobPriority;

import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

class WorkerExecutionGrantTest {

    private static final Instant START =
            Instant.parse("2026-12-23T00:00:00Z");

    private final UUID assignmentId =
            UUID.randomUUID();

    private final UUID executionId =
            UUID.randomUUID();

    private final UUID instanceId =
            UUID.randomUUID();

    private WorkerExecutionGrant grant() {

        return grant(
                assignmentId,
                executionId,
                instanceId,
                15L,
                21L,
                1,
                "worker-1",
                100L,
                4L,
                60,
                START.plusSeconds(120),
                Map.of("durationMs", 500)
        );
    }

    private WorkerExecutionGrant grant(
            UUID assignment,
            UUID execution,
            UUID instance,
            long jobId,
            long attemptId,
            int attempt,
            String workerId,
            long fencingToken,
            long version,
            int timeout,
            Instant leaseExpiry,
            Map<String, Object> payload
    ) {

        return new WorkerExecutionGrant(
                assignment,
                execution,
                jobId,
                attemptId,
                attempt,
                workerId,
                instance,
                fencingToken,
                version,
                JobType.SIMULATION,
                JobPriority.NORMAL,
                payload,
                timeout,
                START,
                leaseExpiry
        );
    }

    @Test
    void shouldPreserveExecutionAndOwnershipIdentity() {

        var grant = grant();

        assertEquals(
                assignmentId,
                grant.assignmentEventId()
        );

        assertEquals(
                executionId,
                grant.executionId()
        );

        assertEquals(15L, grant.jobId());
        assertEquals(21L, grant.attemptId());
        assertEquals(1, grant.attemptNumber());
        assertEquals(100L, grant.fencingToken());
        assertEquals(4L, grant.executionVersion());

        assertEquals(
                JobType.SIMULATION,
                grant.jobType()
        );

        assertEquals(
                JobPriority.NORMAL,
                grant.priority()
        );
    }

    @Test
    void shouldMatchOnlyCurrentWorkerIncarnation() {

        var grant = grant();

        assertTrue(
                grant.targets("worker-1", instanceId)
        );

        assertFalse(
                grant.targets("worker-2", instanceId)
        );

        assertFalse(
                grant.targets(
                        "worker-1",
                        UUID.randomUUID()
                )
        );

        assertFalse(
                grant.targets("worker-1", null)
        );
    }

    @Test
    void shouldDeeplySnapshotExecutionConfiguration() {

        var values = new ArrayList<>(
                List.of(10, 20)
        );

        var nested = new HashMap<String, Object>();

        nested.put("values", values);

        var payload = new HashMap<String, Object>();

        payload.put("configuration", nested);

        var grant = grant(
                assignmentId,
                executionId,
                instanceId,
                15L,
                21L,
                1,
                "worker-1",
                100L,
                4L,
                60,
                START.plusSeconds(120),
                payload
        );

        values.add(30);
        nested.put("changed", true);
        payload.clear();

        assertEquals(
                Map.of(
                        "configuration",
                        Map.of(
                                "values",
                                List.of(10, 20)
                        )
                ),
                grant.payload()
        );

        assertThrows(
                UnsupportedOperationException.class,
                () -> grant.payload().clear()
        );

        var stored = (Map<?, ?>)
                grant.payload().get("configuration");

        assertThrows(
                UnsupportedOperationException.class,
                stored::clear
        );

        var storedValues =
                (List<?>) stored.get("values");

        assertThrows(
                UnsupportedOperationException.class,
                storedValues::clear
        );
    }

    @Test
    void shouldRejectInvalidExecutionIdentifiers() {

        UUID nil = new UUID(0L, 0L);

        assertThrows(
                IllegalArgumentException.class,
                () -> grant(
                        nil, executionId, instanceId,
                        15L, 21L, 1, "worker-1",
                        100L, 4L, 60,
                        START.plusSeconds(120),
                        Map.of()
                )
        );

        assertThrows(
                IllegalArgumentException.class,
                () -> grant(
                        assignmentId, null, instanceId,
                        15L, 21L, 1, "worker-1",
                        100L, 4L, 60,
                        START.plusSeconds(120),
                        Map.of()
                )
        );

        assertThrows(
                IllegalArgumentException.class,
                () -> grant(
                        assignmentId, executionId, nil,
                        15L, 21L, 1, "worker-1",
                        100L, 4L, 60,
                        START.plusSeconds(120),
                        Map.of()
                )
        );
    }

    @Test
    void shouldRejectInvalidJobAndAttemptIdentity() {

        assertThrows(
                IllegalArgumentException.class,
                () -> grant(
                        assignmentId, executionId, instanceId,
                        0L, 21L, 1, "worker-1",
                        100L, 4L, 60,
                        START.plusSeconds(120),
                        Map.of()
                )
        );

        assertThrows(
                IllegalArgumentException.class,
                () -> grant(
                        assignmentId, executionId, instanceId,
                        15L, -1L, 1, "worker-1",
                        100L, 4L, 60,
                        START.plusSeconds(120),
                        Map.of()
                )
        );

        for (int attempt : List.of(0, -1, 12)) {

            assertThrows(
                    IllegalArgumentException.class,
                    () -> grant(
                            assignmentId, executionId, instanceId,
                            15L, 21L, attempt, "worker-1",
                            100L, 4L, 60,
                            START.plusSeconds(120),
                            Map.of()
                    )
            );
        }
    }

    @Test
    void shouldRejectInvalidFencingTokenAndVersion() {

        for (long token : List.of(0L, -1L)) {

            assertThrows(
                    IllegalArgumentException.class,
                    () -> grant(
                            assignmentId, executionId, instanceId,
                            15L, 21L, 1, "worker-1",
                            token, 4L, 60,
                            START.plusSeconds(120),
                            Map.of()
                    )
            );
        }

        assertThrows(
                IllegalArgumentException.class,
                () -> grant(
                        assignmentId, executionId, instanceId,
                        15L, 21L, 1, "worker-1",
                        100L, -1L, 60,
                        START.plusSeconds(120),
                        Map.of()
                )
        );
    }

    @Test
    void shouldRejectInvalidWorkerAndTimeoutConfiguration() {

        for (String worker : List.of(
                "",
                "worker 1",
                "../worker",
                "a".repeat(101)
        )) {

            assertThrows(
                    IllegalArgumentException.class,
                    () -> grant(
                            assignmentId, executionId, instanceId,
                            15L, 21L, 1, worker,
                            100L, 4L, 60,
                            START.plusSeconds(120),
                            Map.of()
                    )
            );
        }

        for (int timeout : List.of(0, -1, 86401)) {

            assertThrows(
                    IllegalArgumentException.class,
                    () -> grant(
                            assignmentId, executionId, instanceId,
                            15L, 21L, 1, "worker-1",
                            100L, 4L, timeout,
                            START.plusSeconds(120),
                            Map.of()
                    )
            );
        }
    }

    @Test
    void shouldRejectLeaseExpiryBeforeOrAtExecutionStart() {

        for (Instant expiry : List.of(
                START,
                START.minusSeconds(1)
        )) {

            assertThrows(
                    IllegalArgumentException.class,
                    () -> grant(
                            assignmentId, executionId, instanceId,
                            15L, 21L, 1, "worker-1",
                            100L, 4L, 60,
                            expiry,
                            Map.of()
                    )
            );
        }
    }

    @Test
    void shouldCalculateExecutionDeadlineAndRemainingBudget() {

        var grant = grant();

        assertEquals(
                START.plusSeconds(60),
                grant.executionDeadline()
        );

        assertEquals(
                grant.executionDeadline(),
                grant.effectiveDeadline()
        );

        assertTrue(
                grant.isWithinTimeBudget(START)
        );

        assertEquals(
                Duration.ofSeconds(45),
                grant.remainingBudget(
                        START.plusSeconds(15)
                )
        );

        assertFalse(
                grant.isWithinTimeBudget(
                        START.minusSeconds(1)
                )
        );

        assertFalse(
                grant.isWithinTimeBudget(
                        START.plusSeconds(60)
                )
        );

        assertEquals(
                Duration.ZERO,
                grant.remainingBudget(
                        START.plusSeconds(61)
                )
        );
    }

    @Test
    void shouldLimitExecutionBudgetToLeaseExpiry() {

        var grant = grant(
                assignmentId,
                executionId,
                instanceId,
                15L,
                21L,
                1,
                "worker-1",
                100L,
                4L,
                60,
                START.plusSeconds(20),
                Map.of()
        );

        assertEquals(
                START.plusSeconds(20),
                grant.effectiveDeadline()
        );

        assertEquals(
                Duration.ofSeconds(15),
                grant.remainingBudget(
                        START.plusSeconds(5)
                )
        );

        assertFalse(
                grant.isWithinTimeBudget(
                        START.plusSeconds(20)
                )
        );

        assertEquals(
                Duration.ZERO,
                grant.remainingBudget(
                        START.plusSeconds(21)
                )
        );
    }
}
