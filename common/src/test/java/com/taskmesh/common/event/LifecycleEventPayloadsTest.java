package com.taskmesh.common.event;

import com.taskmesh.common.domain.*;

import org.junit.jupiter.api.Test;

import java.time.Instant;

import java.util.Map;
import java.util.Set;
import java.util.UUID;

import static com.taskmesh.common.event.LifecycleEventPayloads.*;
import static org.junit.jupiter.api.Assertions.*;

class LifecycleEventPayloadsTest {

    private static final Instant START =
            Instant.parse("2030-01-01T10:00:00Z");

    private static final UUID EXECUTION_ID =
            UUID.fromString(
                    "7d58eb71-11e7-453c-8607-84906c84c948"
            );

    private ExecutionLifecycle execution(
            TriggerType trigger,
            Long scheduleId,
            ExecutionStatus status,
            int attempts,
            Instant completedAt
    ) {

        return new ExecutionLifecycle(
                EXECUTION_ID,
                10L,
                scheduleId,
                JobType.SIMULATION,
                JobPriority.HIGH,
                trigger,
                status,
                attempts,
                START,
                completedAt,
                3L
        );
    }

    @Test
    void shouldMapJobLifecycleToJsonCompatiblePayload() {

        var payload = new JobLifecycle(
                10L,
                JobType.SIMULATION,
                JobStatus.ACTIVE,
                JobPriority.HIGH,
                2L
        ).toPayload();

        assertEquals(
                Map.of(
                        "jobId", 10L,
                        "jobType", "SIMULATION",
                        "status", "ACTIVE",
                        "priority", "HIGH",
                        "version", 2L
                ),
                payload
        );
    }

    @Test
    void shouldRejectInvalidJobIdentityAndVersion() {

        assertThrows(
                IllegalArgumentException.class,
                () -> new JobLifecycle(
                        0L,
                        JobType.SIMULATION,
                        JobStatus.ACTIVE,
                        JobPriority.NORMAL,
                        0L
                )
        );

        assertThrows(
                IllegalArgumentException.class,
                () -> new JobLifecycle(
                        1L,
                        JobType.SIMULATION,
                        JobStatus.ACTIVE,
                        JobPriority.NORMAL,
                        -1L
                )
        );
    }

    @Test
    void shouldMapScheduleLifecycleToJsonCompatiblePayload() {

        var payload = new ScheduleLifecycle(
                1L,
                10L,
                ScheduleType.FIXED_RATE,
                ScheduleStatus.ACTIVE,
                2L,
                5L,
                START,
                3L
        ).toPayload();

        assertEquals(
                1L,
                payload.get("scheduleId")
        );

        assertEquals(
                10L,
                payload.get("jobId")
        );

        assertEquals(
                "FIXED_RATE",
                payload.get("scheduleType")
        );

        assertEquals(
                "ACTIVE",
                payload.get("status")
        );

        assertEquals(
                START.toString(),
                payload.get("nextRunAt")
        );

        assertEquals(
                2L,
                payload.get("totalRuns")
        );

        assertEquals(
                5L,
                payload.get("maxRuns")
        );
    }

    @Test
    void shouldPreserveOptionalScheduleFields() {

        var payload = new ScheduleLifecycle(
                1L,
                10L,
                ScheduleType.FIXED_DELAY,
                ScheduleStatus.ACTIVE,
                1L,
                null,
                null,
                3L
        ).toPayload();

        assertTrue(
                payload.containsKey("maxRuns")
        );

        assertTrue(
                payload.containsKey("nextRunAt")
        );

        assertNull(payload.get("maxRuns"));
        assertNull(payload.get("nextRunAt"));
    }

    @Test
    void shouldRejectInvalidScheduleRunCounts() {

        assertThrows(
                IllegalArgumentException.class,
                () -> new ScheduleLifecycle(
                        1L,
                        10L,
                        ScheduleType.FIXED_RATE,
                        ScheduleStatus.ACTIVE,
                        -1L,
                        5L,
                        START,
                        0L
                )
        );

        assertThrows(
                IllegalArgumentException.class,
                () -> new ScheduleLifecycle(
                        1L,
                        10L,
                        ScheduleType.FIXED_RATE,
                        ScheduleStatus.ACTIVE,
                        6L,
                        5L,
                        START,
                        0L
                )
        );
    }

    @Test
    void shouldRejectNextRunForInactiveSchedule() {

        for (ScheduleStatus status : Set.of(
                ScheduleStatus.PAUSED,
                ScheduleStatus.CANCELLED,
                ScheduleStatus.COMPLETED
        )) {

            assertThrows(
                    IllegalArgumentException.class,
                    () -> new ScheduleLifecycle(
                            1L,
                            10L,
                            ScheduleType.FIXED_DELAY,
                            status,
                            1L,
                            5L,
                            START,
                            1L
                    )
            );
        }
    }

    @Test
    void shouldMapExecutionIdentityAndStatus() {

        var payload = execution(
                TriggerType.MANUAL,
                null,
                ExecutionStatus.RUNNING,
                1,
                null
        ).toPayload();

        assertEquals(
                EXECUTION_ID.toString(),
                payload.get("executionId")
        );

        assertEquals(
                "MANUAL",
                payload.get("triggerType")
        );

        assertEquals(
                "RUNNING",
                payload.get("status")
        );

        assertEquals(
                1,
                payload.get("attemptCount")
        );

        assertNull(payload.get("scheduleId"));
        assertNull(payload.get("completedAt"));
    }

    @Test
    void shouldValidateTriggerAndScheduleConsistency() {

        assertThrows(
                IllegalArgumentException.class,
                () -> execution(
                        TriggerType.SCHEDULED,
                        null,
                        ExecutionStatus.SCHEDULED,
                        0,
                        null
                )
        );

        assertThrows(
                IllegalArgumentException.class,
                () -> execution(
                        TriggerType.MANUAL,
                        1L,
                        ExecutionStatus.SCHEDULED,
                        0,
                        null
                )
        );

        var scheduled = execution(
                TriggerType.SCHEDULED,
                1L,
                ExecutionStatus.SCHEDULED,
                0,
                null
        ).toPayload();

        assertEquals(
                1L,
                scheduled.get("scheduleId")
        );
    }

    @Test
    void shouldValidateExecutionAttemptBoundaries() {

        for (int attempt : new int[]{-1, 12}) {

            assertThrows(
                    IllegalArgumentException.class,
                    () -> execution(
                            TriggerType.MANUAL,
                            null,
                            ExecutionStatus.RUNNING,
                            attempt,
                            null
                    )
            );
        }
    }

    @Test
    void shouldRequireCompletionForTerminalExecutions() {

        for (ExecutionStatus status : Set.of(
                ExecutionStatus.SUCCEEDED,
                ExecutionStatus.CANCELLED,
                ExecutionStatus.DEAD_LETTER
        )) {

            assertThrows(
                    IllegalArgumentException.class,
                    () -> execution(
                            TriggerType.MANUAL,
                            null,
                            status,
                            1,
                            null
                    )
            );

            var completed = execution(
                    TriggerType.MANUAL,
                    null,
                    status,
                    1,
                    START.plusSeconds(1)
            ).toPayload();

            assertEquals(
                    START.plusSeconds(1).toString(),
                    completed.get("completedAt")
            );
        }

        assertThrows(
                IllegalArgumentException.class,
                () -> execution(
                        TriggerType.MANUAL,
                        null,
                        ExecutionStatus.SUCCEEDED,
                        1,
                        START.minusSeconds(1)
                )
        );
    }

    @Test
    void shouldRejectCompletionForNonterminalExecutions() {

        for (ExecutionStatus status : Set.of(
                ExecutionStatus.SCHEDULED,
                ExecutionStatus.QUEUED,
                ExecutionStatus.RUNNING,
                ExecutionStatus.FAILED,
                ExecutionStatus.TIMED_OUT,
                ExecutionStatus.RETRY_SCHEDULED
        )) {

            assertThrows(
                    IllegalArgumentException.class,
                    () -> execution(
                            TriggerType.MANUAL,
                            null,
                            status,
                            1,
                            START.plusSeconds(1)
                    )
            );
        }
    }

    @Test
    void shouldExposeOnlyImmutableApprovedLifecycleFields() {

        var payload = execution(
                TriggerType.MANUAL,
                null,
                ExecutionStatus.SUCCEEDED,
                1,
                START.plusSeconds(1)
        ).toPayload();

        assertEquals(
                Set.of(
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
                ),
                payload.keySet()
        );

        assertThrows(
                UnsupportedOperationException.class,
                payload::clear
        );

        assertFalse(payload.containsKey("password"));
        assertFalse(payload.containsKey("payload"));
        assertFalse(payload.containsKey("resultPayload"));
        assertFalse(payload.containsKey("errorMessage"));
    }
}
