package com.taskmesh.common.execution;

import com.taskmesh.common.domain.ExecutionStatus;
import com.taskmesh.common.domain.JobPriority;
import com.taskmesh.common.domain.JobType;

import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

class WorkerExecutionResultTest {

    private static final Instant START =
            Instant.parse("2026-12-23T00:00:00Z");

    private static final Instant FINISH =
            START.plusSeconds(5);

    private final UUID reportId =
            UUID.randomUUID();

    private final UUID assignmentId =
            UUID.randomUUID();

    private final UUID executionId =
            UUID.randomUUID();

    private final UUID instanceId =
            UUID.randomUUID();

    private WorkerExecutionGrant grant() {

        return new WorkerExecutionGrant(
                assignmentId,
                executionId,
                15L,
                21L,
                1,
                "worker-1",
                instanceId,
                100L,
                4L,
                JobType.SIMULATION,
                JobPriority.NORMAL,
                Map.of("durationMs", 500),
                60,
                START,
                START.plusSeconds(30)
        );
    }

    private HandlerExecutionOutcome success() {

        return HandlerExecutionOutcome.success(
                JobHandlerResult.success(
                        Map.of("completed", true)
                )
        );
    }

    private WorkerExecutionResult result() {

        return WorkerExecutionResult.fromGrant(
                reportId,
                grant(),
                FINISH,
                success()
        );
    }

    private WorkerExecutionResult raw(
            UUID report,
            UUID assignment,
            UUID execution,
            UUID instance,
            long jobId,
            long attemptId,
            int attemptNumber,
            String workerId,
            long fencingToken,
            long version
    ) {

        return new WorkerExecutionResult(
                report,
                assignment,
                execution,
                jobId,
                attemptId,
                attemptNumber,
                workerId,
                instance,
                fencingToken,
                version,
                START,
                FINISH,
                success()
        );
    }

    @Test
    void shouldPreserveAllGrantOwnershipInformation() {

        var grant = grant();

        var report = WorkerExecutionResult.fromGrant(
                reportId,
                grant,
                FINISH,
                success()
        );

        assertEquals(reportId, report.reportId());

        assertEquals(
                grant.assignmentEventId(),
                report.assignmentEventId()
        );

        assertEquals(
                grant.executionId(),
                report.executionId()
        );

        assertEquals(grant.jobId(), report.jobId());

        assertEquals(
                grant.attemptId(),
                report.attemptId()
        );

        assertEquals(
                grant.attemptNumber(),
                report.attemptNumber()
        );

        assertEquals(
                grant.workerId(),
                report.workerId()
        );

        assertEquals(
                grant.workerInstanceId(),
                report.workerInstanceId()
        );

        assertEquals(
                grant.fencingToken(),
                report.fencingToken()
        );

        assertEquals(
                grant.executionVersion(),
                report.executionVersion()
        );

        assertEquals(
                grant.startedAt(),
                report.startedAt()
        );

        assertEquals(FINISH, report.finishedAt());

        assertTrue(report.matchesGrant(grant));
    }

    @Test
    void shouldRepresentSuccessfulResult() {

        var report = result();

        assertTrue(report.successful());

        assertFalse(report.retryable());

        assertEquals(
                ExecutionStatus.SUCCEEDED,
                report.status()
        );

        assertEquals(
                Map.of("completed", true),
                report.outcome().result().output()
        );

        assertEquals(
                Duration.ofSeconds(5),
                report.elapsed()
        );
    }

    @Test
    void shouldPreserveEveryHandlerFailureClassification() {

        for (var code :
                JobHandlerException.Code.values()) {

            var outcome =
                    HandlerExecutionOutcome.classify(
                            new JobHandlerException(
                                    code,
                                    "Internal handler detail"
                            )
                    );

            var report =
                    WorkerExecutionResult.fromGrant(
                            reportId,
                            grant(),
                            FINISH,
                            outcome
                    );

            assertFalse(report.successful());

            assertEquals(
                    code,
                    report.outcome().errorCode()
            );

            assertEquals(
                    code.isRetryable(),
                    report.retryable()
            );

            ExecutionStatus expected = switch (code) {

                case TIMED_OUT ->
                        ExecutionStatus.TIMED_OUT;

                case CANCELLED ->
                        ExecutionStatus.CANCELLED;

                default ->
                        ExecutionStatus.FAILED;
            };

            assertEquals(expected, report.status());
        }
    }

    @Test
    void shouldPreserveStableReportIdentityAcrossRetries() {

        var first = result();

        var retry = result();

        assertEquals(first, retry);

        assertEquals(
                first.reportId(),
                retry.reportId()
        );

        var unrelatedReport =
                WorkerExecutionResult.fromGrant(
                        UUID.randomUUID(),
                        grant(),
                        FINISH,
                        success()
                );

        assertNotEquals(
                first.reportId(),
                unrelatedReport.reportId()
        );

        assertNotEquals(first, unrelatedReport);
    }

    @Test
    void shouldMatchOnlyCorrectWorkerIncarnation() {

        var report = result();

        assertTrue(
                report.belongsTo(
                        "worker-1",
                        instanceId
                )
        );

        assertFalse(
                report.belongsTo(
                        "worker-2",
                        instanceId
                )
        );

        assertFalse(
                report.belongsTo(
                        "worker-1",
                        UUID.randomUUID()
                )
        );

        assertFalse(
                report.belongsTo(
                        "worker-1",
                        null
                )
        );
    }

    @Test
    void shouldRejectMismatchedGrantOwnership() {

        var original = grant();

        var report = result();

        var newerAttempt = new WorkerExecutionGrant(
                original.assignmentEventId(),
                original.executionId(),
                original.jobId(),
                22L,
                2,
                original.workerId(),
                original.workerInstanceId(),
                101L,
                5L,
                original.jobType(),
                original.priority(),
                original.payload(),
                original.timeoutSeconds(),
                original.startedAt(),
                original.leaseExpiresAt()
        );

        assertTrue(report.matchesGrant(original));

        assertFalse(
                report.matchesGrant(newerAttempt)
        );

        assertFalse(report.matchesGrant(null));

        var staleToken = raw(
                reportId,
                assignmentId,
                executionId,
                instanceId,
                15L,
                21L,
                1,
                "worker-1",
                99L,
                4L
        );

        assertFalse(
                staleToken.matchesGrant(original)
        );

        var staleVersion = raw(
                reportId,
                assignmentId,
                executionId,
                instanceId,
                15L,
                21L,
                1,
                "worker-1",
                100L,
                3L
        );

        assertFalse(
                staleVersion.matchesGrant(original)
        );

        var differentInstance = raw(
                reportId,
                assignmentId,
                executionId,
                UUID.randomUUID(),
                15L,
                21L,
                1,
                "worker-1",
                100L,
                4L
        );

        assertFalse(
                differentInstance.matchesGrant(original)
        );
    }

    @Test
    void shouldRejectInvalidUuidIdentities() {

        UUID nil = new UUID(0L, 0L);

        assertThrows(
                IllegalArgumentException.class,
                () -> raw(
                        nil,
                        assignmentId,
                        executionId,
                        instanceId,
                        15L, 21L, 1,
                        "worker-1", 100L, 4L
                )
        );

        assertThrows(
                IllegalArgumentException.class,
                () -> raw(
                        reportId,
                        nil,
                        executionId,
                        instanceId,
                        15L, 21L, 1,
                        "worker-1", 100L, 4L
                )
        );

        assertThrows(
                IllegalArgumentException.class,
                () -> raw(
                        reportId,
                        assignmentId,
                        null,
                        instanceId,
                        15L, 21L, 1,
                        "worker-1", 100L, 4L
                )
        );

        assertThrows(
                IllegalArgumentException.class,
                () -> raw(
                        reportId,
                        assignmentId,
                        executionId,
                        nil,
                        15L, 21L, 1,
                        "worker-1", 100L, 4L
                )
        );
    }

    @Test
    void shouldRejectInvalidNumericAndWorkerIdentities() {

        List<long[]> invalid = List.of(

                new long[]{0, 21, 1, 100, 4},

                new long[]{15, 0, 1, 100, 4},

                new long[]{15, 21, 0, 100, 4},

                new long[]{15, 21, 12, 100, 4},

                new long[]{15, 21, 1, 0, 4},

                new long[]{15, 21, 1, 100, -1}
        );

        for (long[] fields : invalid) {

            assertThrows(
                    IllegalArgumentException.class,
                    () -> raw(
                            reportId,
                            assignmentId,
                            executionId,
                            instanceId,
                            fields[0],
                            fields[1],
                            (int) fields[2],
                            "worker-1",
                            fields[3],
                            fields[4]
                    )
            );
        }

        for (String worker : List.of(
                "",
                "worker 1",
                "../worker",
                "a".repeat(101)
        )) {

            assertThrows(
                    IllegalArgumentException.class,
                    () -> raw(
                            reportId,
                            assignmentId,
                            executionId,
                            instanceId,
                            15L, 21L, 1,
                            worker, 100L, 4L
                    )
            );
        }
    }

    @Test
    void shouldValidateResultTimestampsAndRequiredOutcome() {

        assertThrows(
                IllegalArgumentException.class,
                () -> WorkerExecutionResult.fromGrant(
                        reportId,
                        grant(),
                        START.minusSeconds(1),
                        success()
                )
        );

        assertThrows(
                NullPointerException.class,
                () -> WorkerExecutionResult.fromGrant(
                        reportId,
                        grant(),
                        null,
                        success()
                )
        );

        assertThrows(
                NullPointerException.class,
                () -> WorkerExecutionResult.fromGrant(
                        reportId,
                        grant(),
                        FINISH,
                        null
                )
        );

        var immediate =
                WorkerExecutionResult.fromGrant(
                        reportId,
                        grant(),
                        START,
                        success()
                );

        assertEquals(
                Duration.ZERO,
                immediate.elapsed()
        );

        // A late result remains representable.
        // Only the authoritative backend can decide
        // whether the result may be applied.
        var late = WorkerExecutionResult.fromGrant(
                reportId,
                grant(),
                START.plusSeconds(90),
                success()
        );

        assertEquals(
                Duration.ofSeconds(90),
                late.elapsed()
        );
    }

    @Test
    void shouldPreserveImmutableResultPayload() {

        var values = new ArrayList<>(
                List.of(10, 20)
        );

        var handlerResult =
                JobHandlerResult.success(
                        Map.of("values", values)
                );

        var outcome =
                HandlerExecutionOutcome.success(
                        handlerResult
                );

        var report = WorkerExecutionResult.fromGrant(
                reportId,
                grant(),
                FINISH,
                outcome
        );

        values.add(30);

        assertEquals(
                Map.of("values", List.of(10, 20)),
                report.outcome().result().output()
        );

        assertThrows(
                UnsupportedOperationException.class,
                () -> report.outcome()
                        .result()
                        .output()
                        .clear()
        );

        var storedValues = (List<?>)
                report.outcome()
                        .result()
                        .output()
                        .get("values");

        assertThrows(
                UnsupportedOperationException.class,
                storedValues::clear
        );
    }
}
