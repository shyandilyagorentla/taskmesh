package com.taskmesh.backend.execution;

import com.taskmesh.common.domain.*;

import com.taskmesh.common.execution.HandlerExecutionOutcome;
import com.taskmesh.common.execution.JobHandlerException;
import com.taskmesh.common.execution.JobHandlerResult;

import org.junit.jupiter.api.Test;

import org.mockito.ArgumentCaptor;

import java.time.Instant;

import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class LocalExecutionLogRecorderTest {

    private static final Instant START =
            Instant.parse("2026-12-27T12:00:00Z");

    private final UUID executionId =
            UUID.randomUUID();

    private final ExecutionLogService appendService =
            mock(ExecutionLogService.class);

    private final LocalExecutionLogRecorder recorder =
            new LocalExecutionLogRecorder(appendService);

    private ExecutionLifecycleService.ClaimedExecution claim(
            int attemptNumber
    ) {

        return new ExecutionLifecycleService.ClaimedExecution(

                10L,

                executionId,

                20L,

                JobType.SIMULATION,

                JobPriority.NORMAL,

                Map.of("input", "private-fixture-value"),

                30,

                attemptNumber,

                3,

                10,

                START,

                1L
        );
    }

    private ExecutionLogService.AppendRequest captured() {

        var captor = ArgumentCaptor.forClass(
                ExecutionLogService.AppendRequest.class
        );

        verify(appendService).append(
                captor.capture()
        );

        return captor.getValue();
    }

    private HandlerExecutionOutcome success() {

        return HandlerExecutionOutcome.success(

                JobHandlerResult.success(

                        Map.of(
                                "output",
                                "private-result-fixture"
                        )
                )
        );
    }

    @Test
    void shouldRecordStartedAttemptWithExecutionCorrelation() {

        recorder.recordStarted(claim(1));

        var request = captured();

        assertNotNull(request.logId());
        assertEquals(executionId, request.executionId());
        assertEquals(executionId, request.correlationId());
        assertNull(request.attemptId());

        assertEquals(LogLevel.INFO, request.level());

        assertEquals(
                "backend.local-executor",
                request.source()
        );

        assertEquals(
                "Local execution attempt started",
                request.message()
        );

        assertEquals(START, request.loggedAt());

        assertEquals(
                Map.of(
                        "engine", "LOCAL",
                        "jobId", 20L,
                        "jobType", "SIMULATION",
                        "attemptNumber", 1,
                        "event", "ATTEMPT_STARTED"
                ),
                request.context()
        );

        assertFalse(
                request.toString().contains(
                        "private-fixture-value"
                )
        );
    }

    @Test
    void shouldRecordSuccessfulOutcomeWithoutResultPayload() {

        recorder.recordCommittedOutcome(

                claim(1),

                success(),

                START.plusSeconds(2)
        );

        var request = captured();

        assertEquals(LogLevel.INFO, request.level());

        assertEquals(
                "ATTEMPT_OUTCOME_COMMITTED",
                request.context().get("event")
        );

        assertEquals(
                "SUCCEEDED",
                request.context().get("handlerOutcome")
        );

        assertFalse(
                request.context().containsKey("errorCode")
        );

        assertFalse(
                request.toString().contains(
                        "private-result-fixture"
                )
        );

        assertEquals(
                START.plusSeconds(2),
                request.loggedAt()
        );
    }

    @Test
    void shouldRecordFailureCodeWithoutRawErrorMessage() {

        recorder.recordCommittedOutcome(

                claim(1),

                HandlerExecutionOutcome.failure(

                        JobHandlerException.Code.PERMANENT_FAILURE,

                        "private-error-fixture"
                ),

                START.plusSeconds(2)
        );

        var request = captured();

        assertEquals(LogLevel.ERROR, request.level());

        assertEquals(
                "PERMANENT_FAILURE",
                request.context().get("errorCode")
        );

        assertFalse(
                request.toString().contains(
                        "private-error-fixture"
                )
        );
    }

    @Test
    void shouldUseWarningSeverityForTimeoutAndCancellation() {

        for (var code : new JobHandlerException.Code[]{

                JobHandlerException.Code.TIMED_OUT,

                JobHandlerException.Code.CANCELLED
        }) {

            recorder.recordCommittedOutcome(

                    claim(1),

                    HandlerExecutionOutcome.failure(
                            code,
                            "private-error-fixture"
                    ),

                    START.plusSeconds(2)
            );
        }

        var captor = ArgumentCaptor.forClass(
                ExecutionLogService.AppendRequest.class
        );

        verify(appendService, times(2))
                .append(captor.capture());

        var entries = captor.getAllValues();

        assertEquals(2, entries.size());

        assertEquals(
                "TIMED_OUT",
                entries.get(0).context().get("errorCode")
        );

        assertEquals(
                "CANCELLED",
                entries.get(1).context().get("errorCode")
        );

        for (var entry : entries) {

            assertEquals(LogLevel.WARN, entry.level());

            assertFalse(
                    entry.toString().contains(
                            "private-error-fixture"
                    )
            );
        }
    }

    @Test
    void shouldPreserveCorrelationAcrossDifferentAttempts() {

        recorder.recordStarted(claim(1));
        recorder.recordStarted(claim(2));

        var captor = ArgumentCaptor.forClass(
                ExecutionLogService.AppendRequest.class
        );

        verify(appendService, times(2))
                .append(captor.capture());

        var entries = captor.getAllValues();

        assertEquals(
                entries.get(0).correlationId(),
                entries.get(1).correlationId()
        );

        assertNotEquals(
                entries.get(0).logId(),
                entries.get(1).logId()
        );

        assertEquals(
                1,
                entries.get(0).context().get("attemptNumber")
        );

        assertEquals(
                2,
                entries.get(1).context().get("attemptNumber")
        );
    }

    @Test
    void shouldPreventOutcomeTimestampBeforeAttemptStart() {

        recorder.recordCommittedOutcome(

                claim(1),

                success(),

                START.minusSeconds(10)
        );

        assertEquals(
                START,
                captured().loggedAt()
        );
    }

    @Test
    void shouldPropagatePersistenceFailureToOuterLoggingBoundary() {

        when(
                appendService.append(
                        any(ExecutionLogService.AppendRequest.class)
                )
        ).thenThrow(
                new IllegalStateException("fixture failure")
        );

        assertThrows(

                IllegalStateException.class,

                () -> recorder.recordStarted(claim(1))
        );

        verify(appendService, times(1))
                .append(any());
    }
}
