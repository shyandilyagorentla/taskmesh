package com.taskmesh.backend.execution;

import com.taskmesh.backend.entity.JobExecution;

import com.taskmesh.common.domain.ExecutionEngine;
import com.taskmesh.common.domain.ExecutionStatus;

import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

import static com.taskmesh.backend.execution
        .ManualRetryPolicy.Decision.*;

class ManualRetryPolicyTest {

    private static final Instant NOW =
            Instant.parse("2026-12-26T06:00:00Z");

    private JobExecution fixture(
            ExecutionStatus status,
            ExecutionEngine engine
    ) {

        JobExecution execution =
                mock(JobExecution.class);

        when(execution.getStatus())
                .thenReturn(status);

        when(execution.getExecutionEngine())
                .thenReturn(engine);

        when(execution.getAttemptCount())
                .thenReturn(1);

        when(execution.getMaxRetries())
                .thenReturn(3);

        when(execution.getStartedAt())
                .thenReturn(
                        NOW.minusSeconds(60)
                );

        when(execution.getAvailableAt())
                .thenReturn(
                        NOW.minusSeconds(30)
                );

        when(execution.getErrorMessage())
                .thenReturn(
                        status == ExecutionStatus.TIMED_OUT

                                ? "TIMED_OUT: Controlled timeout"

                                : "TRANSIENT_FAILURE: Controlled failure"
                );

        if (status == ExecutionStatus.RETRY_SCHEDULED) {

            when(execution.getNextRetryAt())
                    .thenReturn(NOW);

            when(execution.getAvailableAt())
                    .thenReturn(NOW);
        }

        return execution;
    }

    private JobExecution local(
            ExecutionStatus status
    ) {

        return fixture(
                status,
                ExecutionEngine.LOCAL
        );
    }

    @Test
    void shouldAcceptInitialExpectedVersionZero() {

        assertDoesNotThrow(
                () -> ManualRetryPolicy.validateRequest(
                        UUID.randomUUID(),

                        new ExecutionDtos
                                .ManualRetryRequest(0L)
                )
        );
    }

    @Test
    void shouldRejectInvalidRetryRequestIdentity() {

        var request =
                new ExecutionDtos.ManualRetryRequest(1L);

        for (UUID id : new UUID[]{
                null,
                new UUID(0L, 0L)
        }) {

            var rejected = assertThrows(
                    ExecutionApiException.class,

                    () -> ManualRetryPolicy.validateRequest(
                            id,
                            request
                    )
            );

            assertEquals(
                    "INVALID_EXECUTION_QUERY",
                    rejected.getErrorCode()
            );
        }
    }

    @Test
    void shouldRejectMissingOrNegativeExpectedVersion() {

        UUID executionId = UUID.randomUUID();

        for (Long version : new Long[]{
                null,
                -1L,
                Long.MIN_VALUE
        }) {

            var rejected = assertThrows(
                    ExecutionApiException.class,

                    () -> ManualRetryPolicy.validateRequest(
                            executionId,

                            new ExecutionDtos
                                    .ManualRetryRequest(
                                            version
                                    )
                    )
            );

            assertEquals(
                    "INVALID_EXECUTION_QUERY",
                    rejected.getErrorCode()
            );
        }

        assertThrows(
                ExecutionApiException.class,

                () -> ManualRetryPolicy.validateRequest(
                        executionId,
                        null
                )
        );
    }

    @Test
    void shouldScheduleRetryableLocalFailure() {

        var execution = local(
                ExecutionStatus.FAILED
        );

        assertEquals(
                SCHEDULE_RETRY,

                ManualRetryPolicy.evaluate(
                        execution,
                        NOW
                )
        );
    }

    @Test
    void shouldScheduleRetryableLocalTimeout() {

        assertEquals(
                SCHEDULE_RETRY,

                ManualRetryPolicy.evaluate(
                        local(ExecutionStatus.TIMED_OUT),
                        NOW
                )
        );
    }

    @Test
    void shouldPermitDistributedFailuresForAuthoritativeValidation() {

        for (var status : new ExecutionStatus[]{
                ExecutionStatus.FAILED,
                ExecutionStatus.TIMED_OUT
        }) {

            var execution = fixture(
                    status,
                    ExecutionEngine.DISTRIBUTED
            );

            when(execution.getErrorMessage())
                    .thenReturn(null);

            assertEquals(
                    SCHEDULE_RETRY,

                    ManualRetryPolicy.evaluate(
                            execution,
                            NOW
                    )
            );
        }
    }

    @Test
    void shouldRejectAllUnsupportedExecutionStates() {

        for (var status : ExecutionStatus.values()) {

            if (status == ExecutionStatus.FAILED

                    || status == ExecutionStatus.TIMED_OUT

                    || status ==
                        ExecutionStatus.RETRY_SCHEDULED) {

                continue;
            }

            assertEquals(
                    INELIGIBLE,

                    ManualRetryPolicy.evaluate(
                            local(status),
                            NOW
                    ),

                    status.name()
            );
        }
    }

    @Test
    void shouldRejectUnresolvedExecutionEngine() {

        var execution = fixture(
                ExecutionStatus.FAILED,
                null
        );

        assertEquals(
                INELIGIBLE,

                ManualRetryPolicy.evaluate(
                        execution,
                        NOW
                )
        );
    }

    @Test
    void shouldRejectExecutionsWithoutHistoricalAttempt() {

        var execution = local(
                ExecutionStatus.FAILED
        );

        when(execution.getAttemptCount())
                .thenReturn(0);

        assertEquals(
                INELIGIBLE,

                ManualRetryPolicy.evaluate(
                        execution,
                        NOW
                )
        );
    }

    @Test
    void shouldRejectExhaustedRetryBudget() {

        for (var status : new ExecutionStatus[]{
                ExecutionStatus.FAILED,
                ExecutionStatus.TIMED_OUT,
                ExecutionStatus.RETRY_SCHEDULED
        }) {

            var execution = local(status);

            when(execution.getAttemptCount())
                    .thenReturn(4);

            assertEquals(
                    INELIGIBLE,

                    ManualRetryPolicy.evaluate(
                            execution,
                            NOW
                    )
            );
        }
    }

    @Test
    void shouldPermitLastRemainingAttempt() {

        var execution = local(
                ExecutionStatus.FAILED
        );

        when(execution.getAttemptCount())
                .thenReturn(3);

        assertEquals(
                SCHEDULE_RETRY,

                ManualRetryPolicy.evaluate(
                        execution,
                        NOW
                )
        );
    }

    @Test
    void shouldRejectInvalidRetryConfiguration() {

        for (Integer maxRetries : new Integer[]{
                null,
                -1,
                11
        }) {

            var execution = local(
                    ExecutionStatus.FAILED
            );

            when(execution.getMaxRetries())
                    .thenReturn(maxRetries);

            assertEquals(
                    INELIGIBLE,

                    ManualRetryPolicy.evaluate(
                            execution,
                            NOW
                    )
            );
        }
    }

    @Test
    void shouldRejectTerminalOrCancellationMarkers() {

        var completed = local(
                ExecutionStatus.FAILED
        );

        when(completed.getCompletedAt())
                .thenReturn(NOW);

        var cancelled = local(
                ExecutionStatus.FAILED
        );

        when(cancelled.getCancellationRequestedAt())
                .thenReturn(NOW);

        var result = local(
                ExecutionStatus.FAILED
        );

        when(result.getResultPayload())
                .thenReturn(
                        Map.of("processed", true)
                );

        for (var execution : new JobExecution[]{
                completed,
                cancelled,
                result
        }) {

            assertEquals(
                    INELIGIBLE,

                    ManualRetryPolicy.evaluate(
                            execution,
                            NOW
                    )
            );
        }
    }

    @Test
    void shouldRejectMissingOrFutureAttemptStart() {

        for (Instant startedAt : new Instant[]{
                null,
                NOW.plusSeconds(1)
        }) {

            var execution = local(
                    ExecutionStatus.FAILED
            );

            when(execution.getStartedAt())
                    .thenReturn(startedAt);

            assertEquals(
                    INELIGIBLE,

                    ManualRetryPolicy.evaluate(
                            execution,
                            NOW
                    )
            );
        }
    }

    @Test
    void shouldRejectPermanentAndMalformedLocalFailures() {

        for (String error : new String[]{
                null,
                "PERMANENT_FAILURE: Failure",
                "INVALID_PAYLOAD: Failure",
                "HANDLER_NOT_FOUND: Failure",
                "TRANSIENT_FAILURE",
                "TIMED_OUT: Wrong status"
        }) {

            var execution = local(
                    ExecutionStatus.FAILED
            );

            when(execution.getErrorMessage())
                    .thenReturn(error);

            assertEquals(
                    INELIGIBLE,

                    ManualRetryPolicy.evaluate(
                            execution,
                            NOW
                    )
            );
        }
    }

    @Test
    void shouldPermitDueRetryForBothEngines() {

        for (var engine : new ExecutionEngine[]{
                ExecutionEngine.LOCAL,
                ExecutionEngine.DISTRIBUTED
        }) {

            var execution = fixture(
                    ExecutionStatus.RETRY_SCHEDULED,
                    engine
            );

            assertEquals(
                    REQUEUE_RETRY,

                    ManualRetryPolicy.evaluate(
                            execution,
                            NOW
                    )
            );

            assertEquals(
                    REQUEUE_RETRY,

                    ManualRetryPolicy.evaluate(
                            execution,
                            NOW.plusSeconds(1)
                    )
            );
        }
    }

    @Test
    void shouldRejectRetryBeforePersistedDueTime() {

        var execution = local(
                ExecutionStatus.RETRY_SCHEDULED
        );

        assertEquals(
                RETRY_NOT_DUE,

                ManualRetryPolicy.evaluate(
                        execution,
                        NOW.minusNanos(1000)
                )
        );
    }

    @Test
    void shouldRejectInconsistentRetryTimestamps() {

        var missing = local(
                ExecutionStatus.RETRY_SCHEDULED
        );

        when(missing.getNextRetryAt())
                .thenReturn(null);

        var mismatched = local(
                ExecutionStatus.RETRY_SCHEDULED
        );

        when(mismatched.getAvailableAt())
                .thenReturn(NOW.minusSeconds(1));

        var unexpected = local(
                ExecutionStatus.FAILED
        );

        when(unexpected.getNextRetryAt())
                .thenReturn(NOW);

        for (var execution : new JobExecution[]{
                missing,
                mismatched,
                unexpected
        }) {

            assertEquals(
                    INELIGIBLE,

                    ManualRetryPolicy.evaluate(
                            execution,
                            NOW
                    )
            );
        }
    }
}
