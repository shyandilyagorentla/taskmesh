package com.taskmesh.common.execution;

import com.taskmesh.common.domain.ExecutionStatus;

import org.junit.jupiter.api.Test;

import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

class HandlerExecutionOutcomeTest {

    @Test
    void shouldRepresentSuccessfulExecution() {

        var result = JobHandlerResult.success(
                Map.of("processed", 10)
        );

        var outcome =
                HandlerExecutionOutcome.success(result);

        assertTrue(outcome.successful());
        assertFalse(outcome.retryable());

        assertEquals(
                ExecutionStatus.SUCCEEDED,
                outcome.status()
        );

        assertEquals(result, outcome.result());

        assertNull(outcome.errorCode());
        assertNull(outcome.errorMessage());
    }

    @Test
    void shouldPreserveEveryFailureClassification() {

        for (var code : JobHandlerException.Code.values()) {

            var outcome =
                    HandlerExecutionOutcome.failure(
                            code,
                            "Controlled failure"
                    );

            assertFalse(outcome.successful());

            assertNull(outcome.result());

            assertEquals(code, outcome.errorCode());

            assertEquals(
                    code.isRetryable(),
                    outcome.retryable()
            );

            ExecutionStatus expected = switch (code) {

                case TIMED_OUT ->
                        ExecutionStatus.TIMED_OUT;

                case CANCELLED ->
                        ExecutionStatus.CANCELLED;

                default ->
                        ExecutionStatus.FAILED;
            };

            assertEquals(expected, outcome.status());
        }
    }

    @Test
    void shouldSanitizeHandlerExceptionMessages() {

        String sensitive =
                "internal-sensitive-test-information";

        for (var code : JobHandlerException.Code.values()) {

            var exception = new JobHandlerException(
                    code,
                    sensitive
            );

            var outcome =
                    HandlerExecutionOutcome.classify(
                            exception
                    );

            assertEquals(code, outcome.errorCode());

            assertFalse(
                    outcome.errorMessage()
                            .contains(sensitive)
            );

            assertFalse(
                    outcome.errorMessage().isBlank()
            );

            assertEquals(
                    code.isRetryable(),
                    outcome.retryable()
            );
        }
    }

    @Test
    void shouldRejectSuccessfulOutcomeContainingAnError() {

        var result = JobHandlerResult.success(
                Map.of()
        );

        assertThrows(
                IllegalArgumentException.class,
                () -> new HandlerExecutionOutcome(
                        result,
                        JobHandlerException.Code.PERMANENT_FAILURE,
                        "Unexpected error"
                )
        );

        assertThrows(
                IllegalArgumentException.class,
                () -> new HandlerExecutionOutcome(
                        result,
                        null,
                        "Unexpected error"
                )
        );
    }

    @Test
    void shouldRejectInvalidFailureMessages() {

        var code =
                JobHandlerException.Code.PERMANENT_FAILURE;

        assertThrows(
                IllegalArgumentException.class,
                () -> HandlerExecutionOutcome.failure(
                        code,
                        ""
                )
        );

        assertThrows(
                IllegalArgumentException.class,
                () -> HandlerExecutionOutcome.failure(
                        code,
                        " "
                )
        );

        assertThrows(
                IllegalArgumentException.class,
                () -> HandlerExecutionOutcome.failure(
                        code,
                        "a".repeat(4001)
                )
        );

        assertDoesNotThrow(
                () -> HandlerExecutionOutcome.failure(
                        code,
                        "a".repeat(4000)
                )
        );
    }

    @Test
    void shouldRejectMissingOutcomeComponents() {

        assertThrows(
                NullPointerException.class,
                () -> HandlerExecutionOutcome.success(null)
        );

        assertThrows(
                NullPointerException.class,
                () -> HandlerExecutionOutcome.failure(
                        null,
                        "Failure"
                )
        );

        assertThrows(
                NullPointerException.class,
                () -> HandlerExecutionOutcome.failure(
                        JobHandlerException.Code.CANCELLED,
                        null
                )
        );
    }
}
