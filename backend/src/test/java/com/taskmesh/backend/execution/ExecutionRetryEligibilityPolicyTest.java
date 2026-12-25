package com.taskmesh.backend.execution;

import com.taskmesh.common.execution.JobHandlerException.Code;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import static org.junit.jupiter.api.Assertions.*;

class ExecutionRetryEligibilityPolicyTest {

    @ParameterizedTest
    @CsvSource({
        "0, 0, 1, true, 1",
        "1, 0, 1, false, 0",
        "1, 1, 2, true, 1",
        "2, 1, 2, false, 0",
        "2, 2, 3, true, 1",
        "10, 10, 11, true, 1",
        "11, 10, 11, false, 0"
    })
    void shouldEnforceAttemptBudget(
            int attemptCount,
            int maxRetries,
            int maximumAttempts,
            boolean remaining,
            int remainingAttempts
    ) {

        assertEquals(
                maximumAttempts,
                ExecutionRetryEligibilityPolicy
                        .maximumAttempts(maxRetries)
        );

        assertEquals(
                remaining,
                ExecutionRetryEligibilityPolicy
                        .hasRemainingAttempts(
                                attemptCount,
                                maxRetries
                        )
        );

        assertEquals(
                remainingAttempts,
                ExecutionRetryEligibilityPolicy
                        .remainingAttempts(
                                attemptCount,
                                maxRetries
                        )
        );
    }

    @ParameterizedTest
    @CsvSource({
        "TRANSIENT_FAILURE, true",
        "TIMED_OUT, true",
        "PERMANENT_FAILURE, false",
        "INVALID_PAYLOAD, false",
        "HANDLER_NOT_FOUND, false",
        "CANCELLED, false"
    })
    void shouldRespectFailureClassification(
            Code code,
            boolean retryable
    ) {

        assertEquals(
                retryable,
                ExecutionRetryEligibilityPolicy.canRetry(
                        code,
                        1,
                        3
                )
        );

        assertFalse(
                ExecutionRetryEligibilityPolicy.canRetry(
                        code,
                        4,
                        3
                )
        );
    }

    @ParameterizedTest
    @CsvSource({
        "-1, 2",
        "1, -1",
        "1, 11",
        "1, 2147483647"
    })
    void shouldRejectInvalidRetryConfiguration(
            int attempts,
            int maxRetries
    ) {

        assertThrows(
                IllegalArgumentException.class,
                () -> ExecutionRetryEligibilityPolicy
                        .hasRemainingAttempts(
                                attempts,
                                maxRetries
                        )
        );
    }

    @Test
    void shouldRejectRetryBeforeFirstAttempt() {

        assertThrows(
                IllegalArgumentException.class,
                () -> ExecutionRetryEligibilityPolicy.canRetry(
                        Code.TRANSIENT_FAILURE,
                        0,
                        2
                )
        );
    }

    @Test
    void shouldRejectMissingFailureClassification() {

        assertThrows(
                NullPointerException.class,
                () -> ExecutionRetryEligibilityPolicy.canRetry(
                        null,
                        1,
                        2
                )
        );
    }
}
