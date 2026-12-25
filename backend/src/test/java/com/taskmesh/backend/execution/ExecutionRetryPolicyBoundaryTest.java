package com.taskmesh.backend.execution;

import com.taskmesh.common.execution.JobHandlerException.Code;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class ExecutionRetryPolicyBoundaryTest {

    @Test
    void shouldEnforceEverySupportedRetryBudget() {

        int verified = 0;

        for (int maxRetries = 0;
             maxRetries <= 10;
             maxRetries++) {

            for (int attempts = 1;
                 attempts <= 12;
                 attempts++) {

                for (Code code : Code.values()) {

                    boolean retryable = switch (code) {

                        case TRANSIENT_FAILURE, TIMED_OUT ->
                                true;

                        case INVALID_PAYLOAD,
                             HANDLER_NOT_FOUND,
                             PERMANENT_FAILURE,
                             CANCELLED ->
                                false;
                    };

                    boolean expected =
                            retryable
                            && attempts < maxRetries + 1;

                    assertEquals(
                            expected,
                            ExecutionRetryEligibilityPolicy
                                    .canRetry(
                                            code,
                                            attempts,
                                            maxRetries
                                    ),
                            "Code=" + code
                                    + ", attempts=" + attempts
                                    + ", maxRetries=" + maxRetries
                    );

                    verified++;
                }
            }
        }

        assertEquals(792, verified);
    }

    @Test
    void shouldConsumeExactlyOneAttemptPerBudgetStep() {

        for (int maxRetries = 0;
             maxRetries <= 10;
             maxRetries++) {

            int maximum = maxRetries + 1;

            for (int attempt = 0;
                 attempt <= maximum;
                 attempt++) {

                assertEquals(
                        maximum - attempt,
                        ExecutionRetryEligibilityPolicy
                                .remainingAttempts(
                                        attempt,
                                        maxRetries
                                )
                );

                assertEquals(
                        attempt < maximum,
                        ExecutionRetryEligibilityPolicy
                                .hasRemainingAttempts(
                                        attempt,
                                        maxRetries
                                )
                );
            }

            assertEquals(
                    0,
                    ExecutionRetryEligibilityPolicy
                            .remainingAttempts(
                                    maximum + 1,
                                    maxRetries
                            )
            );
        }
    }

    @Test
    void shouldFailClosedForExtremeAttemptCounts() {

        for (Code code : Code.values()) {

            assertFalse(
                    ExecutionRetryEligibilityPolicy.canRetry(
                            code,
                            Integer.MAX_VALUE,
                            10
                    )
            );
        }

        assertFalse(
                ExecutionRetryEligibilityPolicy
                        .hasRemainingAttempts(
                                Integer.MAX_VALUE,
                                10
                        )
        );

        assertEquals(
                0,
                ExecutionRetryEligibilityPolicy
                        .remainingAttempts(
                                Integer.MAX_VALUE,
                                10
                        )
        );

        assertThrows(
                IllegalArgumentException.class,
                () -> ExecutionRetryEligibilityPolicy
                        .remainingAttempts(
                                Integer.MIN_VALUE,
                                10
                        )
        );
    }

    @Test
    void shouldRejectInvalidBudgetsAcrossPublicMethods() {

        for (int invalid : new int[]{
                -1,
                11,
                Integer.MIN_VALUE,
                Integer.MAX_VALUE
        }) {

            assertThrows(
                    IllegalArgumentException.class,
                    () -> ExecutionRetryEligibilityPolicy
                            .maximumAttempts(invalid)
            );

            assertThrows(
                    IllegalArgumentException.class,
                    () -> ExecutionRetryEligibilityPolicy
                            .remainingAttempts(1, invalid)
            );

            assertThrows(
                    IllegalArgumentException.class,
                    () -> ExecutionRetryEligibilityPolicy
                            .hasRemainingAttempts(1, invalid)
            );

            assertThrows(
                    IllegalArgumentException.class,
                    () -> ExecutionRetryEligibilityPolicy
                            .canRetry(
                                    Code.TRANSIENT_FAILURE,
                                    1,
                                    invalid
                            )
            );
        }
    }
}
