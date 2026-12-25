package com.taskmesh.backend.execution;

import com.taskmesh.common.domain.RetryStrategy;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import static org.junit.jupiter.api.Assertions.*;

class ExecutionRetryDelayPolicyTest {

    @ParameterizedTest
    @CsvSource({
        "1, 5",
        "2, 5",
        "3, 5",
        "5, 5",
        "10, 5"
    })
    void shouldPreserveFixedDelay(
            int attempt,
            int expected
    ) {

        var configuration =
                ExecutionRetryConfiguration.fixed(
                        10,
                        5
                );

        assertEquals(
                expected,
                ExecutionRetryDelayPolicy.baseDelaySeconds(
                        configuration,
                        attempt
                )
        );
    }

    @ParameterizedTest
    @CsvSource({
        "1, 5",
        "2, 10",
        "3, 20",
        "4, 40",
        "5, 60",
        "6, 60",
        "10, 60"
    })
    void shouldCalculateBoundedExponentialDelay(
            int attempt,
            int expected
    ) {

        var configuration =
                new ExecutionRetryConfiguration(
                        RetryStrategy.EXPONENTIAL,
                        10,
                        5,
                        60,
                        0
                );

        assertEquals(
                expected,
                ExecutionRetryDelayPolicy.baseDelaySeconds(
                        configuration,
                        attempt
                )
        );
    }

    @ParameterizedTest
    @CsvSource({
        "1, 1, 10, 1",
        "1, 3600, 10, 512",
        "1000, 3600, 3, 3600",
        "1800, 3600, 2, 3600",
        "1801, 3600, 2, 3600",
        "3599, 3600, 2, 3600",
        "3600, 3600, 1, 3600",
        "3600, 3600, 10, 3600",
        "7, 45, 4, 45"
    })
    void shouldRespectDelayBoundaries(
            int initial,
            int maximum,
            int attempt,
            int expected
    ) {

        var configuration =
                new ExecutionRetryConfiguration(
                        RetryStrategy.EXPONENTIAL,
                        10,
                        initial,
                        maximum,
                        0
                );

        assertEquals(
                expected,
                ExecutionRetryDelayPolicy.baseDelaySeconds(
                        configuration,
                        attempt
                )
        );
    }

    @ParameterizedTest
    @CsvSource({
        "0, 1",
        "1, 2",
        "3, 4",
        "10, 11",
        "10, 2147483647"
    })
    void shouldRejectExhaustedRetryAllowance(
            int maxRetries,
            int attempt
    ) {

        for (RetryStrategy strategy :
                RetryStrategy.values()) {

            var configuration =
                    new ExecutionRetryConfiguration(
                            strategy,
                            maxRetries,
                            5,
                            60,
                            0
                    );

            assertThrows(
                    IllegalArgumentException.class,
                    () -> ExecutionRetryDelayPolicy
                            .baseDelaySeconds(
                                    configuration,
                                    attempt
                            )
            );
        }
    }

    @ParameterizedTest
    @CsvSource({
        "0",
        "-1",
        "-2147483648"
    })
    void shouldRejectInvalidAttemptNumber(
            int attempt
    ) {

        var configuration =
                ExecutionRetryConfiguration.fixed(
                        3,
                        5
                );

        assertThrows(
                IllegalArgumentException.class,
                () -> ExecutionRetryDelayPolicy
                        .baseDelaySeconds(
                                configuration,
                                attempt
                        )
        );
    }

    @Test
    void shouldRejectMissingConfiguration() {

        assertThrows(
                NullPointerException.class,
                () -> ExecutionRetryDelayPolicy
                        .baseDelaySeconds(
                                null,
                                1
                        )
        );
    }

    @Test
    void shouldRemainMonotonicAndBounded() {

        int verified = 0;

        for (int initial = 1;
             initial <= 3600;
             initial++) {

            var configuration =
                    new ExecutionRetryConfiguration(
                            RetryStrategy.EXPONENTIAL,
                            10,
                            initial,
                            3600,
                            0
                    );

            int previous = 0;

            for (int attempt = 1;
                 attempt <= 10;
                 attempt++) {

                int actual =
                        ExecutionRetryDelayPolicy
                                .baseDelaySeconds(
                                        configuration,
                                        attempt
                                );

                long expected = Math.min(
                        3600L,
                        (long) initial
                                * (1L << (attempt - 1))
                );

                assertEquals(expected, actual);

                assertTrue(actual >= previous);

                assertTrue(actual >= initial);

                assertTrue(actual <= 3600);

                previous = actual;

                verified++;
            }
        }

        assertEquals(36000, verified);
    }

    @Test
    void shouldCalculateBaseDelayIndependentlyOfJitter() {

        var withoutJitter =
                new ExecutionRetryConfiguration(
                        RetryStrategy.EXPONENTIAL,
                        10,
                        5,
                        60,
                        0
                );

        var withJitter =
                new ExecutionRetryConfiguration(
                        RetryStrategy.EXPONENTIAL,
                        10,
                        5,
                        60,
                        50
                );

        for (int attempt = 1;
             attempt <= 10;
             attempt++) {

            assertEquals(
                    ExecutionRetryDelayPolicy
                            .baseDelaySeconds(
                                    withoutJitter,
                                    attempt
                            ),
                    ExecutionRetryDelayPolicy
                            .baseDelaySeconds(
                                    withJitter,
                                    attempt
                            )
            );
        }
    }
}
