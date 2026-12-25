package com.taskmesh.backend.execution;

import com.taskmesh.common.domain.RetryStrategy;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import static org.junit.jupiter.api.Assertions.*;

class ExecutionRetryJitterPolicyTest {

    @ParameterizedTest
    @CsvSource({
        "5, 60, 20, 1, 5, 1",
        "5, 60, 25, 2, 10, 2",
        "5, 60, 50, 4, 40, 20",
        "5, 45, 50, 4, 40, 5",
        "5, 60, 50, 5, 60, 0",
        "1, 60, 50, 1, 1, 0",
        "5, 60, 0, 1, 5, 0",
        "3600, 3600, 50, 1, 3600, 0",
        "7, 45, 50, 3, 28, 14"
    })
    void shouldEnforceJitterBoundaries(
            int initialDelay,
            int maximumDelay,
            int jitterPercent,
            int attempt,
            int expectedBase,
            int expectedMaximumJitter
    ) {

        var configuration =
                new ExecutionRetryConfiguration(
                        RetryStrategy.EXPONENTIAL,
                        10,
                        initialDelay,
                        maximumDelay,
                        jitterPercent
                );

        int minimum =
                ExecutionRetryDelayPolicy.delaySeconds(
                        configuration,
                        attempt,
                        bound -> {

                            assertTrue(
                                    expectedMaximumJitter > 0
                            );

                            assertEquals(
                                    expectedMaximumJitter + 1,
                                    bound
                            );

                            return 0;
                        }
                );

        int maximum =
                ExecutionRetryDelayPolicy.delaySeconds(
                        configuration,
                        attempt,
                        bound -> {

                            assertTrue(
                                    expectedMaximumJitter > 0
                            );

                            assertEquals(
                                    expectedMaximumJitter + 1,
                                    bound
                            );

                            return bound - 1;
                        }
                );

        assertEquals(expectedBase, minimum);

        assertEquals(
                expectedBase + expectedMaximumJitter,
                maximum
        );

        assertTrue(maximum <= maximumDelay);
    }

    @ParameterizedTest
    @CsvSource({
        "1, 1",
        "5, 10",
        "10, 3600"
    })
    void shouldNeverRandomizeFixedDelay(
            int attempt,
            int delay
    ) {

        var configuration =
                ExecutionRetryConfiguration.fixed(
                        10,
                        delay
                );

        assertEquals(
                delay,
                ExecutionRetryDelayPolicy.delaySeconds(
                        configuration,
                        attempt,
                        bound -> {
                            fail("Randomness must not be invoked");
                            return 0;
                        }
                )
        );
    }

    @ParameterizedTest
    @CsvSource({
        "-1",
        "6"
    })
    void shouldRejectInvalidRandomnessResult(
            int invalid
    ) {

        var configuration =
                new ExecutionRetryConfiguration(
                        RetryStrategy.EXPONENTIAL,
                        10,
                        10,
                        60,
                        50
                );

        assertThrows(
                IllegalStateException.class,
                () -> ExecutionRetryDelayPolicy.delaySeconds(
                        configuration,
                        1,
                        bound -> invalid
                )
        );
    }

    @Test
    void shouldRejectMissingRandomnessSource() {

        var configuration =
                ExecutionRetryConfiguration.fixed(
                        3,
                        5
                );

        assertThrows(
                NullPointerException.class,
                () -> ExecutionRetryDelayPolicy.delaySeconds(
                        configuration,
                        1,
                        null
                )
        );
    }

    @Test
    void shouldRejectInvalidOrExhaustedAttempts() {

        var configuration =
                new ExecutionRetryConfiguration(
                        RetryStrategy.EXPONENTIAL,
                        2,
                        5,
                        60,
                        25
                );

        for (int attempt : new int[]{
                -1, 0, 3, Integer.MAX_VALUE
        }) {

            assertThrows(
                    IllegalArgumentException.class,
                    () -> ExecutionRetryDelayPolicy.delaySeconds(
                            configuration,
                            attempt,
                            bound -> {
                                fail("Invalid attempt requested randomness");
                                return 0;
                            }
                    )
            );
        }
    }

    @Test
    void shouldKeepProductionRandomnessWithinBounds() {

        var configuration =
                new ExecutionRetryConfiguration(
                        RetryStrategy.EXPONENTIAL,
                        10,
                        10,
                        60,
                        50
                );

        for (int iteration = 0;
             iteration < 1000;
             iteration++) {

            int actual =
                    ExecutionRetryDelayPolicy.delaySeconds(
                            configuration,
                            1
                    );

            assertTrue(actual >= 10);

            assertTrue(actual <= 15);
        }
    }

    @Test
    void shouldKeepJitterBoundedAcrossSupportedPolicies() {

        int verified = 0;

        for (int initial = 1;
             initial <= 3600;
             initial++) {

            for (int percent : new int[]{
                    0, 1, 10, 25, 50
            }) {

                var configuration =
                        new ExecutionRetryConfiguration(
                                RetryStrategy.EXPONENTIAL,
                                10,
                                initial,
                                3600,
                                percent
                        );

                for (int attempt = 1;
                     attempt <= 10;
                     attempt++) {

                    int base =
                            ExecutionRetryDelayPolicy
                                    .baseDelaySeconds(
                                            configuration,
                                            attempt
                                    );

                    int actual =
                            ExecutionRetryDelayPolicy
                                    .delaySeconds(
                                            configuration,
                                            attempt,
                                            bound -> bound - 1
                                    );

                    int expected = Math.min(
                            3600,
                            base + base * percent / 100
                    );

                    assertEquals(expected, actual);

                    assertTrue(actual >= base);

                    assertTrue(actual <= 3600);

                    verified++;
                }
            }
        }

        assertEquals(180000, verified);
    }
}
