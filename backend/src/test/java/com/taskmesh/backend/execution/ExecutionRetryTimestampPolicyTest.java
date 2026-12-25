package com.taskmesh.backend.execution;

import com.taskmesh.common.domain.RetryStrategy;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.time.Instant;
import java.time.Duration;
import java.time.temporal.ChronoUnit;

import static org.junit.jupiter.api.Assertions.*;

class ExecutionRetryTimestampPolicyTest {

    private static final Instant NOW =
            Instant.parse(
                    "2030-01-01T10:00:00.123456789Z"
            );

    @ParameterizedTest
    @CsvSource({
        "FIXED, 1, 5",
        "FIXED, 10, 5",
        "EXPONENTIAL, 1, 5",
        "EXPONENTIAL, 3, 20",
        "EXPONENTIAL, 10, 60"
    })
    void shouldCalculateDurableRetryTimestamp(
            RetryStrategy strategy,
            int attempt,
            int expectedDelay
    ) {

        var configuration =
                new ExecutionRetryConfiguration(
                        strategy,
                        10,
                        5,
                        60,
                        0
                );

        Instant expected =
                NOW.truncatedTo(ChronoUnit.MICROS)
                        .plusSeconds(expectedDelay);

        Instant actual =
                ExecutionRetryTimestampPolicy.nextRetryAt(
                        configuration,
                        attempt,
                        NOW
                );

        assertEquals(expected, actual);

        assertEquals(
                0,
                actual.getNano() % 1000
        );
    }

    @Test
    void shouldPersistTimestampWithinJitterBounds() {

        var configuration =
                new ExecutionRetryConfiguration(
                        RetryStrategy.EXPONENTIAL,
                        10,
                        10,
                        60,
                        50
                );

        Instant normalized =
                NOW.truncatedTo(ChronoUnit.MICROS);

        for (int iteration = 0;
             iteration < 1000;
             iteration++) {

            Instant actual =
                    ExecutionRetryTimestampPolicy.nextRetryAt(
                            configuration,
                            1,
                            NOW
                    );

            long delay = Duration.between(
                    normalized,
                    actual
            ).toSeconds();

            assertTrue(delay >= 10);

            assertTrue(delay <= 15);

            assertFalse(
                    ExecutionRetryTimestampPolicy.isDue(
                            actual,
                            actual,
                            normalized
                    )
            );
        }
    }

    @ParameterizedTest
    @CsvSource({
        "-1, -1, true",
        "0, 0, true",
        "1, 0, false",
        "0, 1, false",
        "-1, 1, false",
        "1, -1, false"
    })
    void shouldRequireBothTimestampsToBeDue(
            int retryOffset,
            int availableOffset,
            boolean expected
    ) {

        Instant reference =
                NOW.truncatedTo(ChronoUnit.MICROS);

        Instant retryAt =
                reference.plusSeconds(retryOffset);

        Instant availableAt =
                reference.plusSeconds(availableOffset);

        assertEquals(
                expected,
                ExecutionRetryTimestampPolicy.isDue(
                        retryAt,
                        availableAt,
                        reference
                )
        );
    }

    @Test
    void shouldRejectMissingPersistedTimestamps() {

        assertFalse(
                ExecutionRetryTimestampPolicy.isDue(
                        null,
                        NOW,
                        NOW
                )
        );

        assertFalse(
                ExecutionRetryTimestampPolicy.isDue(
                        NOW,
                        null,
                        NOW
                )
        );

        assertFalse(
                ExecutionRetryTimestampPolicy.isDue(
                        null,
                        null,
                        NOW
                )
        );
    }

    @Test
    void shouldRejectMissingConfigurationOrReferenceTime() {

        var configuration =
                ExecutionRetryConfiguration.fixed(
                        3,
                        5
                );

        assertThrows(
                NullPointerException.class,
                () -> ExecutionRetryTimestampPolicy.nextRetryAt(
                        null,
                        1,
                        NOW
                )
        );

        assertThrows(
                NullPointerException.class,
                () -> ExecutionRetryTimestampPolicy.nextRetryAt(
                        configuration,
                        1,
                        null
                )
        );

        assertThrows(
                NullPointerException.class,
                () -> ExecutionRetryTimestampPolicy.isDue(
                        NOW,
                        NOW,
                        null
                )
        );
    }

    @Test
    void shouldRejectExhaustedRetryAllowance() {

        var configuration =
                ExecutionRetryConfiguration.fixed(
                        2,
                        5
                );

        assertThrows(
                IllegalArgumentException.class,
                () -> ExecutionRetryTimestampPolicy.nextRetryAt(
                        configuration,
                        3,
                        NOW
                )
        );
    }
}
