package com.taskmesh.backend.execution;

import com.taskmesh.common.domain.RetryStrategy;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import static org.junit.jupiter.api.Assertions.*;

class ExecutionRetryConfigurationTest {

    @ParameterizedTest
    @CsvSource({
        "FIXED, 0, 1, 3600, 0",
        "FIXED, 3, 10, 3600, 0",
        "FIXED, 10, 3600, 3600, 0",
        "EXPONENTIAL, 3, 5, 60, 0",
        "EXPONENTIAL, 5, 10, 300, 25",
        "EXPONENTIAL, 10, 1, 3600, 50"
    })
    void shouldAcceptValidConfiguration(
            RetryStrategy strategy,
            int maxRetries,
            int initialDelay,
            int maximumDelay,
            int jitter
    ) {

        var configuration =
                new ExecutionRetryConfiguration(
                        strategy,
                        maxRetries,
                        initialDelay,
                        maximumDelay,
                        jitter
                );

        assertEquals(
                strategy,
                configuration.strategy()
        );

        assertEquals(
                maxRetries,
                configuration.maxRetries()
        );

        assertEquals(
                initialDelay,
                configuration.initialDelaySeconds()
        );

        assertEquals(
                maximumDelay,
                configuration.maxDelaySeconds()
        );

        assertEquals(
                jitter,
                configuration.jitterPercent()
        );

        assertEquals(
                maxRetries + 1,
                configuration.maximumAttempts()
        );
    }

    @ParameterizedTest
    @CsvSource({
        "FIXED, -1, 10, 3600, 0",
        "FIXED, 11, 10, 3600, 0",
        "FIXED, 3, 0, 3600, 0",
        "FIXED, 3, 3601, 3600, 0",
        "EXPONENTIAL, 3, 10, 0, 0",
        "EXPONENTIAL, 3, 10, 3601, 0",
        "EXPONENTIAL, 3, 20, 10, 0",
        "EXPONENTIAL, 3, 10, 60, -1",
        "EXPONENTIAL, 3, 10, 60, 51",
        "FIXED, 3, 10, 3600, 10"
    })
    void shouldRejectInvalidConfiguration(
            RetryStrategy strategy,
            int maxRetries,
            int initialDelay,
            int maximumDelay,
            int jitter
    ) {

        assertThrows(
                IllegalArgumentException.class,
                () -> new ExecutionRetryConfiguration(
                        strategy,
                        maxRetries,
                        initialDelay,
                        maximumDelay,
                        jitter
                )
        );
    }

    @Test
    void shouldRejectMissingStrategy() {

        assertThrows(
                NullPointerException.class,
                () -> new ExecutionRetryConfiguration(
                        null,
                        3,
                        10,
                        60,
                        0
                )
        );
    }

    @Test
    void shouldPreserveLegacyFixedConfiguration() {

        var configuration =
                ExecutionRetryConfiguration.fixed(
                        3,
                        10
                );

        assertEquals(
                RetryStrategy.FIXED,
                configuration.strategy()
        );

        assertEquals(3, configuration.maxRetries());

        assertEquals(
                10,
                configuration.initialDelaySeconds()
        );

        assertEquals(
                3600,
                configuration.maxDelaySeconds()
        );

        assertEquals(0, configuration.jitterPercent());
    }

    @Test
    void shouldDelegateAttemptBudgetValidation() {

        var configuration =
                ExecutionRetryConfiguration.fixed(
                        2,
                        10
                );

        assertEquals(
                3,
                configuration.maximumAttempts()
        );

        assertTrue(
                configuration.hasRemainingAttempts(0)
        );

        assertTrue(
                configuration.hasRemainingAttempts(1)
        );

        assertTrue(
                configuration.hasRemainingAttempts(2)
        );

        assertFalse(
                configuration.hasRemainingAttempts(3)
        );

        assertFalse(
                configuration.hasRemainingAttempts(4)
        );

        assertThrows(
                IllegalArgumentException.class,
                () -> configuration.hasRemainingAttempts(-1)
        );
    }
}
