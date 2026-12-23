package com.taskmesh.backend.event;

import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.*;

class OutboxRetryPolicyTest {

    @Test
    void shouldApplyExponentialBackoff() {

        var actual = IntStream.rangeClosed(1, 10)
                .map(OutboxRetryPolicy::delaySeconds)
                .boxed()
                .toList();

        assertEquals(
                List.of(
                        2, 4, 8, 16, 32,
                        64, 128, 256, 300, 300
                ),
                actual
        );
    }

    @Test
    void shouldCapDelayWithoutOverflow() {

        for (int attempt = 9; attempt <= 100; attempt++) {

            assertEquals(
                    300,
                    OutboxRetryPolicy.delaySeconds(attempt)
            );
        }
    }

    @Test
    void shouldRejectInvalidAttemptNumbers() {

        for (int attempt : List.of(
                -1,
                0,
                101,
                Integer.MAX_VALUE
        )) {

            assertThrows(
                    IllegalArgumentException.class,
                    () -> OutboxRetryPolicy
                            .delaySeconds(attempt)
            );
        }
    }
}
