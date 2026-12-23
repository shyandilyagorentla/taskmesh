package com.taskmesh.backend.event;

import org.junit.jupiter.api.Test;

import org.springframework.dao.TransientDataAccessResourceException;
import org.springframework.dao.RecoverableDataAccessException;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.transaction.CannotCreateTransactionException;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

class LifecycleConsumerRetryPolicyTest {

    @Test
    void shouldReturnSuccessfulResultWithoutRetry() {

        var delays = new ArrayList<Long>();

        var policy =
                new LifecycleConsumerRetryPolicy(
                        delays::add
                );

        AtomicInteger calls = new AtomicInteger();

        String result = policy.execute(() -> {

            calls.incrementAndGet();

            return "PROCESSED";
        });

        assertEquals("PROCESSED", result);
        assertEquals(1, calls.get());
        assertTrue(delays.isEmpty());
    }

    @Test
    void shouldRetryTransientFailuresWithExponentialBackoff() {

        var delays = new ArrayList<Long>();

        var policy =
                new LifecycleConsumerRetryPolicy(
                        delays::add
                );

        AtomicInteger calls = new AtomicInteger();

        String result = policy.execute(() -> {

            if (calls.incrementAndGet() <= 3) {

                throw new TransientDataAccessResourceException(
                        "Controlled database failure"
                );
            }

            return "PROCESSED";
        });

        assertEquals("PROCESSED", result);
        assertEquals(4, calls.get());

        assertEquals(
                List.of(250L, 500L, 1000L),
                delays
        );
    }

    @Test
    void shouldPropagateLastFailureAfterRetryExhaustion() {

        var delays = new ArrayList<Long>();

        var policy =
                new LifecycleConsumerRetryPolicy(
                        delays::add
                );

        AtomicInteger calls = new AtomicInteger();

        var failure =
                new TransientDataAccessResourceException(
                        "Persistent database failure"
                );

        assertSame(
                failure,
                assertThrows(
                        TransientDataAccessResourceException.class,
                        () -> policy.execute(() -> {

                            calls.incrementAndGet();

                            throw failure;
                        })
                )
        );

        assertEquals(4, calls.get());

        assertEquals(
                List.of(250L, 500L, 1000L),
                delays
        );
    }

    @Test
    void shouldNotRetryPermanentOrUnknownFailures() {

        var delays = new ArrayList<Long>();

        var policy =
                new LifecycleConsumerRetryPolicy(
                        delays::add
                );

        var failures = List.of(
                new IllegalArgumentException(
                        "Invalid event envelope"
                ),
                new IllegalStateException(
                        "Conflicting event identity"
                ),
                new DataIntegrityViolationException(
                        "Database integrity violation"
                ),
                new RuntimeException(
                        "Unknown failure"
                )
        );

        for (RuntimeException failure : failures) {

            AtomicInteger calls = new AtomicInteger();

            assertSame(
                    failure,
                    assertThrows(
                            RuntimeException.class,
                            () -> policy.execute(() -> {

                                calls.incrementAndGet();

                                throw failure;
                            })
                    )
            );

            assertEquals(1, calls.get());
        }

        assertTrue(delays.isEmpty());
    }

    @Test
    void shouldRecognizeRecoverableDatabaseFailures() {

        assertTrue(
                LifecycleConsumerRetryPolicy.isRetryable(
                        new RecoverableDataAccessException(
                                "Recoverable database failure"
                        )
                )
        );

        assertTrue(
                LifecycleConsumerRetryPolicy.isRetryable(
                        new DataAccessResourceFailureException(
                                "Database unavailable"
                        )
                )
        );

        assertTrue(
                LifecycleConsumerRetryPolicy.isRetryable(
                        new CannotCreateTransactionException(
                                "Cannot open transaction"
                        )
                )
        );

        assertFalse(
                LifecycleConsumerRetryPolicy.isRetryable(
                        new IllegalArgumentException(
                                "Invalid event"
                        )
                )
        );
    }

    @Test
    void shouldPreserveInterruptDuringRetryBackoff() {

        AtomicInteger calls = new AtomicInteger();

        var policy =
                new LifecycleConsumerRetryPolicy(
                        milliseconds -> {

                            throw new InterruptedException(
                                    "Controlled interruption"
                            );
                        }
                );

        try {

            var error = assertThrows(
                    IllegalStateException.class,
                    () -> policy.execute(() -> {

                        calls.incrementAndGet();

                        throw new TransientDataAccessResourceException(
                                "Temporary database failure"
                        );
                    })
            );

            assertInstanceOf(
                    InterruptedException.class,
                    error.getCause()
            );

            assertTrue(
                    Thread.currentThread().isInterrupted()
            );

            assertEquals(1, calls.get());

        } finally {

            Thread.interrupted();
        }
    }
}
