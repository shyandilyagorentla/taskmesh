package com.taskmesh.backend.execution;

import org.junit.jupiter.api.Test;

import org.springframework.transaction.support
        .TransactionSynchronizationManager;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

import static com.taskmesh.backend.execution
        .DistributedRuntimeBatchProcessor.Page;

class DistributedRuntimeBatchProcessorTest {

    private DistributedRuntimeBatchProcessor processor(

            int batchSize,

            int maxPages

    ) {

        return new DistributedRuntimeBatchProcessor(

                new DistributedRuntimeSettings(

                        batchSize,

                        25,

                        maxPages,

                        1000L,

                        3000L
                )
        );
    }

    @Test
    void shouldCompleteEmptyDiscoveryBatch() {

        var result = processor(3, 4).runBatch(

                limit -> List.<Integer>of(),

                candidate -> {

                    fail("No candidate should be processed");

                    return false;
                }
        );

        assertEquals(1, result.pages());

        assertEquals(0, result.discovered());

        assertEquals(0, result.applied());

        assertEquals(0, result.skipped());

        assertEquals(0, result.failed());

        assertTrue(result.sweepCompleted());

        assertFalse(result.degraded());
    }

    @Test
    void shouldDistinguishAppliedAndSkippedCandidates() {

        var result = processor(4, 3).runBatch(

                limit -> List.of(1, 2, 3, 4),

                candidate -> candidate % 2 == 0
        );

        assertEquals(4, result.discovered());

        assertEquals(2, result.applied());

        assertEquals(2, result.skipped());

        assertEquals(0, result.failed());

        assertFalse(result.degraded());

        assertTrue(result.sweepCompleted());
    }

    @Test
    void shouldContinueAfterIndividualCandidateFailure() {

        List<Integer> processed = new ArrayList<>();

        var result = processor(4, 3).runBatch(

                limit -> List.of(1, 2, 3, 4),

                candidate -> {

                    processed.add(candidate);

                    if (candidate == 2) {

                        throw new IllegalStateException(
                                "Controlled processing failure"
                        );
                    }

                    return candidate != 3;
                }
        );

        assertEquals(

                List.of(1, 2, 3, 4),

                processed
        );

        assertEquals(4, result.discovered());

        assertEquals(2, result.applied());

        assertEquals(1, result.skipped());

        assertEquals(1, result.failed());

        assertTrue(result.degraded());

        assertTrue(result.sweepCompleted());
    }

    @Test
    void shouldUseConfiguredBatchLimitExactlyOnce() {

        AtomicInteger calls = new AtomicInteger();

        var result = processor(2, 10).runBatch(

                limit -> {

                    assertEquals(2, limit);

                    calls.incrementAndGet();

                    return List.of(1, 2);
                },

                candidate -> true
        );

        assertEquals(1, calls.get());

        assertEquals(1, result.pages());

        assertEquals(2, result.applied());

        assertTrue(result.sweepCompleted());
    }

    @Test
    void shouldProcessPaginatedDiscoveryInOrder() {

        List<Integer> processed = new ArrayList<>();

        var result = processor(2, 4)

                .<Integer, String>run(

                        Optional.empty(),

                        (limit, cursor) -> {

                            assertEquals(2, limit);

                            if (cursor.isEmpty()) {

                                return new Page<>(

                                        List.of(1, 2),

                                        Optional.of("second")
                                );
                            }

                            assertEquals(

                                    "second",

                                    cursor.orElseThrow()
                            );

                            return new Page<>(

                                    List.of(3),

                                    Optional.empty()
                            );
                        },

                        candidate -> {

                            processed.add(candidate);

                            return true;
                        }
                );

        assertEquals(

                List.of(1, 2, 3),

                processed
        );

        assertEquals(2, result.pages());

        assertEquals(3, result.discovered());

        assertEquals(3, result.applied());

        assertTrue(result.sweepCompleted());
    }

    @Test
    void shouldEnforceMaximumPagesPerTick() {

        AtomicInteger calls = new AtomicInteger();

        var result = processor(2, 2)

                .<Integer, Integer>run(

                        Optional.empty(),

                        (limit, cursor) -> {

                            int page = calls.incrementAndGet();

                            return new Page<>(

                                    List.of(1, 2),

                                    Optional.of(page)
                            );
                        },

                        candidate -> true
                );

        assertEquals(2, calls.get());

        assertEquals(2, result.pages());

        assertEquals(4, result.discovered());

        assertEquals(4, result.applied());

        assertEquals(

                Optional.of(2),

                result.nextCursor()
        );

        assertFalse(result.sweepCompleted());

        assertFalse(result.degraded());
    }

    @Test
    void shouldResumeFromPreviousContinuationCursor() {

        var processor = processor(2, 1);

        var first = processor.<Integer, String>run(

                Optional.empty(),

                (limit, cursor) -> new Page<>(

                        List.of(1),

                        Optional.of("resume")
                ),

                candidate -> true
        );

        var second = processor.<Integer, String>run(

                first.nextCursor(),

                (limit, cursor) -> {

                    assertEquals(

                            Optional.of("resume"),

                            cursor
                    );

                    return new Page<>(

                            List.of(2),

                            Optional.empty()
                    );
                },

                candidate -> true
        );

        assertEquals(1, first.applied());

        assertEquals(1, second.applied());

        assertFalse(first.sweepCompleted());

        assertTrue(second.sweepCompleted());
    }

    @Test
    void shouldReportInitialDiscoveryFailure() {

        var result = processor(3, 4)

                .<Integer, String>run(

                        Optional.empty(),

                        (limit, cursor) -> {

                            throw new IllegalStateException(
                                    "Controlled discovery failure"
                            );
                        },

                        candidate -> {

                            fail("Unexpected candidate");

                            return false;
                        }
                );

        assertEquals(0, result.pages());

        assertEquals(0, result.discovered());

        assertEquals(0, result.failed());

        assertEquals(

                Optional.of("IllegalStateException"),

                result.discoveryFailure()
        );

        assertTrue(result.degraded());

        assertFalse(result.sweepCompleted());
    }

    @Test
    void shouldPreserveProgressWhenLaterDiscoveryFails() {

        var result = processor(3, 4)

                .<Integer, String>run(

                        Optional.empty(),

                        (limit, cursor) -> {

                            if (cursor.isPresent()) {

                                throw new IllegalStateException(
                                        "Controlled second page failure"
                                );
                            }

                            return new Page<>(

                                    List.of(1, 2),

                                    Optional.of("second")
                            );
                        },

                        candidate -> true
                );

        assertEquals(1, result.pages());

        assertEquals(2, result.applied());

        assertEquals(

                Optional.of("second"),

                result.nextCursor()
        );

        assertTrue(result.discoveryFailure().isPresent());

        assertTrue(result.degraded());

        assertFalse(result.sweepCompleted());
    }

    @Test
    void shouldRejectOversizedDiscoveryPage() {

        var result = processor(2, 4).runBatch(

                limit -> List.of(1, 2, 3),

                candidate -> {

                    fail("Oversized page must not be processed");

                    return false;
                }
        );

        assertEquals(0, result.pages());

        assertEquals(0, result.discovered());

        assertTrue(result.discoveryFailure().isPresent());

        assertTrue(result.degraded());
    }

    @Test
    void shouldRejectRepeatedContinuationCursor() {

        var result = processor(2, 4)

                .<Integer, String>run(

                        Optional.of("same"),

                        (limit, cursor) -> new Page<>(

                                List.of(1),

                                Optional.of("same")
                        ),

                        candidate -> {

                            fail("Repeated page must not be processed");

                            return false;
                        }
                );

        assertEquals(0, result.pages());

        assertEquals(

                Optional.of("same"),

                result.nextCursor()
        );

        assertTrue(result.discoveryFailure().isPresent());
    }

    @Test
    void shouldDetectCursorCycleWithinProcessingBudget() {

        List<Integer> processed = new ArrayList<>();

        var result = processor(2, 10)

                .<Integer, String>run(

                        Optional.of("a"),

                        (limit, cursor) -> {

                            if (cursor.orElseThrow().equals("a")) {

                                return new Page<>(

                                        List.of(1),

                                        Optional.of("b")
                                );
                            }

                            return new Page<>(

                                    List.of(2),

                                    Optional.of("a")
                            );
                        },

                        candidate -> {

                            processed.add(candidate);

                            return true;
                        }
                );

        assertEquals(List.of(1), processed);

        assertEquals(1, result.pages());

        assertEquals(1, result.applied());

        assertEquals(

                Optional.of("b"),

                result.nextCursor()
        );

        assertTrue(result.discoveryFailure().isPresent());
    }

    @Test
    void shouldRejectEmptyPageWithContinuationCursor() {

        var result = processor(2, 4)

                .<Integer, String>run(

                        Optional.empty(),

                        (limit, cursor) -> new Page<>(

                                List.of(),

                                Optional.of("invalid")
                        ),

                        candidate -> true
                );

        assertEquals(0, result.pages());

        assertEquals(0, result.discovered());

        assertTrue(result.discoveryFailure().isPresent());
    }

    @Test
    void shouldRejectEnclosingTransaction() {

        boolean previous =
                TransactionSynchronizationManager
                        .isActualTransactionActive();

        TransactionSynchronizationManager
                .setActualTransactionActive(true);

        try {

            var exception = assertThrows(

                    IllegalStateException.class,

                    () -> processor(2, 4).runBatch(

                            limit -> {

                                fail("Discovery must not start");

                                return List.of(1);
                            },

                            candidate -> true
                    )
            );

            assertEquals(

                    "Runtime batch processing must not "
                            + "run inside an enclosing transaction",

                    exception.getMessage()
            );

        } finally {

            TransactionSynchronizationManager
                    .setActualTransactionActive(previous);
        }
    }

    @Test
    void shouldNotSuppressFatalJvmErrors() {

        assertThrows(

                AssertionError.class,

                () -> processor(2, 4).runBatch(

                        limit -> List.of(1),

                        candidate -> {

                            throw new AssertionError(
                                    "Controlled fatal error"
                            );
                        }
                )
        );
    }

    @Test
    void shouldDefensivelyCopyDiscoveryCandidates() {

        List<Integer> original =
                new ArrayList<>(List.of(1, 2));

        var page = new Page<Integer, String>(

                original,

                Optional.empty()
        );

        original.add(3);

        assertEquals(

                List.of(1, 2),

                page.candidates()
        );

        assertThrows(

                UnsupportedOperationException.class,

                () -> page.candidates().add(4)
        );
    }
}
