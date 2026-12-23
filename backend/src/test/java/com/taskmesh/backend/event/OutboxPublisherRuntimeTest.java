package com.taskmesh.backend.event;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static com.taskmesh.backend.event.OutboxClaimService.ClaimedEvent;
import static com.taskmesh.backend.event.OutboxKafkaPublisher.Result;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;
import static org.mockito.ArgumentMatchers.*;

class OutboxPublisherRuntimeTest {

    private OutboxClaimService claimService;
    private OutboxPublicationStateService publicationState;
    private OutboxKafkaPublisher publisher;

    @BeforeEach
    void initialize() {

        claimService = mock(OutboxClaimService.class);

        publicationState = mock(
                OutboxPublicationStateService.class
        );

        publisher = mock(OutboxKafkaPublisher.class);
    }

    private OutboxPublisherRuntime runtime(
            int workers,
            int batchSize,
            long shutdownGraceMs
    ) {

        // Long initial delay keeps tests deterministic.
        // Tests trigger polling explicitly.
        return new OutboxPublisherRuntime(
                claimService,
                publicationState,
                publisher,
                batchSize,
                workers,
                1000,
                60000,
                180,
                shutdownGraceMs
        );
    }

    private ClaimedEvent claim(
            long id,
            String publisherId
    ) {

        Instant now = Instant.now();

        return new ClaimedEvent(
                id,
                UUID.randomUUID(),
                UUID.randomUUID(),
                publisherId,
                now,
                now.plusSeconds(180),
                1,
                10
        );
    }

    private static void awaitIdle(
            OutboxPublisherRuntime runtime
    ) throws Exception {

        long deadline = System.nanoTime()
                + TimeUnit.SECONDS.toNanos(5);

        while (runtime.inFlight() != 0
                && System.nanoTime() < deadline) {

            Thread.sleep(10);
        }

        assertEquals(
                0,
                runtime.inFlight(),
                "Worker capacity must be released"
        );
    }

    @Test
    void shouldRejectInvalidRuntimeConfiguration() {

        assertThrows(
                IllegalArgumentException.class,
                () -> runtime(0, 25, 100)
        );

        assertThrows(
                IllegalArgumentException.class,
                () -> runtime(9, 25, 100)
        );

        assertThrows(
                IllegalArgumentException.class,
                () -> runtime(2, 0, 100)
        );

        assertThrows(
                IllegalArgumentException.class,
                () -> runtime(2, 101, 100)
        );

        assertThrows(
                IllegalArgumentException.class,
                () -> runtime(2, 25, -1)
        );

        assertThrows(
                IllegalArgumentException.class,
                () -> new OutboxPublisherRuntime(
                        claimService,
                        publicationState,
                        publisher,
                        25,
                        2,
                        1000,
                        1000,
                        145,
                        100
                )
        );
    }

    @Test
    void shouldNotPollBeforeStartupOrAfterShutdown() {

        try (var runtime = runtime(2, 25, 100)) {

            assertFalse(runtime.isRunning());

            runtime.pollOnce();

            verifyNoInteractions(
                    claimService,
                    publicationState,
                    publisher
            );

            runtime.start();

            assertTrue(runtime.isRunning());

            // Repeated startup must be harmless.
            runtime.start();

            runtime.stop();

            assertFalse(runtime.isRunning());

            runtime.pollOnce();

            verifyNoInteractions(
                    claimService,
                    publicationState,
                    publisher
            );
        }
    }

    @Test
    void shouldBoundConcurrentPublicationsAndContinueRecovery()
            throws Exception {

        AtomicInteger sequence = new AtomicInteger();

        AtomicInteger activePublications =
                new AtomicInteger();

        AtomicInteger maximumConcurrency =
                new AtomicInteger();

        CountDownLatch entered =
                new CountDownLatch(2);

        CountDownLatch release =
                new CountDownLatch(1);

        when(claimService.claim(
                anyString(),
                eq(1),
                eq(180)
        )).thenAnswer(invocation -> List.of(
                claim(
                        sequence.incrementAndGet(),
                        invocation.getArgument(0)
                )
        ));

        when(publisher.publish(
                any(ClaimedEvent.class)
        )).thenAnswer(invocation -> {

            int active =
                    activePublications.incrementAndGet();

            maximumConcurrency.accumulateAndGet(
                    active,
                    Math::max
            );

            entered.countDown();

            try {

                release.await(
                        5,
                        TimeUnit.SECONDS
                );

                return Result.PUBLISHED;

            } finally {

                activePublications.decrementAndGet();
            }
        });

        try (var runtime = runtime(2, 25, 100)) {

            runtime.start();

            try {

                runtime.pollOnce();

                assertTrue(
                        entered.await(
                                5,
                                TimeUnit.SECONDS
                        )
                );

                assertEquals(
                        2,
                        runtime.inFlight()
                );

                // Additional polls must not claim more
                // events while both workers are busy.
                runtime.pollOnce();
                runtime.pollOnce();

                verify(
                        claimService,
                        times(2)
                ).claim(
                        anyString(),
                        eq(1),
                        eq(180)
                );

                verify(
                        publicationState,
                        times(3)
                ).recoverExpiredClaims(25);

                assertEquals(
                        2,
                        maximumConcurrency.get()
                );

            } finally {

                release.countDown();
            }

            awaitIdle(runtime);
        }
    }

    @Test
    void shouldReleaseCapacityWhenNoEventsAreAvailable()
            throws Exception {

        when(claimService.claim(
                anyString(),
                eq(1),
                eq(180)
        )).thenReturn(List.of());

        try (var runtime = runtime(1, 25, 100)) {

            runtime.start();

            runtime.pollOnce();
            awaitIdle(runtime);

            runtime.pollOnce();
            awaitIdle(runtime);

            verify(
                    claimService,
                    times(2)
            ).claim(
                    anyString(),
                    eq(1),
                    eq(180)
            );

            verifyNoInteractions(publisher);
        }
    }

    @Test
    void shouldContinueAfterWorkerFailure()
            throws Exception {

        var event = claim(
                1L,
                "publisher-test"
        );

        when(claimService.claim(
                anyString(),
                eq(1),
                eq(180)
        )).thenReturn(List.of(event));

        when(publisher.publish(event))
                .thenThrow(
                        new IllegalStateException(
                                "Controlled worker failure"
                        )
                )
                .thenReturn(Result.PUBLISHED);

        try (var runtime = runtime(1, 25, 100)) {

            runtime.start();

            runtime.pollOnce();
            awaitIdle(runtime);

            assertTrue(runtime.isRunning());

            runtime.pollOnce();
            awaitIdle(runtime);

            verify(
                    publisher,
                    times(2)
            ).publish(event);
        }
    }

    @Test
    void shouldContinueAfterRecoveryFailure()
            throws Exception {

        when(publicationState.recoverExpiredClaims(25))
                .thenThrow(
                        new IllegalStateException(
                                "Controlled recovery failure"
                        )
                )
                .thenReturn(0);

        when(claimService.claim(
                anyString(),
                eq(1),
                eq(180)
        )).thenReturn(List.of());

        try (var runtime = runtime(1, 25, 100)) {

            runtime.start();

            runtime.pollOnce();

            verifyNoInteractions(claimService);

            runtime.pollOnce();
            awaitIdle(runtime);

            verify(claimService).claim(
                    anyString(),
                    eq(1),
                    eq(180)
            );

            assertTrue(runtime.isRunning());
        }
    }

    @Test
    void shouldInterruptUnfinishedPublicationDuringShutdown()
            throws Exception {

        CountDownLatch entered =
                new CountDownLatch(1);

        CountDownLatch interrupted =
                new CountDownLatch(1);

        CountDownLatch release =
                new CountDownLatch(1);

        var event = claim(
                1L,
                "publisher-test"
        );

        when(claimService.claim(
                anyString(),
                eq(1),
                eq(180)
        )).thenReturn(List.of(event));

        when(publisher.publish(event))
                .thenAnswer(invocation -> {

                    entered.countDown();

                    try {

                        release.await(
                                10,
                                TimeUnit.SECONDS
                        );

                        return Result.PUBLISHED;

                    } catch (InterruptedException exception) {

                        Thread.currentThread().interrupt();

                        interrupted.countDown();

                        return Result.INTERRUPTED;
                    }
                });

        try (var runtime = runtime(1, 25, 50)) {

            runtime.start();

            try {

                runtime.pollOnce();

                assertTrue(
                        entered.await(
                                5,
                                TimeUnit.SECONDS
                        )
                );

                runtime.stop();

                assertFalse(runtime.isRunning());

                assertTrue(
                        interrupted.await(
                                5,
                                TimeUnit.SECONDS
                        )
                );

                runtime.pollOnce();

                verify(claimService).claim(
                        anyString(),
                        eq(1),
                        eq(180)
                );

            } finally {

                release.countDown();
            }
        }
    }
}
