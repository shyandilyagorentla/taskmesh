package com.taskmesh.worker.execution;

import com.taskmesh.common.worker.WorkerPresenceSnapshot;

import org.junit.jupiter.api.*;

import java.time.Duration;

import java.util.List;
import java.util.UUID;

import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;
import static org.mockito.ArgumentMatchers.*;

import static com.taskmesh.worker.execution
        .WorkerHeartbeatHttpClient.Disposition.*;

import static com.taskmesh.worker.execution
        .WorkerHeartbeatHttpClient.FailureReason.*;

class WorkerHeartbeatRuntimeTest {

    private static final UUID INSTANCE_ID =
            UUID.randomUUID();

    private WorkerExecutionRuntime executionRuntime;

    private WorkerHeartbeatSnapshotFactory factory;

    private WorkerHeartbeatHttpClient client;

    private WorkerHeartbeatRuntime runtime;

    private final List<WorkerPresenceSnapshot> published =
            new CopyOnWriteArrayList<>();

    @BeforeEach
    void setup() {

        executionRuntime =
                mock(WorkerExecutionRuntime.class);

        when(executionRuntime.capacitySnapshot())
                .thenReturn(
                        new WorkerExecutionRuntime
                                .CapacitySnapshot(
                                        1,
                                        8,
                                        2,
                                        true
                                )
                );

        factory = new WorkerHeartbeatSnapshotFactory(
                "worker-1",
                INSTANCE_ID,
                4,
                executionRuntime
        );

        client = mock(
                WorkerHeartbeatHttpClient.class
        );

        doAnswer(invocation -> {

                    published.add(
                            invocation.getArgument(0)
                    );

                    return ACCEPTED;
                }).when(client).publish(any());
    }

    @AfterEach
    void cleanup() {

        if (runtime != null) {

            runtime.close();
        }
    }

    private void createRuntime(int interval) {

        runtime = new WorkerHeartbeatRuntime(
                factory,
                client,
                interval
        );
    }

    private static void awaitCondition(
            BooleanSupplier condition
    ) throws InterruptedException {

        long deadline = System.nanoTime()
                + TimeUnit.SECONDS.toNanos(5);

        while (!condition.getAsBoolean()
                && System.nanoTime() < deadline) {

            Thread.sleep(20);
        }

        assertTrue(
                condition.getAsBoolean(),
                "Heartbeat condition did not become true"
        );
    }

    private void awaitSuccesses(long expected)
            throws InterruptedException {

        awaitCondition(() ->
                runtime.statistics()
                        .successfulPublications() >= expected
        );
    }

    private static WorkerHeartbeatHttpClient
            .HeartbeatException outage() {

        return new WorkerHeartbeatHttpClient
                .HeartbeatException(
                        RETRIES_EXHAUSTED,
                        503
                );
    }


    @Test
    void shouldBeginDrainAndPublishClosedAdmission()
            throws Exception {

        var calls = new AtomicInteger();

        doAnswer(invocation -> {

            when(executionRuntime.capacitySnapshot())
                    .thenReturn(
                            new WorkerExecutionRuntime
                                    .CapacitySnapshot(
                                            1,
                                            8,
                                            2,
                                            false
                                    )
                    );

            return null;

        }).when(executionRuntime).beginDrain();

        doAnswer(invocation -> {

            published.add(
                    invocation.getArgument(0)
            );

            if (calls.incrementAndGet() == 1) {

                throw new WorkerHeartbeatHttpClient
                        .HeartbeatException(
                                WorkerHeartbeatHttpClient
                                        .FailureReason.DRAIN_REQUIRED,
                                409
                        );
            }

            return ACCEPTED;

        }).when(client).publish(any());

        createRuntime(1);

        runtime.start();

        awaitSuccesses(1);

        verify(executionRuntime, times(1))
                .beginDrain();

        assertTrue(
                published.getFirst()
                        .acceptingWork()
        );

        var acknowledged = published.get(1);

        assertFalse(
                acknowledged.acceptingWork()
        );

        assertEquals(
                2L,
                acknowledged.heartbeatSequence()
        );

        assertEquals(
                1,
                acknowledged.occupiedExecutionSlots()
        );

        assertEquals(
                2,
                acknowledged.occupiedPendingResultSlots()
        );

        assertEquals(
                1L,
                runtime.statistics().failedPublications()
        );

        assertTrue(runtime.isRunning());

        assertEquals(
                acknowledged.heartbeatSequence(),

                runtime.statistics()
                        .lastAcknowledgedSequence()
        );
    }

    @Test
    void shouldNotBeginDrainForOrdinaryHeartbeatConflict()
            throws Exception {

        var calls = new AtomicInteger();

        doAnswer(invocation -> {

            published.add(
                    invocation.getArgument(0)
            );

            if (calls.incrementAndGet() == 1) {

                throw new WorkerHeartbeatHttpClient
                        .HeartbeatException(
                                HTTP_REJECTED,
                                409
                        );
            }

            return ACCEPTED;

        }).when(client).publish(any());

        createRuntime(1);

        runtime.start();

        awaitSuccesses(1);

        verify(executionRuntime, never())
                .beginDrain();

        assertTrue(
                published.getFirst()
                        .acceptingWork()
        );

        assertTrue(
                published.get(1)
                        .acceptingWork()
        );

        assertEquals(
                1L,
                runtime.statistics().failedPublications()
        );
    }


    @Test
    void shouldStopPublishingAfterAcknowledgedDrainCompletion()
            throws Exception {

        var completed =
                new java.util.concurrent.atomic.AtomicBoolean();

        when(executionRuntime.isDrainCompleted())
                .thenAnswer(
                        invocation -> completed.get()
                );

        when(executionRuntime.capacitySnapshot())
                .thenReturn(
                        new WorkerExecutionRuntime
                                .CapacitySnapshot(
                                        0,
                                        8,
                                        0,
                                        false
                                )
                );

        when(executionRuntime.tryCompleteDrain())
                .thenAnswer(invocation -> {

                    completed.set(true);

                    return true;
                });

        createRuntime(1);

        runtime.start();

        awaitCondition(completed::get);

        assertEquals(
                1L,
                runtime.statistics()
                        .successfulPublications()
        );

        verify(executionRuntime, times(1))
                .tryCompleteDrain();

        assertEquals(1, published.size());

        assertFalse(
                published.getFirst().acceptingWork()
        );

        assertTrue(
                runtime.stop(Duration.ofSeconds(5))
        );

        // No final heartbeat after durable retirement.

        assertEquals(1, published.size());

        verify(client, times(1)).publish(any());
    }

    @Test
    void shouldPublishImmediatelyAndContinuePeriodically()
            throws Exception {

        createRuntime(1);

        runtime.start();

        assertTrue(runtime.isRunning());

        awaitSuccesses(2);

        assertEquals(
                1L,
                published.getFirst()
                        .heartbeatSequence()
        );

        assertEquals(
                2L,
                published.get(1)
                        .heartbeatSequence()
        );

        assertEquals(
                INSTANCE_ID,
                published.getFirst()
                        .workerInstanceId()
        );

        assertEquals(
                0L,
                runtime.statistics()
                        .failedPublications()
        );
    }

    @Test
    void shouldRecoverAutomaticallyAfterPublicationFailure()
            throws Exception {

        var calls = new AtomicInteger();

        doAnswer(invocation -> {

                    published.add(
                            invocation.getArgument(0)
                    );

                    if (calls.incrementAndGet() == 1) {

                        throw outage();
                    }

                    return ACCEPTED;
                }).when(client).publish(any());

        createRuntime(1);

        runtime.start();

        awaitCondition(() ->
                runtime.statistics()
                        .failedPublications() == 1
        );

        assertEquals(
                RETRIES_EXHAUSTED.name(),
                runtime.statistics().lastFailure()
        );

        awaitSuccesses(1);

        assertEquals(
                1L,
                runtime.statistics()
                        .failedPublications()
        );

        assertTrue(
                runtime.statistics()
                        .lastAcknowledgedSequence() >= 2
        );

        assertEquals(
                1L,
                published.getFirst()
                        .heartbeatSequence()
        );

        assertEquals(
                2L,
                published.get(1)
                        .heartbeatSequence()
        );

        assertNull(
                runtime.statistics().lastFailure()
        );
    }

    @Test
    void shouldNeverOverlapPeriodicPublications()
            throws Exception {

        var entered = new CountDownLatch(1);

        var release = new CountDownLatch(1);

        var active = new AtomicInteger();

        var maximum = new AtomicInteger();

        var calls = new AtomicInteger();

        doAnswer(invocation -> {

                    int concurrent =
                            active.incrementAndGet();

                    maximum.accumulateAndGet(
                            concurrent,
                            Math::max
                    );

                    try {

                        if (calls.incrementAndGet() == 1) {

                            entered.countDown();

                            assertTrue(
                                    release.await(
                                            5,
                                            TimeUnit.SECONDS
                                    )
                            );
                        }

                        published.add(
                                invocation.getArgument(0)
                        );

                        return ACCEPTED;

                    } finally {

                        active.decrementAndGet();
                    }
                }).when(client).publish(any());

        createRuntime(1);

        runtime.start();

        try {

            assertTrue(
                    entered.await(
                            5,
                            TimeUnit.SECONDS
                    )
            );

            Thread.sleep(1200);

            assertEquals(1, calls.get());

            assertEquals(1, maximum.get());

        } finally {

            release.countDown();
        }

        awaitSuccesses(2);

        assertEquals(1, maximum.get());
    }

    @Test
    void shouldPublishFinalClosedAdmissionSnapshot()
            throws Exception {

        createRuntime(300);

        runtime.start();

        awaitSuccesses(1);

        assertTrue(
                published.getFirst().acceptingWork()
        );

        assertTrue(
                runtime.stop(Duration.ofSeconds(5))
        );

        assertFalse(runtime.isRunning());

        assertTrue(runtime.isTerminated());

        assertEquals(2, published.size());

        var last = published.getLast();

        assertEquals(2L, last.heartbeatSequence());

        assertEquals(INSTANCE_ID, last.workerInstanceId());

        assertEquals(1, last.occupiedExecutionSlots());

        assertEquals(8, last.pendingResultCapacity());

        assertEquals(
                2,
                last.occupiedPendingResultSlots()
        );

        assertFalse(last.acceptingWork());

        assertEquals(
                0,
                last.availableExecutionSlots()
        );

        assertEquals(
                2L,
                runtime.statistics()
                        .lastAcknowledgedSequence()
        );

        verify(client, never()).close();
    }

    @Test
    void shouldTreatDuplicateAcknowledgementAsSuccessful()
            throws Exception {

        doReturn(DUPLICATE).when(client).publish(any());

        createRuntime(300);

        runtime.start();

        awaitSuccesses(1);

        assertEquals(
                1L,
                runtime.statistics()
                        .lastAcknowledgedSequence()
        );

        assertEquals(
                0L,
                runtime.statistics()
                        .failedPublications()
        );
    }

    @Test
    void shouldMakeStartAndStopIdempotent()
            throws Exception {

        createRuntime(300);

        runtime.start();

        runtime.start();

        awaitSuccesses(1);

        assertTrue(
                runtime.stop(Duration.ofSeconds(5))
        );

        assertTrue(
                runtime.stop(Duration.ofSeconds(5))
        );

        runtime.close();

        assertEquals(2, published.size());

        assertThrows(
                IllegalStateException.class,
                runtime::start
        );
    }

    @Test
    void shouldNotPublishWhenClosedBeforeStartup() {

        createRuntime(300);

        assertFalse(runtime.isRunning());

        assertTrue(
                runtime.stop(Duration.ofSeconds(5))
        );

        assertTrue(runtime.isTerminated());

        assertEquals(
                0L,
                factory.lastSequence()
        );

        verifyNoInteractions(client);

        assertThrows(
                IllegalStateException.class,
                runtime::start
        );
    }

    @Test
    void shouldAvoidFinalPublicationIfSchedulerCannotTerminate()
            throws Exception {

        var entered = new CountDownLatch(1);

        var release = new CountDownLatch(1);

        var calls = new AtomicInteger();

        doAnswer(invocation -> {

                    calls.incrementAndGet();

                    entered.countDown();

                    // Simulate a deliberately
                    // non-cooperative publication.
                    boolean interrupted = false;

                    try {

                        while (true) {

                            try {

                                release.await();

                                break;

                            } catch (
                                    InterruptedException exception
                            ) {

                                interrupted = true;
                            }
                        }

                        return ACCEPTED;

                    } finally {

                        if (interrupted) {

                            Thread.currentThread()
                                    .interrupt();
                        }
                    }
                }).when(client).publish(any());

        createRuntime(300);

        runtime.start();

        try {

            assertTrue(
                    entered.await(
                            5,
                            TimeUnit.SECONDS
                    )
            );

            assertFalse(
                    runtime.stop(
                            Duration.ofMillis(50)
                    )
            );

            assertFalse(runtime.isRunning());

            assertEquals(1, calls.get());

        } finally {

            release.countDown();
        }

        awaitCondition(runtime::isTerminated);

        assertEquals(1, calls.get());
    }

    @Test
    void shouldPreserveInterruptionDuringShutdown()
            throws Exception {

        var entered = new CountDownLatch(1);

        var release = new CountDownLatch(1);

        doAnswer(invocation -> {

            published.add(
                    invocation.getArgument(0)
            );

            entered.countDown();

            boolean interrupted = false;

            try {

                while (true) {

                    try {

                        release.await();

                        break;

                    } catch (InterruptedException exception) {

                        interrupted = true;
                    }
                }

                return ACCEPTED;

            } finally {

                if (interrupted) {

                    Thread.currentThread().interrupt();
                }
            }

        }).when(client).publish(any());

        createRuntime(300);

        runtime.start();

        try {

            assertTrue(
                    entered.await(
                            5,
                            TimeUnit.SECONDS
                    )
            );

            Thread.currentThread().interrupt();

            assertFalse(
                    runtime.stop(Duration.ofSeconds(5))
            );

            assertTrue(
                    Thread.currentThread().isInterrupted()
            );

            assertEquals(1, published.size());

        } finally {

            Thread.interrupted();

            release.countDown();
        }

        awaitCondition(runtime::isTerminated);

        assertEquals(1, published.size());
    }

    @Test
    void shouldRejectInvalidIntervalsAndShutdownTimeouts() {

        for (int invalid : new int[]{
                Integer.MIN_VALUE,
                -1,
                0,
                301,
                Integer.MAX_VALUE
        }) {

            assertThrows(
                    IllegalArgumentException.class,

                    () -> new WorkerHeartbeatRuntime(
                            factory,
                            client,
                            invalid
                    )
            );
        }

        createRuntime(10);

        assertThrows(
                IllegalArgumentException.class,
                () -> runtime.stop(
                        Duration.ofMillis(-1)
                )
        );

        assertThrows(
                IllegalArgumentException.class,
                () -> runtime.stop(
                        Duration.ofSeconds(61)
                )
        );

        verifyNoInteractions(client);
    }

    @Test
    void shouldSuppressFinalHeartbeatWhenInterruptedAfterTermination()
            throws Exception {

        var scheduler = mock(
                java.util.concurrent
                        .ScheduledExecutorService.class
        );

        try (var executors = mockStatic(
                java.util.concurrent.Executors.class
        )) {

            executors.when(
                    () -> java.util.concurrent.Executors
                            .newSingleThreadScheduledExecutor(
                                    any(
                                            java.util.concurrent
                                                    .ThreadFactory.class
                                    )
                            )
            ).thenReturn(scheduler);

            createRuntime(300);
        }

        runtime.start();

        when(scheduler.awaitTermination(
                anyLong(),
                eq(TimeUnit.NANOSECONDS)
        )).thenAnswer(invocation -> {

            // Model interruption immediately after
            // successful scheduler termination.
            Thread.currentThread().interrupt();

            return true;
        });

        when(scheduler.isTerminated()).thenReturn(true);

        try {

            assertTrue(
                    runtime.stop(Duration.ofSeconds(5))
            );

            assertTrue(
                    Thread.currentThread().isInterrupted()
            );

            verifyNoInteractions(client);

            verify(scheduler).shutdownNow();

            assertFalse(runtime.isRunning());

        } finally {

            Thread.interrupted();
        }

        assertTrue(runtime.isTerminated());
    }
}
