package com.taskmesh.worker.execution;

import com.taskmesh.common.domain.JobPriority;
import com.taskmesh.common.domain.JobType;

import com.taskmesh.common.execution.WorkerExecutionGrant;
import com.taskmesh.common.execution.WorkerExecutionResult;

import com.taskmesh.worker.config.WorkerProperties;
import com.taskmesh.worker.registration.WorkerLifecycleRuntime;
import com.taskmesh.worker.registration.WorkerStartupRegistration;

import org.junit.jupiter.api.Test;

import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.core.env.MapPropertySource;

import java.time.Instant;
import java.time.temporal.ChronoUnit;

import java.util.Map;
import java.util.UUID;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;

import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

import static com.taskmesh.worker.execution
        .WorkerResultReportingClient.Disposition.*;

class WorkerMultiRuntimeIntegrationTest {

    private record Node(
            String workerId,
            UUID instanceId,
            AnnotationConfigApplicationContext context,
            WorkerExecutionRuntime runtime,
            WorkerLifecycleRuntime lifecycle,
            WorkerResultReportingClient client
    ) implements AutoCloseable {

        @Override
        public void close() {

            context.close();
        }
    }

    private Node createNode(
            String workerId,
            int executionCapacity,
            int pendingCapacity
    ) {

        UUID instanceId = UUID.randomUUID();

        var properties = mock(
                WorkerProperties.class
        );

        when(properties.id())
                .thenReturn(workerId);

        when(properties.maxConcurrentJobs())
                .thenReturn(executionCapacity);

        var startup = mock(
                WorkerStartupRegistration.class
        );

        when(startup.instanceId())
                .thenReturn(instanceId);

        var lifecycle = mock(
                WorkerLifecycleRuntime.class
        );

        when(lifecycle.isOnline())
                .thenReturn(true);

        var client = mock(
                WorkerResultReportingClient.class
        );

        when(client.report(any()))
                .thenReturn(DURABLY_RECEIVED);

        var context =
                new AnnotationConfigApplicationContext();

        context.getEnvironment()
                .getPropertySources()
                .addFirst(
                        new MapPropertySource(
                                "multi-worker-test",
                                Map.of(
                                        "taskmesh.worker.results.enabled",
                                        "true",

                                        "taskmesh.worker.results.pending-capacity",
                                        Integer.toString(
                                                pendingCapacity
                                        ),

                                        "taskmesh.worker.results.retry-batch",
                                        "1",

                                        "taskmesh.worker.results.retry-interval-ms",
                                        "20"
                                )
                        )
                );

        context.registerBean(
                WorkerProperties.class,
                () -> properties
        );

        context.registerBean(
                WorkerStartupRegistration.class,
                () -> startup
        );

        context.registerBean(
                WorkerLifecycleRuntime.class,
                () -> lifecycle
        );

        context.registerBean(
                WorkerResultReportingClient.class,
                () -> client,
                definition ->
                        definition.setDestroyMethodName(
                                "close"
                        )
        );

        context.register(
                WorkerExecutionRuntimeConfiguration.class
        );

        try {

            context.refresh();

            var runtime = context.getBean(
                    WorkerExecutionRuntime.class
            );

            runtime.run(null);

            return new Node(
                    workerId,
                    instanceId,
                    context,
                    runtime,
                    lifecycle,
                    client
            );

        } catch (RuntimeException exception) {

            context.close();

            throw exception;
        }
    }

    private WorkerExecutionGrant grant(
            Node node,
            long attemptId
    ) {

        return grant(
                node.workerId(),
                node.instanceId(),
                attemptId
        );
    }

    private WorkerExecutionGrant grant(
            String workerId,
            UUID instanceId,
            long attemptId
    ) {

        Instant startedAt = Instant.now()
                .truncatedTo(ChronoUnit.MICROS)
                .minusMillis(50);

        return new WorkerExecutionGrant(
                UUID.randomUUID(),
                UUID.randomUUID(),
                100L + attemptId,
                attemptId,
                1,
                workerId,
                instanceId,
                100L,
                4L,
                JobType.SIMULATION,
                JobPriority.NORMAL,
                Map.of("durationMs", 100),
                60,
                startedAt,
                startedAt.plusSeconds(30)
        );
    }

    private static void awaitCondition(
            BooleanSupplier condition,
            String message
    ) throws InterruptedException {

        long deadline = System.nanoTime()
                + TimeUnit.SECONDS.toNanos(5);

        while (!condition.getAsBoolean()
                && System.nanoTime() < deadline) {

            Thread.sleep(10);
        }

        assertTrue(
                condition.getAsBoolean(),
                message
        );
    }

    private static void awaitDrained(Node node)
            throws InterruptedException {

        awaitCondition(
                () -> node.runtime()
                        .snapshot()
                        .drained(),

                "Worker result buffer did not drain"
        );
    }

    private static void blockReporting(
            Node node,
            CountDownLatch entered,
            CountDownLatch release
    ) {

        doAnswer(invocation -> {

            entered.countDown();

            assertTrue(
                    release.await(
                            10,
                            TimeUnit.SECONDS
                    ),
                    "Reporting release timed out"
            );

            return DURABLY_RECEIVED;

        }).when(node.client()).report(any());
    }

    @Test
    void shouldExecuteAndReportIndependentlyAcrossTwoContexts()
            throws Exception {

        try (
                var first = createNode(
                        "multi-worker-1",
                        2,
                        4
                );

                var second = createNode(
                        "multi-worker-2",
                        2,
                        4
                )
        ) {

            assertNotSame(
                    first.runtime(),
                    second.runtime()
            );

            assertNotEquals(
                    first.instanceId(),
                    second.instanceId()
            );

            assertTrue(
                    first.runtime().isAccepting()
            );

            assertTrue(
                    second.runtime().isAccepting()
            );

            var firstGrant = grant(first, 21L);

            var secondGrant = grant(second, 22L);

            var firstTask = new FutureTask<>(
                    () -> first.runtime()
                            .execute(firstGrant)
                            .orElseThrow()
            );

            var secondTask = new FutureTask<>(
                    () -> second.runtime()
                            .execute(secondGrant)
                            .orElseThrow()
            );

            Thread.ofVirtual().start(firstTask);

            Thread.ofVirtual().start(secondTask);

            var firstResult = firstTask.get(
                    5,
                    TimeUnit.SECONDS
            );

            var secondResult = secondTask.get(
                    5,
                    TimeUnit.SECONDS
            );

            assertTrue(firstResult.successful());

            assertTrue(secondResult.successful());

            assertTrue(
                    firstResult.matchesGrant(firstGrant)
            );

            assertTrue(
                    secondResult.matchesGrant(secondGrant)
            );

            assertNotEquals(
                    firstResult.reportId(),
                    secondResult.reportId()
            );

            awaitDrained(first);

            awaitDrained(second);

            verify(first.client())
                    .report(firstResult);

            verify(second.client())
                    .report(secondResult);

            verify(first.client(), never())
                    .report(secondResult);

            verify(second.client(), never())
                    .report(firstResult);
        }
    }

    @Test
    void shouldIsolateReportingBackpressureBetweenWorkers()
            throws Exception {

        try (
                var first = createNode(
                        "multi-worker-1",
                        1,
                        1
                );

                var second = createNode(
                        "multi-worker-2",
                        1,
                        2
                )
        ) {

            var entered = new CountDownLatch(1);

            var release = new CountDownLatch(1);

            blockReporting(
                    first,
                    entered,
                    release
            );

            try {

                var firstGrant = grant(first, 21L);

                var firstResult = first.runtime()
                        .execute(firstGrant)
                        .orElseThrow();

                assertTrue(
                        entered.await(
                                5,
                                TimeUnit.SECONDS
                        )
                );

                assertEquals(
                        1,
                        first.runtime()
                                .snapshot()
                                .inFlight()
                );

                assertEquals(
                        0,
                        first.runtime()
                                .snapshot()
                                .available()
                );

                // Neither duplicate execution nor
                // new work may bypass full storage.
                assertTrue(
                        first.runtime()
                                .execute(firstGrant)
                                .isEmpty()
                );

                assertTrue(
                        first.runtime()
                                .execute(
                                        grant(first, 23L)
                                )
                                .isEmpty()
                );

                // The second worker remains independent.
                var secondResult = second.runtime()
                        .execute(
                                grant(second, 22L)
                        )
                        .orElseThrow();

                assertTrue(
                        secondResult.successful()
                );

                awaitDrained(second);

                verify(second.client())
                        .report(secondResult);

                assertEquals(
                        1,
                        first.runtime()
                                .snapshot()
                                .occupied()
                );

                verify(first.client(), times(1))
                        .report(firstResult);

            } finally {

                release.countDown();
            }

            awaitDrained(first);

            assertTrue(
                    first.runtime().isAccepting()
            );

            assertTrue(
                    second.runtime().isAccepting()
            );
        }
    }

    @Test
    void shouldRejectForeignAndStaleWorkerGrants()
            throws Exception {

        try (
                var first = createNode(
                        "multi-worker-1",
                        1,
                        2
                );

                var second = createNode(
                        "multi-worker-2",
                        1,
                        2
                )
        ) {

            var foreign = assertThrows(
                    WorkerExecutionEngine
                            .GrantRejectedException.class,

                    () -> second.runtime()
                            .execute(
                                    grant(first, 21L)
                            )
            );

            assertEquals(
                    WorkerExecutionEngine
                            .RejectionReason
                            .WRONG_WORKER_INSTANCE,

                    foreign.reason()
            );

            var stale = assertThrows(
                    WorkerExecutionEngine
                            .GrantRejectedException.class,

                    () -> first.runtime()
                            .execute(
                                    grant(
                                            first.workerId(),
                                            UUID.randomUUID(),
                                            22L
                                    )
                            )
            );

            assertEquals(
                    WorkerExecutionEngine
                            .RejectionReason
                            .WRONG_WORKER_INSTANCE,

                    stale.reason()
            );

            assertEquals(
                    0,
                    first.runtime()
                            .snapshot()
                            .occupied()
            );

            assertEquals(
                    0,
                    second.runtime()
                            .snapshot()
                            .occupied()
            );

            verify(first.client(), never())
                    .report(any());

            verify(second.client(), never())
                    .report(any());

            // Rejected grants must not consume
            // capacity needed for subsequent valid work.
            var firstResult = first.runtime()
                    .execute(grant(first, 23L))
                    .orElseThrow();

            var secondResult = second.runtime()
                    .execute(grant(second, 24L))
                    .orElseThrow();

            assertTrue(firstResult.successful());

            assertTrue(secondResult.successful());

            awaitDrained(first);

            awaitDrained(second);
        }
    }

    @Test
    void shouldDrainOneSpringContextBeforeDestroyingItsDependencies()
            throws Exception {

        try (
                var first = createNode(
                        "multi-worker-1",
                        1,
                        2
                );

                var second = createNode(
                        "multi-worker-2",
                        1,
                        2
                )
        ) {

            var entered = new CountDownLatch(1);

            var release = new CountDownLatch(1);

            blockReporting(
                    first,
                    entered,
                    release
            );

            FutureTask<Void> closing = null;

            try {

                var result = first.runtime()
                        .execute(grant(first, 21L))
                        .orElseThrow();

                assertTrue(result.successful());

                assertTrue(
                        entered.await(
                                5,
                                TimeUnit.SECONDS
                        )
                );

                closing = new FutureTask<>(() -> {

                    first.close();

                    return null;
                });

                Thread.ofVirtual().start(closing);

                awaitCondition(
                        () -> !first.runtime()
                                .isAccepting(),

                        "Closing worker still accepts execution"
                );

                // Spring must not destroy either
                // dependency before the runtime drains.
                verify(first.client(), never())
                        .close();

                verify(first.lifecycle(), never())
                        .destroy();

                assertFalse(closing.isDone());

                assertTrue(
                        first.runtime()
                                .execute(grant(first, 23L))
                                .isEmpty()
                );

                // The second context continues
                // executing while the first shuts down.
                var secondResult = second.runtime()
                        .execute(grant(second, 22L))
                        .orElseThrow();

                assertTrue(
                        secondResult.successful()
                );

                awaitDrained(second);

                assertTrue(
                        second.runtime().isAccepting()
                );

            } finally {

                release.countDown();

                if (closing != null) {

                    closing.get(
                            10,
                            TimeUnit.SECONDS
                    );
                }
            }

            assertFalse(
                    first.context().isActive()
            );

            assertTrue(
                    first.runtime()
                            .snapshot()
                            .drained()
            );

            verify(first.client()).close();

            verify(first.lifecycle()).destroy();

            verify(first.lifecycle(), never())
                    .suppressOfflineNotification();

            assertTrue(
                    second.context().isActive()
            );

            verify(second.client(), never())
                    .close();

            verify(second.lifecycle(), never())
                    .destroy();

            var subsequent = second.runtime()
                    .execute(grant(second, 24L))
                    .orElseThrow();

            assertTrue(
                    subsequent.successful()
            );

            awaitDrained(second);
        }
    }

    @Test
    void shouldKeepRuntimeReadinessIndependentAcrossWorkers()
            throws Exception {

        try (
                var first = createNode(
                        "multi-worker-1",
                        1,
                        2
                );

                var second = createNode(
                        "multi-worker-2",
                        1,
                        2
                )
        ) {

            when(first.lifecycle().isOnline())
                    .thenReturn(false);

            assertFalse(
                    first.runtime().isAccepting()
            );

            assertTrue(
                    first.runtime()
                            .execute(grant(first, 21L))
                            .isEmpty()
            );

            verify(first.client(), never())
                    .report(any());

            assertTrue(
                    second.runtime().isAccepting()
            );

            var result = second.runtime()
                    .execute(grant(second, 22L))
                    .orElseThrow();

            assertTrue(result.successful());

            awaitDrained(second);

            when(first.lifecycle().isOnline())
                    .thenReturn(true);

            assertTrue(
                    first.runtime().isAccepting()
            );

            var recovered = first.runtime()
                    .execute(grant(first, 23L))
                    .orElseThrow();

            assertTrue(recovered.successful());

            awaitDrained(first);
        }
    }
}
