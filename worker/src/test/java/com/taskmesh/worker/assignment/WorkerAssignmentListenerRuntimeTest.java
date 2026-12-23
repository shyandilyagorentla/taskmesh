package com.taskmesh.worker.assignment;

import com.taskmesh.common.event.KafkaTopic;

import com.taskmesh.worker.registration.WorkerLifecycleRuntime;

import org.apache.kafka.clients.consumer.ConsumerRecord;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import org.springframework.kafka.listener.ConcurrentMessageListenerContainer;
import org.springframework.kafka.support.Acknowledgment;

import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class WorkerAssignmentListenerRuntimeTest {

    private ConcurrentMessageListenerContainer<
            String, String> container;

    private WorkerAssignmentReceiver receiver;

    private WorkerLifecycleRuntime lifecycle;

    private WorkerAssignmentListenerRuntime runtime;

    private Acknowledgment acknowledgment;

    private final ConsumerRecord<String, String> record =
            new ConsumerRecord<>(
                    KafkaTopic.ASSIGNMENTS.topicName(),
                    0,
                    10L,
                    "test-key",
                    "test-value"
            );

    @BeforeEach
    @SuppressWarnings("unchecked")
    void initialize() {

        container = mock(
                ConcurrentMessageListenerContainer.class
        );

        receiver = mock(
                WorkerAssignmentReceiver.class
        );

        lifecycle = mock(
                WorkerLifecycleRuntime.class
        );

        acknowledgment = mock(
                Acknowledgment.class
        );

        when(lifecycle.isOnline())
                .thenReturn(true);

        when(receiver.receive(record, acknowledgment))
                .thenReturn(
                        WorkerAssignmentReceiver
                                .Decision.ACCEPTED
                );

        doAnswer(invocation -> {

            Runnable callback =
                    invocation.getArgument(0);

            callback.run();

            return null;

        }).when(container).stop(
                any(Runnable.class)
        );

        runtime = new WorkerAssignmentListenerRuntime(
                container,
                receiver,
                lifecycle,
                Duration.ofMillis(100)
        );
    }

    @Test
    void shouldNotStartBeforeWorkerReadiness() {

        when(lifecycle.isOnline())
                .thenReturn(false);

        assertThrows(
                IllegalStateException.class,
                () -> runtime.run(null)
        );

        verify(container, never()).start();

        runtime.destroy();

        verify(container, never())
                .stop(any(Runnable.class));

        verify(lifecycle, never())
                .suppressOfflineNotification();
    }

    @Test
    void shouldStartConsumerOnlyOnce() {

        runtime.run(null);
        runtime.run(null);

        verify(container, times(1)).start();

        when(container.isRunning())
                .thenReturn(true);

        assertTrue(runtime.isConsuming());
    }

    @Test
    void shouldRejectDeliveryBeforeConsumerStartup() {

        assertThrows(
                IllegalStateException.class,
                () -> runtime.onMessage(
                        record,
                        acknowledgment
                )
        );

        verifyNoInteractions(
                receiver,
                acknowledgment
        );
    }

    @Test
    void shouldDelegateDeliveryToExistingReceiver() {

        runtime.run(null);

        runtime.onMessage(
                record,
                acknowledgment
        );

        verify(receiver).receive(
                record,
                acknowledgment
        );

        // The receiver owns acknowledgment decisions.
        verifyNoInteractions(acknowledgment);
    }

    @Test
    void shouldPropagateReceiverFailureWithoutAcknowledging() {

        runtime.run(null);

        var failure = new IllegalStateException(
                "Controlled receiver failure"
        );

        when(receiver.receive(record, acknowledgment))
                .thenThrow(failure);

        assertSame(
                failure,
                assertThrows(
                        IllegalStateException.class,
                        () -> runtime.onMessage(
                                record,
                                acknowledgment
                        )
                )
        );

        verifyNoInteractions(acknowledgment);
    }

    @Test
    void shouldStopConsumerAndRejectSubsequentDeliveries() {

        runtime.run(null);

        runtime.destroy();
        runtime.destroy();

        verify(container, times(1))
                .stop(any(Runnable.class));

        assertFalse(runtime.isConsuming());

        assertThrows(
                IllegalStateException.class,
                () -> runtime.onMessage(
                        record,
                        acknowledgment
                )
        );

        assertThrows(
                IllegalStateException.class,
                () -> runtime.run(null)
        );

        verifyNoInteractions(
                receiver,
                acknowledgment
        );

        verify(lifecycle, never())
                .suppressOfflineNotification();
    }

    @Test
    void shouldSuppressOfflineNotificationWhenStopTimesOut() {

        doNothing().when(container)
                .stop(any(Runnable.class));

        runtime.run(null);

        runtime.destroy();

        verify(lifecycle)
                .suppressOfflineNotification();

        assertFalse(runtime.isConsuming());
    }

    @Test
    void shouldSuppressOfflineNotificationWhenStopFails() {

        doThrow(
                new IllegalStateException(
                        "Controlled stop failure"
                )
        ).when(container).stop(
                any(Runnable.class)
        );

        runtime.run(null);

        assertDoesNotThrow(runtime::destroy);

        verify(lifecycle)
                .suppressOfflineNotification();
    }

    @Test
    void shouldPreserveInterruptedShutdown() {

        runtime.run(null);

        Thread.currentThread().interrupt();

        try {

            runtime.destroy();

            assertTrue(
                    Thread.currentThread()
                            .isInterrupted()
            );

            verify(lifecycle)
                    .suppressOfflineNotification();

        } finally {

            Thread.interrupted();
        }
    }

    @Test
    void shouldStopContainerAfterPartialStartupFailure() {

        doThrow(
                new IllegalStateException(
                        "Controlled startup failure"
                )
        ).when(container).start();

        assertThrows(
                IllegalStateException.class,
                () -> runtime.run(null)
        );

        runtime.destroy();

        verify(container)
                .stop(any(Runnable.class));

        assertFalse(runtime.isConsuming());
    }

    @Test
    void shouldDrainInFlightReceiptBeforeCompletingShutdown()
            throws Exception {

        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var stopRequested = new CountDownLatch(1);

        runtime = new WorkerAssignmentListenerRuntime(
                container,
                receiver,
                lifecycle,
                Duration.ofSeconds(5)
        );

        when(receiver.receive(record, acknowledgment))
                .thenAnswer(invocation -> {

                    entered.countDown();

                    if (!release.await(
                            5,
                            TimeUnit.SECONDS
                    )) {

                        throw new IllegalStateException(
                                "Test delivery release timed out"
                        );
                    }

                    return WorkerAssignmentReceiver
                            .Decision.ACCEPTED;
                });

        doAnswer(invocation -> {

            Runnable callback =
                    invocation.getArgument(0);

            callback.run();

            stopRequested.countDown();

            return null;

        }).when(container).stop(
                any(Runnable.class)
        );

        runtime.run(null);

        FutureTask<Void> delivery =
                new FutureTask<>(() -> {

                    runtime.onMessage(
                            record,
                            acknowledgment
                    );

                    return null;
                });

        FutureTask<Void> shutdown =
                new FutureTask<>(() -> {

                    runtime.destroy();

                    return null;
                });

        Thread.ofVirtual().start(delivery);

        try {

            assertTrue(
                    entered.await(
                            2,
                            TimeUnit.SECONDS
                    )
            );

            Thread.ofVirtual().start(shutdown);

            assertTrue(
                    stopRequested.await(
                            2,
                            TimeUnit.SECONDS
                    )
            );

            assertFalse(
                    shutdown.isDone(),
                    "Shutdown must wait for in-flight receipt"
            );

        } finally {

            release.countDown();
        }

        delivery.get(5, TimeUnit.SECONDS);
        shutdown.get(5, TimeUnit.SECONDS);

        verify(lifecycle, never())
                .suppressOfflineNotification();

        assertFalse(runtime.isConsuming());
    }
}
