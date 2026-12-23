package com.taskmesh.worker.assignment;

import com.taskmesh.worker.registration.WorkerLifecycleRuntime;

import org.apache.kafka.clients.consumer.ConsumerRecord;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.springframework.beans.factory.DisposableBean;
import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;
import org.springframework.core.annotation.Order;

import org.springframework.kafka.listener.AcknowledgingMessageListener;
import org.springframework.kafka.listener.ConcurrentMessageListenerContainer;
import org.springframework.kafka.support.Acknowledgment;

import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantLock;

@Order(2)
public final class WorkerAssignmentListenerRuntime
        implements ApplicationRunner, DisposableBean {

    private static final Logger log =
            LoggerFactory.getLogger(
                    WorkerAssignmentListenerRuntime.class
            );

    private final ConcurrentMessageListenerContainer<
            String, String> container;

    private final WorkerAssignmentReceiver receiver;

    private final WorkerLifecycleRuntime lifecycle;

    private final Duration stopTimeout;

    private final ReentrantLock deliveryLock =
            new ReentrantLock();

    private volatile boolean accepting;

    private boolean startAttempted;

    private boolean stopping;

    public WorkerAssignmentListenerRuntime(
            ConcurrentMessageListenerContainer<
                    String, String> container,
            WorkerAssignmentReceiver receiver,
            WorkerLifecycleRuntime lifecycle
    ) {

        this(
                container,
                receiver,
                lifecycle,
                Duration.ofSeconds(35)
        );
    }

    WorkerAssignmentListenerRuntime(
            ConcurrentMessageListenerContainer<
                    String, String> container,
            WorkerAssignmentReceiver receiver,
            WorkerLifecycleRuntime lifecycle,
            Duration stopTimeout
    ) {

        this.container =
                Objects.requireNonNull(container);

        this.receiver =
                Objects.requireNonNull(receiver);

        this.lifecycle =
                Objects.requireNonNull(lifecycle);

        this.stopTimeout =
                Objects.requireNonNull(stopTimeout);

        if (stopTimeout.isZero()
                || stopTimeout.isNegative()) {

            throw new IllegalArgumentException(
                    "Positive shutdown timeout required"
            );
        }

        container.setupMessageListener(
                (AcknowledgingMessageListener<String, String>)
                        this::onMessage
        );
    }

    @Override
    public synchronized void run(
            ApplicationArguments arguments
    ) {

        if (stopping) {

            throw new IllegalStateException(
                    "Assignment listener is stopping"
            );
        }

        if (startAttempted) {
            return;
        }

        if (!lifecycle.isOnline()) {

            throw new IllegalStateException(
                    "Worker must be online before assignment consumption"
            );
        }

        startAttempted = true;
        accepting = true;

        try {

            container.start();

            log.info(
                    "Assignment Kafka listener startup requested"
            );

        } catch (RuntimeException exception) {

            accepting = false;

            throw exception;
        }
    }

    void onMessage(
            ConsumerRecord<String, String> record,
            Acknowledgment acknowledgment
    ) {

        deliveryLock.lock();

        try {

            if (!accepting
                    || !lifecycle.isOnline()) {

                throw new IllegalStateException(
                        "Assignment listener is not accepting deliveries"
                );
            }

            var decision = receiver.receive(
                    record,
                    acknowledgment
            );

            log.info(
                    "Assignment delivery processed: partition={}, offset={}, decision={}",
                    record.partition(),
                    record.offset(),
                    decision
            );

        } finally {

            deliveryLock.unlock();
        }
    }

    @Override
    public synchronized void destroy() {

        if (stopping) {
            return;
        }

        stopping = true;

        // Close the delivery gate before stopping Kafka.
        accepting = false;

        if (!startAttempted) {
            return;
        }

        var stopped = new CountDownLatch(1);

        try {

            long deadline = System.nanoTime()
                    + stopTimeout.toNanos();

            container.stop(stopped::countDown);

            long remaining =
                    Math.max(
                            0L,
                            deadline - System.nanoTime()
                    );

            boolean containerStopped =
                    stopped.await(
                            remaining,
                            TimeUnit.NANOSECONDS
                    );

            if (!containerStopped) {

                unsafeShutdown();

                return;
            }

            // Independently verify that no receipt
            // handler remains inside the delivery gate.
            remaining = Math.max(
                    0L,
                    deadline - System.nanoTime()
            );

            if (!deliveryLock.tryLock(
                    remaining,
                    TimeUnit.NANOSECONDS
            )) {

                unsafeShutdown();

                return;
            }

            try {

                log.info(
                        "Assignment Kafka listener stopped and deliveries drained"
                );

            } finally {

                deliveryLock.unlock();
            }

        } catch (InterruptedException exception) {

            Thread.currentThread().interrupt();

            unsafeShutdown();

        } catch (RuntimeException exception) {

            unsafeShutdown();
        }
    }

    private void unsafeShutdown() {

        lifecycle.suppressOfflineNotification();

        log.warn(
                "Assignment listener shutdown could not be confirmed"
        );
    }

    public boolean isConsuming() {

        return accepting && container.isRunning();
    }
}
