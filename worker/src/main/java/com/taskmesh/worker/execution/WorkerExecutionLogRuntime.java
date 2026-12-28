package com.taskmesh.worker.execution;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.Objects;

import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * Independent, single-consumer diagnostic delivery runtime.
 *
 * Diagnostic failures do not change execution results.
 */
public final class WorkerExecutionLogRuntime
        implements AutoCloseable {

    private static final Logger LOG =
            LoggerFactory.getLogger(
                    WorkerExecutionLogRuntime.class
            );

    private final WorkerExecutionLogBuffer buffer;

    private final WorkerExecutionLogHttpClient client;

    private final WorkerExecutionLogRetryProcessor processor;

    private final Duration interval;

    private final ScheduledExecutorService scheduler;

    private boolean started;

    private boolean closed;

    public WorkerExecutionLogRuntime(

            WorkerExecutionLogBuffer buffer,

            WorkerExecutionLogHttpClient client,

            int maxAttempts,

            Duration interval

    ) {

        this.buffer = Objects.requireNonNull(buffer);

        this.client = Objects.requireNonNull(client);

        this.interval = Objects.requireNonNull(interval);

        if (interval.compareTo(Duration.ofMillis(100)) < 0

                || interval.compareTo(
                        Duration.ofSeconds(10)
                ) > 0) {

            throw new IllegalArgumentException(
                    "Invalid worker log retry interval"
            );
        }

        this.processor = new WorkerExecutionLogRetryProcessor(
                buffer,
                client::deliver,
                maxAttempts
        );

        this.scheduler =
                Executors.newSingleThreadScheduledExecutor(

                        Thread.ofPlatform()
                                .daemon(true)
                                .name("taskmesh-log-retry")
                                .factory()
                );
    }

    public synchronized void start() {

        if (closed) {

            throw new IllegalStateException(
                    "Worker log runtime is closed"
            );
        }

        if (started) {

            return;
        }

        scheduler.scheduleWithFixedDelay(

                this::runSafely,

                0L,

                interval.toNanos(),

                TimeUnit.NANOSECONDS
        );

        started = true;
    }

    private void runSafely() {

        try {

            var result = processor.tick();

            if (result ==
                    WorkerExecutionLogRetryProcessor
                            .TickResult.DISCARDED) {

                LOG.warn(
                        "Worker diagnostic batch discarded"
                );
            }

        } catch (RuntimeException exception) {

            LOG.warn(
                    "Worker diagnostic retry failed: errorType={}",
                    exception.getClass().getSimpleName()
            );
        }
    }

    public WorkerExecutionLogBuffer.Snapshot snapshot() {

        return buffer.snapshot();
    }

    public boolean isDrained() {

        /*
         * The head remains in the buffer during HTTP
         * delivery. An empty buffer therefore excludes
         * any unacknowledged in-flight head batch.
         */
        return buffer.snapshot().empty();
    }

    public synchronized boolean isRunning() {

        return started
                && !closed
                && !scheduler.isShutdown();
    }

    public boolean stop(Duration timeout) {

        Objects.requireNonNull(timeout);

        if (timeout.isNegative()

                || timeout.compareTo(
                        Duration.ofSeconds(60)
                ) > 0) {

            throw new IllegalArgumentException(
                    "Invalid worker log shutdown timeout"
            );
        }

        synchronized (this) {

            if (!closed) {

                closed = true;

                scheduler.shutdownNow();

                client.close();
            }
        }

        try {

            return scheduler.awaitTermination(

                    timeout.toNanos(),

                    TimeUnit.NANOSECONDS
            );

        } catch (InterruptedException exception) {

            Thread.currentThread().interrupt();

            return false;
        }
    }

    @Override
    public void close() {

        stop(Duration.ofSeconds(5));
    }
}
