package com.taskmesh.worker.execution;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;

import java.util.Objects;

import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

public final class WorkerResultRetryRuntime
        implements AutoCloseable {

    private static final Logger LOG =
            LoggerFactory.getLogger(
                    WorkerResultRetryRuntime.class
            );

    private final WorkerResultRetryProcessor processor;

    private final Duration interval;

    private final ScheduledExecutorService scheduler;

    private boolean started;

    private boolean closed;

    public WorkerResultRetryRuntime(
            WorkerResultRetryProcessor processor
    ) {

        this(
                processor,
                Duration.ofMillis(500)
        );
    }

    public WorkerResultRetryRuntime(
            WorkerResultRetryProcessor processor,
            Duration interval
    ) {

        this.processor = Objects.requireNonNull(
                processor
        );

        this.interval = Objects.requireNonNull(
                interval
        );

        if (interval.compareTo(
                Duration.ofMillis(10)
        ) < 0
                || interval.compareTo(
                        Duration.ofSeconds(60)
                ) > 0) {

            throw new IllegalArgumentException(
                    "Invalid result retry interval"
            );
        }

        this.scheduler =
                Executors.newSingleThreadScheduledExecutor(
                        Thread.ofPlatform()
                                .daemon(true)
                                .name("taskmesh-result-retry")
                                .factory()
                );
    }

    public synchronized void start() {

        if (closed) {

            throw new IllegalStateException(
                    "Result retry runtime is closed"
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

            processor.runPass();

        } catch (RuntimeException exception) {

            LOG.warn(
                    "Result retry pass failed: errorType={}",
                    exception.getClass().getSimpleName()
            );
        }
    }

    public boolean stop(Duration timeout) {

        Objects.requireNonNull(timeout);

        if (timeout.isNegative()
                || timeout.compareTo(
                        Duration.ofSeconds(60)
                ) > 0) {

            throw new IllegalArgumentException(
                    "Invalid result retry shutdown timeout"
            );
        }

        synchronized (this) {

            closed = true;

            scheduler.shutdownNow();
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

    public synchronized boolean isRunning() {

        return started
                && !closed
                && !scheduler.isShutdown();
    }

    @Override
    public void close() {

        stop(Duration.ofSeconds(5));
    }
}
