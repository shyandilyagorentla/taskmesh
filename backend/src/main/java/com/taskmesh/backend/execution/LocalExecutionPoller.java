package com.taskmesh.backend.execution;

import static com.taskmesh.backend.observability.RuntimeMetrics.Operation.*;
import static com.taskmesh.backend.observability.RuntimeMetrics.Outcome.*;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Objects;

import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

public final class LocalExecutionPoller
        implements AutoCloseable {

    private static final Logger log =
            LoggerFactory.getLogger(
                    LocalExecutionPoller.class
            );

    private final LocalExecutionProcessor processor;

    private final int batchSize;

    private final long intervalMs;

    private final long initialDelayMs;

    private final ScheduledExecutorService scheduler;

    private boolean started;

    private boolean closed;

    private com.taskmesh.backend.observability.RuntimeMetrics runtimeMetrics =
            com.taskmesh.backend.observability.RuntimeMetrics.disabled();

    @org.springframework.beans.factory.annotation.Autowired(required = false)
    void configureRuntimeMetrics(com.taskmesh.backend.observability.RuntimeMetrics metrics) {
        this.runtimeMetrics = metrics;
    }

    public LocalExecutionPoller(
            LocalExecutionProcessor processor,
            int batchSize,
            long intervalMs,
            long initialDelayMs
    ) {

        this.processor =
                Objects.requireNonNull(processor);

        if (batchSize < 1 || batchSize > 100) {

            throw new IllegalArgumentException(
                    "Execution batch size must be between 1 and 100"
            );
        }

        if (intervalMs < 100 || intervalMs > 60000) {

            throw new IllegalArgumentException(
                    "Execution polling interval must be between 100 and 60000 ms"
            );
        }

        if (initialDelayMs < 0
                || initialDelayMs > 60000) {

            throw new IllegalArgumentException(
                    "Invalid execution polling initial delay"
            );
        }

        this.batchSize = batchSize;
        this.intervalMs = intervalMs;
        this.initialDelayMs = initialDelayMs;

        this.scheduler =
                Executors.newSingleThreadScheduledExecutor(
                        Thread.ofPlatform()
                                .daemon()
                                .name("taskmesh-local-processor")
                                .factory()
                );
    }

    public synchronized void start() {

        if (closed) {

            throw new IllegalStateException(
                    "Execution poller has been closed"
            );
        }

        if (started) {

            return;
        }

        scheduler.scheduleWithFixedDelay(
                this::tick,
                initialDelayMs,
                intervalMs,
                TimeUnit.MILLISECONDS
        );

        started = true;

        log.info(
                "TaskMesh local execution processor enabled: batchSize={}, intervalMs={}",
                batchSize,
                intervalMs
        );
    }

    private void tick() {

        try {

            runtimeMetrics.observe(LOCAL_POLL,
                    () -> processor.processNext(batchSize),
                    result -> switch (result) {
                        case APPLIED -> SUCCESS;
                        case IDLE, NO_CAPACITY -> SKIPPED;
                        default -> DEGRADED;
                    });

        } catch (RuntimeException exception) {

            log.error(
                    "Local execution polling failed: errorType={}",
                    exception.getClass().getSimpleName()
            );
        }
    }

    @Override
    public void close() {

        synchronized (this) {

            if (closed) {

                return;
            }

            closed = true;

            scheduler.shutdown();
        }

        try {

            if (!scheduler.awaitTermination(
                    5,
                    TimeUnit.SECONDS
            )) {

                scheduler.shutdownNow();

                scheduler.awaitTermination(
                        5,
                        TimeUnit.SECONDS
                );
            }

        } catch (InterruptedException exception) {

            scheduler.shutdownNow();

            Thread.currentThread().interrupt();
        }
    }
}
