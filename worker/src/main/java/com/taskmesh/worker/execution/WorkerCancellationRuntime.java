package com.taskmesh.worker.execution;

import org.springframework.beans.factory.DisposableBean;
import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;
import org.springframework.core.annotation.Order;

import java.util.Objects;

import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

@Order(5)
public final class WorkerCancellationRuntime
        implements ApplicationRunner, DisposableBean {

    private static final System.Logger LOGGER =
            System.getLogger(
                    WorkerCancellationRuntime.class.getName()
            );

    private final WorkerExecutionRuntime execution;

    private final WorkerCancellationHttpClient client;

    private final ScheduledExecutorService scheduler;

    private final long intervalMs;

    private volatile boolean stopped;

    private boolean started;

    private long consecutiveFailures;

    public WorkerCancellationRuntime(
            WorkerExecutionRuntime execution,
            WorkerCancellationHttpClient client,
            long intervalMs
    ) {

        this.execution = Objects.requireNonNull(execution);

        this.client = Objects.requireNonNull(client);

        if (intervalMs < 100L || intervalMs > 60_000L) {

            throw new IllegalArgumentException(
                    "Invalid cancellation polling interval"
            );
        }

        this.intervalMs = intervalMs;

        this.scheduler =
                Executors.newSingleThreadScheduledExecutor(
                        runnable -> {

                            Thread thread = new Thread(
                                    runnable,
                                    "taskmesh-worker-cancellation"
                            );

                            thread.setDaemon(true);

                            return thread;
                        }
                );
    }

    @Override
    public synchronized void run(
            ApplicationArguments arguments
    ) {

        if (stopped) {

            throw new IllegalStateException(
                    "Cancellation runtime is closed"
            );
        }

        if (started) {

            return;
        }

        if (!execution.isAccepting()
                && !execution.isDraining()) {

            throw new IllegalStateException(
                    "Execution runtime must be started first"
            );
        }

        scheduler.scheduleWithFixedDelay(
                this::pollOnce,
                0L,
                intervalMs,
                TimeUnit.MILLISECONDS
        );

        started = true;
    }

    void pollOnce() {

        if (stopped
                || Thread.currentThread().isInterrupted()) {

            return;
        }

        try {

            // Do not poll idle workers.
            // Admission state is intentionally ignored.
            if (!execution.hasActiveExecutions()) {

                return;
            }

            var response = Objects.requireNonNull(
                    client.poll()
            );

            synchronized (this) {

                if (stopped
                        || Thread.currentThread()
                                .isInterrupted()) {

                    return;
                }

                for (var command : response.commands()) {

                    execution.cancelOwnedExecution(
                            command
                    );
                }
            }

            if (consecutiveFailures > 0) {

                LOGGER.log(
                        System.Logger.Level.INFO,
                        "Worker cancellation polling recovered"
                );
            }

            consecutiveFailures = 0;

        } catch (RuntimeException exception) {

            if (stopped
                    || Thread.currentThread()
                            .isInterrupted()) {

                return;
            }

            consecutiveFailures++;

            // Avoid flooding logs during an outage.
            if (consecutiveFailures == 1
                    || consecutiveFailures % 120 == 0) {

                LOGGER.log(
                        System.Logger.Level.WARNING,
                        "Cancellation polling failed: "
                                + exception.getClass()
                                        .getSimpleName()
                );
            }

            // A transport failure does not authorize
            // cancellation. Retry on the next cycle.
        }
    }

    public synchronized boolean isRunning() {

        return started
                && !stopped
                && !scheduler.isShutdown();
    }

    public boolean isTerminated() {

        return scheduler.isTerminated();
    }

    @Override
    public void destroy() {

        synchronized (this) {

            if (stopped) {

                return;
            }

            stopped = true;

            scheduler.shutdownNow();
        }

        try {

            client.close();

        } finally {

            try {

                if (!scheduler.awaitTermination(
                        5,
                        TimeUnit.SECONDS
                )) {

                    LOGGER.log(
                            System.Logger.Level.WARNING,
                            "Cancellation scheduler termination not confirmed"
                    );
                }

            } catch (InterruptedException exception) {

                Thread.currentThread().interrupt();
            }
        }
    }
}
