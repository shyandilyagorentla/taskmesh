package com.taskmesh.worker.execution;

import com.taskmesh.common.execution.WorkerExecutionGrant;
import com.taskmesh.common.execution.WorkerExecutionResult;
import com.taskmesh.worker.registration.WorkerLifecycleRuntime;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.springframework.beans.factory.DisposableBean;
import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;
import org.springframework.core.annotation.Order;

import java.time.Duration;

import java.util.Objects;
import java.util.Optional;
import java.util.function.Supplier;
import java.util.concurrent.TimeUnit;

@Order(3)
public final class WorkerExecutionRuntime
        implements ApplicationRunner, DisposableBean {

    private static final Logger LOG =
            LoggerFactory.getLogger(
                    WorkerExecutionRuntime.class
            );

    private final WorkerExecutionEngine engine;

    private final WorkerPendingResults pending;

    private final WorkerExecutionCoordinator coordinator;

    private final WorkerResultRetryRuntime retryRuntime;

    private final WorkerLifecycleRuntime lifecycle;

    private final Duration gracefulTimeout;

    private final Duration cancellationTimeout;

    private final Duration resultDrainTimeout;

    private final Duration schedulerStopTimeout;

    private volatile boolean accepting;

    private boolean started;

    private boolean closed;

    public WorkerExecutionRuntime(
            WorkerExecutionEngine engine,
            WorkerPendingResults pending,
            WorkerExecutionCoordinator coordinator,
            WorkerResultRetryRuntime retryRuntime,
            WorkerLifecycleRuntime lifecycle
    ) {

        this(
                engine,
                pending,
                coordinator,
                retryRuntime,
                lifecycle,
                Duration.ofSeconds(30),
                Duration.ofSeconds(5),
                Duration.ofSeconds(20),
                Duration.ofSeconds(5)
        );
    }

    WorkerExecutionRuntime(
            WorkerExecutionEngine engine,
            WorkerPendingResults pending,
            WorkerExecutionCoordinator coordinator,
            WorkerResultRetryRuntime retryRuntime,
            WorkerLifecycleRuntime lifecycle,
            Duration gracefulTimeout,
            Duration cancellationTimeout,
            Duration resultDrainTimeout,
            Duration schedulerStopTimeout
    ) {

        this.engine = Objects.requireNonNull(engine);

        this.pending = Objects.requireNonNull(pending);

        this.coordinator = Objects.requireNonNull(coordinator);

        this.retryRuntime = Objects.requireNonNull(retryRuntime);

        this.lifecycle = Objects.requireNonNull(lifecycle);

        this.gracefulTimeout =
                validateTimeout(gracefulTimeout);

        this.cancellationTimeout =
                validateTimeout(cancellationTimeout);

        this.resultDrainTimeout =
                validateTimeout(resultDrainTimeout);

        this.schedulerStopTimeout =
                validateTimeout(schedulerStopTimeout);
    }

    @Override
    public synchronized void run(
            ApplicationArguments arguments
    ) {

        if (closed) {

            throw new IllegalStateException(
                    "Worker execution runtime is closed"
            );
        }

        if (started) {

            return;
        }

        if (!lifecycle.isOnline()) {

            throw new IllegalStateException(
                    "Execution runtime requires an online worker"
            );
        }

        retryRuntime.start();

        started = true;

        accepting = true;

        LOG.info(
                "Worker execution and result reporting runtime started"
        );
    }

    public Optional<WorkerExecutionResult> execute(
            WorkerExecutionGrant grant
    ) {

        Objects.requireNonNull(grant);

        if (!isAccepting()) {

            return Optional.empty();
        }

        return coordinator.execute(grant);
    }

    public Optional<WorkerExecutionResult> claimAndExecute(
            Supplier<Optional<WorkerExecutionGrant>> claim
    ) {

        Objects.requireNonNull(claim);

        if (!isAccepting()) {

            return Optional.empty();
        }

        return coordinator.claimAndExecute(
                () -> isAccepting()
                        ? claim.get()
                        : Optional.empty()
        );
    }

    public void awaitClaimAdmission() {

        coordinator.awaitClaimAdmission();
    }

    public boolean isAccepting() {

        return accepting && lifecycle.isOnline();
    }


    public record CapacitySnapshot(
            int occupiedExecutionSlots,
            int pendingResultCapacity,
            int occupiedPendingResultSlots,
            boolean acceptingWork
    ) {}


    public synchronized void stopAdmission() {

        accepting = false;

        pending.stopAdmission();

        engine.stopAdmission();
    }

    public CapacitySnapshot capacitySnapshot() {

        boolean acceptingBefore = isAccepting();

        int occupiedBefore = engine.occupiedSlots();

        var buffer = pending.snapshot();

        int occupiedAfter = engine.occupiedSlots();

        boolean acceptingWork =
                acceptingBefore
                        && buffer.accepting()
                        && isAccepting();

        return new CapacitySnapshot(
                Math.max(
                        occupiedBefore,
                        occupiedAfter
                ),
                buffer.capacity(),
                buffer.occupied(),
                acceptingWork
        );
    }

    public WorkerPendingResults.Snapshot snapshot() {

        return pending.snapshot();
    }

    @Override
    public synchronized void destroy() {

        if (closed) {

            return;
        }

        closed = true;

        accepting = false;

        boolean executionClean = false;

        boolean resultsDrained = false;

        boolean schedulerStopped = false;

        boolean cleanShutdown = false;

        try {

            pending.stopAdmission();

            try {

                var result = engine.shutdown(
                        gracefulTimeout,
                        cancellationTimeout
                );

                executionClean = result.clean();

                LOG.info(
                        "Worker execution shutdown result: {}",
                        result
                );

            } catch (RuntimeException exception) {

                LOG.warn(
                        "Execution shutdown failed: errorType={}",
                        exception.getClass().getSimpleName()
                );

                engine.close();
            }

            if (executionClean) {

                // Keep the reporting scheduler running
                // while completed results are drained.
                resultsDrained = awaitResults();
            }

        } finally {

            try {

                schedulerStopped = retryRuntime.stop(
                        schedulerStopTimeout
                );

                cleanShutdown =
                        executionClean
                                && resultsDrained
                                && schedulerStopped
                                && pending.isDrained()
                                && !Thread.currentThread()
                                        .isInterrupted();

            } catch (RuntimeException exception) {

                LOG.warn(
                        "Result scheduler shutdown failed: errorType={}",
                        exception.getClass().getSimpleName()
                );

            } finally {

                if (!cleanShutdown) {

                    lifecycle.suppressOfflineNotification();

                    LOG.warn(
                            "Worker shutdown incomplete: executionClean={}, resultsDrained={}, schedulerStopped={}",
                            executionClean,
                            resultsDrained,
                            schedulerStopped
                    );

                } else {

                    LOG.info(
                            "Worker execution and result reporting drained"
                    );
                }
            }
        }
    }

    private boolean awaitResults() {

        long deadline = System.nanoTime()
                + resultDrainTimeout.toNanos();

        while (!Thread.currentThread().isInterrupted()) {

            if (pending.isDrained()) {

                return true;
            }

            long remaining =
                    deadline - System.nanoTime();

            if (remaining <= 0) {

                return false;
            }

            try {

                TimeUnit.NANOSECONDS.sleep(
                        Math.min(
                                remaining,
                                TimeUnit.MILLISECONDS.toNanos(20)
                        )
                );

            } catch (InterruptedException exception) {

                Thread.currentThread().interrupt();

                return false;
            }
        }

        return false;
    }

    private static Duration validateTimeout(
            Duration timeout
    ) {

        Objects.requireNonNull(timeout);

        if (timeout.isNegative()
                || timeout.compareTo(
                        Duration.ofSeconds(60)
                ) > 0) {

            throw new IllegalArgumentException(
                    "Invalid execution runtime shutdown timeout"
            );
        }

        return timeout;
    }
}
