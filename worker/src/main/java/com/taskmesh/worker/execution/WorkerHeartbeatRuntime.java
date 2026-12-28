package com.taskmesh.worker.execution;

import com.taskmesh.common.worker.WorkerPresenceSnapshot;

import java.time.Duration;
import java.util.Objects;

import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

public final class WorkerHeartbeatRuntime
        implements AutoCloseable {

    private static final System.Logger LOGGER =
            System.getLogger(
                    WorkerHeartbeatRuntime.class.getName()
            );

    public record Statistics(
            long successfulPublications,
            long failedPublications,
            long lastAcknowledgedSequence,
            String lastFailure
    ) {}

    private final WorkerHeartbeatSnapshotFactory factory;

    private final WorkerHeartbeatHttpClient client;

    private final int intervalSeconds;

    private final ScheduledExecutorService scheduler;

    private volatile Statistics statistics =
            new Statistics(0L, 0L, 0L, null);

    private boolean started;

    private boolean closed;

    public WorkerHeartbeatRuntime(
            WorkerHeartbeatSnapshotFactory factory,
            WorkerHeartbeatHttpClient client,
            int intervalSeconds
    ) {

        this.factory = Objects.requireNonNull(factory);

        this.client = Objects.requireNonNull(client);

        if (intervalSeconds < 1
                || intervalSeconds > 300) {

            throw new IllegalArgumentException(
                    "Invalid heartbeat interval"
            );
        }

        this.intervalSeconds = intervalSeconds;

        this.scheduler =
                Executors.newSingleThreadScheduledExecutor(
                        runnable -> {

                            Thread thread = new Thread(
                                    runnable,
                                    "taskmesh-worker-heartbeat"
                            );

                            thread.setDaemon(true);

                            return thread;
                        }
                );
    }

    public synchronized void start() {

        if (closed) {

            throw new IllegalStateException(
                    "Heartbeat runtime is closed"
            );
        }

        if (started) {

            return;
        }

        scheduler.scheduleWithFixedDelay(
                () -> publishCycle(false),
                0,
                intervalSeconds,
                TimeUnit.SECONDS
        );

        started = true;
    }

    public synchronized boolean isRunning() {

        return started
                && !closed
                && !scheduler.isShutdown();
    }

    public boolean isTerminated() {

        return scheduler.isTerminated();
    }

    public Statistics statistics() {

        return statistics;
    }

    private void publishCycle(boolean closing) {

        if (factory.isDrainCompleted()) {

            return;
        }

        try {

            var snapshot = factory.nextSnapshot();

            if (closing) {

                snapshot = closedAdmission(snapshot);
            }

            Objects.requireNonNull(
                    client.publish(snapshot)
            );

            var previous = statistics;

            statistics = new Statistics(
                    previous.successfulPublications() + 1,
                    previous.failedPublications(),
                    snapshot.heartbeatSequence(),
                    null
            );

            if (!closing
                    && !snapshot.acceptingWork()
                    && snapshot.occupiedExecutionSlots() == 0
                    && snapshot.occupiedPendingResultSlots() == 0) {

                /*
                 * Recheck actual runtime reservations
                 * before requesting durable retirement.
                 *
                 * Retirement rejection does not turn a
                 * successful heartbeat into a failure.
                 */

                try {

                    factory.tryCompleteDrain();

                } catch (RuntimeException retirementFailure) {

                    LOGGER.log(
                            System.Logger.Level.WARNING,
                            "Worker retirement check failed: "
                                    + retirementFailure
                                            .getClass()
                                            .getSimpleName()
                    );
                }
            }

        } catch (RuntimeException exception) {

            var previous = statistics;

            String failure =
                    exception instanceof
                            WorkerHeartbeatHttpClient
                                    .HeartbeatException heartbeat

                            ? heartbeat.reason().name()

                            : exception.getClass()
                                    .getSimpleName();

            statistics = new Statistics(
                    previous.successfulPublications(),
                    previous.failedPublications() + 1,
                    previous.lastAcknowledgedSequence(),
                    failure
            );

            if (!closing

                    && exception instanceof
                            WorkerHeartbeatHttpClient
                                    .HeartbeatException notification

                    && notification.reason()
                            == WorkerHeartbeatHttpClient
                                    .FailureReason.DRAIN_REQUIRED) {

                /*
                 * The HTTP client validated the
                 * worker identity, instance and
                 * heartbeat sequence.
                 *
                 * This rejected publication does
                 * not advance the acknowledged
                 * sequence.
                 */

                try {

                    factory.beginDrain();

                    LOGGER.log(
                            System.Logger.Level.INFO,
                            "Worker entered graceful drain"
                    );

                } catch (RuntimeException drainFailure) {

                    LOGGER.log(
                            System.Logger.Level.ERROR,

                            "Worker drain coordination failed: "
                                    + drainFailure.getClass()
                                            .getSimpleName()
                    );
                }
            }

            // Do not log credentials, request bodies
            // or arbitrary exception messages.
            LOGGER.log(
                    System.Logger.Level.WARNING,
                    "Worker heartbeat publication failed: "
                            + failure
            );
        }
    }

    private static WorkerPresenceSnapshot closedAdmission(
            WorkerPresenceSnapshot snapshot
    ) {

        return new WorkerPresenceSnapshot(
                snapshot.workerId(),
                snapshot.workerInstanceId(),
                snapshot.heartbeatSequence(),
                snapshot.maxConcurrentJobs(),
                snapshot.occupiedExecutionSlots(),
                snapshot.pendingResultCapacity(),
                snapshot.occupiedPendingResultSlots(),
                false
        );
    }

    public synchronized boolean stop(
            Duration terminationTimeout
    ) {

        Objects.requireNonNull(terminationTimeout);

        if (terminationTimeout.isNegative()
                || terminationTimeout.compareTo(
                        Duration.ofSeconds(60)
                ) > 0) {

            throw new IllegalArgumentException(
                    "Invalid heartbeat shutdown timeout"
            );
        }

        if (closed) {

            return scheduler.isTerminated();
        }

        closed = true;

        scheduler.shutdownNow();

        boolean terminated;

        try {

            terminated = scheduler.awaitTermination(
                    terminationTimeout.toNanos(),
                    TimeUnit.NANOSECONDS
            );

        } catch (InterruptedException exception) {

            Thread.currentThread().interrupt();

            return false;
        }

        if (!terminated) {

            LOGGER.log(
                    System.Logger.Level.WARNING,
                    "Heartbeat scheduler did not terminate"
            );

            // Never send a final heartbeat concurrently
            // with an unfinished periodic publication.
            return false;
        }

        if (started
                && !Thread.currentThread().isInterrupted()) {

            // Best-effort final heartbeat with a new
            // sequence and admission explicitly closed.
            publishCycle(true);
        }

        return true;
    }

    @Override
    public void close() {

        stop(Duration.ofSeconds(5));
    }
}
