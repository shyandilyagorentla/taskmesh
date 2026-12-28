package com.taskmesh.worker.execution;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.springframework.beans.factory.DisposableBean;

import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;

import org.springframework.core.annotation.Order;

import java.time.Duration;

import java.util.Objects;
import java.util.Optional;

import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * Bounded worker-pull execution runtime.
 *
 * Each lane can claim and execute at most one
 * assignment at a time.
 */
@Order(4)
public final class WorkerClaimPollingRuntime
        implements ApplicationRunner, DisposableBean {

    private static final Logger LOG =
            LoggerFactory.getLogger(
                    WorkerClaimPollingRuntime.class
            );

    private final WorkerExecutionClaimClient client;

    private final WorkerExecutionRuntime runtime;

    private final ScheduledExecutorService scheduler;

    private final int lanes;

    private final long intervalMs;

    private volatile boolean running;

    private boolean started;

    private boolean closed;

    public WorkerClaimPollingRuntime(
            WorkerExecutionClaimClient client,
            WorkerExecutionRuntime runtime,
            int lanes,
            Duration interval
    ) {

        this.client = Objects.requireNonNull(client);

        this.runtime = Objects.requireNonNull(runtime);

        Objects.requireNonNull(interval);

        if (lanes < 1 || lanes > 64) {

            throw new IllegalArgumentException(
                    "Invalid worker claim lane count"
            );
        }

        if (interval.compareTo(
                Duration.ofMillis(100)
        ) < 0

                || interval.compareTo(
                        Duration.ofSeconds(60)
                ) > 0) {

            throw new IllegalArgumentException(
                    "Invalid worker claim polling interval"
            );
        }

        this.lanes = lanes;

        this.intervalMs = interval.toMillis();

        this.scheduler =
                Executors.newScheduledThreadPool(
                        lanes,

                        Thread.ofPlatform()
                                .daemon(true)
                                .name(
                                        "taskmesh-worker-claim-",
                                        0
                                )
                                .factory()
                );
    }

    @Override
    public synchronized void run(
            ApplicationArguments arguments
    ) {

        if (closed) {

            throw new IllegalStateException(
                    "Worker claim polling is closed"
            );
        }

        if (started) {

            return;
        }

        if (!runtime.isAccepting()
                && !runtime.isDraining()) {

            throw new IllegalStateException(
                    "Claim polling requires an active execution runtime"
            );
        }

        /*
         * A heartbeat can receive a drain command
         * before claim polling starts.
         *
         * Starting the polling scheduler remains
         * safe: pollOnce checks runtime admission.
         */

        started = true;

        running = true;

        try {

            for (int lane = 0; lane < lanes; lane++) {

                scheduler.scheduleWithFixedDelay(

                        this::pollOnce,

                        intervalMs,

                        intervalMs,

                        TimeUnit.MILLISECONDS
                );
            }

        } catch (RuntimeException exception) {

            running = false;

            scheduler.shutdownNow();

            throw exception;
        }

        LOG.info(

                "Worker automatic claim polling started: "
                        + "lanes={}, intervalMs={}",

                lanes,

                intervalMs
        );
    }

    void pollOnce() {

        if (!running || !runtime.isAccepting()) {

            return;
        }

        try {

            var result = runtime.claimAndExecute(
                    () -> running
                            ? client.claimNext()
                            : Optional.empty()
            );

            if (result.isPresent()) {

                LOG.info(
                        "Claimed execution completed locally; "
                                + "result awaiting durable reporting"
                );
            }

        } catch (
                WorkerExecutionClaimClient.ClaimException exception
        ) {

            if (running) {

                LOG.warn(

                        "Worker claim request failed: "
                                + "reason={}, httpStatus={}",

                        exception.reason(),

                        exception.httpStatus()
                );
            }

        } catch (RuntimeException exception) {

            LOG.warn(

                    "Worker claim execution failed: errorType={}",

                    exception.getClass().getSimpleName()
            );
        }
    }

    public boolean isRunning() {

        return running;
    }

    public int lanes() {

        return lanes;
    }

    @Override
    public synchronized void destroy() {

        if (closed) {

            return;
        }

        closed = true;

        running = false;

        /*
         * Stop new polling without interrupting
         * handlers already executing.
         */
        scheduler.shutdown();

        if (started) {

            /*
             * Existing claims use a bounded HTTP timeout.
             * Wait for their admission decisions before
             * shutting down execution admission.
             */
            runtime.awaitClaimAdmission();

            runtime.stopAdmission();
        }

        /*
         * Spring destroys this dependent bean before
         * the execution runtime.
         *
         * The execution runtime remains responsible for
         * draining handlers and pending results.
         */
        LOG.info(
                "Worker automatic claim polling stopped"
        );
    }
}
