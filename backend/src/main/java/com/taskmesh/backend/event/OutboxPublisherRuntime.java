package com.taskmesh.backend.event;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.springframework.context.SmartLifecycle;

import java.util.Objects;
import java.util.UUID;

import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.Executors;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.Semaphore;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;

public final class OutboxPublisherRuntime
        implements SmartLifecycle, AutoCloseable {

    private static final Logger log =
            LoggerFactory.getLogger(
                    OutboxPublisherRuntime.class
            );

    private final OutboxClaimService claimService;
    private final OutboxPublicationStateService publicationState;
    private final OutboxKafkaPublisher publisher;

    private final int batchSize;
    private final int workerCount;
    private final long pollIntervalMs;
    private final long initialDelayMs;
    private final int claimTimeoutSeconds;
    private final long shutdownGraceMs;

    private final String publisherId =
            "taskmesh-" + UUID.randomUUID();

    private volatile RuntimeState active;

    private record RuntimeState(
            ScheduledExecutorService coordinator,
            ExecutorService workers,
            Semaphore capacity
    ) {}

    public OutboxPublisherRuntime(
            OutboxClaimService claimService,
            OutboxPublicationStateService publicationState,
            OutboxKafkaPublisher publisher,
            int batchSize,
            int workerCount,
            long pollIntervalMs,
            long initialDelayMs,
            int claimTimeoutSeconds,
            long shutdownGraceMs
    ) {

        this.claimService = Objects.requireNonNull(claimService);
        this.publicationState =
                Objects.requireNonNull(publicationState);
        this.publisher = Objects.requireNonNull(publisher);

        validateConfiguration(
                batchSize,
                workerCount,
                pollIntervalMs,
                initialDelayMs,
                claimTimeoutSeconds,
                shutdownGraceMs
        );

        this.batchSize = batchSize;
        this.workerCount = workerCount;
        this.pollIntervalMs = pollIntervalMs;
        this.initialDelayMs = initialDelayMs;
        this.claimTimeoutSeconds = claimTimeoutSeconds;
        this.shutdownGraceMs = shutdownGraceMs;
    }

    @Override
    public synchronized void start() {

        if (active != null) {
            return;
        }

        var coordinator =
                Executors.newSingleThreadScheduledExecutor(
                        Thread.ofPlatform()
                                .daemon()
                                .name("taskmesh-outbox-poller-", 0)
                                .factory()
                );

        var workers = new ThreadPoolExecutor(
                workerCount,
                workerCount,
                0L,
                TimeUnit.MILLISECONDS,
                new ArrayBlockingQueue<>(workerCount),
                Thread.ofPlatform()
                        .daemon()
                        .name("taskmesh-outbox-worker-", 0)
                        .factory()
        );

        var state = new RuntimeState(
                coordinator,
                workers,
                new Semaphore(workerCount)
        );

        active = state;

        coordinator.scheduleWithFixedDelay(
                () -> poll(state),
                initialDelayMs,
                pollIntervalMs,
                TimeUnit.MILLISECONDS
        );

        log.info(
                "Outbox publisher started: id={}, workers={}",
                publisherId,
                workerCount
        );
    }

    void pollOnce() {

        var state = active;

        if (state != null) {
            poll(state);
        }
    }

    private void poll(RuntimeState state) {

        if (active != state) {
            return;
        }

        try {

            int recovered =
                    publicationState.recoverExpiredClaims(
                            batchSize
                    );

            if (recovered > 0) {
                log.info(
                        "Recovered {} expired outbox claims",
                        recovered
                );
            }

        } catch (RuntimeException exception) {

            log.warn(
                    "Outbox recovery failed: {}",
                    exception.getClass().getSimpleName()
            );

            return;
        }

        int dispatchLimit =
                Math.min(batchSize, workerCount);

        for (int i = 0; i < dispatchLimit; i++) {

            if (active != state
                    || !state.capacity().tryAcquire()) {

                break;
            }

            try {

                state.workers().execute(
                        () -> publishOne(state)
                );

            } catch (RejectedExecutionException exception) {

                state.capacity().release();

                break;
            }
        }
    }

    private void publishOne(RuntimeState state) {

        try {

            if (active != state
                    || Thread.currentThread().isInterrupted()) {

                return;
            }

            // Claim only after a worker has started.
            // Never create a backlog of claimed events.
            var claims = claimService.claim(
                    publisherId,
                    1,
                    claimTimeoutSeconds
            );

            if (claims.isEmpty()) {
                return;
            }

            var claim = claims.getFirst();

            if (active != state
                    || Thread.currentThread().isInterrupted()) {

                // The abandoned claim remains recoverable.
                return;
            }

            var result = publisher.publish(claim);

            log.debug(
                    "Outbox publication result: eventId={}, result={}",
                    claim.eventId(),
                    result
            );

        } catch (RuntimeException exception) {

            // Do not terminate the polling runtime.
            // Any unfinished claim will expire and recover.
            log.warn(
                    "Outbox worker failed: {}",
                    exception.getClass().getSimpleName()
            );

        } finally {

            state.capacity().release();
        }
    }

    int inFlight() {

        var state = active;

        return state == null
                ? 0
                : workerCount
                    - state.capacity().availablePermits();
    }

    @Override
    public synchronized void stop() {

        var state = active;

        if (state == null) {
            return;
        }

        // Prevent new work before shutting down executors.
        active = null;

        state.coordinator().shutdownNow();
        state.workers().shutdown();

        try {

            if (!state.workers().awaitTermination(
                    shutdownGraceMs,
                    TimeUnit.MILLISECONDS
            )) {

                state.workers().shutdownNow();

                if (!state.workers().awaitTermination(
                        2,
                        TimeUnit.SECONDS
                )) {

                    log.warn(
                            "Outbox workers did not terminate within shutdown allowance"
                    );
                }
            }

            state.coordinator().awaitTermination(
                    1,
                    TimeUnit.SECONDS
            );

        } catch (InterruptedException exception) {

            state.workers().shutdownNow();

            Thread.currentThread().interrupt();
        }

        log.info("Outbox publisher stopped");
    }

    @Override
    public boolean isRunning() {
        return active != null;
    }

    @Override
    public boolean isAutoStartup() {
        return true;
    }

    @Override
    public int getPhase() {
        return Integer.MAX_VALUE;
    }

    @Override
    public void close() {
        stop();
    }

    private static void validateConfiguration(
            int batchSize,
            int workerCount,
            long pollIntervalMs,
            long initialDelayMs,
            int claimTimeoutSeconds,
            long shutdownGraceMs
    ) {

        if (batchSize < 1 || batchSize > 100) {
            throw new IllegalArgumentException(
                    "Outbox batch size must be between 1 and 100"
            );
        }

        if (workerCount < 1 || workerCount > 8) {
            throw new IllegalArgumentException(
                    "Outbox worker count must be between 1 and 8"
            );
        }

        if (pollIntervalMs < 100 || pollIntervalMs > 60000) {
            throw new IllegalArgumentException(
                    "Invalid outbox polling interval"
            );
        }

        if (initialDelayMs < 0 || initialDelayMs > 60000) {
            throw new IllegalArgumentException(
                    "Invalid outbox initial delay"
            );
        }

        if (claimTimeoutSeconds < 160
                || claimTimeoutSeconds > 3600) {

            throw new IllegalArgumentException(
                    "Outbox claim timeout must be between 160 and 3600 seconds"
            );
        }

        if (shutdownGraceMs < 0 || shutdownGraceMs > 20000) {
            throw new IllegalArgumentException(
                    "Invalid outbox shutdown allowance"
            );
        }
    }
}
