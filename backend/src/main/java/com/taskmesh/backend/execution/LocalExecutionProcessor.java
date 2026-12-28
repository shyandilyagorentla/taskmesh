package com.taskmesh.backend.execution;

import com.taskmesh.common.execution.HandlerExecutionOutcome;

import com.taskmesh.common.execution.JobHandlerException;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.springframework.stereotype.Service;
import org.springframework.beans.factory.annotation.Autowired;

import org.springframework.transaction.support.TransactionSynchronizationManager;

import java.time.Instant;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

@Service
public class LocalExecutionProcessor {

    private static final Logger log =
            LoggerFactory.getLogger(
                    LocalExecutionProcessor.class
            );

    public enum Result {

        IDLE,
        NO_CAPACITY,
        APPLIED,
        STALE_OR_MISSING,
        HANDLER_STOP_PENDING,
        PERSISTENCE_PENDING
    }

    private final ExecutionQueueService queueService;

    private final LocalHandlerExecutor handlerExecutor;

    private final ExecutionOutcomeService outcomeService;

    private final LocalCancellationMonitor cancellationMonitor;

    private final LocalExecutionLogRecorder logRecorder;

    private record PendingOutcome(
            ExecutionLifecycleService.ClaimedExecution claim,
            HandlerExecutionOutcome outcome,
            Instant finishedAt,
            CompletableFuture<Instant> handlerReleasedAt
    ) {
    }

    private PendingOutcome pending;

    public LocalExecutionProcessor(
            ExecutionQueueService queueService,
            LocalHandlerExecutor handlerExecutor,
            ExecutionOutcomeService outcomeService
    ) {

        this(
                queueService,
                handlerExecutor,
                outcomeService,
                null
        );
    }

    public LocalExecutionProcessor(
            ExecutionQueueService queueService,
            LocalHandlerExecutor handlerExecutor,
            ExecutionOutcomeService outcomeService,
            LocalCancellationMonitor cancellationMonitor
    ) {

        this(
                queueService,
                handlerExecutor,
                outcomeService,
                cancellationMonitor,
                null
        );
    }

    @Autowired
    public LocalExecutionProcessor(
            ExecutionQueueService queueService,
            LocalHandlerExecutor handlerExecutor,
            ExecutionOutcomeService outcomeService,
            LocalCancellationMonitor cancellationMonitor,
            LocalExecutionLogRecorder logRecorder
    ) {

        this.queueService = queueService;

        this.handlerExecutor = handlerExecutor;

        this.outcomeService = outcomeService;

        this.cancellationMonitor = cancellationMonitor;

        this.logRecorder = logRecorder;
    }

    public synchronized Result processNext(int batchSize) {

        if (batchSize < 1 || batchSize > 100) {

            throw new IllegalArgumentException(
                    "Batch size must be between 1 and 100"
            );
        }

        // Never claim more work while a previous
        // execution outcome remains uncommitted.
        if (pending != null) {

            return persistPending();
        }

        var available = handlerExecutor.tryReserve();

        if (available.isEmpty()) {

            return Result.NO_CAPACITY;
        }

        try (var reservation = available.orElseThrow()) {

            // Recover durable retry state before
            // discovering and claiming queued work.
            queueService.advanceRetries(batchSize);

            queueService.enqueueDue(
                    Instant.now(),
                    batchSize
            );

            var claimed = queueService.claimNext(
                    Instant.now(),
                    batchSize
            );

            if (claimed.isEmpty()) {

                return Result.IDLE;
            }

            var claim = claimed.orElseThrow();

            if (logRecorder != null) {

                recordDiagnostic(
                        claim,
                        () -> logRecorder.recordStarted(claim)
                );
            }

            HandlerExecutionOutcome outcome;

            try {

                var context =
                        JobExecutionContextFactory.fromClaim(
                                claim
                        );

                try (
                        LocalCancellationMonitor.Registration
                                registration =
                                cancellationMonitor == null

                                ? () -> {}

                                : cancellationMonitor.track(
                                        claim,
                                        context.control()
                                )
                ) {

                    outcome = handlerExecutor.runReserved(
                            context,
                            reservation
                    );
                }

            } catch (IllegalArgumentException exception) {

                outcome = HandlerExecutionOutcome.failure(
                        JobHandlerException.Code.INVALID_PAYLOAD,
                        "Invalid execution context"
                );
            }

            Instant finishedAt = Instant.now();

            // Protect persisted timestamps from a
            // backwards adjustment of the wall clock.
            if (finishedAt.isBefore(claim.startedAt())) {

                finishedAt = claim.startedAt();
            }

            /*
             * Closing an unused reservation releases
             * it immediately. A submitted reservation
             * remains occupied until the actual handler
             * thread exits.
             */
            reservation.close();

            var releasedAt = reservation.released()
                    .thenApply(ignored -> Instant.now())
                    .toCompletableFuture();

            pending = new PendingOutcome(
                    claim,
                    outcome,
                    finishedAt,
                    releasedAt
            );

            return persistPending();
        }
    }

    private Result persistPending() {

        PendingOutcome current = pending;

        Instant releasedAt;

        try {

            releasedAt = current.handlerReleasedAt()
                    .get(
                            100,
                            TimeUnit.MILLISECONDS
                    );

        } catch (TimeoutException exception) {

            /*
             * Do not persist a terminal outcome or
             * claim more work while the previous
             * handler is still executing.
             */
            return Result.HANDLER_STOP_PENDING;

        } catch (InterruptedException exception) {

            Thread.currentThread().interrupt();

            return Result.HANDLER_STOP_PENDING;

        } catch (ExecutionException exception) {

            log.error(
                    "Handler release confirmation failed: errorType={}",
                    exception.getClass().getSimpleName()
            );

            return Result.HANDLER_STOP_PENDING;
        }

        Instant finishedAt = releasedAt.isAfter(
                current.finishedAt()
        )

                ? releasedAt

                : current.finishedAt();

        ExecutionOutcomeService.Result result;

        try {

            result = outcomeService.complete(
                    current.claim(),
                    current.outcome(),
                    finishedAt
            );

        } catch (RuntimeException exception) {

            log.error(
                    "Execution outcome persistence pending: executionId={}, errorType={}",
                    current.claim().executionId(),
                    exception.getClass().getSimpleName()
            );

            return Result.PERSISTENCE_PENDING;
        }

        pending = null;

        if (result ==
                ExecutionOutcomeService.Result.APPLIED) {

            if (logRecorder != null) {

                recordDiagnostic(
                        current.claim(),
                        () -> logRecorder.recordCommittedOutcome(
                                current.claim(),
                                current.outcome(),
                                finishedAt
                        )
                );
            }

            log.info(
                    "Execution outcome committed: executionId={}",
                    current.claim().executionId()
            );

            return Result.APPLIED;
        }

        log.warn(
                "Execution outcome no longer matches claim: executionId={}",
                current.claim().executionId()
        );

        return Result.STALE_OR_MISSING;
    }

    /**
     * Diagnostic failures must never trigger handler
     * reexecution or change a committed outcome.
     */
    private void recordDiagnostic(
            ExecutionLifecycleService.ClaimedExecution claim,
            Runnable operation
    ) {

        /*
         * Normal processor invocations are outside
         * transactions. An unexpected surrounding
         * transaction could leave claim/outcome changes
         * uncommitted. Do not publish a committed
         * diagnostic in that situation.
         */
        if (TransactionSynchronizationManager
                .isActualTransactionActive()) {

            log.warn(
                    "Execution diagnostic skipped inside transaction: executionId={}",
                    claim.executionId()
            );

            return;
        }

        try {

            operation.run();

        } catch (RuntimeException exception) {

            log.warn(
                    "Execution diagnostic persistence failed: executionId={}, errorType={}",
                    claim.executionId(),
                    exception.getClass().getSimpleName()
            );
        }
    }
}
