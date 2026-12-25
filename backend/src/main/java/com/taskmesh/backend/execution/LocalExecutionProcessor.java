package com.taskmesh.backend.execution;

import com.taskmesh.common.execution.HandlerExecutionOutcome;

import com.taskmesh.common.execution.JobHandlerException;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.springframework.stereotype.Service;

import java.time.Instant;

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
        PERSISTENCE_PENDING
    }

    private final ExecutionQueueService queueService;

    private final LocalHandlerExecutor handlerExecutor;

    private final ExecutionOutcomeService outcomeService;

    private record PendingOutcome(
            ExecutionLifecycleService.ClaimedExecution claim,
            HandlerExecutionOutcome outcome,
            Instant finishedAt
    ) {
    }

    private PendingOutcome pending;

    public LocalExecutionProcessor(
            ExecutionQueueService queueService,
            LocalHandlerExecutor handlerExecutor,
            ExecutionOutcomeService outcomeService
    ) {

        this.queueService = queueService;
        this.handlerExecutor = handlerExecutor;
        this.outcomeService = outcomeService;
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

            HandlerExecutionOutcome outcome;

            try {

                var context =
                        JobExecutionContextFactory.fromClaim(
                                claim
                        );

                outcome = handlerExecutor.runReserved(
                        context,
                        reservation
                );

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

            pending = new PendingOutcome(
                    claim,
                    outcome,
                    finishedAt
            );

            return persistPending();
        }
    }

    private Result persistPending() {

        PendingOutcome current = pending;

        ExecutionOutcomeService.Result result;

        try {

            result = outcomeService.complete(
                    current.claim(),
                    current.outcome(),
                    current.finishedAt()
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
}
