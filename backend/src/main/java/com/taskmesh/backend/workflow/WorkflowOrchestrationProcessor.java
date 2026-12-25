package com.taskmesh.backend.workflow;

import org.springframework.stereotype.Service;

import org.springframework.transaction.annotation.Isolation;
import org.springframework.transaction.annotation.Transactional;

import java.util.Objects;

@Service
public class WorkflowOrchestrationProcessor {

    public record Result(
            long runId,
            int reconciledNodes,
            int releasedNodes,
            int skippedNodes
    ) {

        public Result(
                long runId,
                int reconciledNodes,
                int releasedNodes
        ) {

            this(
                    runId,
                    reconciledNodes,
                    releasedNodes,
                    0
            );
        }
    }

    private final WorkflowOutcomeReconciliationService reconciliation;

    private final WorkflowFailurePropagationService propagation;

    private final WorkflowNodeReleaseService releaseService;

    private final WorkflowFinalizationService finalization;

    private final WorkflowCancellationService cancellation;

    public WorkflowOrchestrationProcessor(
            WorkflowOutcomeReconciliationService reconciliation,
            WorkflowFailurePropagationService propagation,
            WorkflowNodeReleaseService releaseService,
            WorkflowFinalizationService finalization,
            WorkflowCancellationService cancellation
    ) {

        this.reconciliation =
                Objects.requireNonNull(reconciliation);

        this.propagation =
                Objects.requireNonNull(propagation);

        this.releaseService =
                Objects.requireNonNull(releaseService);

        this.finalization =
                Objects.requireNonNull(finalization);

        this.cancellation =
                Objects.requireNonNull(cancellation);
    }

    @Transactional(isolation = Isolation.READ_COMMITTED)
    public Result process(
            long runId,
            int releaseLimit
    ) {

        if (runId <= 0
                || releaseLimit < 1
                || releaseLimit >
                    WorkflowNodeReleaseService.MAX_RELEASE_BATCH) {

            throw new IllegalArgumentException(
                    "Invalid workflow processing request"
            );
        }

        var reconciled =
                reconciliation.reconcile(runId);

        int cancellationChanges =
                cancellation.advance(runId);

        int additionalReconciled =

                cancellationChanges > 0

                        ? reconciliation.reconcile(runId).size()

                        : 0;

        var skipped =
                propagation.propagate(runId);

        var released =
                releaseService.releaseReady(
                        runId,
                        releaseLimit
                );

        finalization.finalizeIfComplete(runId);

        return new Result(
                runId,
                reconciled.size() + additionalReconciled,
                released.size(),
                skipped.size()
        );
    }
}
