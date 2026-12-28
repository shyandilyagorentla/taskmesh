package com.taskmesh.backend.worker.presence;

import static com.taskmesh.backend.observability.RuntimeMetrics.Operation.*;
import static com.taskmesh.backend.observability.RuntimeMetrics.Outcome.*;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.springframework.scheduling.annotation.Scheduled;

import java.util.Objects;

import static com.taskmesh.backend.worker.presence
        .WorkerPresenceReconciliationPolicy.Outcome.*;

public class WorkerPresenceReconciliationScheduler {

    private static final Logger log =
            LoggerFactory.getLogger(
                    WorkerPresenceReconciliationScheduler.class
            );

    private final WorkerPresenceReconciliationBatchService
            batches;

    private final int batchSize;

    private com.taskmesh.backend.observability.RuntimeMetrics runtimeMetrics =
            com.taskmesh.backend.observability.RuntimeMetrics.disabled();

    @org.springframework.beans.factory.annotation.Autowired(required = false)
    void configureRuntimeMetrics(com.taskmesh.backend.observability.RuntimeMetrics metrics) {
        this.runtimeMetrics = metrics;
    }

    public WorkerPresenceReconciliationScheduler(
            WorkerPresenceReconciliationBatchService batches,
            int batchSize
    ) {

        this.batches = Objects.requireNonNull(batches);

        if (batchSize < 1
                || batchSize >
                    WorkerPresenceReconciliationBatchService
                            .MAX_BATCH_SIZE) {

            throw new IllegalArgumentException(
                    "Reconciliation batch size must be between 1 and 100"
            );
        }

        this.batchSize = batchSize;
    }

    @Scheduled(
            fixedDelayString =
                    "${taskmesh.worker.presence.reconciliation.fixed-delay-ms:30000}",

            initialDelayString =
                    "${taskmesh.worker.presence.reconciliation.initial-delay-ms:30000}"
    )
    public void runScheduledBatch() {

        try {

            var result = runtimeMetrics.observe(PRESENCE_RECONCILIATION,
                    () -> batches.runBatch(batchSize),
                    value -> value.failed() > 0 || value.count(LOOKUP_FAILED) > 0
                            || value.count(INVALID_PRESENCE) > 0
                            || value.count(MISSING_BEYOND_GRACE) > 0
                            || value.count(INSTANCE_MISMATCH) > 0 || value.count(CAPACITY_MISMATCH) > 0
                            || value.count(ADMISSION_CONFLICT) > 0 || value.count(INVALID_DURABLE_STATE) > 0 ? DEGRADED : SUCCESS);

            boolean degraded =
                    result.failed() > 0
                    || result.count(LOOKUP_FAILED) > 0
                    || result.count(INVALID_PRESENCE) > 0
                    || result.count(MISSING_BEYOND_GRACE) > 0
                    || result.count(INSTANCE_MISMATCH) > 0
                    || result.count(CAPACITY_MISMATCH) > 0
                    || result.count(ADMISSION_CONFLICT) > 0
                    || result.count(INVALID_DURABLE_STATE) > 0;

            if (degraded) {

                log.warn(
                        "Worker reconciliation degraded: "
                                + "discovered={}, reconciled={}, "
                                + "disappeared={}, failed={}, "
                                + "outcomes={}, sweepCompleted={}",

                        result.discovered(),
                        result.reconciled(),
                        result.disappeared(),
                        result.failed(),
                        result.outcomes(),
                        result.sweepCompleted()
                );

            } else {

                log.debug(
                        "Worker reconciliation completed: "
                                + "discovered={}, reconciled={}, "
                                + "outcomes={}, nextCursor={}, "
                                + "sweepCompleted={}",

                        result.discovered(),
                        result.reconciled(),
                        result.outcomes(),
                        result.nextCursor(),
                        result.sweepCompleted()
                );
            }

        } catch (RuntimeException exception) {

            // Preserve scheduler availability when
            // discovery or infrastructure operations fail.
            log.error(
                    "Worker reconciliation batch failed: errorType={}",

                    exception.getClass()
                            .getSimpleName()
            );
        }
    }
}
