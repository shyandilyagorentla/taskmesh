package com.taskmesh.backend.execution;

import java.util.EnumMap;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

import com.taskmesh.backend.execution
        .DistributedWorkerResultDiscoveryService.Candidate;

import com.taskmesh.backend.execution
        .DistributedWorkerResultDiscoveryService.Cursor;

import com.taskmesh.backend.execution
        .DistributedWorkerResultReconciliationService.Diagnosis;

/**
 * Coordinates bounded retry advancement and conservative
 * reconciliation of durable worker result receipts.
 *
 * Lifecycle mutations retain independent transactions.
 */
public final class DistributedRetryReconciliationCoordinator {

    private final DistributedRuntimeBatchProcessor processor;

    private final DistributedExecutionRetryService retry;

    private final DistributedRuntimeRecoverySweep<
            DistributedExecutionRetryService.Candidate> retrySweep;

    private final DistributedWorkerResultDiscoveryService discovery;

    private final DistributedWorkerResultReconciliationService reconciliation;

    private Optional<Cursor> nextCursor = Optional.empty();

    public DistributedRetryReconciliationCoordinator(

            DistributedRuntimeBatchProcessor processor,

            DistributedExecutionRetryService retry,

            DistributedWorkerResultDiscoveryService discovery,

            DistributedWorkerResultReconciliationService reconciliation

    ) {

        this.processor = Objects.requireNonNull(processor);

        this.retry = Objects.requireNonNull(retry);

        this.retrySweep = new DistributedRuntimeRecoverySweep<>(
                processor,
                retry::discoverAfter,
                DistributedExecutionRetryService.Candidate::executionRowId
        );

        this.discovery = Objects.requireNonNull(discovery);

        this.reconciliation =
                Objects.requireNonNull(reconciliation);
    }

    public record RunResult(

            DistributedRuntimeBatchProcessor.RunResult<Void>
                    retry,

            DistributedRuntimeBatchProcessor.RunResult<Cursor>
                    reconciliation,

            Map<Diagnosis, Integer> diagnoses

    ) {

        public RunResult {

            Objects.requireNonNull(retry);

            Objects.requireNonNull(reconciliation);

            diagnoses = Map.copyOf(diagnoses);
        }

        public int advanced() {

            return retry.applied();
        }

        public int rejected() {

            return reconciliation.applied();
        }

        public int count(Diagnosis diagnosis) {

            return diagnoses.getOrDefault(diagnosis, 0);
        }

        public int unresolvedAnomalies() {

            return count(Diagnosis.RETIRED_WORKER_INCARNATION)

                    + count(Diagnosis.INVALID_COMPLETION_TIME)

                    + count(Diagnosis.OWNERSHIP_INCONSISTENT);
        }

        public int mutations() {

            return advanced() + rejected();
        }

        public boolean degraded() {

            return retry.degraded()

                    || reconciliation.degraded()

                    || unresolvedAnomalies() > 0;
        }
    }

    /**
     * Retry advancement uses one bounded batch.
     *
     * Reconciliation uses an independent paginated sweep
     * so unresolved historical receipts do not permanently
     * block later candidates within a finite backlog.
     */
    public synchronized RunResult runOnce() {

        var retryResult = retrySweep.runOnce(retry::advance
        );

        Map<Diagnosis, Integer> diagnoses =
                new EnumMap<>(Diagnosis.class);

        var reconciliationResult =
                processor.<Candidate, Cursor>run(

                        nextCursor,

                        (limit, cursor) -> {

                            var page = discovery.discover(

                                    limit,

                                    cursor.orElse(null)
                            );

                            return new DistributedRuntimeBatchProcessor.Page<>(

                                    page.candidates(),

                                    page.nextCursor()
                            );
                        },

                        candidate -> {

                            Diagnosis diagnosis =
                                    Objects.requireNonNull(

                                            reconciliation.inspect(
                                                    candidate
                                            )
                                    );

                            diagnoses.merge(
                                    diagnosis,
                                    1,
                                    Integer::sum
                            );

                            /*
                             * Diagnostic results are advisory.
                             *
                             * The transactional rejection service
                             * must revalidate superseded ownership.
                             */

                            if (diagnosis
                                    == Diagnosis.SUPERSEDED_OWNERSHIP) {

                                return reconciliation.rejectSuperseded(
                                        candidate
                                );
                            }

                            return false;
                        }
                );

        nextCursor = reconciliationResult.nextCursor();

        return new RunResult(

                retryResult,

                reconciliationResult,

                diagnoses
        );
    }

    public synchronized Optional<Cursor> continuationCursor() {

        return nextCursor;
    }
}
