package com.taskmesh.backend.execution;

import java.util.Objects;

import com.taskmesh.backend.execution
        .DistributedExecutionLeaseRecoveryDiscoveryService.Candidate;

/**
 * Coordinates bounded expired lease recovery.
 *
 * Discovery is advisory. Transactional recovery remains
 * responsible for authoritative ownership validation.
 */
public final class DistributedExecutionLeaseRecoveryCoordinator {

    private final DistributedRuntimeBatchProcessor processor;

    private final DistributedExecutionLeaseRecoveryDiscoveryService
            discovery;

    private final DistributedExecutionLeaseRecoveryService recovery;

    private final DistributedRuntimeRecoverySweep<Candidate> recoverySweep;

    public DistributedExecutionLeaseRecoveryCoordinator(

            DistributedRuntimeBatchProcessor processor,

            DistributedExecutionLeaseRecoveryDiscoveryService discovery,

            DistributedExecutionLeaseRecoveryService recovery

    ) {

        this.processor = Objects.requireNonNull(processor);

        this.discovery = Objects.requireNonNull(discovery);

        this.recovery = Objects.requireNonNull(recovery);

        this.recoverySweep = new DistributedRuntimeRecoverySweep<>(
                processor,
                discovery::discoverAfter,
                Candidate::executionRowId
        );
    }

    public record RunResult(

            DistributedRuntimeBatchProcessor.RunResult<Void> processing,

            int retiredIncarnations

    ) {

        public RunResult {

            Objects.requireNonNull(processing);

            if (retiredIncarnations < 0

                    || retiredIncarnations > processing.skipped()) {

                throw new IllegalArgumentException(
                        "Invalid retired incarnation count"
                );
            }
        }

        public int discovered() {

            return processing.discovered();
        }

        public int recovered() {

            return processing.applied();
        }

        public int staleOrProtected() {

            return processing.skipped()
                    - retiredIncarnations;
        }

        public int failed() {

            return processing.failed();
        }

        public boolean degraded() {

            return processing.degraded()
                    || retiredIncarnations > 0;
        }
    }

    /**
     * Processes one bounded expired ownership batch.
     *
     * Retired worker incarnations remain visible as
     * unresolved ownership anomalies.
     *
     * They must not release capacity belonging to
     * replacement worker instances.
     */
    public synchronized RunResult runOnce() {

        int[] retiredIncarnations = {0};

        var processing = recoverySweep.runOnce(

                candidate -> {

                    if (!candidate.workerIncarnationMatches()) {

                        retiredIncarnations[0]++;

                        return false;
                    }

                    return recovery.recover(candidate);
                }
        );

        return new RunResult(

                processing,

                retiredIncarnations[0]
        );
    }
}
