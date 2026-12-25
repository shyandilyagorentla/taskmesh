package com.taskmesh.backend.execution;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Objects;
import java.util.Optional;

/**
 * Coordinates bounded assignment lifecycle recovery.
 *
 * Each underlying lifecycle operation retains its
 * independent transactional boundary.
 */
public final class DistributedAssignmentRecoveryCoordinator {

    private static final Logger log =
            LoggerFactory.getLogger(
                    DistributedAssignmentRecoveryCoordinator.class
            );

    private final DistributedRuntimeSettings settings;

    private final DistributedRuntimeBatchProcessor processor;

    private final DistributedAssignmentIntentExpirationService expiration;

    private final DistributedAssignmentIntentObsolescenceService obsolescence;

    private final DistributedAssignmentOutboxRecoveryService outbox;

    private final DistributedRuntimeRecoverySweep<
            DistributedAssignmentIntentExpirationService.Candidate>
            expirationSweep;

    private final DistributedRuntimeRecoverySweep<
            DistributedAssignmentIntentObsolescenceService.Candidate>
            obsolescenceSweep;

    public DistributedAssignmentRecoveryCoordinator(
            DistributedRuntimeSettings settings,
            DistributedRuntimeBatchProcessor processor,
            DistributedAssignmentIntentExpirationService expiration,
            DistributedAssignmentIntentObsolescenceService obsolescence,
            DistributedAssignmentOutboxRecoveryService outbox
    ) {

        this.settings = Objects.requireNonNull(settings);

        this.processor = Objects.requireNonNull(processor);

        this.expiration = Objects.requireNonNull(expiration);

        this.obsolescence = Objects.requireNonNull(obsolescence);

        this.outbox = Objects.requireNonNull(outbox);

        this.expirationSweep = new DistributedRuntimeRecoverySweep<>(
                processor,
                expiration::discoverAfter,
                DistributedAssignmentIntentExpirationService.Candidate
                        ::executionRowId
        );

        this.obsolescenceSweep = new DistributedRuntimeRecoverySweep<>(
                processor,
                obsolescence::discoverAfter,
                DistributedAssignmentIntentObsolescenceService.Candidate
                        ::executionRowId
        );
    }

    public record RunResult(

            DistributedRuntimeBatchProcessor.RunResult<Void>
                    expiration,

            DistributedRuntimeBatchProcessor.RunResult<Void>
                    obsolescence,

            int suppressed,

            Optional<String> suppressionFailure

    ) {

        public RunResult {

            Objects.requireNonNull(expiration);

            Objects.requireNonNull(obsolescence);

            Objects.requireNonNull(suppressionFailure);

            if (suppressed < 0) {

                throw new IllegalArgumentException(
                        "Invalid suppression count"
                );
            }
        }

        public int expired() {

            return expiration.applied();
        }

        public int obsolete() {

            return obsolescence.applied();
        }

        public int failedCandidates() {

            return expiration.failed()
                    + obsolescence.failed();
        }

        public int mutations() {

            return expired()
                    + obsolete()
                    + suppressed;
        }

        public boolean degraded() {

            return expiration.degraded()
                    || obsolescence.degraded()
                    || suppressionFailure.isPresent();
        }
    }

    /**
     * Runs one bounded assignment recovery cycle.
     *
     * Expiration precedes obsolescence so that expired
     * authorizations receive their appropriate disposition.
     *
     * Suppression follows both closure stages.
     */
    public synchronized RunResult runOnce() {

        var expired = expirationSweep.runOnce(expiration::expire
        );

        var obsolete = obsolescenceSweep.runOnce(obsolescence::close
        );

        int suppressed = 0;

        Optional<String> suppressionFailure =
                Optional.empty();

        try {

            int count = outbox.suppressClosedAssignments(
                    settings.batchSize()
            );

            if (count < 0 || count > settings.batchSize()) {

                throw new IllegalStateException(
                        "Outbox suppression exceeded its batch budget"
                );
            }

            suppressed = count;

        } catch (RuntimeException exception) {

            suppressionFailure = Optional.of(
                    exception.getClass().getSimpleName()
            );

            log.warn(

                    "Assignment outbox recovery failed: errorType={}",

                    exception.getClass().getSimpleName()
            );
        }

        return new RunResult(

                expired,

                obsolete,

                suppressed,

                suppressionFailure
        );
    }
}
