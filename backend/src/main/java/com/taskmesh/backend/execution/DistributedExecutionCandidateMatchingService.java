package com.taskmesh.backend.execution;

import com.taskmesh.backend.worker.presence
        .WorkerCandidateSelectionService;

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Service;

import java.util.Objects;
import java.util.Optional;

/**
 * Connects distributed execution discovery to the
 * existing live worker candidate selection service.
 *
 * Matching is advisory and does not reserve capacity,
 * publish assignments or establish execution ownership.
 */
@Service
@ConditionalOnProperty(
        prefix = "taskmesh.worker.presence",
        name = "enabled",
        havingValue = "true"
)
public class DistributedExecutionCandidateMatchingService {

    public static final int MAX_WORKER_SEARCH_LIMIT = 100;

    public record Match(
            DistributedExecutionDiscoveryService.Candidate execution,
            WorkerCandidateSelectionService.Selection selection
    ) {

        public Match {

            Objects.requireNonNull(execution);
            Objects.requireNonNull(selection);
        }

        public Optional<WorkerCandidateSelectionService.Candidate>
        preferredWorker() {

            return selection.candidates()
                    .stream()
                    .findFirst();
        }

        public boolean hasCandidates() {

            return !selection.candidates().isEmpty();
        }

        public boolean searchMayBeIncomplete() {

            return selection.windowMayBeTruncated()
                    || selection.presenceLookupFailures() > 0;
        }
    }

    private final WorkerCandidateSelectionService workers;

    public DistributedExecutionCandidateMatchingService(
            WorkerCandidateSelectionService workers
    ) {

        this.workers = Objects.requireNonNull(workers);
    }

    /**
     * Matches one discovered execution to eligible
     * workers using the execution's actual job type.
     *
     * Existing worker ranking and availability
     * diagnostics are preserved.
     */
    public Match match(
            DistributedExecutionDiscoveryService.Candidate execution,
            int workerSearchLimit
    ) {

        Objects.requireNonNull(execution);

        if (workerSearchLimit < 1
                || workerSearchLimit > MAX_WORKER_SEARCH_LIMIT) {

            throw new IllegalArgumentException(
                    "Worker search limit must be between 1 and 100"
            );
        }

        var selection = workers.select(
                execution.jobType(),
                workerSearchLimit
        );

        return new Match(
                execution,
                selection
        );
    }
}
