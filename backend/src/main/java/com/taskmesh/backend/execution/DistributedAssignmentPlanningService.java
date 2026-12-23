package com.taskmesh.backend.execution;

import com.taskmesh.backend.worker.presence
        .WorkerCandidateSelectionService;

import com.taskmesh.common.domain.JobType;

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Service;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.dao.RecoverableDataAccessException;
import org.springframework.dao.TransientDataAccessException;

import java.util.*;

/**
 * Builds bounded, advisory assignment plans.
 *
 * Planning never reserves durable worker capacity,
 * publishes assignments or establishes ownership.
 *
 * A plan is valid only as an observation of the
 * execution and worker state during discovery.
 */
@Service
@ConditionalOnProperty(
        prefix = "taskmesh.worker.presence",
        name = "enabled",
        havingValue = "true"
)
public class DistributedAssignmentPlanningService {

    private static final Logger log =
            LoggerFactory.getLogger(
                    DistributedAssignmentPlanningService.class
            );

    public enum Disposition {

        PLANNED,

        NO_CANDIDATE,

        CAPACITY_EXHAUSTED,

        SEARCH_INCOMPLETE,

        SEARCH_FAILED
    }

    public record Decision(
            DistributedExecutionDiscoveryService.Candidate execution,

            Optional<WorkerCandidateSelectionService.Candidate> worker,

            Disposition disposition,

            boolean searchMayBeIncomplete
    ) {

        public Decision {

            Objects.requireNonNull(execution);
            Objects.requireNonNull(worker);
            Objects.requireNonNull(disposition);

            if (worker.isPresent()
                    != (disposition == Disposition.PLANNED)) {

                throw new IllegalArgumentException(
                        "Invalid assignment planning decision"
                );
            }
        }

        public boolean planned() {

            return disposition == Disposition.PLANNED;
        }
    }

    public record Plan(
            List<Decision> decisions,

            Optional<DistributedExecutionDiscoveryService.Cursor>
                    nextCursor
    ) {

        public Plan {

            decisions = List.copyOf(decisions);

            Objects.requireNonNull(nextCursor);
        }

        public int discovered() {

            return decisions.size();
        }

        public int planned() {

            return (int) decisions.stream()
                    .filter(Decision::planned)
                    .count();
        }

        public int deferred() {

            return discovered() - planned();
        }

        public int searchFailed() {

            return (int) decisions.stream()
                    .filter(
                            decision ->
                                    decision.disposition()
                                            == Disposition.SEARCH_FAILED
                    )
                    .count();
        }

        public boolean hasMore() {

            return nextCursor.isPresent();
        }
    }

    private final DistributedExecutionDiscoveryService discovery;

    private final DistributedExecutionCandidateMatchingService matching;

    public DistributedAssignmentPlanningService(
            DistributedExecutionDiscoveryService discovery,

            DistributedExecutionCandidateMatchingService matching
    ) {

        this.discovery = Objects.requireNonNull(discovery);

        this.matching = Objects.requireNonNull(matching);
    }

    public Plan plan(
            int executionLimit,

            int workerSearchLimit,

            DistributedExecutionDiscoveryService.Cursor after
    ) {

        validateLimits(
                executionLimit,
                workerSearchLimit
        );

        var page = discovery.discover(
                executionLimit,
                after
        );

        /*
         * Query worker candidates at most once per
         * distinct job type within this planning batch.
         */
        Map<JobType,
                DistributedExecutionCandidateMatchingService.Match>
                matches = new EnumMap<>(JobType.class);

        Set<JobType> failedSearches =
                EnumSet.noneOf(JobType.class);

        for (var execution : page.candidates()) {

            JobType type = execution.jobType();

            if (matches.containsKey(type)
                    || failedSearches.contains(type)) {

                continue;
            }

            try {

                matches.put(
                        type,
                        matching.match(
                                execution,
                                workerSearchLimit
                        )
                );

            } catch (
                    TransientDataAccessException
                    | DataAccessResourceFailureException
                    | RecoverableDataAccessException failure
            ) {

                failedSearches.add(type);

                // Do not log credentials, SQL parameters
                // or exception payloads.
                log.warn(
                        "Distributed worker search failed: jobType={}, errorType={}",
                        type,
                        failure.getClass().getSimpleName()
                );
            }
        }

        /*
         * Shared capacity budget across all job types.
         *
         * If a worker appears in multiple searches,
         * use the minimum observed available capacity.
         */
        Map<String, Integer> remaining =
                new HashMap<>();

        Map<String, UUID> incarnations =
                new HashMap<>();

        Set<String> conflictingWorkers =
                new HashSet<>();

        for (var match : matches.values()) {

            for (var candidate
                    : match.selection().candidates()) {

                String workerId =
                        candidate.workerId();

                UUID previous = incarnations.putIfAbsent(
                        workerId,
                        candidate.workerInstanceId()
                );

                if (previous != null
                        && !previous.equals(
                                candidate.workerInstanceId()
                        )) {

                    conflictingWorkers.add(workerId);
                }

                remaining.merge(
                        workerId,

                        candidate.availableSlots(),

                        Math::min
                );
            }
        }

        /*
         * Never plan against an identity observed
         * with conflicting process incarnations.
         */
        conflictingWorkers.forEach(
                remaining::remove
        );

        List<Decision> decisions =
                new ArrayList<>();

        /*
         * Preserve the discovery service's priority,
         * availability and execution ID ordering.
         */
        for (var execution : page.candidates()) {

            if (failedSearches.contains(
                    execution.jobType()
            )) {

                decisions.add(
                        new Decision(
                                execution,
                                Optional.empty(),
                                Disposition.SEARCH_FAILED,
                                true
                        )
                );

                continue;
            }

            var match = matches.get(
                    execution.jobType()
            );

            var candidates =
                    match.selection().candidates();

            boolean incomplete =
                    match.searchMayBeIncomplete()

                    || candidates.stream()
                            .anyMatch(
                                    candidate ->
                                            conflictingWorkers.contains(
                                                    candidate.workerId()
                                            )
                            );

            /*
             * Prefer the worker with the largest
             * remaining provisional capacity.
             *
             * Worker ID provides deterministic
             * tie-breaking.
             */
            var selected = candidates.stream()

                    .filter(
                            candidate -> remaining.getOrDefault(
                                    candidate.workerId(),
                                    0
                            ) > 0
                    )

                    .sorted(
                            Comparator
                                    .<WorkerCandidateSelectionService.Candidate>
                                            comparingInt(
                                                    candidate ->
                                                            remaining.getOrDefault(
                                                                    candidate.workerId(),
                                                                    0
                                                            )
                                            )
                                    .reversed()

                                    .thenComparing(
                                            WorkerCandidateSelectionService
                                                    .Candidate::workerId
                                    )
                    )

                    .findFirst();

            if (selected.isPresent()) {

                var worker = selected.orElseThrow();

                remaining.compute(
                        worker.workerId(),

                        (workerId, slots) -> slots - 1
                );

                decisions.add(
                        new Decision(
                                execution,
                                selected,
                                Disposition.PLANNED,
                                incomplete
                        )
                );

                continue;
            }

            Disposition reason;

            if (incomplete) {

                reason = Disposition.SEARCH_INCOMPLETE;

            } else if (candidates.isEmpty()) {

                reason = Disposition.NO_CANDIDATE;

            } else {

                reason = Disposition.CAPACITY_EXHAUSTED;
            }

            decisions.add(
                    new Decision(
                            execution,
                            Optional.empty(),
                            reason,
                            incomplete
                    )
            );
        }

        return new Plan(
                decisions,
                page.nextCursor()
        );
    }

    private static void validateLimits(
            int executionLimit,
            int workerSearchLimit
    ) {

        if (executionLimit < 1
                || executionLimit >
                        DistributedExecutionDiscoveryService
                                .MAX_BATCH_SIZE) {

            throw new IllegalArgumentException(
                    "Execution limit must be between 1 and 100"
            );
        }

        if (workerSearchLimit < 1
                || workerSearchLimit >
                        DistributedExecutionCandidateMatchingService
                                .MAX_WORKER_SEARCH_LIMIT) {

            throw new IllegalArgumentException(
                    "Worker search limit must be between 1 and 100"
            );
        }
    }
}
