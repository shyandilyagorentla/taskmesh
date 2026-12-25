package com.taskmesh.backend.execution;

import java.util.EnumMap;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

import com.taskmesh.backend.execution
        .DistributedAssignmentPlanningService.Decision;

import com.taskmesh.backend.execution
        .DistributedAssignmentPlanningService.Disposition;

import com.taskmesh.backend.execution
        .DistributedExecutionDiscoveryService.Cursor;

import com.taskmesh.backend.execution
        .DistributedDispatchEligibilityService.DispatchRequest;

/**
 * Connects advisory assignment planning to authoritative
 * transactional assignment dispatch.
 */
public final class DistributedAssignmentDispatchCoordinator {

    private final DistributedRuntimeSettings settings;

    private final DistributedRuntimeBatchProcessor processor;

    private final DistributedAssignmentPlanningService planning;

    private final DistributedAssignmentDispatchService dispatch;

    private Optional<Cursor> nextCursor = Optional.empty();

    public DistributedAssignmentDispatchCoordinator(
            DistributedRuntimeSettings settings,
            DistributedRuntimeBatchProcessor processor,
            DistributedAssignmentPlanningService planning,
            DistributedAssignmentDispatchService dispatch
    ) {

        this.settings = Objects.requireNonNull(settings);
        this.processor = Objects.requireNonNull(processor);
        this.planning = Objects.requireNonNull(planning);
        this.dispatch = Objects.requireNonNull(dispatch);
    }

    public record RunResult(

            DistributedRuntimeBatchProcessor.RunResult<Cursor>
                    processing,

            Map<Disposition, Integer> dispositions,

            int incompleteSearches

    ) {

        public RunResult {

            Objects.requireNonNull(processing);

            dispositions = Map.copyOf(dispositions);

            if (incompleteSearches < 0
                    || incompleteSearches > processing.discovered()) {

                throw new IllegalArgumentException(
                        "Invalid incomplete search count"
                );
            }
        }

        public int count(Disposition disposition) {

            return dispositions.getOrDefault(disposition, 0);
        }

        public int discovered() {

            return processing.discovered();
        }

        public int planned() {

            return count(Disposition.PLANNED);
        }

        public int dispatched() {

            return processing.applied();
        }

        public int deferred() {

            return count(Disposition.NO_CANDIDATE)

                    + count(Disposition.CAPACITY_EXHAUSTED)

                    + count(Disposition.SEARCH_INCOMPLETE)

                    + count(Disposition.SEARCH_FAILED);
        }

        public boolean degraded() {

            return processing.degraded()

                    || count(Disposition.SEARCH_FAILED) > 0

                    || count(Disposition.SEARCH_INCOMPLETE) > 0

                    || incompleteSearches > 0;
        }
    }

    /**
     * Processes bounded assignment planning pages.
     *
     * Every dispatch independently revalidates execution
     * version, worker incarnation and durable capacity.
     */
    public synchronized RunResult runOnce() {

        Map<Disposition, Integer> dispositions =
                new EnumMap<>(Disposition.class);

        int[] incompleteSearches = {0};

        var processing = processor.<Decision, Cursor>run(

                nextCursor,

                (limit, cursor) -> {

                    var plan = planning.plan(

                            limit,

                            settings.workerSearchLimit(),

                            cursor.orElse(null)
                    );

                    return new DistributedRuntimeBatchProcessor.Page<>(

                            plan.decisions(),

                            plan.nextCursor()
                    );
                },

                decision -> {

                    dispositions.merge(

                            decision.disposition(),

                            1,

                            Integer::sum
                    );

                    if (decision.searchMayBeIncomplete()) {

                        incompleteSearches[0]++;
                    }

                    if (!decision.planned()) {

                        return false;
                    }

                    var execution = decision.execution();

                    var worker = decision.worker().orElseThrow();

                    var request = new DispatchRequest(

                            execution.executionRowId(),

                            execution.executionId(),

                            execution.jobId(),

                            execution.jobType(),

                            execution.executionVersion(),

                            worker.workerId(),

                            worker.workerInstanceId()
                    );

                    return dispatch.dispatch(request).isPresent();
                }
        );

        nextCursor = processing.nextCursor();

        return new RunResult(

                processing,

                dispositions,

                incompleteSearches[0]
        );
    }

    public synchronized Optional<Cursor> continuationCursor() {

        return nextCursor;
    }
}
