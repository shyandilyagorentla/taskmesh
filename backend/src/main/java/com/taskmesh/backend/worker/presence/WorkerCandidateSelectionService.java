package com.taskmesh.backend.worker.presence;

import com.taskmesh.backend.repository.WorkerRepository;

import com.taskmesh.common.domain.JobType;

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.data.domain.PageRequest;
import org.springframework.stereotype.Service;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import java.util.List;
import java.util.Objects;
import java.util.UUID;

import static com.taskmesh.backend.worker.presence
        .WorkerAvailabilityPolicy.Reason.PRESENCE_LOOKUP_FAILED;

@Service
@ConditionalOnProperty(
        prefix = "taskmesh.worker.presence",
        name = "enabled",
        havingValue = "true"
)
public class WorkerCandidateSelectionService {

    public static final int MAX_SEARCH_PAGES = 3;

    private static final Comparator<Candidate> RANKING =
            Comparator.comparingInt(
                    Candidate::availableSlots
            )
            .reversed()
            .thenComparing(Candidate::workerId);

    public record Candidate(
            String workerId,
            UUID workerInstanceId,
            int availableSlots
    ) {

        public Candidate {

            Objects.requireNonNull(workerId);
            Objects.requireNonNull(workerInstanceId);

            if (workerId.isBlank() || availableSlots <= 0) {

                throw new IllegalArgumentException(
                        "Invalid worker candidate"
                );
            }
        }
    }

    public record Selection(
            List<Candidate> candidates,
            int examined,
            int presenceLookupFailures,
            boolean windowMayBeTruncated
    ) {

        public Selection {

            candidates = List.copyOf(candidates);

            if (examined < 0
                    || presenceLookupFailures < 0
                    || candidates.size()
                        + presenceLookupFailures > examined) {

                throw new IllegalArgumentException(
                        "Invalid candidate selection statistics"
                );
            }
        }

        public int rejected() {

            return examined - candidates.size();
        }
    }

    private final WorkerRepository workers;

    private final WorkerAvailabilityService availability;

    public WorkerCandidateSelectionService(
            WorkerRepository workers,
            WorkerAvailabilityService availability
    ) {

        this.workers = Objects.requireNonNull(workers);

        this.availability = Objects.requireNonNull(
                availability
        );
    }

    public Selection select(
            JobType jobType,
            int searchLimit
    ) {

        Objects.requireNonNull(jobType);

        if (searchLimit < 1 || searchLimit > 100) {

            throw new IllegalArgumentException(
                    "Search limit must be between 1 and 100"
            );
        }

        List<Candidate> candidates =
                new ArrayList<>();

        Set<String> examinedWorkers =
                new HashSet<>();

        int examined = 0;
        int lookupFailures = 0;

        boolean windowMayBeTruncated = false;
        boolean unstableWindow = false;

        /*
         * Continue searching when compatible workers
         * fail live availability validation.
         *
         * Bound database pages and Redis evaluations.
         * Discovery remains advisory because worker
         * state can change between database queries.
         */
        for (int page = 0;
                page < MAX_SEARCH_PAGES;
                page++) {

            var registeredWorkers =
                    workers.findEligibleWorkersForJobType(
                            jobType.name(),
                            PageRequest.of(page, searchLimit)
                    );

            if (registeredWorkers.isEmpty()) {

                windowMayBeTruncated = false;

                break;
            }

            var instanceIds = registeredWorkers.stream()
                    .map(worker -> worker.getInstanceId())
                    .distinct()
                    .toList();

            Map<UUID, Long> outstanding =
                    new HashMap<>();

            for (var count :
                    workers.countOpenAssignmentsForWorkers(
                            instanceIds
                    )) {

                outstanding.put(
                        UUID.fromString(
                                count.getWorkerInstanceId()
                        ),

                        count.getOutstandingCount()
                );
            }

            boolean fullPage =
                    registeredWorkers.size() == searchLimit;

            windowMayBeTruncated = fullPage;

            for (var worker : registeredWorkers) {

                /*
                 * Mutable worker utilization can move
                 * a worker between database pages.
                 * Never evaluate the same logical
                 * worker twice in one selection.
                 */
                if (!examinedWorkers.add(
                        worker.getWorkerId()
                )) {

                    unstableWindow = true;
                    continue;
                }

                examined++;

                var decision =
                        availability.evaluateRegisteredWorker(
                                worker,
                                jobType
                        );

                if (decision.reason()
                        == PRESENCE_LOOKUP_FAILED) {

                    lookupFailures++;
                }

                if (!decision.available()) {

                    continue;
                }

                int dispatchSlots =
                        effectiveDispatchSlots(

                                decision.availableSlots(),

                                outstanding.getOrDefault(
                                        worker.getInstanceId(),
                                        0L
                                )
                        );

                if (dispatchSlots == 0) {

                    continue;
                }

                candidates.add(
                        new Candidate(
                                worker.getWorkerId(),
                                worker.getInstanceId(),
                                dispatchSlots
                        )
                );

                if (candidates.size() == searchLimit) {

                    windowMayBeTruncated = true;
                    break;
                }
            }

            if (!fullPage
                    || candidates.size() == searchLimit) {

                break;
            }
        }

        candidates.sort(RANKING);

        return new Selection(
                candidates,
                examined,
                lookupFailures,
                windowMayBeTruncated || unstableWindow
        );
    }

    /**
     * Reduce currently available capacity by durable
     * outstanding assignment commitments.
     *
     * Running executions are already reflected in
     * the availability decision.
     */
    static int effectiveDispatchSlots(
            int availableSlots,
            long outstandingAssignments
    ) {

        if (availableSlots < 0
                || outstandingAssignments < 0) {

            throw new IllegalArgumentException(
                    "Capacity values cannot be negative"
            );
        }

        return (int) Math.max(
                0L,

                (long) availableSlots
                        - outstandingAssignments
        );
    }

}
