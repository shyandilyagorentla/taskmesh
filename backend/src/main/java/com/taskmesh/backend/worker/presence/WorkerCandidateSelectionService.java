package com.taskmesh.backend.worker.presence;

import com.taskmesh.backend.repository.WorkerRepository;

import com.taskmesh.common.domain.JobType;
import com.taskmesh.common.domain.WorkerStatus;

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.data.domain.PageRequest;
import org.springframework.stereotype.Service;

import java.util.ArrayList;
import java.util.Comparator;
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

    private static final List<WorkerStatus> ELIGIBLE_STATUSES =
            List.of(
                    WorkerStatus.ONLINE,
                    WorkerStatus.BUSY
            );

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

        var registeredWorkers =
                workers.findWorkersWithAvailableCapacity(
                        ELIGIBLE_STATUSES,
                        PageRequest.of(0, searchLimit)
                );

        List<Candidate> candidates =
                new ArrayList<>();

        int lookupFailures = 0;

        for (var worker : registeredWorkers) {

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

            candidates.add(
                    new Candidate(
                            worker.getWorkerId(),
                            worker.getInstanceId(),
                            decision.availableSlots()
                    )
            );
        }

        candidates.sort(RANKING);

        return new Selection(
                candidates,
                registeredWorkers.size(),
                lookupFailures,
                registeredWorkers.size() == searchLimit
        );
    }
}
