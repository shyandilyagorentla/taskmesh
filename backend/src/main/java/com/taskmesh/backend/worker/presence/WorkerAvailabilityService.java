package com.taskmesh.backend.worker.presence;

import com.taskmesh.backend.entity.Worker;
import com.taskmesh.backend.repository.WorkerRepository;
import com.taskmesh.common.domain.JobType;

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Service;

import java.util.Objects;
import java.util.Optional;

import static com.taskmesh.backend.worker.presence
        .WorkerAvailabilityPolicy.Reason.*;

@Service
@ConditionalOnProperty(
        prefix = "taskmesh.worker.presence",
        name = "enabled",
        havingValue = "true"
)
public class WorkerAvailabilityService {

    private final WorkerRepository workers;

    private final WorkerPresenceRedisRepository presence;

    public WorkerAvailabilityService(
            WorkerRepository workers,
            WorkerPresenceRedisRepository presence
    ) {

        this.workers = Objects.requireNonNull(workers);

        this.presence = Objects.requireNonNull(presence);
    }

    public WorkerAvailabilityPolicy.Decision evaluate(
            String workerId,
            JobType jobType
    ) {

        Objects.requireNonNull(workerId);
        Objects.requireNonNull(jobType);

        if (workerId.isBlank()) {

            throw new IllegalArgumentException(
                    "Worker identity cannot be blank"
            );
        }

        var worker = workers.findByWorkerId(workerId);

        if (worker.isEmpty()) {

            return unavailable(WORKER_NOT_FOUND);
        }

        return evaluateRegisteredWorker(
                worker.get(),
                jobType
        );
    }

    WorkerAvailabilityPolicy.Decision
    evaluateRegisteredWorker(
            Worker worker,
            JobType jobType
    ) {

        // Reject workers that fail durable eligibility
        // checks without making unnecessary Redis calls.
        var preliminary =
                WorkerAvailabilityPolicy.evaluate(
                        worker,
                        jobType,
                        Optional.empty()
                );

        if (preliminary.reason() != PRESENCE_MISSING) {

            return preliminary;
        }

        var observation = WorkerPresenceLookup.observe(
                presence,
                worker.getWorkerId(),
                worker.getInstanceId()
        );

        if (observation.failed()) {

            return unavailable(PRESENCE_LOOKUP_FAILED);
        }

        return WorkerAvailabilityPolicy.evaluate(
                worker,
                jobType,
                observation.snapshot()
        );
    }

    private static WorkerAvailabilityPolicy.Decision
    unavailable(
            WorkerAvailabilityPolicy.Reason reason
    ) {

        return new WorkerAvailabilityPolicy.Decision(
                reason,
                0
        );
    }
}
