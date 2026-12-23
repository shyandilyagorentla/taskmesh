package com.taskmesh.backend.worker.presence;

import com.taskmesh.backend.entity.Worker;
import com.taskmesh.backend.execution.DistributedWorkerCapacityRepository;

import com.taskmesh.common.domain.JobType;
import com.taskmesh.common.domain.WorkerStatus;

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;

import org.springframework.jdbc.core.JdbcTemplate;

import org.springframework.stereotype.Service;

import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

import java.util.List;
import java.util.Objects;
import java.util.UUID;

/**
 * Revalidates durable and live worker availability before
 * reserving capacity inside an execution ownership transaction.
 *
 * The worker row must be acquired before parent job,
 * execution, attempt, lease and assignment locks.
 *
 * Redis presence remains advisory and is not part of the
 * PostgreSQL transaction.
 */
@Service
@ConditionalOnProperty(
        prefix = "taskmesh.worker.presence",
        name = "enabled",
        havingValue = "true"
)
public class LiveWorkerCapacityReservationService {

    private static final UUID NIL_UUID =
            new UUID(0L, 0L);

    private static final String LOCK_WORKER_SQL = """
            SELECT worker_id,
                   instance_id,
                   status,
                   max_concurrent_jobs,
                   active_jobs,
                   jsonb_exists(
                       supported_job_types,
                       ?
                   ) AS supports_requested_type
            FROM workers
            WHERE worker_id = ?
            FOR UPDATE
            """;

    private final JdbcTemplate jdbc;

    private final WorkerAvailabilityService availability;

    private final DistributedWorkerCapacityRepository capacity;

    public LiveWorkerCapacityReservationService(
            JdbcTemplate jdbc,
            WorkerAvailabilityService availability,
            DistributedWorkerCapacityRepository capacity
    ) {

        this.jdbc = Objects.requireNonNull(jdbc);

        this.availability =
                Objects.requireNonNull(availability);

        this.capacity =
                Objects.requireNonNull(capacity);
    }

    /**
     * Attempts to reserve one execution slot using current
     * durable registration and live presence information.
     *
     * A successful reservation must be followed by execution
     * ownership mutations within the same transaction.
     *
     * The enclosing transaction must roll back if ownership
     * establishment cannot be completed.
     */
    @Transactional(propagation = Propagation.MANDATORY)
    public boolean tryReserve(
            String workerId,
            UUID workerInstanceId,
            JobType jobType
    ) {

        validateIdentity(
                workerId,
                workerInstanceId
        );

        Objects.requireNonNull(
                jobType,
                "Job type is required"
        );

        var workers = jdbc.query(
                LOCK_WORKER_SQL,

                (rs, rowNumber) -> {

                    Worker worker = new Worker();

                    worker.setWorkerId(
                            rs.getString("worker_id")
                    );

                    worker.setInstanceId(
                            rs.getObject(
                                    "instance_id",
                                    UUID.class
                            )
                    );

                    worker.setStatus(
                            WorkerStatus.valueOf(
                                    rs.getString("status")
                            )
                    );

                    worker.setMaxConcurrentJobs(
                            rs.getInt(
                                    "max_concurrent_jobs"
                            )
                    );

                    worker.setActiveJobs(
                            rs.getInt("active_jobs")
                    );

                    worker.setSupportedJobTypes(
                            rs.getBoolean(
                                    "supports_requested_type"
                            )
                                    ? List.of(jobType)
                                    : List.of()
                    );

                    return worker;
                },

                jobType.name(),
                workerId
        );

        if (workers.isEmpty()) {

            return false;
        }

        if (workers.size() != 1) {

            throw new IllegalStateException(
                    "Multiple worker registrations found"
            );
        }

        // Use a fresh, detached representation of the
        // locked database row instead of relying on
        // potentially stale managed JPA state.
        Worker worker = workers.getFirst();

        if (!workerInstanceId.equals(
                worker.getInstanceId()
        )) {

            return false;
        }

        var decision =
                availability.evaluateRegisteredWorker(
                        worker,
                        jobType
                );

        if (decision.availableSlots() <= 0) {

            return false;
        }

        // The same transaction still holds the worker row
        // lock. The guarded UPDATE performs the final
        // durable capacity reservation.
        if (!capacity.tryReserve(
                workerId,
                workerInstanceId,
                jobType
        )) {

            throw new IllegalStateException(
                    "Locked worker reservation failed "
                    + "after successful availability validation"
            );
        }

        return true;
    }

    private static void validateIdentity(
            String workerId,
            UUID workerInstanceId
    ) {

        if (workerId == null
                || !workerId.matches(
                        "[A-Za-z0-9][A-Za-z0-9._-]{0,99}"
                )) {

            throw new IllegalArgumentException(
                    "Invalid worker ID"
            );
        }

        if (workerInstanceId == null
                || NIL_UUID.equals(workerInstanceId)) {

            throw new IllegalArgumentException(
                    "Invalid worker instance ID"
            );
        }
    }
}
