package com.taskmesh.backend.execution;

import com.taskmesh.common.domain.JobType;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

@Component
public class DistributedDispatchEligibilityService {

    private static final UUID NIL_UUID =
            new UUID(0L, 0L);

    public record DispatchRequest(
            long executionRowId,
            UUID executionId,
            long jobId,
            JobType jobType,
            long expectedExecutionVersion,
            String workerId,
            UUID workerInstanceId
    ) {

        public DispatchRequest {

            Objects.requireNonNull(executionId);
            Objects.requireNonNull(jobType);
            Objects.requireNonNull(workerId);
            Objects.requireNonNull(workerInstanceId);

            if (executionRowId <= 0 || jobId <= 0) {

                throw new IllegalArgumentException(
                        "Invalid execution or job identity"
                );
            }

            if (NIL_UUID.equals(executionId)
                    || NIL_UUID.equals(workerInstanceId)) {

                throw new IllegalArgumentException(
                        "Invalid dispatch UUID"
                );
            }

            if (expectedExecutionVersion < 0) {

                throw new IllegalArgumentException(
                        "Invalid execution version"
                );
            }

            if (!workerId.matches(
                    "^[A-Za-z0-9][A-Za-z0-9._-]{0,99}$"
            )) {

                throw new IllegalArgumentException(
                        "Invalid worker identity"
                );
            }
        }

        public static DispatchRequest from(
                DistributedAssignmentPlanningService.Decision decision
        ) {

            Objects.requireNonNull(decision);

            if (!decision.planned()) {

                throw new IllegalArgumentException(
                        "Dispatch requires a planned assignment"
                );
            }

            var execution = decision.execution();

            var worker = decision.worker()
                    .orElseThrow();

            return new DispatchRequest(
                    execution.executionRowId(),
                    execution.executionId(),
                    execution.jobId(),
                    execution.jobType(),
                    execution.executionVersion(),
                    worker.workerId(),
                    worker.workerInstanceId()
            );
        }
    }

    public record EligibleDispatch(
            DispatchRequest request,
            long workerRegistryId,
            int dispatchAllowance
    ) {}

    private record LockedWorker(
            long registryId,
            int maximumCapacity,
            int activeJobs
    ) {}

    private final JdbcTemplate jdbc;

    public DistributedDispatchEligibilityService(
            JdbcTemplate jdbc
    ) {

        this.jdbc = Objects.requireNonNull(jdbc);
    }

    /**
     * Validates durable dispatch eligibility.
     *
     * Requires an enclosing READ_COMMITTED transaction.
     *
     * Locks are retained until that transaction finishes.
     * The caller must persist the assignment intent and
     * outbox event before releasing the locks.
     *
     * This method performs no durable mutations.
     */
    @Transactional(
            propagation = Propagation.MANDATORY
    )
    public Optional<EligibleDispatch> validate(
            DispatchRequest request
    ) {

        Objects.requireNonNull(request);

        // Lock order: worker -> job -> execution.
        var workers = jdbc.query(
                """
                SELECT id,
                       max_concurrent_jobs,
                       active_jobs

                FROM workers

                WHERE worker_id = ?
                  AND instance_id = ?

                  AND status IN ('ONLINE', 'BUSY')

                  AND max_concurrent_jobs BETWEEN 1 AND 64

                  AND active_jobs >= 0

                  AND active_jobs < max_concurrent_jobs

                  AND jsonb_exists(
                      supported_job_types,
                      ?
                  )

                FOR UPDATE
                """,

                (rs, number) -> new LockedWorker(
                        rs.getLong("id"),
                        rs.getInt("max_concurrent_jobs"),
                        rs.getInt("active_jobs")
                ),

                request.workerId(),
                request.workerInstanceId(),
                request.jobType().name()
        );

        if (workers.isEmpty()) {

            return Optional.empty();
        }

        if (workers.size() != 1) {

            throw new IllegalStateException(
                    "Inconsistent worker registration"
            );
        }

        LockedWorker worker = workers.getFirst();

        var jobs = jdbc.queryForList(
                """
                SELECT id

                FROM jobs

                WHERE id = ?
                  AND status = 'ACTIVE'

                FOR UPDATE
                """,

                Long.class,

                request.jobId()
        );

        if (jobs.isEmpty()) {

            return Optional.empty();
        }

        var executions = jdbc.queryForList(
                """
                SELECT id

                FROM job_executions

                WHERE id = ?
                  AND execution_id = ?
                  AND job_id = ?
                  AND job_type = ?
                  AND version = ?

                  AND status = 'QUEUED'

                  AND available_at <= clock_timestamp()

                  AND queued_at IS NOT NULL

                  AND queued_at <= clock_timestamp()

                  AND attempt_count < max_retries + 1

                FOR UPDATE
                """,

                Long.class,

                request.executionRowId(),
                request.executionId(),
                request.jobId(),
                request.jobType().name(),
                request.expectedExecutionVersion()
        );

        if (executions.isEmpty()) {

            return Optional.empty();
        }

        // Existing unresolved ownership must not be
        // bypassed by another assignment.
        Boolean unresolvedOwnership = jdbc.queryForObject(
                """
                SELECT EXISTS (
                    SELECT 1
                    FROM execution_attempts
                    WHERE execution_id = ?
                      AND status = 'RUNNING'
                )
                OR EXISTS (
                    SELECT 1
                    FROM execution_leases
                    WHERE execution_id = ?
                      AND status IN ('ACTIVE', 'REVOKED')
                )
                """,

                Boolean.class,

                request.executionRowId(),
                request.executionRowId()
        );

        if (Boolean.TRUE.equals(unresolvedOwnership)) {

            return Optional.empty();
        }

        // Expired intents still block dispatch while
        // their durable status remains OPEN.
        Boolean openAssignment = jdbc.queryForObject(
                """
                SELECT EXISTS (
                    SELECT 1
                    FROM execution_assignment_intents
                    WHERE execution_row_id = ?
                      AND status = 'OPEN'
                )
                """,

                Boolean.class,

                request.executionRowId()
        );

        if (Boolean.TRUE.equals(openAssignment)) {

            return Optional.empty();
        }

        // The worker row lock serializes dispatch
        // admission checks for this worker.
        Long outstanding = jdbc.queryForObject(
                """
                SELECT count(*)

                FROM execution_assignment_intents

                WHERE worker_registry_id = ?
                  AND worker_instance_id = ?
                  AND status = 'OPEN'
                """,

                Long.class,

                worker.registryId(),
                request.workerInstanceId()
        );

        long allowance =
                (long) worker.maximumCapacity()
                - worker.activeJobs()
                - Objects.requireNonNull(outstanding);

        if (allowance <= 0) {

            return Optional.empty();
        }

        return Optional.of(
                new EligibleDispatch(
                        request,
                        worker.registryId(),
                        Math.toIntExact(allowance)
                )
        );
    }
}
