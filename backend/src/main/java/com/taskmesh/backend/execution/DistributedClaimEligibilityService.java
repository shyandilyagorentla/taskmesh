package com.taskmesh.backend.execution;

import com.taskmesh.common.domain.JobType;

import org.springframework.jdbc.core.JdbcTemplate;

import org.springframework.stereotype.Component;

import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

/**
 * Validates a durable assignment before distributed
 * execution ownership is established.
 *
 * This service acquires locks in the following order:
 *
 * worker -> parent job -> execution.
 *
 * Assignment metadata is read without acquiring an
 * assignment row lock. The ownership coordinator must
 * revalidate and lock the assignment later, after
 * acquiring the necessary attempt and lease locks.
 *
 * This component performs no durable state mutations.
 */
@Component
public class DistributedClaimEligibilityService {

    private static final UUID NIL_UUID =
            new UUID(0L, 0L);

    public record ClaimRequest(
            UUID assignmentEventId,
            String workerId,
            UUID workerInstanceId
    ) {

        public ClaimRequest {

            requireUuid(
                    assignmentEventId,
                    "Assignment event ID"
            );

            requireUuid(
                    workerInstanceId,
                    "Worker instance ID"
            );

            if (workerId == null
                    || !workerId.matches(
                            "[A-Za-z0-9][A-Za-z0-9._-]{0,99}"
                    )) {

                throw new IllegalArgumentException(
                        "Invalid worker ID"
                );
            }
        }
    }

    public record EligibleExecution(
            UUID assignmentEventId,
            long workerRegistryId,
            String workerId,
            UUID workerInstanceId,
            long jobId,
            long executionRowId,
            UUID executionId,
            JobType jobType,
            long executionVersion,
            int nextAttemptNumber,
            int timeoutSeconds
    ) {}

    private record LockedWorker(
            long id,
            String status,
            int activeJobs,
            int maximumCapacity
    ) {}

    private record Assignment(
            long jobId,
            UUID executionId,
            JobType jobType,
            long expectedVersion
    ) {}

    private record LockedExecution(
            long id,
            JobType jobType,
            long version,
            int attemptCount,
            int maxRetries,
            int timeoutSeconds
    ) {}

    private final JdbcTemplate jdbc;

    public DistributedClaimEligibilityService(
            JdbcTemplate jdbc
    ) {

        this.jdbc = Objects.requireNonNull(jdbc);
    }

    /**
     * Returns an eligible execution while retaining
     * the worker, job and execution locks within the
     * enclosing transaction.
     *
     * The caller must establish ownership before
     * committing. The returned object is not an
     * execution grant or durable reservation.
     *
     * The enclosing coordinator should use
     * READ_COMMITTED transaction isolation.
     */
    @Transactional(propagation = Propagation.MANDATORY)
    public Optional<EligibleExecution> validate(
            ClaimRequest request
    ) {

        Objects.requireNonNull(request);

        var workers = jdbc.query(
                """
                SELECT id,
                       status,
                       active_jobs,
                       max_concurrent_jobs
                FROM workers
                WHERE worker_id = ?
                  AND instance_id = ?
                FOR UPDATE
                """,

                (rs, rowNumber) -> new LockedWorker(
                        rs.getLong("id"),
                        rs.getString("status"),
                        rs.getInt("active_jobs"),
                        rs.getInt("max_concurrent_jobs")
                ),

                request.workerId(),
                request.workerInstanceId()
        );

        if (workers.isEmpty()) {

            return Optional.empty();
        }

        LockedWorker worker = workers.getFirst();

        if (!workerEligible(worker)) {

            return Optional.empty();
        }

        // Read assignment identity while the worker
        // lock is held. Do not acquire an assignment
        // row lock before the ownership locks.
        var assignments = jdbc.query(
                """
                SELECT job_id,
                       execution_id,
                       job_type,
                       expected_execution_version
                FROM worker_assignment_inbox
                WHERE event_id = ?
                  AND worker_id = ?
                  AND worker_instance_id = ?
                  AND status = 'PENDING'
                """,

                (rs, rowNumber) -> new Assignment(
                        rs.getLong("job_id"),
                        rs.getObject(
                                "execution_id",
                                UUID.class
                        ),
                        JobType.valueOf(
                                rs.getString("job_type")
                        ),
                        rs.getLong(
                                "expected_execution_version"
                        )
                ),

                request.assignmentEventId(),
                request.workerId(),
                request.workerInstanceId()
        );

        if (assignments.isEmpty()) {

            return Optional.empty();
        }

        Assignment assignment =
                assignments.getFirst();

        Boolean supported = jdbc.queryForObject(
                """
                SELECT jsonb_exists(
                    supported_job_types,
                    ?
                )
                FROM workers
                WHERE id = ?
                """,

                Boolean.class,

                assignment.jobType().name(),
                worker.id()
        );

        if (!Boolean.TRUE.equals(supported)) {

            return Optional.empty();
        }

        // Preserve parent-job-before-execution
        // ordering used by the local execution engine.
        var jobs = jdbc.queryForList(
                """
                SELECT id
                FROM jobs
                WHERE id = ?
                  AND status = 'ACTIVE'
                FOR UPDATE
                """,

                Long.class,

                assignment.jobId()
        );

        if (jobs.isEmpty()) {

            return Optional.empty();
        }

        var executions = jdbc.query(
                """
                SELECT id,
                       job_type,
                       version,
                       attempt_count,
                       max_retries,
                       timeout_seconds
                FROM job_executions
                WHERE execution_id = ?
                  AND job_id = ?
                  AND status = 'QUEUED'
                  AND available_at <= clock_timestamp()
                  AND queued_at IS NOT NULL
                  AND queued_at <= clock_timestamp()
                  AND attempt_count < max_retries + 1
                FOR UPDATE
                """,

                (rs, rowNumber) -> new LockedExecution(
                        rs.getLong("id"),
                        JobType.valueOf(
                                rs.getString("job_type")
                        ),
                        rs.getLong("version"),
                        rs.getInt("attempt_count"),
                        rs.getInt("max_retries"),
                        rs.getInt("timeout_seconds")
                ),

                assignment.executionId(),
                assignment.jobId()
        );

        if (executions.isEmpty()) {

            return Optional.empty();
        }

        LockedExecution execution =
                executions.getFirst();

        if (execution.jobType()
                    != assignment.jobType()

                || execution.version()
                    != assignment.expectedVersion()) {

            return Optional.empty();
        }

        int nextAttempt = Math.addExact(
                execution.attemptCount(),
                1
        );

        if (nextAttempt > execution.maxRetries() + 1) {

            return Optional.empty();
        }

        return Optional.of(
                new EligibleExecution(
                        request.assignmentEventId(),
                        worker.id(),
                        request.workerId(),
                        request.workerInstanceId(),
                        assignment.jobId(),
                        execution.id(),
                        assignment.executionId(),
                        execution.jobType(),
                        execution.version(),
                        nextAttempt,
                        execution.timeoutSeconds()
                )
        );
    }

    private static boolean workerEligible(
            LockedWorker worker
    ) {

        return (
                worker.status().equals("ONLINE")
                || worker.status().equals("BUSY")
        )
                && worker.maximumCapacity() >= 1
                && worker.maximumCapacity() <= 64
                && worker.activeJobs() >= 0
                && worker.activeJobs()
                    < worker.maximumCapacity();
    }

    private static void requireUuid(
            UUID value,
            String field
    ) {

        if (value == null || NIL_UUID.equals(value)) {

            throw new IllegalArgumentException(
                    field + " is required"
            );
        }
    }
}
