package com.taskmesh.backend.execution;

import com.taskmesh.backend.execution
        .DistributedClaimEligibilityService.EligibleExecution;

import org.springframework.jdbc.core.JdbcTemplate;

import org.springframework.stereotype.Component;

import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.time.OffsetDateTime;

import java.util.Objects;
import java.util.UUID;

/**
 * Persists a new distributed execution attempt inside
 * the enclosing execution ownership transaction.
 *
 * The caller must already hold the worker, parent job
 * and execution locks, in that order, and must have
 * reserved one worker capacity slot.
 *
 * The caller must establish the lease, revalidate the
 * assignment and update the execution before committing.
 *
 * This component does not independently authorize
 * worker execution.
 */
@Component
public class DistributedExecutionAttemptService {

    public record PersistedAttempt(
            long attemptRowId,
            UUID attemptId,
            int attemptNumber,
            long fencingToken,
            Instant startedAt
    ) {}

    private final JdbcTemplate jdbc;

    private final DistributedExecutionFencingService fencing;

    public DistributedExecutionAttemptService(
            JdbcTemplate jdbc,
            DistributedExecutionFencingService fencing
    ) {

        this.jdbc = Objects.requireNonNull(jdbc);

        this.fencing = Objects.requireNonNull(fencing);
    }

    /**
     * Creates exactly one new RUNNING attempt for the
     * eligible execution.
     *
     * Any failure must abort the enclosing ownership
     * transaction, including its capacity reservation.
     */
    @Transactional(propagation = Propagation.MANDATORY)
    public PersistedAttempt create(
            EligibleExecution execution
    ) {

        Objects.requireNonNull(
                execution,
                "Eligible execution is required"
        );

        if (execution.nextAttemptNumber() < 1
                || execution.nextAttemptNumber() > 11) {

            throw new IllegalArgumentException(
                    "Invalid execution attempt number"
            );
        }

        // The execution row remains locked throughout
        // token calculation and attempt persistence.
        long fencingToken = fencing.nextToken(
                execution.executionRowId()
        );

        var attempts = jdbc.query(
                """
                INSERT INTO execution_attempts (
                    execution_id,
                    worker_id,
                    worker_instance_id,
                    attempt_number,
                    fencing_token,
                    status,
                    started_at
                )
                SELECT
                    e.id,
                    w.id,
                    w.instance_id,
                    ?,
                    ?,
                    'RUNNING',
                    clock_timestamp()
                FROM job_executions e
                JOIN jobs j
                    ON j.id = e.job_id
                JOIN workers w
                    ON w.id = ?
                WHERE e.id = ?
                  AND e.job_id = ?
                  AND e.execution_id = ?
                  AND e.version = ?
                  AND e.job_type = ?
                  AND e.timeout_seconds = ?
                  AND e.status = 'QUEUED'
                  AND j.status = 'ACTIVE'
                  AND e.available_at <= clock_timestamp()
                  AND e.queued_at <= clock_timestamp()
                  AND e.attempt_count = ?
                  AND e.attempt_count < e.max_retries + 1
                  AND w.worker_id = ?
                  AND w.instance_id = ?
                  AND w.status IN ('ONLINE', 'BUSY')
                  AND w.active_jobs > 0
                  AND w.active_jobs <= w.max_concurrent_jobs
                  AND jsonb_exists(
                      w.supported_job_types,
                      e.job_type
                  )
                  AND NOT EXISTS (
                      SELECT 1
                      FROM execution_attempts a
                      WHERE a.execution_id = e.id
                        AND (
                            a.status = 'RUNNING'
                            OR a.attempt_number >= ?
                        )
                  )
                RETURNING
                    id,
                    attempt_id,
                    attempt_number,
                    fencing_token,
                    started_at
                """,

                (rs, rowNumber) -> new PersistedAttempt(
                        rs.getLong("id"),

                        rs.getObject(
                                "attempt_id",
                                UUID.class
                        ),

                        rs.getInt("attempt_number"),

                        rs.getLong("fencing_token"),

                        rs.getObject(
                                "started_at",
                                OffsetDateTime.class
                        ).toInstant()
                ),

                execution.nextAttemptNumber(),

                fencingToken,

                execution.workerRegistryId(),

                execution.executionRowId(),

                execution.jobId(),

                execution.executionId(),

                execution.executionVersion(),

                execution.jobType().name(),

                execution.timeoutSeconds(),

                execution.nextAttemptNumber() - 1,

                execution.workerId(),

                execution.workerInstanceId(),

                execution.nextAttemptNumber()
        );

        if (attempts.size() != 1) {

            throw new IllegalStateException(
                    "Execution attempt persistence rejected"
            );
        }

        PersistedAttempt attempt = attempts.getFirst();

        if (attempt.attemptNumber()
                    != execution.nextAttemptNumber()

                || attempt.fencingToken()
                    != fencingToken) {

            throw new IllegalStateException(
                    "Persisted attempt ownership mismatch"
            );
        }

        return attempt;
    }
}
