package com.taskmesh.backend.execution;

import com.taskmesh.backend.execution
        .DistributedClaimEligibilityService.EligibleExecution;

import com.taskmesh.backend.execution
        .DistributedExecutionAttemptService.PersistedAttempt;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;

import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;

import java.util.Objects;
import java.util.UUID;

/**
 * Establishes the current execution ownership lease.
 *
 * Callers must already hold the worker, parent job,
 * execution and attempt locks in the established order.
 *
 * Capacity reservation, attempt persistence, lease
 * establishment and execution state transition must
 * commit in the same ownership transaction.
 *
 * Historical attempts are retained. Only the current
 * lease row is reused when ownership advances.
 */
@Component
public class DistributedExecutionLeaseService {

    public static final int RESULT_REPORTING_GRACE_SECONDS = 30;

    public record PersistedLease(
            long leaseRowId,
            UUID leaseId,
            long attemptRowId,
            long fencingToken,
            Instant acquiredAt,
            Instant expiresAt,
            long version
    ) {}

    private final JdbcTemplate jdbc;

    public DistributedExecutionLeaseService(
            JdbcTemplate jdbc
    ) {
        this.jdbc = Objects.requireNonNull(jdbc);
    }

    /**
     * Establishes an ACTIVE lease for a persisted
     * RUNNING attempt.
     *
     * An existing ACTIVE lease is never overwritten,
     * even when it has already expired.
     *
     * Previous ownership must first be finalized by
     * the appropriate completion or recovery transaction.
     */
    @Transactional(propagation = Propagation.MANDATORY)
    public PersistedLease establish(
            EligibleExecution execution,
            PersistedAttempt attempt
    ) {

        Objects.requireNonNull(execution);
        Objects.requireNonNull(attempt);

        if (execution.timeoutSeconds() < 1
                || execution.timeoutSeconds() > 86400) {

            throw new IllegalArgumentException(
                    "Invalid execution timeout"
            );
        }

        if (attempt.attemptRowId() <= 0
                || attempt.attemptNumber()
                    != execution.nextAttemptNumber()
                || attempt.fencingToken() <= 0
                || attempt.attemptId() == null
                || attempt.startedAt() == null) {

            throw new IllegalArgumentException(
                    "Invalid persisted execution attempt"
            );
        }

        OffsetDateTime acquiredAt =
                OffsetDateTime.ofInstant(
                        attempt.startedAt(),
                        ZoneOffset.UTC
                );

        OffsetDateTime expiresAt =
                acquiredAt.plusSeconds(
                        (long) execution.timeoutSeconds()
                        + RESULT_REPORTING_GRACE_SECONDS
                );

        // Lock and revalidate the persisted attempt.
        // Earlier lifecycle locks must already be held.
        var ownership = jdbc.queryForList(
                """
                SELECT a.id
                FROM execution_attempts a
                JOIN job_executions e
                    ON e.id = a.execution_id
                JOIN jobs j
                    ON j.id = e.job_id
                JOIN workers w
                    ON w.id = a.worker_id
                WHERE a.id = ?
                  AND a.attempt_id = ?
                  AND a.execution_id = ?
                  AND a.worker_id = ?
                  AND a.worker_instance_id = ?
                  AND a.fencing_token = ?
                  AND a.attempt_number = ?
                  AND a.started_at = ?
                  AND a.status = 'RUNNING'
                  AND e.execution_id = ?
                  AND e.job_id = ?
                  AND e.version = ?
                  AND e.job_type = ?
                  AND e.timeout_seconds = ?
                  AND e.status = 'QUEUED'
                  AND e.attempt_count = a.attempt_number - 1
                  AND e.attempt_count < e.max_retries + 1
                  AND j.status = 'ACTIVE'
                  AND w.worker_id = ?
                  AND w.instance_id = a.worker_instance_id
                  AND w.status IN ('ONLINE', 'BUSY')
                  AND w.active_jobs > 0
                  AND w.active_jobs <= w.max_concurrent_jobs
                  AND jsonb_exists(
                      w.supported_job_types,
                      e.job_type
                  )
                  AND CAST(? AS timestamptz)
                      > clock_timestamp()
                FOR UPDATE OF a
                """,

                Long.class,

                attempt.attemptRowId(),
                attempt.attemptId(),
                execution.executionRowId(),
                execution.workerRegistryId(),
                execution.workerInstanceId(),
                attempt.fencingToken(),
                attempt.attemptNumber(),
                acquiredAt,
                execution.executionId(),
                execution.jobId(),
                execution.executionVersion(),
                execution.jobType().name(),
                execution.timeoutSeconds(),
                execution.workerId(),
                expiresAt
        );

        if (ownership.size() != 1) {

            throw new IllegalStateException(
                    "Execution lease ownership validation failed"
            );
        }

        UUID newLeaseId = UUID.randomUUID();

        // A lease row represents current ownership.
        //
        // First ownership inserts a new row.
        // Subsequent ownership may replace only a
        // properly finalized earlier generation.
        var leases = jdbc.query(
                """
                INSERT INTO execution_leases AS previous (
                    lease_id,
                    execution_id,
                    attempt_id,
                    worker_id,
                    worker_instance_id,
                    fencing_token,
                    status,
                    acquired_at,
                    renewed_at,
                    expires_at
                )
                VALUES (
                    ?, ?, ?, ?, ?, ?,
                    'ACTIVE',
                    ?, ?, ?
                )
                ON CONFLICT (execution_id)
                DO UPDATE SET
                    lease_id = EXCLUDED.lease_id,
                    attempt_id = EXCLUDED.attempt_id,
                    worker_id = EXCLUDED.worker_id,
                    worker_instance_id =
                        EXCLUDED.worker_instance_id,
                    fencing_token = EXCLUDED.fencing_token,
                    status = 'ACTIVE',
                    acquired_at = EXCLUDED.acquired_at,
                    renewed_at = EXCLUDED.renewed_at,
                    expires_at = EXCLUDED.expires_at,
                    released_at = NULL,
                    release_reason = NULL,
                    renewal_count = 0,
                    updated_at = GREATEST(
                        previous.updated_at,
                        clock_timestamp()
                    ),
                    version = previous.version + 1
                WHERE previous.status IN (
                    'RELEASED',
                    'EXPIRED'
                )
                  AND previous.fencing_token
                      < EXCLUDED.fencing_token
                  AND previous.attempt_id
                      <> EXCLUDED.attempt_id
                  AND previous.released_at
                      <= EXCLUDED.acquired_at
                  AND EXISTS (
                      SELECT 1
                      FROM execution_attempts old_attempt
                      WHERE old_attempt.id =
                            previous.attempt_id
                        AND old_attempt.attempt_number < ?
                        AND (
                            (
                                previous.status = 'RELEASED'
                                AND old_attempt.status IN (
                                    'SUCCEEDED',
                                    'FAILED',
                                    'CANCELLED',
                                    'TIMED_OUT'
                                )
                            )
                            OR
                            (
                                previous.status = 'EXPIRED'
                                AND old_attempt.status =
                                    'ABANDONED'
                            )
                        )
                  )
                RETURNING
                    id,
                    lease_id,
                    attempt_id,
                    fencing_token,
                    acquired_at,
                    expires_at,
                    version
                """,

                (rs, rowNumber) -> new PersistedLease(
                        rs.getLong("id"),

                        rs.getObject(
                                "lease_id",
                                UUID.class
                        ),

                        rs.getLong("attempt_id"),

                        rs.getLong("fencing_token"),

                        rs.getObject(
                                "acquired_at",
                                OffsetDateTime.class
                        ).toInstant(),

                        rs.getObject(
                                "expires_at",
                                OffsetDateTime.class
                        ).toInstant(),

                        rs.getLong("version")
                ),

                newLeaseId,
                execution.executionRowId(),
                attempt.attemptRowId(),
                execution.workerRegistryId(),
                execution.workerInstanceId(),
                attempt.fencingToken(),
                acquiredAt,
                acquiredAt,
                expiresAt,
                attempt.attemptNumber()
        );

        if (leases.size() != 1) {

            throw new IllegalStateException(
                    "Execution lease establishment rejected"
            );
        }

        PersistedLease lease = leases.getFirst();

        if (!newLeaseId.equals(lease.leaseId())
                || lease.attemptRowId()
                    != attempt.attemptRowId()
                || lease.fencingToken()
                    != attempt.fencingToken()
                || !lease.acquiredAt().equals(
                        attempt.startedAt()
                )
                || !lease.expiresAt().equals(
                        expiresAt.toInstant()
                )) {

            throw new IllegalStateException(
                    "Persisted execution lease mismatch"
            );
        }

        return lease;
    }
}
