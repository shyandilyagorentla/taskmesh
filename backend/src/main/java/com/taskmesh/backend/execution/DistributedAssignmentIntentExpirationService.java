package com.taskmesh.backend.execution;

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;

import org.springframework.jdbc.core.JdbcTemplate;

import org.springframework.stereotype.Service;

import org.springframework.transaction.annotation.Isolation;
import org.springframework.transaction.annotation.Transactional;

import java.time.OffsetDateTime;

import java.util.List;
import java.util.Objects;
import java.util.UUID;

/**
 * Discovers expired assignment intents and closes
 * them through authoritative transactional
 * revalidation.
 *
 * Discovery is advisory and does not acquire
 * ownership locks.
 *
 * Expiration lock order:
 *
 * worker -> parent job -> execution -> intent.
 *
 * Expiration does not modify execution ownership,
 * worker capacity, assignment receipts or outbox
 * publication state.
 *
 * No scheduler invokes this service yet.
 */
@Service
@ConditionalOnProperty(
        prefix = "taskmesh.execution.distributed",
        name = "enabled",
        havingValue = "true"
)
public class DistributedAssignmentIntentExpirationService {

    public static final int MAX_BATCH_SIZE = 100;

    private static final UUID NIL_UUID =
            new UUID(0L, 0L);

    private final JdbcTemplate jdbc;

    public DistributedAssignmentIntentExpirationService(
            JdbcTemplate jdbc
    ) {

        this.jdbc = Objects.requireNonNull(jdbc);
    }

    public record Candidate(
            UUID eventId,
            long executionRowId,
            long jobId,
            long workerRegistryId,
            UUID workerInstanceId,
            OffsetDateTime expiresAt,
            long version
    ) {

        public Candidate {

            Objects.requireNonNull(eventId);
            Objects.requireNonNull(workerInstanceId);
            Objects.requireNonNull(expiresAt);

            if (NIL_UUID.equals(eventId)
                    || NIL_UUID.equals(workerInstanceId)) {

                throw new IllegalArgumentException(
                        "Invalid expiration candidate identity"
                );
            }

            if (executionRowId <= 0
                    || jobId <= 0
                    || workerRegistryId <= 0
                    || version < 0) {

                throw new IllegalArgumentException(
                        "Invalid expiration candidate metadata"
                );
            }
        }
    }

    /**
     * Returns a bounded advisory snapshot ordered
     * by expiration deadline and event identity.
     */
    @Transactional(
            readOnly = true,
            isolation = Isolation.READ_COMMITTED
    )
    public List<Candidate> discover(
            int limit
    ) {

        if (limit < 1 || limit > MAX_BATCH_SIZE) {

            throw new IllegalArgumentException(
                    "Expiration batch size must be between 1 and "
                            + MAX_BATCH_SIZE
            );
        }

        return List.copyOf(
                jdbc.query(
                        """
                        SELECT
                            i.event_id,
                            i.execution_row_id,
                            e.job_id,
                            i.worker_registry_id,
                            i.worker_instance_id,
                            i.expires_at,
                            i.version

                        FROM execution_assignment_intents i

                        JOIN job_executions e
                            ON e.id = i.execution_row_id

                        WHERE i.status = 'OPEN'
                          AND i.closed_at IS NULL
                          AND i.close_reason IS NULL

                          AND i.expires_at <=
                              statement_timestamp()

                        ORDER BY
                            i.expires_at ASC,
                            i.event_id ASC

                        LIMIT ?
                        """,

                        (rs, rowNumber) -> new Candidate(
                                rs.getObject(
                                        "event_id",
                                        UUID.class
                                ),

                                rs.getLong(
                                        "execution_row_id"
                                ),

                                rs.getLong(
                                        "job_id"
                                ),

                                rs.getLong(
                                        "worker_registry_id"
                                ),

                                rs.getObject(
                                        "worker_instance_id",
                                        UUID.class
                                ),

                                rs.getObject(
                                        "expires_at",
                                        OffsetDateTime.class
                                ),

                                rs.getLong("version")
                        ),

                        limit
                )
        );
    }

    @Transactional(
            readOnly = true,
            isolation = Isolation.READ_COMMITTED
    )
    public List<Candidate> discoverAfter(int limit, long afterExecutionRowId) {

        if (afterExecutionRowId < 0) {
            throw new IllegalArgumentException(
                    "Recovery cursor must not be negative"
            );
        }

        if (limit < 1 || limit > MAX_BATCH_SIZE) {

            throw new IllegalArgumentException(
                    "Expiration batch size must be between 1 and "
                            + MAX_BATCH_SIZE
            );
        }

        return List.copyOf(
                jdbc.query(
                        """
                        SELECT
                            i.event_id,
                            i.execution_row_id,
                            e.job_id,
                            i.worker_registry_id,
                            i.worker_instance_id,
                            i.expires_at,
                            i.version

                        FROM execution_assignment_intents i

                        JOIN job_executions e
                            ON e.id = i.execution_row_id

                        WHERE i.status = 'OPEN'
                          AND i.closed_at IS NULL
                          AND i.close_reason IS NULL

                          AND i.expires_at <=
                              statement_timestamp()

                        AND e.id > ?
                        ORDER BY e.id ASC
                        LIMIT ?
                        """,

                        (rs, rowNumber) -> new Candidate(
                                rs.getObject(
                                        "event_id",
                                        UUID.class
                                ),

                                rs.getLong(
                                        "execution_row_id"
                                ),

                                rs.getLong(
                                        "job_id"
                                ),

                                rs.getLong(
                                        "worker_registry_id"
                                ),

                                rs.getObject(
                                        "worker_instance_id",
                                        UUID.class
                                ),

                                rs.getObject(
                                        "expires_at",
                                        OffsetDateTime.class
                                ),

                                rs.getLong("version")
                        ),

                        afterExecutionRowId,

                        limit
                )
        );
    }

    /**
     * Closes the exact expired OPEN assignment.
     *
     * Returns false for a stale candidate,
     * previously closed intent or unexpired intent.
     *
     * The worker registry is locked by stable
     * numerical identity, allowing expiration of
     * intents belonging to retired incarnations.
     */
    @Transactional(
            isolation = Isolation.READ_COMMITTED
    )
    public boolean expire(
            Candidate candidate
    ) {

        Objects.requireNonNull(candidate);

        String isolation = jdbc.queryForObject(
                "SHOW transaction_isolation",
                String.class
        );

        if (!"read committed".equals(isolation)) {

            throw new IllegalStateException(
                    "Assignment expiration requires READ_COMMITTED"
            );
        }

        var workers = jdbc.queryForList(
                """
                SELECT id
                FROM workers
                WHERE id = ?
                FOR UPDATE
                """,

                Long.class,

                candidate.workerRegistryId()
        );

        if (workers.size() != 1) {

            return false;
        }

        var jobs = jdbc.queryForList(
                """
                SELECT id
                FROM jobs
                WHERE id = ?
                FOR UPDATE
                """,

                Long.class,

                candidate.jobId()
        );

        if (jobs.size() != 1) {

            return false;
        }

        var executions = jdbc.queryForList(
                """
                SELECT id

                FROM job_executions

                WHERE id = ?
                  AND job_id = ?

                FOR UPDATE
                """,

                Long.class,

                candidate.executionRowId(),
                candidate.jobId()
        );

        if (executions.size() != 1) {

            return false;
        }

        // Do not require the worker's current
        // incarnation to match the expired intent.
        //
        // A retired worker's historical intent
        // must still be recoverable.

        var intents = jdbc.queryForList(
                """
                SELECT event_id

                FROM execution_assignment_intents

                WHERE event_id = ?
                  AND execution_row_id = ?
                  AND worker_registry_id = ?
                  AND worker_instance_id = ?
                  AND expires_at = ?
                  AND version = ?

                  AND status = 'OPEN'
                  AND closed_at IS NULL
                  AND close_reason IS NULL

                FOR UPDATE
                """,

                UUID.class,

                candidate.eventId(),
                candidate.executionRowId(),
                candidate.workerRegistryId(),
                candidate.workerInstanceId(),
                candidate.expiresAt(),
                candidate.version()
        );

        if (intents.isEmpty()) {

            return false;
        }

        if (intents.size() != 1) {

            throw new IllegalStateException(
                    "Multiple expiration authorization records"
            );
        }

        // Obtain the authoritative timestamp only
        // after acquiring every required lock.

        int updated = jdbc.update(
                """
                WITH stamp AS MATERIALIZED (
                    SELECT clock_timestamp() AS ts
                )

                UPDATE execution_assignment_intents i

                SET status = 'EXPIRED',

                    closed_at = stamp.ts,

                    close_reason = 'ASSIGNMENT_TIMEOUT',

                    updated_at = GREATEST(
                        i.updated_at,
                        stamp.ts
                    ),

                    version = i.version + 1

                FROM stamp

                WHERE i.event_id = ?
                  AND i.execution_row_id = ?
                  AND i.worker_registry_id = ?
                  AND i.worker_instance_id = ?
                  AND i.version = ?

                  AND i.status = 'OPEN'
                  AND i.closed_at IS NULL
                  AND i.close_reason IS NULL

                  AND i.expires_at <= stamp.ts
                """,

                candidate.eventId(),
                candidate.executionRowId(),
                candidate.workerRegistryId(),
                candidate.workerInstanceId(),
                candidate.version()
        );

        if (updated > 1) {

            throw new IllegalStateException(
                    "Unexpected assignment expiration row count"
            );
        }

        return updated == 1;
    }
}
