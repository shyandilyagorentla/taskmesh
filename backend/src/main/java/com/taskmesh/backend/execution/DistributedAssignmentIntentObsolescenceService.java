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
 * Discovers and closes obsolete assignment intents.
 *
 * Lock order:
 * worker -> parent job -> execution -> intent.
 *
 * Expired intents are handled by the separate
 * expiration service.
 *
 * No scheduler invokes this service yet.
 */
@Service
@ConditionalOnProperty(
        prefix = "taskmesh.execution.distributed",
        name = "enabled",
        havingValue = "true"
)
public class DistributedAssignmentIntentObsolescenceService {

    public static final int MAX_BATCH_SIZE = 100;

    private static final UUID NIL_UUID =
            new UUID(0L, 0L);

    public enum Reason {

        WORKER_INSTANCE_CHANGED,
        WORKER_NOT_ELIGIBLE,
        WORKER_CAPABILITY_CHANGED,
        JOB_NOT_ACTIVE,
        EXECUTION_NOT_QUEUED,
        EXECUTION_VERSION_CHANGED,
        EXECUTION_TYPE_CHANGED,
        ATTEMPTS_EXHAUSTED
    }

    /*
     * Shared classification expression.
     *
     * Discovery uses this expression to identify
     * candidates. Transactional closure evaluates
     * it again against the locked durable state.
     *
     * The order provides deterministic precedence
     * when several invalidating conditions coexist.
     */
    private static final String REASON_SQL = """
            CASE

                WHEN w.instance_id <> i.worker_instance_id
                    THEN 'WORKER_INSTANCE_CHANGED'

                WHEN w.status NOT IN ('ONLINE', 'BUSY')
                    THEN 'WORKER_NOT_ELIGIBLE'

                WHEN NOT jsonb_exists(
                    w.supported_job_types,
                    i.job_type
                )
                    THEN 'WORKER_CAPABILITY_CHANGED'

                WHEN j.status <> 'ACTIVE'
                    THEN 'JOB_NOT_ACTIVE'

                WHEN e.status <> 'QUEUED'
                    THEN 'EXECUTION_NOT_QUEUED'

                WHEN e.version <> i.expected_execution_version
                    THEN 'EXECUTION_VERSION_CHANGED'

                WHEN e.job_type <> i.job_type
                    THEN 'EXECUTION_TYPE_CHANGED'

                WHEN e.attempt_count >= e.max_retries + 1
                    THEN 'ATTEMPTS_EXHAUSTED'

                ELSE NULL

            END
            """;

    private final JdbcTemplate jdbc;

    public DistributedAssignmentIntentObsolescenceService(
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
            long version,
            Reason reason
    ) {

        public Candidate {

            Objects.requireNonNull(eventId);
            Objects.requireNonNull(workerInstanceId);
            Objects.requireNonNull(expiresAt);
            Objects.requireNonNull(reason);

            if (NIL_UUID.equals(eventId)
                    || NIL_UUID.equals(workerInstanceId)) {

                throw new IllegalArgumentException(
                        "Invalid obsolete assignment identity"
                );
            }

            if (executionRowId <= 0
                    || jobId <= 0
                    || workerRegistryId <= 0
                    || version < 0) {

                throw new IllegalArgumentException(
                        "Invalid obsolete assignment metadata"
                );
            }
        }
    }

    @Transactional(
            readOnly = true,
            isolation = Isolation.READ_COMMITTED
    )
    public List<Candidate> discover(int limit) {

        if (limit < 1 || limit > MAX_BATCH_SIZE) {

            throw new IllegalArgumentException(
                    "Obsolete assignment batch size must be between 1 and "
                            + MAX_BATCH_SIZE
            );
        }

        String sql = """
                WITH candidates AS (

                    SELECT
                        i.event_id,
                        i.execution_row_id,
                        e.job_id,
                        i.worker_registry_id,
                        i.worker_instance_id,
                        i.expires_at,
                        i.version,

                        %s AS reason

                    FROM execution_assignment_intents i

                    JOIN workers w
                        ON w.id = i.worker_registry_id

                    JOIN job_executions e
                        ON e.id = i.execution_row_id

                    JOIN jobs j
                        ON j.id = e.job_id

                    WHERE i.status = 'OPEN'
                      AND i.closed_at IS NULL
                      AND i.close_reason IS NULL

                      AND i.expires_at >
                          statement_timestamp()
                )

                SELECT *

                FROM candidates

                WHERE reason IS NOT NULL

                ORDER BY expires_at ASC, event_id ASC

                LIMIT ?
                """.formatted(REASON_SQL);

        return List.copyOf(
                jdbc.query(
                        sql,

                        (rs, rowNumber) -> new Candidate(
                                rs.getObject(
                                        "event_id",
                                        UUID.class
                                ),

                                rs.getLong(
                                        "execution_row_id"
                                ),

                                rs.getLong("job_id"),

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

                                rs.getLong("version"),

                                Reason.valueOf(
                                        rs.getString("reason")
                                )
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
                    "Obsolete assignment batch size must be between 1 and "
                            + MAX_BATCH_SIZE
            );
        }

        String sql = """
                WITH candidates AS (

                    SELECT
                        i.event_id,
                        i.execution_row_id,
                        e.job_id,
                        i.worker_registry_id,
                        i.worker_instance_id,
                        i.expires_at,
                        i.version,

                        %s AS reason

                    FROM execution_assignment_intents i

                    JOIN workers w
                        ON w.id = i.worker_registry_id

                    JOIN job_executions e
                        ON e.id = i.execution_row_id

                    JOIN jobs j
                        ON j.id = e.job_id

                    WHERE i.status = 'OPEN'
                      AND i.closed_at IS NULL
                      AND i.close_reason IS NULL

                      AND i.expires_at >
                          statement_timestamp()
                )

                SELECT *

                FROM candidates

                WHERE reason IS NOT NULL

                AND execution_row_id > ?
                        ORDER BY execution_row_id ASC
                        LIMIT ?
                """.formatted(REASON_SQL);

        return List.copyOf(
                jdbc.query(
                        sql,

                        (rs, rowNumber) -> new Candidate(
                                rs.getObject(
                                        "event_id",
                                        UUID.class
                                ),

                                rs.getLong(
                                        "execution_row_id"
                                ),

                                rs.getLong("job_id"),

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

                                rs.getLong("version"),

                                Reason.valueOf(
                                        rs.getString("reason")
                                )
                        ),

                        afterExecutionRowId,

                        limit
                )
        );
    }

    /**
     * Closes an exact OPEN assignment only when
     * its current durable state remains obsolete.
     *
     * The supplied reason is advisory. The actual
     * closure reason is recomputed under locks.
     */
    @Transactional(
            isolation = Isolation.READ_COMMITTED
    )
    public boolean close(Candidate candidate) {

        Objects.requireNonNull(candidate);

        String isolation = jdbc.queryForObject(
                "SHOW transaction_isolation",
                String.class
        );

        if (!"read committed".equals(isolation)) {

            throw new IllegalStateException(
                    "Obsolete assignment recovery requires READ_COMMITTED"
            );
        }

        if (!lockRow(
                """
                SELECT id
                FROM workers
                WHERE id = ?
                FOR UPDATE
                """,

                candidate.workerRegistryId()
        )) {

            return false;
        }

        if (!lockRow(
                """
                SELECT id
                FROM jobs
                WHERE id = ?
                FOR UPDATE
                """,

                candidate.jobId()
        )) {

            return false;
        }

        if (!lockRow(
                """
                SELECT id

                FROM job_executions

                WHERE id = ?
                  AND job_id = ?

                FOR UPDATE
                """,

                candidate.executionRowId(),
                candidate.jobId()
        )) {

            return false;
        }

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
                    "Multiple obsolete assignment records"
            );
        }

        /*
         * Recompute the reason and obtain the
         * authoritative database timestamp after
         * acquiring all required locks.
         *
         * Expiration takes precedence if the
         * assignment deadline has since elapsed.
         */
        String sql = """
                WITH stamp AS MATERIALIZED (
                    SELECT clock_timestamp() AS ts
                )

                UPDATE execution_assignment_intents i

                SET status = 'OBSOLETE',

                    closed_at = stamp.ts,

                    close_reason = %s,

                    updated_at = GREATEST(
                        i.updated_at,
                        stamp.ts
                    ),

                    version = i.version + 1

                FROM workers w,
                     job_executions e,
                     jobs j,
                     stamp

                WHERE i.event_id = ?
                  AND i.execution_row_id = ?
                  AND i.worker_registry_id = ?
                  AND i.worker_instance_id = ?
                  AND i.version = ?

                  AND w.id = i.worker_registry_id

                  AND e.id = i.execution_row_id
                  AND e.job_id = ?

                  AND j.id = e.job_id

                  AND i.status = 'OPEN'
                  AND i.closed_at IS NULL
                  AND i.close_reason IS NULL

                  AND i.created_at <= stamp.ts
                  AND i.expires_at > stamp.ts

                  AND (%s) IS NOT NULL
                """.formatted(
                        REASON_SQL,
                        REASON_SQL
                );

        int updated = jdbc.update(
                sql,

                candidate.eventId(),
                candidate.executionRowId(),
                candidate.workerRegistryId(),
                candidate.workerInstanceId(),
                candidate.version(),
                candidate.jobId()
        );

        if (updated > 1) {

            throw new IllegalStateException(
                    "Unexpected obsolete assignment closure count"
            );
        }

        return updated == 1;
    }

    private boolean lockRow(
            String sql,
            Object... parameters
    ) {

        var rows = jdbc.queryForList(
                sql,
                Long.class,
                parameters
        );

        if (rows.size() > 1) {

            throw new IllegalStateException(
                    "Unexpected recovery lock row count"
            );
        }

        return rows.size() == 1;
    }
}
