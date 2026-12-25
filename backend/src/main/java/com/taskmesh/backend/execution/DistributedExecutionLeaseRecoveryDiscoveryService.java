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
 * Discovers expired distributed execution ownership.
 *
 * Discovery is advisory and read-only.
 *
 * Recovery candidates retain the complete durable
 * ownership identity needed for subsequent
 * transactional revalidation.
 *
 * Existing result receipts are excluded to prevent
 * abandonment of attempts with recorded outcomes.
 *
 * No scheduler invokes this service yet.
 */
@Service
@ConditionalOnProperty(
        prefix = "taskmesh.execution.distributed",
        name = "enabled",
        havingValue = "true"
)
public class DistributedExecutionLeaseRecoveryDiscoveryService {

    public static final int MAX_BATCH_SIZE = 100;

    private static final String DISCOVER_SQL = """
            SELECT
                e.id AS execution_row_id,
                e.execution_id,
                e.job_id,
                e.status AS execution_status,
                e.version AS execution_version,

                a.id AS attempt_row_id,
                a.attempt_id,
                a.attempt_number,
                a.version AS attempt_version,

                l.id AS lease_row_id,
                l.lease_id,
                l.version AS lease_version,

                i.event_id AS assignment_event_id,
                i.version AS intent_version,

                l.worker_id AS worker_registry_id,
                l.worker_instance_id,
                l.fencing_token,
                l.expires_at,

                a.started_at,

                w.instance_id AS current_worker_instance_id,
                w.active_jobs AS worker_active_jobs

            FROM execution_leases l

            JOIN execution_attempts a
                ON a.id = l.attempt_id
               AND a.execution_id = l.execution_id
               AND a.worker_id = l.worker_id
               AND a.worker_instance_id =
                   l.worker_instance_id
               AND a.fencing_token = l.fencing_token

            JOIN job_executions e
                ON e.id = l.execution_id

            JOIN workers w
                ON w.id = l.worker_id

            JOIN execution_assignment_intents i
                ON i.event_id = a.assignment_event_id
               AND i.execution_row_id = e.id
               AND i.worker_registry_id = a.worker_id
               AND i.worker_instance_id =
                   a.worker_instance_id

            WHERE l.status = 'ACTIVE'

              AND l.expires_at <= statement_timestamp()

              AND a.status = 'RUNNING'

              AND e.status IN (
                  'RUNNING',
                  'CANCEL_REQUESTED'
              )

              AND i.status = 'CLAIMED'

              AND i.job_type = e.job_type

              AND i.expected_execution_version <
                  e.version

              AND a.attempt_number = e.attempt_count

              AND a.started_at = e.started_at

              AND l.acquired_at = a.started_at

              AND l.fencing_token > 0

              AND NOT EXISTS (
                  SELECT 1

                  FROM worker_result_inbox r

                  WHERE r.attempt_id = a.id
              )

            ORDER BY
                l.expires_at ASC,
                l.id ASC

            LIMIT ?
            """;

    private static final String DISCOVER_AFTER_SQL = """
            SELECT
                e.id AS execution_row_id,
                e.execution_id,
                e.job_id,
                e.status AS execution_status,
                e.version AS execution_version,

                a.id AS attempt_row_id,
                a.attempt_id,
                a.attempt_number,
                a.version AS attempt_version,

                l.id AS lease_row_id,
                l.lease_id,
                l.version AS lease_version,

                i.event_id AS assignment_event_id,
                i.version AS intent_version,

                l.worker_id AS worker_registry_id,
                l.worker_instance_id,
                l.fencing_token,
                l.expires_at,

                a.started_at,

                w.instance_id AS current_worker_instance_id,
                w.active_jobs AS worker_active_jobs

            FROM execution_leases l

            JOIN execution_attempts a
                ON a.id = l.attempt_id
               AND a.execution_id = l.execution_id
               AND a.worker_id = l.worker_id
               AND a.worker_instance_id =
                   l.worker_instance_id
               AND a.fencing_token = l.fencing_token

            JOIN job_executions e
                ON e.id = l.execution_id

            JOIN workers w
                ON w.id = l.worker_id

            JOIN execution_assignment_intents i
                ON i.event_id = a.assignment_event_id
               AND i.execution_row_id = e.id
               AND i.worker_registry_id = a.worker_id
               AND i.worker_instance_id =
                   a.worker_instance_id

            WHERE l.status = 'ACTIVE'

              AND l.expires_at <= statement_timestamp()

              AND a.status = 'RUNNING'

              AND e.status IN (
                  'RUNNING',
                  'CANCEL_REQUESTED'
              )

              AND i.status = 'CLAIMED'

              AND i.job_type = e.job_type

              AND i.expected_execution_version <
                  e.version

              AND a.attempt_number = e.attempt_count

              AND a.started_at = e.started_at

              AND l.acquired_at = a.started_at

              AND l.fencing_token > 0

              AND NOT EXISTS (
                  SELECT 1

                  FROM worker_result_inbox r

                  WHERE r.attempt_id = a.id
              )

            AND e.id > ?
            ORDER BY e.id ASC
            LIMIT ?
            """;

    private final JdbcTemplate jdbc;

    public DistributedExecutionLeaseRecoveryDiscoveryService(
            JdbcTemplate jdbc
    ) {

        this.jdbc = Objects.requireNonNull(jdbc);
    }

    public record Candidate(
            long executionRowId,
            UUID executionId,
            long jobId,
            String executionStatus,
            long executionVersion,

            long attemptRowId,
            UUID attemptId,
            int attemptNumber,
            long attemptVersion,

            long leaseRowId,
            UUID leaseId,
            long leaseVersion,

            UUID assignmentEventId,
            long intentVersion,

            long workerRegistryId,
            UUID workerInstanceId,
            long fencingToken,

            OffsetDateTime expiresAt,
            OffsetDateTime startedAt,

            UUID currentWorkerInstanceId,
            int workerActiveJobs
    ) {

        /**
         * Diagnostic only. The recovery coordinator
         * must revalidate the current incarnation
         * and worker capacity after locking.
         */
        public boolean workerIncarnationMatches() {

            return workerInstanceId.equals(
                    currentWorkerInstanceId
            );
        }
    }

    @Transactional(
            readOnly = true,
            isolation = Isolation.READ_COMMITTED
    )
    public List<Candidate> discover(int limit) {

        if (limit < 1 || limit > MAX_BATCH_SIZE) {

            throw new IllegalArgumentException(
                    "Lease recovery batch size must be between 1 and "
                            + MAX_BATCH_SIZE
            );
        }

        return List.copyOf(
                jdbc.query(
                        DISCOVER_SQL,

                        (rs, rowNumber) -> new Candidate(

                                rs.getLong(
                                        "execution_row_id"
                                ),

                                rs.getObject(
                                        "execution_id",
                                        UUID.class
                                ),

                                rs.getLong("job_id"),

                                rs.getString(
                                        "execution_status"
                                ),

                                rs.getLong(
                                        "execution_version"
                                ),

                                rs.getLong(
                                        "attempt_row_id"
                                ),

                                rs.getObject(
                                        "attempt_id",
                                        UUID.class
                                ),

                                rs.getInt(
                                        "attempt_number"
                                ),

                                rs.getLong(
                                        "attempt_version"
                                ),

                                rs.getLong(
                                        "lease_row_id"
                                ),

                                rs.getObject(
                                        "lease_id",
                                        UUID.class
                                ),

                                rs.getLong(
                                        "lease_version"
                                ),

                                rs.getObject(
                                        "assignment_event_id",
                                        UUID.class
                                ),

                                rs.getLong(
                                        "intent_version"
                                ),

                                rs.getLong(
                                        "worker_registry_id"
                                ),

                                rs.getObject(
                                        "worker_instance_id",
                                        UUID.class
                                ),

                                rs.getLong("fencing_token"),

                                rs.getObject(
                                        "expires_at",
                                        OffsetDateTime.class
                                ),

                                rs.getObject(
                                        "started_at",
                                        OffsetDateTime.class
                                ),

                                rs.getObject(
                                        "current_worker_instance_id",
                                        UUID.class
                                ),

                                rs.getInt(
                                        "worker_active_jobs"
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
                    "Lease recovery batch size must be between 1 and "
                            + MAX_BATCH_SIZE
            );
        }

        return List.copyOf(
                jdbc.query(
                        DISCOVER_AFTER_SQL,

                        (rs, rowNumber) -> new Candidate(

                                rs.getLong(
                                        "execution_row_id"
                                ),

                                rs.getObject(
                                        "execution_id",
                                        UUID.class
                                ),

                                rs.getLong("job_id"),

                                rs.getString(
                                        "execution_status"
                                ),

                                rs.getLong(
                                        "execution_version"
                                ),

                                rs.getLong(
                                        "attempt_row_id"
                                ),

                                rs.getObject(
                                        "attempt_id",
                                        UUID.class
                                ),

                                rs.getInt(
                                        "attempt_number"
                                ),

                                rs.getLong(
                                        "attempt_version"
                                ),

                                rs.getLong(
                                        "lease_row_id"
                                ),

                                rs.getObject(
                                        "lease_id",
                                        UUID.class
                                ),

                                rs.getLong(
                                        "lease_version"
                                ),

                                rs.getObject(
                                        "assignment_event_id",
                                        UUID.class
                                ),

                                rs.getLong(
                                        "intent_version"
                                ),

                                rs.getLong(
                                        "worker_registry_id"
                                ),

                                rs.getObject(
                                        "worker_instance_id",
                                        UUID.class
                                ),

                                rs.getLong("fencing_token"),

                                rs.getObject(
                                        "expires_at",
                                        OffsetDateTime.class
                                ),

                                rs.getObject(
                                        "started_at",
                                        OffsetDateTime.class
                                ),

                                rs.getObject(
                                        "current_worker_instance_id",
                                        UUID.class
                                ),

                                rs.getInt(
                                        "worker_active_jobs"
                                )
                        ),

                        afterExecutionRowId,

                        limit
                )
        );
    }
}
