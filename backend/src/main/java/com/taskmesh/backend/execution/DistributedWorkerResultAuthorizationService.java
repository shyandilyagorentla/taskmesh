package com.taskmesh.backend.execution;

import com.taskmesh.backend.execution
        .DistributedWorkerResultDiscoveryService.Candidate;

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

import java.time.OffsetDateTime;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

/**
 * Authorizes durable worker result application.
 *
 * Requires an existing lifecycle transaction.
 *
 * Global lock order:
 *
 * worker -> job -> execution -> intent
 * -> attempt -> lease -> assignment receipt
 * -> result receipt.
 *
 * Authorization does not modify any durable state.
 *
 * The caller must apply the authorized result
 * before the enclosing transaction commits.
 */
@Component
@ConditionalOnProperty(
        prefix = "taskmesh.execution.distributed",
        name = "enabled",
        havingValue = "true"
)
public class DistributedWorkerResultAuthorizationService {

    private final JdbcTemplate jdbc;

    public DistributedWorkerResultAuthorizationService(
            JdbcTemplate jdbc
    ) {

        this.jdbc = Objects.requireNonNull(jdbc);
    }

    public record AuthorizedResult(

            Candidate receipt,

            String currentExecutionStatus,

            long currentExecutionVersion,

            String jobType,

            int attemptNumber,

            UUID attemptId,

            long attemptVersion,

            long leaseRowId,

            UUID leaseId,

            long leaseVersion,

            OffsetDateTime leaseExpiresAt,

            String resultPayloadJson,

            String errorCode,

            String errorMessage

    ) {

        public boolean cancellationRequested() {

            return "CANCEL_REQUESTED".equals(
                    currentExecutionStatus
            );
        }

        public boolean successful() {

            return "SUCCEEDED".equals(
                    receipt.reportedStatus()
            );
        }
    }

    @Transactional(
            propagation = Propagation.MANDATORY
    )
    public Optional<AuthorizedResult> authorize(
            Candidate candidate
    ) {

        Objects.requireNonNull(candidate);

        String isolation = jdbc.queryForObject(
                "SHOW transaction_isolation",
                String.class
        );

        if (!"read committed".equals(isolation)) {

            throw new IllegalStateException(
                    "Result authorization requires READ_COMMITTED"
            );
        }

        /*
         * Worker availability is not checked here.
         *
         * A previously accepted durable result can
         * be applied even if the worker went offline.
         *
         * The exact worker incarnation and reserved
         * capacity must still match.
         */
        if (!lockOne(
                """
                SELECT id

                FROM workers

                WHERE id = ?
                  AND instance_id = ?

                  AND active_jobs > 0
                  AND active_jobs <= max_concurrent_jobs

                FOR UPDATE
                """,

                candidate.workerRegistryId(),
                candidate.workerInstanceId()
        )) {

            return Optional.empty();
        }

        /*
         * Parent job status does not invalidate
         * a previously accepted execution result.
         */
        if (!lockOne(
                """
                SELECT id

                FROM jobs

                WHERE id = ?

                FOR UPDATE
                """,

                candidate.jobId()
        )) {

            return Optional.empty();
        }

        if (!lockOne(
                """
                SELECT id

                FROM job_executions

                WHERE id = ?
                  AND execution_id = ?
                  AND job_id = ?

                FOR UPDATE
                """,

                candidate.executionRowId(),
                candidate.executionId(),
                candidate.jobId()
        )) {

            return Optional.empty();
        }

        if (!lockOne(
                """
                SELECT event_id

                FROM execution_assignment_intents

                WHERE event_id = ?
                  AND execution_row_id = ?

                  AND worker_registry_id = ?
                  AND worker_instance_id = ?

                  AND status = 'CLAIMED'

                FOR UPDATE
                """,

                candidate.assignmentEventId(),
                candidate.executionRowId(),
                candidate.workerRegistryId(),
                candidate.workerInstanceId()
        )) {

            return Optional.empty();
        }

        if (!lockOne(
                """
                SELECT id

                FROM execution_attempts

                WHERE id = ?
                  AND execution_id = ?

                  AND worker_id = ?
                  AND worker_instance_id = ?

                  AND assignment_event_id = ?
                  AND fencing_token = ?

                  AND status = 'RUNNING'

                FOR UPDATE
                """,

                candidate.attemptRowId(),
                candidate.executionRowId(),

                candidate.workerRegistryId(),
                candidate.workerInstanceId(),

                candidate.assignmentEventId(),
                candidate.fencingToken()
        )) {

            return Optional.empty();
        }

        /*
         * Do not require expires_at > current time.
         *
         * Lease validity was checked when the result
         * was durably accepted.
         *
         * The exact lease must remain ACTIVE and
         * must still represent the same ownership.
         */
        if (!lockOne(
                """
                SELECT id

                FROM execution_leases

                WHERE execution_id = ?
                  AND attempt_id = ?

                  AND worker_id = ?
                  AND worker_instance_id = ?

                  AND fencing_token = ?

                  AND status = 'ACTIVE'
                  AND released_at IS NULL

                FOR UPDATE
                """,

                candidate.executionRowId(),
                candidate.attemptRowId(),

                candidate.workerRegistryId(),
                candidate.workerInstanceId(),

                candidate.fencingToken()
        )) {

            return Optional.empty();
        }

        if (!lockOne(
                """
                SELECT event_id

                FROM worker_assignment_inbox

                WHERE event_id = ?
                  AND status = 'PENDING'
                  AND obsolete_reason IS NULL

                FOR UPDATE
                """,

                candidate.assignmentEventId()
        )) {

            return Optional.empty();
        }

        if (!lockOne(
                """
                SELECT report_id

                FROM worker_result_inbox

                WHERE report_id = ?
                  AND version = ?

                  AND status = 'PENDING'

                  AND processed_at IS NULL
                  AND rejection_reason IS NULL

                FOR UPDATE
                """,

                candidate.reportId(),
                candidate.receiptVersion()
        )) {

            return Optional.empty();
        }

        /*
         * Revalidate the complete ownership tuple
         * after acquiring every required lock.
         *
         * Result payload and error information are
         * loaded from the authoritative receipt,
         * never from the discovery candidate.
         */
        var authorized = jdbc.query(
                """
                SELECT

                    e.status AS execution_status,

                    e.version AS current_execution_version,

                    e.job_type,

                    a.attempt_number,

                    a.attempt_id,

                    a.version AS attempt_version,

                    l.id AS lease_row_id,

                    l.lease_id,

                    l.version AS lease_version,

                    l.expires_at,

                    r.result_payload::text
                        AS result_payload_json,

                    r.error_code,

                    r.error_message

                FROM worker_result_inbox r

                JOIN job_executions e
                    ON e.id = r.execution_row_id

                JOIN workers w
                    ON w.id = r.worker_registry_id

                JOIN execution_attempts a
                    ON a.id = r.attempt_id

                   AND a.execution_id = e.id

                   AND a.worker_id = w.id

                   AND a.worker_instance_id =
                       r.worker_instance_id

                   AND a.fencing_token =
                       r.fencing_token

                   AND a.assignment_event_id =
                       r.assignment_event_id

                JOIN execution_leases l
                    ON l.execution_id = e.id

                   AND l.attempt_id = a.id

                   AND l.worker_id = a.worker_id

                   AND l.worker_instance_id =
                       a.worker_instance_id

                   AND l.fencing_token =
                       a.fencing_token

                JOIN execution_assignment_intents i
                    ON i.event_id =
                       r.assignment_event_id

                   AND i.execution_row_id = e.id

                   AND i.worker_registry_id = w.id

                   AND i.worker_instance_id =
                       r.worker_instance_id

                JOIN worker_assignment_inbox s
                    ON s.event_id =
                       r.assignment_event_id

                WHERE r.report_id = ?

                  AND r.report_version = ?
                  AND r.report_version = 1

                  AND r.assignment_event_id = ?

                  AND r.attempt_id = ?

                  AND r.execution_row_id = ?

                  AND e.execution_id = ?
                  AND e.job_id = ?

                  AND r.worker_registry_id = ?
                  AND r.worker_instance_id = ?

                  AND r.fencing_token = ?

                  AND r.execution_version = ?

                  AND r.reported_status = ?

                  AND r.started_at = ?
                  AND r.finished_at = ?
                  AND r.received_at = ?

                  AND r.version = ?

                  AND r.status = 'PENDING'

                  AND r.processed_at IS NULL
                  AND r.rejection_reason IS NULL

                  AND w.instance_id =
                      r.worker_instance_id

                  AND w.active_jobs > 0

                  AND w.active_jobs <=
                      w.max_concurrent_jobs

                  AND a.status = 'RUNNING'

                  AND a.completed_at IS NULL

                  AND a.attempt_number =
                      e.attempt_count

                  AND a.started_at = r.started_at

                  AND e.started_at = a.started_at

                  AND l.status = 'ACTIVE'

                  AND l.released_at IS NULL

                  AND l.acquired_at = a.started_at

                  AND i.status = 'CLAIMED'

                  AND i.closed_at IS NOT NULL

                  AND i.close_reason IS NULL

                  AND i.job_type = e.job_type

                  AND i.expected_execution_version =
                      r.execution_version - 1

                  AND s.event_version = 1

                  AND s.execution_id =
                      e.execution_id

                  AND s.job_id = e.job_id

                  AND s.worker_id = w.worker_id

                  AND s.worker_instance_id =
                      r.worker_instance_id

                  AND s.job_type = e.job_type

                  AND s.expected_execution_version =
                      i.expected_execution_version

                  AND s.status = 'PENDING'

                  AND s.obsolete_reason IS NULL

                  AND (
                      (
                          e.status = 'RUNNING'

                          AND e.version =
                              r.execution_version
                      )

                      OR

                      (
                          e.status = 'CANCEL_REQUESTED'

                          AND e.version - 1 =
                              r.execution_version

                          AND e.cancellation_requested_at
                              IS NOT NULL
                      )
                  )
                """,

                (rs, rowNumber) -> new AuthorizedResult(

                        candidate,

                        rs.getString(
                                "execution_status"
                        ),

                        rs.getLong(
                                "current_execution_version"
                        ),

                        rs.getString("job_type"),

                        rs.getInt("attempt_number"),

                        rs.getObject(
                                "attempt_id",
                                UUID.class
                        ),

                        rs.getLong("attempt_version"),

                        rs.getLong("lease_row_id"),

                        rs.getObject(
                                "lease_id",
                                UUID.class
                        ),

                        rs.getLong("lease_version"),

                        rs.getObject(
                                "expires_at",
                                OffsetDateTime.class
                        ),

                        rs.getString(
                                "result_payload_json"
                        ),

                        rs.getString("error_code"),

                        rs.getString("error_message")
                ),

                candidate.reportId(),

                candidate.reportVersion(),

                candidate.assignmentEventId(),

                candidate.attemptRowId(),

                candidate.executionRowId(),

                candidate.executionId(),
                candidate.jobId(),

                candidate.workerRegistryId(),
                candidate.workerInstanceId(),

                candidate.fencingToken(),

                candidate.executionVersion(),

                candidate.reportedStatus(),

                candidate.startedAt(),
                candidate.finishedAt(),
                candidate.receivedAt(),

                candidate.receiptVersion()
        );

        if (authorized.size() > 1) {

            throw new IllegalStateException(
                    "Multiple authorized worker results"
            );
        }

        return authorized.stream().findFirst();
    }

    private boolean lockOne(
            String sql,
            Object... parameters
    ) {

        var rows = jdbc.queryForList(
                sql,
                Object.class,
                parameters
        );

        if (rows.size() > 1) {

            throw new IllegalStateException(
                    "Unexpected result authorization lock count"
            );
        }

        return rows.size() == 1;
    }
}
