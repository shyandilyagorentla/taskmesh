package com.taskmesh.backend.execution;

import com.taskmesh.backend.entity.AuditLog;
import com.taskmesh.backend.audit.AuditWriteService;

import com.taskmesh.backend.execution
        .DistributedWorkerResultDiscoveryService.Candidate;

import com.taskmesh.common.domain.AuditActorType;
import com.taskmesh.common.domain.AuditOutcome;

import jakarta.persistence.EntityManager;

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Isolation;
import org.springframework.transaction.annotation.Transactional;

import java.time.OffsetDateTime;
import java.util.Map;
import java.util.Objects;

/**
 * Conservatively reconciles unresolved durable worker results.
 *
 * Only conclusively superseded historical receipts
 * can be automatically rejected.
 *
 * Current ownership inconsistencies remain pending.
 *
 * This service never modifies execution attempts,
 * execution leases, job executions or worker capacity.
 */
@Service
@ConditionalOnProperty(
        prefix = "taskmesh.execution.distributed",
        name = "enabled",
        havingValue = "true"
)
public class DistributedWorkerResultReconciliationService {

    public enum Diagnosis {

        CURRENT_OWNERSHIP,

        SUPERSEDED_OWNERSHIP,

        RETIRED_WORKER_INCARNATION,

        INVALID_COMPLETION_TIME,

        OWNERSHIP_INCONSISTENT,

        STALE_OR_PROCESSED
    }

    private static final String DIAGNOSIS_SQL = """
            SELECT CASE

                WHEN

                    a.assignment_event_id =
                        r.assignment_event_id

                    AND a.started_at = r.started_at

                    AND i.status = 'CLAIMED'

                    AND i.expected_execution_version =
                        r.execution_version - 1

                    AND a.status IN (
                        'SUCCEEDED',
                        'FAILED',
                        'TIMED_OUT',
                        'CANCELLED',
                        'ABANDONED'
                    )

                    AND a.completed_at IS NOT NULL

                    AND a.attempt_number <
                        e.attempt_count

                    AND EXISTS (

                        SELECT 1

                        FROM execution_attempts current_attempt

                        WHERE current_attempt.execution_id =
                              e.id

                          AND current_attempt.attempt_number =
                              e.attempt_count

                          AND current_attempt.fencing_token >
                              a.fencing_token
                    )

                    AND NOT EXISTS (

                        SELECT 1

                        FROM execution_leases old_lease

                        WHERE old_lease.attempt_id = a.id

                          AND old_lease.status IN (
                              'ACTIVE',
                              'REVOKED'
                          )
                    )

                THEN 'SUPERSEDED_OWNERSHIP'

                WHEN w.instance_id <>
                     r.worker_instance_id

                THEN 'RETIRED_WORKER_INCARNATION'

                WHEN

                    a.assignment_event_id IS DISTINCT FROM
                        r.assignment_event_id

                    OR a.attempt_number <>
                       e.attempt_count

                    OR a.status <> 'RUNNING'

                    OR a.completed_at IS NOT NULL

                    OR a.started_at IS DISTINCT FROM
                       r.started_at

                    OR e.started_at IS DISTINCT FROM
                       a.started_at

                    OR i.event_id IS NULL

                    OR i.status <> 'CLAIMED'

                    OR i.expected_execution_version <>
                       r.execution_version - 1

                    OR i.job_type <> e.job_type

                    OR l.id IS NULL

                    OR l.status <> 'ACTIVE'

                    OR l.released_at IS NOT NULL

                    OR l.acquired_at IS DISTINCT FROM
                       a.started_at

                    OR w.active_jobs <= 0

                    OR NOT (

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

                THEN 'OWNERSHIP_INCONSISTENT'

                WHEN

                    r.finished_at < r.started_at

                    OR r.finished_at >
                       clock_timestamp()

                    OR r.finished_at >
                       l.expires_at

                    OR (

                        r.reported_status = 'SUCCEEDED'

                        AND r.finished_at >

                            r.started_at
                            + make_interval(
                                secs => e.timeout_seconds
                            )
                    )

                THEN 'INVALID_COMPLETION_TIME'

                ELSE 'CURRENT_OWNERSHIP'

            END AS diagnosis

            FROM worker_result_inbox r

            JOIN job_executions e
                ON e.id = r.execution_row_id

            JOIN execution_attempts a
                ON a.id = r.attempt_id

               AND a.execution_id = e.id

               AND a.worker_id = r.worker_registry_id

               AND a.worker_instance_id =
                   r.worker_instance_id

               AND a.fencing_token =
                   r.fencing_token

            JOIN workers w
                ON w.id = r.worker_registry_id

            LEFT JOIN execution_assignment_intents i

                ON i.event_id =
                   r.assignment_event_id

               AND i.execution_row_id = e.id

               AND i.worker_registry_id = a.worker_id

               AND i.worker_instance_id =
                   a.worker_instance_id

            LEFT JOIN execution_leases l

                ON l.execution_id = e.id

               AND l.attempt_id = a.id

               AND l.worker_id = a.worker_id

               AND l.worker_instance_id =
                   a.worker_instance_id

               AND l.fencing_token =
                   a.fencing_token

            WHERE r.report_id = ?

              AND r.version = ?

              AND r.report_version = ?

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

              AND r.status = 'PENDING'

              AND r.processed_at IS NULL

              AND r.rejection_reason IS NULL
            """;

    private final JdbcTemplate jdbc;

    private final AuditWriteService auditWriter;

    private final EntityManager entityManager;

    public DistributedWorkerResultReconciliationService(
            JdbcTemplate jdbc,
            AuditWriteService auditWriter,
            EntityManager entityManager
    ) {

        this.jdbc = Objects.requireNonNull(jdbc);

        this.auditWriter =
                Objects.requireNonNull(auditWriter);

        this.entityManager =
                Objects.requireNonNull(entityManager);
    }

    /**
     * Advisory diagnosis only.
     *
     * CURRENT_OWNERSHIP is not a substitute
     * for transactional result authorization.
     */
    @Transactional(
            readOnly = true,
            isolation = Isolation.READ_COMMITTED
    )
    public Diagnosis inspect(Candidate candidate) {

        Objects.requireNonNull(candidate);

        return diagnose(candidate);
    }

    /**
     * Rejects a conclusively superseded receipt.
     *
     * All current-generation receipts are protected.
     *
     * No capacity or execution lifecycle mutation
     * is permitted in this transaction.
     */
    @Transactional(
            isolation = Isolation.READ_COMMITTED
    )
    public boolean rejectSuperseded(Candidate candidate) {

        Objects.requireNonNull(candidate);

        String isolation = jdbc.queryForObject(
                "SHOW transaction_isolation",
                String.class
        );

        if (!"read committed".equals(isolation)) {

            throw new IllegalStateException(
                    "Result reconciliation requires READ_COMMITTED"
            );
        }

        /*
         * Lock the historical worker registry row.
         *
         * Its incarnation may have changed, but
         * this operation never changes its counters.
         */
        if (!lockOne(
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

        if (!lockOne(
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

            return false;
        }

        if (!lockOne(
                """
                SELECT id

                FROM execution_attempts

                WHERE id = ?
                  AND execution_id = ?
                  AND worker_id = ?
                  AND worker_instance_id = ?
                  AND fencing_token = ?

                FOR UPDATE
                """,

                candidate.attemptRowId(),

                candidate.executionRowId(),

                candidate.workerRegistryId(),

                candidate.workerInstanceId(),

                candidate.fencingToken()
        )) {

            return false;
        }

        if (!lockOne(
                """
                SELECT report_id

                FROM worker_result_inbox

                WHERE report_id = ?
                  AND version = ?
                  AND status = 'PENDING'

                FOR UPDATE
                """,

                candidate.reportId(),

                candidate.receiptVersion()
        )) {

            return false;
        }

        /*
         * Revalidate under lifecycle and receipt
         * locks before making any durable mutation.
         */
        if (diagnose(candidate)
                != Diagnosis.SUPERSEDED_OWNERSHIP) {

            return false;
        }

        OffsetDateTime now =
                Objects.requireNonNull(
                        jdbc.queryForObject(
                                "SELECT clock_timestamp()",
                                OffsetDateTime.class
                        )
                );

        if (candidate.receivedAt().isAfter(now)) {

            return false;
        }

        int updated = jdbc.update(
                """
                UPDATE worker_result_inbox

                SET status = 'REJECTED',

                    rejection_reason =
                        'SUPERSEDED_OWNERSHIP',

                    processed_at = ?,

                    updated_at = GREATEST(
                        updated_at,
                        CAST(? AS timestamptz)
                    ),

                    version = version + 1

                WHERE report_id = ?

                  AND version = ?

                  AND status = 'PENDING'

                  AND processed_at IS NULL

                  AND rejection_reason IS NULL
                """,

                now,
                now,

                candidate.reportId(),

                candidate.receiptVersion()
        );

        if (updated != 1) {

            throw new IllegalStateException(
                    "Superseded result reconciliation failed"
            );
        }

        AuditLog audit = new AuditLog();

        audit.setActorType(AuditActorType.SYSTEM);

        audit.setActorIdentifier(
                "taskmesh-distributed-result-reconciler"
        );

        audit.setAction("WORKER_RESULT_REJECTED");

        audit.setResourceType("EXECUTION");

        audit.setResourceId(
                candidate.executionId().toString()
        );

        audit.setOutcome(AuditOutcome.SUCCESS);

        audit.setDescription(
                "Superseded historical worker result rejected"
        );

        audit.setPreviousState(
                Map.of("receiptStatus", "PENDING")
        );

        audit.setNewState(
                Map.of(
                        "receiptStatus", "REJECTED",

                        "rejectionReason",
                        "SUPERSEDED_OWNERSHIP"
                )
        );

        audit.setMetadata(
                Map.of(
                        "reportId",
                        candidate.reportId().toString(),

                        "attemptId",
                        candidate.attemptRowId(),

                        "assignmentEventId",
                        candidate.assignmentEventId().toString(),

                        "workerInstanceId",
                        candidate.workerInstanceId().toString(),

                        "fencingToken",
                        candidate.fencingToken(),

                        "processedAt",
                        now.toInstant().toString()
                )
        );

        auditWriter.append(audit);

        entityManager.flush();

        return true;
    }

    private Diagnosis diagnose(Candidate candidate) {

        var rows = jdbc.queryForList(

                DIAGNOSIS_SQL,

                String.class,

                candidate.reportId(),

                candidate.receiptVersion(),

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

                candidate.receivedAt()
        );

        if (rows.isEmpty()) {

            return Diagnosis.STALE_OR_PROCESSED;
        }

        if (rows.size() != 1) {

            throw new IllegalStateException(
                    "Unexpected result reconciliation row count"
            );
        }

        return Diagnosis.valueOf(rows.getFirst());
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
                    "Unexpected reconciliation lock count"
            );
        }

        return rows.size() == 1;
    }
}
