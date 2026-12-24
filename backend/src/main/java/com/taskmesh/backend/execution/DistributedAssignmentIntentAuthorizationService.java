package com.taskmesh.backend.execution;

import com.taskmesh.common.domain.JobType;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

import java.time.OffsetDateTime;
import java.util.Objects;
import java.util.UUID;

@Component
@Transactional(propagation = Propagation.MANDATORY)
public class DistributedAssignmentIntentAuthorizationService {

    private static final UUID NIL_UUID =
            new UUID(0L, 0L);

    public record Identity(
            UUID assignmentEventId,
            long executionRowId,
            long workerRegistryId,
            UUID workerInstanceId,
            JobType jobType,
            long expectedExecutionVersion
    ) {

        public Identity {

            Objects.requireNonNull(assignmentEventId);
            Objects.requireNonNull(workerInstanceId);
            Objects.requireNonNull(jobType);

            if (NIL_UUID.equals(assignmentEventId)
                    || NIL_UUID.equals(workerInstanceId)) {

                throw new IllegalArgumentException(
                        "Invalid assignment identity"
                );
            }

            if (executionRowId <= 0
                    || workerRegistryId <= 0
                    || expectedExecutionVersion < 0) {

                throw new IllegalArgumentException(
                        "Invalid assignment metadata"
                );
            }
        }
    }

    private record IntentWindow(
            OffsetDateTime createdAt,
            OffsetDateTime expiresAt
    ) {}

    private final JdbcTemplate jdbc;

    public DistributedAssignmentIntentAuthorizationService(
            JdbcTemplate jdbc
    ) {

        this.jdbc = Objects.requireNonNull(jdbc);
    }

    /**
     * Authorizes and locks an exact assignment intent.
     *
     * The caller must already hold the worker, parent
     * job and execution locks in that order.
     *
     * The intent lock remains held until the enclosing
     * ownership transaction commits or rolls back.
     */
    public boolean lockOpen(Identity identity) {

        Objects.requireNonNull(identity);

        var rows = jdbc.query(
                """
                SELECT created_at,
                       expires_at

                FROM execution_assignment_intents

                WHERE event_id = ?
                  AND execution_row_id = ?
                  AND worker_registry_id = ?
                  AND worker_instance_id = ?
                  AND job_type = ?
                  AND expected_execution_version = ?

                  AND status = 'OPEN'
                  AND closed_at IS NULL
                  AND close_reason IS NULL

                FOR UPDATE
                """,

                (rs, number) -> new IntentWindow(
                        rs.getObject(
                                "created_at",
                                OffsetDateTime.class
                        ),
                        rs.getObject(
                                "expires_at",
                                OffsetDateTime.class
                        )
                ),

                identity.assignmentEventId(),
                identity.executionRowId(),
                identity.workerRegistryId(),
                identity.workerInstanceId(),
                identity.jobType().name(),
                identity.expectedExecutionVersion()
        );

        if (rows.isEmpty()) {

            return false;
        }

        if (rows.size() != 1) {

            throw new IllegalStateException(
                    "Inconsistent assignment intent identity"
            );
        }

        var window = rows.getFirst();

        /*
         * Check database time after obtaining the lock.
         * Time spent waiting for a lock must not allow
         * an expired assignment to establish ownership.
         */
        OffsetDateTime now = Objects.requireNonNull(
                jdbc.queryForObject(
                        "SELECT clock_timestamp()",
                        OffsetDateTime.class
                )
        );

        return !now.isBefore(window.createdAt())
                && now.isBefore(window.expiresAt());
    }

    /**
     * Finalizes an authorized intent after the caller
     * has established durable execution ownership.
     *
     * This operation must run inside the same
     * transaction as the ownership mutations.
     *
     * Failure requires rollback of the entire claim.
     */
    public void markClaimed(Identity identity) {

        Objects.requireNonNull(identity);

        int changed = jdbc.update(
                """
                WITH stamp AS MATERIALIZED (
                    SELECT clock_timestamp() AS ts
                )

                UPDATE execution_assignment_intents i

                SET status = 'CLAIMED',
                    closed_at = stamp.ts,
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
                  AND i.job_type = ?
                  AND i.expected_execution_version = ?

                  AND i.status = 'OPEN'
                  AND i.closed_at IS NULL
                  AND i.close_reason IS NULL

                  AND i.created_at <= stamp.ts
                  AND i.expires_at > stamp.ts

                  AND EXISTS (

                      SELECT 1

                      FROM job_executions e

                      JOIN execution_attempts a
                        ON a.execution_id = e.id

                      JOIN execution_leases l
                        ON l.execution_id = e.id
                       AND l.attempt_id = a.id
                       AND l.worker_id = a.worker_id
                       AND l.worker_instance_id =
                           a.worker_instance_id
                       AND l.fencing_token =
                           a.fencing_token

                      JOIN workers w
                        ON w.id = a.worker_id

                      WHERE e.id = i.execution_row_id

                        AND e.status = 'RUNNING'

                        AND e.job_type = i.job_type

                        AND e.version =
                            i.expected_execution_version + 1

                        AND a.assignment_event_id =
                            i.event_id

                        AND a.worker_id =
                            i.worker_registry_id

                        AND a.worker_instance_id =
                            i.worker_instance_id

                        AND a.status = 'RUNNING'

                        AND a.attempt_number =
                            e.attempt_count

                        AND a.started_at = e.started_at

                        AND a.fencing_token > 0

                        AND w.instance_id =
                            i.worker_instance_id

                        AND w.active_jobs > 0

                        AND l.status = 'ACTIVE'

                        AND l.acquired_at = a.started_at

                        AND l.expires_at > stamp.ts

                        AND a.started_at
                            + e.timeout_seconds
                              * interval '1 second'
                            > stamp.ts
                  )
                """,

                identity.assignmentEventId(),
                identity.executionRowId(),
                identity.workerRegistryId(),
                identity.workerInstanceId(),
                identity.jobType().name(),
                identity.expectedExecutionVersion()
        );

        if (changed != 1) {

            throw new IllegalStateException(
                    "Assignment intent could not be finalized"
            );
        }
    }
}
