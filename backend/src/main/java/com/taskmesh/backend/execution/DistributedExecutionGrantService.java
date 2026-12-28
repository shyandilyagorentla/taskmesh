package com.taskmesh.backend.execution;

import com.taskmesh.backend.execution
        .DistributedClaimEligibilityService.ClaimRequest;

import com.taskmesh.common.domain.JobType;
import com.taskmesh.common.domain.JobPriority;

import com.taskmesh.common.execution.WorkerExecutionGrant;

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;

import org.springframework.jdbc.core.JdbcTemplate;

import org.springframework.stereotype.Service;

import org.springframework.transaction.annotation.Isolation;
import org.springframework.transaction.annotation.Transactional;

import tools.jackson.core.type.TypeReference;
import tools.jackson.databind.json.JsonMapper;

import java.time.OffsetDateTime;

import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

/**
 * Reconstructs a worker execution grant from durable
 * distributed execution ownership records.
 *
 * This service performs no ownership mutations.
 *
 * A returned grant is a snapshot of valid ownership,
 * not a guarantee of future ownership validity.
 *
 * Production callers must authenticate the worker
 * and invoke grant retrieval after claim commit.
 *
 * Delivery and worker-side execution deduplication
 * are separate responsibilities.
 */
@Service
@ConditionalOnProperty(
        prefix = "taskmesh.execution.distributed",
        name = "enabled",
        havingValue = "true"
)
public class DistributedExecutionGrantService {

    private static final TypeReference<Map<String, Object>>
            PAYLOAD_TYPE = new TypeReference<>() {};

    private final JdbcTemplate jdbc;

    private final JsonMapper jsonMapper;

    public DistributedExecutionGrantService(
            JdbcTemplate jdbc,
            JsonMapper jsonMapper
    ) {

        this.jdbc = Objects.requireNonNull(jdbc);

        this.jsonMapper = Objects.requireNonNull(
                jsonMapper
        );
    }

    /**
     * Returns the grant associated with the exact
     * durable assignment and current ownership.
     *
     * All participating records are validated in a
     * single PostgreSQL statement.
     */
    @Transactional(
            readOnly = true,
            isolation = Isolation.READ_COMMITTED
    )
    public Optional<WorkerExecutionGrant> findGrant(
            ClaimRequest request
    ) {

        Objects.requireNonNull(request);

        var grants = jdbc.query(
                """
                SELECT
                    s.event_id AS assignment_event_id,
                    e.execution_id,
                    e.job_id,
                    a.id AS attempt_row_id,
                    a.attempt_number,
                    w.worker_id,
                    a.worker_instance_id,
                    a.fencing_token,
                    e.version AS execution_version,
                    e.job_type,
                    e.priority,
                    e.payload::text AS execution_payload,
                    e.timeout_seconds,
                    a.started_at,
                    l.expires_at
                FROM worker_assignment_inbox s

                JOIN execution_attempts a
                    ON a.assignment_event_id = s.event_id

                JOIN job_executions e
                    ON e.id = a.execution_id

                JOIN workers w
                    ON w.id = a.worker_id

                JOIN execution_assignment_intents i
                    ON i.event_id = s.event_id
                   AND i.execution_row_id = e.id
                   AND i.worker_registry_id = a.worker_id
                   AND i.worker_instance_id =
                       a.worker_instance_id
                   AND i.job_type = e.job_type
                   AND i.expected_execution_version =
                       s.expected_execution_version
                   AND i.status = 'CLAIMED'

                JOIN execution_leases l
                    ON l.execution_id = e.id
                   AND l.attempt_id = a.id
                   AND l.worker_id = a.worker_id
                   AND l.worker_instance_id =
                       a.worker_instance_id
                   AND l.fencing_token = a.fencing_token

                WHERE s.event_id = ?
                  AND s.worker_id = ?
                  AND s.worker_instance_id = ?

                  AND s.event_version = 1
                  AND s.status = 'PENDING'
                  AND s.obsolete_reason IS NULL

                  AND s.execution_id = e.execution_id
                  AND s.job_id = e.job_id
                  AND s.job_type = e.job_type

                  AND e.status = 'RUNNING'
                  AND e.version > 0
                  AND s.expected_execution_version =
                      e.version - 1

                  AND a.status = 'RUNNING'
                  AND a.attempt_number = e.attempt_count
                  AND a.started_at = e.started_at
                  AND a.fencing_token > 0

                  AND w.worker_id = s.worker_id
                  AND w.instance_id =
                      s.worker_instance_id
                  AND w.instance_id =
                      a.worker_instance_id

                  AND w.status IN (
                      'ONLINE', 'BUSY', 'DRAINING'
                  )
                  AND w.active_jobs > 0
                  AND w.active_jobs <=
                      w.max_concurrent_jobs

                  AND jsonb_exists(
                      w.supported_job_types,
                      e.job_type
                  )

                  AND l.status = 'ACTIVE'
                  AND l.acquired_at = a.started_at

                  AND l.acquired_at <=
                      statement_timestamp()

                  AND l.expires_at >
                      statement_timestamp()

                  AND a.started_at
                      + e.timeout_seconds
                        * interval '1 second'
                      > statement_timestamp()

                  AND NOT EXISTS (
                      SELECT 1
                      FROM worker_result_inbox r
                      WHERE r.attempt_id = a.id
                  )
                """,

                (rs, rowNumber) -> {

                    Map<String, Object> payload =
                            jsonMapper.readValue(
                                    rs.getString(
                                            "execution_payload"
                                    ),
                                    PAYLOAD_TYPE
                            );

                    return new WorkerExecutionGrant(
                            rs.getObject(
                                    "assignment_event_id",
                                    UUID.class
                            ),

                            rs.getObject(
                                    "execution_id",
                                    UUID.class
                            ),

                            rs.getLong("job_id"),

                            rs.getLong("attempt_row_id"),

                            rs.getInt("attempt_number"),

                            rs.getString("worker_id"),

                            rs.getObject(
                                    "worker_instance_id",
                                    UUID.class
                            ),

                            rs.getLong("fencing_token"),

                            rs.getLong(
                                    "execution_version"
                            ),

                            JobType.valueOf(
                                    rs.getString("job_type")
                            ),

                            JobPriority.valueOf(
                                    rs.getString("priority")
                            ),

                            payload,

                            rs.getInt("timeout_seconds"),

                            rs.getObject(
                                    "started_at",
                                    OffsetDateTime.class
                            ).toInstant(),

                            rs.getObject(
                                    "expires_at",
                                    OffsetDateTime.class
                            ).toInstant()
                    );
                },

                request.assignmentEventId(),

                request.workerId(),

                request.workerInstanceId()
        );

        if (grants.size() > 1) {

            throw new IllegalStateException(
                    "Multiple grants found for one assignment"
            );
        }

        return grants.stream().findFirst();
    }
}
