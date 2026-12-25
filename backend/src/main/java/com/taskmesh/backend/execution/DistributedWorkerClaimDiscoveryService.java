package com.taskmesh.backend.execution;

import org.springframework.boot.autoconfigure.condition
        .ConditionalOnProperty;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;

import org.springframework.transaction.annotation.Isolation;
import org.springframework.transaction.annotation.Transactional;

import java.util.List;
import java.util.Objects;
import java.util.UUID;

/**
 * Advisory discovery of durable assignments that
 * may be claimed by the current worker incarnation.
 *
 * Ownership is established exclusively by the
 * transactional distributed claim service.
 */
@Service
@ConditionalOnProperty(
        prefix = "taskmesh.execution.distributed",
        name = "enabled",
        havingValue = "true"
)
public class DistributedWorkerClaimDiscoveryService {

    private static final int MAX_CANDIDATES = 64;

    private final JdbcTemplate jdbc;

    private final boolean agingEnabled;

    public DistributedWorkerClaimDiscoveryService(
            JdbcTemplate jdbc
    ) {

        this(jdbc, false);
    }

    @Autowired
    public DistributedWorkerClaimDiscoveryService(
            JdbcTemplate jdbc,

            @Value("${taskmesh.execution.priority-aging.enabled:true}")
            boolean agingEnabled
    ) {

        this.jdbc = Objects.requireNonNull(jdbc);

        this.agingEnabled = agingEnabled;
    }

    @Transactional(
            readOnly = true,
            isolation = Isolation.READ_COMMITTED
    )
    public List<UUID> discover(
            String workerId,
            UUID workerInstanceId
    ) {

        Objects.requireNonNull(workerId);
        Objects.requireNonNull(workerInstanceId);

        String agingJoin = agingEnabled

                ? """
                  CROSS JOIN (
                      SELECT statement_timestamp()
                          AS reference_time
                  ) aging
                  """

                : "";

        String weightSql = agingEnabled

                ? ExecutionPriorityAgingPolicy
                        .EFFECTIVE_WEIGHT_SQL

                : "e.priority_weight";

        String timeSql = agingEnabled

                ? ExecutionPriorityAgingPolicy
                        .ELIGIBLE_SINCE_SQL

                : "e.available_at";

        return List.copyOf(
                jdbc.query(
                        """
                        SELECT s.event_id

                        FROM worker_assignment_inbox s

                        JOIN execution_assignment_intents i
                            ON i.event_id = s.event_id

                        JOIN workers w
                            ON w.id = i.worker_registry_id
                           AND w.worker_id = s.worker_id

                        JOIN job_executions e
                            ON e.id = i.execution_row_id
                           AND e.execution_id = s.execution_id
                           AND e.job_id = s.job_id

                        JOIN jobs j
                            ON j.id = e.job_id

                        %s

                        WHERE s.worker_id = ?
                          AND s.worker_instance_id = ?

                          AND s.event_version = 1
                          AND s.status = 'PENDING'
                          AND s.obsolete_reason IS NULL

                          AND w.instance_id =
                              s.worker_instance_id

                          AND w.status IN ('ONLINE', 'BUSY')
                          AND w.active_jobs <
                              w.max_concurrent_jobs

                          AND i.worker_instance_id =
                              s.worker_instance_id

                          AND i.status = 'OPEN'
                          AND i.closed_at IS NULL
                          AND i.close_reason IS NULL

                          AND i.expires_at >
                              statement_timestamp()

                          AND i.job_type = s.job_type
                          AND e.job_type = s.job_type

                          AND i.expected_execution_version =
                              s.expected_execution_version

                          AND e.version =
                              s.expected_execution_version

                          AND j.status = 'ACTIVE'
                          AND e.status = 'QUEUED'

                          AND e.available_at <=
                              statement_timestamp()

                          AND e.queued_at IS NOT NULL

                          AND e.queued_at <=
                              statement_timestamp()

                          AND e.attempt_count <
                              e.max_retries + 1

                          AND jsonb_exists(
                              w.supported_job_types,
                              e.job_type
                          )

                          AND NOT EXISTS (
                              SELECT 1

                              FROM execution_attempts a

                              WHERE a.assignment_event_id =
                                  s.event_id
                          )

                        ORDER BY
                            %s DESC,
                            %s ASC,
                            e.id ASC

                        LIMIT ?
                        """.formatted(
                                agingJoin,
                                weightSql,
                                timeSql
                        ),

                        (rs, rowNumber) ->
                                rs.getObject(
                                        "event_id",
                                        UUID.class
                                ),

                        workerId,

                        workerInstanceId,

                        MAX_CANDIDATES
                )
        );
    }
}
