package com.taskmesh.backend.execution;

import com.taskmesh.common.execution.WorkerCancellationPoll;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.ArrayList;
import java.util.Objects;
import java.util.UUID;

@Service
public class WorkerCancellationService {

    static final String DISCOVER_SQL = """
            SELECT
                c.execution_id,
                c.attempt_row_id,
                c.fencing_token

            FROM workers w

            LEFT JOIN LATERAL (

                SELECT
                    e.execution_id,
                    a.id AS attempt_row_id,
                    a.fencing_token

                FROM execution_leases l

                JOIN execution_attempts a
                    ON a.id = l.attempt_id

                   AND a.execution_id = l.execution_id

                   AND a.worker_id = l.worker_id

                   AND a.worker_instance_id =
                       l.worker_instance_id

                   AND a.fencing_token =
                       l.fencing_token

                JOIN job_executions e
                    ON e.id = l.execution_id

                JOIN execution_assignment_intents i
                    ON i.event_id =
                       a.assignment_event_id

                   AND i.execution_row_id = e.id

                   AND i.worker_registry_id = w.id

                   AND i.worker_instance_id =
                       w.instance_id

                JOIN worker_assignment_inbox s
                    ON s.event_id = i.event_id

                WHERE l.worker_id = w.id

                  AND l.worker_instance_id =
                      w.instance_id

                  AND w.active_jobs > 0

                  AND w.active_jobs <=
                      w.max_concurrent_jobs

                  AND e.execution_engine =
                      'DISTRIBUTED'

                  AND e.status = 'CANCEL_REQUESTED'

                  AND e.cancellation_requested_at
                      IS NOT NULL

                  AND e.completed_at IS NULL

                  AND a.status = 'RUNNING'

                  AND a.completed_at IS NULL

                  AND a.attempt_number =
                      e.attempt_count

                  AND a.started_at = e.started_at

                  AND l.status = 'ACTIVE'

                  AND l.released_at IS NULL

                  AND l.acquired_at = a.started_at

                  AND l.acquired_at <=
                      statement_timestamp()

                  AND l.expires_at >
                      statement_timestamp()

                  AND l.fencing_token > 0

                  AND i.status = 'CLAIMED'

                  AND i.closed_at IS NOT NULL

                  AND i.close_reason IS NULL

                  AND i.job_type = e.job_type

                  AND i.expected_execution_version =
                      e.version - 2

                  AND s.event_version = 1

                  AND s.execution_id =
                      e.execution_id

                  AND s.job_id = e.job_id

                  AND s.worker_id = w.worker_id

                  AND s.worker_instance_id =
                      w.instance_id

                  AND s.job_type = e.job_type

                  AND s.expected_execution_version =
                      i.expected_execution_version

                  AND s.status = 'PENDING'

                  AND s.obsolete_reason IS NULL

                ORDER BY e.execution_id

                LIMIT 65

            ) c ON TRUE

            WHERE w.worker_id = ?

              AND w.instance_id = ?

              AND w.status IN (
                  'ONLINE',
                  'BUSY',
                  'DRAINING'
              )

            ORDER BY c.execution_id
            """;

    public static final class StaleWorkerException
            extends RuntimeException {

        public StaleWorkerException() {

            super("Worker instance is not authorized");
        }
    }

    record Row(
            UUID executionId,
            long attemptId,
            long fencingToken
    ) {}

    private final JdbcTemplate jdbc;

    public WorkerCancellationService(
            JdbcTemplate jdbc
    ) {

        this.jdbc = Objects.requireNonNull(jdbc);
    }

    @Transactional(
            readOnly = true,
            timeout = 2
    )
    public WorkerCancellationPoll.Response poll(
            String authenticatedWorkerId,
            UUID workerInstanceId
    ) {

        WorkerCancellationPoll.validateWorkerIdentity(
                authenticatedWorkerId,
                workerInstanceId
        );

        var rows = jdbc.query(
                DISCOVER_SQL,

                (rs, rowNumber) -> new Row(

                        rs.getObject(
                                "execution_id",
                                UUID.class
                        ),

                        rs.getLong(
                                "attempt_row_id"
                        ),

                        rs.getLong(
                                "fencing_token"
                        )
                ),

                authenticatedWorkerId,
                workerInstanceId
        );

        if (rows.isEmpty()) {

            throw new StaleWorkerException();
        }

        var commands =
                new ArrayList<
                        WorkerCancellationPoll.Command
                >();

        for (Row row : rows) {

            // A registered worker with no pending
            // cancellations produces a null lateral row.
            if (row.executionId() == null) {

                if (rows.size() != 1) {

                    throw new IllegalStateException(
                            "Inconsistent cancellation discovery result"
                    );
                }

                continue;
            }

            commands.add(
                    new WorkerCancellationPoll.Command(
                            row.executionId(),
                            row.attemptId(),
                            row.fencingToken()
                    )
            );
        }

        // Reject unexpected ownership cardinality
        // instead of silently truncating commands.
        if (commands.size()
                > WorkerCancellationPoll.MAX_COMMANDS) {

            throw new IllegalStateException(
                    "Cancellation command capacity exceeded"
            );
        }

        return new WorkerCancellationPoll.Response(
                authenticatedWorkerId,
                workerInstanceId,
                commands
        );
    }
}
