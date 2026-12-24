package com.taskmesh.backend.execution;

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Isolation;
import org.springframework.transaction.annotation.Transactional;

import java.time.OffsetDateTime;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

/**
 * Read-only discovery of durable pending worker results.
 *
 * Discovery does not establish result ownership,
 * mutate executions or release worker capacity.
 *
 * Stale ownership is intentionally not filtered here.
 * The application transaction must explicitly resolve
 * pending receipts against authoritative durable state.
 *
 * No runtime scheduler invokes this service yet.
 */
@Service
@ConditionalOnProperty(
        prefix = "taskmesh.execution.distributed",
        name = "enabled",
        havingValue = "true"
)
public class DistributedWorkerResultDiscoveryService {

    public static final int MAX_BATCH_SIZE = 100;

    private static final UUID NIL_UUID =
            new UUID(0L, 0L);

    private static final String BASE_SQL = """
            SELECT
                r.report_id,
                r.report_version,
                r.assignment_event_id,

                r.attempt_id,
                r.execution_row_id,

                e.execution_id,
                e.job_id,

                r.worker_registry_id,
                r.worker_instance_id,

                r.fencing_token,
                r.execution_version,

                r.reported_status,

                r.started_at,
                r.finished_at,
                r.received_at,

                r.version AS receipt_version

            FROM worker_result_inbox r

            JOIN job_executions e
                ON e.id = r.execution_row_id

            WHERE r.status = 'PENDING'
              AND r.processed_at IS NULL
              AND r.rejection_reason IS NULL
            """;

    private static final String ORDER_SQL = """
            ORDER BY
                r.received_at ASC,
                r.report_id ASC

            LIMIT ?
            """;

    private final JdbcTemplate jdbc;

    public DistributedWorkerResultDiscoveryService(
            JdbcTemplate jdbc
    ) {

        this.jdbc = Objects.requireNonNull(jdbc);
    }

    public record Cursor(
            OffsetDateTime receivedAt,
            UUID reportId
    ) {

        public Cursor {

            Objects.requireNonNull(receivedAt);
            Objects.requireNonNull(reportId);

            if (NIL_UUID.equals(reportId)) {

                throw new IllegalArgumentException(
                        "Invalid result discovery cursor"
                );
            }
        }
    }

    public record Candidate(
            UUID reportId,
            int reportVersion,
            UUID assignmentEventId,

            long attemptRowId,
            long executionRowId,

            UUID executionId,
            long jobId,

            long workerRegistryId,
            UUID workerInstanceId,

            long fencingToken,
            long executionVersion,

            String reportedStatus,

            OffsetDateTime startedAt,
            OffsetDateTime finishedAt,
            OffsetDateTime receivedAt,

            long receiptVersion
    ) {

        public Cursor cursor() {

            return new Cursor(
                    receivedAt,
                    reportId
            );
        }
    }

    public record Page(
            List<Candidate> candidates,
            Optional<Cursor> nextCursor
    ) {

        public Page {

            candidates = List.copyOf(candidates);

            Objects.requireNonNull(nextCursor);
        }

        public boolean hasMore() {

            return nextCursor.isPresent();
        }
    }

    /**
     * Discovers pending receipts in deterministic
     * received-time and report-identity order.
     *
     * A null cursor starts a new discovery pass.
     *
     * Pagination is advisory. Newly received results
     * may require a subsequent discovery pass.
     */
    @Transactional(
            readOnly = true,
            isolation = Isolation.READ_COMMITTED
    )
    public Page discover(
            int limit,
            Cursor after
    ) {

        if (limit < 1 || limit > MAX_BATCH_SIZE) {

            throw new IllegalArgumentException(
                    "Result discovery batch size must be between 1 and "
                            + MAX_BATCH_SIZE
            );
        }

        String sql = BASE_SQL;

        Object[] parameters;

        if (after == null) {

            parameters = new Object[] {
                    limit + 1
            };

        } else {

            sql += """
                    AND (
                        r.received_at,
                        r.report_id
                    ) > (?, ?)
                    """;

            parameters = new Object[] {
                    after.receivedAt(),
                    after.reportId(),
                    limit + 1
            };
        }

        sql += ORDER_SQL;

        List<Candidate> rows = jdbc.query(
                sql,

                (rs, rowNumber) -> new Candidate(

                        rs.getObject(
                                "report_id",
                                UUID.class
                        ),

                        rs.getInt("report_version"),

                        rs.getObject(
                                "assignment_event_id",
                                UUID.class
                        ),

                        rs.getLong("attempt_id"),

                        rs.getLong("execution_row_id"),

                        rs.getObject(
                                "execution_id",
                                UUID.class
                        ),

                        rs.getLong("job_id"),

                        rs.getLong("worker_registry_id"),

                        rs.getObject(
                                "worker_instance_id",
                                UUID.class
                        ),

                        rs.getLong("fencing_token"),

                        rs.getLong("execution_version"),

                        rs.getString("reported_status"),

                        rs.getObject(
                                "started_at",
                                OffsetDateTime.class
                        ),

                        rs.getObject(
                                "finished_at",
                                OffsetDateTime.class
                        ),

                        rs.getObject(
                                "received_at",
                                OffsetDateTime.class
                        ),

                        rs.getLong("receipt_version")
                ),

                parameters
        );

        boolean hasMore = rows.size() > limit;

        List<Candidate> candidates = List.copyOf(
                rows.subList(
                        0,
                        Math.min(rows.size(), limit)
                )
        );

        Optional<Cursor> nextCursor = hasMore

                ? Optional.of(
                        candidates.getLast().cursor()
                )

                : Optional.empty();

        return new Page(
                candidates,
                nextCursor
        );
    }
}
