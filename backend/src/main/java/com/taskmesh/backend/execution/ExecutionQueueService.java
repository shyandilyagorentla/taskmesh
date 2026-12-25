package com.taskmesh.backend.execution;

import com.taskmesh.common.domain.ExecutionStatus;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;

import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

@Service
public class ExecutionQueueService {

    private static final Logger log =
            LoggerFactory.getLogger(
                    ExecutionQueueService.class
            );

    private final JdbcTemplate jdbcTemplate;

    private final ExecutionLifecycleService lifecycleService;

    private final boolean agingEnabled;

    public ExecutionQueueService(
            JdbcTemplate jdbcTemplate,
            ExecutionLifecycleService lifecycleService
    ) {

        this(jdbcTemplate, lifecycleService, false);
    }

    @Autowired
    public ExecutionQueueService(
            JdbcTemplate jdbcTemplate,
            ExecutionLifecycleService lifecycleService,

            @Value("${taskmesh.execution.priority-aging.enabled:true}")
            boolean agingEnabled
    ) {

        this.jdbcTemplate = jdbcTemplate;

        this.lifecycleService = lifecycleService;

        this.agingEnabled = agingEnabled;
    }

    private record Candidate(
            Long jobId,
            Long executionId
    ) {
    }

    public record QueueResult(
            int discovered,
            int enqueued,
            int skipped,
            int failed
    ) {
    }

    public QueueResult enqueueDue(
            Instant referenceTime,
            int batchSize
    ) {

        validateBatchSize(batchSize);

        Instant now = normalize(referenceTime);

        List<Candidate> candidates = discover(
                ExecutionStatus.SCHEDULED,
                now,
                batchSize
        );

        int enqueued = 0;
        int skipped = 0;
        int failed = 0;

        for (Candidate candidate : candidates) {

            try {

                boolean updated = lifecycleService.enqueue(
                        candidate.jobId(),
                        candidate.executionId(),
                        now
                );

                if (updated) {
                    enqueued++;
                } else {
                    skipped++;
                }

            } catch (RuntimeException exception) {

                failed++;

                log.error(
                        "Execution enqueue failed: executionId={}, errorType={}",
                        candidate.executionId(),
                        exception.getClass().getSimpleName()
                );
            }
        }

        return new QueueResult(
                candidates.size(),
                enqueued,
                skipped,
                failed
        );
    }

    public Optional<ExecutionLifecycleService.ClaimedExecution>
    claimNext(
            Instant referenceTime,
            int searchLimit
    ) {

        validateBatchSize(searchLimit);

        Instant now = normalize(referenceTime);

        List<Candidate> candidates = discover(
                ExecutionStatus.QUEUED,
                now,
                searchLimit
        );

        for (Candidate candidate : candidates) {

            var claimed = lifecycleService.claim(
                    candidate.jobId(),
                    candidate.executionId(),
                    now
            );

            if (claimed.isPresent()) {

                return claimed;
            }
        }

        return Optional.empty();
    }

    private record RetryCandidate(
            Long jobId,
            Long executionId,
            Long version
    ) {}

    public record RetryPass(
            int discovered,
            int advanced,
            int skipped,
            int failed
    ) {}

    public record RetryResult(
            RetryPass scheduling,
            RetryPass requeuing
    ) {}

    /**
     * Runtime entry point using PostgreSQL time.
     *
     * Each candidate is advanced independently.
     * A failed transition does not roll back other
     * successfully committed candidates.
     */
    public RetryResult advanceRetries(int batchSize) {

        validateBatchSize(batchSize);

        RetryPass requeuing = runRetryPass(
                true,
                databaseNow(),
                batchSize,
                true
        );

        RetryPass scheduling = runRetryPass(
                false,
                databaseNow(),
                batchSize,
                true
        );

        return new RetryResult(
                scheduling,
                requeuing
        );
    }

    /**
     * Explicit reference time for deterministic
     * integration testing and controlled callers.
     */
    public RetryResult advanceRetries(
            Instant referenceTime,
            int batchSize
    ) {

        validateBatchSize(batchSize);

        Instant now = normalize(referenceTime);

        RetryPass requeuing = runRetryPass(
                true,
                now,
                batchSize,
                false
        );

        RetryPass scheduling = runRetryPass(
                false,
                now,
                batchSize,
                false
        );

        return new RetryResult(
                scheduling,
                requeuing
        );
    }

    private Instant databaseNow() {

        OffsetDateTime now = Objects.requireNonNull(
                jdbcTemplate.queryForObject(
                        "SELECT clock_timestamp()",
                        OffsetDateTime.class
                )
        );

        return normalize(now.toInstant());
    }

    private RetryPass runRetryPass(
            boolean requeue,
            Instant referenceTime,
            int batchSize,
            boolean useDatabaseClock
    ) {

        List<RetryCandidate> candidates =
                discoverRetries(
                        requeue,
                        referenceTime,
                        batchSize
                );

        int advanced = 0;
        int skipped = 0;
        int failed = 0;

        for (RetryCandidate candidate : candidates) {

            try {

                // Obtain fresh database time after
                // discovery for runtime transitions.

                Instant now = useDatabaseClock
                        ? databaseNow()
                        : referenceTime;

                boolean updated = requeue

                        ? lifecycleService.requeueRetry(
                                candidate.jobId(),
                                candidate.executionId(),
                                now,
                                candidate.version()
                        )

                        : lifecycleService.scheduleRetry(
                                candidate.jobId(),
                                candidate.executionId(),
                                now,
                                candidate.version()
                        );

                if (updated) {

                    advanced++;

                } else {

                    skipped++;
                }

            } catch (RuntimeException exception) {

                failed++;

                log.error(
                        "Local retry transition failed: executionId={}, requeue={}, errorType={}",
                        candidate.executionId(),
                        requeue,
                        exception.getClass().getSimpleName()
                );
            }
        }

        return new RetryPass(
                candidates.size(),
                advanced,
                skipped,
                failed
        );
    }

    private List<RetryCandidate> discoverRetries(
            boolean requeue,
            Instant referenceTime,
            int limit
    ) {

        String sql = """
                SELECT

                    e.id AS execution_id,

                    e.job_id,

                    e.version

                FROM job_executions e

                JOIN jobs j
                    ON j.id = e.job_id

                WHERE j.status = 'ACTIVE'

                  AND e.execution_engine = 'LOCAL'

                  AND e.attempt_count > 0

                  AND e.attempt_count <
                      e.max_retries + 1

                  AND e.started_at IS NOT NULL

                  AND e.started_at <= ?

                  AND e.completed_at IS NULL

                  AND e.cancellation_requested_at IS NULL

                  AND e.result_payload IS NULL

                  AND NOT EXISTS (

                      SELECT 1

                      FROM execution_attempts a

                      WHERE a.execution_id = e.id
                  )

                  AND NOT EXISTS (

                      SELECT 1

                      FROM execution_assignment_intents i

                      WHERE i.execution_row_id = e.id

                        AND i.status = 'OPEN'
                  )
                """;

        if (requeue) {

            sql += """
                    AND e.status = 'RETRY_SCHEDULED'

                    AND e.next_retry_at <= ?

                    AND e.available_at <= ?

                    ORDER BY
                        e.next_retry_at ASC,
                        e.id ASC

                    LIMIT ?
                    """;

        } else {

            sql += """
                    AND e.next_retry_at IS NULL

                    AND (

                        (
                            e.status = 'FAILED'

                            AND starts_with(
                                e.error_message,
                                'TRANSIENT_FAILURE:'
                            )
                        )

                        OR

                        (
                            e.status = 'TIMED_OUT'

                            AND starts_with(
                                e.error_message,
                                'TIMED_OUT:'
                            )
                        )
                    )

                    ORDER BY
                        e.started_at ASC,
                        e.id ASC

                    LIMIT ?
                    """;
        }

        return jdbcTemplate.query(
                sql,

                statement -> {

                    OffsetDateTime timestamp =
                            OffsetDateTime.ofInstant(
                                    referenceTime,
                                    ZoneOffset.UTC
                            );

                    statement.setObject(
                            1,
                            timestamp
                    );

                    if (requeue) {

                        statement.setObject(
                                2,
                                timestamp
                        );

                        statement.setObject(
                                3,
                                timestamp
                        );

                        statement.setInt(
                                4,
                                limit
                        );

                    } else {

                        statement.setInt(
                                2,
                                limit
                        );
                    }
                },

                (row, number) ->
                        new RetryCandidate(
                                row.getLong("job_id"),
                                row.getLong("execution_id"),
                                row.getLong("version")
                        )
        );
    }

    private List<Candidate> discover(
            ExecutionStatus status,
            Instant now,
            int limit
    ) {

        boolean ageQueued = agingEnabled
                && status == ExecutionStatus.QUEUED;

        String agingJoin = ageQueued

                ? """
                  CROSS JOIN (
                      SELECT CAST(? AS timestamptz)
                          AS reference_time
                  ) aging
                  """

                : "";

        String weightSql = ageQueued

                ? ExecutionPriorityAgingPolicy
                        .EFFECTIVE_WEIGHT_SQL

                : "e.priority_weight";

        String timeSql = ageQueued

                ? ExecutionPriorityAgingPolicy
                        .ELIGIBLE_SINCE_SQL

                : "e.available_at";

        return jdbcTemplate.query(
                """
                SELECT
                    e.id AS execution_id,
                    e.job_id
                FROM job_executions e
                JOIN jobs j
                    ON j.id = e.job_id
                %s
                WHERE e.status = ?
                  AND j.status = 'ACTIVE'
                  AND e.available_at <= ?
                  AND e.attempt_count < e.max_retries + 1

                  AND (

                      e.status <> 'QUEUED'

                      OR (

                          (

                              e.execution_engine = 'LOCAL'

                              OR (

                                  e.execution_engine IS NULL

                                  AND e.attempt_count = 0
                              )
                          )

                          AND NOT EXISTS (

                              SELECT 1

                              FROM execution_attempts a

                              WHERE a.execution_id = e.id
                          )

                          AND NOT EXISTS (

                              SELECT 1

                              FROM execution_assignment_intents i

                              WHERE i.execution_row_id = e.id

                                AND i.status = 'OPEN'
                          )
                      )
                  )

                  AND (
                      e.status <> 'QUEUED'
                      OR e.queued_at <= ?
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
                statement -> {

                    OffsetDateTime timestamp =
                            OffsetDateTime.ofInstant(
                                    now,
                                    ZoneOffset.UTC
                            );

                    int index = 1;

                    if (ageQueued) {

                        statement.setObject(
                                index++,
                                timestamp
                        );
                    }

                    statement.setString(
                            index++,
                            status.name()
                    );

                    statement.setObject(
                            index++,
                            timestamp
                    );

                    statement.setObject(
                            index++,
                            timestamp
                    );

                    statement.setInt(
                            index,
                            limit
                    );
                },
                (row, number) -> new Candidate(
                        row.getLong("job_id"),
                        row.getLong("execution_id")
                )
        );
    }

    private static Instant normalize(Instant referenceTime) {

        return Objects.requireNonNull(referenceTime)
                .truncatedTo(ChronoUnit.MICROS);
    }

    private static void validateBatchSize(int batchSize) {

        if (batchSize < 1 || batchSize > 100) {

            throw new IllegalArgumentException(
                    "Batch size must be between 1 and 100"
            );
        }
    }
}
