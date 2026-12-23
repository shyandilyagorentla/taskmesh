package com.taskmesh.backend.execution;

import com.taskmesh.common.domain.ExecutionStatus;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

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

    public ExecutionQueueService(
            JdbcTemplate jdbcTemplate,
            ExecutionLifecycleService lifecycleService
    ) {

        this.jdbcTemplate = jdbcTemplate;
        this.lifecycleService = lifecycleService;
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

    private List<Candidate> discover(
            ExecutionStatus status,
            Instant now,
            int limit
    ) {

        return jdbcTemplate.query(
                """
                SELECT
                    e.id AS execution_id,
                    e.job_id
                FROM job_executions e
                JOIN jobs j
                    ON j.id = e.job_id
                WHERE e.status = ?
                  AND j.status = 'ACTIVE'
                  AND e.available_at <= ?
                  AND e.attempt_count < e.max_retries + 1
                  AND (
                      e.status <> 'QUEUED'
                      OR e.queued_at <= ?
                  )
                ORDER BY
                    e.priority_weight DESC,
                    e.available_at ASC,
                    e.id ASC
                LIMIT ?
                """,
                statement -> {

                    OffsetDateTime timestamp =
                            OffsetDateTime.ofInstant(
                                    now,
                                    ZoneOffset.UTC
                            );

                    statement.setString(1, status.name());
                    statement.setObject(2, timestamp);
                    statement.setObject(3, timestamp);
                    statement.setInt(4, limit);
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
