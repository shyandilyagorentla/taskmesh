package com.taskmesh.backend.schedule;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;

import java.util.List;

@Service
public class FixedDelayPollingService {

    private static final Logger log =
            LoggerFactory.getLogger(FixedDelayPollingService.class);

    private final JdbcTemplate jdbcTemplate;
    private final FixedDelayCompletionService completionService;

    public FixedDelayPollingService(
            JdbcTemplate jdbcTemplate,
            FixedDelayCompletionService completionService
    ) {
        this.jdbcTemplate = jdbcTemplate;
        this.completionService = completionService;
    }

    private record Candidate(Long jobId, Long scheduleId) {
    }

    public record PollResult(
            int discovered,
            int continued,
            int completed,
            int skipped,
            int failed
    ) {
    }

    public PollResult poll(int batchSize) {

        if (batchSize < 1 || batchSize > 100) {
            throw new IllegalArgumentException(
                    "Batch size must be between 1 and 100"
            );
        }

        List<Candidate> candidates = jdbcTemplate.query(
                """
                SELECT
                    s.job_id,
                    s.id AS schedule_id
                FROM job_schedules s
                JOIN jobs j
                    ON j.id = s.job_id
                JOIN job_executions e
                    ON e.schedule_id = s.id
                   AND e.scheduled_at = s.last_run_at
                WHERE s.schedule_type = 'FIXED_DELAY'
                  AND s.status = 'ACTIVE'
                  AND j.status = 'ACTIVE'
                  AND s.next_run_at IS NULL
                  AND s.total_runs > 0
                  AND e.status IN (
                      'SUCCEEDED',
                      'CANCELLED',
                      'DEAD_LETTER'
                  )
                  AND e.completed_at IS NOT NULL
                ORDER BY e.completed_at ASC, s.id ASC
                LIMIT ?
                """,
                (row, number) -> new Candidate(
                        row.getLong("job_id"),
                        row.getLong("schedule_id")
                ),
                batchSize
        );

        int continued = 0;
        int completed = 0;
        int skipped = 0;
        int failed = 0;

        for (Candidate candidate : candidates) {

            try {

                var result = completionService.reconcile(
                        candidate.jobId(),
                        candidate.scheduleId()
                );

                switch (result) {

                    case NEXT_RUN_SCHEDULED -> continued++;

                    case COMPLETED -> completed++;

                    case WAITING, SKIPPED -> skipped++;
                }

            } catch (RuntimeException exception) {

                failed++;

                log.error(
                        "Completion reconciliation failed: scheduleId={}, errorType={}",
                        candidate.scheduleId(),
                        exception.getClass().getSimpleName()
                );
            }
        }

        return new PollResult(
                candidates.size(),
                continued,
                completed,
                skipped,
                failed
        );
    }
}
