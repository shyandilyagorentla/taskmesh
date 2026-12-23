package com.taskmesh.backend.schedule;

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

@Service
public class DueSchedulePollingService {

    private static final Logger log =
            LoggerFactory.getLogger(
                    DueSchedulePollingService.class
            );

    private final JdbcTemplate jdbcTemplate;

    private final ScheduledExecutionGenerator generator;

    public DueSchedulePollingService(
            JdbcTemplate jdbcTemplate,
            ScheduledExecutionGenerator generator
    ) {

        this.jdbcTemplate = jdbcTemplate;
        this.generator = generator;
    }

    private record Candidate(
            Long jobId,
            Long scheduleId
    ) {
    }

    public record PollResult(
            int discovered,
            int created,
            int skipped,
            int duplicates,
            int failed
    ) {
    }

    public PollResult poll(
            Instant referenceTime,
            int batchSize
    ) {

        if (batchSize < 1 || batchSize > 100) {

            throw new IllegalArgumentException(
                    "Batch size must be between 1 and 100"
            );
        }

        Instant now = Objects.requireNonNull(referenceTime)
                .truncatedTo(ChronoUnit.MICROS);

        List<Candidate> candidates = jdbcTemplate.query(
                """
                SELECT
                    s.job_id,
                    s.id AS schedule_id
                FROM job_schedules s
                JOIN jobs j
                    ON j.id = s.job_id
                WHERE s.status = 'ACTIVE'
                  AND j.status = 'ACTIVE'
                  AND s.next_run_at IS NOT NULL
                  AND s.next_run_at <= ?
                  AND (
                      s.max_runs IS NULL
                      OR s.total_runs < s.max_runs
                  )
                ORDER BY s.next_run_at ASC, s.id ASC
                LIMIT ?
                """,
                statement -> {

                    statement.setObject(
                            1,
                            OffsetDateTime.ofInstant(
                                    now,
                                    ZoneOffset.UTC
                            )
                    );

                    statement.setInt(2, batchSize);
                },
                (row, number) -> new Candidate(
                        row.getLong("job_id"),
                        row.getLong("schedule_id")
                )
        );

        int created = 0;
        int skipped = 0;
        int duplicates = 0;
        int failed = 0;

        for (Candidate candidate : candidates) {

            try {

                var result = generator.generate(
                        candidate.jobId(),
                        candidate.scheduleId(),
                        now
                );

                switch (result) {

                    case CREATED -> created++;

                    case SKIPPED -> skipped++;

                    case DUPLICATE -> {

                        duplicates++;

                        log.warn(
                                "Existing occurrence for due schedule {}",
                                candidate.scheduleId()
                        );
                    }
                }

            } catch (RuntimeException exception) {

                failed++;

                log.error(
                        "Schedule generation failed: scheduleId={}, errorType={}",
                        candidate.scheduleId(),
                        exception.getClass().getSimpleName()
                );
            }
        }

        return new PollResult(
                candidates.size(),
                created,
                skipped,
                duplicates,
                failed
        );
    }
}
