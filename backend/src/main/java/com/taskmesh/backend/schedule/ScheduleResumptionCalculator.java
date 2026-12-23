package com.taskmesh.backend.schedule;

import com.taskmesh.backend.entity.JobSchedule;
import com.taskmesh.common.domain.ScheduleType;

import org.springframework.stereotype.Component;

import java.time.Instant;

import static com.taskmesh.backend.schedule.IntervalScheduleCalculator.*;

@Component
public class ScheduleResumptionCalculator {

    private static final Instant MAX_DATE =
            Instant.parse("9999-12-31T23:59:59Z");

    private final FixedDelayHistory history;

    public ScheduleResumptionCalculator(
            FixedDelayHistory history
    ) {

        this.history = history;
    }

    public Decision calculate(
            JobSchedule schedule,
            Instant now
    ) {

        if (schedule.getMaxRuns() != null
                && schedule.getTotalRuns()
                    >= schedule.getMaxRuns()) {

            return exhausted();
        }

        if (!withinEndBoundary(schedule, now)) {
            return exhausted();
        }

        if (schedule.getTotalRuns() == 0) {

            return decision(
                    ScheduleFirstOccurrence.calculate(
                            schedule,
                            now
                    )
            );
        }

        if (schedule.getLastRunAt() == null) {

            throw new IllegalStateException(
                    "Schedule execution history is inconsistent"
            );
        }

        if (schedule.getScheduleType() == ScheduleType.ONE_TIME) {

            return exhausted();
        }

        if (schedule.getScheduleType() == ScheduleType.FIXED_DELAY) {

            Decision previous = history.resolve(schedule);

            if (previous.outcome() != Outcome.NEXT_RUN_AVAILABLE) {

                return previous;
            }

            // Never recreate occurrences missed while paused.
            Instant candidate = previous.nextRunAt().isAfter(now)
                    ? previous.nextRunAt()
                    : now;

            return withinEndBoundary(schedule, candidate)
                    ? decision(candidate)
                    : exhausted();
        }

        // Ensure a previously generated timestamp cannot
        // be selected again after resumption.
        Instant afterLastRun = schedule.getLastRunAt()
                .plusNanos(1000);

        Instant earliest = afterLastRun.isAfter(now)
                ? afterLastRun
                : now;

        return decision(
                ScheduleFirstOccurrence.calculate(
                        schedule,
                        earliest
                )
        );
    }

    private static boolean withinEndBoundary(
            JobSchedule schedule,
            Instant candidate
    ) {

        return !candidate.isAfter(MAX_DATE)
                && (
                        schedule.getEndAt() == null
                        || !candidate.isAfter(schedule.getEndAt())
                );
    }

    private static Decision decision(Instant candidate) {

        return candidate == null
                ? exhausted()
                : new Decision(
                        Outcome.NEXT_RUN_AVAILABLE,
                        candidate
                );
    }

    private static Decision exhausted() {

        return new Decision(
                Outcome.EXHAUSTED,
                null
        );
    }
}
