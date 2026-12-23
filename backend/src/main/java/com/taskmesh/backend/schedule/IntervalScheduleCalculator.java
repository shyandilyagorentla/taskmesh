package com.taskmesh.backend.schedule;

import com.taskmesh.backend.entity.JobSchedule;
import com.taskmesh.common.domain.ScheduleType;

import java.time.Duration;
import java.time.Instant;
import java.util.Objects;

public final class IntervalScheduleCalculator {

    private static final Instant MAX_DATE =
            Instant.parse("9999-12-31T23:59:59Z");

    private IntervalScheduleCalculator() {
    }

    public enum Outcome {
        NEXT_RUN_AVAILABLE,
        AWAITING_COMPLETION,
        EXHAUSTED
    }

    public record Decision(
            Outcome outcome,
            Instant nextRunAt
    ) {
    }

    public static Instant first(
            JobSchedule schedule,
            Instant now
    ) {

        requireIntervalMode(schedule);

        Objects.requireNonNull(now, "Reference time is required");

        if (limitReached(schedule, schedule.getTotalRuns())
                || now.isAfter(MAX_DATE)) {

            return null;
        }

        Instant start = schedule.getStartAt();

        Instant earliest = start.isAfter(now)
                ? start
                : now;

        Instant candidate = switch (
                schedule.getScheduleType()
        ) {

            case ONE_TIME ->
                    start.isBefore(now)
                            ? null
                            : start;

            case FIXED_RATE ->
                    alignFixedRate(
                            start,
                            earliest,
                            interval(schedule)
                    );

            case FIXED_DELAY -> earliest;

            case CRON ->
                    throw new IllegalArgumentException(
                            "Cron requires a separate calculator"
                    );
        };

        return withinWindow(schedule, candidate)
                ? candidate
                : null;
    }

    public static Decision afterDispatch(
            JobSchedule schedule,
            Instant scheduledAt,
            long runsAfterDispatch
    ) {

        requireIntervalMode(schedule);

        validateDispatchedOccurrence(
                schedule,
                scheduledAt,
                runsAfterDispatch
        );

        if (limitReached(schedule, runsAfterDispatch)
                || schedule.getScheduleType()
                    == ScheduleType.ONE_TIME) {

            return exhausted();
        }

        return switch (schedule.getScheduleType()) {

            case FIXED_RATE -> decision(
                    schedule,
                    scheduledAt.plusSeconds(
                            interval(schedule)
                    )
            );

            case FIXED_DELAY -> new Decision(
                    Outcome.AWAITING_COMPLETION,
                    null
            );

            default ->
                    throw new IllegalArgumentException(
                            "Unsupported scheduling mode"
                    );
        };
    }

    public static Decision afterCompletion(
            JobSchedule schedule,
            Instant scheduledAt,
            Instant completedAt,
            long runsAfterDispatch
    ) {

        if (schedule.getScheduleType()
                != ScheduleType.FIXED_DELAY) {

            throw new IllegalArgumentException(
                    "Completion-based calculation requires FIXED_DELAY"
            );
        }

        validateDispatchedOccurrence(
                schedule,
                scheduledAt,
                runsAfterDispatch
        );

        Objects.requireNonNull(
                completedAt,
                "Completion time is required"
        );

        if (completedAt.isBefore(scheduledAt)) {

            throw new IllegalArgumentException(
                    "Completion cannot precede the scheduled occurrence"
            );
        }

        if (limitReached(schedule, runsAfterDispatch)
                || completedAt.isAfter(MAX_DATE)) {

            return exhausted();
        }

        return decision(
                schedule,
                completedAt.plusSeconds(
                        interval(schedule)
                )
        );
    }

    private static Instant alignFixedRate(
            Instant start,
            Instant earliest,
            long interval
    ) {

        long elapsedSeconds = Duration.between(
                start,
                earliest
        ).getSeconds();

        long periods = elapsedSeconds / interval;

        Instant candidate = start.plusSeconds(
                Math.multiplyExact(periods, interval)
        );

        if (candidate.isBefore(earliest)) {

            candidate = candidate.plusSeconds(interval);
        }

        return candidate;
    }

    private static boolean limitReached(
            JobSchedule schedule,
            long totalRuns
    ) {

        if (totalRuns < 0) {

            throw new IllegalArgumentException(
                    "Run count cannot be negative"
            );
        }

        return schedule.getMaxRuns() != null
                && totalRuns >= schedule.getMaxRuns();
    }

    private static boolean withinWindow(
            JobSchedule schedule,
            Instant candidate
    ) {

        return candidate != null
                && !candidate.isBefore(
                        schedule.getStartAt()
                )
                && !candidate.isAfter(MAX_DATE)
                && (
                        schedule.getEndAt() == null
                        || !candidate.isAfter(
                                schedule.getEndAt()
                        )
                );
    }

    private static void validateDispatchedOccurrence(
            JobSchedule schedule,
            Instant scheduledAt,
            long runsAfterDispatch
    ) {

        if (runsAfterDispatch < 1) {

            throw new IllegalArgumentException(
                    "Dispatched occurrence requires a positive run count"
            );
        }

        if (!withinWindow(schedule, scheduledAt)) {

            throw new IllegalArgumentException(
                    "Occurrence is outside the scheduling window"
            );
        }
    }

    private static long interval(JobSchedule schedule) {

        Long interval = schedule.getIntervalSeconds();

        if (interval == null
                || interval < 1
                || interval > 31536000) {

            throw new IllegalArgumentException(
                    "Invalid scheduling interval"
            );
        }

        return interval;
    }

    private static void requireIntervalMode(
            JobSchedule schedule
    ) {

        Objects.requireNonNull(schedule);

        if (schedule.getScheduleType() == null
                || schedule.getScheduleType()
                    == ScheduleType.CRON) {

            throw new IllegalArgumentException(
                    "Unsupported interval scheduling mode"
            );
        }
    }

    private static Decision decision(
            JobSchedule schedule,
            Instant candidate
    ) {

        if (!withinWindow(schedule, candidate)) {

            return exhausted();
        }

        return new Decision(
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
