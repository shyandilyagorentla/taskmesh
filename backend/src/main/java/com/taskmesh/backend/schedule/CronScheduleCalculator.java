package com.taskmesh.backend.schedule;

import com.taskmesh.backend.entity.JobSchedule;
import com.taskmesh.common.domain.ScheduleType;

import org.springframework.scheduling.support.CronExpression;

import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.zone.ZoneOffsetTransition;
import java.time.zone.ZoneRules;

import java.util.List;
import java.util.Objects;

import static com.taskmesh.backend.schedule
        .IntervalScheduleCalculator.Decision;

import static com.taskmesh.backend.schedule
        .IntervalScheduleCalculator.Outcome;

public final class CronScheduleCalculator {

    private static final Instant MAX_DATE =
            Instant.parse("9999-12-31T23:59:59Z");

    private CronScheduleCalculator() {
    }

    public static Instant first(
            JobSchedule schedule,
            Instant now
    ) {

        requireCron(schedule);

        Objects.requireNonNull(now);

        if (limitReached(schedule, schedule.getTotalRuns())) {
            return null;
        }

        Instant earliest = schedule.getStartAt().isAfter(now)
                ? schedule.getStartAt()
                : now;

        return nextAtOrAfter(schedule, earliest);
    }

    public static Decision afterDispatch(
            JobSchedule schedule,
            Instant scheduledAt,
            long runsAfterDispatch
    ) {

        requireCron(schedule);

        if (runsAfterDispatch < 1
                || !withinWindow(schedule, scheduledAt)) {

            throw new IllegalArgumentException(
                    "Invalid dispatched cron occurrence"
            );
        }

        if (limitReached(schedule, runsAfterDispatch)
                || !scheduledAt.isBefore(MAX_DATE)) {

            return exhausted();
        }

        Instant candidate = nextAtOrAfter(
                schedule,
                scheduledAt.plusNanos(1)
        );

        return candidate == null
                ? exhausted()
                : new Decision(
                        Outcome.NEXT_RUN_AVAILABLE,
                        candidate
                );
    }

    private static Instant nextAtOrAfter(
            JobSchedule schedule,
            Instant earliest
    ) {

        if (earliest.isAfter(MAX_DATE)
                || (schedule.getEndAt() != null
                    && earliest.isAfter(schedule.getEndAt()))) {

            return null;
        }

        CronExpression expression = CronExpression.parse(
                schedule.getCronExpression()
        );

        ZoneId zone = ZoneId.of(schedule.getTimezone());

        ZoneRules rules = zone.getRules();

        var zonedReference = earliest.atZone(zone);

        LocalDateTime localReference =
                zonedReference.toLocalDateTime();

        List<ZoneOffset> referenceOffsets =
                rules.getValidOffsets(localReference);

        // When already inside the second occurrence of
        // a repeated hour, skip the remainder of that hour.
        if (referenceOffsets.size() == 2
                && zonedReference.getOffset()
                    .equals(referenceOffsets.get(1))) {

            ZoneOffsetTransition transition =
                    rules.getTransition(localReference);

            localReference =
                    transition.getDateTimeBefore();
        }

        LocalDateTime cursor =
                localReference.minusNanos(1);

        LocalDateTime maximumLocal =
                LocalDateTime.ofInstant(MAX_DATE, zone);

        while (true) {

            LocalDateTime candidate =
                    expression.next(cursor);

            if (candidate == null
                    || candidate.isAfter(maximumLocal)) {

                return null;
            }

            List<ZoneOffset> offsets =
                    rules.getValidOffsets(candidate);

            // Nonexistent local time during a DST gap.
            if (offsets.isEmpty()) {

                ZoneOffsetTransition transition =
                        rules.getTransition(candidate);

                cursor = transition
                        .getDateTimeAfter()
                        .minusNanos(1);

                continue;
            }

            // For repeated local times, choose the
            // earlier valid offset only.
            Instant occurrence = candidate.toInstant(
                    offsets.getFirst()
            );

            if (occurrence.isBefore(earliest)) {

                cursor = candidate;

                continue;
            }

            return withinWindow(schedule, occurrence)
                    ? occurrence
                    : null;
        }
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

    private static boolean limitReached(
            JobSchedule schedule,
            long runs
    ) {

        if (runs < 0) {

            throw new IllegalArgumentException(
                    "Run count cannot be negative"
            );
        }

        return schedule.getMaxRuns() != null
                && runs >= schedule.getMaxRuns();
    }

    private static void requireCron(
            JobSchedule schedule
    ) {

        Objects.requireNonNull(schedule);

        if (schedule.getScheduleType()
                != ScheduleType.CRON) {

            throw new IllegalArgumentException(
                    "CRON scheduling mode is required"
            );
        }
    }

    private static Decision exhausted() {

        return new Decision(
                Outcome.EXHAUSTED,
                null
        );
    }
}
