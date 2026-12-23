package com.taskmesh.backend.schedule;

import com.taskmesh.backend.entity.JobSchedule;
import com.taskmesh.common.domain.ScheduleStatus;
import com.taskmesh.common.domain.ScheduleType;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.time.Instant;

import static com.taskmesh.backend.schedule.CronScheduleCalculator.*;
import static com.taskmesh.backend.schedule.IntervalScheduleCalculator.Outcome;
import static org.junit.jupiter.api.Assertions.*;

class CronScheduleCalculatorTest {

    private static final Instant START =
            Instant.parse("2027-01-01T00:00:00Z");

    private static Instant time(String value) {
        return Instant.parse(value);
    }

    private JobSchedule schedule(
            String expression,
            String timezone
    ) {

        JobSchedule schedule = new JobSchedule();

        schedule.setJobId(1L);
        schedule.setScheduleType(ScheduleType.CRON);
        schedule.setStatus(ScheduleStatus.ACTIVE);
        schedule.setCronExpression(expression);
        schedule.setTimezone(timezone);
        schedule.setStartAt(START);
        schedule.setTotalRuns(0);

        return schedule;
    }

    @ParameterizedTest
    @CsvSource({
            "UTC, 2027-01-01T09:00:00Z",
            "Asia/Kolkata, 2027-01-01T03:30:00Z",
            "Europe/Stockholm, 2027-01-01T08:00:00Z"
    })
    void shouldConvertLocalCronTimeToUtc(
            String timezone,
            String expected
    ) {

        JobSchedule schedule =
                schedule("0 0 9 * * *", timezone);

        assertEquals(
                time(expected),
                first(schedule, START)
        );
    }

    @Test
    void shouldIncludeExactReferenceBoundary() {

        JobSchedule schedule =
                schedule("0 * * * * *", "UTC");

        assertEquals(
                START,
                first(schedule, START)
        );
    }

    @Test
    void shouldAdvanceAfterFractionalSecondBoundary() {

        JobSchedule schedule =
                schedule("0 * * * * *", "UTC");

        assertEquals(
                START.plusSeconds(60),
                first(schedule, START.plusNanos(1))
        );
    }

    @Test
    void shouldRespectConfiguredStartTime() {

        JobSchedule schedule =
                schedule("0 0 9 * * *", "UTC");

        schedule.setStartAt(
                time("2027-01-03T10:00:00Z")
        );

        assertEquals(
                time("2027-01-04T09:00:00Z"),
                first(schedule, START)
        );
    }

    @Test
    void shouldSkipWeekendsForWeekdaySchedules() {

        JobSchedule schedule =
                schedule("0 0 9 * * MON-FRI", "UTC");

        assertEquals(
                time("2027-01-04T09:00:00Z"),
                first(
                        schedule,
                        time("2027-01-02T00:00:00Z")
                )
        );
    }

    @Test
    void shouldSupportLeapDayScheduling() {

        JobSchedule schedule =
                schedule("0 0 0 29 2 *", "UTC");

        assertEquals(
                time("2028-02-29T00:00:00Z"),
                first(schedule, START)
        );
    }

    @Test
    void shouldSupportLastDayOfMonth() {

        JobSchedule schedule =
                schedule("0 0 0 L * *", "UTC");

        assertEquals(
                time("2027-02-28T00:00:00Z"),
                first(
                        schedule,
                        time("2027-02-01T00:00:00Z")
                )
        );
    }

    @Test
    void shouldReturnNullForImpossibleCalendarDate() {

        JobSchedule schedule =
                schedule("0 0 0 31 2 *", "UTC");

        assertNull(first(schedule, START));
    }

    @Test
    void shouldEnforceInclusiveEndTime() {

        JobSchedule schedule =
                schedule("0 0 9 * * *", "UTC");

        Instant occurrence =
                time("2027-01-01T09:00:00Z");

        schedule.setEndAt(occurrence);

        assertEquals(
                occurrence,
                first(schedule, START)
        );

        assertNull(
                first(
                        schedule,
                        occurrence.plusNanos(1)
                )
        );

        schedule.setEndAt(
                occurrence.minusSeconds(1)
        );

        assertNull(first(schedule, START));
    }

    @Test
    void shouldRejectInitialOccurrenceAtRunLimit() {

        JobSchedule schedule =
                schedule("0 * * * * *", "UTC");

        schedule.setMaxRuns(5L);
        schedule.setTotalRuns(5);

        assertNull(first(schedule, START));
    }

    @Test
    void shouldCalculateNextOccurrenceAfterDispatch() {

        JobSchedule schedule =
                schedule("0 */5 * * * *", "UTC");

        schedule.setNextRunAt(START);

        var result = afterDispatch(
                schedule,
                START,
                1
        );

        assertEquals(
                Outcome.NEXT_RUN_AVAILABLE,
                result.outcome()
        );

        assertEquals(
                START.plusSeconds(300),
                result.nextRunAt()
        );

        assertEquals(
                START,
                schedule.getNextRunAt()
        );

        assertEquals(0L, schedule.getTotalRuns());
    }

    @Test
    void shouldExhaustScheduleAfterFinalPermittedRun() {

        JobSchedule schedule =
                schedule("0 * * * * *", "UTC");

        schedule.setMaxRuns(1L);

        var result = afterDispatch(
                schedule,
                START,
                1
        );

        assertEquals(
                Outcome.EXHAUSTED,
                result.outcome()
        );

        assertNull(result.nextRunAt());

        schedule.setMaxRuns(null);
        schedule.setEndAt(START.plusSeconds(30));

        assertEquals(
                Outcome.EXHAUSTED,
                afterDispatch(schedule, START, 1)
                        .outcome()
        );
    }

    @Test
    void shouldSkipNonexistentLocalTimeDuringSpringDst() {

        JobSchedule schedule = schedule(
                "0 30 2 * * *",
                "Europe/Stockholm"
        );

        // On 2027-03-28, local 02:30 does not exist.
        Instant reference =
                time("2027-03-28T00:00:00Z");

        assertEquals(
                time("2027-03-29T00:30:00Z"),
                first(schedule, reference)
        );
    }

    @Test
    void shouldUseEarlierOccurrenceDuringAutumnDst() {

        JobSchedule schedule = schedule(
                "0 30 2 * * *",
                "Europe/Stockholm"
        );

        Instant earlier =
                time("2027-10-31T00:30:00Z");

        assertEquals(
                earlier,
                first(
                        schedule,
                        time("2027-10-31T00:00:00Z")
                )
        );

        var next = afterDispatch(
                schedule,
                earlier,
                1
        );

        // Do not execute the repeated 02:30 again.
        assertEquals(
                time("2027-11-01T01:30:00Z"),
                next.nextRunAt()
        );
    }

    @Test
    void shouldSkipRepeatedHourWhenResumingDuringOverlap() {

        JobSchedule schedule = schedule(
                "0 30 2 * * *",
                "Europe/Stockholm"
        );

        // Local time is 02:15 for the second time.
        Instant reference =
                time("2027-10-31T01:15:00Z");

        assertEquals(
                time("2027-11-01T01:30:00Z"),
                first(schedule, reference)
        );
    }

    @Test
    void shouldRespectMaximumSupportedDate() {

        JobSchedule schedule =
                schedule("* * * * * *", "UTC");

        Instant maximum =
                time("9999-12-31T23:59:59Z");

        assertEquals(
                maximum,
                first(schedule, maximum)
        );

        assertNull(
                first(
                        schedule,
                        maximum.plusSeconds(1)
                )
        );

        assertEquals(
                Outcome.EXHAUSTED,
                afterDispatch(schedule, maximum, 1)
                        .outcome()
        );
    }

    @Test
    void shouldRejectInvalidCalculationArguments() {

        JobSchedule schedule =
                schedule("0 * * * * *", "UTC");

        assertThrows(
                IllegalArgumentException.class,
                () -> afterDispatch(
                        schedule, START, 0
                )
        );

        assertThrows(
                IllegalArgumentException.class,
                () -> afterDispatch(
                        schedule,
                        START.minusSeconds(1),
                        1
                )
        );

        schedule.setScheduleType(
                ScheduleType.FIXED_RATE
        );

        assertThrows(
                IllegalArgumentException.class,
                () -> first(schedule, START)
        );
    }
}
