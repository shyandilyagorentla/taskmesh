package com.taskmesh.backend.schedule;

import com.taskmesh.backend.entity.JobSchedule;
import com.taskmesh.common.domain.ScheduleStatus;
import com.taskmesh.common.domain.ScheduleType;

import org.junit.jupiter.api.Test;

import java.time.Instant;

import static com.taskmesh.backend.schedule
        .IntervalScheduleCalculator.*;

import static org.junit.jupiter.api.Assertions.*;

class IntervalScheduleCalculatorTest {

    private static final Instant START =
            Instant.parse("2030-01-01T10:00:00Z");

    private JobSchedule schedule(ScheduleType type) {

        JobSchedule schedule = new JobSchedule();

        schedule.setJobId(1L);
        schedule.setScheduleType(type);
        schedule.setStatus(ScheduleStatus.ACTIVE);
        schedule.setTimezone("UTC");
        schedule.setStartAt(START);
        schedule.setTotalRuns(0);

        switch (type) {

            case ONE_TIME -> schedule.setMaxRuns(1L);

            case FIXED_RATE, FIXED_DELAY ->
                    schedule.setIntervalSeconds(60L);

            case CRON ->
                    schedule.setCronExpression(
                            "0 * * * * *"
                    );
        }

        return schedule;
    }

    @Test
    void shouldReturnFutureOneTimeOccurrence() {

        JobSchedule schedule =
                schedule(ScheduleType.ONE_TIME);

        assertEquals(
                START,
                first(schedule, START.minusSeconds(60))
        );
    }

    @Test
    void shouldAllowOneTimeOccurrenceExactlyAtReferenceTime() {

        JobSchedule schedule =
                schedule(ScheduleType.ONE_TIME);

        assertEquals(
                START,
                first(schedule, START)
        );
    }

    @Test
    void shouldRejectExpiredOneTimeOccurrence() {

        JobSchedule schedule =
                schedule(ScheduleType.ONE_TIME);

        assertNull(
                first(
                        schedule,
                        START.plusNanos(1)
                )
        );
    }

    @Test
    void shouldExhaustOneTimeScheduleAfterDispatch() {

        JobSchedule schedule =
                schedule(ScheduleType.ONE_TIME);

        Decision decision = afterDispatch(
                schedule,
                START,
                1
        );

        assertEquals(
                Outcome.EXHAUSTED,
                decision.outcome()
        );

        assertNull(decision.nextRunAt());
    }

    @Test
    void shouldStartFixedRateAtConfiguredFutureTime() {

        JobSchedule schedule =
                schedule(ScheduleType.FIXED_RATE);

        assertEquals(
                START,
                first(schedule, START.minusSeconds(120))
        );
    }

    @Test
    void shouldPreserveExactFixedRateBoundary() {

        JobSchedule schedule =
                schedule(ScheduleType.FIXED_RATE);

        Instant reference = START.plusSeconds(180);

        assertEquals(
                reference,
                first(schedule, reference)
        );
    }

    @Test
    void shouldAlignFixedRateAfterMissedIntervals() {

        JobSchedule schedule =
                schedule(ScheduleType.FIXED_RATE);

        assertEquals(
                START.plusSeconds(180),
                first(
                        schedule,
                        START.plusSeconds(125)
                )
        );

        assertEquals(
                START.plusSeconds(120),
                first(
                        schedule,
                        START.plusSeconds(60)
                                .plusNanos(1)
                )
        );
    }

    @Test
    void shouldCalculateFixedRateFromScheduledOccurrence() {

        JobSchedule schedule =
                schedule(ScheduleType.FIXED_RATE);

        Decision decision = afterDispatch(
                schedule,
                START.plusSeconds(120),
                3
        );

        assertEquals(
                Outcome.NEXT_RUN_AVAILABLE,
                decision.outcome()
        );

        assertEquals(
                START.plusSeconds(180),
                decision.nextRunAt()
        );
    }

    @Test
    void shouldStartFixedDelayAtFutureStartTime() {

        JobSchedule schedule =
                schedule(ScheduleType.FIXED_DELAY);

        assertEquals(
                START,
                first(schedule, START.minusSeconds(60))
        );
    }

    @Test
    void shouldStartUnstartedFixedDelayAtCurrentTime() {

        JobSchedule schedule =
                schedule(ScheduleType.FIXED_DELAY);

        Instant reference =
                START.plusSeconds(125);

        assertEquals(
                reference,
                first(schedule, reference)
        );
    }

    @Test
    void shouldWaitForFixedDelayExecutionCompletion() {

        JobSchedule schedule =
                schedule(ScheduleType.FIXED_DELAY);

        Decision decision = afterDispatch(
                schedule,
                START,
                1
        );

        assertEquals(
                Outcome.AWAITING_COMPLETION,
                decision.outcome()
        );

        assertNull(decision.nextRunAt());
    }

    @Test
    void shouldCalculateFixedDelayFromCompletionTime() {

        JobSchedule schedule =
                schedule(ScheduleType.FIXED_DELAY);

        Instant completedAt =
                START.plusSeconds(45);

        Decision decision = afterCompletion(
                schedule,
                START,
                completedAt,
                1
        );

        assertEquals(
                Outcome.NEXT_RUN_AVAILABLE,
                decision.outcome()
        );

        assertEquals(
                START.plusSeconds(105),
                decision.nextRunAt()
        );
    }

    @Test
    void shouldPreserveSubsecondCompletionPrecision() {

        JobSchedule schedule =
                schedule(ScheduleType.FIXED_DELAY);

        Instant completedAt = START
                .plusSeconds(15)
                .plusNanos(250000000);

        Decision decision = afterCompletion(
                schedule,
                START,
                completedAt,
                1
        );

        assertEquals(
                completedAt.plusSeconds(60),
                decision.nextRunAt()
        );
    }

    @Test
    void shouldExhaustRecurringScheduleAtMaximumRuns() {

        for (ScheduleType type : new ScheduleType[]{
                ScheduleType.FIXED_RATE,
                ScheduleType.FIXED_DELAY
        }) {

            JobSchedule schedule = schedule(type);

            schedule.setMaxRuns(3L);

            Decision decision = afterDispatch(
                    schedule,
                    START.plusSeconds(120),
                    3
            );

            assertEquals(
                    Outcome.EXHAUSTED,
                    decision.outcome()
            );

            assertNull(decision.nextRunAt());
        }
    }

    @Test
    void shouldRejectInitialOccurrenceWhenRunLimitReached() {

        JobSchedule schedule =
                schedule(ScheduleType.FIXED_RATE);

        schedule.setMaxRuns(3L);
        schedule.setTotalRuns(3);

        assertNull(first(schedule, START));
    }

    @Test
    void shouldAllowOccurrenceExactlyAtEndTime() {

        JobSchedule schedule =
                schedule(ScheduleType.FIXED_RATE);

        schedule.setEndAt(
                START.plusSeconds(60)
        );

        Decision decision = afterDispatch(
                schedule,
                START,
                1
        );

        assertEquals(
                Outcome.NEXT_RUN_AVAILABLE,
                decision.outcome()
        );

        assertEquals(
                schedule.getEndAt(),
                decision.nextRunAt()
        );
    }

    @Test
    void shouldExhaustFixedRateWhenNextRunExceedsEndTime() {

        JobSchedule schedule =
                schedule(ScheduleType.FIXED_RATE);

        schedule.setEndAt(
                START.plusSeconds(30)
        );

        Decision decision = afterDispatch(
                schedule,
                START,
                1
        );

        assertEquals(
                Outcome.EXHAUSTED,
                decision.outcome()
        );

        assertNull(decision.nextRunAt());
    }

    @Test
    void shouldExhaustFixedDelayWhenNextRunExceedsEndTime() {

        JobSchedule schedule =
                schedule(ScheduleType.FIXED_DELAY);

        schedule.setEndAt(
                START.plusSeconds(90)
        );

        Decision decision = afterCompletion(
                schedule,
                START,
                START.plusSeconds(45),
                1
        );

        assertEquals(
                Outcome.EXHAUSTED,
                decision.outcome()
        );

        assertNull(decision.nextRunAt());
    }

    @Test
    void shouldRejectUnsupportedCalculationModes() {

        JobSchedule cron =
                schedule(ScheduleType.CRON);

        assertThrows(
                IllegalArgumentException.class,
                () -> first(cron, START)
        );

        assertThrows(
                IllegalArgumentException.class,
                () -> afterDispatch(cron, START, 1)
        );

        JobSchedule fixedRate =
                schedule(ScheduleType.FIXED_RATE);

        assertThrows(
                IllegalArgumentException.class,
                () -> afterCompletion(
                        fixedRate,
                        START,
                        START.plusSeconds(30),
                        1
                )
        );
    }

    @Test
    void shouldRejectInvalidOccurrenceArguments() {

        JobSchedule schedule =
                schedule(ScheduleType.FIXED_DELAY);

        assertThrows(
                IllegalArgumentException.class,
                () -> afterDispatch(
                        schedule,
                        START,
                        0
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

        assertThrows(
                IllegalArgumentException.class,
                () -> afterCompletion(
                        schedule,
                        START,
                        START.minusSeconds(1),
                        1
                )
        );
    }

    @Test
    void shouldNotMutateScheduleDuringCalculation() {

        JobSchedule schedule =
                schedule(ScheduleType.FIXED_RATE);

        schedule.setNextRunAt(START);

        Decision decision = afterDispatch(
                schedule,
                START,
                1
        );

        assertEquals(
                START.plusSeconds(60),
                decision.nextRunAt()
        );

        assertEquals(
                START,
                schedule.getNextRunAt()
        );

        assertEquals(
                0L,
                schedule.getTotalRuns()
        );

        assertEquals(
                ScheduleStatus.ACTIVE,
                schedule.getStatus()
        );

        assertNull(schedule.getLastRunAt());
    }

    @Test
    void shouldRespectMaximumSupportedDate() {

        JobSchedule schedule =
                schedule(ScheduleType.FIXED_RATE);

        Instant lastSupported =
                Instant.parse("9999-12-31T23:59:59Z");

        schedule.setStartAt(lastSupported);

        Decision decision = afterDispatch(
                schedule,
                lastSupported,
                1
        );

        assertEquals(
                Outcome.EXHAUSTED,
                decision.outcome()
        );

        assertNull(decision.nextRunAt());

        assertNull(
                first(
                        schedule,
                        lastSupported.plusSeconds(1)
                )
        );
    }
}
