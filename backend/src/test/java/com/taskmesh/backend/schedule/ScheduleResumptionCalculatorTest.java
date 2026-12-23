package com.taskmesh.backend.schedule;

import com.taskmesh.backend.entity.JobSchedule;
import com.taskmesh.common.domain.ScheduleStatus;
import com.taskmesh.common.domain.ScheduleType;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Instant;

import static com.taskmesh.backend.schedule.IntervalScheduleCalculator.*;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class ScheduleResumptionCalculatorTest {

    private static final Instant START =
            Instant.parse("2030-01-01T10:00:00Z");

    private FixedDelayHistory history;

    private ScheduleResumptionCalculator calculator;

    @BeforeEach
    void setup() {

        history = mock(FixedDelayHistory.class);

        calculator = new ScheduleResumptionCalculator(history);
    }

    private JobSchedule schedule(ScheduleType type) {

        JobSchedule schedule = new JobSchedule();

        schedule.setJobId(1L);
        schedule.setScheduleType(type);
        schedule.setStatus(ScheduleStatus.PAUSED);
        schedule.setTimezone("UTC");
        schedule.setStartAt(START);
        schedule.setTotalRuns(1);
        schedule.setLastRunAt(START);

        switch (type) {

            case ONE_TIME -> schedule.setMaxRuns(1L);

            case FIXED_RATE, FIXED_DELAY ->
                    schedule.setIntervalSeconds(60L);

            case CRON ->
                    schedule.setCronExpression("0 * * * * *");
        }

        return schedule;
    }

    @Test
    void shouldResumeFixedRateOnOriginalCadence() {

        JobSchedule schedule = schedule(ScheduleType.FIXED_RATE);

        Decision result = calculator.calculate(
                schedule,
                START.plusSeconds(125)
        );

        assertEquals(
                Outcome.NEXT_RUN_AVAILABLE,
                result.outcome()
        );

        assertEquals(
                START.plusSeconds(180),
                result.nextRunAt()
        );
    }

    @Test
    void shouldPreventRepeatingLastGeneratedOccurrence() {

        JobSchedule schedule = schedule(ScheduleType.FIXED_RATE);

        Decision result = calculator.calculate(
                schedule,
                START
        );

        assertEquals(
                START.plusSeconds(60),
                result.nextRunAt()
        );
    }

    @Test
    void shouldResumeCronAfterPausedPeriod() {

        JobSchedule schedule = schedule(ScheduleType.CRON);

        Decision result = calculator.calculate(
                schedule,
                START.plusSeconds(185)
        );

        assertEquals(
                START.plusSeconds(240),
                result.nextRunAt()
        );
    }

    @Test
    void shouldResumeFixedDelayInWaitingState() {

        JobSchedule schedule = schedule(ScheduleType.FIXED_DELAY);

        when(history.resolve(schedule))
                .thenReturn(new Decision(
                        Outcome.AWAITING_COMPLETION,
                        null
                ));

        Decision result = calculator.calculate(
                schedule,
                START.plusSeconds(10)
        );

        assertEquals(
                Outcome.AWAITING_COMPLETION,
                result.outcome()
        );

        assertNull(result.nextRunAt());
    }

    @Test
    void shouldPreserveRemainingFixedDelay() {

        JobSchedule schedule = schedule(ScheduleType.FIXED_DELAY);

        when(history.resolve(schedule))
                .thenReturn(new Decision(
                        Outcome.NEXT_RUN_AVAILABLE,
                        START.plusSeconds(100)
                ));

        Decision result = calculator.calculate(
                schedule,
                START.plusSeconds(75)
        );

        assertEquals(
                START.plusSeconds(100),
                result.nextRunAt()
        );
    }

    @Test
    void shouldBecomeImmediatelyEligibleAfterDelayElapsed() {

        JobSchedule schedule = schedule(ScheduleType.FIXED_DELAY);

        when(history.resolve(schedule))
                .thenReturn(new Decision(
                        Outcome.NEXT_RUN_AVAILABLE,
                        START.plusSeconds(100)
                ));

        Instant now = START.plusSeconds(150);

        Decision result = calculator.calculate(
                schedule,
                now
        );

        assertEquals(now, result.nextRunAt());
    }

    @Test
    void shouldRejectResumptionAfterRunLimit() {

        for (ScheduleType type : ScheduleType.values()) {

            JobSchedule schedule = schedule(type);

            schedule.setMaxRuns(1L);

            Decision result = calculator.calculate(
                    schedule,
                    START.plusSeconds(60)
            );

            assertEquals(
                    Outcome.EXHAUSTED,
                    result.outcome()
            );

            assertNull(result.nextRunAt());
        }

        verifyNoInteractions(history);
    }

    @Test
    void shouldRejectResumptionAfterScheduleEndTime() {

        JobSchedule schedule = schedule(ScheduleType.FIXED_DELAY);

        schedule.setEndAt(START.plusSeconds(90));

        Decision result = calculator.calculate(
                schedule,
                START.plusSeconds(120)
        );

        assertEquals(
                Outcome.EXHAUSTED,
                result.outcome()
        );

        assertNull(result.nextRunAt());

        verifyNoInteractions(history);
    }
}
