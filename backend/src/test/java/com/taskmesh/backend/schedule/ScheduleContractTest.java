package com.taskmesh.backend.schedule;

import com.taskmesh.common.domain.ScheduleType;

import jakarta.validation.Validation;
import jakarta.validation.Validator;
import jakarta.validation.ValidatorFactory;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.time.Instant;
import java.util.Set;
import java.util.stream.Collectors;

import static com.taskmesh.backend.schedule.ScheduleDtos.*;
import static org.junit.jupiter.api.Assertions.*;

class ScheduleContractTest {

    private static ValidatorFactory factory;

    private static Validator validator;

    private static final Instant START =
            Instant.parse("2030-01-01T10:00:00Z");

    private static final Instant END =
            START.plusSeconds(86400);

    @BeforeAll
    static void setup() {

        factory = Validation.buildDefaultValidatorFactory();

        validator = factory.getValidator();
    }

    @AfterAll
    static void cleanup() {

        factory.close();
    }

    private ScheduleConfigRequest config(
            ScheduleType type,
            String cron,
            Long interval,
            String timezone,
            Instant start,
            Instant end,
            Long maxRuns
    ) {

        return new ScheduleConfigRequest(
                type,
                cron,
                interval,
                timezone,
                start,
                end,
                maxRuns
        );
    }

    private ScheduleConfigRequest valid(
            ScheduleType type
    ) {

        return switch (type) {

            case ONE_TIME -> config(
                    type, null, null,
                    "UTC", START, END, 1L
            );

            case FIXED_RATE, FIXED_DELAY -> config(
                    type, null, 60L,
                    "UTC", START, END, 10L
            );

            case CRON -> config(
                    type, "0 0 9 * * MON-FRI", null,
                    "Europe/Stockholm", START, END, null
            );
        };
    }

    private Set<String> invalidFields(
            Object request
    ) {

        return validator.validate(request)
                .stream()
                .map(violation ->
                        violation.getPropertyPath().toString()
                )
                .collect(Collectors.toSet());
    }

    @ParameterizedTest
    @EnumSource(ScheduleType.class)
    void shouldAcceptAllSupportedScheduleModes(
            ScheduleType type
    ) {

        assertTrue(
                invalidFields(valid(type)).isEmpty()
        );
    }

    @Test
    void shouldRequireEssentialFields() {

        var request = config(
                null, null, null,
                null, null, null, null
        );

        Set<String> errors = invalidFields(request);

        assertTrue(errors.contains("scheduleType"));
        assertTrue(errors.contains("timezone"));
        assertTrue(errors.contains("startAt"));
    }

    @Test
    void shouldRequireExactlyOneRunForOneTimeSchedule() {

        for (Long maxRuns : new Long[]{
                null, 0L, 2L, 10L
        }) {

            var request = config(
                    ScheduleType.ONE_TIME,
                    null, null,
                    "UTC", START, END, maxRuns
            );

            assertTrue(
                    invalidFields(request)
                            .contains("modeConfigurationValid")
            );
        }
    }

    @Test
    void shouldRejectRecurringFieldsForOneTimeSchedule() {

        var interval = config(
                ScheduleType.ONE_TIME,
                null, 60L,
                "UTC", START, END, 1L
        );

        var cron = config(
                ScheduleType.ONE_TIME,
                "0 0 9 * * *", null,
                "UTC", START, END, 1L
        );

        assertFalse(invalidFields(interval).isEmpty());
        assertFalse(invalidFields(cron).isEmpty());
    }

    @Test
    void shouldRequireIntervalForFixedSchedulingModes() {

        for (ScheduleType type : new ScheduleType[]{
                ScheduleType.FIXED_RATE,
                ScheduleType.FIXED_DELAY
        }) {

            var missing = config(
                    type, null, null,
                    "UTC", START, END, null
            );

            var conflicting = config(
                    type, "0 0 9 * * *", 60L,
                    "UTC", START, END, null
            );

            assertFalse(invalidFields(missing).isEmpty());
            assertFalse(invalidFields(conflicting).isEmpty());
        }
    }

    @Test
    void shouldValidateIntervalBoundaries() {

        for (long interval : new long[]{
                -1, 0, 31536001
        }) {

            var request = config(
                    ScheduleType.FIXED_RATE,
                    null, interval,
                    "UTC", START, END, null
            );

            assertTrue(
                    invalidFields(request)
                            .contains("intervalSeconds")
            );
        }

        for (long interval : new long[]{
                1, 31536000
        }) {

            var request = config(
                    ScheduleType.FIXED_RATE,
                    null, interval,
                    "UTC", START, END, null
            );

            assertTrue(invalidFields(request).isEmpty());
        }
    }

    @Test
    void shouldRejectInvalidCronConfiguration() {

        for (String expression : new String[]{
                null,
                "",
                "invalid-cron",
                "0 99 9 * * *",
                "0 9 * * *"
        }) {

            var request = config(
                    ScheduleType.CRON,
                    expression, null,
                    "UTC", START, END, null
            );

            assertTrue(
                    invalidFields(request)
                            .contains("modeConfigurationValid")
            );
        }

        var conflicting = config(
                ScheduleType.CRON,
                "0 0 9 * * *", 60L,
                "UTC", START, END, null
        );

        assertFalse(invalidFields(conflicting).isEmpty());
    }

    @Test
    void shouldValidateTimezoneIdentifiers() {

        for (String timezone : new String[]{
                "UTC",
                "Asia/Kolkata",
                "Europe/Stockholm",
                "America/New_York"
        }) {

            var request = config(
                    ScheduleType.CRON,
                    "0 0 9 * * *", null,
                    timezone, START, END, null
            );

            assertTrue(invalidFields(request).isEmpty());
        }

        var invalid = config(
                ScheduleType.FIXED_RATE,
                null, 60L,
                "Invalid/Timezone", START, END, null
        );

        assertTrue(
                invalidFields(invalid)
                        .contains("timezoneValid")
        );
    }

    @Test
    void shouldRejectInvalidTimeRange() {

        for (Instant end : new Instant[]{
                START,
                START.minusSeconds(1)
        }) {

            var request = config(
                    ScheduleType.FIXED_DELAY,
                    null, 60L,
                    "UTC", START, end, null
            );

            assertTrue(
                    invalidFields(request)
                            .contains("timeRangeValid")
            );
        }

        var unlimited = config(
                ScheduleType.FIXED_DELAY,
                null, 60L,
                "UTC", START, null, null
        );

        assertTrue(invalidFields(unlimited).isEmpty());
    }

    @Test
    void shouldRequirePositiveMaximumRunsWhenProvided() {

        for (long maxRuns : new long[]{-1, 0}) {

            var request = config(
                    ScheduleType.FIXED_RATE,
                    null, 60L,
                    "UTC", START, END, maxRuns
            );

            assertTrue(
                    invalidFields(request)
                            .contains("maxRuns")
            );
        }

        var unlimited = config(
                ScheduleType.FIXED_RATE,
                null, 60L,
                "UTC", START, END, null
        );

        assertTrue(invalidFields(unlimited).isEmpty());
    }

    @Test
    void shouldValidateUpdateAndLifecycleRequests() {

        var configuration = valid(
                ScheduleType.FIXED_RATE
        );

        assertTrue(
                invalidFields(
                        new UpdateScheduleRequest(
                                configuration, -1L
                        )
                ).contains("expectedVersion")
        );

        assertTrue(
                invalidFields(
                        new UpdateScheduleRequest(
                                null, 0L
                        )
                ).contains("configuration")
        );

        var invalidConfiguration = config(
                ScheduleType.CRON,
                "invalid", null,
                "UTC", START, END, null
        );

        assertTrue(
                invalidFields(
                        new UpdateScheduleRequest(
                                invalidConfiguration, 0L
                        )
                ).contains(
                        "configuration.modeConfigurationValid"
                )
        );

        assertFalse(
                invalidFields(
                        new ScheduleLifecycleRequest(null)
                ).isEmpty()
        );

        assertFalse(
                invalidFields(
                        new ScheduleLifecycleRequest(-1L)
                ).isEmpty()
        );

        assertTrue(
                invalidFields(
                        new UpdateScheduleRequest(
                                configuration, 0L
                        )
                ).isEmpty()
        );

        assertTrue(
                invalidFields(
                        new ScheduleLifecycleRequest(0L)
                ).isEmpty()
        );
    }
}
