package com.taskmesh.backend.schedule;

import com.taskmesh.common.domain.ScheduleType;
import com.taskmesh.common.domain.ScheduleStatus;

import jakarta.validation.Valid;
import jakarta.validation.constraints.*;

import org.springframework.scheduling.support.CronExpression;

import java.time.Instant;
import java.time.ZoneId;
import java.time.DateTimeException;
import java.util.List;

public final class ScheduleDtos {

    private ScheduleDtos() {
    }

    public record ScheduleConfigRequest(

            @NotNull
            ScheduleType scheduleType,

            @Size(max = 120)
            String cronExpression,

            @Positive
            @Max(31536000)
            Long intervalSeconds,

            @NotBlank
            @Size(max = 100)
            String timezone,

            @NotNull
            Instant startAt,

            Instant endAt,

            @Positive
            Long maxRuns

    ) {

        @AssertTrue(
                message = "Invalid configuration for scheduling mode"
        )
        public boolean isModeConfigurationValid() {

            if (scheduleType == null) {
                return true;
            }

            return switch (scheduleType) {

                case ONE_TIME ->
                        cronExpression == null
                        && intervalSeconds == null
                        && Long.valueOf(1L).equals(maxRuns);

                case FIXED_RATE, FIXED_DELAY ->
                        cronExpression == null
                        && intervalSeconds != null;

                case CRON ->
                        intervalSeconds == null
                        && cronExpression != null
                        && CronExpression.isValidExpression(
                                cronExpression
                        );
            };
        }

        @AssertTrue(
                message = "Timezone must be a valid zone identifier"
        )
        public boolean isTimezoneValid() {

            if (timezone == null || timezone.isBlank()) {
                return true;
            }

            try {

                ZoneId.of(timezone);

                return true;

            } catch (DateTimeException exception) {

                return false;
            }
        }

        @AssertTrue(
                message = "End time must be later than start time"
        )
        public boolean isTimeRangeValid() {

            return startAt == null
                    || endAt == null
                    || endAt.isAfter(startAt);
        }
    }

    public record UpdateScheduleRequest(

            @NotNull
            @Valid
            ScheduleConfigRequest configuration,

            @NotNull
            @PositiveOrZero
            Long expectedVersion

    ) {
    }

    public record ScheduleLifecycleRequest(

            @NotNull
            @PositiveOrZero
            Long expectedVersion

    ) {
    }

    public record ScheduleResponse(
            Long id,
            Long jobId,
            ScheduleType scheduleType,
            ScheduleStatus status,
            String cronExpression,
            Long intervalSeconds,
            String timezone,
            Instant startAt,
            Instant endAt,
            Instant nextRunAt,
            Instant lastRunAt,
            long totalRuns,
            Long maxRuns,
            Instant createdAt,
            Instant updatedAt,
            Long version
    ) {
    }

    public record SchedulePageResponse(
            List<ScheduleResponse> content,
            int page,
            int size,
            long totalElements,
            int totalPages,
            boolean first,
            boolean last
    ) {
    }
}
