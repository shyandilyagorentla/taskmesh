package com.taskmesh.backend.schedule;

import com.taskmesh.backend.entity.JobSchedule;
import com.taskmesh.common.domain.ScheduleType;

import java.time.Instant;

public final class ScheduleFirstOccurrence {

    private ScheduleFirstOccurrence() {
    }

    public static Instant calculate(
            JobSchedule schedule,
            Instant now
    ) {

        if (schedule.getScheduleType()
                == ScheduleType.CRON) {

            return CronScheduleCalculator.first(
                    schedule,
                    now
            );
        }

        return IntervalScheduleCalculator.first(
                schedule,
                now
        );
    }
}
