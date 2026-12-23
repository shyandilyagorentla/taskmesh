package com.taskmesh.backend.schedule;

import com.taskmesh.backend.entity.JobExecution;
import com.taskmesh.backend.entity.JobSchedule;

import com.taskmesh.backend.repository.JobExecutionRepository;

import com.taskmesh.common.domain.ExecutionStatus;
import com.taskmesh.common.domain.ScheduleType;

import org.springframework.stereotype.Component;

import java.util.Set;

import static com.taskmesh.backend.schedule.IntervalScheduleCalculator.*;

@Component
public class FixedDelayHistory {

    private static final Set<ExecutionStatus> TERMINAL_STATUSES =
            Set.of(
                    ExecutionStatus.SUCCEEDED,
                    ExecutionStatus.CANCELLED,
                    ExecutionStatus.DEAD_LETTER
            );

    private final JobExecutionRepository executionRepository;

    public FixedDelayHistory(
            JobExecutionRepository executionRepository
    ) {
        this.executionRepository = executionRepository;
    }

    public Decision resolve(JobSchedule schedule) {

        if (schedule.getScheduleType() != ScheduleType.FIXED_DELAY
                || schedule.getTotalRuns() < 1
                || schedule.getLastRunAt() == null) {

            throw new IllegalArgumentException(
                    "Fixed-delay execution history is required"
            );
        }

        JobExecution execution = executionRepository
                .findByScheduleIdAndScheduledAt(
                        schedule.getId(),
                        schedule.getLastRunAt()
                )
                .orElseThrow(() -> new IllegalStateException(
                        "Missing execution for fixed-delay schedule"
                ));

        if (!TERMINAL_STATUSES.contains(execution.getStatus())) {

            return new Decision(
                    Outcome.AWAITING_COMPLETION,
                    null
            );
        }

        if (execution.getCompletedAt() == null) {

            throw new IllegalStateException(
                    "Terminal execution is missing completion time"
            );
        }

        return IntervalScheduleCalculator.afterCompletion(
                schedule,
                execution.getScheduledAt(),
                execution.getCompletedAt(),
                schedule.getTotalRuns()
        );
    }
}
