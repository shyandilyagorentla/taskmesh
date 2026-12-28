package com.taskmesh.backend.integration;

import com.taskmesh.backend.entity.*;
import com.taskmesh.backend.repository.*;
import com.taskmesh.backend.schedule.*;
import com.taskmesh.common.domain.*;

import org.junit.jupiter.api.AfterEach;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.data.domain.PageRequest;

import java.time.Instant;

import static org.junit.jupiter.api.Assertions.*;

abstract class SchedulerRegressionSupport
        extends JobRegressionSupport {

    protected static final Instant START =
            Instant.parse("2030-01-01T10:00:00Z");

    @Autowired
    protected JobScheduleRepository scheduleRepository;

    @Autowired
    protected JobExecutionRepository executionRepository;

    @Autowired
    protected ScheduledExecutionGenerator generator;

    @Autowired
    protected FixedDelayCompletionService completionService;

    @Autowired
    protected FixedDelayPollingService completionPolling;

    @Autowired
    protected DueSchedulePollingService duePolling;

    protected JobSchedule createSchedule(
            Job job,
            ScheduleType type
    ) {

        JobSchedule schedule = new JobSchedule();

        schedule.setJobId(job.getId());
        schedule.setScheduleType(type);
        schedule.setStatus(ScheduleStatus.ACTIVE);
        schedule.setTimezone("UTC");
        schedule.setStartAt(START);
        schedule.setNextRunAt(START);
        schedule.setTotalRuns(0);

        if (type == ScheduleType.ONE_TIME) {
            schedule.setMaxRuns(1L);
        } else {
            schedule.setIntervalSeconds(60L);
        }

        return scheduleRepository.saveAndFlush(schedule);
    }

    protected JobSchedule reloadSchedule(Long scheduleId) {

        return scheduleRepository.findById(scheduleId)
                .orElseThrow();
    }

    protected ScheduledExecutionGenerator.Result generate(
            JobSchedule schedule
    ) {

        return generator.generate(
                schedule.getJobId(),
                schedule.getId(),
                START
        );
    }

    protected void finishExecution(
            JobSchedule schedule,
            Instant completedAt
    ) {

        JobExecution execution = executionRepository
                .findByScheduleIdAndScheduledAt(
                        schedule.getId(),
                        START
                )
                .orElseThrow();

        execution.transitionTo(ExecutionStatus.CANCELLED);
        execution.setCompletedAt(completedAt);

        executionRepository.saveAndFlush(execution);
    }

    @Override
    @AfterEach
    void cleanupRegression() {

        if (actor == null) {
            return;
        }

        assertEquals(
                "taskmesh_test",
                jdbcTemplate.queryForObject(
                        "SELECT current_database()",
                        String.class
                )
        );

        jdbcTemplate.update(
                """
                DELETE FROM audit_logs
                WHERE resource_type = 'EXECUTION'
                  AND resource_id IN (
                      SELECT e.execution_id::text
                      FROM job_executions e
                      JOIN jobs j ON j.id = e.job_id
                      WHERE j.created_by = ?
                  )
                """,
                actor.getId()
        );

        jdbcTemplate.update(
                """
                DELETE FROM audit_logs
                WHERE resource_type = 'SCHEDULE'
                  AND resource_id IN (
                      SELECT s.id::text
                      FROM job_schedules s
                      JOIN jobs j ON j.id = s.job_id
                      WHERE j.created_by = ?
                  )
                """,
                actor.getId()
        );

        jdbcTemplate.update(
                """
                DELETE FROM outbox_events
                WHERE aggregate_type = 'EXECUTION'
                  AND aggregate_id IN (
                      SELECT e.execution_id::text
                      FROM job_executions e
                      JOIN jobs j ON j.id = e.job_id
                      WHERE j.created_by = ?
                  )
                """,
                actor.getId()
        );

        jdbcTemplate.update(
                """
                DELETE FROM outbox_events
                WHERE aggregate_type = 'SCHEDULE'
                  AND aggregate_id IN (
                      SELECT s.id::text
                      FROM job_schedules s
                      JOIN jobs j ON j.id = s.job_id
                      WHERE j.created_by = ?
                  )
                """,
                actor.getId()
        );

        jdbcTemplate.update(
                """
                DELETE FROM execution_logs
                WHERE execution_id IN (
                    SELECT e.id
                    FROM job_executions e
                    JOIN jobs j ON j.id = e.job_id
                    WHERE j.created_by = ?
                )
                """,
                actor.getId()
        );

        jdbcTemplate.update(
                """
                DELETE FROM job_executions
                WHERE job_id IN (
                    SELECT id FROM jobs WHERE created_by = ?
                )
                """,
                actor.getId()
        );

        jdbcTemplate.update(
                """
                DELETE FROM job_schedules
                WHERE job_id IN (
                    SELECT id FROM jobs WHERE created_by = ?
                )
                """,
                actor.getId()
        );

        super.cleanupRegression();
    }
}
