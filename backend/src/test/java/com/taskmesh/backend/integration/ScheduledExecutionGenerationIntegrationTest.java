package com.taskmesh.backend.integration;

import com.taskmesh.backend.entity.*;
import com.taskmesh.backend.repository.*;

import com.taskmesh.backend.schedule.DueSchedulePollingService;
import com.taskmesh.backend.schedule.ScheduledExecutionGenerator;

import com.taskmesh.common.domain.*;

import jakarta.persistence.EntityManager;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.data.domain.PageRequest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

@SpringBootTest
@ActiveProfiles("test")
@Transactional
class ScheduledExecutionGenerationIntegrationTest {

    private static final Instant START =
            Instant.parse("2030-01-01T10:00:00Z");

    @Autowired
    private AppUserRepository userRepository;

    @Autowired
    private JobRepository jobRepository;

    @Autowired
    private JobScheduleRepository scheduleRepository;

    @Autowired
    private JobExecutionRepository executionRepository;

    @Autowired
    private DueSchedulePollingService pollingService;

    @Autowired
    private ScheduledExecutionGenerator generator;

    @Autowired
    private JdbcTemplate jdbcTemplate;

    @Autowired
    private EntityManager entityManager;

    @Autowired
    private com.taskmesh.backend.schedule.FixedDelayCompletionService
            completionService;

    private AppUser owner;

    @BeforeEach
    void setup() {

        assertEquals(
                "taskmesh_test",
                jdbcTemplate.queryForObject(
                        "SELECT current_database()",
                        String.class
                )
        );

        AppUser user = new AppUser();

        user.setEmail(UUID.randomUUID() + "@taskmesh.test");
        user.setFullName("Scheduler Integration Test");
        user.setPasswordHash("test-only-password-hash");
        user.setRole(UserRole.OPERATOR);
        user.setEnabled(true);

        owner = userRepository.saveAndFlush(user);
    }

    private Job job(JobStatus status) {

        Job job = new Job();

        job.setCreatedBy(owner.getId());
        job.setName("Scheduled Test Job");
        job.setJobType(JobType.SIMULATION);
        job.setStatus(status);
        job.setPriority(JobPriority.HIGH);
        job.setPayload(Map.of("durationMs", 500));
        job.setTimeoutSeconds(120);
        job.setMaxRetries(2);
        job.setRetryDelaySeconds(15);

        return jobRepository.saveAndFlush(job);
    }

    private JobSchedule schedule(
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

        switch (type) {

            case ONE_TIME ->
                    schedule.setMaxRuns(1L);

            case FIXED_RATE, FIXED_DELAY ->
                    schedule.setIntervalSeconds(60L);

            case CRON ->
                    schedule.setCronExpression(
                            "0 * * * * *"
                    );
        }

        return scheduleRepository.saveAndFlush(schedule);
    }

    private JobSchedule schedule(ScheduleType type) {

        return schedule(job(JobStatus.ACTIVE), type);
    }

    private JobExecution execution(JobSchedule schedule) {

        return executionRepository.findByScheduleId(
                schedule.getId(),
                PageRequest.of(0, 10)
        ).getContent().getFirst();
    }

    private JobSchedule reload(JobSchedule schedule) {

        entityManager.flush();
        entityManager.clear();

        return scheduleRepository
                .findById(schedule.getId())
                .orElseThrow();
    }

    private DueSchedulePollingService.PollResult poll(
            Instant time
    ) {

        var result = pollingService.poll(time, 50);

        assertEquals(0, result.failed());

        return result;
    }

    @Test
    void shouldGenerateOneTimeExecutionAndCompleteSchedule() {

        JobSchedule schedule =
                schedule(ScheduleType.ONE_TIME);

        var result = poll(START);

        assertEquals(1, result.created());

        JobSchedule persisted = reload(schedule);

        assertEquals(
                ScheduleStatus.COMPLETED,
                persisted.getStatus()
        );

        assertEquals(1L, persisted.getTotalRuns());
        assertEquals(START, persisted.getLastRunAt());
        assertNull(persisted.getNextRunAt());

        JobExecution execution = execution(persisted);

        assertEquals(
                ExecutionStatus.SCHEDULED,
                execution.getStatus()
        );

        assertEquals(
                TriggerType.SCHEDULED,
                execution.getTriggerType()
        );

        assertEquals(START, execution.getScheduledAt());
        assertEquals(START, execution.getAvailableAt());
        assertEquals(0, execution.getAttemptCount());
    }

    @Test
    void shouldAdvanceFixedRateSchedule() {

        JobSchedule schedule =
                schedule(ScheduleType.FIXED_RATE);

        assertEquals(1, poll(START).created());

        JobSchedule persisted = reload(schedule);

        assertEquals(
                START.plusSeconds(60),
                persisted.getNextRunAt()
        );

        assertEquals(1L, persisted.getTotalRuns());

        assertEquals(
                ScheduleStatus.ACTIVE,
                persisted.getStatus()
        );
    }

    @Test
    void shouldCoalesceMissedFixedRateOccurrences() {

        JobSchedule schedule =
                schedule(ScheduleType.FIXED_RATE);

        Instant now = START.plusSeconds(270);

        assertEquals(1, poll(now).created());

        JobSchedule persisted = reload(schedule);

        assertEquals(
                START.plusSeconds(300),
                persisted.getNextRunAt()
        );

        assertEquals(1L, persisted.getTotalRuns());

        JobExecution execution = execution(persisted);

        assertEquals(START, execution.getScheduledAt());
        assertEquals(now, execution.getAvailableAt());

        assertEquals(0, poll(now).created());
    }

    @Test
    void shouldCoalesceMissedCronOccurrences() {

        JobSchedule schedule =
                schedule(ScheduleType.CRON);

        Instant now = START.plusSeconds(185);

        assertEquals(1, poll(now).created());

        JobSchedule persisted = reload(schedule);

        assertEquals(
                START.plusSeconds(240),
                persisted.getNextRunAt()
        );

        assertEquals(1L, persisted.getTotalRuns());
    }

    @Test
    void shouldWaitForFixedDelayCompletion() {

        JobSchedule schedule =
                schedule(ScheduleType.FIXED_DELAY);

        assertEquals(1, poll(START).created());

        JobSchedule persisted = reload(schedule);

        assertEquals(
                ScheduleStatus.ACTIVE,
                persisted.getStatus()
        );

        assertNull(persisted.getNextRunAt());
        assertEquals(1L, persisted.getTotalRuns());

        assertEquals(
                0,
                poll(START.plusSeconds(3600)).created()
        );
    }

    @Test
    void shouldCompleteScheduleAtMaximumRuns() {

        JobSchedule schedule =
                schedule(ScheduleType.FIXED_RATE);

        schedule.setMaxRuns(2L);

        scheduleRepository.saveAndFlush(schedule);

        assertEquals(1, poll(START).created());

        assertEquals(
                1,
                poll(START.plusSeconds(60)).created()
        );

        JobSchedule persisted = reload(schedule);

        assertEquals(2L, persisted.getTotalRuns());

        assertEquals(
                ScheduleStatus.COMPLETED,
                persisted.getStatus()
        );

        assertNull(persisted.getNextRunAt());

        assertEquals(
                0,
                poll(START.plusSeconds(120)).created()
        );
    }

    @Test
    void shouldRespectInclusiveScheduleEndTime() {

        JobSchedule schedule =
                schedule(ScheduleType.FIXED_RATE);

        schedule.setEndAt(START.plusSeconds(60));

        scheduleRepository.saveAndFlush(schedule);

        assertEquals(1, poll(START).created());

        assertEquals(
                1,
                poll(START.plusSeconds(60)).created()
        );

        JobSchedule persisted = reload(schedule);

        assertEquals(2L, persisted.getTotalRuns());

        assertEquals(
                ScheduleStatus.COMPLETED,
                persisted.getStatus()
        );

        assertNull(persisted.getNextRunAt());
    }

    @Test
    void shouldIgnoreInactiveParentJobs() {

        for (JobStatus status : new JobStatus[]{
                JobStatus.DRAFT,
                JobStatus.PAUSED,
                JobStatus.ARCHIVED
        }) {

            schedule(
                    job(status),
                    ScheduleType.FIXED_RATE
            );
        }

        var result = poll(START);

        assertEquals(0, result.discovered());
        assertEquals(0, result.created());
        assertEquals(0L, executionRepository.count());
    }

    @Test
    void shouldIgnoreInactiveAndFutureSchedules() {

        Job job = job(JobStatus.ACTIVE);

        JobSchedule paused = schedule(
                job, ScheduleType.FIXED_RATE
        );

        paused.setStatus(ScheduleStatus.PAUSED);
        paused.setNextRunAt(null);

        scheduleRepository.saveAndFlush(paused);

        JobSchedule cancelled = schedule(
                job, ScheduleType.FIXED_RATE
        );

        cancelled.setStatus(ScheduleStatus.CANCELLED);
        cancelled.setNextRunAt(null);

        scheduleRepository.saveAndFlush(cancelled);

        JobSchedule future = schedule(
                job, ScheduleType.FIXED_RATE
        );

        future.setNextRunAt(START.plusSeconds(60));

        scheduleRepository.saveAndFlush(future);

        assertEquals(0, poll(START).discovered());
        assertEquals(0L, executionRepository.count());
    }

    @Test
    void shouldPreventRepeatedGenerationOfSameOccurrence() {

        JobSchedule schedule =
                schedule(ScheduleType.ONE_TIME);

        assertEquals(1, poll(START).created());
        assertEquals(0, poll(START).created());

        assertEquals(
                ScheduledExecutionGenerator.Result.SKIPPED,
                generator.generate(
                        schedule.getJobId(),
                        schedule.getId(),
                        START
                )
        );

        assertEquals(1L, executionRepository.count());
    }

    @Test
    void shouldDetectExistingExecutionForStaleScheduleCursor() {

        JobSchedule schedule =
                schedule(ScheduleType.FIXED_RATE);

        assertEquals(1, poll(START).created());

        // Simulate an inconsistent cursor pointing at an
        // already generated execution occurrence.
        schedule.setNextRunAt(START);

        scheduleRepository.saveAndFlush(schedule);

        var result = poll(START);

        assertEquals(0, result.created());
        assertEquals(1, result.duplicates());
        assertEquals(1L, executionRepository.count());
        assertEquals(1L, schedule.getTotalRuns());
    }

    @Test
    void shouldLimitPollingBatchSize() {

        Job job = job(JobStatus.ACTIVE);

        JobSchedule first =
                schedule(job, ScheduleType.ONE_TIME);

        JobSchedule second =
                schedule(job, ScheduleType.ONE_TIME);

        JobSchedule third =
                schedule(job, ScheduleType.ONE_TIME);

        var result = pollingService.poll(START, 2);

        assertEquals(2, result.discovered());
        assertEquals(2, result.created());
        assertEquals(0, result.failed());

        assertTrue(
                executionRepository
                        .existsByScheduleIdAndScheduledAt(
                                first.getId(), START
                        )
        );

        assertTrue(
                executionRepository
                        .existsByScheduleIdAndScheduledAt(
                                second.getId(), START
                        )
        );

        assertFalse(
                executionRepository
                        .existsByScheduleIdAndScheduledAt(
                                third.getId(), START
                        )
        );

        assertEquals(1, poll(START).created());
    }

    @Test
    void shouldCaptureJobConfigurationAndSystemAudit() {

        Job job = job(JobStatus.ACTIVE);

        JobSchedule schedule = schedule(
                job, ScheduleType.ONE_TIME
        );

        assertEquals(1, poll(START).created());

        entityManager.flush();
        entityManager.clear();

        JobExecution execution = execution(schedule);

        assertEquals(job.getId(), execution.getJobId());

        assertEquals(
                JobType.SIMULATION,
                execution.getJobType()
        );

        assertEquals(
                JobPriority.HIGH,
                execution.getPriority()
        );

        assertEquals(30, execution.getPriorityWeight());
        assertEquals(120, execution.getTimeoutSeconds());
        assertEquals(2, execution.getMaxRetries());
        assertEquals(15, execution.getRetryDelaySeconds());

        assertEquals(
                500,
                ((Number) execution.getPayload()
                        .get("durationMs")).intValue()
        );

        assertNull(execution.getTriggeredBy());

        Long count = jdbcTemplate.queryForObject(
                """
                SELECT COUNT(*)
                FROM audit_logs
                WHERE actor_type = 'SYSTEM'
                  AND actor_user_id IS NULL
                  AND action = 'EXECUTION_CREATED'
                  AND resource_type = 'EXECUTION'
                  AND resource_id = ?
                  AND outcome = 'SUCCESS'
                """,
                Long.class,
                execution.getExecutionId().toString()
        );

        assertEquals(1L, count);
    }

    @Test
    void shouldRejectInvalidPollingBatchSizes() {

        assertThrows(
                IllegalArgumentException.class,
                () -> pollingService.poll(START, 0)
        );

        assertThrows(
                IllegalArgumentException.class,
                () -> pollingService.poll(START, 101)
        );
    }

    private JobExecution finishExecution(
            JobSchedule schedule,
            ExecutionStatus terminalStatus,
            Instant completedAt
    ) {

        JobExecution execution = execution(schedule);

        if (terminalStatus == ExecutionStatus.CANCELLED) {

            execution.transitionTo(ExecutionStatus.CANCELLED);

        } else {

            execution.transitionTo(ExecutionStatus.QUEUED);
            execution.setQueuedAt(execution.getAvailableAt());

            execution.transitionTo(ExecutionStatus.RUNNING);
            execution.setStartedAt(execution.getAvailableAt());

            if (terminalStatus == ExecutionStatus.SUCCEEDED) {

                execution.transitionTo(
                        ExecutionStatus.SUCCEEDED
                );

            } else {

                execution.transitionTo(ExecutionStatus.FAILED);
                execution.transitionTo(ExecutionStatus.DEAD_LETTER);
            }
        }

        execution.setCompletedAt(completedAt);

        return executionRepository.saveAndFlush(execution);
    }

    private com.taskmesh.backend.schedule.FixedDelayCompletionService.Result
    reconcile(JobSchedule schedule) {

        return completionService.reconcile(
                schedule.getJobId(),
                schedule.getId()
        );
    }

    @Test
    void shouldContinueFixedDelayAfterSuccessfulCompletion() {

        JobSchedule schedule = schedule(ScheduleType.FIXED_DELAY);

        assertEquals(1, poll(START).created());

        finishExecution(
                schedule,
                ExecutionStatus.SUCCEEDED,
                START.plusSeconds(45)
        );

        assertEquals(
                "NEXT_RUN_SCHEDULED",
                reconcile(schedule).name()
        );

        JobSchedule persisted = reload(schedule);

        assertEquals(
                START.plusSeconds(105),
                persisted.getNextRunAt()
        );

        assertEquals(1L, persisted.getTotalRuns());

        assertEquals(
                0,
                poll(START.plusSeconds(104)).created()
        );

        assertEquals(
                1,
                poll(START.plusSeconds(105)).created()
        );

        persisted = reload(persisted);

        assertEquals(2L, persisted.getTotalRuns());
        assertNull(persisted.getNextRunAt());
    }

    @Test
    void shouldContinueFixedDelayAfterCancellation() {

        JobSchedule schedule = schedule(ScheduleType.FIXED_DELAY);

        assertEquals(1, poll(START).created());

        finishExecution(
                schedule,
                ExecutionStatus.CANCELLED,
                START.plusSeconds(10)
        );

        assertEquals(
                "NEXT_RUN_SCHEDULED",
                reconcile(schedule).name()
        );

        assertEquals(
                START.plusSeconds(70),
                reload(schedule).getNextRunAt()
        );
    }

    @Test
    void shouldContinueFixedDelayAfterDeadLetter() {

        JobSchedule schedule = schedule(ScheduleType.FIXED_DELAY);

        assertEquals(1, poll(START).created());

        finishExecution(
                schedule,
                ExecutionStatus.DEAD_LETTER,
                START.plusSeconds(180)
        );

        assertEquals(
                "NEXT_RUN_SCHEDULED",
                reconcile(schedule).name()
        );

        assertEquals(
                START.plusSeconds(240),
                reload(schedule).getNextRunAt()
        );
    }

    @Test
    void shouldWaitWhileExecutionIsUnfinishedOrRetrying() {

        JobSchedule schedule = schedule(ScheduleType.FIXED_DELAY);

        assertEquals(1, poll(START).created());

        JobExecution execution = execution(schedule);

        assertEquals("WAITING", reconcile(schedule).name());

        execution.transitionTo(ExecutionStatus.QUEUED);
        executionRepository.saveAndFlush(execution);

        assertEquals("WAITING", reconcile(schedule).name());

        execution.transitionTo(ExecutionStatus.RUNNING);
        executionRepository.saveAndFlush(execution);

        assertEquals("WAITING", reconcile(schedule).name());

        execution.transitionTo(ExecutionStatus.FAILED);
        executionRepository.saveAndFlush(execution);

        assertEquals("WAITING", reconcile(schedule).name());

        execution.transitionTo(ExecutionStatus.RETRY_SCHEDULED);
        execution.setNextRetryAt(START.plusSeconds(30));

        executionRepository.saveAndFlush(execution);

        assertEquals("WAITING", reconcile(schedule).name());

        JobSchedule persisted = reload(schedule);

        assertNull(persisted.getNextRunAt());
        assertEquals(1L, persisted.getTotalRuns());
    }

    @Test
    void shouldCompleteFixedDelayWhenNextRunExceedsEndTime() {

        JobSchedule schedule = schedule(ScheduleType.FIXED_DELAY);

        schedule.setEndAt(START.plusSeconds(90));

        scheduleRepository.saveAndFlush(schedule);

        assertEquals(1, poll(START).created());

        finishExecution(
                schedule,
                ExecutionStatus.SUCCEEDED,
                START.plusSeconds(45)
        );

        assertEquals(
                "COMPLETED",
                reconcile(schedule).name()
        );

        JobSchedule persisted = reload(schedule);

        assertEquals(
                ScheduleStatus.COMPLETED,
                persisted.getStatus()
        );

        assertNull(persisted.getNextRunAt());
    }

    @Test
    void shouldNotReconcilePausedOrCancelledSchedules() {

        JobSchedule schedule = schedule(ScheduleType.FIXED_DELAY);

        assertEquals(1, poll(START).created());

        finishExecution(
                schedule,
                ExecutionStatus.SUCCEEDED,
                START.plusSeconds(30)
        );

        schedule.setStatus(ScheduleStatus.PAUSED);
        scheduleRepository.saveAndFlush(schedule);

        assertEquals("SKIPPED", reconcile(schedule).name());
        assertNull(schedule.getNextRunAt());

        schedule.setStatus(ScheduleStatus.CANCELLED);
        scheduleRepository.saveAndFlush(schedule);

        assertEquals("SKIPPED", reconcile(schedule).name());
        assertNull(schedule.getNextRunAt());
    }

    @Test
    void shouldNotReconcileScheduleForInactiveParentJob() {

        Job job = job(JobStatus.ACTIVE);

        JobSchedule schedule = schedule(
                job,
                ScheduleType.FIXED_DELAY
        );

        assertEquals(1, poll(START).created());

        finishExecution(
                schedule,
                ExecutionStatus.SUCCEEDED,
                START.plusSeconds(30)
        );

        job.setStatus(JobStatus.PAUSED);
        jobRepository.saveAndFlush(job);

        assertEquals("SKIPPED", reconcile(schedule).name());
        assertNull(schedule.getNextRunAt());
    }

    @Test
    void shouldReconcileOnlyOnceAndRecordOneSystemAudit() {

        JobSchedule schedule = schedule(ScheduleType.FIXED_DELAY);

        assertEquals(1, poll(START).created());

        finishExecution(
                schedule,
                ExecutionStatus.SUCCEEDED,
                START.plusSeconds(30)
        );

        assertEquals(
                "NEXT_RUN_SCHEDULED",
                reconcile(schedule).name()
        );

        JobSchedule persisted = reload(schedule);

        long version = persisted.getVersion();

        assertEquals("SKIPPED", reconcile(persisted).name());

        assertEquals(
                version,
                reload(persisted).getVersion()
        );

        Long count = jdbcTemplate.queryForObject(
                """
                SELECT COUNT(*)
                FROM audit_logs
                WHERE actor_type = 'SYSTEM'
                  AND action = 'SCHEDULE_CONTINUED'
                  AND resource_type = 'SCHEDULE'
                  AND resource_id = ?
                  AND outcome = 'SUCCESS'
                """,
                Long.class,
                schedule.getId().toString()
        );

        assertEquals(1L, count);
    }


    @Test
    void shouldPreserveScheduledExecutionRetryPolicySnapshot() {

        Job parent = job(JobStatus.ACTIVE);

        parent.setRetryStrategy(
                RetryStrategy.EXPONENTIAL
        );

        parent.setRetryMaxDelaySeconds(120);

        parent.setRetryJitterPercent(25);

        parent = jobRepository.saveAndFlush(parent);

        Long parentId = parent.getId();

        JobSchedule schedule = schedule(
                parent,
                ScheduleType.ONE_TIME
        );

        assertEquals(
                1,
                poll(START).created()
        );

        JobSchedule persisted = reload(schedule);

        JobExecution snapshot = execution(persisted);

        Long executionId = snapshot.getId();

        assertEquals(
                RetryStrategy.EXPONENTIAL,
                snapshot.getRetryStrategy()
        );

        assertEquals(
                120,
                snapshot.getRetryMaxDelaySeconds()
        );

        assertEquals(
                25,
                snapshot.getRetryJitterPercent()
        );

        assertEquals(
                15,
                snapshot.getRetryDelaySeconds()
        );

        assertEquals(
                2,
                snapshot.getMaxRetries()
        );

        // Modify the parent after the scheduled
        // execution has already been generated.

        Job updated = jobRepository
                .findById(parentId)
                .orElseThrow();

        updated.setStatus(JobStatus.PAUSED);

        updated.setRetryStrategy(
                RetryStrategy.FIXED
        );

        updated.setRetryDelaySeconds(30);

        updated.setRetryMaxDelaySeconds(300);

        updated.setRetryJitterPercent(0);

        updated.setMaxRetries(5);

        jobRepository.saveAndFlush(updated);

        entityManager.clear();

        JobExecution unchanged =
                executionRepository
                        .findById(executionId)
                        .orElseThrow();

        assertEquals(
                RetryStrategy.EXPONENTIAL,
                unchanged.getRetryStrategy()
        );

        assertEquals(
                120,
                unchanged.getRetryMaxDelaySeconds()
        );

        assertEquals(
                25,
                unchanged.getRetryJitterPercent()
        );

        assertEquals(
                15,
                unchanged.getRetryDelaySeconds()
        );

        assertEquals(
                2,
                unchanged.getMaxRetries()
        );
    }

}
