package com.taskmesh.backend.integration;

import com.taskmesh.backend.entity.AppUser;
import com.taskmesh.backend.entity.Job;
import com.taskmesh.backend.entity.JobExecution;
import com.taskmesh.backend.entity.JobSchedule;

import com.taskmesh.backend.repository.AppUserRepository;
import com.taskmesh.backend.repository.JobRepository;
import com.taskmesh.backend.repository.JobExecutionRepository;
import com.taskmesh.backend.repository.JobScheduleRepository;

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
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

@SpringBootTest
@ActiveProfiles("test")
@Transactional
class CorePersistenceIntegrationTest {

    @Autowired
    private EntityManager entityManager;

    @Autowired
    private JdbcTemplate jdbcTemplate;

    @Autowired
    private AppUserRepository userRepository;

    @Autowired
    private JobRepository jobRepository;

    @Autowired
    private JobScheduleRepository scheduleRepository;

    @Autowired
    private JobExecutionRepository executionRepository;

    private Instant now;

    @BeforeEach
    void verifyTestDatabase() {

        String databaseName =
                jdbcTemplate.queryForObject(
                        "SELECT current_database()",
                        String.class
                );

        assertEquals(
                "taskmesh_test",
                databaseName,
                "Refusing to write outside test database"
        );

        now = Instant.now()
                .truncatedTo(ChronoUnit.SECONDS);
    }

    private AppUser createUser(UserRole role) {

        AppUser user = new AppUser();

        user.setEmail(
                UUID.randomUUID() + "@taskmesh.test"
        );

        user.setFullName("TaskMesh Test User");
        user.setPasswordHash("test-only-password-hash");
        user.setRole(role);

        return userRepository.saveAndFlush(user);
    }

    private Job createJob(AppUser user) {

        Job job = new Job();

        job.setCreatedBy(user.getId());

        job.setName(
                "Integration Job " + UUID.randomUUID()
        );

        job.setDescription(
                "Job created by integration testing"
        );

        job.setJobType(JobType.SIMULATION);

        job.setPayload(
                Map.of(
                        "durationSeconds", 5,
                        "iterations", 10,
                        "simulateFailure", false
                )
        );

        return jobRepository.saveAndFlush(job);
    }

    private JobSchedule createSchedule(
            Job job,
            Instant scheduledTime,
            ScheduleStatus status
    ) {

        JobSchedule schedule = new JobSchedule();

        schedule.setJobId(job.getId());

        schedule.setScheduleType(
                ScheduleType.ONE_TIME
        );

        schedule.setStatus(status);

        schedule.setTimezone("UTC");
        schedule.setStartAt(scheduledTime);
        schedule.setNextRunAt(scheduledTime);
        schedule.setMaxRuns(1L);

        return scheduleRepository.saveAndFlush(
                schedule
        );
    }

    private JobExecution createExecution(
            Job job,
            AppUser user,
            JobPriority priority,
            Instant availableAt
    ) {

        JobExecution execution = new JobExecution();

        execution.setJobId(job.getId());
        execution.setTriggeredBy(user.getId());

        execution.setTriggerType(
                TriggerType.MANUAL
        );

        execution.setJobType(job.getJobType());
        execution.setPriority(priority);
        execution.setPayload(job.getPayload());

        execution.setTimeoutSeconds(
                job.getTimeoutSeconds()
        );

        execution.setMaxRetries(
                job.getMaxRetries()
        );

        execution.setRetryDelaySeconds(
                job.getRetryDelaySeconds()
        );

        execution.setScheduledAt(availableAt);
        execution.setAvailableAt(availableAt);

        return executionRepository.saveAndFlush(
                execution
        );
    }

    private void reloadEntities() {
        entityManager.flush();
        entityManager.clear();
    }

    // ========================================
    // APP USER TESTS
    // ========================================

    @Test
    void shouldPersistUserAndDefaultValues() {

        AppUser user = createUser(UserRole.VIEWER);

        Long id = user.getId();
        String email = user.getEmail();

        reloadEntities();

        AppUser saved = userRepository.findById(id)
                .orElseThrow();

        assertNotNull(saved.getId());
        assertEquals(email, saved.getEmail());

        assertEquals(
                UserRole.VIEWER,
                saved.getRole()
        );

        assertTrue(saved.isEnabled());

        assertNotNull(saved.getCreatedAt());
        assertNotNull(saved.getUpdatedAt());

        assertEquals(0L, saved.getVersion());
    }

    @Test
    void shouldFindUserByEmail() {

        AppUser user = createUser(UserRole.OPERATOR);

        String email = user.getEmail();

        reloadEntities();

        assertTrue(
                userRepository.existsByEmail(email)
        );

        AppUser saved = userRepository
                .findByEmail(email)
                .orElseThrow();

        assertEquals(user.getId(), saved.getId());

        assertTrue(
                userRepository
                        .findByEmailAndEnabledTrue(email)
                        .isPresent()
        );
    }

    @Test
    void shouldExcludeDisabledUserFromEnabledLookup() {

        AppUser user = createUser(UserRole.OPERATOR);

        user.setEnabled(false);

        userRepository.saveAndFlush(user);

        reloadEntities();

        assertTrue(
                userRepository
                        .findByEmail(user.getEmail())
                        .isPresent()
        );

        assertTrue(
                userRepository
                        .findByEmailAndEnabledTrue(
                                user.getEmail()
                        )
                        .isEmpty()
        );
    }

    // ========================================
    // JOB TESTS
    // ========================================

    @Test
    void shouldPersistJobWithJsonPayloadAndDefaults() {

        AppUser user = createUser(UserRole.OPERATOR);

        Job job = createJob(user);

        reloadEntities();

        Job saved = jobRepository
                .findById(job.getId())
                .orElseThrow();

        assertEquals(
                user.getId(),
                saved.getCreatedBy()
        );

        assertEquals(
                JobType.SIMULATION,
                saved.getJobType()
        );

        assertEquals(
                JobStatus.DRAFT,
                saved.getStatus()
        );

        assertEquals(
                JobPriority.NORMAL,
                saved.getPriority()
        );

        assertEquals(300, saved.getTimeoutSeconds());
        assertEquals(3, saved.getMaxRetries());
        assertEquals(10, saved.getRetryDelaySeconds());

        assertEquals(
                5,
                ((Number) saved.getPayload()
                        .get("durationSeconds"))
                        .intValue()
        );

        assertEquals(
                false,
                saved.getPayload().get(
                        "simulateFailure"
                )
        );
    }

    @Test
    void shouldFilterJobsByOwner() {

        AppUser owner = createUser(UserRole.OPERATOR);

        AppUser other = createUser(UserRole.OPERATOR);

        Job job = createJob(owner);

        reloadEntities();

        assertTrue(
                jobRepository.findByIdAndCreatedBy(
                        job.getId(),
                        owner.getId()
                ).isPresent()
        );

        assertTrue(
                jobRepository.findByIdAndCreatedBy(
                        job.getId(),
                        other.getId()
                ).isEmpty()
        );

        assertEquals(
                1L,
                jobRepository.countByCreatedBy(
                        owner.getId()
                )
        );
    }

    @Test
    void shouldSearchAndUpdateJob() {

        AppUser user = createUser(UserRole.OPERATOR);

        Job job = createJob(user);

        long originalVersion = job.getVersion();

        job.setStatus(JobStatus.ACTIVE);
        job.setPriority(JobPriority.HIGH);

        jobRepository.saveAndFlush(job);

        reloadEntities();

        Job saved = jobRepository
                .findById(job.getId())
                .orElseThrow();

        assertEquals(
                JobStatus.ACTIVE,
                saved.getStatus()
        );

        assertEquals(
                JobPriority.HIGH,
                saved.getPriority()
        );

        assertTrue(
                saved.getVersion() > originalVersion
        );

        var results = jobRepository
                .findByCreatedByAndNameContainingIgnoreCase(
                        user.getId(),
                        "INTEGRATION JOB",
                        PageRequest.of(0, 10)
                );

        assertEquals(
                1L,
                results.getTotalElements()
        );

        assertEquals(
                job.getId(),
                results.getContent().getFirst().getId()
        );
    }

    // ========================================
    // SCHEDULE TESTS
    // ========================================

    @Test
    void shouldPersistOneTimeSchedule() {

        AppUser user = createUser(UserRole.OPERATOR);
        Job job = createJob(user);

        Instant start = now.plusSeconds(60);

        JobSchedule schedule = createSchedule(
                job,
                start,
                ScheduleStatus.ACTIVE
        );

        reloadEntities();

        JobSchedule saved = scheduleRepository
                .findById(schedule.getId())
                .orElseThrow();

        assertEquals(job.getId(), saved.getJobId());

        assertEquals(
                ScheduleType.ONE_TIME,
                saved.getScheduleType()
        );

        assertEquals(
                ScheduleStatus.ACTIVE,
                saved.getStatus()
        );

        assertEquals("UTC", saved.getTimezone());
        assertEquals(start, saved.getStartAt());
        assertEquals(start, saved.getNextRunAt());

        assertEquals(0L, saved.getTotalRuns());
        assertEquals(1L, saved.getMaxRuns());

        assertNull(saved.getCronExpression());
        assertNull(saved.getIntervalSeconds());
    }

    @Test
    void shouldRetrieveDueSchedulesInCorrectOrder() {

        AppUser user = createUser(UserRole.OPERATOR);
        Job job = createJob(user);

        JobSchedule older = createSchedule(
                job,
                now.minusSeconds(120),
                ScheduleStatus.ACTIVE
        );

        JobSchedule newer = createSchedule(
                job,
                now.minusSeconds(30),
                ScheduleStatus.ACTIVE
        );

        JobSchedule future = createSchedule(
                job,
                now.plusSeconds(300),
                ScheduleStatus.ACTIVE
        );

        JobSchedule paused = createSchedule(
                job,
                now.minusSeconds(60),
                ScheduleStatus.PAUSED
        );

        reloadEntities();

        List<Long> dueIds = scheduleRepository
                .findByStatusAndNextRunAtLessThanEqualOrderByNextRunAtAscIdAsc(
                        ScheduleStatus.ACTIVE,
                        now,
                        PageRequest.of(0, 100)
                )
                .stream()
                .map(JobSchedule::getId)
                .toList();

        assertTrue(dueIds.contains(older.getId()));
        assertTrue(dueIds.contains(newer.getId()));

        assertFalse(dueIds.contains(future.getId()));
        assertFalse(dueIds.contains(paused.getId()));

        assertTrue(
                dueIds.indexOf(older.getId())
                        < dueIds.indexOf(newer.getId())
        );
    }

    // ========================================
    // EXECUTION TESTS
    // ========================================

    @Test
    void shouldPersistExecutionAndGeneratedWeight() {

        AppUser user = createUser(UserRole.OPERATOR);
        Job job = createJob(user);

        JobExecution execution = createExecution(
                job,
                user,
                JobPriority.CRITICAL,
                now
        );

        UUID publicId = execution.getExecutionId();

        reloadEntities();

        JobExecution saved = executionRepository
                .findByExecutionId(publicId)
                .orElseThrow();

        assertNotNull(saved.getId());
        assertNotNull(saved.getExecutionId());

        assertEquals(job.getId(), saved.getJobId());

        assertEquals(
                TriggerType.MANUAL,
                saved.getTriggerType()
        );

        assertEquals(
                ExecutionStatus.SCHEDULED,
                saved.getStatus()
        );

        assertEquals(
                JobPriority.CRITICAL,
                saved.getPriority()
        );

        assertEquals(40, saved.getPriorityWeight());
        assertEquals(0, saved.getAttemptCount());

        assertEquals(now, saved.getAvailableAt());
    }

    @Test
    void shouldDispatchExecutionsByPriority() {

        AppUser user = createUser(UserRole.OPERATOR);
        Job job = createJob(user);

        JobExecution low = createExecution(
                job, user, JobPriority.LOW, now
        );

        JobExecution normal = createExecution(
                job, user, JobPriority.NORMAL, now
        );

        JobExecution critical = createExecution(
                job, user, JobPriority.CRITICAL, now
        );

        JobExecution high = createExecution(
                job, user, JobPriority.HIGH, now
        );

        for (JobExecution execution :
                List.of(low, normal, critical, high)) {

            execution.transitionTo(
                    ExecutionStatus.QUEUED
            );

            execution.setQueuedAt(now);
        }

        reloadEntities();

        List<Long> expected = List.of(
                critical.getId(),
                high.getId(),
                normal.getId(),
                low.getId()
        );

        List<Long> actual = executionRepository
                .findByStatusAndAvailableAtLessThanEqualOrderByPriorityWeightDescAvailableAtAscIdAsc(
                        ExecutionStatus.QUEUED,
                        now,
                        PageRequest.of(0, 100)
                )
                .stream()
                .map(JobExecution::getId)
                .filter(expected::contains)
                .toList();

        assertEquals(expected, actual);
    }

    @Test
    void shouldPersistSuccessfulExecutionLifecycle() {

        AppUser user = createUser(UserRole.OPERATOR);
        Job job = createJob(user);

        JobExecution execution = createExecution(
                job,
                user,
                JobPriority.NORMAL,
                now
        );

        execution.transitionTo(
                ExecutionStatus.QUEUED
        );

        execution.setQueuedAt(now);
        entityManager.flush();

        execution.transitionTo(
                ExecutionStatus.RUNNING
        );

        execution.setStartedAt(now);
        execution.setAttemptCount(1);
        entityManager.flush();

        execution.transitionTo(
                ExecutionStatus.SUCCEEDED
        );

        execution.setCompletedAt(
                now.plusSeconds(5)
        );

        execution.setResultPayload(
                Map.of(
                        "success", true,
                        "processedItems", 100
                )
        );

        reloadEntities();

        JobExecution saved = executionRepository
                .findById(execution.getId())
                .orElseThrow();

        assertEquals(
                ExecutionStatus.SUCCEEDED,
                saved.getStatus()
        );

        assertEquals(1, saved.getAttemptCount());

        assertNotNull(saved.getCompletedAt());

        Map<?, ?> result = assertInstanceOf(
                Map.class,
                saved.getResultPayload()
        );

        assertEquals(true, result.get("success"));

        assertEquals(
                100,
                ((Number) result.get(
                        "processedItems"
                )).intValue()
        );
    }

    @Test
    void shouldPersistScheduledExecutionRelationship() {

        AppUser user = createUser(UserRole.OPERATOR);
        Job job = createJob(user);

        JobSchedule schedule = createSchedule(
                job,
                now,
                ScheduleStatus.ACTIVE
        );

        JobExecution execution = createExecution(
                job,
                user,
                JobPriority.NORMAL,
                now
        );

        execution.setTriggerType(
                TriggerType.SCHEDULED
        );

        execution.setTriggeredBy(null);

        execution.setScheduleId(schedule.getId());

        reloadEntities();

        JobExecution saved = executionRepository
                .findById(execution.getId())
                .orElseThrow();

        assertEquals(
                TriggerType.SCHEDULED,
                saved.getTriggerType()
        );

        assertEquals(
                schedule.getId(),
                saved.getScheduleId()
        );

        assertTrue(
                executionRepository
                        .existsByScheduleIdAndScheduledAt(
                                schedule.getId(),
                                now
                        )
        );
    }
}
