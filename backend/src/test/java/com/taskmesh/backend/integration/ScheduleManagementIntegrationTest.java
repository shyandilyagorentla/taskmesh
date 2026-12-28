package com.taskmesh.backend.integration;

import com.taskmesh.backend.entity.AppUser;
import com.taskmesh.backend.entity.Job;
import com.taskmesh.backend.entity.JobSchedule;
import com.taskmesh.backend.entity.JobExecution;

import com.taskmesh.backend.repository.JobExecutionRepository;

import com.taskmesh.backend.schedule.ScheduledExecutionGenerator;
import com.taskmesh.backend.schedule.FixedDelayCompletionService;
import com.taskmesh.backend.schedule.DueSchedulePollingService;

import com.taskmesh.backend.execution.ExecutionLifecycleService;

import com.taskmesh.backend.repository.AppUserRepository;
import com.taskmesh.backend.repository.JobRepository;
import com.taskmesh.backend.repository.JobScheduleRepository;

import com.taskmesh.backend.security.JwtService;
import com.taskmesh.common.domain.*;

import jakarta.persistence.EntityManager;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.http.HttpMethod;
import org.springframework.http.MediaType;
import org.springframework.jdbc.core.JdbcTemplate;

import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.ResultActions;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.context.WebApplicationContext;

import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;
import static org.springframework.security.test.web.servlet.setup.SecurityMockMvcConfigurers.springSecurity;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.*;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

@SpringBootTest
@ActiveProfiles("test")
@Transactional
class ScheduleManagementIntegrationTest {

    @Autowired
    private WebApplicationContext applicationContext;

    @Autowired
    private AppUserRepository userRepository;

    @Autowired
    private JobRepository jobRepository;

    @Autowired
    private JobScheduleRepository scheduleRepository;

    @Autowired
    private JobExecutionRepository executionRepository;

    @Autowired
    private ScheduledExecutionGenerator generator;

    @Autowired
    private FixedDelayCompletionService completionService;

    @Autowired
    private DueSchedulePollingService duePolling;

    @Autowired
    private ExecutionLifecycleService executionLifecycle;

    @Autowired
    private JwtService jwtService;

    @Autowired
    private JdbcTemplate jdbcTemplate;

    @Autowired
    private EntityManager entityManager;

    private MockMvc mockMvc;

    private Instant future;

    @BeforeEach
    void setup() {

        assertEquals(
                "taskmesh_test",
                jdbcTemplate.queryForObject(
                        "SELECT current_database()",
                        String.class
                )
        );

        future = Instant.now()
                .plusSeconds(3600)
                .truncatedTo(ChronoUnit.SECONDS);

        mockMvc = MockMvcBuilders
                .webAppContextSetup(applicationContext)
                .apply(springSecurity())
                .build();
    }

    private AppUser user(UserRole role) {

        AppUser user = new AppUser();

        user.setEmail(UUID.randomUUID() + "@taskmesh.test");
        user.setFullName("Schedule Management Test User");
        user.setPasswordHash("test-only-password-hash");
        user.setRole(role);
        user.setEnabled(true);

        return userRepository.saveAndFlush(user);
    }

    private Job job(AppUser owner, JobStatus status) {

        Job job = new Job();

        job.setCreatedBy(owner.getId());
        job.setName("Schedule Test Job");
        job.setJobType(JobType.SIMULATION);
        job.setStatus(status);
        job.setPriority(JobPriority.NORMAL);
        job.setPayload(Map.of("durationMs", 500));
        job.setTimeoutSeconds(300);
        job.setMaxRetries(3);
        job.setRetryDelaySeconds(10);

        return jobRepository.saveAndFlush(job);
    }

    private JobSchedule schedule(
            Job job,
            ScheduleStatus status
    ) {

        JobSchedule schedule = new JobSchedule();

        schedule.setJobId(job.getId());
        schedule.setScheduleType(ScheduleType.FIXED_RATE);
        schedule.setStatus(status);
        schedule.setIntervalSeconds(60L);
        schedule.setTimezone("UTC");
        schedule.setStartAt(future);
        schedule.setMaxRuns(10L);

        if (status == ScheduleStatus.ACTIVE) {
            schedule.setNextRunAt(future);
        }

        return scheduleRepository.saveAndFlush(schedule);
    }

    private String configuration(
            Instant start,
            long interval
    ) {

        return """
                {
                    "scheduleType": "FIXED_RATE",
                    "intervalSeconds": %d,
                    "timezone": "UTC",
                    "startAt": "%s",
                    "maxRuns": 10
                }
                """.formatted(interval, start);
    }

    private ResultActions call(
            AppUser actor,
            HttpMethod method,
            String path,
            String body
    ) throws Exception {

        var request = request(method, path);

        if (actor != null) {

            String token = jwtService
                    .issueAccessToken(actor)
                    .getTokenValue();

            request.header(
                    "Authorization",
                    "Bearer " + token
            );
        }

        if (body != null) {

            request.contentType(MediaType.APPLICATION_JSON);
            request.content(body);
        }

        return mockMvc.perform(request);
    }

    private ResultActions create(
            AppUser actor,
            Job job,
            String body
    ) throws Exception {

        return call(
                actor,
                HttpMethod.POST,
                "/api/jobs/" + job.getId() + "/schedules",
                body
        );
    }

    private ResultActions retrieve(
            AppUser actor,
            JobSchedule schedule
    ) throws Exception {

        return call(
                actor,
                HttpMethod.GET,
                "/api/schedules/" + schedule.getId(),
                null
        );
    }

    private ResultActions transition(
            AppUser actor,
            JobSchedule schedule,
            String action,
            long version
    ) throws Exception {

        return call(
                actor,
                HttpMethod.POST,
                "/api/schedules/"
                        + schedule.getId() + "/" + action,
                """
                {"expectedVersion": %d}
                """.formatted(version)
        );
    }

    private ResultActions update(
            AppUser actor,
            JobSchedule schedule,
            long version
    ) throws Exception {

        return call(
                actor,
                HttpMethod.PUT,
                "/api/schedules/" + schedule.getId(),
                """
                {
                    "configuration": %s,
                    "expectedVersion": %d
                }
                """.formatted(
                        configuration(future, 120),
                        version
                )
        );
    }


    private JobSchedule lifecycleSchedule(
            AppUser owner,
            ScheduleType type,
            Instant start
    ) {

        Job parent = job(
                owner,
                JobStatus.ACTIVE
        );

        JobSchedule schedule = new JobSchedule();

        schedule.setJobId(parent.getId());
        schedule.setScheduleType(type);
        schedule.setStatus(ScheduleStatus.ACTIVE);
        schedule.setTimezone("UTC");

        schedule.setStartAt(start);
        schedule.setNextRunAt(start);

        schedule.setTotalRuns(0L);
        schedule.setMaxRuns(10L);

        switch (type) {

            case ONE_TIME ->
                    schedule.setMaxRuns(1L);

            case CRON ->
                    schedule.setCronExpression(
                            "0 * * * * *"
                    );

            case FIXED_RATE, FIXED_DELAY ->
                    schedule.setIntervalSeconds(60L);
        }

        return scheduleRepository.saveAndFlush(
                schedule
        );
    }

    private JobSchedule reloadLifecycleSchedule(
            JobSchedule schedule
    ) {

        entityManager.flush();

        entityManager.refresh(schedule);

        return schedule;
    }

    private long lifecycleExecutionCount(
            JobSchedule schedule
    ) {

        entityManager.flush();

        return jdbcTemplate.queryForObject(
                """
                SELECT COUNT(*)
                FROM job_executions
                WHERE schedule_id = ?
                """,

                Long.class,

                schedule.getId()
        );
    }

    private String lifecycleScheduleSnapshot(
            JobSchedule schedule
    ) {

        entityManager.flush();

        return jdbcTemplate.queryForObject(
                """
                SELECT to_jsonb(s)::text
                FROM job_schedules s
                WHERE s.id = ?
                """,

                String.class,

                schedule.getId()
        );
    }

    private String lifecycleExecutionSnapshot(
            JobExecution execution
    ) {

        entityManager.flush();

        return jdbcTemplate.queryForObject(
                """
                SELECT to_jsonb(e)::text
                FROM job_executions e
                WHERE e.id = ?
                """,

                String.class,

                execution.getId()
        );
    }

    private long lifecycleScheduleAuditCount(
            AppUser actor,
            JobSchedule schedule,
            String action
    ) {

        entityManager.flush();

        return jdbcTemplate.queryForObject(
                """
                SELECT COUNT(*)
                FROM audit_logs

                WHERE resource_type = 'SCHEDULE'
                  AND resource_id = ?
                  AND action = ?
                  AND actor_type = 'USER'
                  AND actor_user_id = ?
                  AND outcome = 'SUCCESS'
                """,

                Long.class,

                schedule.getId().toString(),

                action,

                actor.getId()
        );
    }

    private long lifecycleScheduleEventCount(
            JobSchedule schedule,
            String action
    ) {

        entityManager.flush();

        return jdbcTemplate.queryForObject(
                """
                SELECT COUNT(*)
                FROM outbox_events

                WHERE aggregate_type = 'SCHEDULE'
                  AND aggregate_id = ?
                  AND event_type = ?
                """,

                Long.class,

                schedule.getId().toString(),

                action
        );
    }

    private void assertScheduleTransition(
            AppUser owner,
            JobSchedule schedule,
            String action,
            ScheduleStatus expected
    ) throws Exception {

        long version = schedule.getVersion();

        long runs = schedule.getTotalRuns();

        Instant lastRun = schedule.getLastRunAt();

        String event = switch (action) {

            case "pause" -> "SCHEDULE_PAUSED";

            case "resume" -> "SCHEDULE_RESUMED";

            default -> throw new IllegalArgumentException(
                    action
            );
        };

        long auditBefore =
                lifecycleScheduleAuditCount(
                        owner,
                        schedule,
                        event
                );

        long eventsBefore =
                lifecycleScheduleEventCount(
                        schedule,
                        event
                );

        transition(
                owner,
                schedule,
                action,
                version
        )

                .andExpect(status().isOk())

                .andExpect(
                        jsonPath("$.status")
                                .value(expected.name())
                )

                .andExpect(
                        jsonPath("$.version")
                                .value(version + 1)
                );

        reloadLifecycleSchedule(schedule);

        assertEquals(
                expected,
                schedule.getStatus()
        );

        assertEquals(
                version + 1,
                schedule.getVersion().longValue()
        );

        assertEquals(
                runs,
                schedule.getTotalRuns()
        );

        assertEquals(
                lastRun,
                schedule.getLastRunAt()
        );

        assertEquals(
                auditBefore + 1,

                lifecycleScheduleAuditCount(
                        owner,
                        schedule,
                        event
                )
        );

        assertEquals(
                eventsBefore + 1,

                lifecycleScheduleEventCount(
                        schedule,
                        event
                )
        );

        if (expected == ScheduleStatus.PAUSED) {

            assertNull(schedule.getNextRunAt());
        }
    }

    private JobExecution generateLifecycleExecution(
            JobSchedule schedule,
            Instant occurrence
    ) {

        assertEquals(
                ScheduledExecutionGenerator.Result.CREATED,

                generator.generate(
                        schedule.getJobId(),
                        schedule.getId(),
                        occurrence
                )
        );

        reloadLifecycleSchedule(schedule);

        return executionRepository
                .findByScheduleIdAndScheduledAt(
                        schedule.getId(),
                        occurrence
                )
                .orElseThrow();
    }

    private JobExecution startLifecycleExecution(
            JobSchedule schedule,
            Instant occurrence
    ) {

        JobExecution execution =
                generateLifecycleExecution(
                        schedule,
                        occurrence
                );

        assertTrue(
                executionLifecycle.enqueue(
                        schedule.getJobId(),
                        execution.getId(),
                        occurrence
                )
        );

        assertTrue(
                executionLifecycle.claim(
                        schedule.getJobId(),
                        execution.getId(),
                        occurrence
                ).isPresent()
        );

        entityManager.refresh(execution);

        assertEquals(
                ExecutionStatus.RUNNING,
                execution.getStatus()
        );

        assertEquals(
                ExecutionEngine.LOCAL,
                execution.getExecutionEngine()
        );

        assertEquals(
                1,
                execution.getAttemptCount()
        );

        return execution;
    }

    private Instant lifecyclePast(long seconds) {

        return Instant.now()
                .minusSeconds(seconds)
                .truncatedTo(ChronoUnit.SECONDS);
    }

    @Test
    void shouldPreventGenerationWhileScheduleIsPaused()
            throws Exception {

        AppUser owner = user(UserRole.OPERATOR);

        Instant due = lifecyclePast(300);

        JobSchedule schedule = lifecycleSchedule(
                owner,
                ScheduleType.FIXED_RATE,
                due
        );

        assertScheduleTransition(
                owner,
                schedule,
                "pause",
                ScheduleStatus.PAUSED
        );

        String before =
                lifecycleScheduleSnapshot(schedule);

        assertEquals(
                ScheduledExecutionGenerator.Result.SKIPPED,

                generator.generate(
                        schedule.getJobId(),
                        schedule.getId(),
                        Instant.now()
                )
        );

        var poll = duePolling.poll(
                Instant.now(),
                25
        );

        assertEquals(0, poll.discovered());
        assertEquals(0, poll.failed());

        assertEquals(
                0L,
                lifecycleExecutionCount(schedule)
        );

        assertEquals(
                before,
                lifecycleScheduleSnapshot(schedule)
        );
    }

    @Test
    void shouldResumeFixedRateWithoutRecreatingMissedOccurrences()
            throws Exception {

        AppUser owner = user(UserRole.OPERATOR);

        Instant first = lifecyclePast(600);

        JobSchedule schedule = lifecycleSchedule(
                owner,
                ScheduleType.FIXED_RATE,
                first
        );

        JobExecution original =
                generateLifecycleExecution(
                        schedule,
                        first
                );

        String executionBefore =
                lifecycleExecutionSnapshot(original);

        assertEquals(
                1L,
                schedule.getTotalRuns()
        );

        assertScheduleTransition(
                owner,
                schedule,
                "pause",
                ScheduleStatus.PAUSED
        );

        Instant beforeResume = Instant.now()
                .truncatedTo(ChronoUnit.MICROS);

        assertScheduleTransition(
                owner,
                schedule,
                "resume",
                ScheduleStatus.ACTIVE
        );

        Instant next = schedule.getNextRunAt();

        assertNotNull(next);

        assertFalse(
                next.isBefore(beforeResume)
        );

        assertTrue(next.isAfter(first));

        assertEquals(
                0L,

                java.time.Duration.between(
                        first,
                        next
                ).getSeconds() % 60
        );

        assertFalse(
                next.isAfter(
                        Instant.now().plusSeconds(60)
                )
        );

        assertEquals(
                1L,
                lifecycleExecutionCount(schedule)
        );

        assertEquals(
                executionBefore,
                lifecycleExecutionSnapshot(original)
        );

        assertEquals(
                ScheduledExecutionGenerator.Result.SKIPPED,

                generator.generate(
                        schedule.getJobId(),
                        schedule.getId(),
                        next.minusNanos(1000)
                )
        );

        JobExecution second =
                generateLifecycleExecution(
                        schedule,
                        next
                );

        assertNotEquals(
                original.getExecutionId(),
                second.getExecutionId()
        );

        assertEquals(
                2L,
                lifecycleExecutionCount(schedule)
        );

        assertEquals(
                2L,
                schedule.getTotalRuns()
        );

        assertEquals(
                next,
                schedule.getLastRunAt()
        );

        assertEquals(
                executionBefore,
                lifecycleExecutionSnapshot(original)
        );
    }

    @Test
    void shouldResumeFixedDelayWithoutOverlappingRunningExecution()
            throws Exception {

        AppUser owner = user(UserRole.OPERATOR);

        Instant first = lifecyclePast(120);

        JobSchedule schedule = lifecycleSchedule(
                owner,
                ScheduleType.FIXED_DELAY,
                first
        );

        JobExecution running =
                startLifecycleExecution(
                        schedule,
                        first
                );

        String executionBefore =
                lifecycleExecutionSnapshot(running);

        assertNull(schedule.getNextRunAt());

        assertScheduleTransition(
                owner,
                schedule,
                "pause",
                ScheduleStatus.PAUSED
        );

        assertScheduleTransition(
                owner,
                schedule,
                "resume",
                ScheduleStatus.ACTIVE
        );

        assertNull(schedule.getNextRunAt());

        assertEquals(
                FixedDelayCompletionService.Result.WAITING,

                completionService.reconcile(
                        schedule.getJobId(),
                        schedule.getId()
                )
        );

        assertEquals(
                ScheduledExecutionGenerator.Result.SKIPPED,

                generator.generate(
                        schedule.getJobId(),
                        schedule.getId(),
                        Instant.now()
                )
        );

        assertEquals(
                1L,
                lifecycleExecutionCount(schedule)
        );

        assertEquals(
                executionBefore,
                lifecycleExecutionSnapshot(running)
        );

        assertEquals(
                ExecutionStatus.RUNNING,
                running.getStatus()
        );

        assertEquals(
                1,
                running.getAttemptCount()
        );
    }

    @Test
    void shouldPreservePausedFixedDelayAfterExecutionCompletion()
            throws Exception {

        AppUser owner = user(UserRole.OPERATOR);

        Instant first = lifecyclePast(120);

        JobSchedule schedule = lifecycleSchedule(
                owner,
                ScheduleType.FIXED_DELAY,
                first
        );

        JobExecution execution =
                generateLifecycleExecution(
                        schedule,
                        first
                );

        assertScheduleTransition(
                owner,
                schedule,
                "pause",
                ScheduleStatus.PAUSED
        );

        String pausedBefore =
                lifecycleScheduleSnapshot(schedule);

        /*
         * Use a supported terminal execution fixture,
         * as in SchedulerRegressionSupport.
         *
         * No change to production clocks or backoff.
         */

        Instant completedAt = lifecyclePast(5);

        execution.transitionTo(
                ExecutionStatus.CANCELLED
        );

        execution.setCompletedAt(completedAt);

        executionRepository.saveAndFlush(execution);

        String completedBefore =
                lifecycleExecutionSnapshot(execution);

        assertEquals(
                FixedDelayCompletionService.Result.SKIPPED,

                completionService.reconcile(
                        schedule.getJobId(),
                        schedule.getId()
                )
        );

        assertEquals(
                pausedBefore,
                lifecycleScheduleSnapshot(schedule)
        );

        assertScheduleTransition(
                owner,
                schedule,
                "resume",
                ScheduleStatus.ACTIVE
        );

        assertEquals(
                completedAt.plusSeconds(60),
                schedule.getNextRunAt()
        );

        assertEquals(
                completedBefore,
                lifecycleExecutionSnapshot(execution)
        );

        assertEquals(
                1L,
                lifecycleExecutionCount(schedule)
        );
    }

    @Test
    void shouldResumeOverdueFixedDelayWithoutHistoricalBackfill()
            throws Exception {

        AppUser owner = user(UserRole.OPERATOR);

        Instant first = lifecyclePast(600);

        JobSchedule schedule = lifecycleSchedule(
                owner,
                ScheduleType.FIXED_DELAY,
                first
        );

        JobExecution execution =
                generateLifecycleExecution(
                        schedule,
                        first
                );

        assertScheduleTransition(
                owner,
                schedule,
                "pause",
                ScheduleStatus.PAUSED
        );

        Instant completedAt = first.plusSeconds(10);

        execution.transitionTo(
                ExecutionStatus.CANCELLED
        );

        execution.setCompletedAt(completedAt);

        executionRepository.saveAndFlush(execution);

        String historyBefore =
                lifecycleExecutionSnapshot(execution);

        Instant beforeResume = Instant.now()
                .truncatedTo(ChronoUnit.MICROS);

        assertScheduleTransition(
                owner,
                schedule,
                "resume",
                ScheduleStatus.ACTIVE
        );

        Instant next = schedule.getNextRunAt();

        assertNotNull(next);

        assertFalse(next.isBefore(beforeResume));

        assertFalse(next.isAfter(Instant.now()));

        assertTrue(
                next.isAfter(
                        completedAt.plusSeconds(60)
                )
        );

        assertEquals(
                1L,
                lifecycleExecutionCount(schedule)
        );

        generateLifecycleExecution(
                schedule,
                next
        );

        assertEquals(
                2L,
                lifecycleExecutionCount(schedule)
        );

        assertEquals(
                2L,
                schedule.getTotalRuns()
        );

        assertNull(schedule.getNextRunAt());

        assertEquals(
                historyBefore,
                lifecycleExecutionSnapshot(execution)
        );
    }

    @Test
    void shouldResumeCronWithoutRecreatingHistoricalOccurrence()
            throws Exception {

        AppUser owner = user(UserRole.OPERATOR);

        Instant first = Instant.now()
                .minusSeconds(600)
                .truncatedTo(ChronoUnit.MINUTES);

        JobSchedule schedule = lifecycleSchedule(
                owner,
                ScheduleType.CRON,
                first
        );

        JobExecution original =
                generateLifecycleExecution(
                        schedule,
                        first
                );

        String before =
                lifecycleExecutionSnapshot(original);

        assertScheduleTransition(
                owner,
                schedule,
                "pause",
                ScheduleStatus.PAUSED
        );

        Instant beforeResume = Instant.now()
                .truncatedTo(ChronoUnit.MICROS);

        assertScheduleTransition(
                owner,
                schedule,
                "resume",
                ScheduleStatus.ACTIVE
        );

        assertEquals(
                "0 * * * * *",
                schedule.getCronExpression()
        );

        assertEquals(
                "UTC",
                schedule.getTimezone()
        );

        Instant next = schedule.getNextRunAt();

        assertNotNull(next);

        assertTrue(next.isAfter(first));

        assertFalse(next.isBefore(beforeResume));

        assertFalse(
                next.isAfter(
                        Instant.now().plusSeconds(60)
                )
        );

        assertEquals(
                0L,
                next.getEpochSecond() % 60
        );

        assertEquals(0, next.getNano());

        assertEquals(
                1L,
                lifecycleExecutionCount(schedule)
        );

        generateLifecycleExecution(
                schedule,
                next
        );

        assertEquals(
                2L,
                lifecycleExecutionCount(schedule)
        );

        assertEquals(
                before,
                lifecycleExecutionSnapshot(original)
        );
    }

    @Test
    void shouldRejectExhaustedScheduleResumptionWithoutMutation()
            throws Exception {

        AppUser owner = user(UserRole.OPERATOR);

        Instant first = lifecyclePast(120);

        JobSchedule schedule = lifecycleSchedule(
                owner,
                ScheduleType.FIXED_RATE,
                first
        );

        JobExecution original =
                generateLifecycleExecution(
                        schedule,
                        first
                );

        assertScheduleTransition(
                owner,
                schedule,
                "pause",
                ScheduleStatus.PAUSED
        );

        /*
         * Represent a paused schedule whose run
         * budget has already been exhausted.
         */

        schedule.setMaxRuns(
                schedule.getTotalRuns()
        );

        scheduleRepository.saveAndFlush(schedule);

        String scheduleBefore =
                lifecycleScheduleSnapshot(schedule);

        String executionBefore =
                lifecycleExecutionSnapshot(original);

        transition(
                owner,
                schedule,
                "resume",
                schedule.getVersion()
        )

                .andExpect(status().isConflict())

                .andExpect(
                        jsonPath("$.errorCode")
                                .value("NO_FUTURE_OCCURRENCE")
                );

        assertEquals(
                scheduleBefore,
                lifecycleScheduleSnapshot(schedule)
        );

        assertEquals(
                executionBefore,
                lifecycleExecutionSnapshot(original)
        );

        assertEquals(
                0L,

                lifecycleScheduleAuditCount(
                        owner,
                        schedule,
                        "SCHEDULE_RESUMED"
                )
        );

        assertEquals(
                0L,

                lifecycleScheduleEventCount(
                        schedule,
                        "SCHEDULE_RESUMED"
                )
        );

        assertEquals(
                1L,
                lifecycleExecutionCount(schedule)
        );
    }

    @Test
    void shouldPreserveFutureOneTimeOccurrenceAcrossPauseResume()
            throws Exception {

        AppUser owner = user(UserRole.OPERATOR);

        JobSchedule schedule = lifecycleSchedule(
                owner,
                ScheduleType.ONE_TIME,
                future
        );

        assertScheduleTransition(
                owner,
                schedule,
                "pause",
                ScheduleStatus.PAUSED
        );

        assertScheduleTransition(
                owner,
                schedule,
                "resume",
                ScheduleStatus.ACTIVE
        );

        assertEquals(
                future,
                schedule.getNextRunAt()
        );

        assertEquals(
                0L,
                lifecycleExecutionCount(schedule)
        );

        assertEquals(
                ScheduledExecutionGenerator.Result.SKIPPED,

                generator.generate(
                        schedule.getJobId(),
                        schedule.getId(),
                        future.minusNanos(1000)
                )
        );

        generateLifecycleExecution(
                schedule,
                future
        );

        assertEquals(
                ScheduleStatus.COMPLETED,
                schedule.getStatus()
        );

        assertEquals(
                1L,
                schedule.getTotalRuns()
        );

        assertNull(schedule.getNextRunAt());

        assertEquals(
                ScheduledExecutionGenerator.Result.SKIPPED,

                generator.generate(
                        schedule.getJobId(),
                        schedule.getId(),
                        future.plusSeconds(60)
                )
        );

        assertEquals(
                1L,
                lifecycleExecutionCount(schedule)
        );
    }


    @Test
    void shouldCreatePausedScheduleForOwnedJob()
            throws Exception {

        AppUser owner = user(UserRole.OPERATOR);
        Job job = job(owner, JobStatus.DRAFT);

        create(owner, job, configuration(future, 60))
                .andExpect(status().isCreated())
                .andExpect(jsonPath("$.jobId").value(job.getId()))
                .andExpect(jsonPath("$.status").value("PAUSED"))
                .andExpect(jsonPath("$.totalRuns").value(0))
                .andExpect(jsonPath("$.version").value(0))
                .andExpect(jsonPath("$.nextRunAt").isEmpty());

        assertEquals(
                1L,
                scheduleRepository.countByJobId(job.getId())
        );
    }

    @Test
    void shouldRejectViewerCreation()
            throws Exception {

        AppUser viewer = user(UserRole.VIEWER);
        Job job = job(viewer, JobStatus.DRAFT);

        create(viewer, job, configuration(future, 60))
                .andExpect(status().isForbidden());

        assertEquals(
                0L,
                scheduleRepository.countByJobId(job.getId())
        );
    }

    @Test
    void shouldHideOtherUsersJobsAndSchedules()
            throws Exception {

        AppUser owner = user(UserRole.OPERATOR);
        AppUser other = user(UserRole.OPERATOR);

        Job job = job(owner, JobStatus.ACTIVE);

        JobSchedule schedule = schedule(
                job, ScheduleStatus.PAUSED
        );

        create(other, job, configuration(future, 60))
                .andExpect(status().isNotFound());

        retrieve(other, schedule)
                .andExpect(status().isNotFound());

        update(other, schedule, schedule.getVersion())
                .andExpect(status().isNotFound());

        transition(
                other, schedule, "resume",
                schedule.getVersion()
        ).andExpect(status().isNotFound());

        call(
                other,
                HttpMethod.GET,
                "/api/jobs/" + job.getId() + "/schedules",
                null
        ).andExpect(status().isNotFound());
    }

    @Test
    void shouldAllowAdministratorToManageAnotherUsersSchedule()
            throws Exception {

        AppUser owner = user(UserRole.OPERATOR);
        AppUser admin = user(UserRole.ADMIN);

        Job job = job(owner, JobStatus.ACTIVE);

        JobSchedule schedule = schedule(
                job, ScheduleStatus.PAUSED
        );

        retrieve(admin, schedule)
                .andExpect(status().isOk());

        transition(
                admin, schedule, "resume",
                schedule.getVersion()
        )
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("ACTIVE"));
    }

    @Test
    void shouldAllowViewerReadOnlyAccess()
            throws Exception {

        AppUser owner = user(UserRole.OPERATOR);

        Job job = job(owner, JobStatus.ACTIVE);

        JobSchedule schedule = schedule(
                job, ScheduleStatus.PAUSED
        );

        owner.setRole(UserRole.VIEWER);
        userRepository.saveAndFlush(owner);

        retrieve(owner, schedule)
                .andExpect(status().isOk());

        update(owner, schedule, schedule.getVersion())
                .andExpect(status().isForbidden());

        transition(
                owner, schedule, "resume",
                schedule.getVersion()
        ).andExpect(status().isForbidden());
    }

    @Test
    void shouldUpdateUnstartedPausedSchedule()
            throws Exception {

        AppUser owner = user(UserRole.OPERATOR);

        JobSchedule schedule = schedule(
                job(owner, JobStatus.DRAFT),
                ScheduleStatus.PAUSED
        );

        long version = schedule.getVersion();

        update(owner, schedule, version)
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.intervalSeconds").value(120))
                .andExpect(jsonPath("$.version").value(version + 1));
    }

    @Test
    void shouldRejectActiveScheduleConfigurationUpdate()
            throws Exception {

        AppUser owner = user(UserRole.OPERATOR);

        JobSchedule schedule = schedule(
                job(owner, JobStatus.ACTIVE),
                ScheduleStatus.ACTIVE
        );

        update(owner, schedule, schedule.getVersion())
                .andExpect(status().isConflict())
                .andExpect(jsonPath("$.errorCode")
                        .value("INVALID_SCHEDULE_TRANSITION"));
    }

    @Test
    void shouldRejectStaleScheduleVersion()
            throws Exception {

        AppUser owner = user(UserRole.OPERATOR);

        JobSchedule schedule = schedule(
                job(owner, JobStatus.ACTIVE),
                ScheduleStatus.PAUSED
        );

        update(owner, schedule, schedule.getVersion() + 1)
                .andExpect(status().isConflict())
                .andExpect(jsonPath("$.errorCode")
                        .value("SCHEDULE_VERSION_CONFLICT"));
    }

    @Test
    void shouldRequireActiveParentJobBeforeResume()
            throws Exception {

        AppUser owner = user(UserRole.OPERATOR);

        JobSchedule schedule = schedule(
                job(owner, JobStatus.DRAFT),
                ScheduleStatus.PAUSED
        );

        transition(
                owner, schedule, "resume",
                schedule.getVersion()
        )
                .andExpect(status().isConflict())
                .andExpect(jsonPath("$.errorCode")
                        .value("INVALID_JOB_STATUS"));
    }

    @Test
    void shouldCalculateFirstOccurrenceOnResume()
            throws Exception {

        AppUser owner = user(UserRole.OPERATOR);

        JobSchedule schedule = schedule(
                job(owner, JobStatus.ACTIVE),
                ScheduleStatus.PAUSED
        );

        transition(
                owner, schedule, "resume",
                schedule.getVersion()
        )
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("ACTIVE"))
                .andExpect(jsonPath("$.nextRunAt")
                        .value(future.toString()));

        entityManager.flush();
        entityManager.clear();

        assertEquals(
                future,
                scheduleRepository.findById(schedule.getId())
                        .orElseThrow()
                        .getNextRunAt()
        );
    }

    @Test
    void shouldRejectExpiredOneTimeSchedule()
            throws Exception {

        AppUser owner = user(UserRole.OPERATOR);

        JobSchedule schedule = schedule(
                job(owner, JobStatus.ACTIVE),
                ScheduleStatus.PAUSED
        );

        schedule.setScheduleType(ScheduleType.ONE_TIME);
        schedule.setIntervalSeconds(null);
        schedule.setStartAt(Instant.now().minusSeconds(3600));
        schedule.setMaxRuns(1L);

        scheduleRepository.saveAndFlush(schedule);

        transition(
                owner, schedule, "resume",
                schedule.getVersion()
        )
                .andExpect(status().isConflict())
                .andExpect(jsonPath("$.errorCode")
                        .value("NO_FUTURE_OCCURRENCE"));
    }

    @Test
    void shouldPauseResumeAndCancelSchedule()
            throws Exception {

        AppUser owner = user(UserRole.OPERATOR);

        JobSchedule schedule = schedule(
                job(owner, JobStatus.ACTIVE),
                ScheduleStatus.ACTIVE
        );

        long version = schedule.getVersion();

        transition(owner, schedule, "pause", version)
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("PAUSED"))
                .andExpect(jsonPath("$.nextRunAt").isEmpty());

        transition(owner, schedule, "resume", version + 1)
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("ACTIVE"));

        transition(owner, schedule, "cancel", version + 2)
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("CANCELLED"))
                .andExpect(jsonPath("$.nextRunAt").isEmpty())
                .andExpect(jsonPath("$.version").value(version + 3));
    }

    @Test
    void shouldRejectTerminalScheduleTransitions()
            throws Exception {

        AppUser owner = user(UserRole.OPERATOR);
        Job job = job(owner, JobStatus.ACTIVE);

        for (ScheduleStatus status : new ScheduleStatus[]{
                ScheduleStatus.CANCELLED,
                ScheduleStatus.COMPLETED
        }) {

            JobSchedule schedule = schedule(job, status);

            for (String action : new String[]{
                    "pause", "resume", "cancel"
            }) {

                transition(
                        owner, schedule, action,
                        schedule.getVersion()
                ).andExpect(status().isConflict());
            }
        }
    }

    @Test
    void shouldFilterAndPaginateSchedulesByJob()
            throws Exception {

        AppUser owner = user(UserRole.OPERATOR);

        Job first = job(owner, JobStatus.ACTIVE);
        Job second = job(owner, JobStatus.ACTIVE);

        schedule(first, ScheduleStatus.PAUSED);

        JobSchedule active = schedule(
                first, ScheduleStatus.ACTIVE
        );

        schedule(second, ScheduleStatus.ACTIVE);

        String token = jwtService
                .issueAccessToken(owner)
                .getTokenValue();

        mockMvc.perform(
                get("/api/jobs/{id}/schedules", first.getId())
                        .header("Authorization", "Bearer " + token)
                        .param("status", "ACTIVE")
                        .param("page", "0")
                        .param("size", "1")
        )
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.totalElements").value(1))
                .andExpect(jsonPath("$.content[0].id")
                        .value(active.getId()));
    }

    @Test
    void shouldRejectArchivedJobScheduleCreation()
            throws Exception {

        AppUser owner = user(UserRole.OPERATOR);

        Job job = job(owner, JobStatus.ARCHIVED);

        create(owner, job, configuration(future, 60))
                .andExpect(status().isConflict())
                .andExpect(jsonPath("$.errorCode")
                        .value("INVALID_JOB_STATUS"));
    }

    @Test
    void shouldPersistScheduleMutationAudits()
            throws Exception {

        AppUser owner = user(UserRole.OPERATOR);

        Job job = job(owner, JobStatus.ACTIVE);

        create(owner, job, configuration(future, 60))
                .andExpect(status().isCreated());

        JobSchedule schedule = scheduleRepository
                .findByJobId(
                        job.getId(),
                        org.springframework.data.domain
                                .PageRequest.of(0, 1)
                )
                .getContent()
                .getFirst();

        transition(
                owner, schedule, "resume",
                schedule.getVersion()
        ).andExpect(status().isOk());

        entityManager.flush();

        Long count = jdbcTemplate.queryForObject(
                """
                SELECT COUNT(*)
                FROM audit_logs
                WHERE resource_type = 'SCHEDULE'
                  AND resource_id = ?
                  AND actor_user_id = ?
                  AND outcome = 'SUCCESS'
                  AND action IN (
                      'SCHEDULE_CREATED',
                      'SCHEDULE_RESUMED'
                  )
                """,
                Long.class,
                schedule.getId().toString(),
                owner.getId()
        );

        assertEquals(2L, count);
    }
}
