package com.taskmesh.backend.integration;

import com.taskmesh.backend.entity.*;
import com.taskmesh.backend.repository.*;
import com.taskmesh.backend.security.JwtService;
import com.taskmesh.common.domain.*;

import jakarta.persistence.EntityManager;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.data.domain.PageRequest;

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
class ExecutionManagementIntegrationTest {

    @Autowired
    private WebApplicationContext applicationContext;

    @Autowired
    private AppUserRepository userRepository;

    @Autowired
    private JobRepository jobRepository;

    @Autowired
    private JobExecutionRepository executionRepository;

    @Autowired
    private JwtService jwtService;

    @Autowired
    private JdbcTemplate jdbcTemplate;

    @Autowired
    private EntityManager entityManager;

    private MockMvc mockMvc;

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

        mockMvc = MockMvcBuilders
                .webAppContextSetup(applicationContext)
                .apply(springSecurity())
                .build();

        owner = user(UserRole.OPERATOR);
    }

    private AppUser user(UserRole role) {

        AppUser user = new AppUser();

        user.setEmail(
                UUID.randomUUID() + "@taskmesh.test"
        );

        user.setFullName("Execution Management Test");
        user.setPasswordHash("test-only-password-hash");
        user.setRole(role);
        user.setEnabled(true);

        return userRepository.saveAndFlush(user);
    }

    private Job job(JobStatus status) {

        Job job = new Job();

        job.setCreatedBy(owner.getId());
        job.setName("Execution Management Test Job");
        job.setJobType(JobType.SIMULATION);
        job.setStatus(status);
        job.setPriority(JobPriority.HIGH);

        job.setPayload(Map.of("durationMs", 500));

        job.setTimeoutSeconds(120);
        job.setMaxRetries(2);
        job.setRetryDelaySeconds(15);

        return jobRepository.saveAndFlush(job);
    }

    private JobExecution execution(
            Job job,
            ExecutionStatus status
    ) {

        JobExecution execution = new JobExecution();

        execution.setJobId(job.getId());
        execution.setTriggeredBy(owner.getId());
        execution.setTriggerType(TriggerType.MANUAL);

        execution.setJobType(job.getJobType());
        execution.setPriority(job.getPriority());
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

        Instant now = Instant.now()
                .truncatedTo(ChronoUnit.MICROS);

        execution.setScheduledAt(now);
        execution.setAvailableAt(now);

        if (status == ExecutionStatus.QUEUED) {

            execution.transitionTo(
                    ExecutionStatus.QUEUED
            );

            execution.setQueuedAt(now);

        } else if (status == ExecutionStatus.CANCELLED) {

            execution.transitionTo(
                    ExecutionStatus.CANCELLED
            );

            execution.setCompletedAt(now);

        } else {

            assertEquals(
                    ExecutionStatus.SCHEDULED,
                    status
            );
        }

        return executionRepository.saveAndFlush(execution);
    }

    private ResultActions call(
            AppUser actor,
            HttpMethod method,
            String path,
            String body
    ) throws Exception {

        var request = request(method, path);

        if (actor != null) {

            request.header(
                    "Authorization",
                    "Bearer " + jwtService
                            .issueAccessToken(actor)
                            .getTokenValue()
            );
        }

        if (body != null) {

            request.contentType(
                    MediaType.APPLICATION_JSON
            );

            request.content(body);
        }

        return mockMvc.perform(request);
    }

    private ResultActions trigger(
            AppUser actor,
            Job job
    ) throws Exception {

        return call(
                actor,
                HttpMethod.POST,
                "/api/jobs/" + job.getId() + "/executions",
                null
        );
    }

    private ResultActions retrieve(
            AppUser actor,
            JobExecution execution
    ) throws Exception {

        return call(
                actor,
                HttpMethod.GET,
                "/api/executions/"
                        + execution.getExecutionId(),
                null
        );
    }


    private ResultActions manualRetry(
            AppUser actor,
            JobExecution execution,
            long version
    ) throws Exception {

        return call(
                actor,
                HttpMethod.POST,
                "/api/executions/"
                        + execution.getExecutionId()
                        + "/retry",
                """
                {"expectedVersion": %d}
                """.formatted(version)
        );
    }

    private JobExecution manualRetryFixture(
            ExecutionStatus status
    ) {

        JobExecution execution =
                immediateCancellationFixture(status);

        execution.setResultPayload(null);

        execution.setErrorMessage(
                status == ExecutionStatus.TIMED_OUT

                        ? "TIMED_OUT: Controlled timeout"

                        : "TRANSIENT_FAILURE: Controlled failure"
        );

        if (status == ExecutionStatus.RETRY_SCHEDULED) {

            execution.setAvailableAt(
                    execution.getNextRetryAt()
            );
        }

        return executionRepository.saveAndFlush(
                execution
        );
    }

    private String manualRetryRow(
            JobExecution execution
    ) {

        entityManager.flush();

        return jdbcTemplate.queryForObject(
                """
                SELECT to_jsonb(e)::text
                FROM job_executions e
                WHERE id = ?
                """,
                String.class,
                execution.getId()
        );
    }

    private long manualRetryUserAuditCount(
            JobExecution execution,
            AppUser actor
    ) {

        entityManager.flush();

        return jdbcTemplate.queryForObject(
                """
                SELECT COUNT(*)
                FROM audit_logs
                WHERE resource_type = 'EXECUTION'
                  AND resource_id = ?
                  AND action = 'EXECUTION_MANUAL_RETRY'
                  AND actor_type = 'USER'
                  AND actor_user_id = ?
                  AND outcome = 'SUCCESS'
                """,
                Long.class,
                execution.getExecutionId().toString(),
                actor.getId()
        );
    }

    private long manualRetryLifecycleCount(
            JobExecution execution
    ) {

        entityManager.flush();

        return jdbcTemplate.queryForObject(
                """
                SELECT COUNT(*)
                FROM outbox_events
                WHERE aggregate_type = 'EXECUTION'
                  AND aggregate_id::text = ?
                  AND event_type =
                      'EXECUTION_RETRY_SCHEDULED'
                """,
                Long.class,
                execution.getExecutionId().toString()
        );
    }

    private void assertManualRetryRejectedWithoutMutation(
            JobExecution execution,
            String before
    ) {

        assertEquals(
                before,
                manualRetryRow(execution)
        );

        assertEquals(
                0L,
                manualRetryUserAuditCount(
                        execution,
                        owner
                )
        );

        assertEquals(
                0L,
                manualRetryLifecycleCount(execution)
        );
    }

    private void assertManualRetryScheduled(
            AppUser actor,
            JobExecution execution
    ) throws Exception {

        long version = execution.getVersion();

        UUID executionId = execution.getExecutionId();

        String error = execution.getErrorMessage();

        Instant startedAt = execution.getStartedAt();

        int attempts = execution.getAttemptCount();

        int maxRetries = execution.getMaxRetries();

        manualRetry(actor, execution, version)

                .andExpect(status().isOk())

                .andExpect(
                        jsonPath("$.executionId")
                                .value(executionId.toString())
                )

                .andExpect(
                        jsonPath("$.status")
                                .value("RETRY_SCHEDULED")
                )

                .andExpect(
                        jsonPath("$.version")
                                .value(version + 1)
                )

                .andExpect(
                        jsonPath("$.attemptCount")
                                .value(attempts)
                )

                .andExpect(
                        jsonPath("$.maxRetries")
                                .value(maxRetries)
                )

                .andExpect(
                        jsonPath("$.nextRetryAt")
                                .isNotEmpty()
                );

        entityManager.flush();
        entityManager.clear();

        JobExecution saved =
                executionRepository.findByExecutionId(
                        executionId
                ).orElseThrow();

        assertEquals(
                ExecutionStatus.RETRY_SCHEDULED,
                saved.getStatus()
        );

        assertEquals(
                version + 1,
                saved.getVersion()
        );

        assertEquals(attempts, saved.getAttemptCount());
        assertEquals(maxRetries, saved.getMaxRetries());
        assertEquals(error, saved.getErrorMessage());
        assertEquals(startedAt, saved.getStartedAt());

        assertEquals(
                ExecutionEngine.LOCAL,
                saved.getExecutionEngine()
        );

        assertEquals(
                saved.getAvailableAt(),
                saved.getNextRetryAt()
        );

        assertEquals(
                1L,
                manualRetryUserAuditCount(
                        saved,
                        actor
                )
        );

        assertEquals(
                1L,
                manualRetryLifecycleCount(saved)
        );

        assertEquals(
                1L,
                executionRepository.countByJobId(
                        saved.getJobId()
                )
        );

        assertEquals(
                0L,
                jdbcTemplate.queryForObject(
                        """
                        SELECT COUNT(*)
                        FROM execution_attempts
                        WHERE execution_id = ?
                        """,
                        Long.class,
                        saved.getId()
                )
        );

        assertEquals(
                0L,
                jdbcTemplate.queryForObject(
                        """
                        SELECT COUNT(*)
                        FROM execution_leases
                        WHERE execution_id = ?
                        """,
                        Long.class,
                        saved.getId()
                )
        );

        String after = manualRetryRow(saved);

        // Repeat the original optimistic command.

        manualRetry(actor, saved, version)

                .andExpect(status().isConflict())

                .andExpect(
                        jsonPath("$.errorCode")
                                .value(
                                    "EXECUTION_VERSION_CONFLICT"
                                )
                );

        assertEquals(
                after,
                manualRetryRow(saved)
        );

        assertEquals(
                1L,
                manualRetryUserAuditCount(
                        saved,
                        actor
                )
        );

        assertEquals(
                1L,
                manualRetryLifecycleCount(saved)
        );
    }

    @Test
    void shouldRequireAuthenticationForManualRetry()
            throws Exception {

        var execution =
                manualRetryFixture(ExecutionStatus.FAILED);

        String before = manualRetryRow(execution);

        manualRetry(
                null,
                execution,
                execution.getVersion()
        ).andExpect(status().isUnauthorized());

        assertManualRetryRejectedWithoutMutation(
                execution,
                before
        );
    }

    @Test
    void shouldRejectViewerManualRetry()
            throws Exception {

        var execution =
                manualRetryFixture(ExecutionStatus.FAILED);

        String before = manualRetryRow(execution);

        manualRetry(
                user(UserRole.VIEWER),
                execution,
                execution.getVersion()
        ).andExpect(status().isForbidden());

        assertManualRetryRejectedWithoutMutation(
                execution,
                before
        );
    }

    @Test
    void shouldRejectForeignOperatorManualRetry()
            throws Exception {

        var execution =
                manualRetryFixture(ExecutionStatus.FAILED);

        String before = manualRetryRow(execution);

        manualRetry(
                user(UserRole.OPERATOR),
                execution,
                execution.getVersion()
        )

                .andExpect(status().isNotFound())

                .andExpect(
                        jsonPath("$.errorCode")
                                .value("EXECUTION_NOT_FOUND")
                );

        assertManualRetryRejectedWithoutMutation(
                execution,
                before
        );
    }

    @Test
    void shouldScheduleManualRetryForOwner()
            throws Exception {

        assertManualRetryScheduled(
                owner,
                manualRetryFixture(
                        ExecutionStatus.FAILED
                )
        );
    }

    @Test
    void shouldScheduleManualRetryForAdministrator()
            throws Exception {

        assertManualRetryScheduled(
                user(UserRole.ADMIN),
                manualRetryFixture(
                        ExecutionStatus.TIMED_OUT
                )
        );
    }

    @Test
    void shouldRejectInvalidManualRetryRequestBodies()
            throws Exception {

        var execution =
                manualRetryFixture(ExecutionStatus.FAILED);

        String before = manualRetryRow(execution);

        for (String body : new String[]{
                "{}",
                "{\"expectedVersion\":null}",
                "{\"expectedVersion\":-1}"
        }) {

            call(
                    owner,
                    HttpMethod.POST,
                    "/api/executions/"
                            + execution.getExecutionId()
                            + "/retry",
                    body
            ).andExpect(status().isBadRequest());
        }

        assertManualRetryRejectedWithoutMutation(
                execution,
                before
        );
    }

    @Test
    void shouldRejectStaleManualRetryVersion()
            throws Exception {

        var execution =
                manualRetryFixture(ExecutionStatus.FAILED);

        String before = manualRetryRow(execution);

        manualRetry(
                owner,
                execution,
                execution.getVersion() + 1
        )

                .andExpect(status().isConflict())

                .andExpect(
                        jsonPath("$.errorCode")
                                .value(
                                    "EXECUTION_VERSION_CONFLICT"
                                )
                );

        assertManualRetryRejectedWithoutMutation(
                execution,
                before
        );
    }

    @Test
    void shouldRejectManualRetryForInactiveParentJob()
            throws Exception {

        var execution =
                manualRetryFixture(ExecutionStatus.FAILED);

        var parent =
                jobRepository.findById(
                        execution.getJobId()
                ).orElseThrow();

        parent.setStatus(JobStatus.PAUSED);

        jobRepository.saveAndFlush(parent);

        String before = manualRetryRow(execution);

        manualRetry(
                owner,
                execution,
                execution.getVersion()
        )

                .andExpect(status().isConflict())

                .andExpect(
                        jsonPath("$.errorCode")
                                .value("INVALID_JOB_STATUS")
                );

        assertManualRetryRejectedWithoutMutation(
                execution,
                before
        );
    }

    @Test
    void shouldRejectManualRetryForUnsupportedStates()
            throws Exception {

        for (var state : new ExecutionStatus[]{
                ExecutionStatus.SCHEDULED,
                ExecutionStatus.QUEUED,
                ExecutionStatus.CANCELLED
        }) {

            var execution = execution(
                    job(JobStatus.ACTIVE),
                    state
            );

            String before = manualRetryRow(execution);

            manualRetry(
                    owner,
                    execution,
                    execution.getVersion()
            )

                    .andExpect(status().isConflict())

                    .andExpect(
                            jsonPath("$.errorCode")
                                    .value(
                                        "INVALID_EXECUTION_TRANSITION"
                                    )
                    );

            assertManualRetryRejectedWithoutMutation(
                    execution,
                    before
            );
        }
    }

    @Test
    void shouldRejectManualRetryBeforeDueTime()
            throws Exception {

        var execution = manualRetryFixture(
                ExecutionStatus.RETRY_SCHEDULED
        );

        assertTrue(
                execution.getNextRetryAt()
                        .isAfter(Instant.now())
        );

        String before = manualRetryRow(execution);

        manualRetry(
                owner,
                execution,
                execution.getVersion()
        )

                .andExpect(status().isConflict())

                .andExpect(
                        jsonPath("$.errorCode")
                                .value("EXECUTION_RETRY_NOT_DUE")
                );

        assertManualRetryRejectedWithoutMutation(
                execution,
                before
        );
    }



    private String adminCancellationItem(
            JobExecution execution,
            long version
    ) {

        return """
                {
                    "executionId": "%s",
                    "expectedVersion": %d
                }
                """.formatted(
                        execution.getExecutionId(),
                        version
                );
    }

    private String adminCancellationItem(
            JobExecution execution
    ) {

        return adminCancellationItem(
                execution,
                execution.getVersion()
        );
    }

    private String adminCancellationBody(
            String... items
    ) {

        return """
                {"executions": [%s]}
                """.formatted(
                        String.join(",", items)
                );
    }

    private ResultActions adminCancelBatch(
            AppUser actor,
            Job parent,
            String body
    ) throws Exception {

        return call(
                actor,
                HttpMethod.POST,
                "/api/admin/jobs/"
                        + parent.getId()
                        + "/executions/cancel",
                body
        );
    }

    private void assertAdminCancelledExecution(
            AppUser admin,
            JobExecution execution,
            long previousVersion,
            ExecutionStatus expectedStatus
    ) {

        entityManager.flush();

        var saved = executionRepository
                .findByExecutionId(
                        execution.getExecutionId()
                ).orElseThrow();

        assertEquals(
                expectedStatus,
                saved.getStatus()
        );

        assertEquals(
                previousVersion + 1,
                saved.getVersion().longValue()
        );

        assertNotNull(
                saved.getCancellationRequestedAt()
        );

        String action =
                expectedStatus
                    == ExecutionStatus.CANCEL_REQUESTED

                ? "EXECUTION_CANCEL_REQUESTED"

                : "EXECUTION_CANCELLED";

        if (expectedStatus
                == ExecutionStatus.CANCEL_REQUESTED) {

            assertNull(saved.getCompletedAt());

            assertEquals(
                    1,
                    saved.getAttemptCount()
            );

            assertEquals(
                    ExecutionEngine.LOCAL,
                    saved.getExecutionEngine()
            );

        } else {

            assertNotNull(saved.getCompletedAt());

            assertNull(saved.getNextRetryAt());

            assertNull(saved.getResultPayload());
        }

        assertEquals(
                1L,

                jdbcTemplate.queryForObject(
                        """
                        SELECT COUNT(*)
                        FROM audit_logs
                        WHERE resource_type = 'EXECUTION'
                          AND resource_id = ?
                          AND actor_user_id = ?
                          AND actor_type = 'USER'
                          AND action = ?
                          AND outcome = 'SUCCESS'
                        """,
                        Long.class,
                        execution.getExecutionId().toString(),
                        admin.getId(),
                        action
                )
        );

        assertEquals(
                1L,

                jdbcTemplate.queryForObject(
                        """
                        SELECT COUNT(*)
                        FROM outbox_events
                        WHERE aggregate_type = 'EXECUTION'
                          AND aggregate_id::text = ?
                          AND event_type = ?
                        """,
                        Long.class,
                        execution.getExecutionId().toString(),
                        action
                )
        );
    }

    private void assertBatchMemberUnchanged(
            JobExecution execution,
            String before
    ) {

        assertEquals(
                before,
                manualRetryRow(execution)
        );

        assertEquals(
                0L,

                jdbcTemplate.queryForObject(
                        """
                        SELECT COUNT(*)
                        FROM audit_logs
                        WHERE resource_type = 'EXECUTION'
                          AND resource_id = ?
                          AND action IN (
                              'EXECUTION_CANCELLED',
                              'EXECUTION_CANCEL_REQUESTED'
                          )
                        """,
                        Long.class,
                        execution.getExecutionId().toString()
                )
        );

        assertEquals(
                0L,

                jdbcTemplate.queryForObject(
                        """
                        SELECT COUNT(*)
                        FROM outbox_events
                        WHERE aggregate_type = 'EXECUTION'
                          AND aggregate_id::text = ?
                          AND event_type IN (
                              'EXECUTION_CANCELLED',
                              'EXECUTION_CANCEL_REQUESTED'
                          )
                        """,
                        Long.class,
                        execution.getExecutionId().toString()
                )
        );
    }

    @Test
    void shouldRestrictBatchCancellationToAdministrators()
            throws Exception {

        var parent = job(JobStatus.ACTIVE);

        var execution = execution(
                parent,
                ExecutionStatus.QUEUED
        );

        String before = manualRetryRow(execution);

        String body = adminCancellationBody(
                adminCancellationItem(execution)
        );

        adminCancelBatch(null, parent, body)
                .andExpect(status().isUnauthorized());

        adminCancelBatch(owner, parent, body)
                .andExpect(status().isForbidden());

        adminCancelBatch(
                user(UserRole.VIEWER),
                parent,
                body
        ).andExpect(status().isForbidden());

        assertBatchMemberUnchanged(
                execution,
                before
        );
    }

    @Test
    void shouldCancelAdministrativeBatchForArchivedJob()
            throws Exception {

        var admin = user(UserRole.ADMIN);

        var parent = job(JobStatus.ARCHIVED);

        var scheduled = execution(
                parent,
                ExecutionStatus.SCHEDULED
        );

        var queued = execution(
                parent,
                ExecutionStatus.QUEUED
        );

        long scheduledVersion =
                scheduled.getVersion();

        long queuedVersion =
                queued.getVersion();

        adminCancelBatch(
                admin,
                parent,

                adminCancellationBody(
                        adminCancellationItem(queued),
                        adminCancellationItem(scheduled)
                )
        )

                .andExpect(status().isOk())

                .andExpect(
                        jsonPath("$.jobId")
                                .value(parent.getId())
                )

                .andExpect(
                        jsonPath("$.executions.length()")
                                .value(2)
                );

        assertAdminCancelledExecution(
                admin,
                scheduled,
                scheduledVersion,
                ExecutionStatus.CANCELLED
        );

        assertAdminCancelledExecution(
                admin,
                queued,
                queuedVersion,
                ExecutionStatus.CANCELLED
        );

        assertEquals(
                2L,
                executionRepository.countByJobId(
                        parent.getId()
                )
        );
    }

    @Test
    void shouldPreserveRunningOwnershipDuringBatchCancellation()
            throws Exception {

        var admin = user(UserRole.ADMIN);

        var parent = job(JobStatus.ACTIVE);

        var running = execution(
                parent,
                ExecutionStatus.QUEUED
        );

        running.transitionTo(
                ExecutionStatus.RUNNING
        );

        running.setExecutionEngine(
                ExecutionEngine.LOCAL
        );

        running.setAttemptCount(1);

        running.setStartedAt(
                Instant.now()
                        .truncatedTo(ChronoUnit.MICROS)
        );

        executionRepository.saveAndFlush(running);

        var queued = execution(
                parent,
                ExecutionStatus.QUEUED
        );

        long runningVersion =
                running.getVersion();

        long queuedVersion =
                queued.getVersion();

        Instant startedAt =
                running.getStartedAt();

        adminCancelBatch(
                admin,
                parent,

                adminCancellationBody(
                        adminCancellationItem(running),
                        adminCancellationItem(queued)
                )
        )

                .andExpect(status().isOk())

                .andExpect(
                        jsonPath("$.executions.length()")
                                .value(2)
                );

        assertAdminCancelledExecution(
                admin,
                running,
                runningVersion,
                ExecutionStatus.CANCEL_REQUESTED
        );

        assertAdminCancelledExecution(
                admin,
                queued,
                queuedVersion,
                ExecutionStatus.CANCELLED
        );

        assertEquals(
                startedAt,
                running.getStartedAt()
        );
    }

    @Test
    void shouldRejectEntireBatchWhenOneVersionIsStale()
            throws Exception {

        var parent = job(JobStatus.ACTIVE);

        var first = execution(
                parent,
                ExecutionStatus.QUEUED
        );

        var second = execution(
                parent,
                ExecutionStatus.SCHEDULED
        );

        String firstBefore = manualRetryRow(first);

        String secondBefore = manualRetryRow(second);

        adminCancelBatch(
                user(UserRole.ADMIN),
                parent,

                adminCancellationBody(
                        adminCancellationItem(first),

                        adminCancellationItem(
                                second,
                                second.getVersion() + 1
                        )
                )
        )

                .andExpect(status().isConflict())

                .andExpect(
                        jsonPath("$.errorCode")
                                .value("EXECUTION_VERSION_CONFLICT")
                );

        assertBatchMemberUnchanged(first, firstBefore);

        assertBatchMemberUnchanged(second, secondBefore);
    }

    @Test
    void shouldRejectEntireBatchContainingForeignJobExecution()
            throws Exception {

        var parent = job(JobStatus.ACTIVE);

        var first = execution(
                parent,
                ExecutionStatus.QUEUED
        );

        var foreign = execution(
                job(JobStatus.ACTIVE),
                ExecutionStatus.QUEUED
        );

        String firstBefore = manualRetryRow(first);

        String foreignBefore = manualRetryRow(foreign);

        adminCancelBatch(
                user(UserRole.ADMIN),
                parent,

                adminCancellationBody(
                        adminCancellationItem(first),
                        adminCancellationItem(foreign)
                )
        )

                .andExpect(status().isNotFound())

                .andExpect(
                        jsonPath("$.errorCode")
                                .value("EXECUTION_NOT_FOUND")
                );

        assertBatchMemberUnchanged(first, firstBefore);

        assertBatchMemberUnchanged(foreign, foreignBefore);
    }

    @Test
    void shouldRejectMalformedAdministrativeCancellationBatches()
            throws Exception {

        var admin = user(UserRole.ADMIN);

        var parent = job(JobStatus.ACTIVE);

        var execution = execution(
                parent,
                ExecutionStatus.QUEUED
        );

        String before = manualRetryRow(execution);

        String valid = adminCancellationItem(execution);

        String oversized = adminCancellationBody(
                java.util.stream.IntStream.range(0, 51)
                        .mapToObj(index -> """
                                {
                                    "executionId": "%s",
                                    "expectedVersion": 0
                                }
                                """.formatted(UUID.randomUUID()))
                        .toArray(String[]::new)
        );

        for (String body : new String[]{
                "{}",
                "{\"executions\":null}",
                "{\"executions\":[]}",
                "{\"executions\":[null]}",
                "{\"executions\":[{}]}",
                adminCancellationBody(valid, valid),
                adminCancellationBody(
                        adminCancellationItem(execution, -1)
                ),
                """
                {
                    "executions": [
                        {
                            "executionId":
                                "00000000-0000-0000-0000-000000000000",
                            "expectedVersion": 0
                        }
                    ]
                }
                """,
                oversized
        }) {

            adminCancelBatch(admin, parent, body)
                    .andExpect(status().isBadRequest());
        }

        assertBatchMemberUnchanged(
                execution,
                before
        );
    }

    @Test
    void shouldRejectEntireBatchContainingTerminalExecution()
            throws Exception {

        var parent = job(JobStatus.ACTIVE);

        var queued = execution(
                parent,
                ExecutionStatus.QUEUED
        );

        var terminal = execution(
                parent,
                ExecutionStatus.CANCELLED
        );

        String queuedBefore = manualRetryRow(queued);

        String terminalBefore = manualRetryRow(terminal);

        adminCancelBatch(
                user(UserRole.ADMIN),
                parent,

                adminCancellationBody(
                        adminCancellationItem(queued),
                        adminCancellationItem(terminal)
                )
        )

                .andExpect(status().isConflict())

                .andExpect(
                        jsonPath("$.errorCode")
                                .value("INVALID_EXECUTION_TRANSITION")
                );

        assertBatchMemberUnchanged(queued, queuedBefore);

        assertBatchMemberUnchanged(terminal, terminalBefore);
    }

    @Test
    void shouldRejectBatchContainingUnknownExecution()
            throws Exception {

        var parent = job(JobStatus.ACTIVE);

        var execution = execution(
                parent,
                ExecutionStatus.QUEUED
        );

        String before = manualRetryRow(execution);

        String missing = """
                {
                    "executionId": "%s",
                    "expectedVersion": 0
                }
                """.formatted(UUID.randomUUID());

        adminCancelBatch(
                user(UserRole.ADMIN),
                parent,

                adminCancellationBody(
                        adminCancellationItem(execution),
                        missing
                )
        )

                .andExpect(status().isNotFound())

                .andExpect(
                        jsonPath("$.errorCode")
                                .value("EXECUTION_NOT_FOUND")
                );

        assertBatchMemberUnchanged(
                execution,
                before
        );
    }


    private ResultActions cancel(
            AppUser actor,
            JobExecution execution,
            long version
    ) throws Exception {

        return call(
                actor,
                HttpMethod.POST,
                "/api/executions/"
                        + execution.getExecutionId()
                        + "/cancel",
                """
                {"expectedVersion": %d}
                """.formatted(version)
        );
    }

    @Test
    void shouldTriggerManualExecutionWithConfigurationSnapshot()
            throws Exception {

        Job job = job(JobStatus.ACTIVE);

        trigger(owner, job)
                .andExpect(status().isCreated())
                .andExpect(jsonPath("$.executionId").isNotEmpty())
                .andExpect(jsonPath("$.triggerType").value("MANUAL"))
                .andExpect(jsonPath("$.status").value("SCHEDULED"))
                .andExpect(jsonPath("$.triggeredBy").value(owner.getId()))
                .andExpect(jsonPath("$.scheduleId").isEmpty())
                .andExpect(jsonPath("$.priority").value("HIGH"))
                .andExpect(jsonPath("$.payload.durationMs").value(500))
                .andExpect(jsonPath("$.timeoutSeconds").value(120))
                .andExpect(jsonPath("$.maxRetries").value(2))
                .andExpect(jsonPath("$.retryDelaySeconds").value(15))
                .andExpect(jsonPath("$.attemptCount").value(0));

        entityManager.flush();
        entityManager.clear();

        var persisted = executionRepository
                .findByJobId(
                        job.getId(),
                        PageRequest.of(0, 1)
                )
                .getContent()
                .getFirst();

        assertEquals(
                TriggerType.MANUAL,
                persisted.getTriggerType()
        );

        assertEquals(
                persisted.getScheduledAt(),
                persisted.getAvailableAt()
        );

        assertEquals(
                1L,
                executionRepository.countByJobId(job.getId())
        );

        Long audits = jdbcTemplate.queryForObject(
                """
                SELECT COUNT(*)
                FROM audit_logs
                WHERE actor_user_id = ?
                  AND action = 'EXECUTION_CREATED'
                  AND resource_type = 'EXECUTION'
                  AND resource_id = ?
                  AND outcome = 'SUCCESS'
                """,
                Long.class,
                owner.getId(),
                persisted.getExecutionId().toString()
        );

        assertEquals(1L, audits);
    }

    @Test
    void shouldRejectManualTriggerForInactiveJobs()
            throws Exception {

        for (JobStatus state : new JobStatus[]{
                JobStatus.DRAFT,
                JobStatus.PAUSED,
                JobStatus.ARCHIVED
        }) {

            Job job = job(state);

            trigger(owner, job)
                    .andExpect(status().isConflict())
                    .andExpect(jsonPath("$.errorCode")
                            .value("INVALID_JOB_STATUS"));

            assertEquals(
                    0L,
                    executionRepository.countByJobId(
                            job.getId()
                    )
            );
        }
    }

    @Test
    void shouldRetrieveOwnedExecutionByPublicUuid()
            throws Exception {

        Job job = job(JobStatus.ACTIVE);

        JobExecution execution = execution(
                job, ExecutionStatus.SCHEDULED
        );

        retrieve(owner, execution)
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.executionId")
                        .value(execution.getExecutionId().toString()))
                .andExpect(jsonPath("$.jobId")
                        .value(job.getId()));

        job.setStatus(JobStatus.ARCHIVED);
        jobRepository.saveAndFlush(job);

        retrieve(owner, execution)
                .andExpect(status().isOk());
    }

    @Test
    void shouldHideExecutionsFromOtherOperators()
            throws Exception {

        AppUser other = user(UserRole.OPERATOR);

        Job job = job(JobStatus.ACTIVE);

        JobExecution execution = execution(
                job, ExecutionStatus.SCHEDULED
        );

        trigger(other, job)
                .andExpect(status().isNotFound());

        retrieve(other, execution)
                .andExpect(status().isNotFound());

        cancel(other, execution, execution.getVersion())
                .andExpect(status().isNotFound());

        call(
                other,
                HttpMethod.GET,
                "/api/jobs/" + job.getId() + "/executions",
                null
        ).andExpect(status().isNotFound());
    }

    @Test
    void shouldAllowAdministratorToManageOtherUsersExecutions()
            throws Exception {

        AppUser admin = user(UserRole.ADMIN);

        Job job = job(JobStatus.ACTIVE);

        trigger(admin, job)
                .andExpect(status().isCreated())
                .andExpect(jsonPath("$.triggeredBy")
                        .value(admin.getId()));

        JobExecution execution = executionRepository
                .findByJobId(
                        job.getId(),
                        PageRequest.of(0, 1)
                )
                .getContent()
                .getFirst();

        retrieve(admin, execution)
                .andExpect(status().isOk());

        cancel(admin, execution, execution.getVersion())
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status")
                        .value("CANCELLED"));
    }

    @Test
    void shouldRestrictViewerToReadOnlyAccess()
            throws Exception {

        Job job = job(JobStatus.ACTIVE);

        JobExecution execution = execution(
                job, ExecutionStatus.SCHEDULED
        );

        owner.setRole(UserRole.VIEWER);
        userRepository.saveAndFlush(owner);

        retrieve(owner, execution)
                .andExpect(status().isOk());

        trigger(owner, job)
                .andExpect(status().isForbidden());

        cancel(owner, execution, execution.getVersion())
                .andExpect(status().isForbidden());
    }

    @Test
    void shouldFilterAndPaginateExecutions()
            throws Exception {

        Job job = job(JobStatus.ACTIVE);

        execution(job, ExecutionStatus.SCHEDULED);

        JobExecution queued = execution(
                job, ExecutionStatus.QUEUED
        );

        execution(
                job(JobStatus.ACTIVE),
                ExecutionStatus.QUEUED
        );

        mockMvc.perform(
                get("/api/jobs/{id}/executions", job.getId())
                        .header(
                                "Authorization",
                                "Bearer " + jwtService
                                        .issueAccessToken(owner)
                                        .getTokenValue()
                        )
                        .param("status", "QUEUED")
                        .param("size", "1")
        )
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.totalElements").value(1))
                .andExpect(jsonPath("$.totalPages").value(1))
                .andExpect(jsonPath("$.content[0].executionId")
                        .value(queued.getExecutionId().toString()));
    }

    @Test
    void shouldRejectInvalidQueryParameters()
            throws Exception {

        Job job = job(JobStatus.ACTIVE);

        String token = jwtService
                .issueAccessToken(owner)
                .getTokenValue();

        for (String[] parameter : new String[][]{
                {"page", "-1"},
                {"size", "101"},
                {"status", "INVALID"},
                {"page", "invalid"}
        }) {

            mockMvc.perform(
                    get("/api/jobs/{id}/executions", job.getId())
                            .header(
                                    "Authorization",
                                    "Bearer " + token
                            )
                            .param(
                                    parameter[0],
                                    parameter[1]
                            )
            )
                    .andExpect(status().isBadRequest())
                    .andExpect(jsonPath("$.errorCode")
                            .value("INVALID_EXECUTION_QUERY"));
        }

        call(
                owner,
                HttpMethod.GET,
                "/api/executions/not-a-uuid",
                null
        )
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.errorCode")
                        .value("INVALID_EXECUTION_QUERY"));
    }

    @Test
    void shouldRejectUnauthenticatedExecutionRequests()
            throws Exception {

        Job job = job(JobStatus.ACTIVE);

        JobExecution execution = execution(
                job, ExecutionStatus.SCHEDULED
        );

        trigger(null, job)
                .andExpect(status().isUnauthorized());

        retrieve(null, execution)
                .andExpect(status().isUnauthorized());

        cancel(null, execution, execution.getVersion())
                .andExpect(status().isUnauthorized());
    }

    @Test
    void shouldCancelScheduledExecutionAndPersistAudit()
            throws Exception {

        JobExecution execution = execution(
                job(JobStatus.ACTIVE),
                ExecutionStatus.SCHEDULED
        );

        long version = execution.getVersion();

        cancel(owner, execution, version)
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("CANCELLED"))
                .andExpect(jsonPath("$.completedAt").isNotEmpty())
                .andExpect(jsonPath("$.cancellationRequestedAt").isNotEmpty())
                .andExpect(jsonPath("$.version").value(version + 1));

        entityManager.flush();
        entityManager.clear();

        JobExecution persisted = executionRepository
                .findByExecutionId(
                        execution.getExecutionId()
                )
                .orElseThrow();

        assertEquals(
                ExecutionStatus.CANCELLED,
                persisted.getStatus()
        );

        Long audits = jdbcTemplate.queryForObject(
                """
                SELECT COUNT(*)
                FROM audit_logs
                WHERE actor_user_id = ?
                  AND action = 'EXECUTION_CANCELLED'
                  AND resource_type = 'EXECUTION'
                  AND resource_id = ?
                  AND outcome = 'SUCCESS'
                """,
                Long.class,
                owner.getId(),
                execution.getExecutionId().toString()
        );

        assertEquals(1L, audits);
    }

    @Test
    void shouldCancelQueuedExecutionForArchivedJob()
            throws Exception {

        Job job = job(JobStatus.ARCHIVED);

        JobExecution execution = execution(
                job, ExecutionStatus.QUEUED
        );

        cancel(owner, execution, execution.getVersion())
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("CANCELLED"));
    }

    @Test
    void shouldRejectStaleVersionsAndTerminalCancellation()
            throws Exception {

        Job job = job(JobStatus.ACTIVE);

        JobExecution scheduled = execution(
                job, ExecutionStatus.SCHEDULED
        );

        cancel(
                owner,
                scheduled,
                scheduled.getVersion() + 1
        )
                .andExpect(status().isConflict())
                .andExpect(jsonPath("$.errorCode")
                        .value("EXECUTION_VERSION_CONFLICT"));

        JobExecution cancelled = execution(
                job, ExecutionStatus.CANCELLED
        );

        cancel(
                owner,
                cancelled,
                cancelled.getVersion()
        )
                .andExpect(status().isConflict())
                .andExpect(jsonPath("$.errorCode")
                        .value("INVALID_EXECUTION_TRANSITION"));
    }


    @Test
    void shouldPreserveManualExecutionRetryPolicySnapshot()
            throws Exception {

        Job parent = job(JobStatus.ACTIVE);

        parent.setRetryStrategy(
                RetryStrategy.EXPONENTIAL
        );

        parent.setRetryMaxDelaySeconds(120);
        parent.setRetryJitterPercent(25);

        parent = jobRepository.saveAndFlush(parent);

        Long parentId = parent.getId();

        trigger(owner, parent)
                .andExpect(status().isCreated())
                .andExpect(jsonPath("$.triggerType")
                        .value("MANUAL"))
                .andExpect(jsonPath("$.retryStrategy")
                        .value("EXPONENTIAL"))
                .andExpect(jsonPath("$.retryDelaySeconds")
                        .value(15))
                .andExpect(jsonPath("$.retryMaxDelaySeconds")
                        .value(120))
                .andExpect(jsonPath("$.retryJitterPercent")
                        .value(25))
                .andExpect(jsonPath("$.maxRetries")
                        .value(2))
                .andExpect(jsonPath("$.attemptCount")
                        .value(0));

        entityManager.flush();
        entityManager.clear();

        JobExecution snapshot = executionRepository
                .findByJobId(
                        parentId,
                        PageRequest.of(0, 1)
                )
                .getContent()
                .getFirst();

        UUID executionId = snapshot.getExecutionId();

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

        JobExecution unchanged = executionRepository
                .findByExecutionId(executionId)
                .orElseThrow();

        assertEquals(
                RetryStrategy.EXPONENTIAL,
                unchanged.getRetryStrategy()
        );

        assertEquals(
                15,
                unchanged.getRetryDelaySeconds()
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
                2,
                unchanged.getMaxRetries()
        );

        retrieve(owner, unchanged)
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.retryStrategy")
                        .value("EXPONENTIAL"))
                .andExpect(jsonPath("$.retryDelaySeconds")
                        .value(15))
                .andExpect(jsonPath("$.retryMaxDelaySeconds")
                        .value(120))
                .andExpect(jsonPath("$.retryJitterPercent")
                        .value(25))
                .andExpect(jsonPath("$.maxRetries")
                        .value(2));
    }


    /*
     * Controlled persisted-state fixtures for testing
     * the individual cancellation API.
     *
     * Actual worker execution and attempt lifecycle
     * behavior are covered by separate integration
     * and distributed runtime regression tests.
     */
    private JobExecution immediateCancellationFixture(
            ExecutionStatus status
    ) {

        Job parent = job(JobStatus.ACTIVE);

        JobExecution execution = execution(
                parent,
                ExecutionStatus.SCHEDULED
        );

        if (status == ExecutionStatus.SCHEDULED) {

            return execution;
        }

        Instant now = Instant.now()
                .truncatedTo(ChronoUnit.MICROS);

        execution.transitionTo(
                ExecutionStatus.QUEUED
        );

        execution.setQueuedAt(now);

        executionRepository.saveAndFlush(execution);

        if (status == ExecutionStatus.QUEUED) {

            return execution;
        }

        execution.transitionTo(
                ExecutionStatus.RUNNING
        );

        execution.setExecutionEngine(
                ExecutionEngine.LOCAL
        );

        execution.setAttemptCount(1);

        execution.setStartedAt(now);

        executionRepository.saveAndFlush(execution);

        if (status == ExecutionStatus.TIMED_OUT) {

            execution.transitionTo(
                    ExecutionStatus.TIMED_OUT
            );

        } else {

            execution.transitionTo(
                    ExecutionStatus.FAILED
            );
        }

        execution.setErrorMessage(
                "Previous attempt failure"
        );

        execution.setResultPayload(
                Map.of("previousResult", true)
        );

        executionRepository.saveAndFlush(execution);

        if (status == ExecutionStatus.RETRY_SCHEDULED) {

            execution.transitionTo(
                    ExecutionStatus.RETRY_SCHEDULED
            );

            execution.setNextRetryAt(
                    now.plusSeconds(3600)
            );

            executionRepository.saveAndFlush(execution);
        }

        assertEquals(
                status,
                execution.getStatus()
        );

        return execution;
    }

    private long immediateCancellationAuditCount(
            UUID executionId
    ) {

        return jdbcTemplate.queryForObject(
                """
                SELECT COUNT(*)

                FROM audit_logs

                WHERE resource_type = 'EXECUTION'

                  AND resource_id = ?

                  AND action = 'EXECUTION_CANCELLED'

                  AND outcome = 'SUCCESS'
                """,
                Long.class,
                executionId.toString()
        );
    }

    private long immediateCancellationEventCount(
            UUID executionId
    ) {

        return jdbcTemplate.queryForObject(
                """
                SELECT COUNT(*)

                FROM outbox_events

                WHERE aggregate_type = 'EXECUTION'

                  AND aggregate_id = ?

                  AND event_type = 'EXECUTION_CANCELLED'
                """,
                Long.class,
                executionId.toString()
        );
    }

    private void assertImmediateCancellationIntegrity(
            JobExecution fixture
    ) throws Exception {

        UUID executionId =
                fixture.getExecutionId();

        long originalVersion =
                fixture.getVersion();

        long rowId = fixture.getId();

        int originalAttemptCount =
                fixture.getAttemptCount();

        ExecutionEngine originalEngine =
                fixture.getExecutionEngine();

        Instant originalScheduledAt =
                fixture.getScheduledAt();

        Instant originalAvailableAt =
                fixture.getAvailableAt();

        Instant originalStartedAt =
                fixture.getStartedAt();

        String originalErrorMessage =
                fixture.getErrorMessage();

        long attemptRowsBefore =
                jdbcTemplate.queryForObject(
                        """
                        SELECT COUNT(*)

                        FROM execution_attempts

                        WHERE execution_id = ?
                        """,
                        Long.class,
                        rowId
                );

        long leaseRowsBefore =
                jdbcTemplate.queryForObject(
                        """
                        SELECT COUNT(*)

                        FROM execution_leases

                        WHERE execution_id = ?
                        """,
                        Long.class,
                        rowId
                );

        assertEquals(
                0L,
                immediateCancellationAuditCount(
                        executionId
                )
        );

        assertEquals(
                0L,
                immediateCancellationEventCount(
                        executionId
                )
        );

        cancel(
                owner,
                fixture,
                originalVersion
        )
                .andExpect(status().isOk())
                .andExpect(
                        jsonPath("$.status")
                                .value("CANCELLED")
                )
                .andExpect(
                        jsonPath("$.version")
                                .value(originalVersion + 1)
                );

        entityManager.flush();
        entityManager.clear();

        JobExecution cancelled =
                executionRepository
                        .findByExecutionId(executionId)
                        .orElseThrow();

        assertEquals(
                ExecutionStatus.CANCELLED,
                cancelled.getStatus()
        );

        assertEquals(
                originalVersion + 1,
                cancelled.getVersion()
        );

        assertEquals(
                originalAttemptCount,
                cancelled.getAttemptCount()
        );

        assertEquals(
                originalEngine,
                cancelled.getExecutionEngine()
        );

        assertEquals(
                originalScheduledAt,
                cancelled.getScheduledAt()
        );

        assertEquals(
                originalAvailableAt,
                cancelled.getAvailableAt()
        );

        assertEquals(
                originalStartedAt,
                cancelled.getStartedAt()
        );

        assertNotNull(
                cancelled.getCancellationRequestedAt()
        );

        assertEquals(
                cancelled.getCancellationRequestedAt(),
                cancelled.getCompletedAt()
        );

        assertNull(
                cancelled.getNextRetryAt()
        );

        assertNull(
                cancelled.getResultPayload()
        );

        /*
         * Cancellation must preserve the previous
         * failure information, including a null error
         * message for executions without failures.
         */
        assertEquals(
                originalErrorMessage,
                cancelled.getErrorMessage()
        );

        assertEquals(
                1L,
                immediateCancellationAuditCount(
                        executionId
                )
        );

        assertEquals(
                1L,
                immediateCancellationEventCount(
                        executionId
                )
        );

        /*
         * Repeating the original request must not
         * mutate execution state.
         */
        cancel(
                owner,
                cancelled,
                originalVersion
        )
                .andExpect(status().isConflict())
                .andExpect(
                        jsonPath("$.errorCode")
                                .value(
                                        "EXECUTION_VERSION_CONFLICT"
                                )
                );

        /*
         * A cancellation using the current version
         * must also reject the terminal transition.
         */
        cancel(
                owner,
                cancelled,
                originalVersion + 1
        )
                .andExpect(status().isConflict())
                .andExpect(
                        jsonPath("$.errorCode")
                                .value(
                                        "INVALID_EXECUTION_TRANSITION"
                                )
                );

        entityManager.flush();
        entityManager.clear();

        JobExecution unchanged =
                executionRepository
                        .findByExecutionId(executionId)
                        .orElseThrow();

        assertEquals(
                originalVersion + 1,
                unchanged.getVersion()
        );

        assertEquals(
                cancelled.getCompletedAt(),
                unchanged.getCompletedAt()
        );

        assertEquals(
                1L,
                immediateCancellationAuditCount(
                        executionId
                )
        );

        assertEquals(
                1L,
                immediateCancellationEventCount(
                        executionId
                )
        );

        assertEquals(
                attemptRowsBefore,
                jdbcTemplate.queryForObject(
                        """
                        SELECT COUNT(*)

                        FROM execution_attempts

                        WHERE execution_id = ?
                        """,
                        Long.class,
                        rowId
                )
        );

        assertEquals(
                leaseRowsBefore,
                jdbcTemplate.queryForObject(
                        """
                        SELECT COUNT(*)

                        FROM execution_leases

                        WHERE execution_id = ?
                        """,
                        Long.class,
                        rowId
                )
        );
    }

    @Test
    void shouldPreserveScheduledCancellationIntegrity()
            throws Exception {

        assertImmediateCancellationIntegrity(
                immediateCancellationFixture(
                        ExecutionStatus.SCHEDULED
                )
        );
    }

    @Test
    void shouldPreserveQueuedCancellationIntegrity()
            throws Exception {

        assertImmediateCancellationIntegrity(
                immediateCancellationFixture(
                        ExecutionStatus.QUEUED
                )
        );
    }

    @Test
    void shouldPreserveFailedCancellationIntegrity()
            throws Exception {

        assertImmediateCancellationIntegrity(
                immediateCancellationFixture(
                        ExecutionStatus.FAILED
                )
        );
    }

    @Test
    void shouldPreserveTimedOutCancellationIntegrity()
            throws Exception {

        assertImmediateCancellationIntegrity(
                immediateCancellationFixture(
                        ExecutionStatus.TIMED_OUT
                )
        );
    }

    @Test
    void shouldPreserveRetryScheduledCancellationIntegrity()
            throws Exception {

        assertImmediateCancellationIntegrity(
                immediateCancellationFixture(
                        ExecutionStatus.RETRY_SCHEDULED
                )
        );
    }

    @Test
    void shouldCancelFutureScheduledExecutionImmediately()
            throws Exception {

        JobExecution future =
                immediateCancellationFixture(
                        ExecutionStatus.SCHEDULED
                );

        Instant due = Instant.now()
                .truncatedTo(ChronoUnit.MICROS)
                .plusSeconds(3600);

        future.setScheduledAt(due);
        future.setAvailableAt(due);

        executionRepository.saveAndFlush(future);

        UUID executionId =
                future.getExecutionId();

        assertImmediateCancellationIntegrity(
                future
        );

        JobExecution cancelled =
                executionRepository
                        .findByExecutionId(executionId)
                        .orElseThrow();

        assertTrue(
                cancelled.getCompletedAt()
                        .isBefore(due)
        );

        assertEquals(
                due,
                cancelled.getScheduledAt()
        );
    }


    @Autowired
    private com.taskmesh.backend.execution
            .ExecutionLogService executionLogs;

    private static final Instant LOG_TIME =
            Instant.parse("2026-12-27T12:00:00Z");

    private UUID appendLog(

            JobExecution execution,

            LogLevel level,

            Instant timestamp,

            String message

    ) {

        UUID logId = UUID.randomUUID();

        executionLogs.append(

                new com.taskmesh.backend.execution
                        .ExecutionLogService.AppendRequest(

                        logId,

                        execution.getExecutionId(),

                        null,

                        level,

                        "backend.local-executor",

                        message,

                        Map.of(
                                "engine", "LOCAL",
                                "attemptNumber", 1
                        ),

                        execution.getExecutionId(),

                        timestamp
                )
        );

        return logId;
    }

    private ResultActions retrieveLogs(

            AppUser actor,

            UUID executionId

    ) throws Exception {

        return call(
                actor,
                HttpMethod.GET,
                "/api/executions/" + executionId + "/logs",
                null
        );
    }

    private org.springframework.test.web.servlet.request
            .MockHttpServletRequestBuilder logRequest(

            AppUser actor,

            JobExecution execution

    ) {

        return get(
                "/api/executions/{executionId}/logs",
                execution.getExecutionId()
        ).header(

                "Authorization",

                "Bearer " + jwtService
                        .issueAccessToken(actor)
                        .getTokenValue()
        );
    }

    @Test
    void shouldRetrieveOwnedExecutionLogsWithDefaultAndExplicitPagination()
            throws Exception {

        var stored = execution(
                job(JobStatus.ACTIVE),
                ExecutionStatus.SCHEDULED
        );

        UUID first = appendLog(
                stored,
                LogLevel.INFO,
                LOG_TIME,
                "First diagnostic"
        );

        UUID second = appendLog(
                stored,
                LogLevel.WARN,
                LOG_TIME,
                "Second diagnostic"
        );

        retrieveLogs(owner, stored.getExecutionId())

                .andExpect(status().isOk())

                .andExpect(header().string(
                        "Cache-Control", "no-store"
                ))

                .andExpect(jsonPath("$.page").value(0))

                .andExpect(jsonPath("$.size").value(20))

                .andExpect(jsonPath("$.hasNext").value(false))

                .andExpect(jsonPath("$.hasPrevious").value(false))

                .andExpect(jsonPath("$.content.length()").value(2))

                .andExpect(jsonPath("$.content[0].logId")
                        .value(first.toString()))

                .andExpect(jsonPath("$.content[0].level")
                        .value("INFO"))

                .andExpect(jsonPath("$.content[0].source")
                        .value("backend.local-executor"))

                .andExpect(jsonPath("$.content[0].message")
                        .value("First diagnostic"))

                .andExpect(jsonPath("$.content[0].context.engine")
                        .value("LOCAL"))

                .andExpect(jsonPath("$.content[0].correlationId")
                        .value(stored.getExecutionId().toString()))

                .andExpect(jsonPath("$.content[0].loggedAt")
                        .value(LOG_TIME.toString()))

                .andExpect(jsonPath("$.content[0].id")
                        .doesNotExist())

                .andExpect(jsonPath("$.content[1].logId")
                        .value(second.toString()));

        mockMvc.perform(
                logRequest(owner, stored)
                        .param("size", "1")
                        .param("page", "0")
        )
                .andExpect(status().isOk())

                .andExpect(jsonPath("$.content.length()").value(1))

                .andExpect(jsonPath("$.content[0].logId")
                        .value(first.toString()))

                .andExpect(jsonPath("$.hasNext").value(true))

                .andExpect(jsonPath("$.hasPrevious").value(false));

        mockMvc.perform(
                logRequest(owner, stored)
                        .param("size", "1")
                        .param("page", "1")
        )
                .andExpect(status().isOk())

                .andExpect(jsonPath("$.content.length()").value(1))

                .andExpect(jsonPath("$.content[0].logId")
                        .value(second.toString()))

                .andExpect(jsonPath("$.hasNext").value(false))

                .andExpect(jsonPath("$.hasPrevious").value(true));
    }

    @Test
    void shouldAllowAdministratorToRetrieveOtherUsersExecutionLogs()
            throws Exception {

        var administrator = user(UserRole.ADMIN);

        var stored = execution(
                job(JobStatus.ACTIVE),
                ExecutionStatus.SCHEDULED
        );

        UUID logId = appendLog(
                stored,
                LogLevel.ERROR,
                LOG_TIME,
                "Owned diagnostic"
        );

        retrieveLogs(
                administrator,
                stored.getExecutionId()
        )
                .andExpect(status().isOk())

                .andExpect(jsonPath("$.content.length()").value(1))

                .andExpect(jsonPath("$.content[0].logId")
                        .value(logId.toString()));
    }

    @Test
    void shouldAllowViewerToReadOwnLogsButHideForeignLogs()
            throws Exception {

        var foreignViewer = user(UserRole.VIEWER);

        var stored = execution(
                job(JobStatus.ACTIVE),
                ExecutionStatus.SCHEDULED
        );

        UUID logId = appendLog(
                stored,
                LogLevel.INFO,
                LOG_TIME,
                "Viewer diagnostic"
        );

        owner.setRole(UserRole.VIEWER);

        userRepository.saveAndFlush(owner);

        retrieveLogs(owner, stored.getExecutionId())

                .andExpect(status().isOk())

                .andExpect(jsonPath("$.content[0].logId")
                        .value(logId.toString()));

        retrieveLogs(
                foreignViewer,
                stored.getExecutionId()
        )
                .andExpect(status().isNotFound())

                .andExpect(jsonPath("$.errorCode")
                        .value("EXECUTION_NOT_FOUND"))

                .andExpect(jsonPath("$.content").doesNotExist());
    }

    @Test
    void shouldConcealForeignExecutionLogsLikeUnknownExecutions()
            throws Exception {

        var foreignOperator = user(UserRole.OPERATOR);

        var stored = execution(
                job(JobStatus.ACTIVE),
                ExecutionStatus.SCHEDULED
        );

        appendLog(
                stored,
                LogLevel.WARN,
                LOG_TIME,
                "Restricted diagnostic"
        );

        for (UUID executionId : new UUID[]{
                stored.getExecutionId(),
                UUID.randomUUID()
        }) {

            retrieveLogs(foreignOperator, executionId)

                    .andExpect(status().isNotFound())

                    .andExpect(jsonPath("$.errorCode")
                            .value("EXECUTION_NOT_FOUND"))

                    .andExpect(jsonPath("$.content")
                            .doesNotExist());
        }
    }

    @Test
    void shouldRequireAuthenticationForExecutionLogRetrieval()
            throws Exception {

        var stored = execution(
                job(JobStatus.ACTIVE),
                ExecutionStatus.SCHEDULED
        );

        appendLog(
                stored,
                LogLevel.INFO,
                LOG_TIME,
                "Private diagnostic"
        );

        retrieveLogs(null, stored.getExecutionId())

                .andExpect(status().isUnauthorized());

        mockMvc.perform(
                get(
                        "/api/executions/{executionId}/logs",
                        stored.getExecutionId()
                ).header(
                        "Authorization",
                        "Bearer invalid-token"
                )
        )
                .andExpect(status().isUnauthorized());
    }

    @Test
    void shouldRejectInvalidAndAmbiguousExecutionLogParameters()
            throws Exception {

        var stored = execution(
                job(JobStatus.ACTIVE),
                ExecutionStatus.SCHEDULED
        );

        for (String[] parameter : new String[][]{

                {"page", "-1"},

                {"page", "1001"},

                {"page", "invalid"},

                {"size", "0"},

                {"size", "101"},

                {"level", "INVALID"},

                {"attemptId", "0"},

                {"attemptId", "9223372036854775808"},

                {"from", "not-a-timestamp"},

                {"from", "2026-12-27T12:00:00.000000001Z"},

                {"to", ""},

                {"sort", "message"},

                {"executionRowId", "1"}
        }) {

            mockMvc.perform(
                    logRequest(owner, stored)
                            .param(
                                    parameter[0],
                                    parameter[1]
                            )
            )
                    .andExpect(status().isBadRequest())

                    .andExpect(jsonPath("$.errorCode")
                            .value("INVALID_EXECUTION_QUERY"));
        }

        mockMvc.perform(
                logRequest(owner, stored)
                        .param("page", "0", "1")
        )
                .andExpect(status().isBadRequest())

                .andExpect(jsonPath("$.errorCode")
                        .value("INVALID_EXECUTION_QUERY"));

        mockMvc.perform(
                logRequest(owner, stored)
                        .param("from", LOG_TIME.toString())
                        .param("to", LOG_TIME.toString())
        )
                .andExpect(status().isBadRequest())

                .andExpect(jsonPath("$.errorCode")
                        .value("INVALID_EXECUTION_QUERY"));

        call(
                owner,
                HttpMethod.GET,
                "/api/executions/not-a-uuid/logs",
                null
        )
                .andExpect(status().isBadRequest())

                .andExpect(jsonPath("$.errorCode")
                        .value("INVALID_EXECUTION_QUERY"));

        retrieveLogs(owner, new UUID(0L, 0L))

                .andExpect(status().isBadRequest())

                .andExpect(jsonPath("$.errorCode")
                        .value("INVALID_EXECUTION_QUERY"));
    }

    /*
     * Distributed attempt fixture derived from the
     * existing execution log schema integration tests.
     * All records belong to the test transaction.
     */
    private record DiagnosticAttempt(

            UUID executionId,

            long attemptId

    ) {}

    private DiagnosticAttempt diagnosticAttempt(Job parent) {

        long executionRowId = jdbcTemplate.queryForObject(
                """
                INSERT INTO job_executions (
                    job_id,
                    trigger_type,
                    status,
                    job_type,
                    priority,
                    payload,
                    timeout_seconds,
                    max_retries,
                    retry_delay_seconds,
                    attempt_count,
                    scheduled_at,
                    available_at,
                    queued_at,
                    started_at,
                    execution_engine
                )
                VALUES (
                    ?,
                    'DEPENDENCY',
                    'RUNNING',
                    'SIMULATION',
                    'NORMAL',
                    '{"durationMs":500}'::jsonb,
                    300,
                    3,
                    10,
                    1,
                    CURRENT_TIMESTAMP,
                    CURRENT_TIMESTAMP,
                    CURRENT_TIMESTAMP,
                    CURRENT_TIMESTAMP,
                    'DISTRIBUTED'
                )
                RETURNING id
                """,
                Long.class,
                parent.getId()
        );

        UUID instanceId = UUID.randomUUID();

        long workerId = jdbcTemplate.queryForObject(
                """
                INSERT INTO workers (
                    worker_id,
                    instance_id,
                    worker_name,
                    status,
                    software_version,
                    max_concurrent_jobs,
                    active_jobs,
                    supported_job_types
                )
                VALUES (
                    ?,
                    ?,
                    'Execution Log Retrieval Test Worker',
                    'BUSY',
                    'test-1.0',
                    1,
                    1,
                    '["SIMULATION"]'::jsonb
                )
                RETURNING id
                """,
                Long.class,
                "log-retrieval-" + UUID.randomUUID(),
                instanceId
        );

        long attemptId = jdbcTemplate.queryForObject(
                """
                INSERT INTO execution_attempts (
                    execution_id,
                    worker_id,
                    worker_instance_id,
                    attempt_number,
                    status,
                    fencing_token
                )
                VALUES (
                    ?, ?, ?, 1, 'RUNNING', 1
                )
                RETURNING id
                """,
                Long.class,
                executionRowId,
                workerId,
                instanceId
        );

        UUID executionId = jdbcTemplate.queryForObject(
                """
                SELECT execution_id
                FROM job_executions
                WHERE id = ?
                """,
                UUID.class,
                executionRowId
        );

        return new DiagnosticAttempt(
                executionId,
                attemptId
        );
    }

    private UUID appendAttemptDiagnostic(

            DiagnosticAttempt attempt,

            LogLevel level,

            Instant timestamp,

            String message

    ) {

        UUID logId = UUID.randomUUID();

        executionLogs.append(
                new com.taskmesh.backend.execution
                        .ExecutionLogService.AppendRequest(
                        logId,
                        attempt.executionId(),
                        attempt.attemptId(),
                        level,
                        "worker.execution",
                        message,
                        Map.of(
                                "engine", "DISTRIBUTED",
                                "attemptNumber", 1
                        ),
                        attempt.executionId(),
                        timestamp
                )
        );

        return logId;
    }

    private String diagnosticToken(AppUser actor) {

        return jwtService.issueAccessToken(actor)
                .getTokenValue();
    }

    private ResultActions retrieveWithExistingToken(

            String token,

            UUID executionId

    ) throws Exception {

        return mockMvc.perform(
                get(
                        "/api/executions/{executionId}/logs",
                        executionId
                ).header(
                        "Authorization",
                        "Bearer " + token
                )
        );
    }

    @Test
    void shouldApplyCombinedLogFiltersThroughAuthorizedRestEndpoint()
            throws Exception {

        var parent = job(JobStatus.ACTIVE);

        var attempt = diagnosticAttempt(parent);

        var sibling = diagnosticAttempt(parent);

        UUID matching = appendAttemptDiagnostic(
                attempt,
                LogLevel.WARN,
                LOG_TIME,
                "Matching distributed diagnostic"
        );

        appendAttemptDiagnostic(
                attempt,
                LogLevel.INFO,
                LOG_TIME,
                "Different severity"
        );

        appendAttemptDiagnostic(
                attempt,
                LogLevel.WARN,
                LOG_TIME.plusSeconds(2),
                "Exclusive end boundary"
        );

        appendAttemptDiagnostic(
                attempt,
                LogLevel.WARN,
                LOG_TIME.minusNanos(1000),
                "Before inclusive start"
        );

        appendAttemptDiagnostic(
                sibling,
                LogLevel.WARN,
                LOG_TIME,
                "Different execution attempt"
        );

        mockMvc.perform(
                get(
                        "/api/executions/{executionId}/logs",
                        attempt.executionId()
                )
                        .header(
                                "Authorization",
                                "Bearer " + diagnosticToken(owner)
                        )
                        .param("page", "0")
                        .param("size", "10")
                        .param("level", "WARN")
                        .param(
                                "attemptId",
                                Long.toString(attempt.attemptId())
                        )
                        .param("from", LOG_TIME.toString())
                        .param(
                                "to",
                                LOG_TIME.plusSeconds(2).toString()
                        )
        )
                .andExpect(status().isOk())

                .andExpect(jsonPath("$.content.length()")
                        .value(1))

                .andExpect(jsonPath("$.content[0].logId")
                        .value(matching.toString()))

                .andExpect(jsonPath("$.content[0].attemptId")
                        .value(
                                org.hamcrest.Matchers.is(
                                        attempt.attemptId()
                                ),
                                Long.class
                        ))

                .andExpect(jsonPath("$.content[0].level")
                        .value("WARN"))

                .andExpect(jsonPath("$.content[0].context.engine")
                        .value("DISTRIBUTED"))

                .andExpect(jsonPath("$.content[0].correlationId")
                        .value(attempt.executionId().toString()))

                .andExpect(jsonPath("$.hasNext").value(false));

        /*
         * A valid attempt ID belonging to another
         * execution must not widen the requested scope.
         */
        mockMvc.perform(
                get(
                        "/api/executions/{executionId}/logs",
                        attempt.executionId()
                )
                        .header(
                                "Authorization",
                                "Bearer " + diagnosticToken(owner)
                        )
                        .param(
                                "attemptId",
                                Long.toString(sibling.attemptId())
                        )
        )
                .andExpect(status().isOk())

                .andExpect(jsonPath("$.content.length()")
                        .value(0));
    }

    @Test
    void shouldIsolateLogsBetweenExecutionsOfTheSameJob()
            throws Exception {

        var parent = job(JobStatus.ACTIVE);

        var first = execution(
                parent,
                ExecutionStatus.SCHEDULED
        );

        var second = execution(
                parent,
                ExecutionStatus.SCHEDULED
        );

        UUID firstLog = appendLog(
                first,
                LogLevel.INFO,
                LOG_TIME,
                "First execution diagnostic"
        );

        UUID secondLog = appendLog(
                second,
                LogLevel.INFO,
                LOG_TIME,
                "Second execution diagnostic"
        );

        retrieveLogs(owner, first.getExecutionId())

                .andExpect(status().isOk())

                .andExpect(jsonPath("$.content.length()")
                        .value(1))

                .andExpect(jsonPath("$.content[0].logId")
                        .value(firstLog.toString()));

        retrieveLogs(owner, second.getExecutionId())

                .andExpect(status().isOk())

                .andExpect(jsonPath("$.content.length()")
                        .value(1))

                .andExpect(jsonPath("$.content[0].logId")
                        .value(secondLog.toString()));

        var outsider = user(UserRole.OPERATOR);

        retrieveLogs(outsider, first.getExecutionId())

                .andExpect(status().isNotFound());

        retrieveLogs(outsider, second.getExecutionId())

                .andExpect(status().isNotFound());
    }

    @Test
    void shouldReevaluateAdministratorAccessUsingPreviouslyIssuedJwt()
            throws Exception {

        var administrator = user(UserRole.ADMIN);

        var stored = execution(
                job(JobStatus.ACTIVE),
                ExecutionStatus.SCHEDULED
        );

        appendLog(
                stored,
                LogLevel.ERROR,
                LOG_TIME,
                "Administrator diagnostic"
        );

        String oldToken = diagnosticToken(administrator);

        retrieveWithExistingToken(
                oldToken,
                stored.getExecutionId()
        )
                .andExpect(status().isOk())

                .andExpect(jsonPath("$.content.length()")
                        .value(1));

        administrator.setRole(UserRole.VIEWER);

        userRepository.saveAndFlush(administrator);

        entityManager.clear();

        retrieveWithExistingToken(
                oldToken,
                stored.getExecutionId()
        )
                .andExpect(status().isNotFound())

                .andExpect(jsonPath("$.errorCode")
                        .value("EXECUTION_NOT_FOUND"))

                .andExpect(jsonPath("$.content")
                        .doesNotExist());
    }

    @Test
    void shouldRejectPreviouslyIssuedJwtAfterAccountIsDisabled()
            throws Exception {

        var stored = execution(
                job(JobStatus.ACTIVE),
                ExecutionStatus.SCHEDULED
        );

        appendLog(
                stored,
                LogLevel.INFO,
                LOG_TIME,
                "Private diagnostic"
        );

        String oldToken = diagnosticToken(owner);

        retrieveWithExistingToken(
                oldToken,
                stored.getExecutionId()
        )
                .andExpect(status().isOk());

        owner.setEnabled(false);

        userRepository.saveAndFlush(owner);

        entityManager.clear();

        retrieveWithExistingToken(
                oldToken,
                stored.getExecutionId()
        )
                .andExpect(status().isUnauthorized());
    }

    @Test
    void shouldPreserveAuthorizedHistoricalLogsForArchivedJobs()
            throws Exception {

        var stored = execution(
                job(JobStatus.ARCHIVED),
                ExecutionStatus.CANCELLED
        );

        UUID logId = appendLog(
                stored,
                LogLevel.WARN,
                LOG_TIME,
                "Historical diagnostic"
        );

        retrieveLogs(owner, stored.getExecutionId())

                .andExpect(status().isOk())

                .andExpect(jsonPath("$.content.length()")
                        .value(1))

                .andExpect(jsonPath("$.content[0].logId")
                        .value(logId.toString()));

        var admin = user(UserRole.ADMIN);

        retrieveLogs(admin, stored.getExecutionId())

                .andExpect(status().isOk())

                .andExpect(jsonPath("$.content[0].logId")
                        .value(logId.toString()));

        var outsider = user(UserRole.VIEWER);

        retrieveLogs(outsider, stored.getExecutionId())

                .andExpect(status().isNotFound());
    }

    @Test
    void shouldSanitizeRestDiagnosticsWithoutChangingDurableState()
            throws Exception {

        var parent = job(JobStatus.ACTIVE);

        var stored = execution(
                parent,
                ExecutionStatus.SCHEDULED
        );

        UUID logId = UUID.randomUUID();

        executionLogs.append(
                new com.taskmesh.backend.execution
                        .ExecutionLogService.AppendRequest(
                        logId,
                        stored.getExecutionId(),
                        null,
                        LogLevel.WARN,
                        "legacy source",
                        "password=private-rest-fixture",
                        Map.of(
                                "password",
                                "private-rest-fixture",
                                "attemptNumber",
                                1
                        ),
                        stored.getExecutionId(),
                        LOG_TIME
                )
        );

        String logSql = """
                SELECT to_jsonb(l)::text
                FROM execution_logs l
                WHERE log_id = ?
                """;

        String executionSql = """
                SELECT to_jsonb(e)::text
                FROM job_executions e
                WHERE id = ?
                """;

        String jobSql = """
                SELECT to_jsonb(j)::text
                FROM jobs j
                WHERE id = ?
                """;

        String logBefore = jdbcTemplate.queryForObject(
                logSql,
                String.class,
                logId
        );

        String executionBefore = jdbcTemplate.queryForObject(
                executionSql,
                String.class,
                stored.getId()
        );

        String jobBefore = jdbcTemplate.queryForObject(
                jobSql,
                String.class,
                parent.getId()
        );

        Long auditBefore = jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM audit_logs",
                Long.class
        );

        Long outboxBefore = jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM outbox_events",
                Long.class
        );

        for (int i = 0; i < 2; i++) {

            var result = retrieveLogs(
                    owner,
                    stored.getExecutionId()
            )
                    .andExpect(status().isOk())

                    .andExpect(jsonPath("$.content.length()")
                            .value(1))

                    .andExpect(jsonPath("$.content[0].source")
                            .value("execution"))

                    .andExpect(jsonPath("$.content[0].message")
                            .value("[REDACTED]"))

                    .andExpect(jsonPath("$.content[0].context.password")
                            .value("[REDACTED]"))

                    .andExpect(jsonPath("$.content[0].context.attemptNumber")
                            .value(1))

                    .andReturn();

            assertFalse(
                    result.getResponse()
                            .getContentAsString()
                            .contains("private-rest-fixture")
            );
        }

        assertEquals(
                logBefore,
                jdbcTemplate.queryForObject(
                        logSql,
                        String.class,
                        logId
                )
        );

        assertEquals(
                executionBefore,
                jdbcTemplate.queryForObject(
                        executionSql,
                        String.class,
                        stored.getId()
                )
        );

        assertEquals(
                jobBefore,
                jdbcTemplate.queryForObject(
                        jobSql,
                        String.class,
                        parent.getId()
                )
        );

        assertEquals(
                auditBefore,
                jdbcTemplate.queryForObject(
                        "SELECT COUNT(*) FROM audit_logs",
                        Long.class
                )
        );

        assertEquals(
                outboxBefore,
                jdbcTemplate.queryForObject(
                        "SELECT COUNT(*) FROM outbox_events",
                        Long.class
                )
        );
    }

    @Test
    void shouldRejectUnsupportedLogMethodsAndWorkerHeaderOnlyRequests()
            throws Exception {

        var stored = execution(
                job(JobStatus.ACTIVE),
                ExecutionStatus.SCHEDULED
        );

        UUID logId = appendLog(
                stored,
                LogLevel.INFO,
                LOG_TIME,
                "Protected diagnostic"
        );

        String path =
                "/api/executions/"
                + stored.getExecutionId()
                + "/logs";

        var administrator = user(UserRole.ADMIN);

        for (HttpMethod method : new HttpMethod[]{

                HttpMethod.POST,

                HttpMethod.PUT,

                HttpMethod.PATCH,

                HttpMethod.DELETE
        }) {

            call(
                    administrator,
                    method,
                    path,
                    null
            )
                    .andExpect(status().isForbidden());
        }

        /*
         * Internal worker headers cannot substitute
         * for a management API JWT.
         */
        mockMvc.perform(
                get(path)

                        .header(
                                "X-TaskMesh-Worker-Id",
                                "log-retrieval-fixture"
                        )

                        .header(
                                "X-TaskMesh-Worker-Secret",
                                "a".repeat(64)
                        )
        )
                .andExpect(status().isUnauthorized());

        retrieveLogs(owner, stored.getExecutionId())

                .andExpect(status().isOk())

                .andExpect(jsonPath("$.content.length()")
                        .value(1))

                .andExpect(jsonPath("$.content[0].logId")
                        .value(logId.toString()));
    }

    @Test
    void shouldReturnValidEmptyAndOutOfRangeLogPages()
            throws Exception {

        var stored = execution(
                job(JobStatus.ACTIVE),
                ExecutionStatus.SCHEDULED
        );

        retrieveLogs(owner, stored.getExecutionId())

                .andExpect(status().isOk())

                .andExpect(jsonPath("$.content.length()")
                        .value(0))

                .andExpect(jsonPath("$.page").value(0))

                .andExpect(jsonPath("$.size").value(20))

                .andExpect(jsonPath("$.hasNext").value(false))

                .andExpect(jsonPath("$.hasPrevious").value(false));

        appendLog(
                stored,
                LogLevel.INFO,
                LOG_TIME,
                "Existing diagnostic"
        );

        mockMvc.perform(
                logRequest(owner, stored)

                        .param("page", "1000")

                        .param("size", "100")
        )
                .andExpect(status().isOk())

                .andExpect(jsonPath("$.content.length()")
                        .value(0))

                .andExpect(jsonPath("$.page").value(1000))

                .andExpect(jsonPath("$.size").value(100))

                .andExpect(jsonPath("$.hasNext").value(false))

                .andExpect(jsonPath("$.hasPrevious").value(true));

        mockMvc.perform(
                logRequest(owner, stored)

                        .param("level", "ERROR")
        )
                .andExpect(status().isOk())

                .andExpect(jsonPath("$.content.length()")
                        .value(0));
    }
}
