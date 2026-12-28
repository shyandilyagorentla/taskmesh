package com.taskmesh.backend.execution;

import com.taskmesh.backend.entity.AppUser;
import com.taskmesh.backend.entity.Job;
import com.taskmesh.backend.repository.AppUserRepository;
import com.taskmesh.backend.repository.JobRepository;

import com.taskmesh.backend.worker.presence.WorkerPresenceRedisPolicy;
import com.taskmesh.backend.worker.presence.WorkerPresenceRedisRepository;

import com.taskmesh.backend.execution
        .DistributedClaimEligibilityService.ClaimRequest;

import com.taskmesh.common.domain.*;
import com.taskmesh.common.worker.WorkerPresenceSnapshot;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;

import org.springframework.dao.DataIntegrityViolationException;

import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.jdbc.core.JdbcTemplate;

import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;

import org.springframework.security.core.authority.SimpleGrantedAuthority;
import org.springframework.security.core.context.SecurityContextHolder;
import org.springframework.security.oauth2.jwt.Jwt;
import org.springframework.security.oauth2.server.resource.authentication.JwtAuthenticationToken;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.*;

@SpringBootTest
@ActiveProfiles("test")
class DistributedExecutionClaimConcurrencyTest {

    private static final String NAMESPACE =
            "test-claim-concurrency-"
            + UUID.randomUUID()
                  .toString()
                  .substring(0, 8);

    @DynamicPropertySource
    static void configure(
            DynamicPropertyRegistry registry
    ) {

        registry.add(
                "taskmesh.worker.presence.enabled",
                () -> true
        );

        registry.add(
                "taskmesh.worker.presence.namespace",
                () -> NAMESPACE
        );

        registry.add(
                "taskmesh.worker.presence.reconciliation.enabled",
                () -> false
        );

        registry.add(
                "taskmesh.execution.distributed.enabled",
                () -> true
        );

        registry.add(
                "taskmesh.execution.enabled",
                () -> false
        );
    }

    @Autowired
    private DistributedExecutionClaimService claims;

    @Autowired
    private com.taskmesh.backend.user.UserAdminService
            privilegeAdministration;

    @Autowired
    private org.springframework.web.context.WebApplicationContext
            privilegeWebContext;

    private Long privilegeAdminId;

    @Autowired
    private com.taskmesh.backend.worker.WorkerDrainService
            administrativeDrain;

    @Autowired
    private com.taskmesh.backend.worker.WorkerLifecycleService
            drainLifecycle;

    @Autowired
    private com.taskmesh.backend.worker.presence.WorkerHeartbeatService
            drainHeartbeat;

    @Autowired
    private ExecutionService cancellationService;

    @Autowired
    private ExecutionQueueAdmissionPolicy manualRetryAdmission;

    @Autowired
    private ExecutionOutcomeService localOutcomeService;

    @Autowired
    private DistributedExecutionDiscoveryService
            ownershipDiscovery;

    @Autowired
    private ExecutionLifecycleService
            localLifecycle;

    @Autowired
    private DistributedAssignmentDispatchService dispatcher;

    @Autowired
    private DistributedExecutionGrantService grants;

    @Autowired
    private WorkerResultReceiptService resultReceipts;

    @Autowired
    private DistributedWorkerResultDiscoveryService resultDiscovery;

    @Autowired
    private DistributedWorkerResultApplicationService resultApplication;

    @Autowired
    private DistributedExecutionLeaseRecoveryDiscoveryService leaseRecoveryDiscovery;

    @Autowired
    private DistributedExecutionLeaseRecoveryService leaseRecovery;

    @Autowired
    private DistributedExecutionRetryService retryService;

    @Autowired
    private JdbcTemplate jdbc;

    @Autowired
    private AppUserRepository users;

    @Autowired
    private JobRepository jobs;

    @Autowired
    private WorkerPresenceRedisRepository presence;

    @Autowired
    private WorkerPresenceRedisPolicy policy;

    @Autowired
    private StringRedisTemplate redis;

    @Autowired
    private PlatformTransactionManager transactionManager;

    private TransactionTemplate transactions;

    private Long actorId;

    private Long jobId;

    private long nextKafkaOffset;

    private final List<WorkerFixture> workers =
            new ArrayList<>();

    private final List<ExecutionFixture> executions =
            new ArrayList<>();

    private final List<UUID> assignments =
            new ArrayList<>();

    private record WorkerFixture(
            long id,
            String workerId,
            UUID instanceId
    ) {}

    private record ExecutionFixture(
            long id,
            UUID executionId
    ) {}

    private record RaceResult(
            boolean firstAccepted,
            boolean secondAccepted
    ) {}

    @BeforeEach
    void prepare() {

        assertEquals(
                "taskmesh_test",

                jdbc.queryForObject(
                        "SELECT current_database()",
                        String.class
                )
        );

        assertEquals(
                NAMESPACE,
                policy.namespace()
        );

        transactions = new TransactionTemplate(
                transactionManager
        );

        transactions.setPropagationBehavior(
                TransactionDefinition.PROPAGATION_REQUIRES_NEW
        );

        transactions.setIsolationLevel(
                TransactionDefinition.ISOLATION_READ_COMMITTED
        );

        transactions.setTimeout(30);

        // These fixtures are committed independently.
        // No test-level rollback transaction is used.
        AppUser actor = new AppUser();

        actor.setEmail(
                UUID.randomUUID()
                + "@taskmesh.test"
        );

        actor.setFullName(
                "Distributed Claim Concurrency User"
        );

        actor.setPasswordHash(
                "test-only-password-hash"
        );

        actor.setRole(UserRole.OPERATOR);

        actor.setEnabled(true);

        actorId = users.saveAndFlush(
                actor
        ).getId();

        Job job = new Job();

        job.setCreatedBy(actorId);

        job.setName(
                "Distributed claim concurrency job"
        );

        job.setDescription(
                "Committed transaction concurrency fixture"
        );

        job.setJobType(JobType.SIMULATION);

        job.setPriority(JobPriority.NORMAL);

        job.setStatus(JobStatus.ACTIVE);

        job.setPayload(
                Map.of("durationMs", 500)
        );

        job.setTimeoutSeconds(300);

        job.setMaxRetries(3);

        job.setRetryDelaySeconds(10);

        jobId = jobs.saveAndFlush(job).getId();
    }

    @AfterEach
    void cleanup() {

        assertEquals(
                "taskmesh_test",

                jdbc.queryForObject(
                        "SELECT current_database()",
                        String.class
                )
        );

        try {

            transactions.executeWithoutResult(
                    status -> {

                        for (ExecutionFixture execution
                                : executions) {

                            jdbc.update(
                                    """
                                    DELETE FROM worker_result_inbox
                                    WHERE execution_row_id = ?
                                    """,
                                    execution.id()
                            );

                            jdbc.update(
                                    """
                                    DELETE FROM execution_leases
                                    WHERE execution_id = ?
                                    """,
                                    execution.id()
                            );

                            jdbc.update(
                                    """
                                    DELETE FROM execution_attempts
                                    WHERE execution_id = ?
                                    """,
                                    execution.id()
                            );

                            jdbc.update(
                                    """
                                    DELETE FROM audit_logs
                                    WHERE resource_type = 'EXECUTION'
                                      AND resource_id = ?
                                    """,
                                    execution.executionId().toString()
                            );

                            jdbc.update(
                                    """
                                    DELETE FROM outbox_events
                                    WHERE aggregate_id::text = ?
                                      AND aggregate_type = 'EXECUTION'
                                      AND NOT EXISTS (
                                          SELECT 1
                                          FROM execution_assignment_intents i
                                          WHERE i.event_id =
                                                outbox_events.event_id
                                      )
                                    """,
                                    execution.executionId().toString()
                            );
                        }

                        for (UUID assignment : assignments) {

                            jdbc.update(
                                    "DELETE FROM execution_assignment_intents WHERE event_id = ?",
                                    assignment
                            );

                            jdbc.update(
                                    "DELETE FROM outbox_events WHERE event_id = ?",
                                    assignment
                            );

                            jdbc.update(
                                    """
                                    DELETE FROM worker_assignment_inbox
                                    WHERE event_id = ?
                                    """,
                                    assignment
                            );
                        }

                        for (ExecutionFixture execution
                                : executions) {

                            jdbc.update(
                                    """
                                    DELETE FROM execution_assignment_intents
                                    WHERE execution_row_id = ?
                                    """,
                                    execution.id()
                            );

                            jdbc.update(
                                    """
                                    DELETE FROM outbox_events
                                    WHERE aggregate_id::text = ?
                                      AND event_type =
                                          'EXECUTION_ASSIGNMENT_REQUESTED'
                                    """,
                                    execution.executionId().toString()
                            );

                            jdbc.update(
                                    """
                                    DELETE FROM job_executions
                                    WHERE id = ?
                                    """,
                                    execution.id()
                            );
                        }

                        for (WorkerFixture worker : workers) {

                            jdbc.update(
                                    """
                                    DELETE FROM audit_logs
                                    WHERE resource_type = 'WORKER'
                                      AND resource_id = ?
                                      AND action = 'WORKER_DRAINING'
                                    """,
                                    Long.toString(worker.id())
                            );

                            jdbc.update(
                                    "DELETE FROM workers WHERE id = ?",
                                    worker.id()
                            );
                        }

                        if (jobId != null) {

                            jdbc.update(
                                    """
                                    DELETE FROM audit_logs
                                    WHERE resource_type = 'JOB'
                                      AND resource_id = ?
                                    """,
                                    jobId.toString()
                            );

                            jdbc.update(
                                    """
                                    DELETE FROM outbox_events
                                    WHERE aggregate_type = 'JOB'
                                      AND aggregate_id::text = ?
                                    """,
                                    jobId.toString()
                            );

                            jdbc.update(
                                    "DELETE FROM jobs WHERE id = ?",
                                    jobId
                            );
                        }

                        if (actorId != null) {

                            jdbc.update(
                                    """
                                    DELETE FROM audit_logs
                                    WHERE resource_type = 'USER'
                                      AND resource_id = ?
                                      AND action = 'USER_ACCESS_UPDATED'
                                    """,
                                    actorId.toString()
                            );
                        }

                        if (privilegeAdminId != null) {

                            jdbc.update(
                                    "DELETE FROM app_users WHERE id = ?",
                                    privilegeAdminId
                            );
                        }

                        if (actorId != null) {

                            jdbc.update(
                                    "DELETE FROM app_users WHERE id = ?",
                                    actorId
                            );
                        }
                    }
            );

        } finally {

            for (WorkerFixture worker : workers) {

                var keys = policy.keysFor(
                        worker.workerId(),
                        worker.instanceId()
                );

                redis.delete(
                        List.of(
                                keys.presenceKey(),
                                keys.watermarkKey()
                        )
                );
            }
        }
    }



    private static final class ExpectedJobPauseRejection
            extends RuntimeException {

        private final int status;

        private ExpectedJobPauseRejection(int status) {

            this.status = status;
        }
    }

    private void createPrivilegeAdministrator() {

        assertNull(privilegeAdminId);

        AppUser administrator = new AppUser();

        administrator.setEmail(
                UUID.randomUUID()
                        + "@taskmesh.test"
        );

        administrator.setFullName(
                "Execution Control Concurrency Administrator"
        );

        administrator.setPasswordHash(
                "test-only-password-hash"
        );

        administrator.setRole(UserRole.ADMIN);

        administrator.setEnabled(true);

        privilegeAdminId = users.saveAndFlush(
                administrator
        ).getId();
    }

    private <T> T withPrivilegePrincipal(
            Long userId,
            UserRole role,
            java.util.function.Supplier<T> operation
    ) {

        var previousContext =
                SecurityContextHolder.getContext();

        Jwt jwt = Jwt.withTokenValue(
                        "execution-control-concurrency-test"
                )
                .header("alg", "none")
                .subject(userId.toString())
                .build();

        var authentication =
                new JwtAuthenticationToken(
                        jwt,

                        List.of(
                                new SimpleGrantedAuthority(
                                        "ROLE_" + role.name()
                                )
                        )
                );

        var context =
                SecurityContextHolder.createEmptyContext();

        context.setAuthentication(authentication);

        SecurityContextHolder.setContext(context);

        try {

            return operation.get();

        } finally {

            SecurityContextHolder.setContext(
                    previousContext
            );
        }
    }

    private long privilegeAccountVersion() {

        return jdbc.queryForObject(
                """
                SELECT version
                FROM app_users
                WHERE id = ?
                """,

                Long.class,

                actorId
        );
    }

    private Map<String, Object> privilegeAccountState() {

        return jdbc.queryForMap(
                """
                SELECT role, enabled, version
                FROM app_users
                WHERE id = ?
                """,

                actorId
        );
    }

    private Map<String, Object> privilegeJobState() {

        return jdbc.queryForMap(
                """
                SELECT status, version
                FROM jobs
                WHERE id = ?
                """,

                jobId
        );
    }

    private long privilegeJobVersion() {

        return jdbc.queryForObject(
                """
                SELECT version
                FROM jobs
                WHERE id = ?
                """,

                Long.class,

                jobId
        );
    }

    private long privilegeAccessAuditCount() {

        return jdbc.queryForObject(
                """
                SELECT COUNT(*)
                FROM audit_logs
                WHERE resource_type = 'USER'
                  AND resource_id = ?
                  AND action = 'USER_ACCESS_UPDATED'
                """,

                Long.class,

                actorId.toString()
        );
    }

    private long privilegePauseAuditCount() {

        return jdbc.queryForObject(
                """
                SELECT COUNT(*)
                FROM audit_logs
                WHERE resource_type = 'JOB'
                  AND resource_id = ?
                  AND action = 'JOB_PAUSED'
                """,

                Long.class,

                jobId.toString()
        );
    }

    private long privilegePauseEventCount() {

        return jdbc.queryForObject(
                """
                SELECT COUNT(*)
                FROM outbox_events
                WHERE aggregate_type = 'JOB'
                  AND aggregate_id::text = ?
                  AND event_type = 'JOB_PAUSED'
                """,

                Long.class,

                jobId.toString()
        );
    }

    private boolean changePrivilegeAccount(
            UserRole role,
            boolean enabled,
            long expectedVersion
    ) {

        var response = withPrivilegePrincipal(
                privilegeAdminId,
                UserRole.ADMIN,

                () -> privilegeAdministration.updateAccess(
                        privilegeAdminId,
                        actorId,

                        new com.taskmesh.backend.user
                                .UserAdminDtos.UpdateAccessRequest(
                                        role,
                                        enabled,
                                        expectedVersion
                                )
                )
        );

        assertEquals(
                actorId,
                response.id()
        );

        assertEquals(
                role,
                response.role()
        );

        assertEquals(
                enabled,
                response.enabled()
        );

        assertEquals(
                expectedVersion + 1,
                response.version()
        );

        return true;
    }

    /*
     * Exercise the actual job lifecycle HTTP endpoint.
     *
     * Mock JWT authorities deliberately retain the
     * original operator role to test service-level
     * authorization after a concurrent account change.
     */
    private boolean pausePrivilegeJob(
            long expectedVersion,
            int expectedStatus
    ) {

        var mvc = org.springframework.test.web.servlet
                .setup.MockMvcBuilders
                .webAppContextSetup(privilegeWebContext)
                .apply(
                        org.springframework.security.test
                                .web.servlet.setup
                                .SecurityMockMvcConfigurers
                                .springSecurity()
                )
                .build();

        final int actualStatus;

        try {

            actualStatus = mvc.perform(
                    org.springframework.test.web.servlet
                            .request.MockMvcRequestBuilders
                            .post(
                                    "/api/jobs/{id}/pause",
                                    jobId
                            )
                            .with(
                                    org.springframework.security.test
                                            .web.servlet.request
                                            .SecurityMockMvcRequestPostProcessors
                                            .jwt()
                                            .jwt(token -> token.subject(
                                                    actorId.toString()
                                            ))
                                            .authorities(
                                                    new SimpleGrantedAuthority(
                                                            "ROLE_OPERATOR"
                                                    )
                                            )
                            )
                            .contentType(
                                    org.springframework.http
                                            .MediaType.APPLICATION_JSON
                            )
                            .content(
                                    """
                                    {"expectedVersion": %d}
                                    """.formatted(
                                            expectedVersion
                                    )
                            )
            ).andReturn()
                    .getResponse()
                    .getStatus();

        } catch (Exception exception) {

            throw new IllegalStateException(
                    "Job pause request failed",
                    exception
            );
        }

        assertEquals(
                expectedStatus,
                actualStatus
        );

        if (actualStatus != 200) {

            throw new ExpectedJobPauseRejection(
                    actualStatus
            );
        }

        return true;
    }

    private void assertPrivilegeJobOutcome(
            boolean paused,
            long originalVersion
    ) {

        var job = privilegeJobState();

        assertEquals(
                paused ? "PAUSED" : "ACTIVE",
                job.get("status")
        );

        assertEquals(
                originalVersion + (paused ? 1 : 0),

                ((Number) job.get("version"))
                        .longValue()
        );

        assertEquals(
                paused ? 1L : 0L,
                privilegePauseAuditCount()
        );

        assertEquals(
                paused ? 1L : 0L,
                privilegePauseEventCount()
        );
    }

    /*
     * Reverse transaction ordering:
     * access change obtains the account lock first.
     */

    private void verifyAccessChangeBeforeJobPause(
            boolean demotion,
            boolean rollbackFirst
    ) throws Exception {

        createPrivilegeAdministrator();

        long accountVersion =
                privilegeAccountVersion();

        long jobVersion =
                privilegeJobVersion();

        var originalAccount =
                privilegeAccountState();

        UserRole targetRole = demotion
                ? UserRole.VIEWER
                : UserRole.OPERATOR;

        boolean targetEnabled = demotion;

        var race = raceOperations(

                () -> changePrivilegeAccount(
                        targetRole,
                        targetEnabled,
                        accountVersion
                ),

                () -> pausePrivilegeJob(
                        jobVersion,
                        rollbackFirst ? 200 : 403
                ),

                rollbackFirst,

                rollbackFirst
                        ? null
                        : "JOB_PAUSE_403"
        );

        assertTrue(race.firstAccepted());

        assertEquals(
                rollbackFirst,
                race.secondAccepted()
        );

        assertPrivilegeJobOutcome(
                rollbackFirst,
                jobVersion
        );

        if (rollbackFirst) {

            assertEquals(
                    originalAccount,
                    privilegeAccountState()
            );

            assertEquals(
                    0L,
                    privilegeAccessAuditCount()
            );

        } else {

            var account =
                    privilegeAccountState();

            assertEquals(
                    targetRole.name(),
                    account.get("role")
            );

            assertEquals(
                    targetEnabled,
                    account.get("enabled")
            );

            assertEquals(
                    accountVersion + 1,

                    ((Number) account.get("version"))
                            .longValue()
            );

            assertEquals(
                    1L,
                    privilegeAccessAuditCount()
            );
        }
    }

    @Test
    void shouldRejectJobPauseAfterConcurrentOperatorDemotion()
            throws Exception {

        verifyAccessChangeBeforeJobPause(
                true,
                false
        );
    }

    @Test
    void shouldAllowJobPauseAfterOperatorDemotionRollsBack()
            throws Exception {

        verifyAccessChangeBeforeJobPause(
                true,
                true
        );
    }

    @Test
    void shouldRejectJobPauseAfterConcurrentAccountDeactivation()
            throws Exception {

        verifyAccessChangeBeforeJobPause(
                false,
                false
        );
    }

    @Test
    void shouldAllowJobPauseAfterAccountDeactivationRollsBack()
            throws Exception {

        verifyAccessChangeBeforeJobPause(
                false,
                true
        );
    }

    /*
     * Job mutation retains the account read lock.
     * Actual UserAdminService must wait for it.
     */

    private void verifyAccessChangeAfterJobPause(
            boolean demotion
    ) throws Exception {

        createPrivilegeAdministrator();

        long accountVersion =
                privilegeAccountVersion();

        long jobVersion =
                privilegeJobVersion();

        UserRole targetRole = demotion
                ? UserRole.VIEWER
                : UserRole.OPERATOR;

        boolean targetEnabled = demotion;

        var race = raceOperations(

                () -> pausePrivilegeJob(
                        jobVersion,
                        200
                ),

                () -> changePrivilegeAccount(
                        targetRole,
                        targetEnabled,
                        accountVersion
                ),

                false
        );

        assertTrue(race.firstAccepted());
        assertTrue(race.secondAccepted());

        assertPrivilegeJobOutcome(
                true,
                jobVersion
        );

        var account =
                privilegeAccountState();

        assertEquals(
                targetRole.name(),
                account.get("role")
        );

        assertEquals(
                targetEnabled,
                account.get("enabled")
        );

        assertEquals(
                accountVersion + 1,

                ((Number) account.get("version"))
                        .longValue()
        );

        assertEquals(
                1L,
                privilegeAccessAuditCount()
        );
    }

    @Test
    void shouldSerializeOperatorDemotionAfterJobPause()
            throws Exception {

        verifyAccessChangeAfterJobPause(true);
    }

    @Test
    void shouldSerializeAccountDeactivationAfterJobPause()
            throws Exception {

        verifyAccessChangeAfterJobPause(false);
    }

    // -------------------------------------------------
    // Manual execution admission versus parent job pause
    // -------------------------------------------------

    private boolean triggerPrivilegeExecution() {

        var response = withPrivilegePrincipal(
                actorId,
                UserRole.OPERATOR,

                () -> cancellationService.trigger(jobId)
        );

        assertEquals(
                jobId,
                response.jobId()
        );

        assertEquals(
                actorId,
                response.triggeredBy()
        );

        assertEquals(
                TriggerType.MANUAL,
                response.triggerType()
        );

        Long executionRowId = jdbc.queryForObject(
                """
                SELECT id
                FROM job_executions
                WHERE execution_id = ?
                """,

                Long.class,

                response.executionId()
        );

        assertNotNull(executionRowId);

        /*
         * Register service-created execution with
         * the existing fixture-specific cleanup.
         */

        executions.add(
                new ExecutionFixture(
                        executionRowId,
                        response.executionId()
                )
        );

        return true;
    }

    private void assertPrivilegeExecutionCount(
            long expectedCount
    ) {

        assertEquals(
                expectedCount,

                jdbc.queryForObject(
                        """
                        SELECT COUNT(*)
                        FROM job_executions
                        WHERE job_id = ?
                        """,

                        Long.class,

                        jobId
                )
        );

        if (expectedCount == 1) {

            assertEquals(
                    1L,

                    jdbc.queryForObject(
                            """
                            SELECT COUNT(*)

                            FROM job_executions

                            WHERE job_id = ?
                              AND triggered_by = ?
                              AND trigger_type = 'MANUAL'
                              AND status = 'SCHEDULED'
                              AND attempt_count = 0
                            """,

                            Long.class,

                            jobId,
                            actorId
                    )
            );

            assertEquals(
                    1,
                    executions.size()
            );

            String executionId =
                    executions.getFirst()
                            .executionId()
                            .toString();

            assertEquals(
                    1L,

                    jdbc.queryForObject(
                            """
                            SELECT COUNT(*)
                            FROM audit_logs
                            WHERE resource_type = 'EXECUTION'
                              AND resource_id = ?
                              AND action = 'EXECUTION_CREATED'
                            """,

                            Long.class,

                            executionId
                    )
            );

            assertEquals(
                    1L,

                    jdbc.queryForObject(
                            """
                            SELECT COUNT(*)
                            FROM outbox_events
                            WHERE aggregate_type = 'EXECUTION'
                              AND aggregate_id::text = ?
                              AND event_type = 'EXECUTION_CREATED'
                            """,

                            Long.class,

                            executionId
                    )
            );
        }
    }

    @Test
    void shouldRejectManualTriggerAfterConcurrentJobPauseCommits()
            throws Exception {

        long version = privilegeJobVersion();

        var race = raceOperations(

                () -> pausePrivilegeJob(
                        version,
                        200
                ),

                this::triggerPrivilegeExecution,

                false,

                "INVALID_JOB_STATUS"
        );

        assertTrue(race.firstAccepted());
        assertFalse(race.secondAccepted());

        assertPrivilegeJobOutcome(
                true,
                version
        );

        assertPrivilegeExecutionCount(0);
    }

    @Test
    void shouldAllowManualTriggerAfterConcurrentJobPauseRollsBack()
            throws Exception {

        long version = privilegeJobVersion();

        var race = raceOperations(

                () -> pausePrivilegeJob(
                        version,
                        200
                ),

                this::triggerPrivilegeExecution,

                true
        );

        assertTrue(race.firstAccepted());
        assertTrue(race.secondAccepted());

        assertPrivilegeJobOutcome(
                false,
                version
        );

        assertPrivilegeExecutionCount(1);
    }

    @Test
    void shouldPreserveCommittedManualTriggerDuringConcurrentJobPause()
            throws Exception {

        long version = privilegeJobVersion();

        var race = raceOperations(

                this::triggerPrivilegeExecution,

                () -> pausePrivilegeJob(
                        version,
                        200
                ),

                false
        );

        assertTrue(race.firstAccepted());
        assertTrue(race.secondAccepted());

        assertPrivilegeJobOutcome(
                true,
                version
        );

        assertPrivilegeExecutionCount(1);
    }

    // -------------------------------------------------
    // Duplicate lifecycle command version fencing
    // -------------------------------------------------

    @Test
    void shouldRejectConcurrentJobPauseUsingSupersededVersion()
            throws Exception {

        long version = privilegeJobVersion();

        var race = raceOperations(

                () -> pausePrivilegeJob(
                        version,
                        200
                ),

                () -> pausePrivilegeJob(
                        version,
                        409
                ),

                false,

                "JOB_PAUSE_409"
        );

        assertTrue(race.firstAccepted());
        assertFalse(race.secondAccepted());

        assertPrivilegeJobOutcome(
                true,
                version
        );

        assertPrivilegeExecutionCount(0);
    }

    // -------------------------------------------------
    // Real PostgreSQL administrative audit failure
    // -------------------------------------------------

    @Test
    void shouldRollbackAccountAccessUpdateWhenAuditPersistenceFails() {

        createPrivilegeAdministrator();

        long accountVersion =
                privilegeAccountVersion();

        long jobVersion =
                privilegeJobVersion();

        var before =
                privilegeAccountState();

        String constraint =
                "test_control_access_audit_"
                + UUID.randomUUID()
                        .toString()
                        .replace("-", "")
                        .substring(0, 12);

        RuntimeException failure = assertThrows(
                RuntimeException.class,

                () -> transactions.executeWithoutResult(
                        status -> {

                            configureTimeouts();

                            jdbc.execute(
                                    """
                                    ALTER TABLE audit_logs

                                    ADD CONSTRAINT %s

                                    CHECK (
                                        resource_type <> 'USER'

                                        OR resource_id <> '%s'

                                        OR action <> 'USER_ACCESS_UPDATED'
                                    ) NOT VALID
                                    """.formatted(
                                            constraint,
                                            actorId
                                    )
                            );

                            changePrivilegeAccount(
                                    UserRole.VIEWER,
                                    false,
                                    accountVersion
                            );
                        }
                )
        );

        assertCancellationConstraintFailure(
                failure,
                constraint
        );

        assertEquals(
                before,
                privilegeAccountState()
        );

        assertEquals(
                0L,
                privilegeAccessAuditCount()
        );

        assertEquals(
                0L,

                jdbc.queryForObject(
                        """
                        SELECT COUNT(*)
                        FROM pg_constraint
                        WHERE conname = ?
                        """,

                        Long.class,

                        constraint
                )
        );

        /*
         * Failed account mutation must not disable
         * the actor's previously valid job authority.
         */

        assertTrue(
                pausePrivilegeJob(
                        jobVersion,
                        200
                )
        );

        assertPrivilegeJobOutcome(
                true,
                jobVersion
        );

        /*
         * The original account version remains
         * valid for a subsequent administrative update.
         */

        assertTrue(
                changePrivilegeAccount(
                        UserRole.VIEWER,
                        false,
                        accountVersion
                )
        );

        assertEquals(
                "VIEWER",
                privilegeAccountState().get("role")
        );

        assertEquals(
                Boolean.FALSE,
                privilegeAccountState().get("enabled")
        );

        assertEquals(
                accountVersion + 1,
                privilegeAccountVersion()
        );

        assertEquals(
                1L,
                privilegeAccessAuditCount()
        );
    }

    private boolean drainAsAdministrator(
            WorkerFixture worker,
            long expectedVersion
    ) {

        var previousContext =
                SecurityContextHolder.getContext();

        Jwt jwt = Jwt.withTokenValue(
                        "administrative-drain-concurrency-test"
                )
                .header("alg", "none")
                .subject(actorId.toString())
                .build();

        var authentication =
                new JwtAuthenticationToken(
                        jwt,
                        List.of(
                                new SimpleGrantedAuthority(
                                        "ROLE_ADMIN"
                                )
                        )
                );

        var context =
                SecurityContextHolder.createEmptyContext();

        context.setAuthentication(authentication);

        SecurityContextHolder.setContext(context);

        try {

            var response = administrativeDrain.drain(
                    worker.workerId(),

                    new com.taskmesh.backend.worker
                            .WorkerDrainService.DrainRequest(
                                    worker.instanceId(),
                                    expectedVersion
                            )
            );

            assertEquals(
                    worker.workerId(),
                    response.workerId()
            );

            assertEquals(
                    worker.instanceId(),
                    response.instanceId()
            );

            assertEquals(
                    WorkerStatus.DRAINING,
                    response.status()
            );

            return true;

        } finally {

            SecurityContextHolder.setContext(
                    previousContext
            );
        }
    }

    private String drainWorkerStatus(
            WorkerFixture worker
    ) {

        return jdbc.queryForObject(
                """
                SELECT status
                FROM workers
                WHERE id = ?
                """,
                String.class,
                worker.id()
        );
    }

    private long drainAuditCount(
            WorkerFixture worker
    ) {

        return jdbc.queryForObject(
                """
                SELECT COUNT(*)
                FROM audit_logs
                WHERE resource_type = 'WORKER'
                  AND resource_id = ?
                  AND action = 'WORKER_DRAINING'
                """,
                Long.class,
                Long.toString(worker.id())
        );
    }

    private void assertDrainAudit(
            WorkerFixture worker
    ) {

        assertEquals(
                1L,
                drainAuditCount(worker)
        );

        assertEquals(
                1L,

                jdbc.queryForObject(
                        """
                        SELECT COUNT(*)
                        FROM audit_logs
                        WHERE resource_type = 'WORKER'
                          AND resource_id = ?
                          AND action = 'WORKER_DRAINING'
                          AND actor_type = 'USER'
                          AND actor_user_id = ?
                          AND outcome = 'SUCCESS'
                          AND new_state ->> 'status' =
                              'DRAINING'
                        """,

                        Long.class,

                        Long.toString(worker.id()),
                        actorId
                )
        );
    }

    private void assertDrainedWorker(
            WorkerFixture worker,
            long expectedVersion,
            int expectedActiveJobs
    ) {

        assertEquals(
                "DRAINING",
                drainWorkerStatus(worker)
        );

        assertEquals(
                expectedVersion,
                workerVersion(worker)
        );

        assertEquals(
                expectedActiveJobs,
                activeJobs(worker)
        );

        assertDrainAudit(worker);
    }

    // Test 1: committed drain blocks competing claim.


    private void verifyAuthorizationChangeBeforeDrain(
            boolean demotion,
            boolean rollbackFirst
    ) throws Exception {

        promoteBatchActor();

        var worker = createWorker();

        long version = workerVersion(worker);

        String originalStatus =
                drainWorkerStatus(worker);

        BooleanSupplier change = demotion
                ? this::demoteBatchActor
                : this::disableCancellationActor;

        var race = raceOperations(

                change,

                () -> drainAsAdministrator(
                        worker,
                        version
                ),

                rollbackFirst,

                rollbackFirst
                        ? null
                        : "DRAIN_FORBIDDEN"
        );

        assertTrue(race.firstAccepted());

        assertEquals(
                rollbackFirst,
                race.secondAccepted()
        );

        if (rollbackFirst) {

            assertDrainedWorker(
                    worker,
                    version + 1,
                    0
            );

        } else {

            assertEquals(
                    originalStatus,
                    drainWorkerStatus(worker)
            );

            assertEquals(
                    version,
                    workerVersion(worker)
            );

            assertEquals(
                    0,
                    activeJobs(worker)
            );

            assertEquals(
                    0L,
                    drainAuditCount(worker)
            );
        }

        assertEquals(
                demotion && !rollbackFirst
                        ? "OPERATOR"
                        : "ADMIN",

                jdbc.queryForObject(
                        """
                        SELECT role
                        FROM app_users
                        WHERE id = ?
                        """,

                        String.class,

                        actorId
                )
        );

        assertEquals(
                demotion || rollbackFirst,

                jdbc.queryForObject(
                        """
                        SELECT enabled
                        FROM app_users
                        WHERE id = ?
                        """,

                        Boolean.class,

                        actorId
                )
        );
    }

    @Test
    void shouldRejectDrainAfterConcurrentAdministratorDemotion()
            throws Exception {

        verifyAuthorizationChangeBeforeDrain(
                true,
                false
        );
    }

    @Test
    void shouldAllowDrainAfterAdministratorDemotionRollsBack()
            throws Exception {

        verifyAuthorizationChangeBeforeDrain(
                true,
                true
        );
    }

    @Test
    void shouldRejectDrainAfterConcurrentAdministratorDeactivation()
            throws Exception {

        verifyAuthorizationChangeBeforeDrain(
                false,
                false
        );
    }

    @Test
    void shouldAllowDrainAfterAdministratorDeactivationRollsBack()
            throws Exception {

        verifyAuthorizationChangeBeforeDrain(
                false,
                true
        );
    }

    // -------------------------------------------------
    // Concurrent optimistic version fencing
    // -------------------------------------------------

    @Test
    void shouldRejectConcurrentDrainWithSupersededWorkerVersion()
            throws Exception {

        promoteBatchActor();

        var worker = createWorker();

        long version = workerVersion(worker);

        var race = raceOperations(

                () -> drainAsAdministrator(
                        worker,
                        version
                ),

                () -> drainAsAdministrator(
                        worker,
                        version
                ),

                false,

                "DRAIN_CONFLICT"
        );

        assertTrue(race.firstAccepted());

        assertFalse(race.secondAccepted());

        assertDrainedWorker(
                worker,
                version + 1,
                0
        );

        assertTrue(
                drainAsAdministrator(
                        worker,
                        version + 1
                )
        );

        assertDrainedWorker(
                worker,
                version + 1,
                0
        );
    }

    @Test
    void shouldRejectStaleDrainAfterConcurrentClaimCommits()
            throws Exception {

        promoteBatchActor();

        var worker = createWorker();

        var execution = createExecution();

        var request = createAssignment(
                worker,
                execution
        );

        long version = workerVersion(worker);

        var race = raceOperations(

                () -> claims.claim(request)
                        .isPresent(),

                () -> drainAsAdministrator(
                        worker,
                        version
                ),

                false,

                "DRAIN_CONFLICT"
        );

        assertTrue(race.firstAccepted());

        assertFalse(race.secondAccepted());

        assertEquals(
                version + 1,
                workerVersion(worker)
        );

        assertEquals(
                1,
                activeJobs(worker)
        );

        assertEquals(
                0L,
                drainAuditCount(worker)
        );

        assertOwner(
                worker,
                execution,
                request
        );

        var grant = grants.findGrant(request)
                .orElseThrow();

        assertTrue(
                drainAsAdministrator(
                        worker,
                        version + 1
                )
        );

        assertDrainedWorker(
                worker,
                version + 2,
                1
        );

        assertEquals(
                grant,

                grants.findGrant(request)
                        .orElseThrow()
        );
    }

    // -------------------------------------------------
    // Real worker instance replacement fencing
    // -------------------------------------------------

    @Test
    void shouldRejectDrainAfterConcurrentWorkerInstanceReplacement()
            throws Exception {

        promoteBatchActor();

        var worker = createWorker();

        drainLifecycle.offline(
                worker.workerId(),
                worker.instanceId()
        );

        long version = workerVersion(worker);

        UUID replacementId = UUID.randomUUID();

        var replacementRequest =
                new com.taskmesh.backend.worker
                        .WorkerRegistrationRequest(
                                worker.workerId(),
                                replacementId,
                                "Replacement concurrency worker",
                                "localhost",
                                "test-1.0",
                                1,
                                60,
                                List.of(JobType.SIMULATION)
                        );

        var race = raceOperations(

                () -> {

                    drainLifecycle.replace(
                            replacementRequest,
                            worker.instanceId()
                    );

                    drainLifecycle.ready(
                            worker.workerId(),
                            replacementId
                    );

                    return true;
                },

                () -> drainAsAdministrator(
                        worker,
                        version + 2
                ),

                false,

                "DRAIN_CONFLICT"
        );

        assertTrue(race.firstAccepted());

        assertFalse(race.secondAccepted());

        assertEquals(
                replacementId,

                jdbc.queryForObject(
                        """
                        SELECT instance_id
                        FROM workers
                        WHERE id = ?
                        """,

                        UUID.class,

                        worker.id()
                )
        );

        assertEquals(
                "ONLINE",
                drainWorkerStatus(worker)
        );

        assertEquals(
                version + 2,
                workerVersion(worker)
        );

        assertEquals(
                0,
                activeJobs(worker)
        );

        assertEquals(
                0L,
                drainAuditCount(worker)
        );

        /*
         * Prove that the current worker instance
         * can still be drained normally.
         */

        var replacement = new WorkerFixture(
                worker.id(),
                worker.workerId(),
                replacementId
        );

        assertTrue(
                drainAsAdministrator(
                        replacement,
                        version + 2
                )
        );

        assertDrainedWorker(
                replacement,
                version + 3,
                0
        );
    }

    // -------------------------------------------------
    // Durable retirement versus result application
    // -------------------------------------------------

    private void verifyRetirementAfterConcurrentResult(
            boolean rollbackFirst
    ) throws Exception {

        promoteBatchActor();

        var fixture = createCommittedRecoveryFixture();

        var worker = fixture.worker();

        assertTrue(
                drainAsAdministrator(
                        worker,
                        workerVersion(worker)
                )
        );

        var candidate =
                receiveCommittedResult(
                        fixture,
                        true
                );

        long version = workerVersion(worker);

        var before =
                cancellationRollbackSnapshot(
                        fixture.execution(),
                        fixture
                );

        var race = raceOperations(

                () -> resultApplication.apply(
                        candidate
                ),

                () -> {

                    drainLifecycle.offline(
                            worker.workerId(),
                            worker.instanceId()
                    );

                    return true;
                },

                rollbackFirst,

                rollbackFirst
                        ? "LIFECYCLE_CONFLICT"
                        : null
        );

        assertTrue(race.firstAccepted());

        assertEquals(
                !rollbackFirst,
                race.secondAccepted()
        );

        if (rollbackFirst) {

            assertEquals(
                    before,

                    cancellationRollbackSnapshot(
                            fixture.execution(),
                            fixture
                    )
            );

            assertDrainedWorker(
                    worker,
                    version,
                    1
            );

            assertEquals(
                    "PENDING",

                    jdbc.queryForObject(
                            """
                            SELECT status
                            FROM worker_result_inbox
                            WHERE report_id = ?
                            """,

                            String.class,

                            candidate.reportId()
                    )
            );

            // Complete result application after rollback.

            assertTrue(
                    resultApplication.apply(
                            candidate
                    )
            );

            drainLifecycle.offline(
                    worker.workerId(),
                    worker.instanceId()
            );
        }

        assertEquals(
                "OFFLINE",
                drainWorkerStatus(worker)
        );

        assertEquals(
                version + 2,
                workerVersion(worker)
        );

        assertEquals(
                0,
                activeJobs(worker)
        );

        assertEquals(
                1L,

                jdbc.queryForObject(
                        """
                        SELECT count(*)
                        FROM worker_result_inbox r

                        JOIN execution_attempts a
                          ON a.id = r.attempt_id

                        JOIN execution_leases l
                          ON l.attempt_id = a.id

                        JOIN job_executions e
                          ON e.id = r.execution_row_id

                        WHERE r.report_id = ?
                          AND r.status = 'APPLIED'
                          AND r.version = ?
                          AND a.status = 'SUCCEEDED'
                          AND l.status = 'RELEASED'
                          AND l.release_reason =
                              'ATTEMPT_COMPLETED'
                          AND e.status = 'SUCCEEDED'
                          AND e.version = ?
                          AND e.attempt_count = 1
                          AND e.result_payload =
                              r.result_payload
                        """,

                        Long.class,

                        candidate.reportId(),

                        candidate.receiptVersion() + 1,

                        candidate.executionVersion() + 1
                )
        );

        assertSingleRecoveryEvent(
                fixture,
                "EXECUTION_SUCCEEDED"
        );

        assertFalse(
                resultApplication.apply(candidate)
        );

        assertDrainAudit(worker);

        var after =
                cancellationRollbackSnapshot(
                        fixture.execution(),
                        fixture
                );

        drainLifecycle.offline(
                worker.workerId(),
                worker.instanceId()
        );

        assertEquals(
                after,

                cancellationRollbackSnapshot(
                        fixture.execution(),
                        fixture
                )
        );
    }

    @Test
    void shouldRetireDrainingWorkerAfterConcurrentResultCommits()
            throws Exception {

        verifyRetirementAfterConcurrentResult(
                false
        );
    }

    @Test
    void shouldRejectRetirementAfterConcurrentResultRollsBack()
            throws Exception {

        verifyRetirementAfterConcurrentResult(
                true
        );
    }

    // -------------------------------------------------
    // Heartbeat versus administrative drain
    // -------------------------------------------------

    private WorkerPresenceSnapshot drainHeartbeatSnapshot(
            WorkerFixture worker,
            long sequence,
            boolean accepting
    ) {

        return new WorkerPresenceSnapshot(
                worker.workerId(),
                worker.instanceId(),
                sequence,
                1,
                0,
                2,
                0,
                accepting
        );
    }

    @Test
    void shouldRejectAcceptingHeartbeatAfterConcurrentDrainCommits()
            throws Exception {

        promoteBatchActor();

        var worker = createWorker();

        long version = workerVersion(worker);

        var initialPresence = presence.find(
                worker.workerId(),
                worker.instanceId()
        ).orElseThrow();

        var accepting =
                drainHeartbeatSnapshot(
                        worker,
                        2L,
                        true
                );

        var race = raceOperations(

                () -> drainAsAdministrator(
                        worker,
                        version
                ),

                () -> drainHeartbeat.receive(
                        worker.workerId(),
                        accepting
                ) == WorkerPresenceRedisRepository
                        .UpdateResult.ACCEPTED,

                false,

                "DRAINING_WORKER_ACCEPTING_WORK"
        );

        assertTrue(race.firstAccepted());

        assertFalse(race.secondAccepted());

        assertDrainedWorker(
                worker,
                version + 1,
                0
        );

        assertEquals(
                initialPresence,

                presence.find(
                        worker.workerId(),
                        worker.instanceId()
                ).orElseThrow()
        );

        /*
         * A closed-admission heartbeat remains valid.
         * The rejected sequence was not persisted.
         */

        var closed = drainHeartbeatSnapshot(
                worker,
                2L,
                false
        );

        assertEquals(
                WorkerPresenceRedisRepository
                        .UpdateResult.ACCEPTED,

                drainHeartbeat.receive(
                        worker.workerId(),
                        closed
                )
        );

        assertEquals(
                closed,

                presence.find(
                        worker.workerId(),
                        worker.instanceId()
                ).orElseThrow()
        );

        assertDrainedWorker(
                worker,
                version + 2,
                0
        );
    }

    @Test
    void shouldRejectStaleDrainAfterConcurrentHeartbeatCommits()
            throws Exception {

        promoteBatchActor();

        var worker = createWorker();

        long version = workerVersion(worker);

        var accepting =
                drainHeartbeatSnapshot(
                        worker,
                        2L,
                        true
                );

        var race = raceOperations(

                () -> drainHeartbeat.receive(
                        worker.workerId(),
                        accepting
                ) == WorkerPresenceRedisRepository
                        .UpdateResult.ACCEPTED,

                () -> drainAsAdministrator(
                        worker,
                        version
                ),

                false,

                "DRAIN_CONFLICT"
        );

        assertTrue(race.firstAccepted());

        assertFalse(race.secondAccepted());

        assertEquals(
                "ONLINE",
                drainWorkerStatus(worker)
        );

        assertEquals(
                version + 1,
                workerVersion(worker)
        );

        assertEquals(
                0L,
                drainAuditCount(worker)
        );

        assertEquals(
                accepting,

                presence.find(
                        worker.workerId(),
                        worker.instanceId()
                ).orElseThrow()
        );

        assertTrue(
                drainAsAdministrator(
                        worker,
                        version + 1
                )
        );

        assertDrainedWorker(
                worker,
                version + 2,
                0
        );
    }

    @Test
    void shouldRejectConcurrentClaimAfterWorkerDrainCommits()
            throws Exception {

        promoteBatchActor();

        var worker = createWorker();

        var execution = createExecution();

        var request = createAssignment(
                worker,
                execution
        );

        long version = workerVersion(worker);

        var race = raceOperations(
                () -> drainAsAdministrator(
                        worker,
                        version
                ),

                () -> claims.claim(request)
                        .isPresent(),

                false
        );

        assertTrue(race.firstAccepted());

        assertFalse(race.secondAccepted());

        assertDrainedWorker(
                worker,
                version + 1,
                0
        );

        assertUnclaimed(
                execution,
                0L,
                0
        );

        assertPendingAssignment(request);

        assertEquals(
                "OPEN",

                AssignmentIntentTestFixtures.status(
                        jdbc,
                        request.assignmentEventId()
                )
        );

        assertTrue(
                grants.findGrant(request)
                        .isEmpty()
        );
    }

    // Test 2: rolled-back drain restores admission.

    @Test
    void shouldAllowConcurrentClaimAfterWorkerDrainRollsBack()
            throws Exception {

        promoteBatchActor();

        var worker = createWorker();

        var execution = createExecution();

        var request = createAssignment(
                worker,
                execution
        );

        long version = workerVersion(worker);

        String originalStatus =
                drainWorkerStatus(worker);

        var race = raceOperations(
                () -> drainAsAdministrator(
                        worker,
                        version
                ),

                () -> claims.claim(request)
                        .isPresent(),

                true
        );

        assertTrue(race.firstAccepted());

        assertTrue(race.secondAccepted());

        assertEquals(
                originalStatus,
                drainWorkerStatus(worker)
        );

        assertEquals(
                version + 1,
                workerVersion(worker)
        );

        assertEquals(
                1,
                activeJobs(worker)
        );

        assertEquals(
                0L,
                drainAuditCount(worker)
        );

        assertOwner(
                worker,
                execution,
                request
        );

        assertTrue(
                grants.findGrant(request)
                        .isPresent()
        );
    }

    // Test 3: committed claim survives later drain.

    @Test
    void shouldPreserveConcurrentClaimWhenDrainUsesCommittedVersion()
            throws Exception {

        promoteBatchActor();

        var worker = createWorker();

        var execution = createExecution();

        var request = createAssignment(
                worker,
                execution
        );

        long version = workerVersion(worker);

        var race = raceOperations(
                () -> claims.claim(request)
                        .isPresent(),

                () -> drainAsAdministrator(
                        worker,
                        version + 1
                ),

                false
        );

        assertTrue(race.firstAccepted());

        assertTrue(race.secondAccepted());

        assertDrainedWorker(
                worker,
                version + 2,
                1
        );

        assertOwner(
                worker,
                execution,
                request
        );

        var grant = grants.findGrant(request)
                .orElseThrow();

        assertEquals(
                grant,

                grants.findGrant(request)
                        .orElseThrow()
        );

        assertTrue(
                claims.claim(request)
                        .isEmpty()
        );

        assertDrainedWorker(
                worker,
                version + 2,
                1
        );
    }

    // Test 4: concurrent idempotent drain.

    @Test
    void shouldSerializeConcurrentIdempotentWorkerDrain()
            throws Exception {

        promoteBatchActor();

        var worker = createWorker();

        long version = workerVersion(worker);

        var race = raceOperations(
                () -> drainAsAdministrator(
                        worker,
                        version
                ),

                () -> drainAsAdministrator(
                        worker,
                        version + 1
                ),

                false
        );

        assertTrue(race.firstAccepted());

        assertTrue(race.secondAccepted());

        assertDrainedWorker(
                worker,
                version + 1,
                0
        );

        assertTrue(
                drainAsAdministrator(
                        worker,
                        version + 1
                )
        );

        assertDrainedWorker(
                worker,
                version + 1,
                0
        );
    }

    // Test 5: administrator demotion waits for drain.

    @Test
    void shouldSerializeAdministratorDemotionAfterWorkerDrain()
            throws Exception {

        promoteBatchActor();

        var worker = createWorker();

        long version = workerVersion(worker);

        var race = raceOperations(
                () -> drainAsAdministrator(
                        worker,
                        version
                ),

                this::demoteBatchActor,

                false
        );

        assertTrue(race.firstAccepted());

        assertTrue(race.secondAccepted());

        assertDrainedWorker(
                worker,
                version + 1,
                0
        );

        assertEquals(
                "OPERATOR",

                jdbc.queryForObject(
                        """
                        SELECT role
                        FROM app_users
                        WHERE id = ?
                        """,
                        String.class,
                        actorId
                )
        );
    }

    // Test 6: administrator deactivation waits for drain.

    @Test
    void shouldSerializeAdministratorDeactivationAfterWorkerDrain()
            throws Exception {

        promoteBatchActor();

        var worker = createWorker();

        long version = workerVersion(worker);

        var race = raceOperations(
                () -> drainAsAdministrator(
                        worker,
                        version
                ),

                this::disableCancellationActor,

                false
        );

        assertTrue(race.firstAccepted());

        assertTrue(race.secondAccepted());

        assertDrainedWorker(
                worker,
                version + 1,
                0
        );

        assertEquals(
                Boolean.FALSE,

                jdbc.queryForObject(
                        """
                        SELECT enabled
                        FROM app_users
                        WHERE id = ?
                        """,
                        Boolean.class,
                        actorId
                )
        );
    }

    // Real PostgreSQL audit constraint failure.

    private void verifyDrainAuditPersistenceRollback(
            boolean claimed
    ) {

        assertEquals(
                "taskmesh_test",

                jdbc.queryForObject(
                        "SELECT current_database()",
                        String.class
                )
        );

        promoteBatchActor();

        RecoveryFixture fixture;

        if (claimed) {

            fixture = createCommittedRecoveryFixture();

        } else {

            var worker = createWorker();

            var execution = createExecution();

            var request = createAssignment(
                    worker,
                    execution
            );

            fixture = new RecoveryFixture(
                    worker,
                    execution,
                    request
            );
        }

        var worker = fixture.worker();

        var execution = fixture.execution();

        long version = workerVersion(worker);

        String originalStatus =
                drainWorkerStatus(worker);

        int originalActiveJobs =
                activeJobs(worker);

        var before =
                cancellationRollbackSnapshot(
                        execution,
                        fixture
                );

        var originalGrant =
                grants.findGrant(
                        fixture.request()
                );

        assertEquals(
                claimed,
                originalGrant.isPresent()
        );

        assertEquals(
                0L,
                drainAuditCount(worker)
        );

        String constraint =
                "test_drain_audit_"
                + UUID.randomUUID()
                        .toString()
                        .replace("-", "")
                        .substring(0, 12);

        RuntimeException failure = assertThrows(
                RuntimeException.class,

                () -> transactions.executeWithoutResult(
                        status -> {

                            configureTimeouts();

                            jdbc.execute(
                                    """
                                    ALTER TABLE audit_logs

                                    ADD CONSTRAINT %s

                                    CHECK (
                                        resource_type <> 'WORKER'

                                        OR resource_id <> '%s'

                                        OR action <> 'WORKER_DRAINING'
                                    ) NOT VALID
                                    """.formatted(
                                            constraint,
                                            worker.id()
                                    )
                            );

                            drainAsAdministrator(
                                    worker,
                                    version
                            );
                        }
                )
        );

        assertCancellationConstraintFailure(
                failure,
                constraint
        );

        assertEquals(
                0L,

                jdbc.queryForObject(
                        """
                        SELECT COUNT(*)
                        FROM pg_constraint
                        WHERE conname = ?
                          AND conrelid =
                              'audit_logs'::regclass
                        """,
                        Long.class,
                        constraint
                )
        );

        assertEquals(
                before,

                cancellationRollbackSnapshot(
                        execution,
                        fixture
                )
        );

        assertEquals(
                version,
                workerVersion(worker)
        );

        assertEquals(
                originalStatus,
                drainWorkerStatus(worker)
        );

        assertEquals(
                originalActiveJobs,
                activeJobs(worker)
        );

        assertEquals(
                originalGrant,

                grants.findGrant(
                        fixture.request()
                )
        );

        assertEquals(
                0L,
                drainAuditCount(worker)
        );

        // Same optimistic version remains usable.

        assertTrue(
                drainAsAdministrator(
                        worker,
                        version
                )
        );

        assertDrainedWorker(
                worker,
                version + 1,
                originalActiveJobs
        );

        if (claimed) {

            assertOwner(
                    worker,
                    execution,
                    fixture.request()
            );

            assertEquals(
                    originalGrant,

                    grants.findGrant(
                            fixture.request()
                    )
            );

        } else {

            assertUnclaimed(
                    execution,
                    0L,
                    0
            );

            assertTrue(
                    claims.claim(
                            fixture.request()
                    ).isEmpty()
            );
        }
    }

    // Tests 7 and 8: atomic audit failure rollback.

    @Test
    void shouldRollbackIdleWorkerDrainWhenAuditPersistenceFails() {

        verifyDrainAuditPersistenceRollback(false);
    }

    @Test
    void shouldRollbackOwnedWorkerDrainWhenAuditPersistenceFails() {

        verifyDrainAuditPersistenceRollback(true);
    }

    @Test
    void shouldCommitOwnershipVisibleToIndependentTransaction() {

        WorkerFixture worker = createWorker();

        ExecutionFixture execution =
                createExecution();

        ClaimRequest request =
                createAssignment(worker, execution);

        var claim = claims.claim(
                request
        ).orElseThrow();

        // The claim transaction has already committed.
        var grant = transactions.execute(
                status -> grants.findGrant(
                        request
                ).orElseThrow()
        );

        assertNotNull(grant);

        assertEquals(
                claim.attempt().attemptRowId(),
                grant.attemptId()
        );

        assertEquals(
                claim.attempt().fencingToken(),
                grant.fencingToken()
        );

        assertEquals(
                claim.executionVersion(),
                grant.executionVersion()
        );

        assertOwner(
                worker,
                execution,
                request
        );

        assertEquals(
                1,
                activeJobs(worker)
        );
    }

    @Test
    void shouldAllowOnlyOneConcurrentClaimForSameAssignment()
            throws Exception {

        WorkerFixture worker = createWorker();

        ExecutionFixture execution =
                createExecution();

        ClaimRequest request =
                createAssignment(worker, execution);

        RaceResult result = race(
                request,
                request,
                false
        );

        assertTrue(result.firstAccepted());

        assertFalse(result.secondAccepted());

        assertOwner(
                worker,
                execution,
                request
        );

        assertEquals(
                1,
                activeJobs(worker)
        );
    }

    @Test
    void shouldAllowOnlyOneWorkerToClaimSameExecution()
            throws Exception {

        WorkerFixture firstWorker =
                createWorker();

        WorkerFixture secondWorker =
                createWorker();

        ExecutionFixture execution =
                createExecution();

        ClaimRequest first =
                createAssignment(
                        firstWorker,
                        execution
                );

        ClaimRequest second =
                createAssignment(
                        secondWorker,
                        execution,
                        false
                );

        RaceResult result = race(
                first,
                second,
                false
        );

        assertTrue(result.firstAccepted());

        assertFalse(result.secondAccepted());

        assertOwner(
                firstWorker,
                execution,
                first
        );

        assertEquals(
                1,
                activeJobs(firstWorker)
        );

        assertEquals(
                0,
                activeJobs(secondWorker)
        );

        assertTrue(
                grants.findGrant(second).isEmpty()
        );
    }

    @Test
    void shouldPreventConcurrentClaimsFromExceedingWorkerCapacity()
            throws Exception {

        WorkerFixture worker = createWorker();

        ExecutionFixture firstExecution =
                createExecution();

        ExecutionFixture secondExecution =
                createExecution();

        ClaimRequest first =
                createAssignment(
                        worker,
                        firstExecution
                );

        ClaimRequest second =
                createAssignment(
                        worker,
                        secondExecution
                );

        RaceResult result = race(
                first,
                second,
                false
        );

        assertTrue(result.firstAccepted());

        assertFalse(result.secondAccepted());

        assertOwner(
                worker,
                firstExecution,
                first
        );

        assertUnclaimed(
                secondExecution,
                0L,
                0
        );

        assertEquals(
                1,
                activeJobs(worker)
        );

        assertTrue(
                grants.findGrant(second).isEmpty()
        );
    }

    @Test
    void shouldRollbackEveryMutationAfterCompleteClaim() {

        WorkerFixture worker = createWorker();

        ExecutionFixture execution =
                createExecution();

        ClaimRequest request =
                createAssignment(worker, execution);

        transactions.executeWithoutResult(
                status -> {

                    assertTrue(
                            claims.claim(request)
                                    .isPresent()
                    );

                    // All mutations exist inside
                    // this transaction.
                    assertOwner(
                            worker,
                            execution,
                            request
                    );

                    assertEquals(
                            1,
                            activeJobs(worker)
                    );

                    status.setRollbackOnly();
                }
        );

        // These checks run outside the rolled-back
        // ownership transaction.

        assertEquals(
                "OPEN",

                AssignmentIntentTestFixtures.status(
                        jdbc,
                        request.assignmentEventId()
                )
        );
        assertUnclaimed(
                execution,
                0L,
                0
        );

        assertEquals(
                0,
                activeJobs(worker)
        );

        assertEquals(
                0L,
                workerVersion(worker)
        );

        assertTrue(
                grants.findGrant(request).isEmpty()
        );

        assertPendingAssignment(request);
    }

    @Test
    void shouldAllowWaitingClaimAfterFirstTransactionRollsBack()
            throws Exception {

        WorkerFixture worker =
                createWorker();

        ExecutionFixture execution =
                createExecution();

        ClaimRequest request =
                createAssignment(worker, execution);

        RaceResult result = race(
                request,
                request,
                true
        );

        // The first claim succeeded inside its
        // transaction, but that transaction rolled back.
        assertTrue(result.firstAccepted());

        // The waiting transaction must obtain ownership
        // after the original locks are released.
        assertTrue(result.secondAccepted());

        assertOwner(
                worker,
                execution,
                request
        );

        assertEquals(
                1,
                activeJobs(worker)
        );

        assertEquals(
                1L,
                workerVersion(worker)
        );

        var grant = grants.findGrant(
                request
        ).orElseThrow();

        // Rolled-back ownership does not consume a
        // durable fencing token or attempt number.
        assertEquals(
                1L,
                grant.fencingToken()
        );

        assertEquals(
                1,
                grant.attemptNumber()
        );
    }

    @Test
    void shouldRollbackOnAssignmentBindingConstraintFailure() {

        WorkerFixture worker = createWorker();

        ExecutionFixture execution =
                createExecution();

        ClaimRequest request =
                createAssignment(worker, execution);

        // Intentionally construct inconsistent but
        // schema-valid historical data to provoke
        // a real late-stage database constraint failure.
        Long historicalAttempt = jdbc.queryForObject(
                """
                INSERT INTO execution_attempts (
                    execution_id,
                    worker_id,
                    worker_instance_id,
                    attempt_number,
                    fencing_token,
                    status,
                    started_at,
                    completed_at,
                    assignment_event_id
                )
                VALUES (
                    ?, ?, ?,
                    1,
                    1,
                    'FAILED',
                    clock_timestamp() - interval '90 seconds',
                    clock_timestamp() - interval '80 seconds',
                    ?
                )
                RETURNING id
                """,

                Long.class,

                execution.id(),
                worker.id(),
                worker.instanceId(),
                request.assignmentEventId()
        );

        assertNotNull(historicalAttempt);

        jdbc.update(
                """
                UPDATE job_executions
                SET attempt_count = 1,
                    execution_engine = 'DISTRIBUTED'
                WHERE id = ?
                """,
                execution.id()
        );

        // The coordinator can reserve capacity,
        // create attempt 2 and establish its lease.
        //
        // Binding the already-used assignment must
        // violate V16's unique ownership constraint.
        var failure = assertThrows(
                DataIntegrityViolationException.class,

                () -> claims.claim(request)
        );

        assertTrue(
                failure.getMostSpecificCause()
                        .getMessage()
                        .contains(
                                "uq_execution_attempt_assignment"
                        )
        );

        // The earlier committed fixture remains.
        // Every mutation made by the failed claim
        // must have been reverted.

        assertEquals(
                "OPEN",

                AssignmentIntentTestFixtures.status(
                        jdbc,
                        request.assignmentEventId()
                )
        );
        assertUnclaimed(
                execution,
                1L,
                1
        );

        assertEquals(
                0,
                activeJobs(worker)
        );

        assertEquals(
                0L,
                workerVersion(worker)
        );

        assertEquals(
                historicalAttempt,

                jdbc.queryForObject(
                        """
                        SELECT id
                        FROM execution_attempts
                        WHERE execution_id = ?
                        """,

                        Long.class,

                        execution.id()
                )
        );

        assertPendingAssignment(request);

        assertTrue(
                grants.findGrant(request).isEmpty()
        );
    }

    /**
     * Executes two claims using independent PostgreSQL
     * transactions and database connections.
     *
     * Transaction A establishes ownership and retains
     * its locks until PostgreSQL confirms that
     * transaction B is actually blocked by it.
     */
    private RaceResult race(
            ClaimRequest first,
            ClaimRequest second,
            boolean rollbackFirst
    ) throws Exception {

        return raceOperations(
                () -> claims.claim(first).isPresent(),
                () -> claims.claim(second).isPresent(),
                rollbackFirst
        );
    }



    private DistributedExecutionLeaseRecoveryDiscoveryService.Candidate
    findCancellationRecoveryCandidate(
            RecoveryFixture fixture
    ) {

        return leaseRecoveryDiscovery.discover(100)
                .stream()
                .filter(candidate ->
                        candidate.executionRowId()
                                == fixture.execution().id()
                )
                .findFirst()
                .orElseThrow();
    }

    private void assertExpiredCancellationOwnership(
            RecoveryFixture fixture,
            long expectedWorkerVersion
    ) {

        assertEquals(
                0,
                activeJobs(fixture.worker())
        );

        assertEquals(
                expectedWorkerVersion,
                workerVersion(fixture.worker())
        );

        assertEquals(
                1L,
                countAttempts(fixture.execution())
        );

        assertEquals(
                1L,
                countLeases(fixture.execution())
        );

        assertEquals(
                1L,
                jdbc.queryForObject(
                        """
                        SELECT COUNT(*)

                        FROM execution_attempts a

                        JOIN execution_leases l
                          ON l.attempt_id = a.id

                        WHERE a.execution_id = ?

                          AND a.status = 'ABANDONED'
                          AND a.error_code = 'LEASE_EXPIRED'
                          AND a.completed_at IS NOT NULL
                          AND a.result_payload IS NULL

                          AND l.status = 'EXPIRED'
                          AND l.release_reason = 'LEASE_EXPIRED'
                          AND l.released_at >= l.expires_at

                          AND l.execution_id = a.execution_id
                          AND l.worker_id = a.worker_id
                          AND l.worker_instance_id =
                              a.worker_instance_id
                          AND l.fencing_token = a.fencing_token
                        """,

                        Long.class,
                        fixture.execution().id()
                )
        );
    }

    @Test
    void shouldRejectStaleRecoveryAfterCancellationCommits()
            throws Exception {

        var fixture =
                createCommittedRecoveryFixture();

        expireCommittedOwnership(fixture);

        var execution = fixture.execution();

        var originalCandidate =
                findCancellationRecoveryCandidate(
                        fixture
                );

        long version =
                cancellationVersion(execution);

        long workerVersionBefore =
                workerVersion(fixture.worker());

        assertEquals(
                version,
                originalCandidate.executionVersion()
        );

        var race = raceOperations(
                () -> cancelExecution(
                        execution,
                        version
                ),

                () -> leaseRecovery.recover(
                        originalCandidate
                ),

                false
        );

        assertTrue(race.firstAccepted());

        assertFalse(race.secondAccepted());

        assertRunningCancellationState(
                fixture,
                version + 1
        );

        assertEquals(
                workerVersionBefore,
                workerVersion(fixture.worker())
        );

        // The stale recovery candidate must not mutate
        // attempts, leases or reserved capacity.

        assertFalse(
                leaseRecovery.recover(
                        originalCandidate
                )
        );

        var refreshed =
                findCancellationRecoveryCandidate(
                        fixture
                );

        assertEquals(
                version + 1,
                refreshed.executionVersion()
        );

        assertEquals(
                "CANCEL_REQUESTED",
                refreshed.executionStatus()
        );

        assertTrue(
                leaseRecovery.recover(refreshed)
        );

        assertCancelledState(
                execution,
                version + 2,
                1
        );

        assertExpiredCancellationOwnership(
                fixture,
                workerVersionBefore + 1
        );

        assertCancellationEventCount(
                execution,
                "EXECUTION_CANCEL_REQUESTED",
                1L
        );

        assertCancellationEventCount(
                execution,
                "EXECUTION_TIMED_OUT",
                0L
        );

        assertFalse(
                leaseRecovery.recover(refreshed)
        );

        assertEquals(
                workerVersionBefore + 1,
                workerVersion(fixture.worker())
        );

        assertTrue(
                leaseRecoveryDiscovery.discover(100)
                        .stream()
                        .noneMatch(candidate ->
                                candidate.executionRowId()
                                        == execution.id()
                        )
        );
    }

    @Test
    void shouldRejectStaleCancellationAfterLeaseRecoveryCommits()
            throws Exception {

        var fixture =
                createCommittedRecoveryFixture();

        expireCommittedOwnership(fixture);

        var execution = fixture.execution();

        var candidate =
                findCancellationRecoveryCandidate(
                        fixture
                );

        long version =
                cancellationVersion(execution);

        long workerVersionBefore =
                workerVersion(fixture.worker());

        var race = raceOperations(
                () -> leaseRecovery.recover(
                        candidate
                ),

                () -> cancelExecution(
                        execution,
                        version
                ),

                false,

                "EXECUTION_VERSION_CONFLICT"
        );

        assertTrue(race.firstAccepted());

        assertFalse(race.secondAccepted());

        var timedOut =
                cancellationState(execution);

        assertEquals(
                "TIMED_OUT",
                timedOut.get("status")
        );

        assertEquals(
                version + 1,
                cancellationVersion(execution)
        );

        assertNull(
                timedOut.get("cancellation_requested_at")
        );

        assertNotNull(
                timedOut.get("error_message")
        );

        assertExpiredCancellationOwnership(
                fixture,
                workerVersionBefore + 1
        );

        assertCancellationEventCount(
                execution,
                "EXECUTION_TIMED_OUT",
                1L
        );

        assertCancellationEventCount(
                execution,
                "EXECUTION_CANCEL_REQUESTED",
                0L
        );

        assertCancellationEventCount(
                execution,
                "EXECUTION_CANCELLED",
                0L
        );

        // A fresh request may cancel the retryable
        // timeout without altering historical ownership.

        assertTrue(
                cancelExecution(
                        execution,
                        version + 1
                )
        );

        assertCancelledState(
                execution,
                version + 2,
                1
        );

        assertEquals(
                timedOut.get("error_message"),

                cancellationState(execution)
                        .get("error_message")
        );

        assertExpiredCancellationOwnership(
                fixture,
                workerVersionBefore + 1
        );

        assertCancellationEventCount(
                execution,
                "EXECUTION_TIMED_OUT",
                1L
        );

        assertFalse(
                leaseRecovery.recover(candidate)
        );
    }

    @Test
    void shouldRecoverOwnershipAfterCancellationTransactionRollsBack()
            throws Exception {

        var fixture =
                createCommittedRecoveryFixture();

        expireCommittedOwnership(fixture);

        var execution = fixture.execution();

        var candidate =
                findCancellationRecoveryCandidate(
                        fixture
                );

        long version =
                cancellationVersion(execution);

        long workerVersionBefore =
                workerVersion(fixture.worker());

        var race = raceOperations(
                () -> cancelExecution(
                        execution,
                        version
                ),

                () -> leaseRecovery.recover(
                        candidate
                ),

                true
        );

        assertTrue(race.firstAccepted());

        assertTrue(race.secondAccepted());

        var state = cancellationState(execution);

        assertEquals(
                "TIMED_OUT",
                state.get("status")
        );

        // The rolled-back cancellation did not
        // consume a durable execution version.

        assertEquals(
                version + 1,
                cancellationVersion(execution)
        );

        assertNull(
                state.get("cancellation_requested_at")
        );

        assertNull(
                state.get("completed_at")
        );

        assertExpiredCancellationOwnership(
                fixture,
                workerVersionBefore + 1
        );

        assertCancellationEventCount(
                execution,
                "EXECUTION_CANCEL_REQUESTED",
                0L
        );

        assertCancellationEventCount(
                execution,
                "EXECUTION_CANCELLED",
                0L
        );

        assertCancellationEventCount(
                execution,
                "EXECUTION_TIMED_OUT",
                1L
        );

        assertFalse(
                leaseRecovery.recover(candidate)
        );
    }

    @Test
    void shouldCancelScheduledRetryAfterStaleCancellationIsRejected()
            throws Exception {

        var fixture =
                createCommittedRetryFixture();

        var execution = fixture.execution();

        var candidate =
                findCommittedRetryCandidate(fixture);

        long version =
                cancellationVersion(execution);

        long workerVersionBefore =
                workerVersion(fixture.worker());

        var race = raceOperations(
                () -> retryService.advance(candidate),

                () -> cancelExecution(
                        execution,
                        version
                ),

                false,

                "EXECUTION_VERSION_CONFLICT"
        );

        assertTrue(race.firstAccepted());

        assertFalse(race.secondAccepted());

        var scheduled = cancellationState(execution);

        assertEquals(
                "RETRY_SCHEDULED",
                scheduled.get("status")
        );

        assertEquals(
                version + 1,
                cancellationVersion(execution)
        );

        assertNotNull(
                scheduled.get("next_retry_at")
        );

        assertCancellationEventCount(
                execution,
                "EXECUTION_RETRY_SCHEDULED",
                1L
        );

        assertCancellationEventCount(
                execution,
                "EXECUTION_CANCELLED",
                0L
        );

        assertHistoricalRetryOwnership(fixture);

        assertTrue(
                cancelExecution(
                        execution,
                        version + 1
                )
        );

        assertCancelledState(
                execution,
                version + 2,
                1
        );

        assertEquals(
                scheduled.get("error_message"),

                cancellationState(execution)
                        .get("error_message")
        );

        assertEquals(
                0,
                activeJobs(fixture.worker())
        );

        assertEquals(
                workerVersionBefore,
                workerVersion(fixture.worker())
        );

        assertHistoricalRetryOwnership(fixture);

        assertFalse(
                retryService.advance(candidate)
        );

        assertTrue(
                retryService.discover(100)
                        .stream()
                        .noneMatch(item ->
                                item.executionRowId()
                                        == execution.id()
                        )
        );

        assertCancellationEventCount(
                execution,
                "EXECUTION_RETRY_SCHEDULED",
                1L
        );
    }

    private record LocalCancellationFixture(
            ExecutionFixture execution,

            ExecutionLifecycleService.ClaimedExecution
                    claim
    ) {}

    private LocalCancellationFixture
    createLocalManualCancellationFixture() {

        var execution = createExecution();

        // Reuse the existing tracked fixture and cleanup,
        // but exercise the manual execution contract.

        assertEquals(
                1,

                jdbc.update(
                        """
                        UPDATE job_executions

                        SET trigger_type = 'MANUAL',
                            triggered_by = ?

                        WHERE id = ?
                          AND status = 'QUEUED'
                          AND attempt_count = 0
                          AND execution_engine IS NULL
                        """,

                        actorId,
                        execution.id()
                )
        );

        var claim = localLifecycle.claim(
                jobId,
                execution.id(),
                java.time.Instant.now()
        ).orElseThrow();

        assertEquals(
                "LOCAL",
                executionEngine(execution)
        );

        assertEquals(
                "RUNNING",
                cancellationState(execution)
                        .get("status")
        );

        assertEquals(
                claim.version().longValue(),
                cancellationVersion(execution)
        );

        return new LocalCancellationFixture(
                execution,
                claim
        );
    }

    private com.taskmesh.common.execution.HandlerExecutionOutcome
    localCancellationRaceOutcome(boolean timeout) {

        if (timeout) {

            return com.taskmesh.common.execution
                    .HandlerExecutionOutcome.failure(
                            com.taskmesh.common.execution
                                    .JobHandlerException.Code.TIMED_OUT,

                            "Controlled concurrency timeout"
                    );
        }

        return com.taskmesh.common.execution
                .HandlerExecutionOutcome.success(
                        com.taskmesh.common.execution
                                .JobHandlerResult.success(
                                        Map.of(
                                                "processed",
                                                true
                                        )
                                )
                );
    }

    private boolean completeLocalCancellationRace(
            LocalCancellationFixture fixture,
            boolean timeout
    ) {

        var claim = fixture.claim();

        var finishedAt =
                claim.startedAt().plusSeconds(
                        timeout ? 300 : 1
                );

        return localOutcomeService.complete(
                claim,
                localCancellationRaceOutcome(timeout),
                finishedAt

        ) == ExecutionOutcomeService.Result.APPLIED;
    }

    private void verifyLocalCancellationOutcomeRace(
            boolean cancellationFirst,
            boolean timeout
    ) throws Exception {

        var fixture =
                createLocalManualCancellationFixture();

        var execution = fixture.execution();

        long version =
                cancellationVersion(execution);

        RaceResult race;

        if (cancellationFirst) {

            race = raceOperations(
                    () -> cancelExecution(
                            execution,
                            version
                    ),

                    () -> completeLocalCancellationRace(
                            fixture,
                            timeout
                    ),

                    false
            );

            assertTrue(race.firstAccepted());
            assertTrue(race.secondAccepted());

            assertCancelledState(
                    execution,
                    version + 2,
                    1
            );

            assertCancellationEventCount(
                    execution,
                    "EXECUTION_CANCEL_REQUESTED",
                    1L
            );

            assertCancellationEventCount(
                    execution,
                    "EXECUTION_SUCCEEDED",
                    0L
            );

            assertCancellationEventCount(
                    execution,
                    "EXECUTION_TIMED_OUT",
                    0L
            );

        } else {

            race = raceOperations(
                    () -> completeLocalCancellationRace(
                            fixture,
                            timeout
                    ),

                    () -> cancelExecution(
                            execution,
                            version
                    ),

                    false,

                    "EXECUTION_VERSION_CONFLICT"
            );

            assertTrue(race.firstAccepted());
            assertFalse(race.secondAccepted());

            var outcome = cancellationState(execution);

            assertEquals(
                    timeout ? "TIMED_OUT" : "SUCCEEDED",
                    outcome.get("status")
            );

            assertEquals(
                    version + 1,
                    cancellationVersion(execution)
            );

            assertNull(
                    outcome.get("cancellation_requested_at")
            );

            assertCancellationEventCount(
                    execution,
                    "EXECUTION_CANCEL_REQUESTED",
                    0L
            );

            assertCancellationEventCount(
                    execution,
                    "EXECUTION_CANCELLED",
                    0L
            );

            assertCancellationEventCount(
                    execution,

                    timeout
                            ? "EXECUTION_TIMED_OUT"
                            : "EXECUTION_SUCCEEDED",

                    1L
            );

            if (timeout) {

                assertNull(outcome.get("completed_at"));

                assertNotNull(outcome.get("error_message"));

                assertTrue(
                        cancelExecution(
                                execution,
                                version + 1
                        )
                );

                assertCancelledState(
                        execution,
                        version + 2,
                        1
                );

                assertEquals(
                        outcome.get("error_message"),

                        cancellationState(execution)
                                .get("error_message")
                );

            } else {

                assertNotNull(
                        outcome.get("completed_at")
                );

                assertNotNull(
                        outcome.get("result_payload")
                );

                var rejected = assertThrows(
                        ExecutionApiException.class,

                        () -> cancelExecution(
                                execution,
                                version + 1
                        )
                );

                assertEquals(
                        "INVALID_EXECUTION_TRANSITION",
                        rejected.getErrorCode()
                );

                assertEquals(
                        outcome,
                        cancellationState(execution)
                );
            }
        }

        assertEquals(
                "LOCAL",
                executionEngine(execution)
        );

        // Local execution must not create distributed
        // attempt ownership or worker leases.

        assertEquals(
                0L,
                countAttempts(execution)
        );

        assertEquals(
                0L,
                countLeases(execution)
        );

        var beforeDuplicate =
                cancellationState(execution);

        assertFalse(
                completeLocalCancellationRace(
                        fixture,
                        timeout
                )
        );

        assertEquals(
                beforeDuplicate,
                cancellationState(execution)
        );

        assertCancellationEventCount(
                execution,
                "EXECUTION_CANCELLED",

                cancellationFirst || timeout
                        ? 1L
                        : 0L
        );

        assertCancellationEventCount(
                execution,
                "EXECUTION_SUCCEEDED",

                !cancellationFirst && !timeout
                        ? 1L
                        : 0L
        );

        assertCancellationEventCount(
                execution,
                "EXECUTION_TIMED_OUT",

                !cancellationFirst && timeout
                        ? 1L
                        : 0L
        );
    }

    @Test
    void shouldApplyLocalCancellationBeforeWaitingSuccess()
            throws Exception {

        verifyLocalCancellationOutcomeRace(
                true,
                false
        );
    }

    @Test
    void shouldPreserveLocalSuccessCommittedBeforeCancellation()
            throws Exception {

        verifyLocalCancellationOutcomeRace(
                false,
                false
        );
    }

    @Test
    void shouldApplyLocalCancellationBeforeWaitingTimeout()
            throws Exception {

        verifyLocalCancellationOutcomeRace(
                true,
                true
        );
    }

    @Test
    void shouldPreserveLocalTimeoutHistoryBeforeFreshCancellation()
            throws Exception {

        verifyLocalCancellationOutcomeRace(
                false,
                true
        );
    }



    private List<List<String>> cancellationOwnershipSnapshot(
            ExecutionFixture execution,
            RecoveryFixture fixture
    ) {

        List<List<String>> snapshot = new ArrayList<>();

        snapshot.add(jdbc.queryForList(
                """
                SELECT to_jsonb(t)::text
                FROM execution_attempts t
                WHERE execution_id = ?
                ORDER BY 1
                """,
                String.class,
                execution.id()
        ));

        snapshot.add(jdbc.queryForList(
                """
                SELECT to_jsonb(t)::text
                FROM execution_leases t
                WHERE execution_id = ?
                ORDER BY 1
                """,
                String.class,
                execution.id()
        ));

        snapshot.add(jdbc.queryForList(
                """
                SELECT to_jsonb(t)::text
                FROM execution_assignment_intents t
                WHERE execution_row_id = ?
                ORDER BY 1
                """,
                String.class,
                execution.id()
        ));

        snapshot.add(jdbc.queryForList(
                """
                SELECT to_jsonb(t)::text
                FROM worker_result_inbox t
                WHERE execution_row_id = ?
                ORDER BY 1
                """,
                String.class,
                execution.id()
        ));

        if (fixture != null) {

            snapshot.add(jdbc.queryForList(
                    """
                    SELECT to_jsonb(t)::text
                    FROM workers t
                    WHERE id = ?
                    """,
                    String.class,
                    fixture.worker().id()
            ));

            snapshot.add(jdbc.queryForList(
                    """
                    SELECT to_jsonb(t)::text
                    FROM worker_assignment_inbox t
                    WHERE event_id = ?
                    """,
                    String.class,
                    fixture.request().assignmentEventId()
            ));
        }

        return snapshot;
    }

    private List<List<String>> cancellationRollbackSnapshot(
            ExecutionFixture execution,
            RecoveryFixture fixture
    ) {

        List<List<String>> snapshot = new ArrayList<>();

        snapshot.add(jdbc.queryForList(
                """
                SELECT to_jsonb(t)::text
                FROM job_executions t
                WHERE id = ?
                """,
                String.class,
                execution.id()
        ));

        snapshot.add(jdbc.queryForList(
                """
                SELECT to_jsonb(t)::text
                FROM audit_logs t
                WHERE resource_type = 'EXECUTION'
                  AND resource_id = ?
                ORDER BY 1
                """,
                String.class,
                execution.executionId().toString()
        ));

        snapshot.add(jdbc.queryForList(
                """
                SELECT to_jsonb(t)::text
                FROM outbox_events t
                WHERE aggregate_type = 'EXECUTION'
                  AND aggregate_id::text = ?
                ORDER BY 1
                """,
                String.class,
                execution.executionId().toString()
        ));

        snapshot.addAll(
                cancellationOwnershipSnapshot(
                        execution,
                        fixture
                )
        );

        return snapshot;
    }

    private void assertCancellationConstraintFailure(
            RuntimeException failure,
            String constraint
    ) {

        Throwable cause = failure;

        while (cause != null) {

            if (cause instanceof java.sql.SQLException sql
                    && "23514".equals(sql.getSQLState())
                    && sql.getMessage() != null
                    && sql.getMessage().contains(constraint)) {

                return;
            }

            cause = cause.getCause();
        }

        fail(
                "Expected PostgreSQL CHECK constraint failure: "
                        + constraint,
                failure
        );
    }

    private void verifyCancellationPersistenceRollback(
            String initialStatus,
            boolean failAudit
    ) {

        assertEquals(
                "taskmesh_test",
                jdbc.queryForObject(
                        "SELECT current_database()",
                        String.class
                )
        );

        RecoveryFixture fixture;

        ExecutionFixture execution;

        switch (initialStatus) {

            case "QUEUED" -> {

                fixture = null;

                execution = createExecution();
            }

            case "RUNNING" -> {

                fixture =
                        createCommittedRecoveryFixture();

                execution = fixture.execution();
            }

            case "RETRY_SCHEDULED" -> {

                fixture =
                        createCommittedRetryFixture();

                execution = fixture.execution();

                assertTrue(
                        retryService.advance(
                                findCommittedRetryCandidate(
                                        fixture
                                )
                        )
                );
            }

            default -> throw new IllegalArgumentException(
                    "Unsupported rollback fixture"
            );
        }

        var stateBefore =
                cancellationState(execution);

        assertEquals(
                initialStatus,
                stateBefore.get("status")
        );

        long version =
                cancellationVersion(execution);

        int attempts =
                ((Number) stateBefore.get("attempt_count"))
                        .intValue();

        boolean running =
                "RUNNING".equals(initialStatus);

        String action = running

                ? "EXECUTION_CANCEL_REQUESTED"

                : "EXECUTION_CANCELLED";

        if ("RETRY_SCHEDULED".equals(initialStatus)) {

            assertNotNull(
                    stateBefore.get("next_retry_at")
            );

            assertNotNull(
                    stateBefore.get("error_message")
            );
        }

        var before = cancellationRollbackSnapshot(
                execution,
                fixture
        );

        var ownershipBefore =
                cancellationOwnershipSnapshot(
                        execution,
                        fixture
                );

        String constraint =
                "chk_test_cancel_"
                        + UUID.randomUUID()
                                .toString()
                                .replace("-", "");

        String table = failAudit

                ? "audit_logs"

                : "outbox_events";

        String predicate = failAudit

                ? """
                  resource_type <> 'EXECUTION'
                  OR resource_id <> '%s'
                  OR action <> '%s'
                  """.formatted(
                          execution.executionId(),
                          action
                  )

                : """
                  aggregate_type <> 'EXECUTION'
                  OR aggregate_id::text <> '%s'
                  OR event_type <> '%s'
                  """.formatted(
                          execution.executionId(),
                          action
                  );

        RuntimeException failure = assertThrows(
                RuntimeException.class,

                () -> transactions.executeWithoutResult(
                        transaction -> {

                            configureTimeouts();

                            assertEquals(
                                    "taskmesh_test",

                                    jdbc.queryForObject(
                                            "SELECT current_database()",
                                            String.class
                                    )
                            );

                            /*
                             * Reject only this execution's
                             * cancellation audit or outbox row.
                             *
                             * PostgreSQL rolls back both the
                             * temporary constraint and all
                             * cancellation changes.
                             */

                            jdbc.execute(
                                    """
                                    ALTER TABLE %s
                                    ADD CONSTRAINT %s
                                    CHECK (%s)
                                    NOT VALID
                                    """.formatted(
                                            table,
                                            constraint,
                                            predicate
                                    )
                            );

                            cancelExecution(
                                    execution,
                                    version
                            );
                        }
                )
        );

        // Reject unrelated exceptions as test success.

        assertCancellationConstraintFailure(
                failure,
                constraint
        );

        // Confirm that transactional DDL was rolled back.

        assertEquals(
                0L,

                jdbc.queryForObject(
                        """
                        SELECT COUNT(*)

                        FROM pg_constraint

                        WHERE conname = ?

                          AND conrelid =
                              CAST(? AS regclass)
                        """,
                        Long.class,
                        constraint,
                        table
                )
        );

        // Compare complete persisted rows, not merely
        // the execution's status.

        assertEquals(
                before,

                cancellationRollbackSnapshot(
                        execution,
                        fixture
                ),

                "Cancellation transaction did not fully roll back"
        );

        assertEquals(
                version,
                cancellationVersion(execution)
        );

        assertCancellationEventCount(
                execution,
                "EXECUTION_CANCEL_REQUESTED",
                0L
        );

        assertCancellationEventCount(
                execution,
                "EXECUTION_CANCELLED",
                0L
        );

        // Retry with exactly the same expected version.
        // The failed operation must not consume it.

        assertTrue(
                cancelExecution(
                        execution,
                        version
                )
        );

        if (running) {

            assertNotNull(fixture);

            assertRunningCancellationState(
                    fixture,
                    version + 1
            );

        } else {

            assertCancelledState(
                    execution,
                    version + 1,
                    attempts
            );

            assertEquals(
                    stateBefore.get("error_message"),

                    cancellationState(execution)
                            .get("error_message")
            );
        }

        // Neither successful cancellation initiation nor
        // immediate cancellation may rewrite ownership.

        assertEquals(
                ownershipBefore,

                cancellationOwnershipSnapshot(
                        execution,
                        fixture
                )
        );

        assertCancellationEventCount(
                execution,
                action,
                1L
        );

        if ("RETRY_SCHEDULED".equals(initialStatus)) {

            assertNotNull(fixture);

            assertHistoricalRetryOwnership(fixture);

            assertNull(
                    cancellationState(execution)
                            .get("next_retry_at")
            );

            assertCancellationEventCount(
                    execution,
                    "EXECUTION_RETRY_SCHEDULED",
                    1L
            );
        }
    }

    @Test
    void shouldRollbackQueuedCancellationWhenAuditFails() {

        verifyCancellationPersistenceRollback(
                "QUEUED",
                true
        );
    }

    @Test
    void shouldRollbackQueuedCancellationWhenOutboxFails() {

        verifyCancellationPersistenceRollback(
                "QUEUED",
                false
        );
    }

    @Test
    void shouldRollbackRunningCancellationWhenAuditFails() {

        verifyCancellationPersistenceRollback(
                "RUNNING",
                true
        );
    }

    @Test
    void shouldRollbackRunningCancellationWhenOutboxFails() {

        verifyCancellationPersistenceRollback(
                "RUNNING",
                false
        );
    }

    @Test
    void shouldRollbackScheduledRetryCancellationWhenAuditFails() {

        verifyCancellationPersistenceRollback(
                "RETRY_SCHEDULED",
                true
        );
    }

    @Test
    void shouldRollbackScheduledRetryCancellationWhenOutboxFails() {

        verifyCancellationPersistenceRollback(
                "RETRY_SCHEDULED",
                false
        );
    }



    private ExecutionDtos.ExecutionResponse retryAsActor(
            ExecutionFixture execution,
            long expectedVersion
    ) {

        var previous = SecurityContextHolder.getContext();

        Jwt jwt = Jwt.withTokenValue(
                        "manual-retry-integration-test"
                )
                .header("alg", "none")
                .subject(actorId.toString())
                .build();

        var authentication = new JwtAuthenticationToken(
                jwt,
                List.of(
                        new SimpleGrantedAuthority(
                                "ROLE_OPERATOR"
                        )
                )
        );

        var context =
                SecurityContextHolder.createEmptyContext();

        context.setAuthentication(authentication);

        SecurityContextHolder.setContext(context);

        try {

            return cancellationService.retry(
                    execution.executionId(),

                    new ExecutionDtos.ManualRetryRequest(
                            expectedVersion
                    )
            );

        } finally {

            SecurityContextHolder.setContext(previous);
        }
    }

    private long manualRetryAuditCount(
            ExecutionFixture execution
    ) {

        return jdbc.queryForObject(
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
                execution.executionId().toString(),
                actorId
        );
    }

    private long manualRetryOutboxCount(
            ExecutionFixture execution,
            String eventType
    ) {

        return jdbc.queryForObject(
                """
                SELECT COUNT(*)
                FROM outbox_events
                WHERE aggregate_type = 'EXECUTION'
                  AND aggregate_id::text = ?
                  AND event_type = ?
                """,
                Long.class,
                execution.executionId().toString(),
                eventType
        );
    }

    private ExecutionDtos.ExecutionResponse
    assertManualRetryTransition(
            ExecutionFixture execution,
            ExecutionStatus target
    ) {

        long version = cancellationVersion(execution);

        var before = cancellationState(execution);

        int attempts =
                ((Number) before.get("attempt_count"))
                        .intValue();

        long auditCount =
                manualRetryAuditCount(execution);

        String eventType =
                target == ExecutionStatus.QUEUED

                        ? "EXECUTION_QUEUED"

                        : "EXECUTION_RETRY_SCHEDULED";

        long eventCount =
                manualRetryOutboxCount(
                        execution,
                        eventType
                );

        var response = retryAsActor(
                execution,
                version
        );

        assertEquals(
                execution.executionId(),
                response.executionId()
        );

        assertEquals(target, response.status());

        assertEquals(
                version + 1,
                response.version().longValue()
        );

        assertEquals(
                attempts,
                response.attemptCount()
        );

        assertEquals(
                target.name(),
                cancellationState(execution).get("status")
        );

        assertEquals(
                version + 1,
                cancellationVersion(execution)
        );

        assertEquals(
                auditCount + 1,
                manualRetryAuditCount(execution)
        );

        assertEquals(
                eventCount + 1,
                manualRetryOutboxCount(
                        execution,
                        eventType
                )
        );

        // The coordinator generates the lifecycle
        // event; the user audit is not another event.

        assertEquals(
                0L,
                manualRetryOutboxCount(
                        execution,
                        "EXECUTION_MANUAL_RETRY"
                )
        );

        if (target == ExecutionStatus.RETRY_SCHEDULED) {

            assertNotNull(response.nextRetryAt());

            assertEquals(
                    response.nextRetryAt(),
                    response.availableAt()
            );

            assertEquals(
                    before.get("error_message"),
                    response.errorMessage()
            );

            assertNotNull(response.startedAt());

            assertNull(response.completedAt());

        } else {

            assertNull(response.nextRetryAt());
            assertNull(response.startedAt());
            assertNull(response.completedAt());
            assertNull(response.resultPayload());
            assertNull(response.errorMessage());

            assertNotNull(response.queuedAt());
        }

        return response;
    }

    private void makeManualRetryDue(
            ExecutionFixture execution
    ) {

        // Test-only time advancement. No sleep and
        // no changes to production retry policy.

        assertEquals(
                1,
                jdbc.update(
                        """
                        WITH stamp AS MATERIALIZED (
                            SELECT clock_timestamp()
                                    - interval '1 second'
                                    AS ts
                        )

                        UPDATE job_executions e

                        SET next_retry_at = stamp.ts,
                            available_at = stamp.ts

                        FROM stamp

                        WHERE e.id = ?
                          AND e.status = 'RETRY_SCHEDULED'
                        """,
                        execution.id()
                )
        );
    }

    private void assertManualRetryRejected(
            ExecutionFixture execution,
            RecoveryFixture ownership,
            String expectedCode
    ) {

        long version = cancellationVersion(execution);

        var before = cancellationRollbackSnapshot(
                execution,
                ownership
        );

        var rejected = assertThrows(
                ExecutionApiException.class,

                () -> retryAsActor(
                        execution,
                        version
                )
        );

        assertEquals(
                expectedCode,
                rejected.getErrorCode()
        );

        assertEquals(
                before,
                cancellationRollbackSnapshot(
                        execution,
                        ownership
                )
        );

        assertEquals(
                version,
                cancellationVersion(execution)
        );
    }

    private LocalCancellationFixture
    createManualRetryLocalFailure(
            boolean timeout
    ) {

        var fixture =
                createLocalManualCancellationFixture();

        var failureCode = timeout

                ? com.taskmesh.common.execution
                    .JobHandlerException.Code.TIMED_OUT

                : com.taskmesh.common.execution
                    .JobHandlerException.Code.TRANSIENT_FAILURE;

        var finishedAt = timeout

                ? fixture.claim()
                    .startedAt().plusSeconds(300)

                : java.time.Instant.now();

        assertEquals(
                ExecutionOutcomeService.Result.APPLIED,

                localOutcomeService.complete(
                        fixture.claim(),

                        com.taskmesh.common.execution
                            .HandlerExecutionOutcome.failure(
                                    failureCode,
                                    "Manual retry integration failure"
                            ),

                        finishedAt
                )
        );

        assertEquals(
                timeout ? "TIMED_OUT" : "FAILED",

                cancellationState(
                        fixture.execution()
                ).get("status")
        );

        return fixture;
    }

    private void verifyManualLocalRetryLifecycle(
            boolean timeout
    ) {

        var fixture =
                createManualRetryLocalFailure(timeout);

        var execution = fixture.execution();

        long initialVersion =
                cancellationVersion(execution);

        var scheduled = assertManualRetryTransition(
                execution,
                ExecutionStatus.RETRY_SCHEDULED
        );

        assertEquals(1, scheduled.attemptCount());

        assertEquals(
                initialVersion + 1,
                scheduled.version().longValue()
        );

        assertManualRetryRejected(
                execution,
                null,
                "EXECUTION_RETRY_NOT_DUE"
        );

        makeManualRetryDue(execution);

        var queued = assertManualRetryTransition(
                execution,
                ExecutionStatus.QUEUED
        );

        assertEquals(1, queued.attemptCount());

        assertEquals(
                initialVersion + 2,
                queued.version().longValue()
        );

        var secondClaim = localLifecycle.claim(
                jobId,
                execution.id(),
                java.time.Instant.now()
        ).orElseThrow();

        assertEquals(
                execution.executionId(),
                secondClaim.executionId()
        );

        assertEquals(
                2,
                secondClaim.attemptNumber()
        );

        assertEquals(
                initialVersion + 3,
                secondClaim.version().longValue()
        );

        assertEquals(
                "LOCAL",
                executionEngine(execution)
        );

        assertEquals(
                "RUNNING",
                cancellationState(execution).get("status")
        );

        // A result belonging to attempt 1 cannot
        // complete the newly claimed attempt.

        assertFalse(
                completeLocalCancellationRace(
                        fixture,
                        false
                )
        );

        assertEquals(
                "RUNNING",
                cancellationState(execution).get("status")
        );

        assertEquals(
                initialVersion + 3,
                cancellationVersion(execution)
        );

        assertEquals(
                2L,
                manualRetryAuditCount(execution)
        );

        assertEquals(
                0L,
                countAttempts(execution)
        );

        assertEquals(
                0L,
                countLeases(execution)
        );
    }

    @Test
    void shouldManuallyRetryAndReclaimLocalFailure() {

        verifyManualLocalRetryLifecycle(false);
    }

    @Test
    void shouldManuallyRetryAndReclaimLocalTimeout() {

        verifyManualLocalRetryLifecycle(true);
    }

    @Test
    void shouldManuallyRetryDistributedFailureWithNewFence() {

        var fixture =
                createCommittedRetryFixture();

        var execution = fixture.execution();

        var historyBefore =
                cancellationOwnershipSnapshot(
                        execution,
                        fixture
                );

        long initialVersion =
                cancellationVersion(execution);

        long workerVersionBefore =
                workerVersion(fixture.worker());

        long originalFence =
                jdbc.queryForObject(
                        """
                        SELECT fencing_token
                        FROM execution_attempts
                        WHERE execution_id = ?
                          AND attempt_number = 1
                        """,
                        Long.class,
                        execution.id()
                );

        // Direct lookup must resolve only the exact
        // execution and optimistic version.

        assertTrue(
                retryService.findManualRetryCandidate(
                        execution.id(),
                        execution.executionId(),
                        initialVersion
                ).isPresent()
        );

        assertTrue(
                retryService.findManualRetryCandidate(
                        execution.id(),
                        UUID.randomUUID(),
                        initialVersion
                ).isEmpty()
        );

        assertTrue(
                retryService.findManualRetryCandidate(
                        execution.id(),
                        execution.executionId(),
                        initialVersion + 1
                ).isEmpty()
        );

        var scheduled = assertManualRetryTransition(
                execution,
                ExecutionStatus.RETRY_SCHEDULED
        );

        assertEquals(1, scheduled.attemptCount());

        assertEquals(
                historyBefore,

                cancellationOwnershipSnapshot(
                        execution,
                        fixture
                )
        );

        assertHistoricalRetryOwnership(fixture);

        assertManualRetryRejected(
                execution,
                fixture,
                "EXECUTION_RETRY_NOT_DUE"
        );

        makeManualRetryDue(execution);

        var queued = assertManualRetryTransition(
                execution,
                ExecutionStatus.QUEUED
        );

        assertEquals(1, queued.attemptCount());

        assertEquals(
                initialVersion + 2,
                queued.version().longValue()
        );

        assertEquals(
                historyBefore,

                cancellationOwnershipSnapshot(
                        execution,
                        fixture
                )
        );

        assertEquals(
                workerVersionBefore,
                workerVersion(fixture.worker())
        );

        assertEquals(
                0,
                activeJobs(fixture.worker())
        );

        // The original assignment must remain stale.

        assertTrue(
                claims.claim(fixture.request()).isEmpty()
        );

        // Establish a new authorized assignment using
        // the new queue version and a fresh worker.

        // Capture the finalized lease before establishing
        // the next ownership generation.

        var originalLease = jdbc.queryForMap(
                """
                SELECT id,
                       lease_id,
                       attempt_id,
                       fencing_token,
                       version,
                       status

                FROM execution_leases
                WHERE execution_id = ?
                """,
                execution.id()
        );

        assertEquals(
                "RELEASED",
                originalLease.get("status")
        );

        var replacementWorker = createWorker();

        var replacement = createAssignment(
                replacementWorker,
                execution,
                false
        );

        assertEquals(
                1,

                jdbc.update(
                        """
                        UPDATE worker_assignment_inbox
                        SET expected_execution_version = ?
                        WHERE event_id = ?
                          AND status = 'PENDING'
                        """,
                        queued.version(),
                        replacement.assignmentEventId()
                )
        );

        AssignmentIntentTestFixtures.authorizeReceipt(
                jdbc,
                replacement.assignmentEventId()
        );

        var secondClaim =
                claims.claim(replacement).orElseThrow();

        var secondGrant =
                grants.findGrant(replacement).orElseThrow();

        assertEquals(
                2,
                secondGrant.attemptNumber()
        );

        assertTrue(
                secondGrant.fencingToken() > originalFence
        );

        assertEquals(
                secondClaim.attempt().attemptRowId(),
                secondGrant.attemptId()
        );

        assertEquals(
                secondClaim.attempt().fencingToken(),
                secondGrant.fencingToken()
        );

        assertEquals(
                secondClaim.executionVersion(),
                secondGrant.executionVersion()
        );

        assertEquals(
                execution.executionId(),
                secondGrant.executionId()
        );

        assertEquals(
                replacement.assignmentEventId(),
                secondGrant.assignmentEventId()
        );

        assertEquals(
                replacementWorker.workerId(),
                secondGrant.workerId()
        );

        assertEquals(
                replacementWorker.instanceId(),
                secondGrant.workerInstanceId()
        );

        assertEquals(
                initialVersion + 3,
                cancellationVersion(execution)
        );

        assertEquals(
                "RUNNING",
                cancellationState(execution).get("status")
        );

        assertEquals(2L, countAttempts(execution));

        // The lease table represents current ownership.
        // Subsequent claims reuse the finalized lease row.

        assertEquals(1L, countLeases(execution));

        var currentLease = jdbc.queryForMap(
                """
                SELECT id,
                       lease_id,
                       attempt_id,
                       worker_id,
                       worker_instance_id,
                       fencing_token,
                       version,
                       status,
                       released_at,
                       release_reason

                FROM execution_leases
                WHERE execution_id = ?
                """,
                execution.id()
        );

        // The database row is reused.

        assertEquals(
                originalLease.get("id"),
                currentLease.get("id")
        );

        // The ownership generation must change.

        assertNotEquals(
                originalLease.get("lease_id"),
                currentLease.get("lease_id")
        );

        assertNotEquals(
                originalLease.get("attempt_id"),
                currentLease.get("attempt_id")
        );

        assertEquals(
                "ACTIVE",
                currentLease.get("status")
        );

        assertEquals(
                secondGrant.attemptId(),
                ((Number) currentLease.get("attempt_id"))
                        .longValue()
        );

        assertEquals(
                secondGrant.fencingToken(),
                ((Number) currentLease.get("fencing_token"))
                        .longValue()
        );

        assertEquals(
                replacementWorker.id(),
                ((Number) currentLease.get("worker_id"))
                        .longValue()
        );

        assertEquals(
                replacementWorker.instanceId(),
                currentLease.get("worker_instance_id")
        );

        assertEquals(
                ((Number) originalLease.get("version"))
                        .longValue() + 1,

                ((Number) currentLease.get("version"))
                        .longValue()
        );

        assertNull(currentLease.get("released_at"));

        assertNull(currentLease.get("release_reason"));

        // Verify the precise committed lease identity.

        assertEquals(
                secondClaim.lease().leaseRowId(),

                ((Number) currentLease.get("id"))
                        .longValue()
        );

        assertEquals(
                secondClaim.lease().leaseId(),
                currentLease.get("lease_id")
        );

        // Historical attempts and result receipts remain
        // immutable even though the current lease moves
        // to the new ownership generation.

        var historyAfterClaim =
                cancellationOwnershipSnapshot(
                        execution,
                        fixture
                );

        assertEquals(
                2,
                historyAfterClaim.get(0).size()
        );

        assertTrue(
                historyAfterClaim.get(0)
                        .containsAll(historyBefore.get(0)),

                "Original attempt was modified"
        );

        assertEquals(
                historyBefore.get(3),
                historyAfterClaim.get(3),

                "Historical result receipt was modified"
        );

        assertTrue(
                historyAfterClaim.get(2)
                        .containsAll(historyBefore.get(2)),

                "Historical assignment intent was modified"
        );

        assertEquals(
                historyBefore.get(4),
                historyAfterClaim.get(4),

                "Original worker was modified"
        );

        // Verify the original failed attempt independently
        // of the lease, which now belongs to attempt 2.

        assertEquals(
                1L,

                jdbc.queryForObject(
                        """
                        SELECT COUNT(*)

                        FROM execution_attempts a

                        JOIN worker_result_inbox r
                          ON r.attempt_id = a.id

                        WHERE a.execution_id = ?
                          AND a.attempt_number = 1
                          AND a.status = 'FAILED'
                          AND a.error_code = 'TRANSIENT_FAILURE'
                          AND a.completed_at IS NOT NULL
                          AND a.fencing_token = ?
                          AND r.status = 'APPLIED'
                        """,

                        Long.class,
                        execution.id(),
                        originalFence
                )
        );

        assertEquals(
                "CLAIMED",

                AssignmentIntentTestFixtures.status(
                        jdbc,
                        fixture.request().assignmentEventId()
                )
        );

        assertTrue(
                grants.findGrant(fixture.request())
                        .isEmpty()
        );

        assertTrue(
                grants.findGrant(replacement)
                        .isPresent()
        );

        assertEquals(
                0,
                activeJobs(fixture.worker())
        );

        assertEquals(
                1,
                activeJobs(replacementWorker)
        );

        assertEquals(
                2L,
                manualRetryAuditCount(execution)
        );
    }

    @Test
    void shouldManuallyRetryRecoveredExpiredOwnership() {

        var fixture =
                createCommittedRecoveryFixture();

        expireCommittedOwnership(fixture);

        assertTrue(
                leaseRecovery.recover(
                        findCancellationRecoveryCandidate(
                                fixture
                        )
                )
        );

        var execution = fixture.execution();

        assertEquals(
                "TIMED_OUT",
                cancellationState(execution).get("status")
        );

        long workerVersionBefore =
                workerVersion(fixture.worker());

        var historyBefore =
                cancellationOwnershipSnapshot(
                        execution,
                        fixture
                );

        assertManualRetryTransition(
                execution,
                ExecutionStatus.RETRY_SCHEDULED
        );

        makeManualRetryDue(execution);

        var queued = assertManualRetryTransition(
                execution,
                ExecutionStatus.QUEUED
        );

        assertEquals(1, queued.attemptCount());

        assertEquals(
                historyBefore,

                cancellationOwnershipSnapshot(
                        execution,
                        fixture
                )
        );

        assertExpiredCancellationOwnership(
                fixture,
                workerVersionBefore
        );

        assertEquals(
                2L,
                manualRetryAuditCount(execution)
        );

        assertTrue(
                claims.claim(fixture.request()).isEmpty()
        );
    }

    @Test
    void shouldRejectManualRetryWithUnresolvedAssignmentIntent() {

        var fixture =
                createCommittedRetryFixture();

        // Deliberately simulate inconsistent historical
        // ownership. The coordinator must fail closed.

        assertEquals(
                1,

                jdbc.update(
                        """
                        UPDATE execution_assignment_intents
                        SET status = 'OPEN',
                            closed_at = NULL,
                            close_reason = NULL
                        WHERE event_id = ?
                          AND status = 'CLAIMED'
                        """,
                        fixture.request().assignmentEventId()
                )
        );

        assertManualRetryRejected(
                fixture.execution(),
                fixture,
                "EXECUTION_RETRY_UNAVAILABLE"
        );

        assertEquals(
                0L,
                manualRetryAuditCount(
                        fixture.execution()
                )
        );
    }

    @Test
    void shouldRejectManualRetryWithExhaustedDistributedBudget() {

        var fixture =
                createCommittedRetryFixture();

        assertEquals(
                1,

                jdbc.update(
                        """
                        UPDATE job_executions
                        SET max_retries = 0,
                            version = version + 1
                        WHERE id = ?
                          AND status = 'FAILED'
                          AND attempt_count = 1
                        """,
                        fixture.execution().id()
                )
        );

        assertManualRetryRejected(
                fixture.execution(),
                fixture,
                "INVALID_EXECUTION_TRANSITION"
        );

        assertHistoricalRetryOwnership(fixture);
    }

    private void verifyManualRetryQueueAdmission(
            ExecutionFixture execution,
            RecoveryFixture ownership
    ) {

        assertEquals(
                "taskmesh_test",

                jdbc.queryForObject(
                        "SELECT current_database()",
                        String.class
                )
        );

        assertManualRetryTransition(
                execution,
                ExecutionStatus.RETRY_SCHEDULED
        );

        makeManualRetryDue(execution);

        var before = cancellationRollbackSnapshot(
                execution,
                ownership
        );

        long version = cancellationVersion(execution);

        long auditsBefore =
                manualRetryAuditCount(execution);

        int limit =
                manualRetryAdmission.maximumQueued();

        // Bound the number of temporary fixtures.
        // Never perform this test on a live database.

        assertTrue(
                limit > 0 && limit <= 2000,

                "Expected a bounded test queue configuration"
        );

        assertEquals(
                0L,

                jdbc.queryForObject(
                        """
                        SELECT COUNT(*)
                        FROM job_executions
                        WHERE status = 'QUEUED'
                        """,
                        Long.class
                )
        );

        var rejected = assertThrows(
                ExecutionApiException.class,

                () -> transactions.executeWithoutResult(
                        tx -> {

                            configureTimeouts();

                            /*
                             * Queue saturation exists only
                             * inside this rollback transaction.
                             * No temporary rows are committed.
                             */

                            assertEquals(
                                    limit,

                                    jdbc.update(
                                            """
                                            INSERT INTO job_executions (
                                                execution_id,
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
                                                queued_at
                                            )
                                            SELECT
                                                gen_random_uuid(),
                                                ?,
                                                'DEPENDENCY',
                                                'QUEUED',
                                                'SIMULATION',
                                                'NORMAL',
                                                CAST(
                                                    '{"durationMs":500}'
                                                    AS jsonb
                                                ),
                                                300,
                                                3,
                                                10,
                                                0,
                                                statement_timestamp(),
                                                statement_timestamp(),
                                                statement_timestamp()
                                            FROM generate_series(1, ?)
                                            """,
                                            jobId,
                                            limit
                                    )
                            );

                            assertEquals(
                                    (long) limit,

                                    jdbc.queryForObject(
                                            """
                                            SELECT COUNT(*)
                                            FROM job_executions
                                            WHERE status = 'QUEUED'
                                            """,
                                            Long.class
                                    )
                            );

                            retryAsActor(
                                    execution,
                                    version
                            );
                        }
                )
        );

        assertEquals(
                "EXECUTION_RETRY_UNAVAILABLE",
                rejected.getErrorCode()
        );

        assertEquals(
                before,

                cancellationRollbackSnapshot(
                        execution,
                        ownership
                )
        );

        assertEquals(
                auditsBefore,
                manualRetryAuditCount(execution)
        );

        assertEquals(
                0L,

                jdbc.queryForObject(
                        """
                        SELECT COUNT(*)
                        FROM job_executions
                        WHERE status = 'QUEUED'
                        """,
                        Long.class
                )
        );

        // The same optimistic version remains usable
        // after queue capacity becomes available.

        assertEquals(
                version,
                cancellationVersion(execution)
        );

        var queued = assertManualRetryTransition(
                execution,
                ExecutionStatus.QUEUED
        );

        assertEquals(1, queued.attemptCount());

        assertEquals(
                version + 1,
                queued.version().longValue()
        );
    }

    @Test
    void shouldPreserveLocalManualRetryWhenQueueIsFull() {

        var fixture =
                createManualRetryLocalFailure(false);

        verifyManualRetryQueueAdmission(
                fixture.execution(),
                null
        );
    }

    @Test
    void shouldPreserveDistributedManualRetryWhenQueueIsFull() {

        var fixture =
                createCommittedRetryFixture();

        var historyBefore =
                cancellationOwnershipSnapshot(
                        fixture.execution(),
                        fixture
                );

        verifyManualRetryQueueAdmission(
                fixture.execution(),
                fixture
        );

        assertEquals(
                historyBefore,

                cancellationOwnershipSnapshot(
                        fixture.execution(),
                        fixture
                )
        );

        assertHistoricalRetryOwnership(fixture);
    }



    private boolean advanceManualRetry(
            ExecutionFixture execution,
            long version
    ) {

        retryAsActor(execution, version);

        return true;
    }

    private void assertManualRetryRaceResult(
            RecoveryFixture fixture,
            long initialVersion,
            ExecutionStatus expectedStatus,
            long expectedManualAudits
    ) {

        var execution = fixture.execution();

        var state = cancellationState(execution);

        assertEquals(
                expectedStatus.name(),
                state.get("status")
        );

        assertEquals(
                initialVersion + 1,
                cancellationVersion(execution)
        );

        assertEquals(
                1,
                ((Number) state.get("attempt_count"))
                        .intValue()
        );

        assertEquals(
                expectedManualAudits,
                manualRetryAuditCount(execution)
        );

        assertEquals(
                0,
                activeJobs(fixture.worker())
        );

        assertEquals(
                1L,
                countAttempts(execution)
        );

        assertEquals(
                1L,
                countLeases(execution)
        );

        assertHistoricalRetryOwnership(fixture);
    }

    @Test
    void shouldSerializeDuplicateManualRetry()
            throws Exception {

        verifyDuplicateManualRetryRace(false);
    }

    @Test
    void shouldAllowWaitingManualRetryAfterRollback()
            throws Exception {

        verifyDuplicateManualRetryRace(true);
    }

    private void verifyDuplicateManualRetryRace(
            boolean rollbackFirst
    ) throws Exception {

        var fixture =
                createCommittedRetryFixture();

        var execution = fixture.execution();

        long version = cancellationVersion(execution);

        var history = cancellationOwnershipSnapshot(
                execution,
                fixture
        );

        RaceResult race;

        if (rollbackFirst) {

            race = raceOperations(
                    () -> advanceManualRetry(
                            execution, version
                    ),

                    () -> advanceManualRetry(
                            execution, version
                    ),

                    true
            );

        } else {

            race = raceOperations(
                    () -> advanceManualRetry(
                            execution, version
                    ),

                    () -> advanceManualRetry(
                            execution, version
                    ),

                    false,

                    "EXECUTION_VERSION_CONFLICT"
            );
        }

        assertTrue(race.firstAccepted());

        assertEquals(
                rollbackFirst,
                race.secondAccepted()
        );

        assertManualRetryRaceResult(
                fixture,
                version,
                ExecutionStatus.RETRY_SCHEDULED,
                1L
        );

        assertSingleRecoveryEvent(
                fixture,
                "EXECUTION_RETRY_SCHEDULED"
        );

        assertEquals(
                history,

                cancellationOwnershipSnapshot(
                        execution,
                        fixture
                )
        );
    }

    private void verifyManualAutomaticRetryRace(
            boolean manualFirst,
            boolean requeue
    ) throws Exception {

        var fixture =
                createCommittedRetryFixture();

        var execution = fixture.execution();

        if (requeue) {

            assertManualRetryTransition(
                    execution,
                    ExecutionStatus.RETRY_SCHEDULED
            );

            makeManualRetryDue(execution);
        }

        long version = cancellationVersion(execution);

        long auditsBefore =
                manualRetryAuditCount(execution);

        String eventType = requeue

                ? "EXECUTION_QUEUED"

                : "EXECUTION_RETRY_SCHEDULED";

        long eventsBefore =
                manualRetryOutboxCount(
                        execution,
                        eventType
                );

        var history = cancellationOwnershipSnapshot(
                execution,
                fixture
        );

        var candidate =
                retryService.findManualRetryCandidate(
                        execution.id(),
                        execution.executionId(),
                        version
                ).orElseThrow();

        RaceResult race;

        if (manualFirst) {

            race = raceOperations(
                    () -> advanceManualRetry(
                            execution, version
                    ),

                    () -> retryService.advance(
                            candidate
                    ),

                    false
            );

        } else {

            race = raceOperations(
                    () -> retryService.advance(
                            candidate
                    ),

                    () -> advanceManualRetry(
                            execution, version
                    ),

                    false,

                    "EXECUTION_VERSION_CONFLICT"
            );
        }

        assertTrue(race.firstAccepted());
        assertFalse(race.secondAccepted());

        assertManualRetryRaceResult(
                fixture,
                version,

                requeue
                        ? ExecutionStatus.QUEUED
                        : ExecutionStatus.RETRY_SCHEDULED,

                auditsBefore + (
                        manualFirst ? 1L : 0L
                )
        );

        assertEquals(
                eventsBefore + 1,

                manualRetryOutboxCount(
                        execution,
                        eventType
                )
        );

        assertEquals(
                history,

                cancellationOwnershipSnapshot(
                        execution,
                        fixture
                )
        );

        if (requeue) {

            assertNull(
                    cancellationState(execution)
                            .get("next_retry_at")
            );

            assertNull(
                    cancellationState(execution)
                            .get("error_message")
            );
        }
    }

    @Test
    void shouldSerializeManualRetryBeforeAutomaticScheduling()
            throws Exception {

        verifyManualAutomaticRetryRace(
                true,
                false
        );
    }

    @Test
    void shouldRejectManualRetryAfterAutomaticScheduling()
            throws Exception {

        verifyManualAutomaticRetryRace(
                false,
                false
        );
    }

    @Test
    void shouldSerializeManualRetryBeforeAutomaticRequeue()
            throws Exception {

        verifyManualAutomaticRetryRace(
                true,
                true
        );
    }

    @Test
    void shouldRejectManualRetryAfterAutomaticRequeue()
            throws Exception {

        verifyManualAutomaticRetryRace(
                false,
                true
        );
    }

    private void verifyManualRetryCancellationRace(
            boolean retryFirst
    ) throws Exception {

        var fixture =
                createCommittedRetryFixture();

        var execution = fixture.execution();

        long version = cancellationVersion(execution);

        var history = cancellationOwnershipSnapshot(
                execution,
                fixture
        );

        String historicalError =
                (String) cancellationState(execution)
                        .get("error_message");

        RaceResult race;

        if (retryFirst) {

            race = raceOperations(
                    () -> advanceManualRetry(
                            execution, version
                    ),

                    () -> cancelExecution(
                            execution, version
                    ),

                    false,

                    "EXECUTION_VERSION_CONFLICT"
            );

        } else {

            race = raceOperations(
                    () -> cancelExecution(
                            execution, version
                    ),

                    () -> advanceManualRetry(
                            execution, version
                    ),

                    false,

                    "EXECUTION_VERSION_CONFLICT"
            );
        }

        assertTrue(race.firstAccepted());
        assertFalse(race.secondAccepted());

        assertManualRetryRaceResult(
                fixture,
                version,

                retryFirst
                        ? ExecutionStatus.RETRY_SCHEDULED
                        : ExecutionStatus.CANCELLED,

                retryFirst ? 1L : 0L
        );

        assertEquals(
                retryFirst ? 1L : 0L,

                manualRetryOutboxCount(
                        execution,
                        "EXECUTION_RETRY_SCHEDULED"
                )
        );

        assertEquals(
                retryFirst ? 0L : 1L,

                manualRetryOutboxCount(
                        execution,
                        "EXECUTION_CANCELLED"
                )
        );

        assertEquals(
                historicalError,
                cancellationState(execution)
                        .get("error_message")
        );

        assertEquals(
                history,

                cancellationOwnershipSnapshot(
                        execution,
                        fixture
                )
        );

        if (!retryFirst) {

            assertNull(
                    cancellationState(execution)
                            .get("next_retry_at")
            );

            assertManualRetryRejected(
                    execution,
                    fixture,
                    "INVALID_EXECUTION_TRANSITION"
            );
        }
    }

    @Test
    void shouldSerializeManualRetryBeforeCancellation()
            throws Exception {

        verifyManualRetryCancellationRace(true);
    }

    @Test
    void shouldRejectManualRetryAfterCancellation()
            throws Exception {

        verifyManualRetryCancellationRace(false);
    }

    private boolean changeManualRetryActor(
            boolean demote
    ) {

        int changed;

        if (demote) {

            changed = jdbc.update(
                    """
                    UPDATE app_users

                    SET role = 'VIEWER',
                        version = version + 1

                    WHERE id = ?
                      AND enabled = TRUE
                      AND role = 'OPERATOR'
                    """,

                    actorId
            );

        } else {

            changed = jdbc.update(
                    """
                    UPDATE app_users

                    SET enabled = FALSE,
                        version = version + 1

                    WHERE id = ?
                      AND enabled = TRUE
                    """,

                    actorId
            );
        }

        assertEquals(1, changed);

        return true;
    }

    private void verifyManualRetryAuthorizationRace(
            boolean retryFirst,
            boolean demote
    ) throws Exception {

        var fixture =
                createCommittedRetryFixture();

        var execution = fixture.execution();

        long version = cancellationVersion(execution);

        var before = cancellationRollbackSnapshot(
                execution,
                fixture
        );

        var history = cancellationOwnershipSnapshot(
                execution,
                fixture
        );

        long accountVersion = jdbc.queryForObject(
                """
                SELECT version
                FROM app_users
                WHERE id = ?
                """,
                Long.class,
                actorId
        );

        RaceResult race;

        if (retryFirst) {

            race = raceOperations(
                    () -> advanceManualRetry(
                            execution, version
                    ),

                    () -> changeManualRetryActor(
                            demote
                    ),

                    false
            );

        } else {

            race = raceOperations(
                    () -> changeManualRetryActor(
                            demote
                    ),

                    () -> advanceManualRetry(
                            execution, version
                    ),

                    false,

                    "EXECUTION_ACCESS_DENIED"
            );
        }

        assertTrue(race.firstAccepted());

        assertEquals(
                retryFirst,
                race.secondAccepted()
        );

        var account = jdbc.queryForMap(
                """
                SELECT enabled, role, version
                FROM app_users
                WHERE id = ?
                """,

                actorId
        );

        assertEquals(
                accountVersion + 1,

                ((Number) account.get("version"))
                        .longValue()
        );

        assertEquals(
                demote ? "VIEWER" : "OPERATOR",
                account.get("role")
        );

        assertEquals(
                demote,
                account.get("enabled")
        );

        if (retryFirst) {

            assertManualRetryRaceResult(
                    fixture,
                    version,
                    ExecutionStatus.RETRY_SCHEDULED,
                    1L
            );

            assertSingleRecoveryEvent(
                    fixture,
                    "EXECUTION_RETRY_SCHEDULED"
            );

        } else {

            assertEquals(
                    before,

                    cancellationRollbackSnapshot(
                            execution,
                            fixture
                    )
            );

            assertEquals(
                    version,
                    cancellationVersion(execution)
            );

            assertEquals(
                    0L,
                    manualRetryAuditCount(execution)
            );

            assertEquals(
                    0L,

                    manualRetryOutboxCount(
                            execution,
                            "EXECUTION_RETRY_SCHEDULED"
                    )
            );
        }

        assertEquals(
                history,

                cancellationOwnershipSnapshot(
                        execution,
                        fixture
                )
        );

        // Even the previously authorized JWT must
        // not bypass the account's current state.

        assertManualRetryRejected(
                execution,
                fixture,
                "EXECUTION_ACCESS_DENIED"
        );
    }

    @Test
    void shouldRejectManualRetryAfterConcurrentDeactivation()
            throws Exception {

        verifyManualRetryAuthorizationRace(
                false,
                false
        );
    }

    @Test
    void shouldCommitManualRetryBeforeWaitingDeactivation()
            throws Exception {

        verifyManualRetryAuthorizationRace(
                true,
                false
        );
    }

    @Test
    void shouldRejectManualRetryAfterConcurrentRoleDemotion()
            throws Exception {

        verifyManualRetryAuthorizationRace(
                false,
                true
        );
    }

    @Test
    void shouldCommitManualRetryBeforeWaitingRoleDemotion()
            throws Exception {

        verifyManualRetryAuthorizationRace(
                true,
                true
        );
    }

    /**
     * Injects an exact execution-specific persistence
     * failure inside a PostgreSQL transaction.
     *
     * The temporary constraint and every attempted
     * retry mutation must roll back together.
     */
    private void verifyManualRetryPersistenceRollback(
            boolean distributed,
            boolean requeue,
            String failurePoint
    ) {

        assertEquals(
                "taskmesh_test",

                jdbc.queryForObject(
                        "SELECT current_database()",
                        String.class
                )
        );

        RecoveryFixture ownership = distributed

                ? createCommittedRetryFixture()

                : null;

        ExecutionFixture execution = distributed

                ? ownership.execution()

                : createManualRetryLocalFailure(
                        false
                ).execution();

        if (requeue) {

            assertManualRetryTransition(
                    execution,
                    ExecutionStatus.RETRY_SCHEDULED
            );

            makeManualRetryDue(execution);
        }

        ExecutionStatus target = requeue

                ? ExecutionStatus.QUEUED

                : ExecutionStatus.RETRY_SCHEDULED;

        String lifecycleEvent = requeue

                ? "EXECUTION_QUEUED"

                : "EXECUTION_RETRY_SCHEDULED";

        long version =
                cancellationVersion(execution);

        long auditsBefore =
                manualRetryAuditCount(execution);

        long eventsBefore =
                manualRetryOutboxCount(
                        execution,
                        lifecycleEvent
                );

        var before = cancellationRollbackSnapshot(
                execution,
                ownership
        );

        var historyBefore =
                cancellationOwnershipSnapshot(
                        execution,
                        ownership
                );

        String constraintName =
                "chk_test_retry_"

                + UUID.randomUUID().toString()
                        .replace("-", "");

        String executionId =
                execution.executionId().toString();

        String table;

        String predicate;

        switch (failurePoint) {

            case "LIFECYCLE_AUDIT" -> {

                table = "audit_logs";

                predicate = """
                        resource_type <> 'EXECUTION'

                        OR resource_id <> '%s'

                        OR action <> '%s'
                        """.formatted(
                                executionId,
                                lifecycleEvent
                        );
            }

            case "USER_AUDIT" -> {

                table = "audit_logs";

                predicate = """
                        resource_type <> 'EXECUTION'

                        OR resource_id <> '%s'

                        OR action <> 'EXECUTION_MANUAL_RETRY'
                        """.formatted(executionId);
            }

            case "OUTBOX" -> {

                table = "outbox_events";

                predicate = """
                        aggregate_type <> 'EXECUTION'

                        OR aggregate_id::text <> '%s'

                        OR event_type <> '%s'
                        """.formatted(
                                executionId,
                                lifecycleEvent
                        );
            }

            default -> throw new IllegalArgumentException(
                    failurePoint
            );
        }

        RuntimeException failure = assertThrows(
                RuntimeException.class,

                () -> transactions.executeWithoutResult(
                        tx -> {

                            configureTimeouts();

                            assertEquals(
                                    "taskmesh_test",

                                    jdbc.queryForObject(
                                            "SELECT current_database()",
                                            String.class
                                    )
                            );

                            jdbc.execute(
                                    """
                                    ALTER TABLE %s

                                    ADD CONSTRAINT %s

                                    CHECK (%s) NOT VALID
                                    """.formatted(
                                            table,
                                            constraintName,
                                            predicate
                                    )
                            );

                            retryAsActor(
                                    execution,
                                    version
                            );
                        }
                )
        );

        // Verify the intended constraint failure,
        // rather than accepting an unrelated exception.

        assertCancellationConstraintFailure(
                failure,
                constraintName
        );

        assertEquals(
                0L,

                jdbc.queryForObject(
                        """
                        SELECT COUNT(*)

                        FROM pg_constraint

                        WHERE conname = ?

                          AND conrelid =
                              CAST(? AS regclass)
                        """,

                        Long.class,
                        constraintName,
                        table
                )
        );

        // Complete persistent state must match exactly.

        assertEquals(
                before,

                cancellationRollbackSnapshot(
                        execution,
                        ownership
                )
        );

        assertEquals(
                version,
                cancellationVersion(execution)
        );

        assertEquals(
                auditsBefore,
                manualRetryAuditCount(execution)
        );

        assertEquals(
                eventsBefore,

                manualRetryOutboxCount(
                        execution,
                        lifecycleEvent
                )
        );

        // Retry with the original optimistic version.
        // No version or attempt was consumed by failure.

        var recovered = assertManualRetryTransition(
                execution,
                target
        );

        assertEquals(
                version + 1,
                recovered.version().longValue()
        );

        assertEquals(
                1,
                recovered.attemptCount()
        );

        assertEquals(
                auditsBefore + 1,
                manualRetryAuditCount(execution)
        );

        assertEquals(
                eventsBefore + 1,

                manualRetryOutboxCount(
                        execution,
                        lifecycleEvent
                )
        );

        assertEquals(
                historyBefore,

                cancellationOwnershipSnapshot(
                        execution,
                        ownership
                )
        );

        if (distributed) {

            assertHistoricalRetryOwnership(
                    ownership
            );

            assertEquals(
                    0,
                    activeJobs(ownership.worker())
            );
        }
    }


    @Test
    void shouldRollbackLocalManualRetrySchedulingWhenLifecycleAuditFails() {

        verifyManualRetryPersistenceRollback(
                false,
                false,
                "LIFECYCLE_AUDIT"
        );
    }


    @Test
    void shouldRollbackLocalManualRetrySchedulingWhenUserAuditFails() {

        verifyManualRetryPersistenceRollback(
                false,
                false,
                "USER_AUDIT"
        );
    }


    @Test
    void shouldRollbackLocalManualRetrySchedulingWhenOutboxFails() {

        verifyManualRetryPersistenceRollback(
                false,
                false,
                "OUTBOX"
        );
    }


    @Test
    void shouldRollbackLocalManualRetryRequeueWhenLifecycleAuditFails() {

        verifyManualRetryPersistenceRollback(
                false,
                true,
                "LIFECYCLE_AUDIT"
        );
    }


    @Test
    void shouldRollbackLocalManualRetryRequeueWhenUserAuditFails() {

        verifyManualRetryPersistenceRollback(
                false,
                true,
                "USER_AUDIT"
        );
    }


    @Test
    void shouldRollbackLocalManualRetryRequeueWhenOutboxFails() {

        verifyManualRetryPersistenceRollback(
                false,
                true,
                "OUTBOX"
        );
    }


    @Test
    void shouldRollbackDistributedManualRetrySchedulingWhenLifecycleAuditFails() {

        verifyManualRetryPersistenceRollback(
                true,
                false,
                "LIFECYCLE_AUDIT"
        );
    }


    @Test
    void shouldRollbackDistributedManualRetrySchedulingWhenUserAuditFails() {

        verifyManualRetryPersistenceRollback(
                true,
                false,
                "USER_AUDIT"
        );
    }


    @Test
    void shouldRollbackDistributedManualRetrySchedulingWhenOutboxFails() {

        verifyManualRetryPersistenceRollback(
                true,
                false,
                "OUTBOX"
        );
    }


    @Test
    void shouldRollbackDistributedManualRetryRequeueWhenLifecycleAuditFails() {

        verifyManualRetryPersistenceRollback(
                true,
                true,
                "LIFECYCLE_AUDIT"
        );
    }


    @Test
    void shouldRollbackDistributedManualRetryRequeueWhenUserAuditFails() {

        verifyManualRetryPersistenceRollback(
                true,
                true,
                "USER_AUDIT"
        );
    }


    @Test
    void shouldRollbackDistributedManualRetryRequeueWhenOutboxFails() {

        verifyManualRetryPersistenceRollback(
                true,
                true,
                "OUTBOX"
        );
    }



    private void promoteBatchActor() {

        assertEquals(
                1,

                jdbc.update(
                        """
                        UPDATE app_users

                        SET role = 'ADMIN',
                            version = version + 1

                        WHERE id = ?
                          AND enabled = TRUE
                          AND role = 'OPERATOR'
                        """,

                        actorId
                )
        );
    }

    private boolean demoteBatchActor() {

        assertEquals(
                1,

                jdbc.update(
                        """
                        UPDATE app_users

                        SET role = 'OPERATOR',
                            version = version + 1

                        WHERE id = ?
                          AND enabled = TRUE
                          AND role = 'ADMIN'
                        """,

                        actorId
                )
        );

        return true;
    }

    private ExecutionDtos.AdminCancellationItem batchItem(
            ExecutionFixture execution
    ) {

        return new ExecutionDtos.AdminCancellationItem(
                execution.executionId(),

                cancellationVersion(execution)
        );
    }

    private ExecutionDtos.AdminCancellationResponse
    cancelBatchAsAdmin(
            ExecutionDtos.AdminCancellationItem... items
    ) {

        var previous =
                SecurityContextHolder.getContext();

        Jwt jwt = Jwt.withTokenValue(
                        "administrative-batch-test"
                )
                .header("alg", "none")
                .subject(actorId.toString())
                .build();

        var authentication =
                new JwtAuthenticationToken(
                        jwt,

                        List.of(
                                new SimpleGrantedAuthority(
                                        "ROLE_ADMIN"
                                )
                        )
                );

        var context =
                SecurityContextHolder.createEmptyContext();

        context.setAuthentication(authentication);

        SecurityContextHolder.setContext(context);

        try {

            return cancellationService.cancelBatch(
                    jobId,

                    new ExecutionDtos.AdminCancellationRequest(
                            List.of(items)
                    )
            );

        } finally {

            SecurityContextHolder.setContext(previous);
        }
    }

    private boolean executeAdminBatch(
            ExecutionDtos.AdminCancellationItem... items
    ) {

        var response = cancelBatchAsAdmin(items);

        assertEquals(jobId, response.jobId());

        assertEquals(
                items.length,
                response.executions().size()
        );

        var expectedOrder = java.util.Arrays.stream(items)

                .map(
                    ExecutionDtos.AdminCancellationItem
                        ::executionId
                )

                .sorted()

                .toList();

        assertEquals(
                expectedOrder,

                response.executions().stream()

                        .map(
                            ExecutionDtos.ExecutionResponse
                                ::executionId
                        )

                        .toList()
        );

        return true;
    }

    private String administrativeExecutionSnapshot(
            ExecutionFixture execution
    ) {

        return jdbc.queryForObject(
                """
                SELECT to_jsonb(e)::text

                FROM job_executions e

                WHERE e.id = ?
                """,

                String.class,

                execution.id()
        );
    }

    private long administrativeCancellationAuditCount(
            ExecutionFixture execution,
            String action
    ) {

        return jdbc.queryForObject(
                """
                SELECT COUNT(*)

                FROM audit_logs

                WHERE resource_type = 'EXECUTION'
                  AND resource_id = ?
                  AND actor_type = 'USER'
                  AND actor_user_id = ?
                  AND outcome = 'SUCCESS'
                  AND action = ?
                """,

                Long.class,

                execution.executionId().toString(),

                actorId,

                action
        );
    }

    private void assertAdministrativeCancellationState(
            ExecutionFixture execution,
            long previousVersion,
            ExecutionStatus expected
    ) {

        var state = cancellationState(execution);

        assertEquals(
                expected.name(),
                state.get("status")
        );

        assertEquals(
                previousVersion + 1,
                cancellationVersion(execution)
        );

        assertNotNull(
                state.get("cancellation_requested_at")
        );

        String action =
                expected == ExecutionStatus.CANCEL_REQUESTED

                ? "EXECUTION_CANCEL_REQUESTED"

                : "EXECUTION_CANCELLED";

        assertEquals(
                1L,

                administrativeCancellationAuditCount(
                        execution,
                        action
                )
        );

        assertEquals(
                1L,

                manualRetryOutboxCount(
                        execution,
                        action
                )
        );

        if (expected == ExecutionStatus.CANCEL_REQUESTED) {

            assertNull(
                    state.get("completed_at")
            );

            assertEquals(
                    1,

                    ((Number) state.get("attempt_count"))
                            .intValue()
            );

        } else {

            assertNotNull(
                    state.get("completed_at")
            );

            assertNull(
                    state.get("next_retry_at")
            );

            assertNull(
                    state.get("result_payload")
            );
        }
    }

    private void assertAdministrativeExecutionUnchanged(
            ExecutionFixture execution,
            String before
    ) {

        assertEquals(
                before,

                administrativeExecutionSnapshot(
                        execution
                )
        );

        for (String action : List.of(
                "EXECUTION_CANCELLED",
                "EXECUTION_CANCEL_REQUESTED"
        )) {

            assertEquals(
                    0L,

                    administrativeCancellationAuditCount(
                            execution,
                            action
                    )
            );

            assertEquals(
                    0L,

                    manualRetryOutboxCount(
                            execution,
                            action
                    )
            );
        }
    }

    private void verifyOverlappingAdministrativeBatch(
            boolean rollbackFirst
    ) throws Exception {

        promoteBatchActor();

        var first = createExecution();
        var shared = createExecution();
        var last = createExecution();

        var firstItem = batchItem(first);
        var sharedItem = batchItem(shared);
        var lastItem = batchItem(last);

        String firstBefore =
                administrativeExecutionSnapshot(first);

        String lastBefore =
                administrativeExecutionSnapshot(last);

        RaceResult race;

        if (rollbackFirst) {

            race = raceOperations(
                    () -> executeAdminBatch(
                            sharedItem,
                            firstItem
                    ),

                    () -> executeAdminBatch(
                            lastItem,
                            sharedItem
                    ),

                    true
            );

        } else {

            race = raceOperations(
                    () -> executeAdminBatch(
                            sharedItem,
                            firstItem
                    ),

                    () -> executeAdminBatch(
                            lastItem,
                            sharedItem
                    ),

                    false,

                    "EXECUTION_VERSION_CONFLICT"
            );
        }

        assertTrue(race.firstAccepted());

        assertEquals(
                rollbackFirst,
                race.secondAccepted()
        );

        assertAdministrativeCancellationState(
                shared,

                sharedItem.expectedVersion(),

                ExecutionStatus.CANCELLED
        );

        if (rollbackFirst) {

            assertAdministrativeExecutionUnchanged(
                    first,
                    firstBefore
            );

            assertAdministrativeCancellationState(
                    last,

                    lastItem.expectedVersion(),

                    ExecutionStatus.CANCELLED
            );

        } else {

            assertAdministrativeCancellationState(
                    first,

                    firstItem.expectedVersion(),

                    ExecutionStatus.CANCELLED
            );

            assertAdministrativeExecutionUnchanged(
                    last,
                    lastBefore
            );
        }

        for (var execution :
                List.of(first, shared, last)) {

            assertEquals(
                    0L,
                    countAttempts(execution)
            );

            assertEquals(
                    0L,
                    countLeases(execution)
            );
        }
    }

    @Test
    void shouldSerializeOverlappingAdministrativeBatches()
            throws Exception {

        verifyOverlappingAdministrativeBatch(false);
    }

    @Test
    void shouldAllowWaitingAdministrativeBatchAfterRollback()
            throws Exception {

        verifyOverlappingAdministrativeBatch(true);
    }

    private void verifyBatchAndIndividualCancellation(
            boolean batchFirst
    ) throws Exception {

        promoteBatchActor();

        var first = createExecution();
        var shared = createExecution();

        var firstItem = batchItem(first);
        var sharedItem = batchItem(shared);

        String firstBefore =
                administrativeExecutionSnapshot(first);

        BooleanSupplier batch =
                () -> executeAdminBatch(
                        sharedItem,
                        firstItem
                );

        BooleanSupplier individual =
                () -> cancelExecution(
                        shared,

                        sharedItem.expectedVersion()
                );

        RaceResult race = raceOperations(
                batchFirst ? batch : individual,

                batchFirst ? individual : batch,

                false,

                "EXECUTION_VERSION_CONFLICT"
        );

        assertTrue(race.firstAccepted());
        assertFalse(race.secondAccepted());

        assertAdministrativeCancellationState(
                shared,

                sharedItem.expectedVersion(),

                ExecutionStatus.CANCELLED
        );

        if (batchFirst) {

            assertAdministrativeCancellationState(
                    first,

                    firstItem.expectedVersion(),

                    ExecutionStatus.CANCELLED
            );

        } else {

            assertAdministrativeExecutionUnchanged(
                    first,
                    firstBefore
            );
        }
    }

    @Test
    void shouldSerializeAdministrativeBatchBeforeIndividualCancellation()
            throws Exception {

        verifyBatchAndIndividualCancellation(true);
    }

    @Test
    void shouldRejectAdministrativeBatchAfterIndividualCancellation()
            throws Exception {

        verifyBatchAndIndividualCancellation(false);
    }

    private void verifyBatchAndDistributedClaim(
            boolean batchFirst
    ) throws Exception {

        promoteBatchActor();

        var worker = createWorker();

        var assigned = createExecution();

        var other = createExecution();

        var request =
                createAssignment(worker, assigned);

        var assignedItem = batchItem(assigned);
        var otherItem = batchItem(other);

        String otherBefore =
                administrativeExecutionSnapshot(other);

        BooleanSupplier batch =
                () -> executeAdminBatch(
                        otherItem,
                        assignedItem
                );

        BooleanSupplier claim =
                () -> claims.claim(request).isPresent();

        RaceResult race;

        if (batchFirst) {

            race = raceOperations(
                    batch,
                    claim,
                    false
            );

        } else {

            race = raceOperations(
                    claim,
                    batch,
                    false,
                    "EXECUTION_VERSION_CONFLICT"
            );
        }

        assertTrue(race.firstAccepted());
        assertFalse(race.secondAccepted());

        if (batchFirst) {

            assertAdministrativeCancellationState(
                    assigned,

                    assignedItem.expectedVersion(),

                    ExecutionStatus.CANCELLED
            );

            assertAdministrativeCancellationState(
                    other,

                    otherItem.expectedVersion(),

                    ExecutionStatus.CANCELLED
            );

            assertEquals(0, activeJobs(worker));

            assertEquals(
                    0L,
                    countAttempts(assigned)
            );

            assertEquals(
                    0L,
                    countLeases(assigned)
            );

            assertTrue(
                    grants.findGrant(request).isEmpty()
            );

        } else {

            assertOwner(
                    worker,
                    assigned,
                    request
            );

            assertEquals(1, activeJobs(worker));

            assertAdministrativeExecutionUnchanged(
                    other,
                    otherBefore
            );

            assertEquals(
                    0L,

                    administrativeCancellationAuditCount(
                            assigned,
                            "EXECUTION_CANCEL_REQUESTED"
                    )
            );

            assertEquals(
                    0L,

                    manualRetryOutboxCount(
                            assigned,
                            "EXECUTION_CANCEL_REQUESTED"
                    )
            );
        }
    }

    @Test
    void shouldPreventDistributedClaimAfterAdministrativeBatch()
            throws Exception {

        verifyBatchAndDistributedClaim(true);
    }

    @Test
    void shouldRejectStaleAdministrativeBatchAfterDistributedClaim()
            throws Exception {

        verifyBatchAndDistributedClaim(false);
    }

    private void verifyAdministrativeBatchDemotion(
            boolean batchFirst
    ) throws Exception {

        promoteBatchActor();

        var first = createExecution();
        var second = createExecution();

        var firstItem = batchItem(first);
        var secondItem = batchItem(second);

        String firstBefore =
                administrativeExecutionSnapshot(first);

        String secondBefore =
                administrativeExecutionSnapshot(second);

        BooleanSupplier batch =
                () -> executeAdminBatch(
                        secondItem,
                        firstItem
                );

        RaceResult race;

        if (batchFirst) {

            race = raceOperations(
                    batch,

                    this::demoteBatchActor,

                    false
            );

        } else {

            race = raceOperations(
                    this::demoteBatchActor,

                    batch,

                    false,

                    "EXECUTION_ACCESS_DENIED"
            );
        }

        assertTrue(race.firstAccepted());

        assertEquals(
                batchFirst,
                race.secondAccepted()
        );

        assertEquals(
                "OPERATOR",

                jdbc.queryForObject(
                        """
                        SELECT role

                        FROM app_users

                        WHERE id = ?
                        """,

                        String.class,

                        actorId
                )
        );

        if (batchFirst) {

            assertAdministrativeCancellationState(
                    first,

                    firstItem.expectedVersion(),

                    ExecutionStatus.CANCELLED
            );

            assertAdministrativeCancellationState(
                    second,

                    secondItem.expectedVersion(),

                    ExecutionStatus.CANCELLED
            );

        } else {

            assertAdministrativeExecutionUnchanged(
                    first,
                    firstBefore
            );

            assertAdministrativeExecutionUnchanged(
                    second,
                    secondBefore
            );
        }

        // Stale ADMIN JWT authorities must never
        // authorize another administrative batch.

        var rejected = assertThrows(
                ExecutionApiException.class,

                () -> executeAdminBatch(
                        batchItem(first),
                        batchItem(second)
                )
        );

        assertEquals(
                "EXECUTION_ACCESS_DENIED",
                rejected.getErrorCode()
        );
    }

    @Test
    void shouldRejectAdministrativeBatchAfterConcurrentDemotion()
            throws Exception {

        verifyAdministrativeBatchDemotion(false);
    }

    @Test
    void shouldCommitAdministrativeBatchBeforeWaitingDemotion()
            throws Exception {

        verifyAdministrativeBatchDemotion(true);
    }

    @Test
    void shouldPreserveDistributedOwnershipDuringAdministrativeBatch() {

        promoteBatchActor();

        var running =
                createCommittedRecoveryFixture();

        var queued = createExecution();

        var runningItem =
                batchItem(running.execution());

        var queuedItem =
                batchItem(queued);

        var ownershipBefore =
                cancellationOwnershipSnapshot(
                        running.execution(),
                        running
                );

        long workerVersionBefore =
                workerVersion(running.worker());

        assertTrue(
                executeAdminBatch(
                        queuedItem,
                        runningItem
                )
        );

        assertAdministrativeCancellationState(
                running.execution(),

                runningItem.expectedVersion(),

                ExecutionStatus.CANCEL_REQUESTED
        );

        assertAdministrativeCancellationState(
                queued,

                queuedItem.expectedVersion(),

                ExecutionStatus.CANCELLED
        );

        assertEquals(
                ownershipBefore,

                cancellationOwnershipSnapshot(
                        running.execution(),
                        running
                )
        );

        assertEquals(
                1,
                activeJobs(running.worker())
        );

        assertEquals(
                workerVersionBefore,
                workerVersion(running.worker())
        );

        assertEquals(
                1L,
                countAttempts(running.execution())
        );

        assertEquals(
                1L,
                countLeases(running.execution())
        );

        assertEquals(
                0L,
                countAttempts(queued)
        );

        assertEquals(
                0L,
                countLeases(queued)
        );

        assertEquals(
                1L,

                jdbc.queryForObject(
                        """
                        SELECT COUNT(*)

                        FROM execution_attempts a

                        JOIN execution_leases l
                          ON l.attempt_id = a.id

                        WHERE a.execution_id = ?
                          AND a.status = 'RUNNING'
                          AND l.status = 'ACTIVE'
                        """,

                        Long.class,

                        running.execution().id()
                )
        );
    }



    private void verifyAdministrativeBatchPersistenceRollback(
            boolean runningMember,
            boolean auditFailure
    ) {

        assertEquals(
                "taskmesh_test",

                jdbc.queryForObject(
                        "SELECT current_database()",
                        String.class
                )
        );

        promoteBatchActor();

        RecoveryFixture running = runningMember

                ? createCommittedRecoveryFixture()

                : null;

        ExecutionFixture first = runningMember

                ? running.execution()

                : createExecution();

        ExecutionFixture second = createExecution();

        var firstItem = batchItem(first);

        var secondItem = batchItem(second);

        var firstBefore = cancellationRollbackSnapshot(
                first,
                running
        );

        var secondBefore = cancellationRollbackSnapshot(
                second,
                null
        );

        /*
         * The service sorts UUIDs before applying
         * cancellation. Inject the failure into the
         * last member, not the first member.
         */

        boolean firstIsLast =
                first.executionId().compareTo(
                        second.executionId()
                ) > 0;

        ExecutionFixture rejectedMember =
                firstIsLast ? first : second;

        String rejectedAction =

                runningMember && firstIsLast

                ? "EXECUTION_CANCEL_REQUESTED"

                : "EXECUTION_CANCELLED";

        long workerVersionBefore = runningMember

                ? workerVersion(running.worker())

                : 0L;

        var ownershipBefore =
                cancellationOwnershipSnapshot(
                        first,
                        running
                );

        String constraintName =
                "chk_test_batch_"

                + UUID.randomUUID().toString()
                        .replace("-", "");

        String table = auditFailure

                ? "audit_logs"

                : "outbox_events";

        String predicate = auditFailure

                ? """
                    resource_type <> 'EXECUTION'

                    OR resource_id <> '%s'

                    OR action <> '%s'
                    """.formatted(
                        rejectedMember.executionId(),
                        rejectedAction
                    )

                : """
                    aggregate_type <> 'EXECUTION'

                    OR aggregate_id::text <> '%s'

                    OR event_type <> '%s'
                    """.formatted(
                        rejectedMember.executionId(),
                        rejectedAction
                    );

        RuntimeException failure = assertThrows(
                RuntimeException.class,

                () -> transactions.executeWithoutResult(
                        transaction -> {

                            configureTimeouts();

                            assertEquals(
                                    "taskmesh_test",

                                    jdbc.queryForObject(
                                            "SELECT current_database()",
                                            String.class
                                    )
                            );

                            jdbc.execute(
                                    """
                                    ALTER TABLE %s

                                    ADD CONSTRAINT %s

                                    CHECK (%s) NOT VALID
                                    """.formatted(
                                            table,
                                            constraintName,
                                            predicate
                                    )
                            );

                            executeAdminBatch(
                                    secondItem,
                                    firstItem
                            );
                        }
                )
        );

        /*
         * Require the exact intended PostgreSQL
         * constraint failure.
         */

        assertCancellationConstraintFailure(
                failure,
                constraintName
        );

        assertEquals(
                0L,

                jdbc.queryForObject(
                        """
                        SELECT COUNT(*)

                        FROM pg_constraint

                        WHERE conname = ?

                          AND conrelid =
                              CAST(? AS regclass)
                        """,

                        Long.class,
                        constraintName,
                        table
                )
        );

        /*
         * The entire batch must roll back, including
         * the earlier cancellation in UUID order.
         */

        assertEquals(
                firstBefore,

                cancellationRollbackSnapshot(
                        first,
                        running
                ),

                "First execution changed after failed batch"
        );

        assertEquals(
                secondBefore,

                cancellationRollbackSnapshot(
                        second,
                        null
                ),

                "Second execution changed after failed batch"
        );

        assertEquals(
                firstItem.expectedVersion().longValue(),
                cancellationVersion(first)
        );

        assertEquals(
                secondItem.expectedVersion().longValue(),
                cancellationVersion(second)
        );

        assertEquals(
                ownershipBefore,

                cancellationOwnershipSnapshot(
                        first,
                        running
                )
        );

        for (var execution : List.of(first, second)) {

            for (String action : List.of(
                    "EXECUTION_CANCELLED",
                    "EXECUTION_CANCEL_REQUESTED"
            )) {

                assertEquals(
                        0L,

                        administrativeCancellationAuditCount(
                                execution,
                                action
                        )
                );

                assertEquals(
                        0L,

                        manualRetryOutboxCount(
                                execution,
                                action
                        )
                );
            }
        }

        /*
         * Reuse the original optimistic versions
         * after removing the failure condition.
         */

        assertTrue(
                executeAdminBatch(
                        firstItem,
                        secondItem
                )
        );

        assertAdministrativeCancellationState(
                first,

                firstItem.expectedVersion(),

                runningMember

                        ? ExecutionStatus.CANCEL_REQUESTED

                        : ExecutionStatus.CANCELLED
        );

        assertAdministrativeCancellationState(
                second,

                secondItem.expectedVersion(),

                ExecutionStatus.CANCELLED
        );

        assertEquals(
                ownershipBefore,

                cancellationOwnershipSnapshot(
                        first,
                        running
                )
        );

        assertEquals(
                0L,
                countAttempts(second)
        );

        assertEquals(
                0L,
                countLeases(second)
        );

        if (runningMember) {

            assertEquals(
                    workerVersionBefore,
                    workerVersion(running.worker())
            );

            assertEquals(
                    1,
                    activeJobs(running.worker())
            );

            assertEquals(
                    1L,
                    countAttempts(first)
            );

            assertEquals(
                    1L,
                    countLeases(first)
            );

            assertEquals(
                    1L,

                    jdbc.queryForObject(
                            """
                            SELECT COUNT(*)

                            FROM execution_attempts a

                            JOIN execution_leases l
                              ON l.attempt_id = a.id

                            WHERE a.execution_id = ?
                              AND a.status = 'RUNNING'
                              AND l.status = 'ACTIVE'
                            """,

                            Long.class,
                            first.id()
                    )
            );

        } else {

            assertEquals(
                    0L,
                    countAttempts(first)
            );

            assertEquals(
                    0L,
                    countLeases(first)
            );
        }
    }

    @Test
    void shouldRollbackQueuedAdministrativeBatchWhenAuditFails() {

        verifyAdministrativeBatchPersistenceRollback(
                false,
                true
        );
    }

    @Test
    void shouldRollbackQueuedAdministrativeBatchWhenOutboxFails() {

        verifyAdministrativeBatchPersistenceRollback(
                false,
                false
        );
    }

    @Test
    void shouldRollbackMixedAdministrativeBatchWhenAuditFails() {

        verifyAdministrativeBatchPersistenceRollback(
                true,
                true
        );
    }

    @Test
    void shouldRollbackMixedAdministrativeBatchWhenOutboxFails() {

        verifyAdministrativeBatchPersistenceRollback(
                true,
                false
        );
    }


    private boolean cancelExecution(
            ExecutionFixture execution,
            long expectedVersion
    ) {

        var previous =
                SecurityContextHolder.getContext();

        Jwt jwt = Jwt.withTokenValue(
                        "cancellation-concurrency-test"
                )
                .header("alg", "none")
                .subject(actorId.toString())
                .build();

        var authentication =
                new JwtAuthenticationToken(
                        jwt,
                        List.of(
                                new SimpleGrantedAuthority(
                                        "ROLE_OPERATOR"
                                )
                        )
                );

        var context =
                SecurityContextHolder.createEmptyContext();

        context.setAuthentication(authentication);

        SecurityContextHolder.setContext(context);

        try {

            cancellationService.cancel(
                    execution.executionId(),

                    new ExecutionDtos.CancelExecutionRequest(
                            expectedVersion
                    )
            );

            return true;

        } finally {

            SecurityContextHolder.setContext(previous);
        }
    }

    private long cancellationVersion(
            ExecutionFixture execution
    ) {

        return jdbc.queryForObject(
                """
                SELECT version
                FROM job_executions
                WHERE id = ?
                """,
                Long.class,
                execution.id()
        );
    }

    private Map<String, Object> cancellationState(
            ExecutionFixture execution
    ) {

        return jdbc.queryForMap(
                """
                SELECT status,
                       version,
                       attempt_count,
                       execution_engine,
                       cancellation_requested_at,
                       completed_at,
                       next_retry_at,
                       result_payload,
                       error_message

                FROM job_executions

                WHERE id = ?
                """,
                execution.id()
        );
    }

    private void assertCancellationEventCount(
            ExecutionFixture execution,
            String action,
            long expected
    ) {

        assertEquals(
                expected,

                jdbc.queryForObject(
                        """
                        SELECT COUNT(*)
                        FROM audit_logs

                        WHERE resource_type = 'EXECUTION'
                          AND resource_id = ?
                          AND action = ?
                        """,
                        Long.class,
                        execution.executionId().toString(),
                        action
                ),

                "Unexpected audit count for " + action
        );

        assertEquals(
                expected,

                jdbc.queryForObject(
                        """
                        SELECT COUNT(*)
                        FROM outbox_events

                        WHERE aggregate_type = 'EXECUTION'
                          AND aggregate_id::text = ?
                          AND event_type = ?
                        """,
                        Long.class,
                        execution.executionId().toString(),
                        action
                ),

                "Unexpected outbox count for " + action
        );
    }

    private void assertCancelledState(
            ExecutionFixture execution,
            long expectedVersion,
            int expectedAttempts
    ) {

        var state = cancellationState(execution);

        assertEquals(
                "CANCELLED",
                state.get("status")
        );

        assertEquals(
                expectedVersion,

                ((Number) state.get("version"))
                        .longValue()
        );

        assertEquals(
                expectedAttempts,

                ((Number) state.get("attempt_count"))
                        .intValue()
        );

        assertNotNull(
                state.get("cancellation_requested_at")
        );

        assertNotNull(
                state.get("completed_at")
        );

        assertNull(state.get("next_retry_at"));

        assertNull(state.get("result_payload"));

        assertCancellationEventCount(
                execution,
                "EXECUTION_CANCELLED",
                1L
        );
    }

    private void assertRunningCancellationState(
            RecoveryFixture fixture,
            long expectedVersion
    ) {

        var execution = fixture.execution();

        var state = cancellationState(execution);

        assertEquals(
                "CANCEL_REQUESTED",
                state.get("status")
        );

        assertEquals(
                expectedVersion,

                ((Number) state.get("version"))
                        .longValue()
        );

        assertEquals(
                "DISTRIBUTED",
                state.get("execution_engine")
        );

        assertEquals(
                1,

                ((Number) state.get("attempt_count"))
                        .intValue()
        );

        assertNotNull(
                state.get("cancellation_requested_at")
        );

        assertNull(state.get("completed_at"));

        assertEquals(
                1,
                activeJobs(fixture.worker())
        );

        assertEquals(
                1L,

                jdbc.queryForObject(
                        """
                        SELECT COUNT(*)
                        FROM execution_attempts
                        WHERE execution_id = ?
                          AND status = 'RUNNING'
                          AND completed_at IS NULL
                        """,
                        Long.class,
                        execution.id()
                )
        );

        assertEquals(
                1L,

                jdbc.queryForObject(
                        """
                        SELECT COUNT(*)
                        FROM execution_leases
                        WHERE execution_id = ?
                          AND status = 'ACTIVE'
                          AND released_at IS NULL
                        """,
                        Long.class,
                        execution.id()
                )
        );

        assertCancellationEventCount(
                execution,
                "EXECUTION_CANCEL_REQUESTED",
                1L
        );

        assertCancellationEventCount(
                execution,
                "EXECUTION_CANCELLED",
                0L
        );
    }

    private boolean disableCancellationActor() {

        return jdbc.update(
                """
                UPDATE app_users

                SET enabled = FALSE,
                    version = version + 1

                WHERE id = ?
                  AND enabled = TRUE
                """,
                actorId
        ) == 1;
    }

    @Test
    void shouldSerializeConcurrentQueuedCancellation()
            throws Exception {

        var execution = createExecution();

        long version = cancellationVersion(execution);

        var race = raceOperations(
                () -> cancelExecution(execution, version),

                () -> cancelExecution(execution, version),

                false,

                "EXECUTION_VERSION_CONFLICT"
        );

        assertTrue(race.firstAccepted());

        assertFalse(race.secondAccepted());

        assertCancelledState(
                execution,
                version + 1,
                0
        );

        assertEquals(0L, countAttempts(execution));

        assertEquals(0L, countLeases(execution));

        assertCancellationEventCount(
                execution,
                "EXECUTION_CANCEL_REQUESTED",
                0L
        );
    }

    @Test
    void shouldAllowWaitingCancellationAfterFirstRollsBack()
            throws Exception {

        var execution = createExecution();

        long version = cancellationVersion(execution);

        var race = raceOperations(
                () -> cancelExecution(execution, version),

                () -> cancelExecution(execution, version),

                true
        );

        assertTrue(race.firstAccepted());

        assertTrue(race.secondAccepted());

        // Only the second transaction committed.

        assertCancelledState(
                execution,
                version + 1,
                0
        );

        assertEquals(0L, countAttempts(execution));

        assertEquals(0L, countLeases(execution));

        assertCancellationEventCount(
                execution,
                "EXECUTION_CANCEL_REQUESTED",
                0L
        );
    }

    @Test
    void shouldSerializeConcurrentRunningCancellation()
            throws Exception {

        var fixture =
                createCommittedRecoveryFixture();

        var execution = fixture.execution();

        long version = cancellationVersion(execution);

        long initialWorkerVersion =
                workerVersion(fixture.worker());

        var race = raceOperations(
                () -> cancelExecution(execution, version),

                () -> cancelExecution(execution, version),

                false,

                "EXECUTION_VERSION_CONFLICT"
        );

        assertTrue(race.firstAccepted());

        assertFalse(race.secondAccepted());

        assertRunningCancellationState(
                fixture,
                version + 1
        );

        assertEquals(
                initialWorkerVersion,
                workerVersion(fixture.worker())
        );

        assertEquals(1L, countAttempts(execution));

        assertEquals(1L, countLeases(execution));
    }

    @Test
    void shouldPreventDistributedClaimAfterCancellationCommits()
            throws Exception {

        var worker = createWorker();

        var execution = createExecution();

        var request = createAssignment(
                worker,
                execution
        );

        long version = cancellationVersion(execution);

        long initialWorkerVersion =
                workerVersion(worker);

        var race = raceOperations(
                () -> cancelExecution(execution, version),

                () -> claims.claim(request).isPresent(),

                false
        );

        assertTrue(race.firstAccepted());

        assertFalse(race.secondAccepted());

        assertCancelledState(
                execution,
                version + 1,
                0
        );

        assertEquals(0, activeJobs(worker));

        assertEquals(
                initialWorkerVersion,
                workerVersion(worker)
        );

        assertEquals(0L, countAttempts(execution));

        assertEquals(0L, countLeases(execution));

        assertCancellationEventCount(
                execution,
                "EXECUTION_STARTED",
                0L
        );

        assertTrue(
                grants.findGrant(request).isEmpty()
        );
    }

    @Test
    void shouldRejectStaleCancellationAfterDistributedClaimCommits()
            throws Exception {

        var worker = createWorker();

        var execution = createExecution();

        var request = createAssignment(
                worker,
                execution
        );

        long version = cancellationVersion(execution);

        var race = raceOperations(
                () -> claims.claim(request).isPresent(),

                () -> cancelExecution(execution, version),

                false,

                "EXECUTION_VERSION_CONFLICT"
        );

        assertTrue(race.firstAccepted());

        assertFalse(race.secondAccepted());

        assertEquals(
                "RUNNING",
                cancellationState(execution).get("status")
        );

        assertEquals(
                version + 1,
                cancellationVersion(execution)
        );

        assertEquals(1, activeJobs(worker));

        assertEquals(1L, countAttempts(execution));

        assertEquals(1L, countLeases(execution));

        assertCancellationEventCount(
                execution,
                "EXECUTION_CANCEL_REQUESTED",
                0L
        );

        assertCancellationEventCount(
                execution,
                "EXECUTION_CANCELLED",
                0L
        );

        // A new cancellation with the current version
        // is still permitted.

        assertTrue(
                cancelExecution(
                        execution,
                        version + 1
                )
        );

        assertRunningCancellationState(
                new RecoveryFixture(
                        worker,
                        execution,
                        request
                ),
                version + 2
        );
    }

    @Test
    void shouldApplyCancellationBeforeWaitingSuccessfulResult()
            throws Exception {

        var fixture =
                createCommittedRecoveryFixture();

        var execution = fixture.execution();

        var candidate =
                receiveCommittedResult(fixture, true);

        long version = cancellationVersion(execution);

        long initialWorkerVersion =
                workerVersion(fixture.worker());

        var race = raceOperations(
                () -> cancelExecution(execution, version),

                () -> resultApplication.apply(candidate),

                false
        );

        assertTrue(race.firstAccepted());

        assertTrue(race.secondAccepted());

        assertCancelledState(
                execution,
                version + 2,
                1
        );

        assertCancellationEventCount(
                execution,
                "EXECUTION_CANCEL_REQUESTED",
                1L
        );

        assertCancellationEventCount(
                execution,
                "EXECUTION_SUCCEEDED",
                0L
        );

        assertEquals(
                0,
                activeJobs(fixture.worker())
        );

        assertEquals(
                initialWorkerVersion + 1,
                workerVersion(fixture.worker())
        );

        assertEquals(
                1L,

                jdbc.queryForObject(
                        """
                        SELECT COUNT(*)
                        FROM execution_attempts a

                        JOIN execution_leases l
                          ON l.attempt_id = a.id

                        JOIN worker_result_inbox r
                          ON r.attempt_id = a.id

                        WHERE a.execution_id = ?

                          AND a.status = 'CANCELLED'
                          AND a.result_payload IS NULL
                          AND a.completed_at IS NOT NULL

                          AND l.status = 'RELEASED'
                          AND l.released_at IS NOT NULL
                          AND l.fencing_token = a.fencing_token

                          AND r.status = 'APPLIED'
                          AND r.reported_status = 'SUCCEEDED'
                        """,
                        Long.class,
                        execution.id()
                )
        );

        assertFalse(
                resultApplication.apply(candidate)
        );

        assertEquals(
                initialWorkerVersion + 1,
                workerVersion(fixture.worker())
        );
    }

    @Test
    void shouldPreserveSuccessfulResultCommittedBeforeCancellation()
            throws Exception {

        var fixture =
                createCommittedRecoveryFixture();

        var execution = fixture.execution();

        var candidate =
                receiveCommittedResult(fixture, true);

        long version = cancellationVersion(execution);

        long initialWorkerVersion =
                workerVersion(fixture.worker());

        var race = raceOperations(
                () -> resultApplication.apply(candidate),

                () -> cancelExecution(execution, version),

                false,

                "EXECUTION_VERSION_CONFLICT"
        );

        assertTrue(race.firstAccepted());

        assertFalse(race.secondAccepted());

        var state = cancellationState(execution);

        assertEquals("SUCCEEDED", state.get("status"));

        assertEquals(
                version + 1,
                cancellationVersion(execution)
        );

        assertNotNull(state.get("result_payload"));

        assertNotNull(state.get("completed_at"));

        assertNull(
                state.get("cancellation_requested_at")
        );

        assertEquals(
                0,
                activeJobs(fixture.worker())
        );

        assertEquals(
                initialWorkerVersion + 1,
                workerVersion(fixture.worker())
        );

        assertCancellationEventCount(
                execution,
                "EXECUTION_SUCCEEDED",
                1L
        );

        assertCancellationEventCount(
                execution,
                "EXECUTION_CANCEL_REQUESTED",
                0L
        );

        assertCancellationEventCount(
                execution,
                "EXECUTION_CANCELLED",
                0L
        );

        var rejected = assertThrows(
                ExecutionApiException.class,

                () -> cancelExecution(
                        execution,
                        version + 1
                )
        );

        assertEquals(
                "INVALID_EXECUTION_TRANSITION",
                rejected.getErrorCode()
        );

        assertEquals(
                state,
                cancellationState(execution)
        );
    }

    @Test
    void shouldRejectCancellationAfterConcurrentAccountDeactivation()
            throws Exception {

        var execution = createExecution();

        var before = cancellationState(execution);

        long version = cancellationVersion(execution);

        var race = raceOperations(
                this::disableCancellationActor,

                () -> cancelExecution(execution, version),

                false,

                "EXECUTION_ACCESS_DENIED"
        );

        assertTrue(race.firstAccepted());

        assertFalse(race.secondAccepted());

        assertEquals(
                Boolean.FALSE,

                jdbc.queryForObject(
                        """
                        SELECT enabled
                        FROM app_users
                        WHERE id = ?
                        """,
                        Boolean.class,
                        actorId
                )
        );

        assertEquals(
                before,
                cancellationState(execution)
        );

        assertCancellationEventCount(
                execution,
                "EXECUTION_CANCELLED",
                0L
        );

        assertCancellationEventCount(
                execution,
                "EXECUTION_CANCEL_REQUESTED",
                0L
        );
    }

    @Test
    void shouldCommitAuthorizedCancellationBeforeWaitingDeactivation()
            throws Exception {

        var execution = createExecution();

        long version = cancellationVersion(execution);

        var race = raceOperations(
                () -> cancelExecution(execution, version),

                this::disableCancellationActor,

                false
        );

        assertTrue(race.firstAccepted());

        assertTrue(race.secondAccepted());

        assertCancelledState(
                execution,
                version + 1,
                0
        );

        assertEquals(
                Boolean.FALSE,

                jdbc.queryForObject(
                        """
                        SELECT enabled
                        FROM app_users
                        WHERE id = ?
                        """,
                        Boolean.class,
                        actorId
                )
        );

        var before = cancellationState(execution);

        var rejected = assertThrows(
                ExecutionApiException.class,

                () -> cancelExecution(
                        execution,
                        version + 1
                )
        );

        assertEquals(
                "EXECUTION_ACCESS_DENIED",
                rejected.getErrorCode()
        );

        assertEquals(
                before,
                cancellationState(execution)
        );

        assertCancellationEventCount(
                execution,
                "EXECUTION_CANCELLED",
                1L
        );
    }

    @Test
    void shouldPreventRetrySchedulingAfterCancellationCommits()
            throws Exception {

        var fixture =
                createCommittedRetryFixture();

        var execution = fixture.execution();

        var candidate =
                findCommittedRetryCandidate(fixture);

        long version = cancellationVersion(execution);

        long initialWorkerVersion =
                workerVersion(fixture.worker());

        var before = cancellationState(execution);

        assertEquals("FAILED", before.get("status"));

        var race = raceOperations(
                () -> cancelExecution(execution, version),

                () -> retryService.advance(candidate),

                false
        );

        assertTrue(race.firstAccepted());

        assertFalse(race.secondAccepted());

        assertCancelledState(
                execution,
                version + 1,
                1
        );

        assertEquals(
                before.get("error_message"),

                cancellationState(execution)
                        .get("error_message")
        );

        assertEquals(
                0,
                activeJobs(fixture.worker())
        );

        assertEquals(
                initialWorkerVersion,
                workerVersion(fixture.worker())
        );

        assertEquals(1L, countAttempts(execution));

        assertEquals(1L, countLeases(execution));

        assertHistoricalRetryOwnership(fixture);

        assertCancellationEventCount(
                execution,
                "EXECUTION_RETRY_SCHEDULED",
                0L
        );

        assertFalse(
                retryService.advance(candidate)
        );
    }


    private RaceResult raceOperations(
            BooleanSupplier first,
            BooleanSupplier second,
            boolean rollbackFirst
    ) throws Exception {

        return raceOperations(
                first,
                second,
                rollbackFirst,
                null
        );
    }

    private RaceResult raceOperations(
            BooleanSupplier first,
            BooleanSupplier second,
            boolean rollbackFirst,
            String expectedSecondError
    ) throws Exception {

        var pool = Executors.newFixedThreadPool(2);

        var firstPid =
                new CompletableFuture<Integer>();

        var secondPid =
                new CompletableFuture<Integer>();

        var releaseFirst =
                new CountDownLatch(1);

        try {

            var firstTask = pool.submit(
                    () -> transactions.execute(
                            status -> {

                                configureTimeouts();

                                int pid = backendPid();

                                boolean accepted =
                                        first.getAsBoolean();

                                assertTrue(accepted);

                                firstPid.complete(pid);

                                awaitRelease(
                                        releaseFirst
                                );

                                if (rollbackFirst) {

                                    status.setRollbackOnly();
                                }

                                return accepted;
                            }
                    )
            );

            int blockingPid =
                    firstPid.get(
                            15,
                            TimeUnit.SECONDS
                    );

            var secondTask = pool.submit(
                    () -> transactions.execute(
                            status -> {

                                configureTimeouts();

                                secondPid.complete(
                                        backendPid()
                                );

                                try {

                                    boolean accepted =
                                            second.getAsBoolean();

                                    assertNull(
                                            expectedSecondError,
                                            "Expected cancellation rejection"
                                    );

                                    return accepted;

                                } catch (
                                        com.taskmesh.backend.worker
                                                .WorkerDrainService
                                                .DrainException rejected
                                ) {

                                    String actualStatus =
                                            String.valueOf(
                                                    rejected.status()
                                            );

                                    if ("DRAIN_FORBIDDEN".equals(
                                            expectedSecondError
                                    )) {

                                        assertTrue(
                                                java.util.Set.of(
                                                        "403",
                                                        "403 FORBIDDEN",
                                                        "FORBIDDEN"
                                                ).contains(actualStatus),

                                                actualStatus
                                        );

                                    } else if ("DRAIN_CONFLICT".equals(
                                            expectedSecondError
                                    )) {

                                        assertTrue(
                                                java.util.Set.of(
                                                        "409",
                                                        "409 CONFLICT",
                                                        "CONFLICT"
                                                ).contains(actualStatus),

                                                actualStatus
                                        );

                                    } else {

                                        throw rejected;
                                    }

                                    assertNotNull(
                                            rejected.getErrorCode()
                                    );

                                    status.setRollbackOnly();

                                    return false;

                                } catch (
                                        com.taskmesh.backend.worker
                                                .WorkerLifecycleService
                                                .LifecycleConflictException rejected
                                ) {

                                    assertEquals(
                                            "LIFECYCLE_CONFLICT",
                                            expectedSecondError
                                    );

                                    status.setRollbackOnly();

                                    return false;

                                } catch (
                                        com.taskmesh.backend.worker.presence
                                                .WorkerHeartbeatService
                                                .HeartbeatRejectedException rejected
                                ) {

                                    assertEquals(
                                            expectedSecondError,
                                            rejected.reason().name()
                                    );

                                    status.setRollbackOnly();

                                    return false;

                                } catch (
                                        ExpectedJobPauseRejection rejected
                                ) {

                                    assertEquals(
                                            expectedSecondError,
                                            "JOB_PAUSE_" + rejected.status
                                    );

                                    status.setRollbackOnly();

                                    return false;

                                } catch (ExecutionApiException rejected) {

                                    if (expectedSecondError == null) {

                                        throw rejected;
                                    }

                                    assertEquals(
                                            expectedSecondError,
                                            rejected.getErrorCode()
                                    );

                                    // The proxied service may have marked
                                    // the enclosing transaction rollback-only.
                                    // Explicitly roll back this rejected command.

                                    status.setRollbackOnly();

                                    return false;
                                }
                            }
                    )
            );

            int waitingPid =
                    secondPid.get(
                            10,
                            TimeUnit.SECONDS
                    );

            assertNotEquals(
                    blockingPid,
                    waitingPid
            );

            // Confirm real PostgreSQL contention.
            awaitBlocked(
                    blockingPid,
                    waitingPid
            );

            assertFalse(
                    secondTask.isDone(),
                    "Second claim must still be blocked"
            );

            releaseFirst.countDown();

            Boolean firstAccepted =
                    firstTask.get(
                            20,
                            TimeUnit.SECONDS
                    );

            Boolean secondAccepted =
                    secondTask.get(
                            20,
                            TimeUnit.SECONDS
                    );

            return new RaceResult(
                    Boolean.TRUE.equals(firstAccepted),
                    Boolean.TRUE.equals(secondAccepted)
            );

        } finally {

            releaseFirst.countDown();

            pool.shutdownNow();

            assertTrue(
                    pool.awaitTermination(
                            25,
                            TimeUnit.SECONDS
                    ),

                    "Claim test threads did not terminate"
            );
        }
    }


    @Test
    void shouldCommitDispatchVisibleToIndependentTransaction() {

        var worker = createWorker();

        var execution = createExecution();

        var request = dispatchRequestFor(
                worker,
                execution
        );

        var result = dispatcher.dispatch(
                request
        ).orElseThrow();

        // A separate transaction must observe both
        // committed records and no execution ownership.

        transactions.executeWithoutResult(status -> {

            configureTimeouts();

            assertDispatchPair(
                    worker,
                    execution
            );

            assertEquals(
                    result.event().eventId(),

                    jdbc.queryForObject(
                            """
                            SELECT event_id
                            FROM execution_assignment_intents
                            WHERE execution_row_id = ?
                              AND status = 'OPEN'
                            """,

                            UUID.class,
                            execution.id()
                    )
            );

            assertUnclaimed(
                    execution,
                    0L,
                    0
            );

            assertEquals(0, activeJobs(worker));

            assertEquals(0L, workerVersion(worker));
        });
    }

    @Test
    void shouldPreventConcurrentDuplicateDispatchForSameExecution()
            throws Exception {

        var worker = createWorker();

        var execution = createExecution();

        var request = dispatchRequestFor(
                worker,
                execution
        );

        var result = raceOperations(
                () -> dispatcher.dispatch(request)
                        .isPresent(),

                () -> dispatcher.dispatch(request)
                        .isPresent(),

                false
        );

        assertTrue(result.firstAccepted());

        assertFalse(result.secondAccepted());

        assertDispatchPair(
                worker,
                execution
        );

        assertUnclaimed(
                execution,
                0L,
                0
        );

        assertEquals(0, activeJobs(worker));
    }

    @Test
    void shouldPreventCompetingWorkersFromDispatchingSameExecution()
            throws Exception {

        var firstWorker = createWorker();

        var secondWorker = createWorker();

        var execution = createExecution();

        var first = dispatchRequestFor(
                firstWorker,
                execution
        );

        var second = dispatchRequestFor(
                secondWorker,
                execution
        );

        var result = raceOperations(
                () -> dispatcher.dispatch(first)
                        .isPresent(),

                () -> dispatcher.dispatch(second)
                        .isPresent(),

                false
        );

        assertTrue(result.firstAccepted());

        assertFalse(result.secondAccepted());

        assertDispatchPair(
                firstWorker,
                execution
        );

        assertEquals(
                0L,
                openDispatchCount(secondWorker)
        );

        assertEquals(0, activeJobs(firstWorker));

        assertEquals(0, activeJobs(secondWorker));

        assertUnclaimed(
                execution,
                0L,
                0
        );
    }

    @Test
    void shouldPreventConcurrentDispatchFromExceedingWorkerAllowance()
            throws Exception {

        // The fixture worker has a maximum
        // concurrency of exactly one.

        var worker = createWorker();

        var firstExecution = createExecution();

        var secondExecution = createExecution();

        var first = dispatchRequestFor(
                worker,
                firstExecution
        );

        var second = dispatchRequestFor(
                worker,
                secondExecution
        );

        var result = raceOperations(
                () -> dispatcher.dispatch(first)
                        .isPresent(),

                () -> dispatcher.dispatch(second)
                        .isPresent(),

                false
        );

        assertTrue(result.firstAccepted());

        assertFalse(result.secondAccepted());

        assertDispatchPair(
                worker,
                firstExecution
        );

        assertNoDispatch(
                secondExecution
        );

        assertEquals(
                1L,
                openDispatchCount(worker)
        );

        // Assignment admission control must
        // not increment active execution capacity.

        assertEquals(0, activeJobs(worker));

        assertEquals(0L, workerVersion(worker));
    }

    @Test
    void shouldAllowIndependentExecutionsForDifferentWorkers()
            throws Exception {

        var firstWorker = createWorker();

        var secondWorker = createWorker();

        // Both executions share the same parent job.
        // PostgreSQL serializes their parent-job locks,
        // but both assignments remain valid.

        var firstExecution = createExecution();

        var secondExecution = createExecution();

        var first = dispatchRequestFor(
                firstWorker,
                firstExecution
        );

        var second = dispatchRequestFor(
                secondWorker,
                secondExecution
        );

        var result = raceOperations(
                () -> dispatcher.dispatch(first)
                        .isPresent(),

                () -> dispatcher.dispatch(second)
                        .isPresent(),

                false
        );

        assertTrue(result.firstAccepted());

        assertTrue(result.secondAccepted());

        assertDispatchPair(
                firstWorker,
                firstExecution
        );

        assertDispatchPair(
                secondWorker,
                secondExecution
        );

        assertEquals(
                1L,
                openDispatchCount(firstWorker)
        );

        assertEquals(
                1L,
                openDispatchCount(secondWorker)
        );

        assertEquals(0, activeJobs(firstWorker));

        assertEquals(0, activeJobs(secondWorker));
    }

    @Test
    void shouldHideUncommittedDispatchAndRollbackBothRecords() {

        var worker = createWorker();

        var execution = createExecution();

        var request = dispatchRequestFor(
                worker,
                execution
        );

        transactions.executeWithoutResult(status -> {

            configureTimeouts();

            var result = dispatcher.dispatch(
                    request
            ).orElseThrow();

            // The writing transaction sees its records.

            assertDispatchPair(
                    worker,
                    execution
            );

            // A nested REQUIRES_NEW transaction uses
            // another connection and must not observe
            // the uncommitted assignment.

            transactions.executeWithoutResult(
                    independent -> {

                        configureTimeouts();

                        assertNoDispatch(
                                execution
                        );
                    }
            );

            status.setRollbackOnly();
        });

        // Neither record may survive rollback.

        assertNoDispatch(
                execution
        );

        assertEquals(
                0L,
                openDispatchCount(worker)
        );

        assertEquals(0, activeJobs(worker));

        assertUnclaimed(
                execution,
                0L,
                0
        );

        // A fresh dispatch must remain possible.

        assertTrue(
                dispatcher.dispatch(request)
                        .isPresent()
        );

        assertDispatchPair(
                worker,
                execution
        );
    }

    @Test
    void shouldPermitCompetingDispatchAfterFirstTransactionRollsBack()
            throws Exception {

        var firstWorker = createWorker();

        var secondWorker = createWorker();

        var execution = createExecution();

        var first = dispatchRequestFor(
                firstWorker,
                execution
        );

        var second = dispatchRequestFor(
                secondWorker,
                execution
        );

        var result = raceOperations(
                () -> dispatcher.dispatch(first)
                        .isPresent(),

                () -> dispatcher.dispatch(second)
                        .isPresent(),

                true
        );

        // The first operation succeeded inside its
        // transaction, but the transaction rolled back.

        assertTrue(result.firstAccepted());

        // The waiting transaction must revalidate
        // eligibility and establish the only
        // committed assignment.

        assertTrue(result.secondAccepted());

        assertDispatchPair(
                secondWorker,
                execution
        );

        assertEquals(
                0L,
                openDispatchCount(firstWorker)
        );

        assertEquals(
                1L,
                openDispatchCount(secondWorker)
        );

        assertEquals(0, activeJobs(firstWorker));

        assertEquals(0, activeJobs(secondWorker));

        assertUnclaimed(
                execution,
                0L,
                0
        );
    }

    @Test
    void shouldRollbackOutboxWhenAssignmentIntentInsertionFails() {

        var worker = createWorker();

        var execution = createExecution();

        var request = dispatchRequestFor(
                worker,
                execution
        );

        final String constraint =
                "test_dispatch_reject_intent";

        /*
         * Inject a real PostgreSQL failure at the
         * second persistence operation.
         *
         * The dispatcher writes the outbox first.
         * The following test-only constraint rejects
         * the corresponding intent insertion.
         *
         * PostgreSQL transactional DDL ensures that
         * the temporary constraint is also rolled back.
         */

        var failure = assertThrows(
                DataIntegrityViolationException.class,

                () -> transactions.executeWithoutResult(
                        status -> {

                            configureTimeouts();

                            assertEquals(
                                    "taskmesh_test",

                                    jdbc.queryForObject(
                                            "SELECT current_database()",
                                            String.class
                                    )
                            );

                            jdbc.execute(
                                    """
                                    ALTER TABLE execution_assignment_intents
                                    ADD CONSTRAINT test_dispatch_reject_intent
                                    CHECK (execution_row_id <> %d)
                                    NOT VALID
                                    """.formatted(
                                            execution.id()
                                    )
                            );

                            dispatcher.dispatch(
                                    request
                            );
                        }
                )
        );

        assertNotNull(
                failure.getMostSpecificCause()
                        .getMessage()
        );

        assertTrue(
                failure.getMostSpecificCause()
                        .getMessage()
                        .contains(constraint)
        );

        // The outbox insert preceded the failed
        // intent insert. Neither may survive.

        assertNoDispatch(execution);

        assertEquals(
                0L,
                openDispatchCount(worker)
        );

        assertEquals(
                0L,

                jdbc.queryForObject(
                        """
                        SELECT count(*)
                        FROM pg_constraint
                        WHERE conrelid =
                            'execution_assignment_intents'::regclass
                          AND conname = ?
                        """,

                        Long.class,
                        constraint
                )
        );

        assertEquals(0, activeJobs(worker));

        assertUnclaimed(
                execution,
                0L,
                0
        );

        // Verify recovery after the actual
        // database constraint failure.

        assertTrue(
                dispatcher.dispatch(request)
                        .isPresent()
        );

        assertDispatchPair(
                worker,
                execution
        );
    }

    private DistributedDispatchEligibilityService.DispatchRequest
    dispatchRequestFor(
            WorkerFixture worker,
            ExecutionFixture execution
    ) {

        return new DistributedDispatchEligibilityService.DispatchRequest(
                execution.id(),
                execution.executionId(),
                jobId,
                JobType.SIMULATION,
                0L,
                worker.workerId(),
                worker.instanceId()
        );
    }

    private void assertDispatchPair(
            WorkerFixture worker,
            ExecutionFixture execution
    ) {

        assertEquals(
                1L,
                dispatchIntentCount(execution)
        );

        assertEquals(
                1L,
                dispatchOutboxCount(execution)
        );

        assertEquals(
                1L,

                jdbc.queryForObject(
                        """
                        SELECT count(*)

                        FROM execution_assignment_intents i

                        JOIN outbox_events o
                            ON o.event_id = i.event_id

                        JOIN job_executions e
                            ON e.id = i.execution_row_id

                        JOIN workers w
                            ON w.id = i.worker_registry_id

                        WHERE i.execution_row_id = ?
                          AND i.worker_registry_id = ?
                          AND i.worker_instance_id = ?

                          AND i.status = 'OPEN'

                          AND i.expected_execution_version =
                              e.version

                          AND i.job_type = e.job_type

                          AND o.event_type =
                              'EXECUTION_ASSIGNMENT_REQUESTED'

                          AND o.status = 'PENDING'

                          AND o.aggregate_id::text =
                              e.execution_id::text

                          AND o.correlation_id = i.event_id

                          AND o.partition_key =
                              e.execution_id::text

                          AND o.topic =
                              'taskmesh.assignments.v1'

                          AND o.payload ->> 'workerId' =
                              w.worker_id

                          AND o.payload ->> 'workerInstanceId' =
                              i.worker_instance_id::text

                          AND o.payload ->> 'executionId' =
                              e.execution_id::text

                          AND o.payload ->> 'jobId' =
                              e.job_id::text

                          AND o.payload ->> 'jobType' =
                              e.job_type

                          AND o.payload ->>
                              'expectedExecutionVersion' =
                              i.expected_execution_version::text
                        """,

                        Long.class,

                        execution.id(),
                        worker.id(),
                        worker.instanceId()
                )
        );

        assertUnclaimed(
                execution,
                0L,
                0
        );
    }

    private long dispatchIntentCount(
            ExecutionFixture execution
    ) {

        return jdbc.queryForObject(
                """
                SELECT count(*)
                FROM execution_assignment_intents
                WHERE execution_row_id = ?
                """,

                Long.class,
                execution.id()
        );
    }

    private long dispatchOutboxCount(
            ExecutionFixture execution
    ) {

        return jdbc.queryForObject(
                """
                SELECT count(*)
                FROM outbox_events
                WHERE aggregate_type = 'EXECUTION'
                  AND aggregate_id::text = ?
                  AND event_type =
                      'EXECUTION_ASSIGNMENT_REQUESTED'
                """,

                Long.class,
                execution.executionId().toString()
        );
    }

    private long openDispatchCount(
            WorkerFixture worker
    ) {

        return jdbc.queryForObject(
                """
                SELECT count(*)
                FROM execution_assignment_intents
                WHERE worker_registry_id = ?
                  AND worker_instance_id = ?
                  AND status = 'OPEN'
                """,

                Long.class,
                worker.id(),
                worker.instanceId()
        );
    }

    private void assertNoDispatch(
            ExecutionFixture execution
    ) {

        assertEquals(
                0L,
                dispatchIntentCount(execution)
        );

        assertEquals(
                0L,
                dispatchOutboxCount(execution)
        );
    }

    private void configureTimeouts() {

        jdbc.execute(
                "SET LOCAL lock_timeout = '15s'"
        );

        jdbc.execute(
                "SET LOCAL statement_timeout = '20s'"
        );
    }

    private int backendPid() {

        return jdbc.queryForObject(
                "SELECT pg_backend_pid()",
                Integer.class
        );
    }

    private void awaitBlocked(
            int blockingPid,
            int waitingPid
    ) throws InterruptedException {

        long deadline =
                System.nanoTime()
                + TimeUnit.SECONDS.toNanos(8);

        while (System.nanoTime() < deadline) {

            Boolean blocked = jdbc.queryForObject(
                    """
                    SELECT CAST(? AS integer) = ANY(
                        pg_blocking_pids(
                            CAST(? AS integer)
                        )
                    )
                    """,

                    Boolean.class,

                    blockingPid,
                    waitingPid
            );

            if (Boolean.TRUE.equals(blocked)) {

                return;
            }

            Thread.sleep(20);
        }

        fail(
                "PostgreSQL did not confirm expected "
                + "claim transaction contention"
        );
    }

    private static void awaitRelease(
            CountDownLatch release
    ) {

        try {

            assertTrue(
                    release.await(
                            20,
                            TimeUnit.SECONDS
                    ),

                    "Timed out waiting for claim release"
            );

        } catch (InterruptedException failure) {

            Thread.currentThread().interrupt();

            throw new IllegalStateException(
                    "Claim transaction interrupted",
                    failure
            );
        }
    }


    @Test
    void shouldApplyCompetingWorkerResultExactlyOnce()
            throws Exception {

        verifyConcurrentResultApplication(false);
    }

    @Test
    void shouldApplyWorkerResultAfterCompetingTransactionRollback()
            throws Exception {

        verifyConcurrentResultApplication(true);
    }

    @Test
    void shouldRecoverCompetingExpiredLeaseExactlyOnce()
            throws Exception {

        verifyConcurrentLeaseRecovery(false);
    }

    @Test
    void shouldRecoverExpiredLeaseAfterCompetingTransactionRollback()
            throws Exception {

        verifyConcurrentLeaseRecovery(true);
    }

    @Test
    void shouldScheduleCompetingRetriesExactlyOnce()
            throws Exception {

        verifyConcurrentRetryScheduling(false);
    }

    @Test
    void shouldScheduleRetryAfterCompetingTransactionRollback()
            throws Exception {

        verifyConcurrentRetryScheduling(true);
    }

    @Test
    void shouldRequeueCompetingDueRetriesExactlyOnce()
            throws Exception {

        verifyConcurrentRetryRequeue(false);
    }

    @Test
    void shouldRequeueRetryAfterCompetingTransactionRollback()
            throws Exception {

        verifyConcurrentRetryRequeue(true);
    }

    private record RecoveryFixture(

            WorkerFixture worker,

            ExecutionFixture execution,

            ClaimRequest request
    ) {}

    private RecoveryFixture createCommittedRecoveryFixture() {

        WorkerFixture worker = createWorker();

        ExecutionFixture execution =
                createExecution();

        ClaimRequest request =
                createAssignment(
                        worker,
                        execution
                );

        Long intentCount = jdbc.queryForObject(
                """
                SELECT count(*)

                FROM execution_assignment_intents

                WHERE event_id = ?
                """,

                Long.class,

                request.assignmentEventId()
        );

        assertNotNull(intentCount);

        if (intentCount == 0L) {

            AssignmentIntentTestFixtures.authorizeReceipt(
                    jdbc,
                    request.assignmentEventId()
            );
        }

        assertTrue(
                claims.claim(request).isPresent()
        );

        assertEquals(1, activeJobs(worker));

        return new RecoveryFixture(
                worker,
                execution,
                request
        );
    }

    private DistributedWorkerResultDiscoveryService.Candidate
    receiveCommittedResult(
            RecoveryFixture fixture,
            boolean successful
    ) {

        var grant = grants.findGrant(
                fixture.request()
        ).orElseThrow();

        com.taskmesh.common.execution.HandlerExecutionOutcome
                outcome;

        if (successful) {

            outcome =
                    com.taskmesh.common.execution
                            .HandlerExecutionOutcome.success(

                                    com.taskmesh.common.execution
                                            .JobHandlerResult.success(
                                                    Map.of(
                                                            "status",
                                                            "completed",

                                                            "records",
                                                            42
                                                    )
                                            )
                            );

        } else {

            outcome =
                    com.taskmesh.common.execution
                            .HandlerExecutionOutcome.failure(

                                    com.taskmesh.common.execution
                                            .JobHandlerException.Code
                                            .TRANSIENT_FAILURE,

                                    "Controlled concurrency retry"
                            );
        }

        var report =
                com.taskmesh.common.execution
                        .WorkerExecutionResult.fromGrant(

                                UUID.randomUUID(),

                                grant,

                                grant.startedAt(),

                                outcome
                        );

        assertEquals(
                WorkerResultReceiptService
                        .Disposition.DURABLY_RECEIVED,

                resultReceipts.receive(

                        fixture.worker().workerId(),

                        report
                )
        );

        return resultDiscovery.discover(100, null)

                .candidates()

                .stream()

                .filter(candidate ->
                        candidate.reportId()
                                .equals(report.reportId())
                )

                .findFirst()

                .orElseThrow();
    }

    private void verifyConcurrentResultApplication(
            boolean rollbackFirst
    ) throws Exception {

        RecoveryFixture fixture =
                createCommittedRecoveryFixture();

        var candidate =
                receiveCommittedResult(fixture, true);

        long initialWorkerVersion =
                workerVersion(fixture.worker());

        RaceResult race = raceOperations(

                () -> resultApplication.apply(candidate),

                () -> resultApplication.apply(candidate),

                rollbackFirst
        );

        assertExpectedRecoveryRace(
                race,
                rollbackFirst
        );

        assertEquals(
                0,
                activeJobs(fixture.worker())
        );

        assertEquals(
                initialWorkerVersion + 1,

                workerVersion(fixture.worker())
        );

        assertEquals(
                1L,

                jdbc.queryForObject(
                        """
                        SELECT count(*)

                        FROM worker_result_inbox r

                        JOIN execution_attempts a
                            ON a.id = r.attempt_id

                        JOIN execution_leases l
                            ON l.attempt_id = a.id

                        JOIN job_executions e
                            ON e.id = r.execution_row_id

                        WHERE r.report_id = ?

                          AND r.status = 'APPLIED'

                          AND r.version = ?

                          AND a.status = 'SUCCEEDED'

                          AND a.result_payload =
                              r.result_payload

                          AND l.status = 'RELEASED'

                          AND l.release_reason =
                              'ATTEMPT_COMPLETED'

                          AND e.status = 'SUCCEEDED'

                          AND e.version = ?

                          AND e.result_payload =
                              r.result_payload

                          AND e.attempt_count = 1
                        """,

                        Long.class,

                        candidate.reportId(),

                        candidate.receiptVersion() + 1,

                        candidate.executionVersion() + 1
                )
        );

        assertSingleRecoveryEvent(
                fixture,
                "EXECUTION_SUCCEEDED"
        );

        assertFalse(
                resultApplication.apply(candidate)
        );
    }

    private void expireCommittedOwnership(
            RecoveryFixture fixture
    ) {

        transactions.executeWithoutResult(
                status -> {

                    configureTimeouts();

                    assertEquals(
                            1,

                            jdbc.update(
                                    """
                                    WITH stamp AS MATERIALIZED (

                                        SELECT clock_timestamp()
                                                - interval '400 seconds'
                                                AS ts
                                    )

                                    UPDATE job_executions e

                                    SET started_at = stamp.ts,

                                        scheduled_at =
                                            stamp.ts
                                            - interval '120 seconds',

                                        available_at =
                                            stamp.ts
                                            - interval '60 seconds',

                                        queued_at =
                                            stamp.ts
                                            - interval '30 seconds'

                                    FROM stamp

                                    WHERE e.id = ?

                                      AND e.status = 'RUNNING'
                                    """,

                                    fixture.execution().id()
                            )
                    );

                    assertEquals(
                            1,

                            jdbc.update(
                                    """
                                    UPDATE execution_attempts a

                                    SET started_at = e.started_at

                                    FROM job_executions e

                                    WHERE a.execution_id = e.id

                                      AND e.id = ?

                                      AND a.status = 'RUNNING'
                                    """,

                                    fixture.execution().id()
                            )
                    );

                    assertEquals(
                            1,

                            jdbc.update(
                                    """
                                    UPDATE execution_leases l

                                    SET acquired_at = e.started_at,

                                        renewed_at = e.started_at,

                                        expires_at =
                                            e.started_at
                                            + interval '330 seconds'

                                    FROM job_executions e

                                    WHERE l.execution_id = e.id

                                      AND e.id = ?

                                      AND l.status = 'ACTIVE'
                                    """,

                                    fixture.execution().id()
                            )
                    );
                }
        );
    }

    private void verifyConcurrentLeaseRecovery(
            boolean rollbackFirst
    ) throws Exception {

        RecoveryFixture fixture =
                createCommittedRecoveryFixture();

        expireCommittedOwnership(fixture);

        var candidate =
                leaseRecoveryDiscovery.discover(100)

                        .stream()

                        .filter(item ->
                                item.executionRowId()
                                        == fixture.execution().id()
                        )

                        .findFirst()

                        .orElseThrow();

        long initialWorkerVersion =
                workerVersion(fixture.worker());

        RaceResult race = raceOperations(

                () -> leaseRecovery.recover(candidate),

                () -> leaseRecovery.recover(candidate),

                rollbackFirst
        );

        assertExpectedRecoveryRace(
                race,
                rollbackFirst
        );

        assertEquals(
                0,
                activeJobs(fixture.worker())
        );

        assertEquals(
                initialWorkerVersion + 1,

                workerVersion(fixture.worker())
        );

        assertEquals(
                1L,

                jdbc.queryForObject(
                        """
                        SELECT count(*)

                        FROM job_executions e

                        JOIN execution_attempts a
                            ON a.execution_id = e.id

                        JOIN execution_leases l
                            ON l.attempt_id = a.id

                        WHERE e.id = ?

                          AND e.status = 'TIMED_OUT'

                          AND e.version = ?

                          AND e.completed_at IS NULL

                          AND e.attempt_count = 1

                          AND a.status = 'ABANDONED'

                          AND a.completed_at IS NOT NULL

                          AND a.error_code = 'LEASE_EXPIRED'

                          AND l.status = 'EXPIRED'

                          AND l.release_reason =
                              'LEASE_EXPIRED'

                          AND l.released_at >= l.expires_at

                          AND l.fencing_token =
                              a.fencing_token
                        """,

                        Long.class,

                        fixture.execution().id(),

                        candidate.executionVersion() + 1
                )
        );

        assertSingleRecoveryEvent(
                fixture,
                "EXECUTION_TIMED_OUT"
        );

        assertFalse(
                leaseRecovery.recover(candidate)
        );

        var remainingRecoveryCandidates =
                leaseRecoveryDiscovery.discover(100);

        assertTrue(
                remainingRecoveryCandidates.isEmpty(),

                () -> "Unexpected remaining recovery candidates: "
                        + remainingRecoveryCandidates
        );
    }

    private DistributedExecutionRetryService.Candidate
    findCommittedRetryCandidate(
            RecoveryFixture fixture
    ) {

        return retryService.discover(100)

                .stream()

                .filter(candidate ->
                        candidate.executionRowId()
                                == fixture.execution().id()
                )

                .findFirst()

                .orElseThrow();
    }

    private RecoveryFixture createCommittedRetryFixture() {

        RecoveryFixture fixture =
                createCommittedRecoveryFixture();

        var failure =
                receiveCommittedResult(fixture, false);

        assertTrue(
                resultApplication.apply(failure)
        );

        assertEquals(
                0,
                activeJobs(fixture.worker())
        );

        return fixture;
    }

    private void verifyConcurrentRetryScheduling(
            boolean rollbackFirst
    ) throws Exception {

        RecoveryFixture fixture =
                createCommittedRetryFixture();

        var candidate =
                findCommittedRetryCandidate(fixture);

        long initialWorkerVersion =
                workerVersion(fixture.worker());

        RaceResult race = raceOperations(

                () -> retryService.advance(candidate),

                () -> retryService.advance(candidate),

                rollbackFirst
        );

        assertExpectedRecoveryRace(
                race,
                rollbackFirst
        );

        assertEquals(
                1L,

                jdbc.queryForObject(
                        """
                        SELECT count(*)

                        FROM job_executions

                        WHERE id = ?

                          AND status = 'RETRY_SCHEDULED'

                          AND version = ?

                          AND next_retry_at IS NOT NULL

                          AND next_retry_at = available_at

                          AND completed_at IS NULL

                          AND attempt_count = 1
                        """,

                        Long.class,

                        fixture.execution().id(),

                        candidate.executionVersion() + 1
                )
        );

        assertEquals(
                0,
                activeJobs(fixture.worker())
        );

        assertEquals(
                initialWorkerVersion,

                workerVersion(fixture.worker())
        );

        assertSingleRecoveryEvent(
                fixture,
                "EXECUTION_RETRY_SCHEDULED"
        );

        assertFalse(
                retryService.advance(candidate)
        );

        assertHistoricalRetryOwnership(fixture);
    }

    private void verifyConcurrentRetryRequeue(
            boolean rollbackFirst
    ) throws Exception {

        RecoveryFixture fixture =
                createCommittedRetryFixture();

        var failure =
                findCommittedRetryCandidate(fixture);

        assertTrue(
                retryService.advance(failure)
        );

        assertEquals(
                1,

                jdbc.update(
                        """
                        WITH stamp AS MATERIALIZED (

                            SELECT clock_timestamp()
                                    - interval '1 second'
                                    AS ts
                        )

                        UPDATE job_executions e

                        SET next_retry_at = stamp.ts,

                            available_at = stamp.ts

                        FROM stamp

                        WHERE e.id = ?

                          AND e.status = 'RETRY_SCHEDULED'
                        """,

                        fixture.execution().id()
                )
        );

        var due =
                findCommittedRetryCandidate(fixture);

        long initialWorkerVersion =
                workerVersion(fixture.worker());

        RaceResult race = raceOperations(

                () -> retryService.advance(due),

                () -> retryService.advance(due),

                rollbackFirst
        );

        assertExpectedRecoveryRace(
                race,
                rollbackFirst
        );

        assertEquals(
                1L,

                jdbc.queryForObject(
                        """
                        SELECT count(*)

                        FROM job_executions

                        WHERE id = ?

                          AND status = 'QUEUED'

                          AND version = ?

                          AND attempt_count = 1

                          AND next_retry_at IS NULL

                          AND started_at IS NULL

                          AND completed_at IS NULL

                          AND queued_at IS NOT NULL

                          AND available_at <=
                              clock_timestamp()
                        """,

                        Long.class,

                        fixture.execution().id(),

                        due.executionVersion() + 1
                )
        );

        assertEquals(
                0,
                activeJobs(fixture.worker())
        );

        assertEquals(
                initialWorkerVersion,

                workerVersion(fixture.worker())
        );

        assertSingleRecoveryEvent(
                fixture,
                "EXECUTION_RETRY_SCHEDULED"
        );

        assertSingleRecoveryEvent(
                fixture,
                "EXECUTION_QUEUED"
        );

        assertFalse(
                retryService.advance(due)
        );

        assertHistoricalRetryOwnership(fixture);

        assertTrue(
                claims.claim(fixture.request())
                        .isEmpty()
        );
    }

    private void assertHistoricalRetryOwnership(
            RecoveryFixture fixture
    ) {

        assertEquals(
                1L,

                jdbc.queryForObject(
                        """
                        SELECT count(*)

                        FROM execution_attempts a

                        JOIN execution_leases l
                            ON l.attempt_id = a.id

                        JOIN worker_result_inbox r
                            ON r.attempt_id = a.id

                        WHERE a.execution_id = ?

                          AND a.attempt_number = 1

                          AND a.status = 'FAILED'

                          AND a.error_code =
                              'TRANSIENT_FAILURE'

                          AND l.status = 'RELEASED'

                          AND r.status = 'APPLIED'
                        """,

                        Long.class,

                        fixture.execution().id()
                )
        );

        assertEquals(
                "CLAIMED",

                AssignmentIntentTestFixtures.status(
                        jdbc,
                        fixture.request().assignmentEventId()
                )
        );

        assertTrue(
                grants.findGrant(fixture.request())
                        .isEmpty()
        );
    }

    private void assertExpectedRecoveryRace(
            RaceResult race,
            boolean rollbackFirst
    ) {

        // Transaction A executes its operation
        // successfully before committing or rolling back.

        assertTrue(race.firstAccepted());

        // B succeeds only if A rolls back.

        assertEquals(
                rollbackFirst,

                race.secondAccepted()
        );
    }

    private void assertSingleRecoveryEvent(
            RecoveryFixture fixture,
            String eventType
    ) {

        assertEquals(
                1L,

                jdbc.queryForObject(
                        """
                        SELECT count(*)

                        FROM audit_logs

                        WHERE resource_type = 'EXECUTION'

                          AND resource_id = ?

                          AND action = ?
                        """,

                        Long.class,

                        fixture.execution()
                                .executionId()
                                .toString(),

                        eventType
                )
        );

        assertEquals(
                1L,

                jdbc.queryForObject(
                        """
                        SELECT count(*)

                        FROM outbox_events

                        WHERE aggregate_type = 'EXECUTION'

                          AND aggregate_id = ?

                          AND event_type = ?

                          AND status = 'PENDING'
                        """,

                        Long.class,

                        fixture.execution()
                                .executionId()
                                .toString(),

                        eventType
                )
        );
    }


    @Test
    void shouldPreserveCommittedReceiptAgainstWaitingRecovery()
            throws Exception {

        verifyReceiptRecoveryRace(false);
    }

    @Test
    void shouldRecoverWhenCompetingReceiptTransactionRollsBack()
            throws Exception {

        verifyReceiptRecoveryRace(true);
    }

    @Test
    void shouldPreventStaleRecoveryAfterResultApplicationCommits()
            throws Exception {

        verifyApplicationRecoveryRace(false);
    }

    @Test
    void shouldProtectDurableReceiptAfterResultApplicationRollsBack()
            throws Exception {

        verifyApplicationRecoveryRace(true);
    }

    @Test
    void shouldReleaseBothSharedWorkerSlotsDuringConcurrentCompletion()
            throws Exception {

        WorkerFixture worker = createWorker();

        assertEquals(
                1,

                jdbc.update(
                        """
                        UPDATE workers

                        SET max_concurrent_jobs = 2,

                            version = version + 1

                        WHERE id = ?
                        """,

                        worker.id()
                )
        );

        var snapshot = new WorkerPresenceSnapshot(

                worker.workerId(),

                worker.instanceId(),

                2L,

                2,

                0,

                2,

                0,

                true
        );

        assertEquals(
                WorkerPresenceRedisRepository
                        .UpdateResult.ACCEPTED,

                presence.update(snapshot, 60)
        );

        RecoveryFixture first =
                createSharedWorkerRecoveryFixture(worker);

        RecoveryFixture second =
                createSharedWorkerRecoveryFixture(worker);

        assertEquals(2, activeJobs(worker));

        long initialWorkerVersion =
                workerVersion(worker);

        var firstResult =
                receiveCommittedResult(first, true);

        var secondResult =
                receiveCommittedResult(second, true);

        RaceResult race = raceOperations(

                () -> resultApplication.apply(firstResult),

                () -> resultApplication.apply(secondResult),

                false
        );

        assertTrue(race.firstAccepted());

        assertTrue(race.secondAccepted());

        assertEquals(0, activeJobs(worker));

        assertEquals(
                initialWorkerVersion + 2,

                workerVersion(worker)
        );

        assertCompletedCrossCoordinatorResult(
                first,
                firstResult
        );

        assertCompletedCrossCoordinatorResult(
                second,
                secondResult
        );

        assertFalse(
                resultApplication.apply(firstResult)
        );

        assertFalse(
                resultApplication.apply(secondResult)
        );

        assertEquals(
                initialWorkerVersion + 2,

                workerVersion(worker)
        );
    }

    @Test
    void shouldRollbackCompleteResultApplicationWithoutCompetitor() {

        RecoveryFixture fixture =
                createCommittedRecoveryFixture();

        var candidate =
                receiveCommittedResult(fixture, true);

        long initialWorkerVersion =
                workerVersion(fixture.worker());

        transactions.executeWithoutResult(
                transaction -> {

                    configureTimeouts();

                    assertTrue(
                            resultApplication.apply(candidate)
                    );

                    assertCompletedCrossCoordinatorResult(
                            fixture,
                            candidate
                    );

                    assertEquals(
                            0,

                            activeJobs(fixture.worker())
                    );

                    transaction.setRollbackOnly();
                }
        );

        // Inspect committed state before allowing
        // another transaction to apply the receipt.

        assertResultApplicationRolledBack(
                fixture,
                candidate,
                initialWorkerVersion
        );

        assertTrue(
                resultApplication.apply(candidate)
        );

        assertCompletedCrossCoordinatorResult(
                fixture,
                candidate
        );

        assertEquals(
                initialWorkerVersion + 1,

                workerVersion(fixture.worker())
        );
    }

    @Test
    void shouldRollbackResultApplicationWhenOutboxInsertionFails() {

        RecoveryFixture fixture =
                createCommittedRecoveryFixture();

        var candidate =
                receiveCommittedResult(fixture, true);

        long initialWorkerVersion =
                workerVersion(fixture.worker());

        String constraintName =
                "chk_test_reject_completion_event";

        RuntimeException failure = assertThrows(

                RuntimeException.class,

                () -> transactions.executeWithoutResult(
                        transaction -> {

                            configureTimeouts();

                            /*
                             * PostgreSQL transactional DDL.
                             *
                             * Reject only this fixture's
                             * successful completion event.
                             *
                             * NOT VALID avoids scanning
                             * pre-existing outbox rows.
                             *
                             * The transaction rollback
                             * removes the test constraint.
                             */

                            jdbc.execute(
                                    """
                                    ALTER TABLE outbox_events

                                    ADD CONSTRAINT %s

                                    CHECK (

                                        event_type <>
                                            'EXECUTION_SUCCEEDED'

                                        OR aggregate_id::text <>
                                            '%s'
                                    )

                                    NOT VALID
                                    """.formatted(

                                            constraintName,

                                            fixture.execution()
                                                    .executionId()
                                    )
                            );

                            assertTrue(
                                    resultApplication.apply(
                                            candidate
                                    )
                            );
                        }
                )
        );

        /*
         * Verify the intended database constraint,
         * not an unrelated runtime exception.
         */

        boolean expectedConstraintFailure = false;

        Throwable cause = failure;

        while (cause != null) {

            if (cause instanceof java.sql.SQLException sql) {

                if ("23514".equals(sql.getSQLState())

                        && sql.getMessage() != null

                        && sql.getMessage().contains(
                                constraintName
                        )) {

                    expectedConstraintFailure = true;

                    break;
                }
            }

            cause = cause.getCause();
        }

        assertTrue(
                expectedConstraintFailure,

                () -> "Unexpected failure: " + failure
        );

        assertEquals(
                0L,

                jdbc.queryForObject(
                        """
                        SELECT count(*)

                        FROM pg_constraint

                        WHERE conname = ?

                          AND conrelid =
                              'outbox_events'::regclass
                        """,

                        Long.class,

                        constraintName
                )
        );

        assertResultApplicationRolledBack(
                fixture,
                candidate,
                initialWorkerVersion
        );

        // Retry after the database failure.

        assertTrue(
                resultApplication.apply(candidate)
        );

        assertCompletedCrossCoordinatorResult(
                fixture,
                candidate
        );

        assertEquals(
                initialWorkerVersion + 1,

                workerVersion(fixture.worker())
        );
    }

    private record ReceiptRecoveryFixture(

            RecoveryFixture ownership,

            com.taskmesh.common.execution.WorkerExecutionResult
                    report,

            DistributedExecutionLeaseRecoveryDiscoveryService
                    .Candidate recovery

    ) {}

    private ReceiptRecoveryFixture prepareReceiptRecoveryRace() {

        RecoveryFixture fixture =
                createCommittedRecoveryFixture();

        /*
         * Reuse the existing historical ownership
         * fixture and shift it to 60 seconds old.
         *
         * The execution's normal budget is 300s.
         * Its original lease budget is 330s.
         */

        expireCommittedOwnership(fixture);

        transactions.executeWithoutResult(
                transaction -> {

                    configureTimeouts();

                    assertEquals(
                            1,

                            jdbc.update(
                                    """
                                    UPDATE job_executions

                                    SET started_at =
                                        started_at
                                        + interval '340 seconds'

                                    WHERE id = ?
                                    """,

                                    fixture.execution().id()
                            )
                    );

                    assertEquals(
                            1,

                            jdbc.update(
                                    """
                                    UPDATE execution_attempts a

                                    SET started_at = e.started_at

                                    FROM job_executions e

                                    WHERE a.execution_id = e.id

                                      AND e.id = ?
                                    """,

                                    fixture.execution().id()
                            )
                    );

                    assertEquals(
                            1,

                            jdbc.update(
                                    """
                                    UPDATE execution_leases l

                                    SET acquired_at = e.started_at,

                                        renewed_at = e.started_at,

                                        expires_at =
                                            e.started_at
                                            + interval '330 seconds'

                                    FROM job_executions e

                                    WHERE l.execution_id = e.id

                                      AND e.id = ?
                                    """,

                                    fixture.execution().id()
                            )
                    );
                }
        );

        var grant = grants.findGrant(
                fixture.request()
        ).orElseThrow();

        var outcome =
                com.taskmesh.common.execution
                        .HandlerExecutionOutcome.success(

                                com.taskmesh.common.execution
                                        .JobHandlerResult.success(
                                                Map.of(
                                                        "status",
                                                        "completed",

                                                        "records",
                                                        42
                                                )
                                        )
                        );

        var report =
                com.taskmesh.common.execution
                        .WorkerExecutionResult.fromGrant(

                                UUID.randomUUID(),

                                grant,

                                grant.startedAt(),

                                outcome
                        );

        /*
         * Controlled expiry fixture.
         *
         * Discover a recovery candidate without
         * waiting several minutes in real time.
         */

        assertEquals(
                1,

                jdbc.update(
                        """
                        UPDATE execution_leases

                        SET expires_at =
                            acquired_at
                            + interval '30 seconds'

                        WHERE execution_id = ?

                          AND status = 'ACTIVE'
                        """,

                        fixture.execution().id()
                )
        );

        var recovery =
                leaseRecoveryDiscovery.discover(100)

                        .stream()

                        .filter(candidate ->
                                candidate.executionRowId()
                                        == fixture.execution().id()
                        )

                        .findFirst()

                        .orElseThrow();

        return new ReceiptRecoveryFixture(

                fixture,

                report,

                recovery
        );
    }

    private boolean receiveBeforeControlledExpiration(
            ReceiptRecoveryFixture fixture
    ) {

        /*
         * This method must execute inside the
         * first race transaction.
         *
         * Lock the worker before changing the
         * controlled lease deadline.
         */

        assertEquals(
                fixture.ownership().worker().id(),

                jdbc.queryForObject(
                        """
                        SELECT id

                        FROM workers

                        WHERE id = ?

                        FOR UPDATE
                        """,

                        Long.class,

                        fixture.ownership().worker().id()
                )
        );

        /*
         * Temporarily restore the original valid
         * lease deadline to accept the genuine report.
         *
         * Afterwards, restore the expired deadline
         * to model expiration following receipt.
         *
         * These timestamp changes are test-only.
         */

        assertEquals(
                1,

                jdbc.update(
                        """
                        UPDATE execution_leases

                        SET expires_at =
                            acquired_at
                            + interval '330 seconds'

                        WHERE id = ?

                          AND status = 'ACTIVE'
                        """,

                        fixture.recovery().leaseRowId()
                )
        );

        assertEquals(
                WorkerResultReceiptService
                        .Disposition.DURABLY_RECEIVED,

                resultReceipts.receive(

                        fixture.ownership()
                                .worker()
                                .workerId(),

                        fixture.report()
                )
        );

        assertEquals(
                1,

                jdbc.update(
                        """
                        UPDATE execution_leases

                        SET expires_at = ?

                        WHERE id = ?

                          AND status = 'ACTIVE'
                        """,

                        fixture.recovery().expiresAt(),

                        fixture.recovery().leaseRowId()
                )
        );

        return true;
    }

    private void verifyReceiptRecoveryRace(
            boolean rollbackFirst
    ) throws Exception {

        ReceiptRecoveryFixture fixture =
                prepareReceiptRecoveryRace();

        RecoveryFixture ownership =
                fixture.ownership();

        long workerVersionBefore =
                workerVersion(ownership.worker());

        RaceResult race = raceOperations(

                () -> receiveBeforeControlledExpiration(
                        fixture
                ),

                () -> leaseRecovery.recover(
                        fixture.recovery()
                ),

                rollbackFirst
        );

        assertTrue(race.firstAccepted());

        assertEquals(
                rollbackFirst,

                race.secondAccepted()
        );

        if (rollbackFirst) {

            assertEquals(
                    0L,

                    jdbc.queryForObject(
                            """
                            SELECT count(*)

                            FROM worker_result_inbox

                            WHERE report_id = ?
                            """,

                            Long.class,

                            fixture.report().reportId()
                    )
            );

            assertEquals(
                    0,

                    activeJobs(ownership.worker())
            );

            assertEquals(
                    workerVersionBefore + 1,

                    workerVersion(ownership.worker())
            );

            assertSingleRecoveryEvent(
                    ownership,
                    "EXECUTION_TIMED_OUT"
            );

            assertEquals(
                    1L,

                    jdbc.queryForObject(
                            """
                            SELECT count(*)

                            FROM job_executions e

                            JOIN execution_attempts a
                                ON a.execution_id = e.id

                            JOIN execution_leases l
                                ON l.attempt_id = a.id

                            WHERE e.id = ?

                              AND e.status = 'TIMED_OUT'

                              AND a.status = 'ABANDONED'

                              AND l.status = 'EXPIRED'
                            """,

                            Long.class,

                            ownership.execution().id()
                    )
            );

        } else {

            assertEquals(
                    workerVersionBefore,

                    workerVersion(ownership.worker())
            );

            assertEquals(
                    1,

                    activeJobs(ownership.worker())
            );

            var receipt = findCrossCoordinatorReceipt(
                    fixture.report().reportId()
            );

            assertFalse(
                    leaseRecovery.recover(
                            fixture.recovery()
                    )
            );

            assertTrue(
                    resultApplication.apply(receipt)
            );

            assertCompletedCrossCoordinatorResult(
                    ownership,
                    receipt
            );

            assertEquals(
                    workerVersionBefore + 1,

                    workerVersion(ownership.worker())
            );
        }
    }

    private void verifyApplicationRecoveryRace(
            boolean rollbackFirst
    ) throws Exception {

        ReceiptRecoveryFixture fixture =
                prepareReceiptRecoveryRace();

        RecoveryFixture ownership =
                fixture.ownership();

        // Receipt is committed before either
        // competing application/recovery transaction.

        transactions.executeWithoutResult(
                transaction -> {

                    configureTimeouts();

                    assertTrue(
                            receiveBeforeControlledExpiration(
                                    fixture
                            )
                    );
                }
        );

        var receipt = findCrossCoordinatorReceipt(
                fixture.report().reportId()
        );

        long workerVersionBefore =
                workerVersion(ownership.worker());

        RaceResult race = raceOperations(

                () -> resultApplication.apply(receipt),

                () -> leaseRecovery.recover(
                        fixture.recovery()
                ),

                rollbackFirst
        );

        assertTrue(race.firstAccepted());

        /*
         * Recovery must fail in both cases.
         *
         * Commit: ownership already finalized.
         *
         * Rollback: the original durable receipt
         * still protects ownership from recovery.
         */

        assertFalse(race.secondAccepted());

        if (rollbackFirst) {

            assertEquals(
                    workerVersionBefore,

                    workerVersion(ownership.worker())
            );

            assertEquals(
                    1,

                    activeJobs(ownership.worker())
            );

            assertEquals(
                    1L,

                    jdbc.queryForObject(
                            """
                            SELECT count(*)

                            FROM worker_result_inbox r

                            JOIN execution_attempts a
                                ON a.id = r.attempt_id

                            JOIN execution_leases l
                                ON l.attempt_id = a.id

                            JOIN job_executions e
                                ON e.id = r.execution_row_id

                            WHERE r.report_id = ?

                              AND r.status = 'PENDING'

                              AND r.processed_at IS NULL

                              AND r.version = ?

                              AND a.status = 'RUNNING'

                              AND l.status = 'ACTIVE'

                              AND e.status = 'RUNNING'
                            """,

                            Long.class,

                            receipt.reportId(),

                            receipt.receiptVersion()
                    )
            );

            assertTrue(
                    resultApplication.apply(receipt)
            );
        }

        assertCompletedCrossCoordinatorResult(
                ownership,
                receipt
        );

        assertEquals(
                workerVersionBefore + 1,

                workerVersion(ownership.worker())
        );

        assertEquals(
                0,

                activeJobs(ownership.worker())
        );

        assertFalse(
                leaseRecovery.recover(
                        fixture.recovery()
                )
        );
    }

    private RecoveryFixture createSharedWorkerRecoveryFixture(
            WorkerFixture worker
    ) {

        ExecutionFixture execution =
                createExecution();

        ClaimRequest request =
                createAssignment(worker, execution);

        Long count = jdbc.queryForObject(
                """
                SELECT count(*)

                FROM execution_assignment_intents

                WHERE event_id = ?
                """,

                Long.class,

                request.assignmentEventId()
        );

        assertNotNull(count);

        if (count == 0L) {

            AssignmentIntentTestFixtures.authorizeReceipt(

                    jdbc,

                    request.assignmentEventId()
            );
        }

        assertTrue(
                claims.claim(request).isPresent()
        );

        return new RecoveryFixture(

                worker,

                execution,

                request
        );
    }

    private DistributedWorkerResultDiscoveryService.Candidate
    findCrossCoordinatorReceipt(UUID reportId) {

        return resultDiscovery.discover(100, null)

                .candidates()

                .stream()

                .filter(candidate ->
                        candidate.reportId().equals(reportId)
                )

                .findFirst()

                .orElseThrow();
    }

    private void assertCompletedCrossCoordinatorResult(

            RecoveryFixture fixture,

            DistributedWorkerResultDiscoveryService.Candidate
                    receipt
    ) {

        assertEquals(
                1L,

                jdbc.queryForObject(
                        """
                        SELECT count(*)

                        FROM worker_result_inbox r

                        JOIN execution_attempts a
                            ON a.id = r.attempt_id

                        JOIN execution_leases l
                            ON l.attempt_id = a.id

                        JOIN job_executions e
                            ON e.id = r.execution_row_id

                        WHERE r.report_id = ?

                          AND r.status = 'APPLIED'

                          AND r.version = ?

                          AND r.processed_at IS NOT NULL

                          AND a.status = 'SUCCEEDED'

                          AND a.completed_at = r.finished_at

                          AND a.result_payload =
                              r.result_payload

                          AND l.status = 'RELEASED'

                          AND l.release_reason =
                              'ATTEMPT_COMPLETED'

                          AND e.status = 'SUCCEEDED'

                          AND e.version = ?

                          AND e.result_payload =
                              r.result_payload
                        """,

                        Long.class,

                        receipt.reportId(),

                        receipt.receiptVersion() + 1,

                        receipt.executionVersion() + 1
                )
        );

        assertSingleRecoveryEvent(
                fixture,

                "EXECUTION_SUCCEEDED"
        );

        assertEquals(
                0L,

                jdbc.queryForObject(
                        """
                        SELECT count(*)

                        FROM outbox_events

                        WHERE aggregate_id::text = ?

                          AND event_type IN (

                              'EXECUTION_TIMED_OUT',

                              'EXECUTION_DEAD_LETTERED',

                              'EXECUTION_FAILED'
                          )
                        """,

                        Long.class,

                        fixture.execution()
                                .executionId()
                                .toString()
                )
        );
    }

    private void assertResultApplicationRolledBack(

            RecoveryFixture fixture,

            DistributedWorkerResultDiscoveryService.Candidate
                    receipt,

            long initialWorkerVersion
    ) {

        assertEquals(
                initialWorkerVersion,

                workerVersion(fixture.worker())
        );

        assertEquals(
                1,

                activeJobs(fixture.worker())
        );

        assertOwner(

                fixture.worker(),

                fixture.execution(),

                fixture.request()
        );

        assertEquals(
                1L,

                jdbc.queryForObject(
                        """
                        SELECT count(*)

                        FROM worker_result_inbox r

                        JOIN execution_attempts a
                            ON a.id = r.attempt_id

                        JOIN execution_leases l
                            ON l.attempt_id = a.id

                        JOIN job_executions e
                            ON e.id = r.execution_row_id

                        WHERE r.report_id = ?

                          AND r.status = 'PENDING'

                          AND r.version = ?

                          AND r.processed_at IS NULL

                          AND r.rejection_reason IS NULL

                          AND a.status = 'RUNNING'

                          AND a.completed_at IS NULL

                          AND a.result_payload IS NULL

                          AND l.status = 'ACTIVE'

                          AND l.released_at IS NULL

                          AND e.status = 'RUNNING'

                          AND e.version = ?

                          AND e.completed_at IS NULL

                          AND e.result_payload IS NULL
                        """,

                        Long.class,

                        receipt.reportId(),

                        receipt.receiptVersion(),

                        receipt.executionVersion()
                )
        );

        assertEquals(
                0L,

                jdbc.queryForObject(
                        """
                        SELECT count(*)

                        FROM outbox_events

                        WHERE aggregate_id::text = ?

                          AND event_type =
                              'EXECUTION_SUCCEEDED'
                        """,

                        Long.class,

                        fixture.execution()
                                .executionId()
                                .toString()
                )
        );

        assertEquals(
                0L,

                jdbc.queryForObject(
                        """
                        SELECT count(*)

                        FROM audit_logs

                        WHERE resource_type = 'EXECUTION'

                          AND resource_id = ?

                          AND action =
                              'EXECUTION_SUCCEEDED'
                        """,

                        Long.class,

                        fixture.execution()
                                .executionId()
                                .toString()
                )
        );

        assertEquals(
                receipt,

                findCrossCoordinatorReceipt(
                        receipt.reportId()
                )
        );
    }

    private WorkerFixture createWorker() {

        String workerId =
                "claim-concurrency-"
                + UUID.randomUUID();

        UUID instanceId =
                UUID.randomUUID();

        Long registryId = jdbc.queryForObject(
                """
                INSERT INTO workers (
                    worker_id,
                    instance_id,
                    worker_name,
                    status,
                    software_version,
                    max_concurrent_jobs,
                    active_jobs,
                    heartbeat_interval_seconds,
                    supported_job_types
                )
                VALUES (
                    ?, ?,
                    'Claim concurrency worker',
                    'ONLINE',
                    'test-1.0',
                    1,
                    0,
                    60,
                    CAST(? AS jsonb)
                )
                RETURNING id
                """,

                Long.class,

                workerId,
                instanceId,
                "[\"SIMULATION\"]"
        );

        assertNotNull(registryId);

        WorkerFixture worker =
                new WorkerFixture(
                        registryId,
                        workerId,
                        instanceId
                );

        workers.add(worker);

        var snapshot =
                new WorkerPresenceSnapshot(
                        workerId,
                        instanceId,
                        1L,
                        1,
                        0,
                        2,
                        0,
                        true
                );

        assertEquals(
                WorkerPresenceRedisRepository
                        .UpdateResult.ACCEPTED,

                presence.update(
                        snapshot,
                        60
                )
        );

        return worker;
    }

    private ExecutionFixture createExecution() {

        UUID executionId =
                UUID.randomUUID();

        Long executionRowId = jdbc.queryForObject(
                """
                INSERT INTO job_executions (
                    execution_id,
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
                    queued_at
                )
                VALUES (
                    ?, ?,
                    'DEPENDENCY',
                    'QUEUED',
                    'SIMULATION',
                    'NORMAL',
                    CAST(? AS jsonb),
                    300,
                    3,
                    10,
                    0,
                    clock_timestamp() - interval '120 seconds',
                    clock_timestamp() - interval '60 seconds',
                    clock_timestamp() - interval '30 seconds'
                )
                RETURNING id
                """,

                Long.class,

                executionId,
                jobId,
                "{\"durationMs\":500}"
        );

        assertNotNull(executionRowId);

        ExecutionFixture execution =
                new ExecutionFixture(
                        executionRowId,
                        executionId
                );

        executions.add(execution);

        return execution;
    }

    private ClaimRequest createAssignment(
            WorkerFixture worker,
            ExecutionFixture execution
    ) {

        return createAssignment(
                worker,
                execution,
                true
        );
    }

    private ClaimRequest createAssignment(
            WorkerFixture worker,
            ExecutionFixture execution,
            boolean authorized
    ) {

        UUID eventId =
                UUID.randomUUID();

        int inserted = jdbc.update(
                """
                INSERT INTO worker_assignment_inbox (
                    event_id,
                    event_version,
                    execution_id,
                    job_id,
                    worker_id,
                    worker_instance_id,
                    job_type,
                    expected_execution_version,
                    correlation_id,
                    occurred_at,
                    kafka_partition,
                    kafka_offset,
                    status
                )
                VALUES (
                    ?, 1, ?, ?, ?, ?,
                    'SIMULATION',
                    0, ?,
                    clock_timestamp(),
                    0, ?,
                    'PENDING'
                )
                """,

                eventId,
                execution.executionId(),
                jobId,
                worker.workerId(),
                worker.instanceId(),
                eventId,
                nextKafkaOffset++
        );

        assertEquals(
                1,
                inserted
        );

        assignments.add(eventId);

        if (authorized) {

            AssignmentIntentTestFixtures.authorizeReceipt(
                    jdbc,
                    eventId
            );
        }

        return new ClaimRequest(
                eventId,
                worker.workerId(),
                worker.instanceId()
        );
    }

    private void assertOwner(
            WorkerFixture worker,
            ExecutionFixture execution,
            ClaimRequest request
    ) {

        assertEquals(
                "CLAIMED",

                AssignmentIntentTestFixtures.status(
                        jdbc,
                        request.assignmentEventId()
                )
        );

        assertEquals(
                1L,

                jdbc.queryForObject(
                        """
                        SELECT count(*)
                        FROM job_executions e
                        JOIN execution_attempts a
                            ON a.execution_id = e.id
                        JOIN execution_leases l
                            ON l.execution_id = e.id
                           AND l.attempt_id = a.id
                           AND l.worker_id = a.worker_id
                           AND l.worker_instance_id =
                               a.worker_instance_id
                           AND l.fencing_token =
                               a.fencing_token
                        WHERE e.id = ?
                          AND e.status = 'RUNNING'
                          AND e.version = 1
                          AND e.attempt_count = 1
                          AND a.status = 'RUNNING'
                          AND a.attempt_number = 1
                          AND a.fencing_token = 1
                          AND a.worker_id = ?
                          AND a.worker_instance_id = ?
                          AND a.assignment_event_id = ?
                          AND a.started_at = e.started_at
                          AND l.acquired_at = a.started_at
                          AND l.status = 'ACTIVE'
                          AND l.expires_at > clock_timestamp()
                        """,

                        Long.class,

                        execution.id(),
                        worker.id(),
                        worker.instanceId(),
                        request.assignmentEventId()
                )
        );

        assertEquals(
                1L,
                countAttempts(execution)
        );

        assertEquals(
                1L,
                countLeases(execution)
        );

        assertEquals(
                1L,
                countAudits(execution)
        );

        assertEquals(
                1L,
                countOutboxEvents(execution)
        );

        assertPendingAssignment(request);
    }

    private void assertUnclaimed(
            ExecutionFixture execution,
            long expectedHistoricalAttempts,
            int expectedAttemptCount
    ) {

        var state = jdbc.queryForMap(
                """
                SELECT status,
                       version,
                       attempt_count,
                       started_at
                FROM job_executions
                WHERE id = ?
                """,

                execution.id()
        );

        assertEquals(
                "QUEUED",
                state.get("status")
        );

        assertEquals(
                0L,

                ((Number) state.get(
                        "version"
                )).longValue()
        );

        assertEquals(
                expectedAttemptCount,

                ((Number) state.get(
                        "attempt_count"
                )).intValue()
        );

        assertNull(
                state.get("started_at")
        );

        assertEquals(
                expectedHistoricalAttempts,
                countAttempts(execution)
        );

        assertEquals(
                0L,

                jdbc.queryForObject(
                        """
                        SELECT count(*)
                        FROM execution_attempts
                        WHERE execution_id = ?
                          AND status = 'RUNNING'
                        """,

                        Long.class,

                        execution.id()
                )
        );

        assertEquals(
                0L,
                countLeases(execution)
        );

        assertEquals(
                0L,
                countAudits(execution)
        );

        assertEquals(
                0L,
                countOutboxEvents(execution)
        );
    }

    private void assertPendingAssignment(
            ClaimRequest request
    ) {

        assertEquals(
                "PENDING",

                jdbc.queryForObject(
                        """
                        SELECT status
                        FROM worker_assignment_inbox
                        WHERE event_id = ?
                        """,

                        String.class,

                        request.assignmentEventId()
                )
        );
    }

    private int activeJobs(
            WorkerFixture worker
    ) {

        return jdbc.queryForObject(
                """
                SELECT active_jobs
                FROM workers
                WHERE id = ?
                """,

                Integer.class,

                worker.id()
        );
    }

    private long workerVersion(
            WorkerFixture worker
    ) {

        return jdbc.queryForObject(
                """
                SELECT version
                FROM workers
                WHERE id = ?
                """,

                Long.class,

                worker.id()
        );
    }

    private long countAttempts(
            ExecutionFixture execution
    ) {

        return jdbc.queryForObject(
                """
                SELECT count(*)
                FROM execution_attempts
                WHERE execution_id = ?
                """,

                Long.class,

                execution.id()
        );
    }

    private long countLeases(
            ExecutionFixture execution
    ) {

        return jdbc.queryForObject(
                """
                SELECT count(*)
                FROM execution_leases
                WHERE execution_id = ?
                """,

                Long.class,

                execution.id()
        );
    }

    private long countAudits(
            ExecutionFixture execution
    ) {

        return jdbc.queryForObject(
                """
                SELECT count(*)
                FROM audit_logs
                WHERE resource_type = 'EXECUTION'
                  AND resource_id = ?
                  AND action = 'EXECUTION_STARTED'
                """,

                Long.class,

                execution.executionId().toString()
        );
    }

    private long countOutboxEvents(
            ExecutionFixture execution
    ) {

        return jdbc.queryForObject(
                """
                SELECT count(*)
                FROM outbox_events
                WHERE aggregate_id::text = ?
                  AND event_type = 'EXECUTION_STARTED'
                """,

                Long.class,

                execution.executionId().toString()
        );
    }


    private String executionEngine(
            ExecutionFixture execution
    ) {

        return jdbc.queryForObject(
                """
                SELECT execution_engine

                FROM job_executions

                WHERE id = ?
                """,

                String.class,

                execution.id()
        );
    }

    private DistributedDispatchEligibilityService.DispatchRequest
    ownershipDispatchRequest(
            WorkerFixture worker,
            ExecutionFixture execution
    ) {

        Long version = jdbc.queryForObject(
                """
                SELECT version

                FROM job_executions

                WHERE id = ?
                """,

                Long.class,

                execution.id()
        );

        return new DistributedDispatchEligibilityService
                .DispatchRequest(
                        execution.id(),
                        execution.executionId(),
                        jobId,
                        JobType.SIMULATION,
                        version,
                        worker.workerId(),
                        worker.instanceId()
                );
    }

    @Test
    void shouldDiscoverOnlyDistributedEligibleOwnership() {

        var unassigned = createExecution();

        var local = createExecution();

        var distributed = createExecution();

        var unresolved = createExecution();

        assertEquals(
                1,
                jdbc.update(
                        """
                        UPDATE job_executions

                        SET execution_engine = 'LOCAL',
                            attempt_count = 1

                        WHERE id = ?
                        """,
                        local.id()
                )
        );

        assertEquals(
                1,
                jdbc.update(
                        """
                        UPDATE job_executions

                        SET execution_engine = 'DISTRIBUTED'

                        WHERE id = ?
                        """,
                        distributed.id()
                )
        );

        assertEquals(
                1,
                jdbc.update(
                        """
                        UPDATE job_executions

                        SET attempt_count = 1

                        WHERE id = ?
                        """,
                        unresolved.id()
                )
        );

        var candidates = ownershipDiscovery
                .discover(100, null)
                .candidates()
                .stream()
                .map(candidate -> candidate.executionId())
                .toList();

        assertTrue(
                candidates.contains(
                        unassigned.executionId()
                )
        );

        assertTrue(
                candidates.contains(
                        distributed.executionId()
                )
        );

        assertFalse(
                candidates.contains(
                        local.executionId()
                )
        );

        assertFalse(
                candidates.contains(
                        unresolved.executionId()
                )
        );
    }

    @Test
    void shouldRejectDispatchForLocalOwnedExecution() {

        var worker = createWorker();

        var execution = createExecution();

        assertEquals(
                1,
                jdbc.update(
                        """
                        UPDATE job_executions

                        SET execution_engine = 'LOCAL',
                            attempt_count = 1

                        WHERE id = ?
                        """,
                        execution.id()
                )
        );

        assertTrue(
                dispatcher.dispatch(
                        ownershipDispatchRequest(
                                worker,
                                execution
                        )
                ).isEmpty()
        );

        assertEquals(
                "LOCAL",
                executionEngine(execution)
        );

        assertEquals(
                0,
                activeJobs(worker)
        );

        assertEquals(
                0L,
                jdbc.queryForObject(
                        """
                        SELECT COUNT(*)

                        FROM execution_assignment_intents

                        WHERE execution_row_id = ?
                        """,
                        Long.class,
                        execution.id()
                )
        );
    }

    @Test
    void shouldRejectLocalClaimWhileDistributedIntentIsOpen() {

        var worker = createWorker();

        var execution = createExecution();

        var request = createAssignment(
                worker,
                execution
        );

        assertNull(
                executionEngine(execution)
        );

        assertTrue(
                localLifecycle.claim(
                        jobId,
                        execution.id(),
                        java.time.Instant.now()
                ).isEmpty()
        );

        assertTrue(
                claims.claim(request)
                        .isPresent()
        );

        assertEquals(
                "DISTRIBUTED",
                executionEngine(execution)
        );

        assertOwner(
                worker,
                execution,
                request
        );

        assertEquals(
                1,
                activeJobs(worker)
        );
    }

    @Test
    void shouldIsolateConcurrentLocalClaimAndDistributedDispatch()
            throws Exception {

        var worker = createWorker();

        var execution = createExecution();

        var request = ownershipDispatchRequest(
                worker,
                execution
        );

        var ready =
                new java.util.concurrent.CountDownLatch(2);

        var start =
                new java.util.concurrent.CountDownLatch(1);

        var pool = java.util.concurrent.Executors
                .newFixedThreadPool(2);

        try {

            var local = pool.submit(() -> {

                ready.countDown();

                assertTrue(
                        start.await(
                                10,
                                java.util.concurrent.TimeUnit.SECONDS
                        )
                );

                return localLifecycle.claim(
                        jobId,
                        execution.id(),
                        java.time.Instant.now()
                ).isPresent();
            });

            var distributed = pool.submit(() -> {

                ready.countDown();

                assertTrue(
                        start.await(
                                10,
                                java.util.concurrent.TimeUnit.SECONDS
                        )
                );

                return dispatcher.dispatch(
                        request
                ).isPresent();
            });

            assertTrue(
                    ready.await(
                            10,
                            java.util.concurrent.TimeUnit.SECONDS
                    )
            );

            start.countDown();

            boolean localAccepted = local.get(
                    30,
                    java.util.concurrent.TimeUnit.SECONDS
            );

            boolean dispatchAccepted = distributed.get(
                    30,
                    java.util.concurrent.TimeUnit.SECONDS
            );

            // Exactly one operation may succeed.
            assertNotEquals(
                    localAccepted,
                    dispatchAccepted
            );

            Long openIntents = jdbc.queryForObject(
                    """
                    SELECT COUNT(*)

                    FROM execution_assignment_intents

                    WHERE execution_row_id = ?

                      AND status = 'OPEN'
                    """,
                    Long.class,
                    execution.id()
            );

            if (localAccepted) {

                assertEquals(
                        "LOCAL",
                        executionEngine(execution)
                );

                assertEquals(
                        0L,
                        openIntents
                );

            } else {

                // Dispatch does not itself establish
                // execution ownership.
                assertNull(
                        executionEngine(execution)
                );

                assertEquals(
                        1L,
                        openIntents
                );

                assertTrue(
                        localLifecycle.claim(
                                jobId,
                                execution.id(),
                                java.time.Instant.now()
                        ).isEmpty()
                );
            }

            // Dispatch alone must not reserve capacity.
            assertEquals(
                    0,
                    activeJobs(worker)
            );

        } finally {

            start.countDown();

            pool.shutdownNow();

            assertTrue(
                    pool.awaitTermination(
                            30,
                            java.util.concurrent.TimeUnit.SECONDS
                    )
            );
        }
    }


    @Test
    void shouldBoundSixConcurrentDispatchesToTwoSlots()
            throws Exception {

        WorkerFixture worker =
                createTwoSlotCapacityWorker();

        List<ExecutionFixture> contenders =
                new ArrayList<>();

        for (int index = 0; index < 6; index++) {

            contenders.add(createExecution());
        }

        var pool = Executors.newFixedThreadPool(6);

        var ready = new CountDownLatch(6);

        var start = new CountDownLatch(1);

        try {

            List<java.util.concurrent.Future<Boolean>>
                    results = new ArrayList<>();

            for (ExecutionFixture execution
                    : contenders) {

                var request = dispatchRequestFor(
                        worker,
                        execution
                );

                results.add(
                        pool.submit(() -> {

                            ready.countDown();

                            assertTrue(
                                    start.await(
                                            10,
                                            TimeUnit.SECONDS
                                    )
                            );

                            return transactions.execute(
                                    status -> {

                                        configureTimeouts();

                                        return dispatcher
                                                .dispatch(request)
                                                .isPresent();
                                    }
                            );
                        })
                );
            }

            assertTrue(
                    ready.await(
                            10,
                            TimeUnit.SECONDS
                    )
            );

            start.countDown();

            int accepted = 0;

            for (int index = 0;
                    index < results.size();
                    index++) {

                boolean dispatched =
                        results.get(index).get(
                                25,
                                TimeUnit.SECONDS
                        );

                ExecutionFixture execution =
                        contenders.get(index);

                if (dispatched) {

                    accepted++;

                    assertDispatchPair(
                            worker,
                            execution
                    );

                } else {

                    assertNoDispatch(execution);
                }

                assertEquals(
                        0L,
                        countAttempts(execution)
                );

                assertEquals(
                        0L,
                        countLeases(execution)
                );
            }

            assertEquals(2, accepted);

            assertEquals(
                    2L,
                    openDispatchCount(worker)
            );

            assertEquals(
                    0,
                    activeJobs(worker)
            );

            assertEquals(
                    0L,
                    workerVersion(worker)
            );

        } finally {

            start.countDown();

            pool.shutdownNow();

            assertTrue(
                    pool.awaitTermination(
                            30,
                            TimeUnit.SECONDS
                    )
            );
        }
    }


    @Test
    void shouldPreventDispatchAfterCompetingClaimConsumesCapacity()
            throws Exception {

        WorkerFixture worker = createWorker();

        ExecutionFixture assigned =
                createExecution();

        ClaimRequest claim = createAssignment(
                worker,
                assigned
        );

        ExecutionFixture queued =
                createExecution();

        var dispatch = dispatchRequestFor(
                worker,
                queued
        );

        assertEquals(
                1L,
                openDispatchCount(worker)
        );

        var result = raceOperations(

                () -> claims.claim(claim)
                        .isPresent(),

                () -> dispatcher.dispatch(dispatch)
                        .isPresent(),

                false
        );

        assertTrue(result.firstAccepted());

        assertFalse(result.secondAccepted());

        assertOwner(
                worker,
                assigned,
                claim
        );

        assertNoDispatch(queued);

        assertEquals(
                1,
                activeJobs(worker)
        );

        assertEquals(
                0L,
                openDispatchCount(worker)
        );

        assertEquals(
                0L,
                countAttempts(queued)
        );

        assertEquals(
                0L,
                countLeases(queued)
        );
    }


    @Test
    void shouldPreserveCapacityWhenDispatchCommitsBeforeClaim()
            throws Exception {

        WorkerFixture worker =
                createTwoSlotCapacityWorker();

        ExecutionFixture assigned =
                createExecution();

        ClaimRequest claim = createAssignment(
                worker,
                assigned
        );

        ExecutionFixture queued =
                createExecution();

        var dispatch = dispatchRequestFor(
                worker,
                queued
        );

        assertEquals(
                1L,
                openDispatchCount(worker)
        );

        var result = raceOperations(

                () -> dispatcher.dispatch(dispatch)
                        .isPresent(),

                () -> claims.claim(claim)
                        .isPresent(),

                false
        );

        assertTrue(result.firstAccepted());

        assertTrue(result.secondAccepted());

        assertOwner(
                worker,
                assigned,
                claim
        );

        assertDispatchPair(
                worker,
                queued
        );

        assertEquals(
                1,
                activeJobs(worker)
        );

        assertEquals(
                1L,
                openDispatchCount(worker)
        );

        assertEquals(
                2L,

                activeJobs(worker)
                        + openDispatchCount(worker)
        );

        // One running execution and one outstanding
        // assignment occupy the complete worker budget.

        ExecutionFixture excess =
                createExecution();

        assertTrue(
                dispatcher.dispatch(
                        dispatchRequestFor(
                                worker,
                                excess
                        )
                ).isEmpty()
        );

        assertNoDispatch(excess);

        assertEquals(
                0L,
                countAttempts(excess)
        );

        assertEquals(
                0L,
                countLeases(excess)
        );

        assertEquals(
                2L,

                activeJobs(worker)
                        + openDispatchCount(worker)
        );
    }


    private WorkerFixture createTwoSlotCapacityWorker() {

        WorkerFixture worker = createWorker();

        assertEquals(

                1,

                jdbc.update(
                        """
                        UPDATE workers

                        SET max_concurrent_jobs = 2

                        WHERE id = ?
                          AND active_jobs = 0
                        """,

                        worker.id()
                )
        );

        var snapshot =
                new WorkerPresenceSnapshot(
                        worker.workerId(),
                        worker.instanceId(),
                        2L,
                        2,
                        0,
                        4,
                        0,
                        true
                );

        assertEquals(
                WorkerPresenceRedisRepository
                        .UpdateResult.ACCEPTED,

                presence.update(snapshot, 60)
        );

        return worker;
    }

}
