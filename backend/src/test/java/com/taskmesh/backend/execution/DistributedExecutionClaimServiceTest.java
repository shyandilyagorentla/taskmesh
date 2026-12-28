package com.taskmesh.backend.execution;

import tools.jackson.databind.json.JsonMapper;

import jakarta.persistence.EntityManager;

import com.taskmesh.common.execution.WorkerCancellationPoll;
import com.taskmesh.backend.security.JwtService;

import org.springframework.jdbc.core.ConnectionCallback;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.springframework.web.context.WebApplicationContext;

import java.sql.SQLException;

import static org.springframework.security.test.web.servlet.setup.SecurityMockMvcConfigurers.springSecurity;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;


import com.taskmesh.common.execution.JobHandlerResult;

import com.taskmesh.common.execution.HandlerExecutionOutcome;

import com.taskmesh.common.execution.WorkerExecutionResult;

import com.taskmesh.backend.worker.WorkerRegistrationRequest;

import com.taskmesh.backend.worker.WorkerLifecycleService;
import com.taskmesh.backend.worker.WorkerDrainService;

import org.springframework.security.core.authority.SimpleGrantedAuthority;
import org.springframework.security.core.context.SecurityContextHolder;
import org.springframework.security.oauth2.jwt.Jwt;
import org.springframework.security.oauth2.server.resource.authentication.JwtAuthenticationToken;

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

import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.jdbc.core.JdbcTemplate;

import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

import org.springframework.transaction.annotation.Transactional;

import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

@SpringBootTest
@ActiveProfiles("test")
@Transactional
class DistributedExecutionClaimServiceTest {

    private static final String CANCELLATION_API_WORKER =
            "phase14-owned-cancellation-worker";

    private static final String CANCELLATION_API_SECRET =
            "c".repeat(64);


    private static final String NAMESPACE =
            "test-claim-" + UUID.randomUUID()
                    .toString().substring(0, 8);

    @DynamicPropertySource
    static void configure(DynamicPropertyRegistry registry) {

        registry.add(
                "taskmesh.worker.registration.credentials",
                () -> CANCELLATION_API_WORKER
                        + ":"
                        + CANCELLATION_API_SECRET
        );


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
    private WorkerCancellationService cancellationDelivery;

    @Autowired
    private WebApplicationContext cancellationApiContext;

    @Autowired
    private JwtService cancellationJwtService;


    @Autowired
    private DistributedExecutionGrantService grants;

    @Autowired
    private WorkerDrainService administrativeDrain;

    @Autowired
    private jakarta.persistence.EntityManager entityManager;

    @Autowired
    private DistributedExecutionDiscoveryService discovery;

    @Autowired
    private DistributedAssignmentPlanningService planner;

    @Autowired
    private DistributedAssignmentDispatchService dispatcher;

    @Autowired
    private DistributedAssignmentIntentExpirationService expiration;

    @Autowired
    private DistributedAssignmentIntentObsolescenceService obsolescence;

    @Autowired
    private DistributedAssignmentOutboxRecoveryService outboxRecovery;

    @Autowired
    private DistributedExecutionLeaseRecoveryDiscoveryService leaseRecoveryDiscovery;

    @Autowired
    private DistributedExecutionLeaseRecoveryService leaseRecovery;

    @Autowired
    private DistributedWorkerResultDiscoveryService resultDiscovery;

    @Autowired
    private DistributedWorkerResultAuthorizationService resultAuthorization;

    @Autowired
    private DistributedWorkerResultApplicationService resultApplication;

    @Autowired
    private DistributedExecutionRetryService retryService;

    @Autowired
    private DistributedWorkerResultReconciliationService resultReconciliation;

    @Autowired
    private com.taskmesh.backend.event.OutboxClaimService outboxClaims;

    @Autowired
    private DistributedDispatchEligibilityService dispatchEligibility;

    @Autowired
    private DistributedAssignmentEventFactory assignmentEvents;

    @Autowired
    private com.taskmesh.backend.assignment.AssignmentReceiptService
            assignmentReceipts;

    @Autowired
    private WorkerResultReceiptService resultReceipts;

    @Autowired
    private ExecutionResultValidator resultValidator;

    @Autowired
    private tools.jackson.databind.json.JsonMapper resultJsonMapper;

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

    private final List<Fixture> fixtures =
            new ArrayList<>();

    private record Fixture(
            long jobId,
            long workerRegistryId,
            long executionRowId,
            UUID executionId,
            ClaimRequest request
    ) {}

    @BeforeEach
    void verifyEnvironment() {

        assertEquals(
                "taskmesh_test",
                jdbc.queryForObject(
                        "SELECT current_database()",
                        String.class
                )
        );

        assertEquals(NAMESPACE, policy.namespace());
    }

    @AfterEach
    void removePresenceFixtures() {

        for (Fixture fixture : fixtures) {

            var keys = policy.keysFor(
                    fixture.request().workerId(),
                    fixture.request().workerInstanceId()
            );

            redis.delete(
                    List.of(
                            keys.presenceKey(),
                            keys.watermarkKey()
                    )
            );
        }
    }

    @Test
    void shouldEstablishCompleteDistributedOwnership() {

        Fixture fixture = createFixture();

        publish(fixture, true);

        var claim = claims.claim(
                fixture.request()
        ).orElseThrow();

        assertEquals(1L, claim.executionVersion());

        assertEquals(
                1,
                claim.attempt().attemptNumber()
        );

        assertEquals(
                1L,
                claim.attempt().fencingToken()
        );

        assertEquals(
                claim.attempt().attemptRowId(),
                claim.lease().attemptRowId()
        );

        assertEquals(
                claim.attempt().startedAt(),
                claim.lease().acquiredAt()
        );

        assertEquals(
                claim.attempt().startedAt().plusSeconds(330),
                claim.lease().expiresAt()
        );

        assertClaimed(fixture);

        var execution = jdbc.queryForMap(
                """
                SELECT status, version, attempt_count
                FROM job_executions
                WHERE id = ?
                """,
                fixture.executionRowId()
        );

        assertEquals("RUNNING", execution.get("status"));

        assertEquals(
                1L,
                ((Number) execution.get("version")).longValue()
        );

        assertEquals(
                1,
                ((Number) execution.get("attempt_count")).intValue()
        );

        OffsetDateTime started = jdbc.queryForObject(
                """
                SELECT started_at
                FROM job_executions
                WHERE id = ?
                """,
                OffsetDateTime.class,
                fixture.executionRowId()
        );

        assertNotNull(started);

        assertEquals(
                claim.attempt().startedAt(),
                started.toInstant()
        );

        assertEquals(
                fixture.request().assignmentEventId(),
                jdbc.queryForObject(
                        """
                        SELECT assignment_event_id
                        FROM execution_attempts
                        WHERE id = ?
                        """,
                        UUID.class,
                        claim.attempt().attemptRowId()
                )
        );

        assertEquals(
                "PENDING",
                jdbc.queryForObject(
                        """
                        SELECT status
                        FROM worker_assignment_inbox
                        WHERE event_id = ?
                        """,
                        String.class,
                        fixture.request().assignmentEventId()
                )
        );
    }

    @Test
    void shouldRejectDuplicateClaimWithoutAdditionalOwnership() {

        Fixture fixture = createFixture();

        publish(fixture, true);

        assertTrue(
                claims.claim(fixture.request()).isPresent()
        );

        assertTrue(
                claims.claim(fixture.request()).isEmpty()
        );

        assertClaimed(fixture);
    }

    @Test
    void shouldRejectSecondAssignmentForClaimedExecution() {

        Fixture fixture = createFixture();

        publish(fixture, true);

        UUID competingEvent = UUID.randomUUID();

        insertAssignment(fixture, competingEvent, 1L);

        assertTrue(
                claims.claim(fixture.request()).isPresent()
        );

        var competing = new ClaimRequest(
                competingEvent,
                fixture.request().workerId(),
                fixture.request().workerInstanceId()
        );

        assertTrue(claims.claim(competing).isEmpty());

        assertClaimed(fixture);

        assertEquals(
                fixture.request().assignmentEventId(),
                jdbc.queryForObject(
                        """
                        SELECT assignment_event_id
                        FROM execution_attempts
                        WHERE execution_id = ?
                        """,
                        UUID.class,
                        fixture.executionRowId()
                )
        );
    }

    @Test
    void shouldRejectClaimWithoutLivePresence() {

        Fixture fixture = createFixture();

        assertTrue(
                claims.claim(fixture.request()).isEmpty()
        );

        assertUnclaimed(fixture, 0, 0L);
    }

    @Test
    void shouldRejectClosedWorkerAdmission() {

        Fixture fixture = createFixture();

        publish(fixture, false);

        assertTrue(
                claims.claim(fixture.request()).isEmpty()
        );

        assertUnclaimed(fixture, 0, 0L);
    }

    @Test
    void shouldRejectStaleExecutionVersion() {

        Fixture fixture = createFixture();

        publish(fixture, true);

        jdbc.update(
                """
                UPDATE job_executions
                SET version = version + 1
                WHERE id = ?
                """,
                fixture.executionRowId()
        );

        assertTrue(
                claims.claim(fixture.request()).isEmpty()
        );

        assertUnclaimed(fixture, 0, 1L);
    }

    @Test
    void shouldRejectObsoleteAssignment() {

        Fixture fixture = createFixture();

        publish(fixture, true);

        jdbc.update(
                """
                UPDATE worker_assignment_inbox
                SET status = 'OBSOLETE',
                    obsolete_reason =
                        'EXECUTION_VERSION_ADVANCED'
                WHERE event_id = ?
                """,
                fixture.request().assignmentEventId()
        );

        assertTrue(
                claims.claim(fixture.request()).isEmpty()
        );

        assertUnclaimed(fixture, 0, 0L);
    }

    @Test
    void shouldRejectWorkerWithExhaustedCapacity() {

        Fixture fixture = createFixture();

        publish(fixture, true);

        jdbc.update(
                """
                UPDATE workers
                SET active_jobs = max_concurrent_jobs
                WHERE id = ?
                """,
                fixture.workerRegistryId()
        );

        assertTrue(
                claims.claim(fixture.request()).isEmpty()
        );

        assertUnclaimed(fixture, 2, 0L);
    }



    private WorkerDrainService.WorkerState drainOwnedWorker(
            Fixture fixture
    ) {

        AppUser administrator = new AppUser();

        administrator.setEmail(
                UUID.randomUUID() + "@taskmesh.test"
        );

        administrator.setFullName(
                "Drain Test User"
        );

        administrator.setPasswordHash(
                "test-only-password-hash"
        );

        administrator.setRole(UserRole.ADMIN);

        administrator.setEnabled(true);

        administrator = users.saveAndFlush(
                administrator
        );

        var previous =
                SecurityContextHolder.getContext();

        Jwt jwt = Jwt.withTokenValue(
                        "worker-drain-ownership-test"
                )
                .header("alg", "none")
                .subject(
                        administrator.getId().toString()
                )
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

            long previousVersion =
                    workerVersion(fixture);

            int previousActiveJobs =
                    activeJobs(fixture);

            var state = administrativeDrain.drain(

                    fixture.request().workerId(),

                    new WorkerDrainService.DrainRequest(

                            fixture.request()
                                    .workerInstanceId(),

                            previousVersion
                    )
            );

            entityManager.flush();

            assertEquals(
                    WorkerStatus.DRAINING,
                    state.status()
            );

            assertEquals(
                    previousVersion + 1,
                    state.version()
            );

            assertEquals(
                    previousActiveJobs,
                    state.activeJobs()
            );

            assertEquals(
                    fixture.request()
                            .workerInstanceId(),

                    state.instanceId()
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
                            """,

                            Long.class,

                            Long.toString(
                                    fixture.workerRegistryId()
                            ),

                            administrator.getId()
                    )
            );

            return state;

        } finally {

            SecurityContextHolder.setContext(previous);
        }
    }

    private String persistedDrainStatus(
            Fixture fixture
    ) {

        return jdbc.queryForObject(
                """
                SELECT status

                FROM workers

                WHERE id = ?
                """,

                String.class,

                fixture.workerRegistryId()
        );
    }

    @Test
    void shouldPreserveExistingGrantAfterAdministrativeDrain() {

        Fixture fixture = createClaimedFixture();

        /*
         * Synchronize fixture persistence before
         * capturing the ownership baseline.
         *
         * Detach previously managed entities so
         * later audit persistence cannot trigger
         * unrelated fixture dirty checking.
         */

        entityManager.flush();
        entityManager.clear();

        var original = grants.findGrant(
                fixture.request()
        ).orElseThrow();

        var beforeDrain =
                cancellationSnapshot(fixture);

        var drained = drainOwnedWorker(fixture);

        var afterDrain =
                cancellationSnapshot(fixture);

        /*
         * Only the worker registry record may
         * change during administrative drain.
         */

        assertEquals(
                beforeDrain.size(),
                afterDrain.size()
        );

        for (int i = 0; i < beforeDrain.size(); i++) {

            if (i == 3) {
                continue;
            }

            assertEquals(
                    beforeDrain.get(i),

                    afterDrain.get(i),

                    "Unexpected ownership mutation at " + i
            );
        }

        var reconstructed = grants.findGrant(
                fixture.request()
        ).orElseThrow();

        assertEquals(
                original,
                reconstructed
        );

        assertEquals(
                original,

                grants.findGrant(
                        fixture.request()
                ).orElseThrow()
        );

        assertEquals(
                afterDrain,
                cancellationSnapshot(fixture)
        );

        assertEquals(
                drained.version(),
                workerVersion(fixture)
        );

        assertEquals(1, activeJobs(fixture));
        assertEquals(1L, countAttempts(fixture));
        assertEquals(1L, countLeases(fixture));

        assertEquals(
                "RUNNING",
                executionStatus(fixture)
        );

        assertEquals(
                "DRAINING",
                persistedDrainStatus(fixture)
        );
    }

    @Test
    void shouldRejectNewClaimWhilePreservingDrainingWorkerOwnership() {

        Fixture running = createClaimedFixture();

        Fixture waiting =
                createAdditionalWorkerExecution(
                        running,
                        1L
                );

        var originalGrant = grants.findGrant(
                running.request()
        ).orElseThrow();

        /*
         * This worker has capacity for two jobs
         * but currently owns only one execution.
         *
         * Drain status, rather than exhausted
         * capacity, must prevent the new claim.
         */

        assertEquals(1, activeJobs(running));

        var state = drainOwnedWorker(running);

        assertEquals(2, state.maxConcurrentJobs());

        var runningBefore =
                cancellationSnapshot(running);

        var waitingBefore =
                cancellationSnapshot(waiting);

        assertTrue(
                claims.claim(
                        waiting.request()
                ).isEmpty()
        );

        assertTrue(
                grants.findGrant(
                        waiting.request()
                ).isEmpty()
        );

        assertEquals(
                originalGrant,

                grants.findGrant(
                        running.request()
                ).orElseThrow()
        );

        assertEquals(
                runningBefore,

                cancellationSnapshot(running)
        );

        assertEquals(
                waitingBefore,

                cancellationSnapshot(waiting)
        );

        assertEquals(
                "QUEUED",
                executionStatus(waiting)
        );

        assertEquals(
                0L,
                countAttempts(waiting)
        );

        assertEquals(
                0L,
                countLeases(waiting)
        );

        assertEquals(
                "OPEN",

                AssignmentIntentTestFixtures.status(
                        jdbc,

                        waiting.request()
                                .assignmentEventId()
                )
        );

        assertEquals(
                1,
                activeJobs(running)
        );
    }

    @Test
    void shouldFinalizeOwnedResultWhileWorkerIsDraining() {

        Fixture fixture = createClaimedFixture();

        var drained = drainOwnedWorker(fixture);

        assertEquals(
                1,
                drained.activeJobs()
        );

        var report =
                receiveSuccessfulWorkerResult(
                        fixture
                );

        var candidate =
                findResultCandidate(
                        report.reportId()
                );

        /*
         * Receipt alone must not release capacity.
         */

        assertEquals(
                1,
                activeJobs(fixture)
        );

        assertEquals(
                "RUNNING",
                executionStatus(fixture)
        );

        assertTrue(
                resultApplication.apply(candidate)
        );

        assertSuccessfullyApplied(
                fixture,
                candidate
        );

        assertEquals(
                "DRAINING",
                persistedDrainStatus(fixture)
        );

        assertEquals(
                0,
                activeJobs(fixture)
        );

        assertEquals(
                drained.version() + 1,

                workerVersion(fixture)
        );

        assertTrue(
                grants.findGrant(
                        fixture.request()
                ).isEmpty()
        );

        var finalized =
                cancellationSnapshot(fixture);

        assertFalse(
                resultApplication.apply(candidate)
        );

        assertEquals(
                finalized,

                cancellationSnapshot(fixture)
        );
    }

    @Test
    void shouldPreserveGrantFencingAndDeadlineWhileDraining() {

        Fixture fixture = createClaimedFixture();

        drainOwnedWorker(fixture);

        var before =
                cancellationSnapshot(fixture);

        ClaimRequest staleInstance =
                new ClaimRequest(

                        fixture.request()
                                .assignmentEventId(),

                        fixture.request()
                                .workerId(),

                        UUID.randomUUID()
                );

        assertTrue(
                grants.findGrant(
                        staleInstance
                ).isEmpty()
        );

        assertEquals(
                before,

                cancellationSnapshot(fixture)
        );

        assertTrue(
                grants.findGrant(
                        fixture.request()
                ).isPresent()
        );

        /*
         * Expire the execution deadline but retain
         * a valid lease using the existing fixture.
         */

        shiftOwnershipTime(
                fixture,
                310,
                600
        );

        assertTrue(
                Boolean.TRUE.equals(

                        jdbc.queryForObject(
                                """
                                SELECT expires_at >
                                    clock_timestamp()

                                FROM execution_leases

                                WHERE execution_id = ?
                                """,

                                Boolean.class,

                                fixture.executionRowId()
                        )
                )
        );

        var expired =
                cancellationSnapshot(fixture);

        assertTrue(
                grants.findGrant(
                        fixture.request()
                ).isEmpty()
        );

        assertEquals(
                expired,

                cancellationSnapshot(fixture)
        );

        assertEquals(
                "DRAINING",
                persistedDrainStatus(fixture)
        );

        assertEquals(
                1,
                activeJobs(fixture)
        );

        assertEquals(
                1L,
                countAttempts(fixture)
        );

        assertEquals(
                1L,
                countLeases(fixture)
        );
    }


    @Test
    void shouldConstructGrantFromDurableOwnership() {

        Fixture fixture = createClaimedFixture();

        var grant = grants.findGrant(
                fixture.request()
        ).orElseThrow();

        assertEquals(
                fixture.request().assignmentEventId(),
                grant.assignmentEventId()
        );

        assertEquals(
                fixture.executionId(),
                grant.executionId()
        );

        assertEquals(
                fixture.jobId(),
                grant.jobId()
        );

        assertEquals(
                fixture.request().workerId(),
                grant.workerId()
        );

        assertEquals(
                fixture.request().workerInstanceId(),
                grant.workerInstanceId()
        );

        assertEquals(1, grant.attemptNumber());

        assertEquals(1L, grant.fencingToken());

        assertEquals(1L, grant.executionVersion());

        assertEquals(
                JobType.SIMULATION,
                grant.jobType()
        );

        assertEquals(
                JobPriority.NORMAL,
                grant.priority()
        );

        assertEquals(
                Map.of("durationMs", 500),
                grant.payload()
        );

        assertEquals(
                300,
                grant.timeoutSeconds()
        );

        assertEquals(
                grant.startedAt().plusSeconds(300),
                grant.effectiveDeadline()
        );

        assertEquals(
                grant.startedAt().plusSeconds(330),
                grant.leaseExpiresAt()
        );

        assertEquals(
                grant.attemptId(),

                jdbc.queryForObject(
                        """
                        SELECT id
                        FROM execution_attempts
                        WHERE execution_id = ?
                        """,

                        Long.class,
                        fixture.executionRowId()
                )
        );

        // Reconstructing ownership is read-only.
        var repeated = grants.findGrant(
                fixture.request()
        ).orElseThrow();

        assertEquals(grant, repeated);

        assertClaimed(fixture);
    }

    @Test
    void shouldRejectGrantForUnclaimedAssignment() {

        Fixture fixture = createFixture();

        publish(fixture, true);

        assertTrue(
                grants.findGrant(
                        fixture.request()
                ).isEmpty()
        );

        assertUnclaimed(fixture, 0, 0L);
    }

    @Test
    void shouldRejectGrantForCompetingAssignment() {

        Fixture fixture = createClaimedFixture();

        UUID competingEvent = UUID.randomUUID();

        insertAssignment(
                fixture,
                competingEvent,
                1L
        );

        var competingRequest = new ClaimRequest(
                competingEvent,
                fixture.request().workerId(),
                fixture.request().workerInstanceId()
        );

        assertTrue(
                grants.findGrant(
                        competingRequest
                ).isEmpty()
        );

        assertTrue(
                grants.findGrant(
                        fixture.request()
                ).isPresent()
        );

        assertClaimed(fixture);
    }

    @Test
    void shouldRejectGrantForIncorrectWorker() {

        Fixture fixture = createClaimedFixture();

        var wrongWorker = new ClaimRequest(
                fixture.request().assignmentEventId(),
                "wrong-worker-" + UUID.randomUUID(),
                fixture.request().workerInstanceId()
        );

        assertTrue(
                grants.findGrant(
                        wrongWorker
                ).isEmpty()
        );

        assertClaimed(fixture);
    }

    @Test
    void shouldRejectGrantForStaleWorkerInstance() {

        Fixture fixture = createClaimedFixture();

        var stale = new ClaimRequest(
                fixture.request().assignmentEventId(),
                fixture.request().workerId(),
                UUID.randomUUID()
        );

        assertTrue(
                grants.findGrant(stale).isEmpty()
        );

        assertClaimed(fixture);
    }

    @Test
    void shouldRejectGrantAfterExecutionVersionAdvances() {

        Fixture fixture = createClaimedFixture();

        jdbc.update(
                """
                UPDATE job_executions
                SET version = version + 1
                WHERE id = ?
                """,

                fixture.executionRowId()
        );

        assertGrantRejected(fixture);
    }

    @Test
    void shouldRejectGrantForTerminalAttempt() {

        Fixture fixture = createClaimedFixture();

        jdbc.update(
                """
                UPDATE execution_attempts
                SET status = 'FAILED',
                    completed_at = GREATEST(
                        started_at,
                        clock_timestamp()
                    )
                WHERE execution_id = ?
                """,

                fixture.executionRowId()
        );

        assertGrantRejected(fixture);
    }

    @Test
    void shouldRejectGrantForInactiveLease() {

        Fixture fixture = createClaimedFixture();

        jdbc.update(
                """
                UPDATE execution_leases
                SET status = 'RELEASED',
                    released_at = GREATEST(
                        renewed_at,
                        clock_timestamp()
                    ),
                    release_reason = 'TEST_RELEASE'
                WHERE execution_id = ?
                """,

                fixture.executionRowId()
        );

        assertGrantRejected(fixture);
    }

    @Test
    void shouldRejectGrantAfterLeaseExpiry() {

        Fixture fixture = createClaimedFixture();

        shiftOwnershipTime(
                fixture,
                60,
                30
        );

        assertTrue(
                Boolean.TRUE.equals(
                        jdbc.queryForObject(
                                """
                                SELECT expires_at
                                    <= clock_timestamp()
                                FROM execution_leases
                                WHERE execution_id = ?
                                """,

                                Boolean.class,

                                fixture.executionRowId()
                        )
                )
        );

        assertGrantRejected(fixture);
    }

    @Test
    void shouldRejectGrantAfterExecutionDeadline() {

        Fixture fixture = createClaimedFixture();

        // Execution timeout is 300 seconds.
        // Keep the lease valid to verify that the
        // execution deadline is independently enforced.
        shiftOwnershipTime(
                fixture,
                310,
                600
        );

        assertTrue(
                Boolean.TRUE.equals(
                        jdbc.queryForObject(
                                """
                                SELECT expires_at
                                    > clock_timestamp()
                                FROM execution_leases
                                WHERE execution_id = ?
                                """,

                                Boolean.class,

                                fixture.executionRowId()
                        )
                )
        );

        assertGrantRejected(fixture);
    }

    @Test
    void shouldRejectGrantForOfflineWorker() {

        Fixture fixture = createClaimedFixture();

        jdbc.update(
                """
                UPDATE workers
                SET status = 'OFFLINE'
                WHERE id = ?
                """,

                fixture.workerRegistryId()
        );

        assertGrantRejected(fixture);
    }

    @Test
    void shouldRejectGrantWhenResultAlreadyReceived() {

        Fixture fixture = createClaimedFixture();

        // Insert a durable receipt directly to isolate
        // the grant service's result-inbox guard.
        int inserted = jdbc.update(
                """
                INSERT INTO worker_result_inbox (
                    report_id,
                    assignment_event_id,
                    attempt_id,
                    execution_row_id,
                    worker_registry_id,
                    worker_instance_id,
                    fencing_token,
                    execution_version,
                    started_at,
                    finished_at,
                    reported_status,
                    result_payload
                )
                SELECT
                    ?,
                    a.assignment_event_id,
                    a.id,
                    a.execution_id,
                    a.worker_id,
                    a.worker_instance_id,
                    a.fencing_token,
                    e.version,
                    a.started_at,
                    a.started_at,
                    'SUCCEEDED',
                    '{}'::jsonb
                FROM execution_attempts a
                JOIN job_executions e
                    ON e.id = a.execution_id
                WHERE a.execution_id = ?
                """,

                UUID.randomUUID(),

                fixture.executionRowId()
        );

        assertEquals(1, inserted);

        assertGrantRejected(fixture);

        assertEquals(
                1L,

                jdbc.queryForObject(
                        """
                        SELECT count(*)
                        FROM worker_result_inbox
                        WHERE execution_row_id = ?
                        """,

                        Long.class,

                        fixture.executionRowId()
                )
        );
    }


    @Test
    void shouldRejectClaimWithoutAssignmentIntent() {

        Fixture fixture = createFixture();

        publish(fixture, true);

        UUID event = fixture.request().assignmentEventId();

        assertEquals(
                1,

                jdbc.update(
                        """
                        DELETE FROM execution_assignment_intents
                        WHERE event_id = ?
                        """,

                        event
                )
        );

        assertTrue(
                claims.claim(
                        fixture.request()
                ).isEmpty()
        );

        assertUnclaimed(fixture, 0, 0L);

        assertTrue(
                grants.findGrant(
                        fixture.request()
                ).isEmpty()
        );
    }

    @Test
    void shouldRejectClaimForExpiredOpenIntent() {

        Fixture fixture = createFixture();

        publish(fixture, true);

        UUID event = fixture.request().assignmentEventId();

        AssignmentIntentTestFixtures.expire(
                jdbc,
                event
        );

        assertTrue(
                claims.claim(
                        fixture.request()
                ).isEmpty()
        );

        assertUnclaimed(fixture, 0, 0L);

        assertEquals(
                "OPEN",

                AssignmentIntentTestFixtures.status(
                        jdbc,
                        event
                )
        );
    }

    @Test
    void shouldRejectClaimForObsoleteAssignmentIntent() {

        Fixture fixture = createFixture();

        publish(fixture, true);

        UUID event = fixture.request().assignmentEventId();

        AssignmentIntentTestFixtures.obsolete(
                jdbc,
                event
        );

        assertTrue(
                claims.claim(
                        fixture.request()
                ).isEmpty()
        );

        assertUnclaimed(fixture, 0, 0L);

        assertEquals(
                "OBSOLETE",

                AssignmentIntentTestFixtures.status(
                        jdbc,
                        event
                )
        );
    }

    @Test
    void shouldRejectClaimForMismatchedIntentIncarnation() {

        Fixture fixture = createFixture();

        publish(fixture, true);

        UUID event = fixture.request().assignmentEventId();

        jdbc.update(
                """
                UPDATE execution_assignment_intents
                SET worker_instance_id = ?
                WHERE event_id = ?
                """,

                UUID.randomUUID(),

                event
        );

        assertTrue(
                claims.claim(
                        fixture.request()
                ).isEmpty()
        );

        assertUnclaimed(fixture, 0, 0L);

        assertEquals(
                "OPEN",

                AssignmentIntentTestFixtures.status(
                        jdbc,
                        event
                )
        );
    }

    @Test
    void shouldRejectSupersededReceiptAndClaimAuthorizedReplacement() {

        Fixture fixture = createFixture();

        publish(fixture, true);

        UUID previous = fixture.request().assignmentEventId();

        AssignmentIntentTestFixtures.obsolete(
                jdbc,
                previous
        );

        UUID replacement = UUID.randomUUID();

        insertAssignment(
                fixture,
                replacement,
                1L
        );

        AssignmentIntentTestFixtures.authorizeReceipt(
                jdbc,
                replacement
        );

        assertTrue(
                claims.claim(
                        fixture.request()
                ).isEmpty()
        );

        assertUnclaimed(fixture, 0, 0L);

        var replacementRequest = new ClaimRequest(
                replacement,
                fixture.request().workerId(),
                fixture.request().workerInstanceId()
        );

        var claim = claims.claim(
                replacementRequest
        ).orElseThrow();

        assertEquals(
                replacement,
                claim.execution().assignmentEventId()
        );

        assertEquals(
                replacement,

                jdbc.queryForObject(
                        """
                        SELECT assignment_event_id
                        FROM execution_attempts
                        WHERE execution_id = ?
                        """,

                        UUID.class,

                        fixture.executionRowId()
                )
        );

        assertEquals(
                "OBSOLETE",

                AssignmentIntentTestFixtures.status(
                        jdbc,
                        previous
                )
        );

        assertEquals(
                "CLAIMED",

                AssignmentIntentTestFixtures.status(
                        jdbc,
                        replacement
                )
        );

        assertTrue(
                grants.findGrant(
                        fixture.request()
                ).isEmpty()
        );

        assertTrue(
                grants.findGrant(
                        replacementRequest
                ).isPresent()
        );

        assertEquals(1, activeJobs(fixture));
        assertEquals(1L, countAttempts(fixture));
        assertEquals(1L, countLeases(fixture));
        assertEquals(1L, countAudits(fixture));
        assertEquals(1L, countOutboxEvents(fixture));
    }

    @Test
    void shouldRejectGrantWithoutClaimedAssignmentIntent() {

        Fixture fixture = createClaimedFixture();

        UUID event = fixture.request().assignmentEventId();

        // Simulate inconsistent durable ownership state.
        // The grant must fail closed.

        assertEquals(
                1,

                jdbc.update(
                        """
                        UPDATE execution_assignment_intents

                        SET status = 'OPEN',
                            closed_at = NULL,
                            close_reason = NULL

                        WHERE event_id = ?
                        """,

                        event
                )
        );

        assertGrantRejected(fixture);
    }

    @Test
    void shouldRejectGrantForMismatchedClaimedIntentVersion() {

        Fixture fixture = createClaimedFixture();

        UUID event = fixture.request().assignmentEventId();

        assertEquals(
                1,

                jdbc.update(
                        """
                        UPDATE execution_assignment_intents

                        SET expected_execution_version =
                            expected_execution_version + 1

                        WHERE event_id = ?
                        """,

                        event
                )
        );

        assertGrantRejected(fixture);
    }


    @Test
    void shouldReceiveResultWithExactClaimedAssignmentBinding() {

        Fixture fixture = createClaimedFixture();

        var report = bindingTestReport(fixture);

        assertEquals(
                WorkerResultReceiptService
                        .Disposition.DURABLY_RECEIVED,

                resultReceipts.receive(
                        report.workerId(),
                        report
                )
        );

        assertEquals(
                1L,
                bindingResultCount(report.attemptId())
        );

        assertEquals(
                fixture.request().assignmentEventId(),

                jdbc.queryForObject(
                        """
                        SELECT assignment_event_id
                        FROM worker_result_inbox
                        WHERE report_id = ?
                        """,

                        UUID.class,

                        report.reportId()
                )
        );

        // Repeating exactly the same report must
        // remain idempotent.

        assertEquals(
                WorkerResultReceiptService
                        .Disposition.DURABLE_DUPLICATE,

                resultReceipts.receive(
                        report.workerId(),
                        report
                )
        );

        assertEquals(
                1L,
                bindingResultCount(report.attemptId())
        );

        // Durable receipt does not yet apply
        // the execution outcome or release capacity.

        assertEquals(
                "RUNNING",

                jdbc.queryForObject(
                        """
                        SELECT status
                        FROM job_executions
                        WHERE id = ?
                        """,

                        String.class,

                        fixture.executionRowId()
                )
        );

        assertEquals(1, activeJobs(fixture));

        assertEquals(
                "CLAIMED",

                AssignmentIntentTestFixtures.status(
                        jdbc,
                        report.assignmentEventId()
                )
        );
    }

    @Test
    void shouldRejectResultReferencingCompetingAssignmentReceipt() {

        Fixture fixture = createClaimedFixture();

        var valid = bindingTestReport(fixture);

        UUID competing = UUID.randomUUID();

        // All execution and worker metadata matches.
        // Only the assignment event identity differs.

        insertAssignment(
                fixture,
                competing,
                1L
        );

        var incorrect = withResultAssignment(
                valid,
                competing
        );

        assertResultBindingRejected(
                resultReceipts,
                incorrect
        );

        assertEquals(
                fixture.request().assignmentEventId(),

                jdbc.queryForObject(
                        """
                        SELECT assignment_event_id
                        FROM execution_attempts
                        WHERE id = ?
                        """,

                        UUID.class,

                        valid.attemptId()
                )
        );

        assertEquals(1, activeJobs(fixture));
    }

    @Test
    void shouldRejectUnboundAttemptInDistributedMode() {

        Fixture fixture = createClaimedFixture();

        var report = bindingTestReport(fixture);

        assertEquals(
                1,

                jdbc.update(
                        """
                        UPDATE execution_attempts
                        SET assignment_event_id = NULL
                        WHERE id = ?
                        """,

                        report.attemptId()
                )
        );

        assertResultBindingRejected(
                resultReceipts,
                report
        );
    }

    @Test
    void shouldRejectBoundResultWithoutDurableIntent() {

        Fixture fixture = createClaimedFixture();

        var report = bindingTestReport(fixture);

        assertEquals(
                1,

                jdbc.update(
                        """
                        DELETE FROM execution_assignment_intents
                        WHERE event_id = ?
                        """,

                        report.assignmentEventId()
                )
        );

        assertResultBindingRejected(
                resultReceipts,
                report
        );
    }

    @Test
    void shouldRejectResultForIntentThatIsNotClaimed() {

        Fixture fixture = createClaimedFixture();

        var report = bindingTestReport(fixture);

        assertEquals(
                1,

                jdbc.update(
                        """
                        UPDATE execution_assignment_intents

                        SET status = 'OPEN',
                            closed_at = NULL,
                            close_reason = NULL

                        WHERE event_id = ?
                        """,

                        report.assignmentEventId()
                )
        );

        assertResultBindingRejected(
                resultReceipts,
                report
        );
    }

    @Test
    void shouldRejectResultForMismatchedIntentVersion() {

        Fixture fixture = createClaimedFixture();

        var report = bindingTestReport(fixture);

        assertEquals(
                1,

                jdbc.update(
                        """
                        UPDATE execution_assignment_intents

                        SET expected_execution_version =
                            expected_execution_version + 1

                        WHERE event_id = ?
                        """,

                        report.assignmentEventId()
                )
        );

        assertResultBindingRejected(
                resultReceipts,
                report
        );
    }

    @Test
    void shouldAcceptClaimedResultAfterAssignmentValidityElapsed() {

        Fixture fixture = createClaimedFixture();

        var report = bindingTestReport(fixture);

        // The assignment deadline is relevant only
        // until durable ownership is established.
        //
        // Simulate a historical assignment deadline
        // without waiting for the original timeout.

        assertEquals(
                1,

                jdbc.update(
                        """
                        UPDATE execution_assignment_intents

                        SET expires_at =
                            closed_at + interval '1 microsecond'

                        WHERE event_id = ?
                          AND status = 'CLAIMED'
                        """,

                        report.assignmentEventId()
                )
        );

        assertEquals(
                Boolean.TRUE,

                jdbc.queryForObject(
                        """
                        SELECT expires_at <= clock_timestamp()

                        FROM execution_assignment_intents

                        WHERE event_id = ?
                        """,

                        Boolean.class,

                        report.assignmentEventId()
                )
        );

        assertEquals(
                WorkerResultReceiptService
                        .Disposition.DURABLY_RECEIVED,

                resultReceipts.receive(
                        report.workerId(),
                        report
                )
        );

        assertEquals(
                1L,
                bindingResultCount(report.attemptId())
        );
    }

    @Test
    void shouldPreserveLegacyCompatibilityWithoutBypassingExistingBinding() {

        Fixture fixture = createClaimedFixture();

        var valid = bindingTestReport(fixture);

        UUID competing = UUID.randomUUID();

        insertAssignment(
                fixture,
                competing,
                1L
        );

        var incorrect = withResultAssignment(
                valid,
                competing
        );

        // This test already runs within a transaction.
        // Construct the service with distributed mode
        // disabled to verify its compatibility branch
        // without changing the shared Spring context.

        var legacyService = new WorkerResultReceiptService(
                jdbc,
                resultJsonMapper,
                resultValidator,
                false
        );

        // Disabling distributed mode must not
        // bypass a binding that already exists.

        assertResultBindingRejected(
                legacyService,
                incorrect
        );

        // Simulate a historical attempt that predates
        // durable assignment intent authorization.

        assertEquals(
                1,

                jdbc.update(
                        """
                        UPDATE execution_attempts
                        SET assignment_event_id = NULL
                        WHERE id = ?
                        """,

                        valid.attemptId()
                )
        );

        assertEquals(
                1,

                jdbc.update(
                        """
                        DELETE FROM execution_assignment_intents
                        WHERE event_id = ?
                        """,

                        valid.assignmentEventId()
                )
        );

        assertEquals(
                WorkerResultReceiptService
                        .Disposition.DURABLY_RECEIVED,

                legacyService.receive(
                        valid.workerId(),
                        valid
                )
        );

        assertEquals(
                1L,
                bindingResultCount(valid.attemptId())
        );
    }

    private com.taskmesh.common.execution.WorkerExecutionResult
    bindingTestReport(Fixture fixture) {

        var grant = grants.findGrant(
                fixture.request()
        ).orElseThrow();

        var outcome =
                com.taskmesh.common.execution.HandlerExecutionOutcome
                        .failure(
                                com.taskmesh.common.execution
                                        .JobHandlerException.Code
                                        .PERMANENT_FAILURE,

                                "Controlled result binding test"
                        );

        return com.taskmesh.common.execution.WorkerExecutionResult
                .fromGrant(
                        UUID.randomUUID(),
                        grant,
                        grant.startedAt(),
                        outcome
                );
    }

    private com.taskmesh.common.execution.WorkerExecutionResult
    withResultAssignment(

            com.taskmesh.common.execution.WorkerExecutionResult
                    report,

            UUID assignmentEventId
    ) {

        return new com.taskmesh.common.execution.WorkerExecutionResult(
                UUID.randomUUID(),
                assignmentEventId,
                report.executionId(),
                report.jobId(),
                report.attemptId(),
                report.attemptNumber(),
                report.workerId(),
                report.workerInstanceId(),
                report.fencingToken(),
                report.executionVersion(),
                report.startedAt(),
                report.finishedAt(),
                report.outcome()
        );
    }

    private void assertResultBindingRejected(

            WorkerResultReceiptService service,

            com.taskmesh.common.execution.WorkerExecutionResult
                    report
    ) {

        var failure = assertThrows(
                WorkerResultReceiptService
                        .OwnershipRejectedException.class,

                () -> service.receive(
                        report.workerId(),
                        report
                )
        );

        assertEquals(
                "Execution attempt ownership does not match",
                failure.getMessage()
        );

        assertEquals(
                0L,
                bindingResultCount(report.attemptId())
        );
    }

    private long bindingResultCount(long attemptId) {

        return jdbc.queryForObject(
                """
                SELECT count(*)
                FROM worker_result_inbox
                WHERE attempt_id = ?
                """,

                Long.class,

                attemptId
        );
    }


    @Test
    void shouldDiscoverPlanDispatchReceiveClaimAndPersistResult() {

        Fixture queued = freshDispatchFixture();

        publish(queued, true);

        assertTrue(isDiscoverable(queued));

        var plan = planner.plan(
                100,
                100,
                null
        );

        var decision = plan.decisions()
                .stream()
                .filter(d ->
                        d.execution().executionRowId()
                                == queued.executionRowId()
                )
                .findFirst()
                .orElseThrow();

        assertTrue(decision.planned());

        var request =
                DistributedDispatchEligibilityService
                        .DispatchRequest.from(decision);

        assertEquals(
                queued.request().workerId(),
                request.workerId()
        );

        var dispatched = dispatcher.dispatch(
                request
        ).orElseThrow();

        var event = dispatched.event();

        Fixture assigned = withAssignment(
                queued,
                event.eventId()
        );

        assertEquals(
                "OPEN",

                AssignmentIntentTestFixtures.status(
                        jdbc,
                        event.eventId()
                )
        );

        // Outstanding intent must prevent another
        // discovery or dispatch of this execution.

        assertFalse(isDiscoverable(queued));

        assertTrue(
                dispatcher.dispatch(request).isEmpty()
        );

        // Dispatch alone cannot establish ownership.
        // A durable worker receipt is also required.

        assertTrue(
                claims.claim(
                        assigned.request()
                ).isEmpty()
        );

        assertEquals(0, activeJobs(assigned));
        assertEquals(0L, countAttempts(assigned));
        assertEquals(0L, countLeases(assigned));

        assertEquals(
                com.taskmesh.backend.assignment
                        .AssignmentReceiptService
                        .Disposition.DURABLY_QUEUED,

                deliverAssignment(
                        assigned,
                        event,
                        0L
                )
        );

        // Kafka redelivery must preserve the same
        // durable assignment receipt.

        assertEquals(
                com.taskmesh.backend.assignment
                        .AssignmentReceiptService
                        .Disposition.DURABLE_DUPLICATE,

                deliverAssignment(
                        assigned,
                        event,
                        0L
                )
        );

        var ownership = claims.claim(
                assigned.request()
        ).orElseThrow();

        assertEquals(
                event.eventId(),
                ownership.execution().assignmentEventId()
        );

        assertEquals(
                "CLAIMED",

                AssignmentIntentTestFixtures.status(
                        jdbc,
                        event.eventId()
                )
        );

        assertEquals(1, activeJobs(assigned));
        assertEquals(1L, countAttempts(assigned));
        assertEquals(1L, countLeases(assigned));

        var grant = grants.findGrant(
                assigned.request()
        ).orElseThrow();

        assertEquals(
                event.eventId(),
                grant.assignmentEventId()
        );

        assertEquals(
                ownership.attempt().attemptRowId(),
                grant.attemptId()
        );

        assertEquals(
                ownership.attempt().fencingToken(),
                grant.fencingToken()
        );

        assertEquals(
                ownership.executionVersion(),
                grant.executionVersion()
        );

        var report = bindingTestReport(assigned);

        assertEquals(
                WorkerResultReceiptService
                        .Disposition.DURABLY_RECEIVED,

                resultReceipts.receive(
                        report.workerId(),
                        report
                )
        );

        assertEquals(
                WorkerResultReceiptService
                        .Disposition.DURABLE_DUPLICATE,

                resultReceipts.receive(
                        report.workerId(),
                        report
                )
        );

        assertEquals(
                1L,
                bindingResultCount(report.attemptId())
        );

        // No additional grant after durable
        // result receipt.

        assertTrue(
                grants.findGrant(
                        assigned.request()
                ).isEmpty()
        );

        assertTrue(
                claims.claim(
                        assigned.request()
                ).isEmpty()
        );

        assertEquals(
                1L,

                jdbc.queryForObject(
                        """
                        SELECT count(*)

                        FROM execution_assignment_intents i

                        JOIN outbox_events o
                            ON o.event_id = i.event_id

                        JOIN worker_assignment_inbox s
                            ON s.event_id = i.event_id

                        JOIN execution_attempts a
                            ON a.assignment_event_id = i.event_id

                        JOIN execution_leases l
                            ON l.attempt_id = a.id

                        JOIN worker_result_inbox r
                            ON r.attempt_id = a.id
                           AND r.assignment_event_id =
                               i.event_id

                        WHERE i.event_id = ?
                          AND i.status = 'CLAIMED'
                          AND a.status = 'RUNNING'
                          AND l.status = 'ACTIVE'
                          AND r.status = 'PENDING'
                        """,

                        Long.class,

                        event.eventId()
                )
        );

        // Result application and worker capacity
        // release belong to a later phase.

        assertEquals(1, activeJobs(assigned));
        assertFalse(isDiscoverable(assigned));
    }

    @Test
    void shouldExcludeOutstandingIntentsUntilExplicitClosure() {

        Fixture fixture = createFixture();

        UUID event = fixture.request().assignmentEventId();

        assertFalse(isDiscoverable(fixture));

        AssignmentIntentTestFixtures.expire(
                jdbc,
                event
        );

        assertFalse(isDiscoverable(fixture));

        assertEquals(
                "OPEN",

                AssignmentIntentTestFixtures.status(
                        jdbc,
                        event
                )
        );

        assertEquals(
                1,

                jdbc.update(
                        """
                        WITH stamp AS MATERIALIZED (
                            SELECT clock_timestamp() AS ts
                        )

                        UPDATE execution_assignment_intents i

                        SET status = 'EXPIRED',
                            closed_at = stamp.ts,
                            close_reason = 'ASSIGNMENT_TIMEOUT',
                            updated_at = stamp.ts,
                            version = i.version + 1

                        FROM stamp

                        WHERE i.event_id = ?
                          AND i.status = 'OPEN'
                          AND i.expires_at <= stamp.ts
                        """,

                        event
                )
        );

        assertTrue(isDiscoverable(fixture));

        var replacement = dispatcher.dispatch(
                dispatchRequestFor(fixture)
        ).orElseThrow();

        assertNotEquals(
                event,
                replacement.event().eventId()
        );

        assertFalse(isDiscoverable(fixture));

        assertEquals(
                "EXPIRED",

                AssignmentIntentTestFixtures.status(
                        jdbc,
                        event
                )
        );

        assertEquals(
                "OPEN",

                AssignmentIntentTestFixtures.status(
                        jdbc,
                        replacement.event().eventId()
                )
        );
    }

    @Test
    void shouldRejectDelayedSupersededDeliveryAndClaimReplacement() {

        Fixture queued = freshDispatchFixture();

        publish(queued, true);

        var request = dispatchRequestFor(queued);

        var original = dispatcher.dispatch(
                request
        ).orElseThrow();

        AssignmentIntentTestFixtures.obsolete(
                jdbc,
                original.event().eventId()
        );

        assertTrue(isDiscoverable(queued));

        var replacement = dispatcher.dispatch(
                request
        ).orElseThrow();

        Fixture oldAssignment = withAssignment(
                queued,
                original.event().eventId()
        );

        Fixture currentAssignment = withAssignment(
                queued,
                replacement.event().eventId()
        );

        // A delayed original delivery may still be
        // recorded by the receipt service.
        //
        // It must never establish ownership.

        deliverAssignment(
                oldAssignment,
                original.event(),
                0L
        );

        assertTrue(
                claims.claim(
                        oldAssignment.request()
                ).isEmpty()
        );

        assertEquals(0, activeJobs(queued));
        assertEquals(0L, countAttempts(queued));

        assertEquals(
                com.taskmesh.backend.assignment
                        .AssignmentReceiptService
                        .Disposition.DURABLY_QUEUED,

                deliverAssignment(
                        currentAssignment,
                        replacement.event(),
                        1L
                )
        );

        assertTrue(
                claims.claim(
                        currentAssignment.request()
                ).isPresent()
        );

        assertEquals(
                "OBSOLETE",

                AssignmentIntentTestFixtures.status(
                        jdbc,
                        original.event().eventId()
                )
        );

        assertEquals(
                "CLAIMED",

                AssignmentIntentTestFixtures.status(
                        jdbc,
                        replacement.event().eventId()
                )
        );

        assertTrue(
                grants.findGrant(
                        oldAssignment.request()
                ).isEmpty()
        );

        assertTrue(
                grants.findGrant(
                        currentAssignment.request()
                ).isPresent()
        );

        assertEquals(1, activeJobs(queued));
        assertEquals(1L, countAttempts(queued));
        assertEquals(1L, countLeases(queued));
    }

    @Test
    void shouldRetryAuthorizedClaimAfterLivePresenceRecovers() {

        Fixture queued = freshDispatchFixture();

        // Durable worker registration exists,
        // but no live Redis presence has been published.

        var dispatched = dispatcher.dispatch(
                dispatchRequestFor(queued)
        ).orElseThrow();

        Fixture assigned = withAssignment(
                queued,
                dispatched.event().eventId()
        );

        deliverAssignment(
                assigned,
                dispatched.event(),
                0L
        );

        assertTrue(
                claims.claim(
                        assigned.request()
                ).isEmpty()
        );

        assertEquals(0, activeJobs(assigned));
        assertEquals(0L, countAttempts(assigned));
        assertEquals(0L, countLeases(assigned));

        assertEquals(
                "OPEN",

                AssignmentIntentTestFixtures.status(
                        jdbc,
                        dispatched.event().eventId()
                )
        );

        assertTrue(
                grants.findGrant(
                        assigned.request()
                ).isEmpty()
        );

        // Restore the correct live incarnation.

        publish(assigned, true);

        assertTrue(
                claims.claim(
                        assigned.request()
                ).isPresent()
        );

        assertEquals(
                "CLAIMED",

                AssignmentIntentTestFixtures.status(
                        jdbc,
                        dispatched.event().eventId()
                )
        );

        assertEquals(1, activeJobs(assigned));
        assertEquals(1L, countAttempts(assigned));
    }

    @Test
    void shouldRejectValidWireEventWithoutDurableDispatchAuthorization() {

        Fixture queued = freshDispatchFixture();

        publish(queued, true);

        var eligible = dispatchEligibility.validate(
                dispatchRequestFor(queued)
        ).orElseThrow();

        OffsetDateTime databaseTime =
                jdbc.queryForObject(
                        "SELECT clock_timestamp()",
                        OffsetDateTime.class
                );

        assertNotNull(databaseTime);

        // Construct a wire-valid event without
        // persisting its dispatch authorization.

        var unauthorized = assignmentEvents.create(
                eligible,
                databaseTime.toInstant()
        );

        Fixture received = withAssignment(
                queued,
                unauthorized.eventId()
        );

        assertEquals(
                com.taskmesh.backend.assignment
                        .AssignmentReceiptService
                        .Disposition.DURABLY_QUEUED,

                deliverAssignment(
                        received,
                        unauthorized,
                        0L
                )
        );

        assertTrue(
                claims.claim(
                        received.request()
                ).isEmpty()
        );

        assertTrue(
                grants.findGrant(
                        received.request()
                ).isEmpty()
        );

        assertEquals(0, activeJobs(received));
        assertEquals(0L, countAttempts(received));
        assertEquals(0L, countLeases(received));

        assertTrue(isDiscoverable(queued));

        // A real transactional dispatch must
        // remain possible after rejecting the receipt.

        var authorized = dispatcher.dispatch(
                dispatchRequestFor(queued)
        ).orElseThrow();

        Fixture assigned = withAssignment(
                queued,
                authorized.event().eventId()
        );

        deliverAssignment(
                assigned,
                authorized.event(),
                1L
        );

        assertTrue(
                claims.claim(
                        assigned.request()
                ).isPresent()
        );

        assertEquals(
                "CLAIMED",

                AssignmentIntentTestFixtures.status(
                        jdbc,
                        authorized.event().eventId()
                )
        );
    }

    /*
     * Reuses existing worker and execution fixtures,
     * removing their manually seeded assignment records.
     *
     * The new integration tests then create assignments
     * exclusively through the real dispatch service.
     */
    private Fixture freshDispatchFixture() {

        Fixture fixture = createFixture();

        UUID event = fixture.request().assignmentEventId();

        assertEquals(
                1,

                jdbc.update(
                        """
                        DELETE FROM execution_assignment_intents
                        WHERE event_id = ?
                        """,
                        event
                )
        );

        assertEquals(
                1,

                jdbc.update(
                        """
                        DELETE FROM outbox_events
                        WHERE event_id = ?
                        """,
                        event
                )
        );

        assertEquals(
                1,

                jdbc.update(
                        """
                        DELETE FROM worker_assignment_inbox
                        WHERE event_id = ?
                        """,
                        event
                )
        );

        return fixture;
    }

    private boolean isDiscoverable(
            Fixture fixture
    ) {

        return discovery.discover(
                100,
                null
        ).candidates()
                .stream()
                .anyMatch(candidate ->
                        candidate.executionRowId()
                                == fixture.executionRowId()
                );
    }

    private DistributedDispatchEligibilityService.DispatchRequest
    dispatchRequestFor(Fixture fixture) {

        return new DistributedDispatchEligibilityService.DispatchRequest(
                fixture.executionRowId(),
                fixture.executionId(),
                fixture.jobId(),
                JobType.SIMULATION,
                0L,
                fixture.request().workerId(),
                fixture.request().workerInstanceId()
        );
    }

    private Fixture withAssignment(
            Fixture fixture,
            UUID eventId
    ) {

        return new Fixture(
                fixture.jobId(),
                fixture.workerRegistryId(),
                fixture.executionRowId(),
                fixture.executionId(),

                new ClaimRequest(
                        eventId,
                        fixture.request().workerId(),
                        fixture.request().workerInstanceId()
                )
        );
    }

    private com.taskmesh.backend.assignment
            .AssignmentReceiptService.Disposition
    deliverAssignment(

            Fixture fixture,

            com.taskmesh.common.event.EventEnvelope event,

            long offset
    ) {

        var codec =
                new com.taskmesh.common.event.EventJsonCodec();

        var route = event.route();

        return assignmentReceipts.receive(
                fixture.request().workerId(),
                route.topic().topicName(),
                route.partitionKey(),
                0,
                offset,
                codec.encode(event)
        );
    }


    @Test
    void shouldDiscoverOnlyExpiredOpenAssignmentIntents() {

        Fixture expired = createFixture();

        Fixture unexpired = createFixture();

        Fixture obsolete = createFixture();

        AssignmentIntentTestFixtures.expire(
                jdbc,
                expired.request().assignmentEventId()
        );

        AssignmentIntentTestFixtures.expire(
                jdbc,
                obsolete.request().assignmentEventId()
        );

        AssignmentIntentTestFixtures.obsolete(
                jdbc,
                obsolete.request().assignmentEventId()
        );

        var candidates = expiration.discover(100);

        assertEquals(1, candidates.size());

        var candidate = candidates.getFirst();

        assertEquals(
                expired.request().assignmentEventId(),
                candidate.eventId()
        );

        assertEquals(
                expired.executionRowId(),
                candidate.executionRowId()
        );

        assertEquals(
                expired.jobId(),
                candidate.jobId()
        );

        assertEquals(
                expired.workerRegistryId(),
                candidate.workerRegistryId()
        );

        assertEquals(
                expired.request().workerInstanceId(),
                candidate.workerInstanceId()
        );

        assertEquals(
                "OPEN",

                AssignmentIntentTestFixtures.status(
                        jdbc,
                        candidate.eventId()
                )
        );

        assertFalse(
                candidates.stream().anyMatch(item ->
                        item.eventId().equals(
                                unexpired.request()
                                        .assignmentEventId()
                        )
                )
        );
    }

    @Test
    void shouldOrderExpiredIntentsAndRespectBatchLimit() {

        Fixture first = createFixture();

        Fixture second = createFixture();

        UUID firstEvent =
                first.request().assignmentEventId();

        UUID secondEvent =
                second.request().assignmentEventId();

        AssignmentIntentTestFixtures.expire(
                jdbc,
                firstEvent
        );

        AssignmentIntentTestFixtures.expire(
                jdbc,
                secondEvent
        );

        // Make the first intent deterministically older.

        assertEquals(
                1,

                jdbc.update(
                        """
                        UPDATE execution_assignment_intents

                        SET created_at =
                                created_at - interval '5 minutes',

                            expires_at =
                                expires_at - interval '5 minutes'

                        WHERE event_id = ?
                        """,

                        firstEvent
                )
        );

        var firstPage = expiration.discover(1);

        assertEquals(1, firstPage.size());

        assertEquals(
                firstEvent,
                firstPage.getFirst().eventId()
        );

        assertTrue(
                expiration.expire(
                        firstPage.getFirst()
                )
        );

        var nextPage = expiration.discover(1);

        assertEquals(1, nextPage.size());

        assertEquals(
                secondEvent,
                nextPage.getFirst().eventId()
        );

        assertTrue(
                expiration.expire(
                        nextPage.getFirst()
                )
        );

        assertTrue(
                expiration.discover(100).isEmpty()
        );
    }

    @Test
    void shouldRejectInvalidExpirationBatchSizes() {

        assertThrows(
                IllegalArgumentException.class,
                () -> expiration.discover(0)
        );

        assertThrows(
                IllegalArgumentException.class,
                () -> expiration.discover(-1)
        );

        assertThrows(
                IllegalArgumentException.class,
                () -> expiration.discover(101)
        );

        assertThrows(
                IllegalArgumentException.class,
                () -> expiration.discover(Integer.MAX_VALUE)
        );
    }

    @Test
    void shouldExpireExactIntentWithoutChangingOwnership() {

        Fixture fixture = createFixture();

        UUID event =
                fixture.request().assignmentEventId();

        AssignmentIntentTestFixtures.expire(
                jdbc,
                event
        );

        assertFalse(isDiscoverable(fixture));

        var candidate =
                expiration.discover(100)
                        .stream()
                        .filter(item ->
                                item.eventId().equals(event)
                        )
                        .findFirst()
                        .orElseThrow();

        assertTrue(
                expiration.expire(candidate)
        );

        assertEquals(
                "EXPIRED",

                AssignmentIntentTestFixtures.status(
                        jdbc,
                        event
                )
        );

        assertEquals(
                1L,

                jdbc.queryForObject(
                        """
                        SELECT count(*)

                        FROM execution_assignment_intents

                        WHERE event_id = ?
                          AND status = 'EXPIRED'
                          AND close_reason =
                              'ASSIGNMENT_TIMEOUT'

                          AND closed_at >= expires_at
                          AND updated_at >= closed_at
                          AND version = ?
                        """,

                        Long.class,

                        event,
                        candidate.version() + 1
                )
        );

        // Closure must be idempotent.

        assertFalse(
                expiration.expire(candidate)
        );

        assertEquals(
                candidate.version() + 1,

                jdbc.queryForObject(
                        """
                        SELECT version
                        FROM execution_assignment_intents
                        WHERE event_id = ?
                        """,

                        Long.class,

                        event
                )
        );

        assertUnclaimed(fixture, 0, 0L);

        assertEquals(
                "PENDING",

                jdbc.queryForObject(
                        """
                        SELECT status
                        FROM worker_assignment_inbox
                        WHERE event_id = ?
                        """,

                        String.class,

                        event
                )
        );

        assertEquals(
                "PUBLISHED",

                jdbc.queryForObject(
                        """
                        SELECT status
                        FROM outbox_events
                        WHERE event_id = ?
                        """,

                        String.class,

                        event
                )
        );

        assertTrue(isDiscoverable(fixture));

        assertTrue(
                claims.claim(
                        fixture.request()
                ).isEmpty()
        );
    }

    @Test
    void shouldRejectPrematureExpiration() {

        Fixture fixture = createFixture();

        var candidate =
                expirationCandidate(fixture);

        assertFalse(
                expiration.expire(candidate)
        );

        assertEquals(
                "OPEN",

                AssignmentIntentTestFixtures.status(
                        jdbc,
                        candidate.eventId()
                )
        );

        assertFalse(isDiscoverable(fixture));

        assertUnclaimed(fixture, 0, 0L);
    }

    @Test
    void shouldRejectStaleExpirationCandidateVersion() {

        Fixture fixture = createFixture();

        UUID event =
                fixture.request().assignmentEventId();

        AssignmentIntentTestFixtures.expire(
                jdbc,
                event
        );

        var stale =
                expirationCandidate(fixture);

        assertEquals(
                1,

                jdbc.update(
                        """
                        UPDATE execution_assignment_intents

                        SET version = version + 1

                        WHERE event_id = ?
                        """,

                        event
                )
        );

        assertFalse(
                expiration.expire(stale)
        );

        assertEquals(
                "OPEN",

                AssignmentIntentTestFixtures.status(
                        jdbc,
                        event
                )
        );

        var refreshed =
                expirationCandidate(fixture);

        assertEquals(
                stale.version() + 1,
                refreshed.version()
        );

        assertTrue(
                expiration.expire(refreshed)
        );
    }

    @Test
    void shouldExpireIntentForRetiredWorkerIncarnation() {

        Fixture fixture = createFixture();

        UUID event =
                fixture.request().assignmentEventId();

        AssignmentIntentTestFixtures.expire(
                jdbc,
                event
        );

        var candidate =
                expirationCandidate(fixture);

        UUID replacement = UUID.randomUUID();

        assertEquals(
                1,

                jdbc.update(
                        """
                        UPDATE workers

                        SET instance_id = ?,
                            version = version + 1

                        WHERE id = ?
                        """,

                        replacement,
                        fixture.workerRegistryId()
                )
        );

        assertTrue(
                expiration.expire(candidate)
        );

        assertEquals(
                "EXPIRED",

                AssignmentIntentTestFixtures.status(
                        jdbc,
                        event
                )
        );

        assertEquals(
                replacement,

                jdbc.queryForObject(
                        """
                        SELECT instance_id
                        FROM workers
                        WHERE id = ?
                        """,

                        UUID.class,

                        fixture.workerRegistryId()
                )
        );

        assertEquals(0, activeJobs(fixture));

        assertEquals(0L, countAttempts(fixture));

        assertEquals(0L, countLeases(fixture));
    }

    @Test
    void shouldNeverExpireClaimedAssignmentIntent() {

        Fixture fixture = createClaimedFixture();

        UUID event =
                fixture.request().assignmentEventId();

        // Assignment validity elapsed after the
        // successful claim. Execution ownership is
        // still governed by its own lease.

        assertEquals(
                1,

                jdbc.update(
                        """
                        UPDATE execution_assignment_intents

                        SET expires_at =
                            closed_at + interval '1 microsecond'

                        WHERE event_id = ?
                          AND status = 'CLAIMED'
                        """,

                        event
                )
        );

        var candidate =
                expirationCandidate(fixture);

        assertFalse(
                expiration.expire(candidate)
        );

        assertEquals(
                "CLAIMED",

                AssignmentIntentTestFixtures.status(
                        jdbc,
                        event
                )
        );

        assertTrue(
                expiration.discover(100)
                        .stream()
                        .noneMatch(item ->
                                item.eventId().equals(event)
                        )
        );

        assertTrue(
                grants.findGrant(
                        fixture.request()
                ).isPresent()
        );

        assertEquals(1, activeJobs(fixture));

        assertEquals(1L, countAttempts(fixture));

        assertEquals(1L, countLeases(fixture));
    }

    @Test
    void shouldRejectMismatchedExpirationIdentity() {

        Fixture fixture = createFixture();

        UUID event =
                fixture.request().assignmentEventId();

        AssignmentIntentTestFixtures.expire(
                jdbc,
                event
        );

        var actual =
                expirationCandidate(fixture);

        var incorrect =
                new DistributedAssignmentIntentExpirationService
                        .Candidate(
                                actual.eventId(),
                                actual.executionRowId(),
                                actual.jobId(),
                                actual.workerRegistryId(),
                                UUID.randomUUID(),
                                actual.expiresAt(),
                                actual.version()
                        );

        assertFalse(
                expiration.expire(incorrect)
        );

        assertEquals(
                "OPEN",

                AssignmentIntentTestFixtures.status(
                        jdbc,
                        event
                )
        );

        assertTrue(
                expiration.expire(actual)
        );

        assertEquals(
                "EXPIRED",

                AssignmentIntentTestFixtures.status(
                        jdbc,
                        event
                )
        );
    }

    private DistributedAssignmentIntentExpirationService.Candidate
    expirationCandidate(Fixture fixture) {

        UUID event =
                fixture.request().assignmentEventId();

        return jdbc.queryForObject(
                """
                SELECT
                    event_id,
                    execution_row_id,
                    worker_registry_id,
                    worker_instance_id,
                    expires_at,
                    version

                FROM execution_assignment_intents

                WHERE event_id = ?
                """,

                (rs, rowNumber) ->
                        new DistributedAssignmentIntentExpirationService
                                .Candidate(
                                        rs.getObject(
                                                "event_id",
                                                UUID.class
                                        ),

                                        rs.getLong(
                                                "execution_row_id"
                                        ),

                                        fixture.jobId(),

                                        rs.getLong(
                                                "worker_registry_id"
                                        ),

                                        rs.getObject(
                                                "worker_instance_id",
                                                UUID.class
                                        ),

                                        rs.getObject(
                                                "expires_at",
                                                OffsetDateTime.class
                                        ),

                                        rs.getLong("version")
                                ),

                event
        );
    }


    @Test
    void shouldNotObsoleteHealthyIntentDuringTemporaryCapacityExhaustion() {

        Fixture fixture = createFixture();

        // No live Redis presence has been published.

        assertTrue(
                obsolescence.discover(100).isEmpty()
        );

        assertEquals(
                1,

                jdbc.update(
                        """
                        UPDATE workers

                        SET active_jobs = max_concurrent_jobs

                        WHERE id = ?
                        """,

                        fixture.workerRegistryId()
                )
        );

        assertTrue(
                obsolescence.discover(100).isEmpty()
        );

        var candidate = obsoleteSnapshot(
                fixture,

                DistributedAssignmentIntentObsolescenceService
                        .Reason.WORKER_NOT_ELIGIBLE
        );

        // A supplied reason cannot authorize closure
        // without a current durable invalidation.

        assertFalse(
                obsolescence.close(candidate)
        );

        assertEquals(
                "OPEN",

                AssignmentIntentTestFixtures.status(
                        jdbc,
                        candidate.eventId()
                )
        );

        assertFalse(isDiscoverable(fixture));

        assertEquals(2, activeJobs(fixture));

        assertEquals(0L, countAttempts(fixture));
        assertEquals(0L, countLeases(fixture));
    }

    @Test
    void shouldCloseObsoleteIntentForReplacedWorkerIncarnation() {

        Fixture fixture = createFixture();

        UUID replacementInstance = UUID.randomUUID();

        assertEquals(
                1,

                jdbc.update(
                        """
                        UPDATE workers

                        SET instance_id = ?,
                            version = version + 1

                        WHERE id = ?
                        """,

                        replacementInstance,
                        fixture.workerRegistryId()
                )
        );

        assertObsoleteClosure(
                fixture,

                DistributedAssignmentIntentObsolescenceService
                        .Reason.WORKER_INSTANCE_CHANGED
        );

        assertTrue(isDiscoverable(fixture));

        assertTrue(
                claims.claim(
                        fixture.request()
                ).isEmpty()
        );

        var replacementRequest =
                new DistributedDispatchEligibilityService
                        .DispatchRequest(
                                fixture.executionRowId(),
                                fixture.executionId(),
                                fixture.jobId(),
                                JobType.SIMULATION,
                                0L,
                                fixture.request().workerId(),
                                replacementInstance
                        );

        var dispatched = dispatcher.dispatch(
                replacementRequest
        ).orElseThrow();

        assertNotEquals(
                fixture.request().assignmentEventId(),
                dispatched.event().eventId()
        );

        assertEquals(
                "OPEN",

                AssignmentIntentTestFixtures.status(
                        jdbc,
                        dispatched.event().eventId()
                )
        );

        assertFalse(isDiscoverable(fixture));
        assertEquals(0, activeJobs(fixture));
    }

    @Test
    void shouldCloseIntentForIneligibleWorkerStatus() {

        Fixture fixture = createFixture();

        assertEquals(
                1,

                jdbc.update(
                        """
                        UPDATE workers

                        SET status = 'OFFLINE',
                            version = version + 1

                        WHERE id = ?
                        """,

                        fixture.workerRegistryId()
                )
        );

        assertObsoleteClosure(
                fixture,

                DistributedAssignmentIntentObsolescenceService
                        .Reason.WORKER_NOT_ELIGIBLE
        );

        assertEquals(0, activeJobs(fixture));

        assertTrue(
                dispatcher.dispatch(
                        dispatchRequestFor(fixture)
                ).isEmpty()
        );
    }

    @Test
    void shouldCloseIntentAfterWorkerCapabilityChanges() {

        Fixture fixture = createFixture();

        assertEquals(
                1,

                jdbc.update(
                        """
                        UPDATE workers

                        SET supported_job_types =
                                '["CHECKSUM"]'::jsonb,

                            version = version + 1

                        WHERE id = ?
                        """,

                        fixture.workerRegistryId()
                )
        );

        assertObsoleteClosure(
                fixture,

                DistributedAssignmentIntentObsolescenceService
                        .Reason.WORKER_CAPABILITY_CHANGED
        );

        assertTrue(
                dispatcher.dispatch(
                        dispatchRequestFor(fixture)
                ).isEmpty()
        );
    }

    @Test
    void shouldCloseIntentWhenParentJobIsPaused() {

        Fixture fixture = createFixture();

        assertEquals(
                1,

                jdbc.update(
                        """
                        UPDATE jobs

                        SET status = 'PAUSED',
                            version = version + 1

                        WHERE id = ?
                        """,

                        fixture.jobId()
                )
        );

        assertObsoleteClosure(
                fixture,

                DistributedAssignmentIntentObsolescenceService
                        .Reason.JOB_NOT_ACTIVE
        );

        assertFalse(isDiscoverable(fixture));

        assertEquals(
                "QUEUED",

                jdbc.queryForObject(
                        """
                        SELECT status
                        FROM job_executions
                        WHERE id = ?
                        """,

                        String.class,
                        fixture.executionRowId()
                )
        );
    }

    @Test
    void shouldCloseIntentForCancelledExecution() {

        Fixture fixture = createFixture();

        assertEquals(
                1,

                jdbc.update(
                        """
                        UPDATE job_executions

                        SET status = 'CANCELLED',

                            completed_at =
                                clock_timestamp(),

                            version = version + 1

                        WHERE id = ?
                        """,

                        fixture.executionRowId()
                )
        );

        assertObsoleteClosure(
                fixture,

                DistributedAssignmentIntentObsolescenceService
                        .Reason.EXECUTION_NOT_QUEUED
        );

        assertEquals(
                "CANCELLED",

                jdbc.queryForObject(
                        """
                        SELECT status
                        FROM job_executions
                        WHERE id = ?
                        """,

                        String.class,
                        fixture.executionRowId()
                )
        );

        assertFalse(isDiscoverable(fixture));
    }

    @Test
    void shouldCloseIntentWhenExecutionVersionChanges() {

        Fixture fixture = createFixture();

        assertEquals(
                1,

                jdbc.update(
                        """
                        UPDATE job_executions

                        SET version = version + 1

                        WHERE id = ?
                        """,

                        fixture.executionRowId()
                )
        );

        assertObsoleteClosure(
                fixture,

                DistributedAssignmentIntentObsolescenceService
                        .Reason.EXECUTION_VERSION_CHANGED
        );

        assertTrue(isDiscoverable(fixture));

        // The previous expected execution version
        // cannot authorize a replacement dispatch.

        assertTrue(
                dispatcher.dispatch(
                        dispatchRequestFor(fixture)
                ).isEmpty()
        );

        var refreshedRequest =
                new DistributedDispatchEligibilityService
                        .DispatchRequest(
                                fixture.executionRowId(),
                                fixture.executionId(),
                                fixture.jobId(),
                                JobType.SIMULATION,
                                1L,
                                fixture.request().workerId(),
                                fixture.request().workerInstanceId()
                        );

        assertTrue(
                dispatcher.dispatch(refreshedRequest)
                        .isPresent()
        );
    }

    @Test
    void shouldCloseIntentForMismatchedExecutionJobType() {

        Fixture fixture = createFixture();

        // Deliberately simulate inconsistent durable
        // metadata without advancing the version.
        // The type check must independently fail closed.

        assertEquals(
                1,

                jdbc.update(
                        """
                        UPDATE job_executions

                        SET job_type = 'CHECKSUM'

                        WHERE id = ?
                        """,

                        fixture.executionRowId()
                )
        );

        assertObsoleteClosure(
                fixture,

                DistributedAssignmentIntentObsolescenceService
                        .Reason.EXECUTION_TYPE_CHANGED
        );
    }

    @Test
    void shouldCloseIntentWhenAttemptAllowanceIsExhausted() {

        Fixture fixture = createFixture();

        // Controlled synthetic fixture to isolate
        // the attempt allowance predicate.

        assertEquals(
                1,

                jdbc.update(
                        """
                        UPDATE job_executions

                        SET attempt_count = max_retries + 1

                        WHERE id = ?
                        """,

                        fixture.executionRowId()
                )
        );

        assertObsoleteClosure(
                fixture,

                DistributedAssignmentIntentObsolescenceService
                        .Reason.ATTEMPTS_EXHAUSTED
        );

        assertFalse(isDiscoverable(fixture));
    }

    @Test
    void shouldLeaveExpiredAndClaimedIntentsToTheirOwnLifecycles() {

        Fixture expired = createFixture();

        Fixture claimed = createClaimedFixture();

        UUID expiredEvent =
                expired.request().assignmentEventId();

        AssignmentIntentTestFixtures.expire(
                jdbc,
                expiredEvent
        );

        assertEquals(
                1,

                jdbc.update(
                        """
                        UPDATE workers

                        SET status = 'OFFLINE'

                        WHERE id = ?
                        """,

                        expired.workerRegistryId()
                )
        );

        assertTrue(
                obsolescence.discover(100).isEmpty()
        );

        var expiredCandidate = obsoleteSnapshot(
                expired,

                DistributedAssignmentIntentObsolescenceService
                        .Reason.WORKER_NOT_ELIGIBLE
        );

        assertFalse(
                obsolescence.close(expiredCandidate)
        );

        var claimedCandidate = obsoleteSnapshot(
                claimed,

                DistributedAssignmentIntentObsolescenceService
                        .Reason.EXECUTION_NOT_QUEUED
        );

        assertFalse(
                obsolescence.close(claimedCandidate)
        );

        assertEquals(
                "OPEN",

                AssignmentIntentTestFixtures.status(
                        jdbc,
                        expiredEvent
                )
        );

        assertEquals(
                "CLAIMED",

                AssignmentIntentTestFixtures.status(
                        jdbc,
                        claimed.request().assignmentEventId()
                )
        );

        assertTrue(
                grants.findGrant(
                        claimed.request()
                ).isPresent()
        );

        assertTrue(
                expiration.expire(
                        expirationCandidate(expired)
                )
        );
    }

    @Test
    void shouldRevalidateObsolescenceAfterParentJobRecovers() {

        Fixture fixture = createFixture();

        jdbc.update(
                """
                UPDATE jobs
                SET status = 'PAUSED'
                WHERE id = ?
                """,

                fixture.jobId()
        );

        var candidate =
                findObsoleteCandidate(fixture);

        assertEquals(
                DistributedAssignmentIntentObsolescenceService
                        .Reason.JOB_NOT_ACTIVE,

                candidate.reason()
        );

        // Restore eligibility after discovery.

        jdbc.update(
                """
                UPDATE jobs

                SET status = 'ACTIVE',
                    version = version + 1

                WHERE id = ?
                """,

                fixture.jobId()
        );

        assertFalse(
                obsolescence.close(candidate)
        );

        assertEquals(
                "OPEN",

                AssignmentIntentTestFixtures.status(
                        jdbc,
                        candidate.eventId()
                )
        );

        assertTrue(
                obsolescence.discover(100).isEmpty()
        );

        publish(fixture, true);

        assertTrue(
                claims.claim(
                        fixture.request()
                ).isPresent()
        );
    }

    @Test
    void shouldRejectStaleObsoleteCandidateIdentityAndVersion() {

        Fixture fixture = createFixture();

        jdbc.update(
                """
                UPDATE workers
                SET status = 'OFFLINE'
                WHERE id = ?
                """,

                fixture.workerRegistryId()
        );

        var stale =
                findObsoleteCandidate(fixture);

        jdbc.update(
                """
                UPDATE execution_assignment_intents

                SET version = version + 1

                WHERE event_id = ?
                """,

                stale.eventId()
        );

        assertFalse(
                obsolescence.close(stale)
        );

        var refreshed =
                findObsoleteCandidate(fixture);

        var incorrect =
                new DistributedAssignmentIntentObsolescenceService
                        .Candidate(
                                refreshed.eventId(),
                                refreshed.executionRowId(),
                                refreshed.jobId(),
                                refreshed.workerRegistryId(),
                                UUID.randomUUID(),
                                refreshed.expiresAt(),
                                refreshed.version(),
                                refreshed.reason()
                        );

        assertFalse(
                obsolescence.close(incorrect)
        );

        assertObsoleteClosure(
                fixture,

                DistributedAssignmentIntentObsolescenceService
                        .Reason.WORKER_NOT_ELIGIBLE
        );
    }

    @Test
    void shouldBoundObsoleteDiscoveryAndRecomputeClosureReason() {

        assertThrows(
                IllegalArgumentException.class,
                () -> obsolescence.discover(0)
        );

        assertThrows(
                IllegalArgumentException.class,
                () -> obsolescence.discover(101)
        );

        Fixture first = createFixture();

        Fixture second = createFixture();

        jdbc.update(
                """
                UPDATE workers

                SET status = 'OFFLINE'

                WHERE id IN (?, ?)
                """,

                first.workerRegistryId(),
                second.workerRegistryId()
        );

        jdbc.update(
                """
                UPDATE execution_assignment_intents

                SET expires_at =
                    created_at + interval '120 seconds'

                WHERE event_id = ?
                """,

                first.request().assignmentEventId()
        );

        var page = obsolescence.discover(1);

        assertEquals(1, page.size());

        var candidate = page.getFirst();

        assertEquals(
                first.request().assignmentEventId(),
                candidate.eventId()
        );

        assertEquals(
                DistributedAssignmentIntentObsolescenceService
                        .Reason.WORKER_NOT_ELIGIBLE,

                candidate.reason()
        );

        // Introduce a higher-priority durable
        // invalidation after candidate discovery.

        jdbc.update(
                """
                UPDATE workers

                SET instance_id = ?

                WHERE id = ?
                """,

                UUID.randomUUID(),
                first.workerRegistryId()
        );

        assertTrue(
                obsolescence.close(candidate)
        );

        assertEquals(
                "WORKER_INSTANCE_CHANGED",

                jdbc.queryForObject(
                        """
                        SELECT close_reason

                        FROM execution_assignment_intents

                        WHERE event_id = ?
                        """,

                        String.class,
                        candidate.eventId()
                )
        );

        var remaining =
                obsolescence.discover(1);

        assertEquals(1, remaining.size());

        assertEquals(
                second.request().assignmentEventId(),
                remaining.getFirst().eventId()
        );

        assertTrue(
                obsolescence.close(
                        remaining.getFirst()
                )
        );

        assertTrue(
                obsolescence.discover(100).isEmpty()
        );
    }

    private DistributedAssignmentIntentObsolescenceService.Candidate
    findObsoleteCandidate(Fixture fixture) {

        return obsolescence.discover(100)
                .stream()
                .filter(candidate ->
                        candidate.eventId().equals(
                                fixture.request()
                                        .assignmentEventId()
                        )
                )
                .findFirst()
                .orElseThrow();
    }

    private DistributedAssignmentIntentObsolescenceService.Candidate
    obsoleteSnapshot(

            Fixture fixture,

            DistributedAssignmentIntentObsolescenceService.Reason
                    reason
    ) {

        var snapshot =
                expirationCandidate(fixture);

        return new DistributedAssignmentIntentObsolescenceService
                .Candidate(
                        snapshot.eventId(),
                        snapshot.executionRowId(),
                        snapshot.jobId(),
                        snapshot.workerRegistryId(),
                        snapshot.workerInstanceId(),
                        snapshot.expiresAt(),
                        snapshot.version(),
                        reason
                );
    }

    private void assertObsoleteClosure(

            Fixture fixture,

            DistributedAssignmentIntentObsolescenceService.Reason
                    reason
    ) {

        var candidate =
                findObsoleteCandidate(fixture);

        assertEquals(
                reason,
                candidate.reason()
        );

        assertTrue(
                obsolescence.close(candidate)
        );

        assertEquals(
                "OBSOLETE",

                AssignmentIntentTestFixtures.status(
                        jdbc,
                        candidate.eventId()
                )
        );

        assertEquals(
                1L,

                jdbc.queryForObject(
                        """
                        SELECT count(*)

                        FROM execution_assignment_intents

                        WHERE event_id = ?
                          AND status = 'OBSOLETE'
                          AND close_reason = ?
                          AND closed_at >= created_at
                          AND closed_at < expires_at
                          AND updated_at >= closed_at
                          AND version = ?
                        """,

                        Long.class,

                        candidate.eventId(),
                        reason.name(),
                        candidate.version() + 1
                )
        );

        // Repeated closure must be harmless.

        assertFalse(
                obsolescence.close(candidate)
        );

        assertEquals(0L, countAttempts(fixture));
        assertEquals(0L, countLeases(fixture));
        assertEquals(0L, countAudits(fixture));
        assertEquals(0L, countOutboxEvents(fixture));

        // Receipt and publication history must
        // remain intact for subsequent recovery.

        assertEquals(
                "PENDING",

                jdbc.queryForObject(
                        """
                        SELECT status

                        FROM worker_assignment_inbox

                        WHERE event_id = ?
                        """,

                        String.class,
                        candidate.eventId()
                )
        );

        assertEquals(
                "PUBLISHED",

                jdbc.queryForObject(
                        """
                        SELECT status

                        FROM outbox_events

                        WHERE event_id = ?
                        """,

                        String.class,
                        candidate.eventId()
                )
        );
    }


    @Test
    void shouldSuppressPendingPublicationForExpiredAssignment() {

        Fixture fixture = createFixture();

        UUID event = fixture.request().assignmentEventId();

        makeAssignmentPublicationPending(event);

        closeExpiredAssignment(fixture);

        var before = outboxSnapshot(event);

        assertEquals(
                1,
                outboxRecovery.suppressClosedAssignments(100)
        );

        assertSuppressed(
                event,
                "ASSIGNMENT_EXPIRED"
        );

        var after = outboxSnapshot(event);

        assertEquals(
                before.get("publish_attempts"),
                after.get("publish_attempts")
        );

        assertEquals(
                before.get("payload"),
                after.get("payload")
        );

        assertEquals(
                ((Number) before.get("version")).longValue() + 1,

                ((Number) after.get("version")).longValue()
        );

        assertEquals(
                "EXPIRED",

                AssignmentIntentTestFixtures.status(
                        jdbc,
                        event
                )
        );

        assertEquals(
                0,
                outboxRecovery.suppressClosedAssignments(100)
        );

        assertEquals(
                after,
                outboxSnapshot(event)
        );

        assertUnclaimed(fixture, 0, 0L);
    }

    @Test
    void shouldSuppressFailedObsoletePublicationWithoutLosingError() {

        Fixture fixture = createFixture();

        UUID event = fixture.request().assignmentEventId();

        makeAssignmentPublicationPending(event);

        jdbc.update(
                """
                UPDATE outbox_events

                SET status = 'FAILED',

                    publish_attempts =
                        max_publish_attempts,

                    last_error =
                        'CONTROLLED_PUBLICATION_FAILURE'

                WHERE event_id = ?
                """,

                event
        );

        jdbc.update(
                """
                UPDATE workers

                SET status = 'OFFLINE'

                WHERE id = ?
                """,

                fixture.workerRegistryId()
        );

        assertTrue(
                obsolescence.close(
                        findObsoleteCandidate(fixture)
                )
        );

        var before = outboxSnapshot(event);

        assertEquals(
                1,
                outboxRecovery.suppressClosedAssignments(100)
        );

        assertSuppressed(
                event,
                "ASSIGNMENT_OBSOLETE"
        );

        var after = outboxSnapshot(event);

        assertEquals(
                before.get("publish_attempts"),
                after.get("publish_attempts")
        );

        assertEquals(
                "CONTROLLED_PUBLICATION_FAILURE",
                after.get("last_error")
        );

        assertEquals(
                before.get("payload"),
                after.get("payload")
        );

        assertEquals(0, activeJobs(fixture));
    }

    @Test
    void shouldPreservePublishedAssignmentHistory() {

        Fixture fixture = createFixture();

        UUID event = fixture.request().assignmentEventId();

        closeExpiredAssignment(fixture);

        var before = outboxSnapshot(event);

        assertEquals(
                "PUBLISHED",
                before.get("status")
        );

        assertEquals(
                0,
                outboxRecovery.suppressClosedAssignments(100)
        );

        assertEquals(
                before,
                outboxSnapshot(event)
        );
    }

    @Test
    void shouldNotSuppressOpenOrClaimedAssignments() {

        Fixture open = createFixture();

        Fixture claimed = createClaimedFixture();

        UUID openEvent =
                open.request().assignmentEventId();

        UUID claimedEvent =
                claimed.request().assignmentEventId();

        makeAssignmentPublicationPending(openEvent);

        makeAssignmentPublicationPending(claimedEvent);

        var openBefore = outboxSnapshot(openEvent);

        var claimedBefore = outboxSnapshot(claimedEvent);

        assertEquals(
                0,
                outboxRecovery.suppressClosedAssignments(100)
        );

        assertEquals(
                openBefore,
                outboxSnapshot(openEvent)
        );

        assertEquals(
                claimedBefore,
                outboxSnapshot(claimedEvent)
        );

        assertTrue(
                grants.findGrant(
                        claimed.request()
                ).isPresent()
        );
    }

    @Test
    void shouldWaitForLivePublisherClaimBeforeSuppression() {

        Fixture fixture = createFixture();

        UUID event = fixture.request().assignmentEventId();

        makeAssignmentPublicationPending(event);

        var publication = outboxClaims.claim(
                "test-assignment-publisher",
                100,
                120
        ).stream()
                .filter(item ->
                        item.eventId().equals(event)
                )
                .findFirst()
                .orElseThrow();

        closeExpiredAssignment(fixture);

        var before = outboxSnapshot(event);

        assertEquals(
                "PROCESSING",
                before.get("status")
        );

        assertEquals(
                publication.claimToken(),
                before.get("claim_token")
        );

        assertEquals(
                0,
                outboxRecovery.suppressClosedAssignments(100)
        );

        assertEquals(
                before,
                outboxSnapshot(event)
        );
    }

    @Test
    void shouldSuppressExpiredPublisherClaimAndClearClaimMetadata() {

        Fixture fixture = createFixture();

        UUID event = fixture.request().assignmentEventId();

        makeAssignmentPublicationPending(event);

        var publication = outboxClaims.claim(
                "test-assignment-publisher",
                100,
                120
        ).stream()
                .filter(item ->
                        item.eventId().equals(event)
                )
                .findFirst()
                .orElseThrow();

        closeExpiredAssignment(fixture);

        jdbc.update(
                """
                UPDATE outbox_events

                SET claimed_at =
                        clock_timestamp() - interval '120 seconds',

                    claim_expires_at =
                        clock_timestamp() - interval '60 seconds'

                WHERE event_id = ?
                """,

                event
        );

        assertEquals(
                1,
                outboxRecovery.suppressClosedAssignments(100)
        );

        assertSuppressed(
                event,
                "ASSIGNMENT_EXPIRED"
        );

        var after = outboxSnapshot(event);

        assertEquals(
                publication.publishAttempts(),

                ((Number) after.get("publish_attempts")).intValue()
        );

        assertNull(after.get("claimed_by"));

        assertNull(after.get("claim_token"));

        assertNull(after.get("claimed_at"));

        assertNull(after.get("claim_expires_at"));

        assertTrue(
                outboxClaims.claim(
                        "test-replacement-publisher",
                        100,
                        120
                ).stream()
                        .noneMatch(item ->
                                item.eventId().equals(event)
                        )
        );
    }

    @Test
    void shouldPreventPublicationOfExpiredButUnclosedAssignment() {

        Fixture fixture = createFixture();

        UUID event = fixture.request().assignmentEventId();

        makeAssignmentPublicationPending(event);

        AssignmentIntentTestFixtures.expire(
                jdbc,
                event
        );

        assertTrue(
                outboxClaims.claim(
                        "test-assignment-publisher",
                        100,
                        120
                ).stream()
                        .noneMatch(item ->
                                item.eventId().equals(event)
                        )
        );

        // Expiration alone does not authorize suppression.
        // The assignment must first be explicitly closed.

        assertEquals(
                0,
                outboxRecovery.suppressClosedAssignments(100)
        );

        assertEquals(
                "PENDING",
                outboxSnapshot(event).get("status")
        );

        assertEquals(
                "OPEN",

                AssignmentIntentTestFixtures.status(
                        jdbc,
                        event
                )
        );

        assertTrue(
                expiration.expire(
                        expirationCandidate(fixture)
                )
        );

        assertEquals(
                1,
                outboxRecovery.suppressClosedAssignments(100)
        );

        assertSuppressed(
                event,
                "ASSIGNMENT_EXPIRED"
        );
    }

    @Test
    void shouldUnblockReplacementPublicationAfterSuppression() {

        Fixture fixture = createFixture();

        UUID oldEvent = fixture.request().assignmentEventId();

        makeAssignmentPublicationPending(oldEvent);

        closeExpiredAssignment(fixture);

        var replacement = dispatcher.dispatch(
                dispatchRequestFor(fixture)
        ).orElseThrow();

        UUID newEvent = replacement.event().eventId();

        assertNotEquals(oldEvent, newEvent);

        // The old assignment is ineligible for publication.
        // However, it still blocks later aggregate events
        // until the outbox record is explicitly suppressed.

        var blocked = outboxClaims.claim(
                "test-assignment-publisher",
                100,
                120
        );

        assertTrue(
                blocked.stream()
                        .noneMatch(item ->
                                item.eventId().equals(oldEvent)
                                        || item.eventId().equals(newEvent)
                        )
        );

        assertEquals(
                1,
                outboxRecovery.suppressClosedAssignments(100)
        );

        assertSuppressed(
                oldEvent,
                "ASSIGNMENT_EXPIRED"
        );

        var accepted = outboxClaims.claim(
                "test-assignment-publisher",
                100,
                120
        );

        assertTrue(
                accepted.stream()
                        .anyMatch(item ->
                                item.eventId().equals(newEvent)
                        )
        );

        assertTrue(
                accepted.stream()
                        .noneMatch(item ->
                                item.eventId().equals(oldEvent)
                        )
        );

        assertEquals(
                "PROCESSING",
                outboxSnapshot(newEvent).get("status")
        );

        assertEquals(
                "OPEN",

                AssignmentIntentTestFixtures.status(
                        jdbc,
                        newEvent
                )
        );
    }

    @Test
    void shouldPreserveFailureBarrierForOrdinaryLifecycleEvents() {

        Fixture fixture = createFixture();

        UUID earlier = fixture.request().assignmentEventId();

        /*
         * Synthetic outbox fixture for isolating
         * the ordinary aggregate ordering predicate.
         *
         * No event is sent to Kafka.
         */

        jdbc.update(
                """
                DELETE FROM execution_assignment_intents
                WHERE event_id = ?
                """,

                earlier
        );

        makeAssignmentPublicationPending(earlier);

        jdbc.update(
                """
                UPDATE outbox_events

                SET event_type = 'EXECUTION_STARTED',

                    status = 'FAILED',

                    publish_attempts =
                        max_publish_attempts,

                    last_error =
                        'CONTROLLED_LIFECYCLE_FAILURE'

                WHERE event_id = ?
                """,

                earlier
        );

        var replacement = dispatcher.dispatch(
                dispatchRequestFor(fixture)
        ).orElseThrow();

        UUID later = replacement.event().eventId();

        assertEquals(
                0,
                outboxRecovery.suppressClosedAssignments(100)
        );

        assertEquals(
                "FAILED",
                outboxSnapshot(earlier).get("status")
        );

        assertTrue(
                outboxClaims.claim(
                        "test-assignment-publisher",
                        100,
                        120
                ).stream()
                        .noneMatch(item ->
                                item.eventId().equals(later)
                        )
        );

        assertEquals(
                "PENDING",
                outboxSnapshot(later).get("status")
        );
    }

    @Test
    void shouldRecoverClosedPublicationsInBoundedBatches() {

        Fixture first = createFixture();

        Fixture second = createFixture();

        UUID firstEvent =
                first.request().assignmentEventId();

        UUID secondEvent =
                second.request().assignmentEventId();

        makeAssignmentPublicationPending(firstEvent);

        makeAssignmentPublicationPending(secondEvent);

        closeExpiredAssignment(first);

        closeExpiredAssignment(second);

        assertEquals(
                1,
                outboxRecovery.suppressClosedAssignments(1)
        );

        assertSuppressed(
                firstEvent,
                "ASSIGNMENT_EXPIRED"
        );

        assertEquals(
                "PENDING",
                outboxSnapshot(secondEvent).get("status")
        );

        assertEquals(
                1,
                outboxRecovery.suppressClosedAssignments(1)
        );

        assertSuppressed(
                secondEvent,
                "ASSIGNMENT_EXPIRED"
        );

        assertEquals(
                0,
                outboxRecovery.suppressClosedAssignments(100)
        );
    }

    @Test
    void shouldRejectInvalidOutboxRecoveryBatchSizes() {

        assertThrows(
                IllegalArgumentException.class,

                () -> outboxRecovery
                        .suppressClosedAssignments(0)
        );

        assertThrows(
                IllegalArgumentException.class,

                () -> outboxRecovery
                        .suppressClosedAssignments(-1)
        );

        assertThrows(
                IllegalArgumentException.class,

                () -> outboxRecovery
                        .suppressClosedAssignments(101)
        );

        assertThrows(
                IllegalArgumentException.class,

                () -> outboxRecovery
                        .suppressClosedAssignments(
                                Integer.MAX_VALUE
                        )
        );
    }

    private void closeExpiredAssignment(Fixture fixture) {

        AssignmentIntentTestFixtures.expire(
                jdbc,
                fixture.request().assignmentEventId()
        );

        assertTrue(
                expiration.expire(
                        expirationCandidate(fixture)
                )
        );
    }

    private void makeAssignmentPublicationPending(
            UUID event
    ) {

        assertEquals(
                1,

                jdbc.update(
                        """
                        UPDATE outbox_events

                        SET status = 'PENDING',

                            published_at = NULL,

                            kafka_partition = NULL,

                            kafka_offset = NULL,

                            next_attempt_at =
                                clock_timestamp(),

                            publish_attempts = 0

                        WHERE event_id = ?
                        """,

                        event
                )
        );
    }

    private Map<String, Object> outboxSnapshot(
            UUID event
    ) {

        return jdbc.queryForMap(
                """
                SELECT *

                FROM outbox_events

                WHERE event_id = ?
                """,

                event
        );
    }

    private void assertSuppressed(
            UUID event,
            String reason
    ) {

        var snapshot = outboxSnapshot(event);

        assertEquals(
                "SUPPRESSED",
                snapshot.get("status")
        );

        assertEquals(
                reason,
                snapshot.get("suppression_reason")
        );

        assertNotNull(
                snapshot.get("suppressed_at")
        );

        assertNull(snapshot.get("published_at"));

        assertNull(snapshot.get("kafka_partition"));

        assertNull(snapshot.get("kafka_offset"));

        assertNull(snapshot.get("claimed_by"));

        assertNull(snapshot.get("claim_token"));

        assertNull(snapshot.get("claimed_at"));

        assertNull(snapshot.get("claim_expires_at"));

        assertEquals(
                1L,

                jdbc.queryForObject(
                        """
                        SELECT count(*)

                        FROM outbox_events

                        WHERE event_id = ?

                          AND status = 'SUPPRESSED'

                          AND suppressed_at >= created_at

                          AND updated_at >= suppressed_at
                        """,

                        Long.class,
                        event
                )
        );
    }


    @Test
    void shouldDiscoverExactExpiredDistributedOwnership() {

        Fixture fixture = createClaimedFixture();

        shiftOwnershipTime(fixture, 400, 330);

        var candidates =
                leaseRecoveryDiscovery.discover(100);

        assertEquals(1, candidates.size());

        var candidate = candidates.getFirst();

        assertEquals(
                fixture.executionRowId(),
                candidate.executionRowId()
        );

        assertEquals(
                fixture.executionId(),
                candidate.executionId()
        );

        assertEquals(
                fixture.jobId(),
                candidate.jobId()
        );

        assertEquals(
                fixture.workerRegistryId(),
                candidate.workerRegistryId()
        );

        assertEquals(
                fixture.request().workerInstanceId(),
                candidate.workerInstanceId()
        );

        assertEquals(
                fixture.request().assignmentEventId(),
                candidate.assignmentEventId()
        );

        assertEquals("RUNNING", candidate.executionStatus());

        assertEquals(1L, candidate.executionVersion());

        assertEquals(1, candidate.attemptNumber());

        assertEquals(1L, candidate.fencingToken());

        assertEquals(1, candidate.workerActiveJobs());

        assertTrue(
                candidate.workerIncarnationMatches()
        );

        assertNotNull(candidate.attemptId());

        assertNotNull(candidate.leaseId());

        assertEquals(
                1L,

                jdbc.queryForObject(
                        """
                        SELECT count(*)

                        FROM execution_attempts a

                        JOIN execution_leases l
                            ON l.attempt_id = a.id

                        WHERE a.id = ?
                          AND a.attempt_id = ?
                          AND a.version = ?

                          AND l.id = ?
                          AND l.lease_id = ?
                          AND l.version = ?

                          AND l.expires_at <=
                              clock_timestamp()
                        """,

                        Long.class,

                        candidate.attemptRowId(),
                        candidate.attemptId(),
                        candidate.attemptVersion(),

                        candidate.leaseRowId(),
                        candidate.leaseId(),
                        candidate.leaseVersion()
                )
        );

        // Discovery must not release capacity,
        // abandon attempts or close leases.

        assertEquals(1, activeJobs(fixture));

        assertEquals(
                "RUNNING",

                jdbc.queryForObject(
                        """
                        SELECT status
                        FROM execution_attempts
                        WHERE execution_id = ?
                        """,

                        String.class,

                        fixture.executionRowId()
                )
        );

        assertEquals(
                "ACTIVE",

                jdbc.queryForObject(
                        """
                        SELECT status
                        FROM execution_leases
                        WHERE execution_id = ?
                        """,

                        String.class,

                        fixture.executionRowId()
                )
        );

        assertEquals(
                "CLAIMED",

                AssignmentIntentTestFixtures.status(
                        jdbc,
                        candidate.assignmentEventId()
                )
        );

        assertEquals(1L, countAudits(fixture));
        assertEquals(1L, countOutboxEvents(fixture));

        assertEquals(
                candidates,
                leaseRecoveryDiscovery.discover(100)
        );
    }

    @Test
    void shouldPreserveOwnershipDuringResultReportingGracePeriod() {

        Fixture fixture = createClaimedFixture();

        // Timeout is 300 seconds.
        // Lease duration is 330 seconds.
        //
        // Execution deadline elapsed, but the
        // result-reporting lease remains valid.

        shiftOwnershipTime(fixture, 310, 330);

        assertTrue(
                leaseRecoveryDiscovery.discover(100)
                        .isEmpty()
        );

        assertTrue(
                grants.findGrant(
                        fixture.request()
                ).isEmpty()
        );

        assertEquals(1, activeJobs(fixture));

        assertEquals(1L, countAttempts(fixture));
        assertEquals(1L, countLeases(fixture));
    }

    @Test
    void shouldOrderExpiredLeasesAndRespectRecoveryBatchSize() {

        Fixture first = createClaimedFixture();

        Fixture second = createClaimedFixture();

        Fixture live = createClaimedFixture();

        shiftOwnershipTime(first, 600, 330);

        shiftOwnershipTime(second, 400, 330);

        var firstPage =
                leaseRecoveryDiscovery.discover(1);

        assertEquals(1, firstPage.size());

        assertEquals(
                first.executionRowId(),
                firstPage.getFirst().executionRowId()
        );

        var fullPage =
                leaseRecoveryDiscovery.discover(100);

        assertEquals(2, fullPage.size());

        assertEquals(
                first.executionRowId(),
                fullPage.get(0).executionRowId()
        );

        assertEquals(
                second.executionRowId(),
                fullPage.get(1).executionRowId()
        );

        assertTrue(
                fullPage.stream().noneMatch(candidate ->
                        candidate.executionRowId()
                                == live.executionRowId()
                )
        );
    }

    @Test
    void shouldExcludeReleasedAndRevokedExecutionLeases() {

        Fixture released = createClaimedFixture();

        Fixture revoked = createClaimedFixture();

        shiftOwnershipTime(released, 400, 330);

        shiftOwnershipTime(revoked, 400, 330);

        assertEquals(
                1,

                jdbc.update(
                        """
                        UPDATE execution_leases

                        SET status = 'RELEASED',

                            released_at =
                                clock_timestamp(),

                            release_reason =
                                'CONTROLLED_TEST_RELEASE'

                        WHERE execution_id = ?
                        """,

                        released.executionRowId()
                )
        );

        assertEquals(
                1,

                jdbc.update(
                        """
                        UPDATE execution_leases

                        SET status = 'REVOKED',

                            released_at =
                                clock_timestamp(),

                            release_reason =
                                'CONTROLLED_TEST_REVOCATION'

                        WHERE execution_id = ?
                        """,

                        revoked.executionRowId()
                )
        );

        assertTrue(
                leaseRecoveryDiscovery.discover(100)
                        .isEmpty()
        );
    }

    @Test
    void shouldExcludeExpiredOwnershipWithDurableResultReceipt() {

        Fixture fixture = createClaimedFixture();

        shiftOwnershipTime(fixture, 400, 330);

        assertEquals(
                1,
                leaseRecoveryDiscovery.discover(100).size()
        );

        // Controlled receipt fixture isolates
        // recovery discovery's result inbox guard.

        assertEquals(
                1,

                jdbc.update(
                        """
                        INSERT INTO worker_result_inbox (
                            report_id,
                            assignment_event_id,
                            attempt_id,
                            execution_row_id,
                            worker_registry_id,
                            worker_instance_id,
                            fencing_token,
                            execution_version,
                            started_at,
                            finished_at,
                            reported_status,
                            result_payload
                        )

                        SELECT
                            ?,
                            a.assignment_event_id,
                            a.id,
                            a.execution_id,
                            a.worker_id,
                            a.worker_instance_id,
                            a.fencing_token,
                            e.version,
                            a.started_at,
                            a.started_at,
                            'SUCCEEDED',
                            '{}'::jsonb

                        FROM execution_attempts a

                        JOIN job_executions e
                            ON e.id = a.execution_id

                        WHERE a.execution_id = ?
                        """,

                        UUID.randomUUID(),
                        fixture.executionRowId()
                )
        );

        assertTrue(
                leaseRecoveryDiscovery.discover(100)
                        .isEmpty()
        );

        assertEquals(1, activeJobs(fixture));

        assertEquals(1L, countAttempts(fixture));

        assertEquals(
                1L,

                jdbc.queryForObject(
                        """
                        SELECT count(*)

                        FROM worker_result_inbox

                        WHERE execution_row_id = ?
                          AND status = 'PENDING'
                        """,

                        Long.class,
                        fixture.executionRowId()
                )
        );
    }

    @Test
    void shouldExcludeExpiredOwnershipWithoutClaimedAuthorization() {

        Fixture fixture = createClaimedFixture();

        shiftOwnershipTime(fixture, 400, 330);

        assertEquals(
                1,
                leaseRecoveryDiscovery.discover(100).size()
        );

        // Synthetic inconsistent ownership fixture
        // to verify fail-closed authorization.

        assertEquals(
                1,

                jdbc.update(
                        """
                        UPDATE execution_assignment_intents

                        SET status = 'OPEN',

                            closed_at = NULL,

                            close_reason = NULL,

                            version = version + 1

                        WHERE event_id = ?
                        """,

                        fixture.request().assignmentEventId()
                )
        );

        assertTrue(
                leaseRecoveryDiscovery.discover(100)
                        .isEmpty()
        );

        assertEquals(1, activeJobs(fixture));
        assertEquals(1L, countAttempts(fixture));
    }

    @Test
    void shouldExposeRetiredWorkerIncarnationForRecoveryRevalidation() {

        Fixture fixture = createClaimedFixture();

        shiftOwnershipTime(fixture, 400, 330);

        UUID replacement = UUID.randomUUID();

        // Synthetic incarnation inconsistency.
        // The discovery service must expose it,
        // not release capacity belonging to the
        // replacement worker.

        assertEquals(
                1,

                jdbc.update(
                        """
                        UPDATE workers

                        SET instance_id = ?,

                            version = version + 1

                        WHERE id = ?
                        """,

                        replacement,
                        fixture.workerRegistryId()
                )
        );

        var candidates =
                leaseRecoveryDiscovery.discover(100);

        assertEquals(1, candidates.size());

        var candidate = candidates.getFirst();

        assertFalse(
                candidate.workerIncarnationMatches()
        );

        assertEquals(
                replacement,
                candidate.currentWorkerInstanceId()
        );

        assertEquals(
                fixture.request().workerInstanceId(),
                candidate.workerInstanceId()
        );

        assertEquals(1, activeJobs(fixture));
    }

    @Test
    void shouldRejectInvalidLeaseRecoveryDiscoveryBatchSizes() {

        assertThrows(
                IllegalArgumentException.class,

                () -> leaseRecoveryDiscovery.discover(0)
        );

        assertThrows(
                IllegalArgumentException.class,

                () -> leaseRecoveryDiscovery.discover(-1)
        );

        assertThrows(
                IllegalArgumentException.class,

                () -> leaseRecoveryDiscovery.discover(101)
        );

        assertThrows(
                IllegalArgumentException.class,

                () -> leaseRecoveryDiscovery.discover(
                        Integer.MAX_VALUE
                )
        );
    }


    @Test
    void shouldAtomicallyRecoverExpiredDistributedOwnership() {

        Fixture fixture = createClaimedFixture();

        shiftOwnershipTime(fixture, 400, 330);

        var candidate =
                findLeaseRecoveryCandidate(fixture);

        assertTrue(
                leaseRecovery.recover(candidate)
        );

        assertRecoveredOwnership(
                fixture,

                candidate,

                "TIMED_OUT",

                "EXECUTION_TIMED_OUT"
        );

        // Duplicate recovery cannot decrement
        // worker capacity a second time.

        assertFalse(
                leaseRecovery.recover(candidate)
        );

        assertEquals(0, activeJobs(fixture));

        assertEquals(1L, countAttempts(fixture));

        assertEquals(1L, countLeases(fixture));

        assertEquals(1L, countAudits(fixture));

        assertEquals(1L, countOutboxEvents(fixture));

        assertRecoveryLifecycleTotals(fixture);

        assertTrue(
                leaseRecoveryDiscovery.discover(100)
                        .isEmpty()
        );

        assertFalse(isDiscoverable(fixture));

        assertTrue(
                grants.findGrant(
                        fixture.request()
                ).isEmpty()
        );
    }

    @Test
    void shouldDeadLetterExpiredOwnershipWithNoRemainingAttempts() {

        Fixture fixture = createClaimedFixture();

        shiftOwnershipTime(fixture, 400, 330);

        assertEquals(
                1,

                jdbc.update(
                        """
                        UPDATE job_executions

                        SET max_retries = 0

                        WHERE id = ?
                        """,

                        fixture.executionRowId()
                )
        );

        var candidate =
                findLeaseRecoveryCandidate(fixture);

        assertTrue(
                leaseRecovery.recover(candidate)
        );

        assertRecoveredOwnership(
                fixture,

                candidate,

                "DEAD_LETTER",

                "EXECUTION_DEAD_LETTERED"
        );
    }

    @Test
    void shouldFinalizeCancellationWhenOwnershipLeaseExpires() {

        Fixture fixture = createClaimedFixture();

        shiftOwnershipTime(fixture, 400, 330);

        assertEquals(
                1,

                jdbc.update(
                        """
                        UPDATE job_executions

                        SET status = 'CANCEL_REQUESTED',

                            cancellation_requested_at =
                                clock_timestamp(),

                            version = version + 1

                        WHERE id = ?
                        """,

                        fixture.executionRowId()
                )
        );

        var candidate =
                findLeaseRecoveryCandidate(fixture);

        assertEquals(
                "CANCEL_REQUESTED",
                candidate.executionStatus()
        );

        assertTrue(
                leaseRecovery.recover(candidate)
        );

        assertRecoveredOwnership(
                fixture,

                candidate,

                "CANCELLED",

                "EXECUTION_CANCELLED"
        );

        assertEquals(
                1L,

                jdbc.queryForObject(
                        """
                        SELECT count(*)

                        FROM job_executions

                        WHERE id = ?

                          AND cancellation_requested_at
                              IS NOT NULL

                          AND completed_at >=
                              cancellation_requested_at
                        """,

                        Long.class,

                        fixture.executionRowId()
                )
        );
    }

    @Test
    void shouldRejectRecoveryAfterLeaseRenewal() {

        Fixture fixture = createClaimedFixture();

        shiftOwnershipTime(fixture, 400, 330);

        var stale =
                findLeaseRecoveryCandidate(fixture);

        assertEquals(
                1,

                jdbc.update(
                        """
                        UPDATE execution_leases

                        SET renewed_at =
                                clock_timestamp(),

                            expires_at =
                                clock_timestamp()
                                + interval '120 seconds',

                            renewal_count =
                                renewal_count + 1,

                            version = version + 1

                        WHERE id = ?
                        """,

                        stale.leaseRowId()
                )
        );

        assertFalse(
                leaseRecovery.recover(stale)
        );

        assertOwnershipStillRunning(fixture);

        assertTrue(
                leaseRecoveryDiscovery.discover(100)
                        .isEmpty()
        );
    }

    @Test
    void shouldRejectStaleAttemptRecoveryGeneration() {

        Fixture fixture = createClaimedFixture();

        shiftOwnershipTime(fixture, 400, 330);

        var stale =
                findLeaseRecoveryCandidate(fixture);

        assertEquals(
                1,

                jdbc.update(
                        """
                        UPDATE execution_attempts

                        SET version = version + 1

                        WHERE id = ?
                        """,

                        stale.attemptRowId()
                )
        );

        assertFalse(
                leaseRecovery.recover(stale)
        );

        assertOwnershipStillRunning(fixture);

        var refreshed =
                findLeaseRecoveryCandidate(fixture);

        assertEquals(
                stale.attemptVersion() + 1,

                refreshed.attemptVersion()
        );

        assertTrue(
                leaseRecovery.recover(refreshed)
        );

        assertRecoveredOwnership(
                fixture,

                refreshed,

                "TIMED_OUT",

                "EXECUTION_TIMED_OUT"
        );
    }

    @Test
    void shouldPreserveResultReceivedAfterRecoveryDiscovery() {

        Fixture fixture = createClaimedFixture();

        shiftOwnershipTime(fixture, 400, 330);

        var candidate =
                findLeaseRecoveryCandidate(fixture);

        /*
         * Controlled durable result fixture.
         *
         * Models a result becoming visible after
         * discovery but before ownership recovery.
         */

        assertEquals(
                1,

                jdbc.update(
                        """
                        INSERT INTO worker_result_inbox (
                            report_id,
                            assignment_event_id,
                            attempt_id,
                            execution_row_id,
                            worker_registry_id,
                            worker_instance_id,
                            fencing_token,
                            execution_version,
                            started_at,
                            finished_at,
                            reported_status,
                            result_payload
                        )

                        SELECT
                            ?,
                            a.assignment_event_id,
                            a.id,
                            a.execution_id,
                            a.worker_id,
                            a.worker_instance_id,
                            a.fencing_token,
                            e.version,
                            a.started_at,
                            a.started_at,
                            'SUCCEEDED',
                            '{}'::jsonb

                        FROM execution_attempts a

                        JOIN job_executions e
                            ON e.id = a.execution_id

                        WHERE a.id = ?
                        """,

                        UUID.randomUUID(),

                        candidate.attemptRowId()
                )
        );

        assertFalse(
                leaseRecovery.recover(candidate)
        );

        assertOwnershipStillRunning(fixture);

        assertEquals(
                1L,

                jdbc.queryForObject(
                        """
                        SELECT count(*)

                        FROM worker_result_inbox

                        WHERE attempt_id = ?
                          AND status = 'PENDING'
                        """,

                        Long.class,

                        candidate.attemptRowId()
                )
        );

        assertTrue(
                leaseRecoveryDiscovery.discover(100)
                        .isEmpty()
        );
    }

    @Test
    void shouldNeverReleaseCapacityOfReplacementWorkerIncarnation() {

        Fixture fixture = createClaimedFixture();

        shiftOwnershipTime(fixture, 400, 330);

        var candidate =
                findLeaseRecoveryCandidate(fixture);

        UUID replacement = UUID.randomUUID();

        assertEquals(
                1,

                jdbc.update(
                        """
                        UPDATE workers

                        SET instance_id = ?,

                            version = version + 1

                        WHERE id = ?
                        """,

                        replacement,

                        candidate.workerRegistryId()
                )
        );

        assertFalse(
                leaseRecovery.recover(candidate)
        );

        assertOwnershipStillRunning(fixture);

        var refreshed =
                findLeaseRecoveryCandidate(fixture);

        assertFalse(
                refreshed.workerIncarnationMatches()
        );

        assertFalse(
                leaseRecovery.recover(refreshed)
        );

        assertEquals(
                replacement,

                jdbc.queryForObject(
                        """
                        SELECT instance_id

                        FROM workers

                        WHERE id = ?
                        """,

                        UUID.class,

                        candidate.workerRegistryId()
                )
        );

        assertEquals(1, activeJobs(fixture));
    }

    @Test
    void shouldRejectRecoveryWhenReservedCapacityIsMissing() {

        Fixture fixture = createClaimedFixture();

        shiftOwnershipTime(fixture, 400, 330);

        var candidate =
                findLeaseRecoveryCandidate(fixture);

        assertEquals(
                1,

                jdbc.update(
                        """
                        UPDATE workers

                        SET active_jobs = 0

                        WHERE id = ?
                        """,

                        candidate.workerRegistryId()
                )
        );

        var rejected = assertThrows(

                IllegalStateException.class,

                () -> leaseRecovery.recover(candidate)
        );

        assertEquals(
                "Expired ownership has no reserved worker capacity",

                rejected.getMessage()
        );

        assertEquals(
                "RUNNING",

                jdbc.queryForObject(
                        """
                        SELECT status

                        FROM execution_attempts

                        WHERE id = ?
                        """,

                        String.class,

                        candidate.attemptRowId()
                )
        );

        assertEquals(
                "ACTIVE",

                jdbc.queryForObject(
                        """
                        SELECT status

                        FROM execution_leases

                        WHERE id = ?
                        """,

                        String.class,

                        candidate.leaseRowId()
                )
        );

        assertEquals(1L, countAudits(fixture));

        assertEquals(1L, countOutboxEvents(fixture));
    }

    @Test
    void shouldRecoverExpiredOwnershipForPausedParentJob() {

        Fixture fixture = createClaimedFixture();

        shiftOwnershipTime(fixture, 400, 330);

        assertEquals(
                1,

                jdbc.update(
                        """
                        UPDATE jobs

                        SET status = 'PAUSED',

                            version = version + 1

                        WHERE id = ?
                        """,

                        fixture.jobId()
                )
        );

        var candidate =
                findLeaseRecoveryCandidate(fixture);

        assertTrue(
                leaseRecovery.recover(candidate)
        );

        assertRecoveredOwnership(
                fixture,

                candidate,

                "TIMED_OUT",

                "EXECUTION_TIMED_OUT"
        );

        assertEquals(
                "PAUSED",

                jdbc.queryForObject(
                        """
                        SELECT status

                        FROM jobs

                        WHERE id = ?
                        """,

                        String.class,

                        fixture.jobId()
                )
        );
    }

    private DistributedExecutionLeaseRecoveryDiscoveryService.Candidate
    findLeaseRecoveryCandidate(Fixture fixture) {

        return leaseRecoveryDiscovery.discover(100)
                .stream()
                .filter(candidate ->
                        candidate.executionRowId()
                                == fixture.executionRowId()
                )
                .findFirst()
                .orElseThrow();
    }

    private void assertOwnershipStillRunning(
            Fixture fixture
    ) {

        assertEquals(
                1L,

                jdbc.queryForObject(
                        """
                        SELECT count(*)

                        FROM execution_attempts a

                        JOIN execution_leases l
                            ON l.attempt_id = a.id

                        JOIN job_executions e
                            ON e.id = a.execution_id

                        WHERE e.id = ?

                          AND e.status = 'RUNNING'

                          AND a.status = 'RUNNING'

                          AND a.completed_at IS NULL

                          AND l.status = 'ACTIVE'

                          AND l.released_at IS NULL
                        """,

                        Long.class,

                        fixture.executionRowId()
                )
        );

        assertEquals(1, activeJobs(fixture));

        assertEquals(1L, countAttempts(fixture));

        assertEquals(1L, countLeases(fixture));

        assertEquals(1L, countAudits(fixture));

        assertEquals(1L, countOutboxEvents(fixture));
    }

    private void assertRecoveredOwnership(

            Fixture fixture,

            DistributedExecutionLeaseRecoveryDiscoveryService
                    .Candidate candidate,

            String executionStatus,

            String eventType
    ) {

        assertEquals(
                1L,

                jdbc.queryForObject(
                        """
                        SELECT count(*)

                        FROM execution_attempts a

                        JOIN execution_leases l
                            ON l.attempt_id = a.id

                        JOIN job_executions e
                            ON e.id = a.execution_id

                        WHERE e.id = ?

                          AND e.status = ?

                          AND e.version = ?

                          AND e.attempt_count = ?

                          AND e.next_retry_at IS NULL

                          AND e.result_payload IS NULL

                          AND a.id = ?

                          AND a.status = 'ABANDONED'

                          AND a.version = ?

                          AND a.completed_at >=
                              a.started_at

                          AND a.duration_ms >= 0

                          AND a.error_code =
                              'LEASE_EXPIRED'

                          AND a.result_payload IS NULL

                          AND a.fencing_token = ?

                          AND a.assignment_event_id = ?

                          AND l.id = ?

                          AND l.status = 'EXPIRED'

                          AND l.version = ?

                          AND l.release_reason =
                              'LEASE_EXPIRED'

                          AND l.released_at >=
                              l.expires_at

                          AND l.fencing_token =
                              a.fencing_token
                        """,

                        Long.class,

                        fixture.executionRowId(),

                        executionStatus,

                        candidate.executionVersion() + 1,

                        candidate.attemptNumber(),

                        candidate.attemptRowId(),

                        candidate.attemptVersion() + 1,

                        candidate.fencingToken(),

                        candidate.assignmentEventId(),

                        candidate.leaseRowId(),

                        candidate.leaseVersion() + 1
                )
        );

        assertEquals(
                !"TIMED_OUT".equals(executionStatus),

                jdbc.queryForObject(
                        """
                        SELECT completed_at IS NOT NULL

                        FROM job_executions

                        WHERE id = ?
                        """,

                        Boolean.class,

                        fixture.executionRowId()
                )
        );

        assertEquals(
                1L,

                jdbc.queryForObject(
                        """
                        SELECT count(*)

                        FROM audit_logs

                        WHERE resource_type = 'EXECUTION'
                          AND resource_id = ?
                          AND action = ?

                          AND actor_identifier =
                              'taskmesh-distributed-recovery'
                        """,

                        Long.class,

                        fixture.executionId().toString(),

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

                        fixture.executionId().toString(),

                        eventType
                )
        );

        assertEquals(
                "CLAIMED",

                AssignmentIntentTestFixtures.status(
                        jdbc,

                        candidate.assignmentEventId()
                )
        );

        assertEquals(0, activeJobs(fixture));

        assertEquals(1L, countAttempts(fixture));

        assertEquals(1L, countLeases(fixture));

        assertEquals(1L, countAudits(fixture));

        assertEquals(1L, countOutboxEvents(fixture));

        assertRecoveryLifecycleTotals(fixture);

        assertTrue(
                grants.findGrant(
                        fixture.request()
                ).isEmpty()
        );
    }


    private void assertRecoveryLifecycleTotals(
            Fixture fixture
    ) {

        assertEquals(
                2L,

                jdbc.queryForObject(
                        """
                        SELECT count(*)

                        FROM audit_logs

                        WHERE resource_type = 'EXECUTION'
                          AND resource_id = ?

                          AND action IN (
                              'EXECUTION_STARTED',
                              'EXECUTION_TIMED_OUT',
                              'EXECUTION_DEAD_LETTERED',
                              'EXECUTION_CANCELLED'
                          )
                        """,

                        Long.class,

                        fixture.executionId().toString()
                )
        );

        assertEquals(
                2L,

                jdbc.queryForObject(
                        """
                        SELECT count(*)

                        FROM outbox_events

                        WHERE aggregate_type = 'EXECUTION'
                          AND aggregate_id = ?

                          AND event_type IN (
                              'EXECUTION_STARTED',
                              'EXECUTION_TIMED_OUT',
                              'EXECUTION_DEAD_LETTERED',
                              'EXECUTION_CANCELLED'
                          )
                        """,

                        Long.class,

                        fixture.executionId().toString()
                )
        );
    }


    @Test
    void shouldDiscoverExactDurablePendingWorkerResult() {

        Fixture fixture = createClaimedFixture();

        UUID reportId = receiveDiscoveryResult(fixture);

        var page = resultDiscovery.discover(100, null);

        assertEquals(1, page.candidates().size());

        assertFalse(page.hasMore());

        assertTrue(page.nextCursor().isEmpty());

        var candidate = page.candidates().getFirst();

        assertEquals(
                reportId,
                candidate.reportId()
        );

        assertEquals(
                fixture.request().assignmentEventId(),
                candidate.assignmentEventId()
        );

        assertEquals(
                fixture.executionRowId(),
                candidate.executionRowId()
        );

        assertEquals(
                fixture.executionId(),
                candidate.executionId()
        );

        assertEquals(
                fixture.jobId(),
                candidate.jobId()
        );

        assertEquals(
                fixture.workerRegistryId(),
                candidate.workerRegistryId()
        );

        assertEquals(
                fixture.request().workerInstanceId(),
                candidate.workerInstanceId()
        );

        assertEquals(1, candidate.reportVersion());

        assertEquals(1L, candidate.fencingToken());

        assertEquals(1L, candidate.executionVersion());

        assertEquals(0L, candidate.receiptVersion());

        assertEquals("FAILED", candidate.reportedStatus());

        assertFalse(
                candidate.finishedAt().isBefore(
                        candidate.startedAt()
                )
        );

        assertEquals(
                1L,

                jdbc.queryForObject(
                        """
                        SELECT count(*)

                        FROM worker_result_inbox

                        WHERE report_id = ?

                          AND attempt_id = ?

                          AND status = 'PENDING'

                          AND processed_at IS NULL

                          AND rejection_reason IS NULL
                        """,

                        Long.class,

                        reportId,

                        candidate.attemptRowId()
                )
        );

        assertOwnershipStillRunning(fixture);
    }

    @Test
    void shouldReturnEmptyResultPageWhenNoReceiptsExist() {

        createClaimedFixture();

        var page = resultDiscovery.discover(100, null);

        assertTrue(page.candidates().isEmpty());

        assertFalse(page.hasMore());

        assertTrue(page.nextCursor().isEmpty());
    }

    @Test
    void shouldExcludeAppliedAndRejectedResultReceipts() {

        Fixture pending = createClaimedFixture();

        Fixture applied = createClaimedFixture();

        Fixture rejected = createClaimedFixture();

        UUID pendingId = receiveDiscoveryResult(pending);

        UUID appliedId = receiveDiscoveryResult(applied);

        UUID rejectedId = receiveDiscoveryResult(rejected);

        markDiscoveryResultProcessed(
                appliedId,
                "APPLIED",
                null
        );

        markDiscoveryResultProcessed(
                rejectedId,
                "REJECTED",
                "CONTROLLED_TEST_REJECTION"
        );

        var page = resultDiscovery.discover(100, null);

        assertEquals(1, page.candidates().size());

        assertEquals(
                pendingId,
                page.candidates().getFirst().reportId()
        );

        assertFalse(page.hasMore());

        assertEquals(
                "APPLIED",
                discoveryReceiptStatus(appliedId)
        );

        assertEquals(
                "REJECTED",
                discoveryReceiptStatus(rejectedId)
        );
    }

    @Test
    void shouldPaginatePendingResultsWithoutDuplicates() {

        Fixture first = createClaimedFixture();

        Fixture second = createClaimedFixture();

        Fixture third = createClaimedFixture();

        UUID firstId = receiveDiscoveryResult(first);

        UUID secondId = receiveDiscoveryResult(second);

        UUID thirdId = receiveDiscoveryResult(third);

        /*
         * Deterministic fixture ordering independent
         * of transaction timestamp precision.
         */

        jdbc.update(
                """
                UPDATE worker_result_inbox

                SET received_at =
                    received_at - interval '20 seconds'

                WHERE report_id = ?
                """,

                firstId
        );

        jdbc.update(
                """
                UPDATE worker_result_inbox

                SET received_at =
                    received_at - interval '10 seconds'

                WHERE report_id = ?
                """,

                secondId
        );

        var firstPage = resultDiscovery.discover(1, null);

        assertEquals(1, firstPage.candidates().size());

        assertEquals(
                firstId,
                firstPage.candidates().getFirst().reportId()
        );

        assertTrue(firstPage.hasMore());

        var secondPage = resultDiscovery.discover(
                1,
                firstPage.nextCursor().orElseThrow()
        );

        assertEquals(1, secondPage.candidates().size());

        assertEquals(
                secondId,
                secondPage.candidates().getFirst().reportId()
        );

        assertTrue(secondPage.hasMore());

        var thirdPage = resultDiscovery.discover(
                1,
                secondPage.nextCursor().orElseThrow()
        );

        assertEquals(1, thirdPage.candidates().size());

        assertEquals(
                thirdId,
                thirdPage.candidates().getFirst().reportId()
        );

        assertFalse(thirdPage.hasMore());

        var complete = resultDiscovery.discover(100, null);

        assertEquals(
                java.util.List.of(
                        firstId,
                        secondId,
                        thirdId
                ),

                complete.candidates()
                        .stream()
                        .map(candidate -> candidate.reportId())
                        .toList()
        );
    }

    @Test
    void shouldDiscoverPendingResultAfterLeaseExpires() {

        Fixture fixture = createClaimedFixture();

        UUID reportId = receiveDiscoveryResult(fixture);

        /*
         * The receipt was accepted while ownership
         * was valid. Its lease subsequently expires.
         *
         * This fixture changes only the lease deadline,
         * preserving the recorded result timestamps.
         */

        assertEquals(
                1,

                jdbc.update(
                        """
                        UPDATE execution_leases

                        SET acquired_at =
                                clock_timestamp()
                                - interval '400 seconds',

                            renewed_at =
                                clock_timestamp()
                                - interval '400 seconds',

                            expires_at =
                                clock_timestamp()
                                - interval '60 seconds',

                            version = version + 1

                        WHERE execution_id = ?
                        """,

                        fixture.executionRowId()
                )
        );

        var page = resultDiscovery.discover(100, null);

        assertEquals(1, page.candidates().size());

        assertEquals(
                reportId,
                page.candidates().getFirst().reportId()
        );

        assertEquals(
                "PENDING",
                discoveryReceiptStatus(reportId)
        );

        assertEquals(1, activeJobs(fixture));

        assertTrue(
                leaseRecoveryDiscovery.discover(100)
                        .isEmpty()
        );
    }

    @Test
    void shouldRejectInvalidResultDiscoveryParameters() {

        assertThrows(
                IllegalArgumentException.class,

                () -> resultDiscovery.discover(0, null)
        );

        assertThrows(
                IllegalArgumentException.class,

                () -> resultDiscovery.discover(-1, null)
        );

        assertThrows(
                IllegalArgumentException.class,

                () -> resultDiscovery.discover(101, null)
        );

        assertThrows(
                IllegalArgumentException.class,

                () -> resultDiscovery.discover(
                        Integer.MAX_VALUE,
                        null
                )
        );

        assertThrows(
                IllegalArgumentException.class,

                () -> new DistributedWorkerResultDiscoveryService
                        .Cursor(
                                OffsetDateTime.now(),
                                new UUID(0L, 0L)
                        )
        );
    }

    private UUID receiveDiscoveryResult(
            Fixture fixture
    ) {

        var report = bindingTestReport(fixture);

        assertEquals(
                WorkerResultReceiptService
                        .Disposition.DURABLY_RECEIVED,

                resultReceipts.receive(
                        fixture.request().workerId(),
                        report
                )
        );

        return report.reportId();
    }

    private void markDiscoveryResultProcessed(
            UUID reportId,
            String status,
            String rejectionReason
    ) {

        /*
         * Synthetic disposition fixture.
         * The real application coordinator is not
         * implemented in this substage.
         */

        assertEquals(
                1,

                jdbc.update(
                        """
                        WITH stamp AS MATERIALIZED (
                            SELECT clock_timestamp() AS ts
                        )

                        UPDATE worker_result_inbox r

                        SET status = ?,

                            processed_at = stamp.ts,

                            rejection_reason = ?,

                            updated_at = GREATEST(
                                r.updated_at,
                                stamp.ts
                            ),

                            version = r.version + 1

                        FROM stamp

                        WHERE r.report_id = ?
                          AND r.status = 'PENDING'
                        """,

                        status,
                        rejectionReason,
                        reportId
                )
        );
    }

    private String discoveryReceiptStatus(
            UUID reportId
    ) {

        return jdbc.queryForObject(
                """
                SELECT status

                FROM worker_result_inbox

                WHERE report_id = ?
                """,

                String.class,

                reportId
        );
    }


    @Test
    void shouldAuthorizeExactDurableWorkerResult() {

        Fixture fixture = createClaimedFixture();

        UUID reportId = receiveDiscoveryResult(fixture);

        var candidate = findResultCandidate(reportId);

        var authorized = resultAuthorization
                .authorize(candidate)
                .orElseThrow();

        assertEquals(candidate, authorized.receipt());

        assertEquals(
                "RUNNING",
                authorized.currentExecutionStatus()
        );

        assertEquals(
                1L,
                authorized.currentExecutionVersion()
        );

        assertEquals(
                "SIMULATION",
                authorized.jobType()
        );

        assertEquals(
                1,
                authorized.attemptNumber()
        );

        assertNotNull(authorized.attemptId());

        assertNotNull(authorized.leaseId());

        assertNotNull(authorized.leaseExpiresAt());

        assertEquals(
                "PERMANENT_FAILURE",
                authorized.errorCode()
        );

        assertNotNull(authorized.errorMessage());

        assertNull(authorized.resultPayloadJson());

        assertFalse(authorized.successful());

        assertFalse(
                authorized.cancellationRequested()
        );

        assertEquals(
                "PENDING",
                discoveryReceiptStatus(reportId)
        );

        assertOwnershipStillRunning(fixture);
    }

    @Test
    void shouldRejectStaleResultReceiptVersion() {

        Fixture fixture = createClaimedFixture();

        UUID reportId = receiveDiscoveryResult(fixture);

        var stale = findResultCandidate(reportId);

        assertEquals(
                1,

                jdbc.update(
                        """
                        UPDATE worker_result_inbox

                        SET version = version + 1

                        WHERE report_id = ?
                        """,

                        reportId
                )
        );

        assertTrue(
                resultAuthorization.authorize(stale)
                        .isEmpty()
        );

        var refreshed = findResultCandidate(reportId);

        assertEquals(
                stale.receiptVersion() + 1,
                refreshed.receiptVersion()
        );

        assertTrue(
                resultAuthorization.authorize(refreshed)
                        .isPresent()
        );

        assertOwnershipStillRunning(fixture);
    }

    @Test
    void shouldRejectAuthorizationOfAlreadyProcessedResult() {

        Fixture fixture = createClaimedFixture();

        UUID reportId = receiveDiscoveryResult(fixture);

        var candidate = findResultCandidate(reportId);

        markDiscoveryResultProcessed(
                reportId,
                "APPLIED",
                null
        );

        assertTrue(
                resultAuthorization.authorize(candidate)
                        .isEmpty()
        );

        assertEquals(
                "APPLIED",
                discoveryReceiptStatus(reportId)
        );

        assertOwnershipStillRunning(fixture);
    }

    @Test
    void shouldAuthorizeDurableResultAfterLeaseExpiration() {

        Fixture fixture = createClaimedFixture();

        /*
         * Establish an earlier but currently valid
         * ownership generation before accepting
         * the durable result.
         */
        shiftOwnershipTime(
                fixture,
                60,
                330
        );

        UUID reportId = receiveDiscoveryResult(fixture);

        var candidate = findResultCandidate(reportId);

        /*
         * Controlled expiration fixture.
         *
         * Preserve acquisition and attempt timestamps.
         * Only the lease deadline is changed.
         */
        assertEquals(
                1,

                jdbc.update(
                        """
                        UPDATE execution_leases

                        SET expires_at =
                                acquired_at
                                + interval '30 seconds',

                            version = version + 1

                        WHERE execution_id = ?
                        """,

                        fixture.executionRowId()
                )
        );

        assertEquals(
                Boolean.TRUE,

                jdbc.queryForObject(
                        """
                        SELECT expires_at <= clock_timestamp()

                        FROM execution_leases

                        WHERE execution_id = ?
                        """,

                        Boolean.class,

                        fixture.executionRowId()
                )
        );

        var authorized = resultAuthorization
                .authorize(candidate)
                .orElseThrow();

        assertEquals(
                reportId,
                authorized.receipt().reportId()
        );

        assertEquals(
                "PENDING",
                discoveryReceiptStatus(reportId)
        );

        assertTrue(
                leaseRecoveryDiscovery.discover(100)
                        .isEmpty()
        );

        assertOwnershipStillRunning(fixture);
    }

    @Test
    void shouldAuthorizeCancellationRequestedAfterResultReceipt() {

        Fixture fixture = createClaimedFixture();

        UUID reportId = receiveDiscoveryResult(fixture);

        var candidate = findResultCandidate(reportId);

        assertEquals(
                1,

                jdbc.update(
                        """
                        UPDATE job_executions

                        SET status = 'CANCEL_REQUESTED',

                            cancellation_requested_at =
                                clock_timestamp(),

                            version = version + 1

                        WHERE id = ?
                        """,

                        fixture.executionRowId()
                )
        );

        var authorized = resultAuthorization
                .authorize(candidate)
                .orElseThrow();

        assertTrue(
                authorized.cancellationRequested()
        );

        assertEquals(
                "CANCEL_REQUESTED",
                authorized.currentExecutionStatus()
        );

        assertEquals(
                candidate.executionVersion() + 1,

                authorized.currentExecutionVersion()
        );

        assertEquals(
                "PENDING",
                discoveryReceiptStatus(reportId)
        );

        assertEquals(1, activeJobs(fixture));

        assertEquals(1L, countAttempts(fixture));

        assertEquals(1L, countLeases(fixture));

        assertEquals(1L, countAudits(fixture));

        assertEquals(1L, countOutboxEvents(fixture));
    }

    @Test
    void shouldRejectResultAuthorizationForRetiredWorker() {

        Fixture fixture = createClaimedFixture();

        UUID reportId = receiveDiscoveryResult(fixture);

        var candidate = findResultCandidate(reportId);

        UUID replacement = UUID.randomUUID();

        assertEquals(
                1,

                jdbc.update(
                        """
                        UPDATE workers

                        SET instance_id = ?,

                            version = version + 1

                        WHERE id = ?
                        """,

                        replacement,

                        fixture.workerRegistryId()
                )
        );

        assertTrue(
                resultAuthorization.authorize(candidate)
                        .isEmpty()
        );

        assertEquals(
                "PENDING",
                discoveryReceiptStatus(reportId)
        );

        assertOwnershipStillRunning(fixture);
    }

    @Test
    void shouldRejectUnexpectedRunningExecutionVersion() {

        Fixture fixture = createClaimedFixture();

        UUID reportId = receiveDiscoveryResult(fixture);

        var candidate = findResultCandidate(reportId);

        assertEquals(
                1,

                jdbc.update(
                        """
                        UPDATE job_executions

                        SET version = version + 1

                        WHERE id = ?
                        """,

                        fixture.executionRowId()
                )
        );

        assertTrue(
                resultAuthorization.authorize(candidate)
                        .isEmpty()
        );

        assertEquals(
                "PENDING",
                discoveryReceiptStatus(reportId)
        );

        assertOwnershipStillRunning(fixture);
    }

    @Test
    void shouldRejectResultWithoutClaimedAssignmentAuthorization() {

        Fixture fixture = createClaimedFixture();

        UUID reportId = receiveDiscoveryResult(fixture);

        var candidate = findResultCandidate(reportId);

        /*
         * Synthetic inconsistent durable fixture.
         * A result must not be applied without
         * the corresponding CLAIMED authorization.
         */
        assertEquals(
                1,

                jdbc.update(
                        """
                        UPDATE execution_assignment_intents

                        SET status = 'OPEN',

                            closed_at = NULL,

                            close_reason = NULL,

                            version = version + 1

                        WHERE event_id = ?
                        """,

                        candidate.assignmentEventId()
                )
        );

        assertTrue(
                resultAuthorization.authorize(candidate)
                        .isEmpty()
        );

        assertEquals(
                "PENDING",
                discoveryReceiptStatus(reportId)
        );

        assertOwnershipStillRunning(fixture);
    }

    @Test
    void shouldRejectResultAuthorizationWithoutReservedCapacity() {

        Fixture fixture = createClaimedFixture();

        UUID reportId = receiveDiscoveryResult(fixture);

        var candidate = findResultCandidate(reportId);

        assertEquals(
                1,

                jdbc.update(
                        """
                        UPDATE workers

                        SET active_jobs = 0

                        WHERE id = ?
                        """,

                        fixture.workerRegistryId()
                )
        );

        assertTrue(
                resultAuthorization.authorize(candidate)
                        .isEmpty()
        );

        assertEquals(
                "PENDING",
                discoveryReceiptStatus(reportId)
        );

        assertEquals(0, activeJobs(fixture));

        assertEquals(1L, countAttempts(fixture));

        assertEquals(1L, countLeases(fixture));

        assertEquals(1L, countAudits(fixture));

        assertEquals(1L, countOutboxEvents(fixture));
    }

    @Test
    void shouldAuthorizeAcceptedResultForOfflineWorkerAndPausedJob() {

        Fixture fixture = createClaimedFixture();

        UUID reportId = receiveDiscoveryResult(fixture);

        var candidate = findResultCandidate(reportId);

        assertEquals(
                1,

                jdbc.update(
                        """
                        UPDATE workers

                        SET status = 'OFFLINE',

                            version = version + 1

                        WHERE id = ?
                        """,

                        fixture.workerRegistryId()
                )
        );

        assertEquals(
                1,

                jdbc.update(
                        """
                        UPDATE jobs

                        SET status = 'PAUSED',

                            version = version + 1

                        WHERE id = ?
                        """,

                        fixture.jobId()
                )
        );

        assertTrue(
                resultAuthorization.authorize(candidate)
                        .isPresent()
        );

        assertEquals(
                "PENDING",
                discoveryReceiptStatus(reportId)
        );

        assertOwnershipStillRunning(fixture);
    }

    private DistributedWorkerResultDiscoveryService.Candidate
    findResultCandidate(UUID reportId) {

        return resultDiscovery.discover(100, null)
                .candidates()
                .stream()
                .filter(candidate ->
                        candidate.reportId()
                                .equals(reportId)
                )
                .findFirst()
                .orElseThrow();
    }


    @Test
    void shouldAtomicallyApplySuccessfulWorkerResult() {

        Fixture fixture = createClaimedFixture();

        var report = receiveSuccessfulWorkerResult(fixture);

        var candidate =
                findResultCandidate(report.reportId());

        assertTrue(
                resultApplication.apply(candidate)
        );

        assertSuccessfullyApplied(
                fixture,
                candidate
        );

        assertTrue(
                resultDiscovery.discover(100, null)
                        .candidates().isEmpty()
        );

        assertTrue(
                leaseRecoveryDiscovery.discover(100)
                        .isEmpty()
        );

        assertTrue(
                grants.findGrant(fixture.request())
                        .isEmpty()
        );

        assertFalse(isDiscoverable(fixture));
    }

    @Test
    void shouldNeverApplySuccessfulResultTwice() {

        Fixture fixture = createClaimedFixture();

        var report = receiveSuccessfulWorkerResult(fixture);

        var candidate =
                findResultCandidate(report.reportId());

        assertTrue(
                resultApplication.apply(candidate)
        );

        assertSuccessfullyApplied(fixture, candidate);

        assertFalse(
                resultApplication.apply(candidate)
        );

        assertFalse(
                resultApplication.apply(candidate)
        );

        assertSuccessfullyApplied(fixture, candidate);

        // Worker retransmission must still resolve
        // against the original durable receipt.

        assertEquals(
                WorkerResultReceiptService
                        .Disposition.DURABLE_DUPLICATE,

                resultReceipts.receive(
                        fixture.request().workerId(),
                        report
                )
        );

        assertSuccessfullyApplied(fixture, candidate);
    }

    @Test
    void shouldApplyAcceptedSuccessfulResultAfterLeaseExpiration() {

        Fixture fixture = createClaimedFixture();

        shiftOwnershipTime(fixture, 60, 330);

        var report =
                receiveSuccessfulWorkerResult(fixture);

        var candidate =
                findResultCandidate(report.reportId());

        /*
         * Controlled lease-expiration fixture.
         *
         * The result was durably accepted while
         * the original lease remained valid.
         */
        assertEquals(
                1,

                jdbc.update(
                        """
                        UPDATE execution_leases

                        SET expires_at =
                            acquired_at
                            + interval '30 seconds',

                            version = version + 1

                        WHERE execution_id = ?
                        """,

                        fixture.executionRowId()
                )
        );

        assertTrue(
                Boolean.TRUE.equals(
                        jdbc.queryForObject(
                                """
                                SELECT expires_at <=
                                       clock_timestamp()

                                FROM execution_leases

                                WHERE execution_id = ?
                                """,

                                Boolean.class,

                                fixture.executionRowId()
                        )
                )
        );

        assertTrue(
                leaseRecoveryDiscovery.discover(100)
                        .isEmpty()
        );

        assertTrue(
                resultApplication.apply(candidate)
        );

        assertSuccessfullyApplied(fixture, candidate);
    }

    @Test
    void shouldDeadLetterPermanentWorkerFailure() {

        Fixture fixture = createClaimedFixture();

        UUID reportId = receiveDiscoveryResult(fixture);

        var candidate = findResultCandidate(reportId);

        assertTrue(
                resultApplication.apply(candidate)
        );

        assertNonSuccessfulResultApplied(
                fixture,
                candidate,
                "FAILED",
                "DEAD_LETTER",
                "PERMANENT_FAILURE",
                "EXECUTION_DEAD_LETTERED",
                1L
        );

        assertFalse(
                resultApplication.apply(candidate)
        );

        assertNonSuccessfulResultApplied(
                fixture,
                candidate,
                "FAILED",
                "DEAD_LETTER",
                "PERMANENT_FAILURE",
                "EXECUTION_DEAD_LETTERED",
                1L
        );
    }

    @Test
    void shouldApplyCancellationInsteadOfPendingSuccessfulResult() {

        Fixture fixture = createClaimedFixture();

        var report =
                receiveSuccessfulWorkerResult(fixture);

        var candidate =
                findResultCandidate(report.reportId());

        requestResultCancellation(fixture);

        assertTrue(
                resultApplication.apply(candidate)
        );

        assertNonSuccessfulResultApplied(
                fixture,
                candidate,
                "CANCELLED",
                "CANCELLED",
                "CANCELLED",
                "EXECUTION_CANCELLED",
                2L
        );

        // Original success report and JSON payload
        // must remain intact in the durable inbox.

        assertEquals(
                1L,

                jdbc.queryForObject(
                        """
                        SELECT count(*)

                        FROM worker_result_inbox

                        WHERE report_id = ?

                          AND reported_status = 'SUCCEEDED'

                          AND result_payload IS NOT NULL

                          AND error_code IS NULL

                          AND status = 'APPLIED'
                        """,

                        Long.class,

                        report.reportId()
                )
        );

        assertEquals(
                WorkerResultReceiptService
                        .Disposition.DURABLE_DUPLICATE,

                resultReceipts.receive(
                        fixture.request().workerId(),
                        report
                )
        );
    }

    @Test
    void shouldRejectStaleSuccessfulResultApplicationCandidate() {

        Fixture fixture = createClaimedFixture();

        var report =
                receiveSuccessfulWorkerResult(fixture);

        var stale =
                findResultCandidate(report.reportId());

        assertEquals(
                1,

                jdbc.update(
                        """
                        UPDATE worker_result_inbox

                        SET version = version + 1

                        WHERE report_id = ?
                        """,

                        report.reportId()
                )
        );

        assertFalse(
                resultApplication.apply(stale)
        );

        assertOwnershipStillRunning(fixture);

        assertEquals(
                "PENDING",

                discoveryReceiptStatus(report.reportId())
        );

        var refreshed =
                findResultCandidate(report.reportId());

        assertTrue(
                resultApplication.apply(refreshed)
        );

        assertSuccessfullyApplied(
                fixture,
                refreshed
        );
    }

    @Test
    void shouldApplyAcceptedSuccessfulResultForOfflineWorkerAndPausedJob() {

        Fixture fixture = createClaimedFixture();

        var report =
                receiveSuccessfulWorkerResult(fixture);

        var candidate =
                findResultCandidate(report.reportId());

        jdbc.update(
                """
                UPDATE workers

                SET status = 'OFFLINE',

                    version = version + 1

                WHERE id = ?
                """,

                fixture.workerRegistryId()
        );

        jdbc.update(
                """
                UPDATE jobs

                SET status = 'PAUSED',

                    version = version + 1

                WHERE id = ?
                """,

                fixture.jobId()
        );

        assertTrue(
                resultApplication.apply(candidate)
        );

        assertSuccessfullyApplied(fixture, candidate);

        assertEquals(
                "OFFLINE",

                jdbc.queryForObject(
                        """
                        SELECT status FROM workers
                        WHERE id = ?
                        """,

                        String.class,

                        fixture.workerRegistryId()
                )
        );

        assertEquals(
                "PAUSED",

                jdbc.queryForObject(
                        """
                        SELECT status FROM jobs
                        WHERE id = ?
                        """,

                        String.class,

                        fixture.jobId()
                )
        );
    }

    @Test
    void shouldDeferSuccessfulResultWithInvalidCompletionTime() {

        Fixture fixture = createClaimedFixture();

        var report =
                receiveSuccessfulWorkerResult(fixture);

        /*
         * Synthetic anomalous receipt:
         * completion exceeds the execution budget.
         */

        assertEquals(
                1,

                jdbc.update(
                        """
                        UPDATE worker_result_inbox

                        SET finished_at =
                                started_at
                                + interval '301 seconds',

                            version = version + 1

                        WHERE report_id = ?
                        """,

                        report.reportId()
                )
        );

        var candidate =
                findResultCandidate(report.reportId());

        assertFalse(
                resultApplication.apply(candidate)
        );

        assertEquals(
                "PENDING",

                discoveryReceiptStatus(report.reportId())
        );

        assertOwnershipStillRunning(fixture);
    }

    private com.taskmesh.common.execution.WorkerExecutionResult
    receiveSuccessfulWorkerResult(Fixture fixture) {

        var grant = grants.findGrant(
                fixture.request()
        ).orElseThrow();

        var output =
                com.taskmesh.common.execution.JobHandlerResult
                        .success(
                                Map.of(
                                        "status",
                                        "completed",

                                        "processedRecords",
                                        42,

                                        "details",
                                        Map.of(
                                                "successful",
                                                true,

                                                "durationMs",
                                                500
                                        )
                                )
                        );

        var outcome =
                com.taskmesh.common.execution.HandlerExecutionOutcome
                        .success(output);

        var report =
                com.taskmesh.common.execution.WorkerExecutionResult
                        .fromGrant(
                                UUID.randomUUID(),
                                grant,
                                grant.startedAt(),
                                outcome
                        );

        assertEquals(
                WorkerResultReceiptService
                        .Disposition.DURABLY_RECEIVED,

                resultReceipts.receive(
                        fixture.request().workerId(),
                        report
                )
        );

        return report;
    }

    private void assertSuccessfullyApplied(

            Fixture fixture,

            DistributedWorkerResultDiscoveryService.Candidate
                    candidate
    ) {

        /*
         * Verify the complete durable state as
         * one relational ownership invariant.
         */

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

                          AND r.processed_at >= r.received_at

                          AND r.rejection_reason IS NULL

                          AND r.reported_status = 'SUCCEEDED'

                          AND r.result_payload IS NOT NULL

                          AND a.status = 'SUCCEEDED'

                          AND a.completed_at = r.finished_at

                          AND a.duration_ms >= 0

                          AND a.error_code IS NULL

                          AND a.error_message IS NULL

                          AND a.result_payload =
                              r.result_payload

                          AND a.assignment_event_id =
                              r.assignment_event_id

                          AND a.fencing_token =
                              r.fencing_token

                          AND l.status = 'RELEASED'

                          AND l.release_reason =
                              'ATTEMPT_COMPLETED'

                          AND l.released_at IS NOT NULL

                          AND l.fencing_token =
                              a.fencing_token

                          AND e.status = 'SUCCEEDED'

                          AND e.version = ?

                          AND e.completed_at =
                              r.finished_at

                          AND e.result_payload =
                              r.result_payload

                          AND e.error_message IS NULL

                          AND e.next_retry_at IS NULL

                          AND e.attempt_count = 1
                        """,

                        Long.class,

                        candidate.reportId(),

                        candidate.receiptVersion() + 1,

                        candidate.executionVersion() + 1
                )
        );

        assertEquals(0, activeJobs(fixture));

        assertEquals(1L, countAttempts(fixture));

        assertEquals(1L, countLeases(fixture));

        assertEquals(1L, countAudits(fixture));

        assertEquals(1L, countOutboxEvents(fixture));

        assertEquals(
                1L,

                jdbc.queryForObject(
                        """
                        SELECT count(*)

                        FROM audit_logs

                        WHERE resource_type = 'EXECUTION'

                          AND resource_id = ?

                          AND action = 'EXECUTION_SUCCEEDED'

                          AND actor_identifier =
                              'taskmesh-distributed-result-applier'

                          AND metadata ->> 'reportId' = ?
                        """,

                        Long.class,

                        fixture.executionId().toString(),

                        candidate.reportId().toString()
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

                          AND event_type =
                              'EXECUTION_SUCCEEDED'

                          AND status = 'PENDING'
                        """,

                        Long.class,

                        fixture.executionId().toString()
                )
        );

        assertEquals(
                "CLAIMED",

                AssignmentIntentTestFixtures.status(
                        jdbc,
                        candidate.assignmentEventId()
                )
        );

        assertEquals(
                "PENDING",

                jdbc.queryForObject(
                        """
                        SELECT status

                        FROM worker_assignment_inbox

                        WHERE event_id = ?
                        """,

                        String.class,

                        candidate.assignmentEventId()
                )
        );
    }


    @Test
    void shouldApplyRetryableTransientWorkerFailure() {

        Fixture fixture = createClaimedFixture();

        var candidate = receiveFailureCandidate(
                fixture,
                "TRANSIENT_FAILURE"
        );

        assertTrue(
                resultApplication.apply(candidate)
        );

        assertNonSuccessfulResultApplied(
                fixture,
                candidate,
                "FAILED",
                "FAILED",
                "TRANSIENT_FAILURE",
                "EXECUTION_FAILED",
                1L
        );

        assertFalse(isDiscoverable(fixture));
    }

    @Test
    void shouldApplyRetryableWorkerTimeout() {

        Fixture fixture = createClaimedFixture();

        var candidate = receiveFailureCandidate(
                fixture,
                "TIMED_OUT"
        );

        assertTrue(
                resultApplication.apply(candidate)
        );

        assertNonSuccessfulResultApplied(
                fixture,
                candidate,
                "TIMED_OUT",
                "TIMED_OUT",
                "TIMED_OUT",
                "EXECUTION_TIMED_OUT",
                1L
        );

        assertFalse(isDiscoverable(fixture));
    }

    @Test
    void shouldDeadLetterTransientFailureWhenRetriesAreExhausted() {

        Fixture fixture = createClaimedFixture();

        exhaustResultRetryBudget(fixture);

        var candidate = receiveFailureCandidate(
                fixture,
                "TRANSIENT_FAILURE"
        );

        assertTrue(
                resultApplication.apply(candidate)
        );

        assertNonSuccessfulResultApplied(
                fixture,
                candidate,
                "FAILED",
                "DEAD_LETTER",
                "TRANSIENT_FAILURE",
                "EXECUTION_DEAD_LETTERED",
                1L
        );
    }

    @Test
    void shouldDeadLetterTimeoutWhenRetriesAreExhausted() {

        Fixture fixture = createClaimedFixture();

        exhaustResultRetryBudget(fixture);

        var candidate = receiveFailureCandidate(
                fixture,
                "TIMED_OUT"
        );

        assertTrue(
                resultApplication.apply(candidate)
        );

        assertNonSuccessfulResultApplied(
                fixture,
                candidate,
                "TIMED_OUT",
                "DEAD_LETTER",
                "TIMED_OUT",
                "EXECUTION_DEAD_LETTERED",
                1L
        );
    }

    @Test
    void shouldApplyWorkerReportedCancellation() {

        Fixture fixture = createClaimedFixture();

        var candidate = receiveFailureCandidate(
                fixture,
                "CANCELLED"
        );

        assertTrue(
                resultApplication.apply(candidate)
        );

        assertNonSuccessfulResultApplied(
                fixture,
                candidate,
                "CANCELLED",
                "CANCELLED",
                "CANCELLED",
                "EXECUTION_CANCELLED",
                1L
        );
    }

    @Test
    void shouldPrioritizeCancellationOverPendingFailureResult() {

        Fixture fixture = createClaimedFixture();

        var candidate = receiveFailureCandidate(
                fixture,
                "TRANSIENT_FAILURE"
        );

        requestResultCancellation(fixture);

        assertTrue(
                resultApplication.apply(candidate)
        );

        assertNonSuccessfulResultApplied(
                fixture,
                candidate,
                "CANCELLED",
                "CANCELLED",
                "CANCELLED",
                "EXECUTION_CANCELLED",
                2L
        );

        assertEquals(
                1L,

                jdbc.queryForObject(
                        """
                        SELECT count(*)

                        FROM worker_result_inbox

                        WHERE report_id = ?

                          AND reported_status = 'FAILED'

                          AND error_code =
                              'TRANSIENT_FAILURE'

                          AND status = 'APPLIED'
                        """,

                        Long.class,

                        candidate.reportId()
                )
        );
    }

    @Test
    void shouldDeadLetterInvalidWorkerPayload() {

        Fixture fixture = createClaimedFixture();

        var candidate = receiveFailureCandidate(
                fixture,
                "INVALID_PAYLOAD"
        );

        assertTrue(
                resultApplication.apply(candidate)
        );

        assertNonSuccessfulResultApplied(
                fixture,
                candidate,
                "FAILED",
                "DEAD_LETTER",
                "INVALID_PAYLOAD",
                "EXECUTION_DEAD_LETTERED",
                1L
        );
    }

    @Test
    void shouldDeadLetterUnavailableWorkerHandler() {

        Fixture fixture = createClaimedFixture();

        var candidate = receiveFailureCandidate(
                fixture,
                "HANDLER_NOT_FOUND"
        );

        assertTrue(
                resultApplication.apply(candidate)
        );

        assertNonSuccessfulResultApplied(
                fixture,
                candidate,
                "FAILED",
                "DEAD_LETTER",
                "HANDLER_NOT_FOUND",
                "EXECUTION_DEAD_LETTERED",
                1L
        );
    }

    private DistributedWorkerResultDiscoveryService.Candidate
    receiveFailureCandidate(
            Fixture fixture,
            String errorCode
    ) {

        var grant = grants.findGrant(
                fixture.request()
        ).orElseThrow();

        var code =
                com.taskmesh.common.execution
                        .JobHandlerException.Code
                        .valueOf(errorCode);

        var outcome =
                com.taskmesh.common.execution
                        .HandlerExecutionOutcome.failure(
                                code,
                                "Controlled worker outcome test"
                        );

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
                        fixture.request().workerId(),
                        report
                )
        );

        return findResultCandidate(
                report.reportId()
        );
    }

    private void exhaustResultRetryBudget(
            Fixture fixture
    ) {

        assertEquals(
                1,

                jdbc.update(
                        """
                        UPDATE job_executions

                        SET max_retries = 0

                        WHERE id = ?
                        """,

                        fixture.executionRowId()
                )
        );
    }

    private void requestResultCancellation(
            Fixture fixture
    ) {

        assertEquals(
                1,

                jdbc.update(
                        """
                        UPDATE job_executions

                        SET status = 'CANCEL_REQUESTED',

                            cancellation_requested_at =
                                clock_timestamp(),

                            version = version + 1

                        WHERE id = ?

                          AND status = 'RUNNING'
                        """,

                        fixture.executionRowId()
                )
        );
    }

    private void assertNonSuccessfulResultApplied(

            Fixture fixture,

            DistributedWorkerResultDiscoveryService.Candidate
                    candidate,

            String attemptStatus,

            String executionStatus,

            String errorCode,

            String eventType,

            long executionVersionIncrement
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

                          AND r.reported_status = ?

                          AND r.processed_at >=
                              r.received_at

                          AND r.rejection_reason IS NULL

                          AND a.status = ?

                          AND a.error_code = ?

                          AND a.error_message IS NOT NULL

                          AND a.result_payload IS NULL

                          AND a.completed_at >= a.started_at

                          AND a.duration_ms >= 0

                          AND a.assignment_event_id =
                              r.assignment_event_id

                          AND a.fencing_token =
                              r.fencing_token

                          AND l.status = 'RELEASED'

                          AND l.release_reason =
                              'ATTEMPT_COMPLETED'

                          AND l.released_at IS NOT NULL

                          AND e.status = ?

                          AND e.version = ?

                          AND e.result_payload IS NULL

                          AND e.error_message LIKE ?

                          AND e.attempt_count = 1

                          AND e.next_retry_at IS NULL

                          AND (
                              (
                                  e.status IN (
                                      'FAILED',
                                      'TIMED_OUT'
                                  )

                                  AND e.completed_at IS NULL
                              )

                              OR

                              (
                                  e.status IN (
                                      'DEAD_LETTER',
                                      'CANCELLED'
                                  )

                                  AND e.completed_at =
                                      a.completed_at
                              )
                          )

                          AND (
                              e.status <> 'CANCELLED'

                              OR (
                                  e.cancellation_requested_at
                                      IS NOT NULL

                                  AND e.completed_at >=
                                      e.cancellation_requested_at
                              )
                          )
                        """,

                        Long.class,

                        candidate.reportId(),

                        candidate.receiptVersion() + 1,

                        candidate.reportedStatus(),

                        attemptStatus,

                        errorCode,

                        executionStatus,

                        candidate.executionVersion()
                                + executionVersionIncrement,

                        errorCode + ":%"
                )
        );

        assertEquals(0, activeJobs(fixture));

        assertEquals(1L, countAttempts(fixture));

        assertEquals(1L, countLeases(fixture));

        assertEquals(1L, countAudits(fixture));

        assertEquals(1L, countOutboxEvents(fixture));

        assertEquals(
                1L,

                jdbc.queryForObject(
                        """
                        SELECT count(*)

                        FROM audit_logs

                        WHERE resource_type = 'EXECUTION'

                          AND resource_id = ?

                          AND action = ?

                          AND actor_identifier =
                              'taskmesh-distributed-result-applier'

                          AND metadata ->> 'reportId' = ?
                        """,

                        Long.class,

                        fixture.executionId().toString(),

                        eventType,

                        candidate.reportId().toString()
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

                        fixture.executionId().toString(),

                        eventType
                )
        );

        assertEquals(
                2L,

                jdbc.queryForObject(
                        """
                        SELECT count(*)

                        FROM audit_logs

                        WHERE resource_type = 'EXECUTION'

                          AND resource_id = ?

                          AND action IN (
                              'EXECUTION_STARTED',
                              'EXECUTION_SUCCEEDED',
                              'EXECUTION_FAILED',
                              'EXECUTION_TIMED_OUT',
                              'EXECUTION_CANCELLED',
                              'EXECUTION_DEAD_LETTERED'
                          )
                        """,

                        Long.class,

                        fixture.executionId().toString()
                )
        );

        assertEquals(
                "CLAIMED",

                AssignmentIntentTestFixtures.status(
                        jdbc,
                        candidate.assignmentEventId()
                )
        );

        assertTrue(
                resultDiscovery.discover(100, null)
                        .candidates().isEmpty()
        );

        assertTrue(
                leaseRecoveryDiscovery.discover(100)
                        .isEmpty()
        );

        assertTrue(
                grants.findGrant(fixture.request())
                        .isEmpty()
        );
    }


    @Test
    void shouldReleaseOnlyCompletedExecutionSlotOnSharedWorker() {

        Fixture first = createClaimedFixture();

        Fixture second =
                claimAdditionalWorkerExecution(first, 1L);

        assertWorkerSlots(first, 2);

        long initialVersion = workerVersion(first);

        var report =
                receiveSuccessfulWorkerResult(first);

        var candidate =
                findResultCandidate(report.reportId());

        assertTrue(resultApplication.apply(candidate));

        assertWorkerSlots(first, 1);

        assertEquals(
                initialVersion + 1,
                workerVersion(first)
        );

        assertEquals(
                "SUCCEEDED",
                executionStatus(first)
        );

        assertActiveExecutionOwnership(second);

        // Duplicate application must not release
        // the second execution's reserved slot.

        assertFalse(resultApplication.apply(candidate));

        assertWorkerSlots(first, 1);

        assertEquals(
                initialVersion + 1,
                workerVersion(first)
        );

        shiftOwnershipTime(second, 400, 330);

        var recovery =
                findLeaseRecoveryCandidate(second);

        assertTrue(leaseRecovery.recover(recovery));

        assertWorkerSlots(first, 0);

        assertEquals(
                initialVersion + 2,
                workerVersion(first)
        );

        assertSuccessfullyApplied(first, candidate);

        assertRecoveredOwnership(
                second,
                recovery,
                "TIMED_OUT",
                "EXECUTION_TIMED_OUT"
        );
    }

    @Test
    void shouldReleaseFailedExecutionWithoutAffectingSiblingOwnership() {

        Fixture first = createClaimedFixture();

        Fixture second =
                claimAdditionalWorkerExecution(first, 1L);

        assertWorkerSlots(first, 2);

        long initialVersion = workerVersion(first);

        var failure = receiveFailureCandidate(
                first,
                "TRANSIENT_FAILURE"
        );

        assertTrue(resultApplication.apply(failure));

        assertWorkerSlots(first, 1);

        assertEquals(
                "FAILED",
                executionStatus(first)
        );

        assertActiveExecutionOwnership(second);

        assertFalse(resultApplication.apply(failure));

        assertWorkerSlots(first, 1);

        var report =
                receiveSuccessfulWorkerResult(second);

        var success =
                findResultCandidate(report.reportId());

        assertTrue(resultApplication.apply(success));

        assertWorkerSlots(first, 0);

        assertEquals(
                initialVersion + 2,
                workerVersion(first)
        );

        assertSuccessfullyApplied(second, success);

        assertNonSuccessfulResultApplied(
                first,
                failure,
                "FAILED",
                "FAILED",
                "TRANSIENT_FAILURE",
                "EXECUTION_FAILED",
                1L
        );
    }

    @Test
    void shouldReleaseCancelledExecutionWithoutAffectingSiblingOwnership() {

        Fixture first = createClaimedFixture();

        Fixture second =
                claimAdditionalWorkerExecution(first, 1L);

        assertWorkerSlots(first, 2);

        long initialVersion = workerVersion(first);

        var cancellation = receiveFailureCandidate(
                first,
                "CANCELLED"
        );

        assertTrue(
                resultApplication.apply(cancellation)
        );

        assertWorkerSlots(first, 1);

        assertEquals(
                "CANCELLED",
                executionStatus(first)
        );

        assertActiveExecutionOwnership(second);

        assertFalse(
                resultApplication.apply(cancellation)
        );

        assertWorkerSlots(first, 1);

        var report =
                receiveSuccessfulWorkerResult(second);

        var success =
                findResultCandidate(report.reportId());

        assertTrue(resultApplication.apply(success));

        assertWorkerSlots(first, 0);

        assertEquals(
                initialVersion + 2,
                workerVersion(first)
        );

        assertNonSuccessfulResultApplied(
                first,
                cancellation,
                "CANCELLED",
                "CANCELLED",
                "CANCELLED",
                "EXECUTION_CANCELLED",
                1L
        );

        assertSuccessfullyApplied(second, success);
    }

    @Test
    void shouldRecoverTwoExpiredOwnershipGenerationsExactlyOnce() {

        Fixture first = createClaimedFixture();

        Fixture second =
                claimAdditionalWorkerExecution(first, 1L);

        assertWorkerSlots(first, 2);

        long initialVersion = workerVersion(first);

        shiftOwnershipTime(first, 500, 330);

        shiftOwnershipTime(second, 400, 330);

        var firstRecovery =
                findLeaseRecoveryCandidate(first);

        var secondRecovery =
                findLeaseRecoveryCandidate(second);

        assertTrue(
                leaseRecovery.recover(firstRecovery)
        );

        assertWorkerSlots(first, 1);

        assertActiveExecutionOwnership(second);

        assertFalse(
                leaseRecovery.recover(firstRecovery)
        );

        assertWorkerSlots(first, 1);

        assertTrue(
                leaseRecovery.recover(secondRecovery)
        );

        assertWorkerSlots(first, 0);

        assertFalse(
                leaseRecovery.recover(secondRecovery)
        );

        assertEquals(
                initialVersion + 2,
                workerVersion(first)
        );

        assertRecoveredOwnership(
                first,
                firstRecovery,
                "TIMED_OUT",
                "EXECUTION_TIMED_OUT"
        );

        assertRecoveredOwnership(
                second,
                secondRecovery,
                "TIMED_OUT",
                "EXECUTION_TIMED_OUT"
        );
    }

    @Test
    void shouldReuseReleasedSlotWithoutAllowingOldResultToReleaseItAgain() {

        Fixture first = createClaimedFixture();

        Fixture second =
                claimAdditionalWorkerExecution(first, 1L);

        Fixture third =
                createAdditionalWorkerExecution(first, 2L);

        assertWorkerSlots(first, 2);

        long initialVersion = workerVersion(first);

        // Both worker slots are occupied.
        assertTrue(
                claims.claim(third.request()).isEmpty()
        );

        assertEquals(
                "QUEUED",
                executionStatus(third)
        );

        assertEquals(0L, countAttempts(third));

        assertEquals(0L, countLeases(third));

        assertEquals(
                initialVersion,
                workerVersion(first)
        );

        var firstReport =
                receiveSuccessfulWorkerResult(first);

        var firstResult =
                findResultCandidate(firstReport.reportId());

        assertTrue(
                resultApplication.apply(firstResult)
        );

        assertWorkerSlots(first, 1);

        // The released slot can now be reused.
        assertTrue(
                claims.claim(third.request()).isPresent()
        );

        assertWorkerSlots(first, 2);

        assertActiveExecutionOwnership(second);

        assertActiveExecutionOwnership(third);

        // An old result must not release a slot
        // that now belongs to a new execution.

        assertFalse(
                resultApplication.apply(firstResult)
        );

        assertWorkerSlots(first, 2);

        assertEquals(
                initialVersion + 2,
                workerVersion(first)
        );

        var secondReport =
                receiveSuccessfulWorkerResult(second);

        var secondResult =
                findResultCandidate(secondReport.reportId());

        assertTrue(
                resultApplication.apply(secondResult)
        );

        assertWorkerSlots(first, 1);

        assertActiveExecutionOwnership(third);

        var thirdReport =
                receiveSuccessfulWorkerResult(third);

        var thirdResult =
                findResultCandidate(thirdReport.reportId());

        assertTrue(
                resultApplication.apply(thirdResult)
        );

        assertWorkerSlots(first, 0);

        assertEquals(
                initialVersion + 4,
                workerVersion(first)
        );

        assertSuccessfullyApplied(first, firstResult);

        assertSuccessfullyApplied(second, secondResult);

        assertSuccessfullyApplied(third, thirdResult);
    }

    @Test
    void shouldPreservePendingResultSlotWhileRecoveringAnotherExpiredExecution() {

        Fixture first = createClaimedFixture();

        Fixture second =
                claimAdditionalWorkerExecution(first, 1L);

        assertWorkerSlots(first, 2);

        long initialVersion = workerVersion(first);

        shiftOwnershipTime(first, 60, 330);

        var report =
                receiveSuccessfulWorkerResult(first);

        var result =
                findResultCandidate(report.reportId());

        // Simulate expiration after durable receipt.
        // Preserve the original ownership timestamps.

        assertEquals(
                1,

                jdbc.update(
                        """
                        UPDATE execution_leases

                        SET expires_at =
                                acquired_at
                                + interval '30 seconds',

                            version = version + 1

                        WHERE execution_id = ?
                        """,

                        first.executionRowId()
                )
        );

        shiftOwnershipTime(second, 400, 330);

        var recoverable =
                leaseRecoveryDiscovery.discover(100);

        assertEquals(1, recoverable.size());

        assertEquals(
                second.executionRowId(),
                recoverable.getFirst().executionRowId()
        );

        var recovery = recoverable.getFirst();

        assertTrue(
                leaseRecovery.recover(recovery)
        );

        assertWorkerSlots(first, 1);

        assertEquals(
                "PENDING",
                discoveryReceiptStatus(report.reportId())
        );

        assertActiveExecutionOwnership(first);

        assertFalse(
                leaseRecovery.recover(recovery)
        );

        assertWorkerSlots(first, 1);

        assertTrue(
                resultApplication.apply(result)
        );

        assertWorkerSlots(first, 0);

        assertEquals(
                initialVersion + 2,
                workerVersion(first)
        );

        assertSuccessfullyApplied(first, result);

        assertRecoveredOwnership(
                second,
                recovery,
                "TIMED_OUT",
                "EXECUTION_TIMED_OUT"
        );
    }

    private Fixture claimAdditionalWorkerExecution(
            Fixture existing,
            long kafkaOffset
    ) {

        Fixture additional =
                createAdditionalWorkerExecution(
                        existing,
                        kafkaOffset
                );

        assertTrue(
                claims.claim(
                        additional.request()
                ).isPresent()
        );

        return additional;
    }

    private Fixture createAdditionalWorkerExecution(
            Fixture existing,
            long kafkaOffset
    ) {

        UUID executionId = UUID.randomUUID();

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

                SELECT
                    ?,
                    e.job_id,
                    'DEPENDENCY',
                    'QUEUED',
                    e.job_type,
                    e.priority,
                    e.payload,
                    e.timeout_seconds,
                    e.max_retries,
                    e.retry_delay_seconds,
                    0,
                    clock_timestamp() - interval '120 seconds',
                    clock_timestamp() - interval '60 seconds',
                    clock_timestamp() - interval '30 seconds'

                FROM job_executions e

                WHERE e.id = ?

                RETURNING id
                """,

                Long.class,

                executionId,

                existing.executionRowId()
        );

        assertNotNull(executionRowId);

        UUID eventId = UUID.randomUUID();

        Fixture additional = new Fixture(

                existing.jobId(),

                existing.workerRegistryId(),

                executionRowId,

                executionId,

                new ClaimRequest(
                        eventId,
                        existing.request().workerId(),
                        existing.request().workerInstanceId()
                )
        );

        fixtures.add(additional);

        insertAssignment(
                additional,
                eventId,
                kafkaOffset
        );

        // Support the existing fixture helper
        // whether it creates authorization itself
        // or delegates authorization to its caller.

        Long authorizationCount =
                jdbc.queryForObject(
                        """
                        SELECT count(*)

                        FROM execution_assignment_intents

                        WHERE event_id = ?
                        """,

                        Long.class,

                        eventId
                );

        assertNotNull(authorizationCount);

        if (authorizationCount == 0L) {

            AssignmentIntentTestFixtures.authorizeReceipt(
                    jdbc,
                    eventId
            );
        }

        assertEquals(
                "OPEN",

                AssignmentIntentTestFixtures.status(
                        jdbc,
                        eventId
                )
        );

        return additional;
    }

    private void assertWorkerSlots(
            Fixture fixture,
            int expected
    ) {

        assertEquals(
                expected,
                activeJobs(fixture)
        );

        // Count all current ACTIVE leases, including
        // expired leases awaiting durable recovery.

        assertEquals(
                (long) expected,

                jdbc.queryForObject(
                        """
                        SELECT count(*)

                        FROM execution_leases l

                        WHERE l.worker_id = ?

                          AND l.worker_instance_id = ?

                          AND l.status = 'ACTIVE'
                        """,

                        Long.class,

                        fixture.workerRegistryId(),

                        fixture.request().workerInstanceId()
                )
        );

        assertEquals(
                (long) expected,

                jdbc.queryForObject(
                        """
                        SELECT count(*)

                        FROM execution_attempts a

                        WHERE a.worker_id = ?

                          AND a.worker_instance_id = ?

                          AND a.status = 'RUNNING'
                        """,

                        Long.class,

                        fixture.workerRegistryId(),

                        fixture.request().workerInstanceId()
                )
        );
    }

    private void assertActiveExecutionOwnership(
            Fixture fixture
    ) {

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

                          AND e.status = 'RUNNING'

                          AND a.status = 'RUNNING'

                          AND a.completed_at IS NULL

                          AND l.status = 'ACTIVE'

                          AND l.released_at IS NULL

                          AND l.worker_id = a.worker_id

                          AND l.worker_instance_id =
                              a.worker_instance_id

                          AND l.fencing_token =
                              a.fencing_token
                        """,

                        Long.class,

                        fixture.executionRowId()
                )
        );

        assertEquals(1L, countAttempts(fixture));

        assertEquals(1L, countLeases(fixture));

        assertEquals(1L, countAudits(fixture));

        assertEquals(1L, countOutboxEvents(fixture));
    }


    @Test
    void shouldScheduleAndRequeueTransientFailure() {

        Fixture fixture = createClaimedFixture();

        applyRetryableFailure(
                fixture,
                "TRANSIENT_FAILURE"
        );

        var candidate =
                findRetryCandidate(fixture);

        assertTrue(retryService.advance(candidate));

        assertRetryScheduled(fixture, candidate);

        assertFalse(retryService.advance(candidate));

        assertFalse(isDiscoverable(fixture));

        makeRetryDue(fixture);

        var due = findRetryCandidate(fixture);

        assertEquals(
                "RETRY_SCHEDULED",
                due.status()
        );

        assertTrue(retryService.advance(due));

        assertRetryRequeued(fixture, due);

        assertFalse(retryService.advance(due));

        assertEquals(
                1L,
                countRetryEvent(
                        fixture,
                        "EXECUTION_RETRY_SCHEDULED"
                )
        );

        assertEquals(
                1L,
                countRetryEvent(
                        fixture,
                        "EXECUTION_QUEUED"
                )
        );
    }

    @Test
    void shouldScheduleRetryAfterWorkerTimeout() {

        Fixture fixture = createClaimedFixture();

        applyRetryableFailure(
                fixture,
                "TIMED_OUT"
        );

        var candidate =
                findRetryCandidate(fixture);

        assertEquals(
                "TIMED_OUT",
                candidate.status()
        );

        assertTrue(retryService.advance(candidate));

        assertRetryScheduled(fixture, candidate);

        makeRetryDue(fixture);

        var due = findRetryCandidate(fixture);

        assertTrue(retryService.advance(due));

        assertRetryRequeued(fixture, due);
    }

    @Test
    void shouldScheduleRetryAfterAbandonedOwnershipRecovery() {

        Fixture fixture = createClaimedFixture();

        shiftOwnershipTime(
                fixture,
                400,
                330
        );

        var recovery =
                findLeaseRecoveryCandidate(fixture);

        assertTrue(
                leaseRecovery.recover(recovery)
        );

        var candidate =
                findRetryCandidate(fixture);

        assertEquals(
                "TIMED_OUT",
                candidate.status()
        );

        assertTrue(retryService.advance(candidate));

        assertRetryScheduled(fixture, candidate);

        makeRetryDue(fixture);

        var due = findRetryCandidate(fixture);

        assertTrue(retryService.advance(due));

        assertRetryRequeued(fixture, due);

        assertEquals(
                "EXPIRED",

                jdbc.queryForObject(
                        """
                        SELECT status

                        FROM execution_leases

                        WHERE execution_id = ?
                        """,

                        String.class,

                        fixture.executionRowId()
                )
        );
    }

    @Test
    void shouldDeadLetterFinalizedFailureWhenRetryBudgetIsExhausted() {

        Fixture fixture = createClaimedFixture();

        applyRetryableFailure(
                fixture,
                "TRANSIENT_FAILURE"
        );

        exhaustResultRetryBudget(fixture);

        var candidate =
                findRetryCandidate(fixture);

        assertTrue(retryService.advance(candidate));

        assertEquals(
                "DEAD_LETTER",
                executionStatus(fixture)
        );

        assertEquals(
                1L,

                jdbc.queryForObject(
                        """
                        SELECT count(*)

                        FROM job_executions

                        WHERE id = ?

                          AND completed_at IS NOT NULL

                          AND next_retry_at IS NULL

                          AND attempt_count = 1
                        """,

                        Long.class,

                        fixture.executionRowId()
                )
        );

        assertEquals(0, activeJobs(fixture));

        assertEquals(1L, countAttempts(fixture));

        assertEquals(
                1L,

                countRetryEvent(
                        fixture,
                        "EXECUTION_DEAD_LETTERED"
                )
        );

        assertFalse(retryService.advance(candidate));

        assertTrue(
                retryService.discover(100).isEmpty()
        );
    }

    @Test
    void shouldNotRequeueBeforeRetryDelayElapses() {

        Fixture fixture = createClaimedFixture();

        // A long controlled delay prevents
        // wall-clock-sensitive test failures.

        jdbc.update(
                """
                UPDATE job_executions

                SET retry_delay_seconds = 3600

                WHERE id = ?
                """,

                fixture.executionRowId()
        );

        applyRetryableFailure(
                fixture,
                "TRANSIENT_FAILURE"
        );

        var candidate =
                findRetryCandidate(fixture);

        assertTrue(retryService.advance(candidate));

        assertRetryScheduled(fixture, candidate);

        assertTrue(
                retryService.discover(100).isEmpty()
        );

        OffsetDateTime retryAt =
                jdbc.queryForObject(
                        """
                        SELECT next_retry_at

                        FROM job_executions

                        WHERE id = ?
                        """,

                        OffsetDateTime.class,

                        fixture.executionRowId()
                );

        var premature =
                new DistributedExecutionRetryService.Candidate(

                        candidate.executionRowId(),

                        candidate.executionId(),

                        candidate.jobId(),

                        "RETRY_SCHEDULED",

                        candidate.executionVersion() + 1,

                        candidate.attemptNumber(),

                        candidate.attemptRowId(),

                        candidate.attemptVersion(),

                        candidate.leaseRowId(),

                        candidate.leaseVersion(),

                        retryAt
                );

        assertFalse(
                retryService.advance(premature)
        );

        assertFalse(isDiscoverable(fixture));

        assertEquals(
                "RETRY_SCHEDULED",
                executionStatus(fixture)
        );
    }

    @Test
    void shouldDeferRetryForPausedParentJob() {

        Fixture fixture = createClaimedFixture();

        applyRetryableFailure(
                fixture,
                "TRANSIENT_FAILURE"
        );

        var candidate =
                findRetryCandidate(fixture);

        jdbc.update(
                """
                UPDATE jobs

                SET status = 'PAUSED',

                    version = version + 1

                WHERE id = ?
                """,

                fixture.jobId()
        );

        assertTrue(
                retryService.discover(100).isEmpty()
        );

        assertFalse(
                retryService.advance(candidate)
        );

        assertEquals(
                "FAILED",
                executionStatus(fixture)
        );

        jdbc.update(
                """
                UPDATE jobs

                SET status = 'ACTIVE',

                    version = version + 1

                WHERE id = ?
                """,

                fixture.jobId()
        );

        var refreshed =
                findRetryCandidate(fixture);

        assertTrue(retryService.advance(refreshed));

        assertRetryScheduled(fixture, refreshed);
    }

    @Test
    void shouldRejectStaleRetryExecutionVersion() {

        Fixture fixture = createClaimedFixture();

        applyRetryableFailure(
                fixture,
                "TRANSIENT_FAILURE"
        );

        var stale =
                findRetryCandidate(fixture);

        jdbc.update(
                """
                UPDATE job_executions

                SET version = version + 1

                WHERE id = ?
                """,

                fixture.executionRowId()
        );

        assertFalse(
                retryService.advance(stale)
        );

        assertEquals(
                "FAILED",
                executionStatus(fixture)
        );

        var refreshed =
                findRetryCandidate(fixture);

        assertEquals(
                stale.executionVersion() + 1,
                refreshed.executionVersion()
        );

        assertTrue(retryService.advance(refreshed));

        assertRetryScheduled(fixture, refreshed);
    }

    @Test
    void shouldBlockRetryWhenPreviousResultIsUnresolved() {

        Fixture fixture = createClaimedFixture();

        var result = receiveFailureCandidate(
                fixture,
                "TRANSIENT_FAILURE"
        );

        assertTrue(
                resultApplication.apply(result)
        );

        var candidate =
                findRetryCandidate(fixture);

        /*
         * Synthetic inconsistent-state fixture.
         *
         * Models a finalized attempt whose result
         * disposition requires reconciliation.
         */

        jdbc.update(
                """
                UPDATE worker_result_inbox

                SET status = 'PENDING',

                    processed_at = NULL,

                    version = version + 1

                WHERE report_id = ?
                """,

                result.reportId()
        );

        assertTrue(
                retryService.discover(100).isEmpty()
        );

        assertFalse(
                retryService.advance(candidate)
        );

        assertEquals(
                "FAILED",
                executionStatus(fixture)
        );

        assertEquals(0, activeJobs(fixture));

        assertEquals(1L, countAttempts(fixture));

        assertEquals(
                0L,

                countRetryEvent(
                        fixture,
                        "EXECUTION_RETRY_SCHEDULED"
                )
        );
    }

    private void applyRetryableFailure(
            Fixture fixture,
            String errorCode
    ) {

        var candidate =
                receiveFailureCandidate(
                        fixture,
                        errorCode
                );

        assertTrue(
                resultApplication.apply(candidate)
        );

        assertEquals(
                "TIMED_OUT".equals(errorCode)

                        ? "TIMED_OUT"

                        : "FAILED",

                executionStatus(fixture)
        );

        assertEquals(0, activeJobs(fixture));
    }

    private DistributedExecutionRetryService.Candidate
    findRetryCandidate(Fixture fixture) {

        return retryService.discover(100)

                .stream()

                .filter(candidate ->
                        candidate.executionRowId()
                                == fixture.executionRowId()
                )

                .findFirst()

                .orElseThrow();
    }

    private void makeRetryDue(Fixture fixture) {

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

                        fixture.executionRowId()
                )
        );
    }

    private long countRetryEvent(
            Fixture fixture,
            String eventType
    ) {

        return jdbc.queryForObject(
                """
                SELECT count(*)

                FROM outbox_events

                WHERE aggregate_type = 'EXECUTION'

                  AND aggregate_id = ?

                  AND event_type = ?
                """,

                Long.class,

                fixture.executionId().toString(),

                eventType
        );
    }

    private void assertRetryScheduled(

            Fixture fixture,

            DistributedExecutionRetryService.Candidate
                    previous
    ) {

        assertEquals(
                1L,

                jdbc.queryForObject(
                        """
                        SELECT count(*)

                        FROM job_executions

                        WHERE id = ?

                          AND status = 'RETRY_SCHEDULED'

                          AND version = ?

                          AND attempt_count = ?

                          AND next_retry_at IS NOT NULL

                          AND next_retry_at = available_at

                          AND completed_at IS NULL

                          AND result_payload IS NULL

                          AND error_message IS NOT NULL
                        """,

                        Long.class,

                        fixture.executionRowId(),

                        previous.executionVersion() + 1,

                        previous.attemptNumber()
                )
        );

        assertEquals(
                1L,

                countRetryEvent(
                        fixture,
                        "EXECUTION_RETRY_SCHEDULED"
                )
        );

        assertEquals(
                1L,

                jdbc.queryForObject(
                        """
                        SELECT count(*)

                        FROM audit_logs

                        WHERE resource_type = 'EXECUTION'

                          AND resource_id = ?

                          AND action =
                              'EXECUTION_RETRY_SCHEDULED'

                          AND actor_identifier =
                              'taskmesh-distributed-retry'
                        """,

                        Long.class,

                        fixture.executionId().toString()
                )
        );

        assertEquals(0, activeJobs(fixture));

        assertEquals(1L, countAttempts(fixture));

        assertEquals(1L, countLeases(fixture));

        assertFalse(isDiscoverable(fixture));
    }

    private void assertRetryRequeued(

            Fixture fixture,

            DistributedExecutionRetryService.Candidate
                    previous
    ) {

        assertEquals(
                1L,

                jdbc.queryForObject(
                        """
                        SELECT count(*)

                        FROM job_executions

                        WHERE id = ?

                          AND status = 'QUEUED'

                          AND version = ?

                          AND attempt_count = ?

                          AND next_retry_at IS NULL

                          AND started_at IS NULL

                          AND queued_at IS NOT NULL

                          AND completed_at IS NULL

                          AND result_payload IS NULL

                          AND error_message IS NULL

                          AND available_at <=
                              clock_timestamp()
                        """,

                        Long.class,

                        fixture.executionRowId(),

                        previous.executionVersion() + 1,

                        previous.attemptNumber()
                )
        );

        assertEquals(0, activeJobs(fixture));

        assertEquals(1L, countAttempts(fixture));

        assertEquals(1L, countLeases(fixture));

        assertEquals(
                1L,

                countRetryEvent(
                        fixture,
                        "EXECUTION_QUEUED"
                )
        );

        assertTrue(isDiscoverable(fixture));

        assertTrue(
                grants.findGrant(fixture.request())
                        .isEmpty()
        );

        assertTrue(
                claims.claim(fixture.request())
                        .isEmpty()
        );
    }


    @Test
    void shouldClaimFreshOwnershipAfterTransientFailureRetry() {

        Fixture first = createClaimedFixture();

        var original = receiveFailureCandidate(
                first,
                "TRANSIENT_FAILURE"
        );

        assertTrue(resultApplication.apply(original));

        UUID previousLeaseId =
                currentRetryLeaseId(first);

        Fixture second =
                requeueAndClaimNextGeneration(first, 1L);

        assertRetryOwnershipGeneration(
                second,
                2,
                2L
        );

        assertNotEquals(
                previousLeaseId,
                currentRetryLeaseId(second)
        );

        assertNotEquals(
                first.request().assignmentEventId(),
                second.request().assignmentEventId()
        );

        assertEquals(
                "CLAIMED",
                AssignmentIntentTestFixtures.status(
                        jdbc,
                        first.request().assignmentEventId()
                )
        );

        assertTrue(
                grants.findGrant(first.request()).isEmpty()
        );

        assertTrue(
                claims.claim(first.request()).isEmpty()
        );

        assertFalse(
                resultApplication.apply(original)
        );

        assertWorkerSlots(second, 1);

        var report =
                receiveSuccessfulWorkerResult(second);

        var result =
                findResultCandidate(report.reportId());

        assertTrue(resultApplication.apply(result));

        assertCompletedRetryGeneration(second, 2);
    }

    @Test
    void shouldClaimFreshOwnershipAfterTimeoutRetry() {

        Fixture first = createClaimedFixture();

        var original = receiveFailureCandidate(
                first,
                "TIMED_OUT"
        );

        assertTrue(resultApplication.apply(original));

        Fixture second =
                requeueAndClaimNextGeneration(first, 1L);

        assertRetryOwnershipGeneration(
                second,
                2,
                2L
        );

        assertFalse(
                resultApplication.apply(original)
        );

        assertWorkerSlots(second, 1);

        var report =
                receiveSuccessfulWorkerResult(second);

        assertTrue(
                resultApplication.apply(
                        findResultCandidate(report.reportId())
                )
        );

        assertCompletedRetryGeneration(second, 2);
    }

    @Test
    void shouldReplaceExpiredLeaseWithFreshOwnershipGeneration() {

        Fixture first = createClaimedFixture();

        shiftOwnershipTime(first, 400, 330);

        var recovery =
                findLeaseRecoveryCandidate(first);

        assertTrue(
                leaseRecovery.recover(recovery)
        );

        Fixture second =
                requeueAndClaimNextGeneration(first, 1L);

        assertRetryOwnershipGeneration(
                second,
                2,
                2L
        );

        assertNotEquals(
                recovery.leaseId(),
                currentRetryLeaseId(second)
        );

        assertEquals(
                "ABANDONED",

                jdbc.queryForObject(
                        """
                        SELECT status

                        FROM execution_attempts

                        WHERE id = ?
                        """,

                        String.class,

                        recovery.attemptRowId()
                )
        );

        // The previous recovery candidate must
        // never release the replacement lease.

        assertFalse(
                leaseRecovery.recover(recovery)
        );

        assertWorkerSlots(second, 1);

        assertTrue(
                grants.findGrant(first.request()).isEmpty()
        );

        var report =
                receiveSuccessfulWorkerResult(second);

        assertTrue(
                resultApplication.apply(
                        findResultCandidate(report.reportId())
                )
        );

        assertCompletedRetryGeneration(second, 2);
    }

    @Test
    void shouldPreserveNewOwnershipWhenPreviousResultIsRetransmitted() {

        Fixture first = createClaimedFixture();

        var previousReport =
                bindingTestReportForRetry(first);

        assertEquals(
                WorkerResultReceiptService
                        .Disposition.DURABLY_RECEIVED,

                resultReceipts.receive(
                        first.request().workerId(),
                        previousReport
                )
        );

        var original =
                findResultCandidate(
                        previousReport.reportId()
                );

        assertTrue(
                resultApplication.apply(original)
        );

        Fixture second =
                requeueAndClaimNextGeneration(first, 1L);

        long workerVersionBefore =
                workerVersion(second);

        assertEquals(
                WorkerResultReceiptService
                        .Disposition.DURABLE_DUPLICATE,

                resultReceipts.receive(
                        first.request().workerId(),
                        previousReport
                )
        );

        assertFalse(
                resultApplication.apply(original)
        );

        assertEquals(
                workerVersionBefore,
                workerVersion(second)
        );

        assertEquals(
                "APPLIED",
                discoveryReceiptStatus(
                        previousReport.reportId()
                )
        );

        assertRetryOwnershipGeneration(
                second,
                2,
                2L
        );

        var report =
                receiveSuccessfulWorkerResult(second);

        assertTrue(
                resultApplication.apply(
                        findResultCandidate(report.reportId())
                )
        );

        assertCompletedRetryGeneration(second, 2);
    }

    @Test
    void shouldIncreaseFencingTokenAcrossMultipleRetries() {

        Fixture first = createClaimedFixture();

        var firstFailure =
                receiveFailureCandidate(
                        first,
                        "TRANSIENT_FAILURE"
                );

        assertTrue(
                resultApplication.apply(firstFailure)
        );

        Fixture second =
                requeueAndClaimNextGeneration(first, 1L);

        assertRetryOwnershipGeneration(
                second,
                2,
                2L
        );

        var secondFailure =
                receiveFailureCandidate(
                        second,
                        "TIMED_OUT"
                );

        assertTrue(
                resultApplication.apply(secondFailure)
        );

        Fixture third =
                requeueAndClaimNextGeneration(second, 2L);

        assertRetryOwnershipGeneration(
                third,
                3,
                3L
        );

        assertFalse(
                resultApplication.apply(firstFailure)
        );

        assertFalse(
                resultApplication.apply(secondFailure)
        );

        assertWorkerSlots(third, 1);

        assertEquals(
                java.util.List.of(1L, 2L, 3L),

                jdbc.queryForList(
                        """
                        SELECT fencing_token

                        FROM execution_attempts

                        WHERE execution_id = ?

                        ORDER BY attempt_number
                        """,

                        Long.class,

                        third.executionRowId()
                )
        );

        var report =
                receiveSuccessfulWorkerResult(third);

        assertTrue(
                resultApplication.apply(
                        findResultCandidate(report.reportId())
                )
        );

        assertCompletedRetryGeneration(third, 3);

        assertEquals(
                2L,

                countRetryEvent(
                        third,
                        "EXECUTION_RETRY_SCHEDULED"
                )
        );

        assertEquals(
                2L,

                countRetryEvent(
                        third,
                        "EXECUTION_QUEUED"
                )
        );
    }

    @Test
    void shouldStopCreatingOwnershipWhenRetryBudgetIsExhausted() {

        Fixture first = createClaimedFixture();

        // One initial attempt plus one retry.

        assertEquals(
                1,

                jdbc.update(
                        """
                        UPDATE job_executions

                        SET max_retries = 1

                        WHERE id = ?
                        """,

                        first.executionRowId()
                )
        );

        var firstFailure =
                receiveFailureCandidate(
                        first,
                        "TRANSIENT_FAILURE"
                );

        assertTrue(
                resultApplication.apply(firstFailure)
        );

        Fixture second =
                requeueAndClaimNextGeneration(first, 1L);

        assertRetryOwnershipGeneration(
                second,
                2,
                2L
        );

        var secondFailure =
                receiveFailureCandidate(
                        second,
                        "TRANSIENT_FAILURE"
                );

        assertTrue(
                resultApplication.apply(secondFailure)
        );

        assertEquals(
                "DEAD_LETTER",
                executionStatus(second)
        );

        assertWorkerSlots(second, 0);

        assertEquals(
                2L,
                countAttempts(second)
        );

        assertEquals(
                1L,
                countLeases(second)
        );

        assertTrue(
                retryService.discover(100).isEmpty()
        );

        assertFalse(isDiscoverable(second));

        assertTrue(
                claims.claim(first.request()).isEmpty()
        );

        assertTrue(
                claims.claim(second.request()).isEmpty()
        );

        assertTrue(
                grants.findGrant(second.request()).isEmpty()
        );

        assertEquals(
                1L,

                countRetryEvent(
                        second,
                        "EXECUTION_DEAD_LETTERED"
                )
        );
    }

    private Fixture requeueAndClaimNextGeneration(
            Fixture previous,
            long kafkaOffset
    ) {

        var retry =
                findRetryCandidate(previous);

        assertTrue(
                retryService.advance(retry)
        );

        makeRetryDue(previous);

        var due =
                findRetryCandidate(previous);

        assertTrue(
                retryService.advance(due)
        );

        assertEquals(
                "QUEUED",
                executionStatus(previous)
        );

        assertWorkerSlots(previous, 0);

        Long executionVersion = jdbc.queryForObject(
                """
                SELECT version

                FROM job_executions

                WHERE id = ?
                """,

                Long.class,

                previous.executionRowId()
        );

        assertNotNull(executionVersion);

        var request =
                new DistributedDispatchEligibilityService
                        .DispatchRequest(

                                previous.executionRowId(),

                                previous.executionId(),

                                previous.jobId(),

                                JobType.SIMULATION,

                                executionVersion,

                                previous.request().workerId(),

                                previous.request()
                                        .workerInstanceId()
                        );

        var dispatch =
                dispatcher.dispatch(request)
                        .orElseThrow();

        UUID eventId =
                dispatch.event().eventId();

        assertNotEquals(
                previous.request().assignmentEventId(),
                eventId
        );

        /*
         * Simulate Kafka delivery of the newly
         * persisted assignment event.
         *
         * The dispatcher itself is real and creates
         * the durable outbox event and OPEN intent.
         */

        assertEquals(
                1,

                jdbc.update(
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

                        SELECT

                            i.event_id,

                            1,

                            e.execution_id,

                            e.job_id,

                            w.worker_id,

                            i.worker_instance_id,

                            i.job_type,

                            i.expected_execution_version,

                            o.correlation_id,

                            o.occurred_at,

                            0,

                            ?,

                            'PENDING'

                        FROM execution_assignment_intents i

                        JOIN job_executions e
                            ON e.id = i.execution_row_id

                        JOIN workers w
                            ON w.id = i.worker_registry_id

                        JOIN outbox_events o
                            ON o.event_id = i.event_id

                        WHERE i.event_id = ?

                          AND i.status = 'OPEN'
                        """,

                        kafkaOffset,

                        eventId
                )
        );

        Fixture next = new Fixture(

                previous.jobId(),

                previous.workerRegistryId(),

                previous.executionRowId(),

                previous.executionId(),

                new ClaimRequest(
                        eventId,
                        previous.request().workerId(),
                        previous.request().workerInstanceId()
                )
        );

        assertEquals(
                "OPEN",

                AssignmentIntentTestFixtures.status(
                        jdbc,
                        eventId
                )
        );

        var claim = claims.claim(
                next.request()
        ).orElseThrow();

        assertEquals(
                executionVersion + 1,

                claim.executionVersion()
        );

        assertEquals(
                "CLAIMED",

                AssignmentIntentTestFixtures.status(
                        jdbc,
                        eventId
                )
        );

        return next;
    }

    private com.taskmesh.common.execution.WorkerExecutionResult
    bindingTestReportForRetry(Fixture fixture) {

        var grant = grants.findGrant(
                fixture.request()
        ).orElseThrow();

        var outcome =
                com.taskmesh.common.execution
                        .HandlerExecutionOutcome.failure(

                                com.taskmesh.common.execution
                                        .JobHandlerException.Code
                                        .TRANSIENT_FAILURE,

                                "Controlled retry generation test"
                        );

        return com.taskmesh.common.execution
                .WorkerExecutionResult.fromGrant(

                        UUID.randomUUID(),

                        grant,

                        grant.startedAt(),

                        outcome
                );
    }

    private UUID currentRetryLeaseId(
            Fixture fixture
    ) {

        return jdbc.queryForObject(
                """
                SELECT lease_id

                FROM execution_leases

                WHERE execution_id = ?
                """,

                UUID.class,

                fixture.executionRowId()
        );
    }

    private void assertRetryOwnershipGeneration(
            Fixture fixture,
            int attemptNumber,
            long fencingToken
    ) {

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

                        JOIN execution_assignment_intents i
                            ON i.event_id =
                               a.assignment_event_id

                        WHERE e.id = ?

                          AND e.status = 'RUNNING'

                          AND e.attempt_count = ?

                          AND a.attempt_number = ?

                          AND a.status = 'RUNNING'

                          AND a.completed_at IS NULL

                          AND a.fencing_token = ?

                          AND a.assignment_event_id = ?

                          AND a.started_at = e.started_at

                          AND l.status = 'ACTIVE'

                          AND l.fencing_token =
                              a.fencing_token

                          AND l.released_at IS NULL

                          AND l.acquired_at = a.started_at

                          AND i.status = 'CLAIMED'

                          AND i.expected_execution_version =
                              e.version - 1
                        """,

                        Long.class,

                        fixture.executionRowId(),

                        attemptNumber,

                        attemptNumber,

                        fencingToken,

                        fixture.request().assignmentEventId()
                )
        );

        assertEquals(
                (long) attemptNumber,

                countAttempts(fixture)
        );

        assertEquals(
                1L,

                countLeases(fixture)
        );

        assertEquals(
                (long) attemptNumber - 1,

                jdbc.queryForObject(
                        """
                        SELECT count(*)

                        FROM execution_attempts

                        WHERE execution_id = ?

                          AND attempt_number < ?

                          AND status IN (
                              'FAILED',
                              'TIMED_OUT',
                              'ABANDONED'
                          )

                          AND completed_at IS NOT NULL
                        """,

                        Long.class,

                        fixture.executionRowId(),

                        attemptNumber
                )
        );

        assertWorkerSlots(fixture, 1);

        var grant =
                grants.findGrant(
                        fixture.request()
                ).orElseThrow();

        assertEquals(
                attemptNumber,
                grant.attemptNumber()
        );

        assertEquals(
                fencingToken,
                grant.fencingToken()
        );
    }

    private void assertCompletedRetryGeneration(
            Fixture fixture,
            int attemptNumber
    ) {

        assertEquals(
                "SUCCEEDED",
                executionStatus(fixture)
        );

        assertWorkerSlots(fixture, 0);

        assertEquals(
                (long) attemptNumber,
                countAttempts(fixture)
        );

        assertEquals(
                1L,
                countLeases(fixture)
        );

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

                        JOIN job_executions e
                            ON e.id = a.execution_id

                        WHERE e.id = ?

                          AND e.attempt_count = ?

                          AND e.status = 'SUCCEEDED'

                          AND a.attempt_number = ?

                          AND a.status = 'SUCCEEDED'

                          AND a.result_payload =
                              r.result_payload

                          AND e.result_payload =
                              r.result_payload

                          AND r.status = 'APPLIED'

                          AND l.status = 'RELEASED'

                          AND l.fencing_token =
                              a.fencing_token
                        """,

                        Long.class,

                        fixture.executionRowId(),

                        attemptNumber,

                        attemptNumber
                )
        );

        assertEquals(
                (long) attemptNumber,

                countOutboxEvents(fixture)
        );

        assertEquals(
                1L,

                countRetryEvent(
                        fixture,
                        "EXECUTION_SUCCEEDED"
                )
        );

        assertTrue(
                retryService.discover(100).isEmpty()
        );

        assertTrue(
                resultDiscovery.discover(100, null)
                        .candidates().isEmpty()
        );

        assertTrue(
                leaseRecoveryDiscovery.discover(100)
                        .isEmpty()
        );
    }


    @Test
    void shouldPreserveValidCurrentResultDuringReconciliation() {

        Fixture fixture = createClaimedFixture();

        var report =
                receiveSuccessfulWorkerResult(fixture);

        var candidate =
                findResultCandidate(report.reportId());

        assertResultDiagnosis(
                candidate,
                "CURRENT_OWNERSHIP"
        );

        assertFalse(
                resultReconciliation.rejectSuperseded(candidate)
        );

        assertEquals(
                "PENDING",
                discoveryReceiptStatus(report.reportId())
        );

        assertOwnershipStillRunning(fixture);

        assertTrue(
                resultApplication.apply(candidate)
        );

        assertResultDiagnosis(
                candidate,
                "STALE_OR_PROCESSED"
        );

        assertSuccessfullyApplied(fixture, candidate);
    }

    @Test
    void shouldDiagnoseInvalidCompletionWithoutReleasingCapacity() {

        Fixture fixture = createClaimedFixture();

        var report =
                receiveSuccessfulWorkerResult(fixture);

        assertEquals(
                1,

                jdbc.update(
                        """
                        UPDATE worker_result_inbox

                        SET finished_at =
                                started_at
                                + interval '301 seconds',

                            version = version + 1

                        WHERE report_id = ?
                        """,

                        report.reportId()
                )
        );

        var candidate =
                findResultCandidate(report.reportId());

        assertResultDiagnosis(
                candidate,
                "INVALID_COMPLETION_TIME"
        );

        assertFalse(
                resultApplication.apply(candidate)
        );

        assertFalse(
                resultReconciliation.rejectSuperseded(candidate)
        );

        assertEquals(
                "PENDING",
                discoveryReceiptStatus(report.reportId())
        );

        assertOwnershipStillRunning(fixture);
    }

    @Test
    void shouldDiagnoseRetiredIncarnationWithoutChangingWorkerCapacity() {

        Fixture fixture = createClaimedFixture();

        var report =
                receiveSuccessfulWorkerResult(fixture);

        var candidate =
                findResultCandidate(report.reportId());

        assertEquals(
                1,

                jdbc.update(
                        """
                        UPDATE workers

                        SET instance_id = ?,

                            version = version + 1

                        WHERE id = ?
                        """,

                        UUID.randomUUID(),

                        fixture.workerRegistryId()
                )
        );

        long versionBefore =
                workerVersion(fixture);

        assertResultDiagnosis(
                candidate,
                "RETIRED_WORKER_INCARNATION"
        );

        assertFalse(
                resultReconciliation.rejectSuperseded(candidate)
        );

        assertFalse(
                resultApplication.apply(candidate)
        );

        assertEquals(
                versionBefore,
                workerVersion(fixture)
        );

        assertEquals(1, activeJobs(fixture));

        assertEquals(
                "PENDING",
                discoveryReceiptStatus(report.reportId())
        );
    }

    @Test
    void shouldPreserveInconsistentCurrentGenerationForInvestigation() {

        Fixture fixture = createClaimedFixture();

        var candidate =
                receiveFailureCandidate(
                        fixture,
                        "TRANSIENT_FAILURE"
                );

        assertTrue(
                resultApplication.apply(candidate)
        );

        /*
         * Synthetic inconsistent receipt disposition.
         *
         * The attempt is finalized, but the receipt
         * has unexpectedly returned to PENDING.
         *
         * Reconciliation must not invent a new
         * application or retry transition.
         */

        assertEquals(
                1,

                jdbc.update(
                        """
                        UPDATE worker_result_inbox

                        SET status = 'PENDING',

                            processed_at = NULL,

                            version = version + 1

                        WHERE report_id = ?
                        """,

                        candidate.reportId()
                )
        );

        var inconsistent =
                findResultCandidate(candidate.reportId());

        assertResultDiagnosis(
                inconsistent,
                "OWNERSHIP_INCONSISTENT"
        );

        assertFalse(
                resultReconciliation.rejectSuperseded(
                        inconsistent
                )
        );

        assertTrue(
                retryService.discover(100).isEmpty()
        );

        assertEquals(
                "PENDING",
                discoveryReceiptStatus(candidate.reportId())
        );

        assertEquals(
                "FAILED",
                executionStatus(fixture)
        );

        assertWorkerSlots(fixture, 0);
    }

    @Test
    void shouldRejectSupersededHistoricalResultWithoutChangingReplacementOwnership() {

        Fixture first = createClaimedFixture();

        shiftOwnershipTime(first, 400, 330);

        var recovery =
                findLeaseRecoveryCandidate(first);

        assertTrue(
                leaseRecovery.recover(recovery)
        );

        Fixture second =
                requeueAndClaimNextGeneration(first, 1L);

        UUID historicalReportId =
                insertSupersededResultFixture(
                        first,
                        recovery.attemptRowId()
                );

        var historical =
                findResultCandidate(historicalReportId);

        long workerVersionBefore =
                workerVersion(second);

        assertResultDiagnosis(
                historical,
                "SUPERSEDED_OWNERSHIP"
        );

        assertFalse(
                resultApplication.apply(historical)
        );

        assertTrue(
                resultReconciliation.rejectSuperseded(
                        historical
                )
        );

        assertRejectedHistoricalResult(historical);

        assertFalse(
                resultReconciliation.rejectSuperseded(
                        historical
                )
        );

        assertRejectedHistoricalResult(historical);

        assertEquals(
                workerVersionBefore,

                workerVersion(second)
        );

        assertRetryOwnershipGeneration(second, 2, 2L);

        var report =
                receiveSuccessfulWorkerResult(second);

        assertTrue(
                resultApplication.apply(
                        findResultCandidate(report.reportId())
                )
        );

        assertCompletedRetryGeneration(second, 2);
    }

    @Test
    void shouldRejectStaleReconciliationCandidateAndAcceptRefreshedCandidate() {

        Fixture first = createClaimedFixture();

        shiftOwnershipTime(first, 400, 330);

        var recovery =
                findLeaseRecoveryCandidate(first);

        assertTrue(
                leaseRecovery.recover(recovery)
        );

        Fixture second =
                requeueAndClaimNextGeneration(first, 1L);

        UUID reportId =
                insertSupersededResultFixture(
                        first,
                        recovery.attemptRowId()
                );

        var stale =
                findResultCandidate(reportId);

        assertEquals(
                1,

                jdbc.update(
                        """
                        UPDATE worker_result_inbox

                        SET version = version + 1

                        WHERE report_id = ?
                        """,

                        reportId
                )
        );

        assertResultDiagnosis(
                stale,
                "STALE_OR_PROCESSED"
        );

        assertFalse(
                resultReconciliation.rejectSuperseded(stale)
        );

        assertEquals(
                "PENDING",
                discoveryReceiptStatus(reportId)
        );

        var refreshed =
                findResultCandidate(reportId);

        assertResultDiagnosis(
                refreshed,
                "SUPERSEDED_OWNERSHIP"
        );

        assertTrue(
                resultReconciliation.rejectSuperseded(
                        refreshed
                )
        );

        assertRejectedHistoricalResult(refreshed);

        assertRetryOwnershipGeneration(second, 2, 2L);
    }

    @Test
    void shouldRejectPreviouslyUnreceivedLateReportAfterRetryClaim() {

        Fixture first = createClaimedFixture();

        shiftOwnershipTime(first, 60, 330);

        /*
         * Construct a genuine report from the
         * original grant without submitting it.
         */
        var lateReport =
                bindingTestReportForRetry(first);

        assertEquals(
                1,

                jdbc.update(
                        """
                        UPDATE execution_leases

                        SET expires_at =
                                acquired_at
                                + interval '30 seconds',

                            version = version + 1

                        WHERE execution_id = ?
                        """,

                        first.executionRowId()
                )
        );

        var recovery =
                findLeaseRecoveryCandidate(first);

        assertTrue(
                leaseRecovery.recover(recovery)
        );

        Fixture second =
                requeueAndClaimNextGeneration(first, 1L);

        long workerVersionBefore =
                workerVersion(second);

        assertThrows(
                WorkerResultReceiptService
                        .OwnershipRejectedException.class,

                () -> resultReceipts.receive(

                        first.request().workerId(),

                        lateReport
                )
        );

        assertEquals(
                0L,

                jdbc.queryForObject(
                        """
                        SELECT count(*)

                        FROM worker_result_inbox

                        WHERE report_id = ?
                        """,

                        Long.class,

                        lateReport.reportId()
                )
        );

        assertEquals(
                workerVersionBefore,
                workerVersion(second)
        );

        assertRetryOwnershipGeneration(second, 2, 2L);
    }

    private void assertResultDiagnosis(

            DistributedWorkerResultDiscoveryService.Candidate
                    candidate,

            String expected
    ) {

        assertEquals(
                expected,

                resultReconciliation.inspect(candidate)
                        .name()
        );
    }

    private UUID insertSupersededResultFixture(
            Fixture previous,
            long previousAttemptId
    ) {

        UUID reportId = UUID.randomUUID();

        /*
         * Synthetic historical receipt.
         *
         * A normal late report is rejected by
         * WorkerResultReceiptService before insertion.
         *
         * This fixture models inconsistent durable
         * data requiring reconciliation.
         */

        assertEquals(
                1,

                jdbc.update(
                        """
                        INSERT INTO worker_result_inbox (

                            report_id,

                            assignment_event_id,

                            attempt_id,

                            execution_row_id,

                            worker_registry_id,

                            worker_instance_id,

                            fencing_token,

                            execution_version,

                            started_at,

                            finished_at,

                            reported_status,

                            error_code,

                            error_message
                        )

                        SELECT

                            ?,

                            a.assignment_event_id,

                            a.id,

                            a.execution_id,

                            a.worker_id,

                            a.worker_instance_id,

                            a.fencing_token,

                            i.expected_execution_version + 1,

                            a.started_at,

                            a.started_at,

                            'FAILED',

                            'TRANSIENT_FAILURE',

                            'Synthetic superseded result fixture'

                        FROM execution_attempts a

                        JOIN execution_assignment_intents i
                            ON i.event_id =
                               a.assignment_event_id

                        WHERE a.id = ?

                          AND a.execution_id = ?

                          AND a.status = 'ABANDONED'
                        """,

                        reportId,

                        previousAttemptId,

                        previous.executionRowId()
                )
        );

        return reportId;
    }

    private void assertRejectedHistoricalResult(

            DistributedWorkerResultDiscoveryService.Candidate
                    candidate
    ) {

        assertEquals(
                1L,

                jdbc.queryForObject(
                        """
                        SELECT count(*)

                        FROM worker_result_inbox

                        WHERE report_id = ?

                          AND status = 'REJECTED'

                          AND rejection_reason =
                              'SUPERSEDED_OWNERSHIP'

                          AND processed_at >= received_at

                          AND version = ?

                          AND reported_status = 'FAILED'

                          AND error_code =
                              'TRANSIENT_FAILURE'

                          AND fencing_token = ?
                        """,

                        Long.class,

                        candidate.reportId(),

                        candidate.receiptVersion() + 1,

                        candidate.fencingToken()
                )
        );

        assertEquals(
                1L,

                jdbc.queryForObject(
                        """
                        SELECT count(*)

                        FROM audit_logs

                        WHERE resource_type = 'EXECUTION'

                          AND resource_id = ?

                          AND action =
                              'WORKER_RESULT_REJECTED'

                          AND actor_identifier =
                              'taskmesh-distributed-result-reconciler'

                          AND metadata ->> 'reportId' = ?
                        """,

                        Long.class,

                        candidate.executionId().toString(),

                        candidate.reportId().toString()
                )
        );
    }


    private WorkerCancellationPoll.Response pollCancellation(
            Fixture fixture
    ) {

        return cancellationDelivery.poll(
                fixture.request().workerId(),
                fixture.request().workerInstanceId()
        );
    }

    private WorkerCancellationPoll.Command expectedCancellation(
            Fixture fixture
    ) {

        return jdbc.queryForObject(
                """
                SELECT a.id,
                       a.fencing_token

                FROM execution_attempts a

                WHERE a.execution_id = ?

                  AND a.status = 'RUNNING'
                """,

                (rs, rowNumber) ->
                        new WorkerCancellationPoll.Command(
                                fixture.executionId(),
                                rs.getLong("id"),
                                rs.getLong("fencing_token")
                        ),

                fixture.executionRowId()
        );
    }

    private void assertCancellationDiscoverable(
            Fixture fixture
    ) {

        assertEquals(
                List.of(expectedCancellation(fixture)),
                pollCancellation(fixture).commands()
        );
    }

    private void assertCancellationNotDiscoverable(
            Fixture fixture
    ) {

        assertTrue(
                pollCancellation(fixture)
                        .commands()
                        .isEmpty()
        );
    }

    private List<Object> cancellationSnapshot(
            Fixture fixture
    ) {

        List<Object> snapshot = new ArrayList<>();

        snapshot.add(jdbc.queryForMap(
                "SELECT * FROM job_executions WHERE id = ?",
                fixture.executionRowId()
        ));

        snapshot.add(jdbc.queryForList(
                """
                SELECT *
                FROM execution_attempts
                WHERE execution_id = ?
                ORDER BY id
                """,
                fixture.executionRowId()
        ));

        snapshot.add(jdbc.queryForList(
                """
                SELECT *
                FROM execution_leases
                WHERE execution_id = ?
                ORDER BY id
                """,
                fixture.executionRowId()
        ));

        snapshot.add(jdbc.queryForMap(
                "SELECT * FROM workers WHERE id = ?",
                fixture.workerRegistryId()
        ));

        snapshot.add(jdbc.queryForMap(
                """
                SELECT *
                FROM execution_assignment_intents
                WHERE event_id = ?
                """,
                fixture.request().assignmentEventId()
        ));

        snapshot.add(jdbc.queryForMap(
                """
                SELECT *
                FROM worker_assignment_inbox
                WHERE event_id = ?
                """,
                fixture.request().assignmentEventId()
        ));

        snapshot.add(jdbc.queryForList(
                """
                SELECT *
                FROM audit_logs
                WHERE resource_type = 'EXECUTION'
                  AND resource_id = ?
                ORDER BY id
                """,
                fixture.executionId().toString()
        ));

        snapshot.add(jdbc.queryForList(
                """
                SELECT *
                FROM outbox_events
                WHERE aggregate_id::text = ?
                ORDER BY id
                """,
                fixture.executionId().toString()
        ));

        snapshot.add(jdbc.queryForList(
                """
                SELECT *
                FROM worker_result_inbox
                WHERE execution_row_id = ?
                ORDER BY report_id
                """,
                fixture.executionRowId()
        ));

        return snapshot;
    }

    @Test
    void shouldDeliverOwnedCancellationThroughAuthenticatedApi()
            throws Exception {

        Fixture fixture = createFixture(
                CANCELLATION_API_WORKER
        );

        publish(fixture, true);

        var claim = claims.claim(
                fixture.request()
        ).orElseThrow();

        Long ownerId = jdbc.queryForObject(
                """
                SELECT created_by
                FROM jobs
                WHERE id = ?
                """,
                Long.class,
                fixture.jobId()
        );

        assertNotNull(ownerId);

        var owner = users.findById(ownerId)
                .orElseThrow();

        String token = cancellationJwtService
                .issueAccessToken(owner)
                .getTokenValue();

        MockMvc mvc = MockMvcBuilders
                .webAppContextSetup(cancellationApiContext)
                .apply(springSecurity())
                .build();

        // A normal running execution must not receive
        // cancellation commands.

        assertCancellationNotDiscoverable(fixture);

        // Request cancellation through the real user API.

        mvc.perform(
                post(
                        "/api/executions/"
                                + fixture.executionId()
                                + "/cancel"
                )
                .header(
                        "Authorization",
                        "Bearer " + token
                )
                .contentType(MediaType.APPLICATION_JSON)
                .content(
                        """
                        {"expectedVersion":%d}
                        """.formatted(
                                claim.executionVersion()
                        )
                )
        ).andExpect(status().isOk());

        assertEquals(
                "CANCEL_REQUESTED",
                executionStatus(fixture)
        );

        assertEquals(
                Long.valueOf(
                        claim.executionVersion() + 1
                ),
                jdbc.queryForObject(
                        """
                        SELECT version
                        FROM job_executions
                        WHERE id = ?
                        """,
                        Long.class,
                        fixture.executionRowId()
                )
        );

        var before = cancellationSnapshot(fixture);

        // Exercise the authenticated worker endpoint twice.
        // Polling must remain read-only and repeatable.

        for (int iteration = 0; iteration < 2; iteration++) {

            var response = mvc.perform(
                    post(WorkerCancellationPoll.PATH)
                            .param(
                                    "workerInstanceId",
                                    fixture.request()
                                            .workerInstanceId()
                                            .toString()
                            )
                            .header(
                                    "X-TaskMesh-Worker-Id",
                                    CANCELLATION_API_WORKER
                            )
                            .header(
                                    "X-TaskMesh-Worker-Secret",
                                    CANCELLATION_API_SECRET
                            )
            ).andExpect(
                    status().isOk()
            ).andReturn().getResponse();

            var decoded = resultJsonMapper.readValue(
                    response.getContentAsString(),
                    WorkerCancellationPoll.Response.class
            );

            assertEquals(
                    CANCELLATION_API_WORKER,
                    decoded.workerId()
            );

            assertEquals(
                    fixture.request().workerInstanceId(),
                    decoded.workerInstanceId()
            );

            assertEquals(
                    List.of(
                            new WorkerCancellationPoll.Command(
                                    fixture.executionId(),
                                    claim.attempt().attemptRowId(),
                                    claim.attempt().fencingToken()
                            )
                    ),
                    decoded.commands()
            );
        }

        assertEquals(
                before,
                cancellationSnapshot(fixture)
        );

        assertEquals(1, activeJobs(fixture));

        assertEquals(
                "CANCEL_REQUESTED",
                executionStatus(fixture)
        );
    }

    @Test
    void shouldNotDeliverCancellationForNormalRunningExecution() {

        Fixture fixture = createClaimedFixture();

        var before = cancellationSnapshot(fixture);

        assertCancellationNotDiscoverable(fixture);

        assertEquals(
                before,
                cancellationSnapshot(fixture)
        );
    }

    @Test
    void shouldNotDeliverForeignWorkerCancellation() {

        Fixture owner = createClaimedFixture();

        Fixture other = createClaimedFixture();

        requestResultCancellation(owner);

        assertCancellationDiscoverable(owner);

        assertCancellationNotDiscoverable(other);

        assertThrows(
                WorkerCancellationService
                        .StaleWorkerException.class,

                () -> cancellationDelivery.poll(
                        other.request().workerId(),
                        owner.request().workerInstanceId()
                )
        );
    }

    @Test
    void shouldNotDeliverCancellationToReplacementInstance() {

        Fixture fixture = createClaimedFixture();

        requestResultCancellation(fixture);

        assertCancellationDiscoverable(fixture);

        UUID replacement = UUID.randomUUID();

        assertEquals(
                1,
                jdbc.update(
                        """
                        UPDATE workers
                        SET instance_id = ?,
                            version = version + 1
                        WHERE id = ?
                        """,
                        replacement,
                        fixture.workerRegistryId()
                )
        );

        assertThrows(
                WorkerCancellationService
                        .StaleWorkerException.class,

                () -> pollCancellation(fixture)
        );

        assertTrue(
                cancellationDelivery.poll(
                        fixture.request().workerId(),
                        replacement
                ).commands().isEmpty()
        );
    }

    @Test
    void shouldNotDeliverCancellationForExpiredLease() {

        Fixture fixture = createClaimedFixture();

        shiftOwnershipTime(fixture, 400, 330);

        requestResultCancellation(fixture);

        assertEquals(
                Boolean.TRUE,
                jdbc.queryForObject(
                        """
                        SELECT expires_at <= clock_timestamp()
                        FROM execution_leases
                        WHERE execution_id = ?
                        """,
                        Boolean.class,
                        fixture.executionRowId()
                )
        );

        var before = cancellationSnapshot(fixture);

        assertCancellationNotDiscoverable(fixture);

        assertEquals(
                before,
                cancellationSnapshot(fixture)
        );
    }

    @Test
    void shouldNotDeliverCancellationForRevokedLease() {

        Fixture fixture = createClaimedFixture();

        requestResultCancellation(fixture);

        assertCancellationDiscoverable(fixture);

        assertEquals(
                1,
                jdbc.update(
                        """
                        UPDATE execution_leases
                        SET status = 'REVOKED',
                            released_at = clock_timestamp(),
                            release_reason = 'CONTROLLED_TEST_REVOCATION'
                        WHERE execution_id = ?
                        """,
                        fixture.executionRowId()
                )
        );

        var before = cancellationSnapshot(fixture);

        assertCancellationNotDiscoverable(fixture);

        assertEquals(
                before,
                cancellationSnapshot(fixture)
        );
    }

    @Test
    void shouldRejectCancellationWithUnexpectedExecutionVersion() {

        Fixture fixture = createClaimedFixture();

        requestResultCancellation(fixture);

        assertCancellationDiscoverable(fixture);

        assertEquals(
                1,
                jdbc.update(
                        """
                        UPDATE job_executions
                        SET version = version + 1
                        WHERE id = ?
                        """,
                        fixture.executionRowId()
                )
        );

        assertCancellationNotDiscoverable(fixture);
    }

    @Test
    void shouldRejectCancellationWithObsoleteAssignmentReceipt() {

        Fixture fixture = createClaimedFixture();

        requestResultCancellation(fixture);

        assertCancellationDiscoverable(fixture);

        assertEquals(
                1,
                jdbc.update(
                        """
                        UPDATE worker_assignment_inbox
                        SET status = 'OBSOLETE',
                            obsolete_reason = 'CONTROLLED_TEST'
                        WHERE event_id = ?
                        """,
                        fixture.request().assignmentEventId()
                )
        );

        assertCancellationNotDiscoverable(fixture);
    }

    @Test
    void shouldRejectCancellationWithoutClaimedAssignmentIntent() {

        Fixture fixture = createClaimedFixture();

        requestResultCancellation(fixture);

        assertCancellationDiscoverable(fixture);

        assertEquals(
                1,
                jdbc.update(
                        """
                        UPDATE execution_assignment_intents
                        SET status = 'OPEN',
                            closed_at = NULL,
                            close_reason = NULL,
                            version = version + 1
                        WHERE event_id = ?
                        """,
                        fixture.request().assignmentEventId()
                )
        );

        assertCancellationNotDiscoverable(fixture);
    }

    @Test
    void shouldDeliverOwnedCancellationWhileWorkerIsDraining() {

        Fixture fixture = createClaimedFixture();

        requestResultCancellation(fixture);

        assertEquals(
                1,
                jdbc.update(
                        """
                        UPDATE workers
                        SET status = 'DRAINING',
                            version = version + 1
                        WHERE id = ?
                        """,
                        fixture.workerRegistryId()
                )
        );

        var before = cancellationSnapshot(fixture);

        assertCancellationDiscoverable(fixture);

        assertEquals(1, activeJobs(fixture));

        assertEquals(
                before,
                cancellationSnapshot(fixture)
        );
    }

    @Test
    void shouldStopDeliveringAfterAuthorizedCancellationFinalization() {

        Fixture fixture = createClaimedFixture();

        // Establish an authorized durable result before
        // requesting cancellation.

        var report =
                receiveSuccessfulWorkerResult(fixture);

        var candidate =
                findResultCandidate(report.reportId());

        requestResultCancellation(fixture);

        assertCancellationDiscoverable(fixture);

        assertEquals(1, activeJobs(fixture));

        assertTrue(
                resultApplication.apply(candidate)
        );

        assertNonSuccessfulResultApplied(
                fixture,
                candidate,
                "CANCELLED",
                "CANCELLED",
                "CANCELLED",
                "EXECUTION_CANCELLED",
                2L
        );

        assertEquals(
                "CANCELLED",
                executionStatus(fixture)
        );

        assertEquals(0, activeJobs(fixture));

        assertCancellationNotDiscoverable(fixture);
    }

    @Test
    void shouldPreventMismatchedCancellationFencingIdentity() {

        Fixture fixture = createClaimedFixture();

        requestResultCancellation(fixture);

        assertCancellationDiscoverable(fixture);

        var before = cancellationSnapshot(fixture);

        jdbc.execute(
                (ConnectionCallback<Void>) connection -> {

                    assertFalse(connection.getAutoCommit());

                    var savepoint =
                            connection.setSavepoint();

                    try {

                        try (var statement =
                                connection.prepareStatement(
                                        """
                                        UPDATE execution_leases

                                        SET fencing_token =
                                                fencing_token + 1

                                        WHERE execution_id = ?
                                        """
                                )) {

                            statement.setLong(
                                    1,
                                    fixture.executionRowId()
                            );

                            SQLException rejected =
                                    assertThrows(
                                            SQLException.class,
                                            statement::executeUpdate
                                    );

                            // PostgreSQL foreign-key violation.
                            assertEquals(
                                    "23503",
                                    rejected.getSQLState()
                            );
                        }

                    } finally {

                        // PostgreSQL requires rollback to the
                        // savepoint after a constraint violation.
                        connection.rollback(savepoint);

                        connection.releaseSavepoint(savepoint);
                    }

                    return null;
                }
        );

        assertEquals(
                before,
                cancellationSnapshot(fixture)
        );

        assertCancellationDiscoverable(fixture);
    }


    private Fixture createClaimedFixture() {

        Fixture fixture = createFixture();

        publish(fixture, true);

        assertTrue(
                claims.claim(
                        fixture.request()
                ).isPresent()
        );

        return fixture;
    }

    private void assertGrantRejected(
            Fixture fixture
    ) {

        assertTrue(
                grants.findGrant(
                        fixture.request()
                ).isEmpty()
        );

        assertEquals(1, activeJobs(fixture));

        assertEquals(1L, countAttempts(fixture));

        assertEquals(1L, countLeases(fixture));

        assertEquals(1L, countAudits(fixture));

        assertEquals(1L, countOutboxEvents(fixture));
    }

    private void shiftOwnershipTime(
            Fixture fixture,
            int elapsedSeconds,
            int leaseDurationSeconds
    ) {

        OffsetDateTime started = jdbc.queryForObject(
                "SELECT clock_timestamp()",
                OffsetDateTime.class
        );

        assertNotNull(started);

        started = started.minusSeconds(
                elapsedSeconds
        );

        jdbc.update(
                """
                UPDATE job_executions
                SET scheduled_at = ?,
                    available_at = ?,
                    queued_at = ?,
                    started_at = ?
                WHERE id = ?
                """,

                started.minusSeconds(120),
                started.minusSeconds(60),
                started.minusSeconds(30),
                started,
                fixture.executionRowId()
        );

        jdbc.update(
                """
                UPDATE execution_attempts
                SET started_at = ?
                WHERE execution_id = ?
                """,

                started,
                fixture.executionRowId()
        );

        jdbc.update(
                """
                UPDATE execution_leases
                SET acquired_at = ?,
                    renewed_at = ?,
                    expires_at = ?
                WHERE execution_id = ?
                """,

                started,
                started,
                started.plusSeconds(
                        leaseDurationSeconds
                ),

                fixture.executionRowId()
        );
    }

    private Fixture createFixture() {

        return createFixture(
                "claim-coordinator-" + UUID.randomUUID()
        );
    }

    private Fixture createFixture(String workerId) {

        AppUser actor = new AppUser();

        actor.setEmail(
                UUID.randomUUID() + "@taskmesh.test"
        );

        actor.setFullName(
                "Distributed Claim Coordinator User"
        );

        actor.setPasswordHash("test-only-password-hash");
        actor.setRole(UserRole.OPERATOR);
        actor.setEnabled(true);

        actor = users.saveAndFlush(actor);

        Job job = new Job();

        job.setCreatedBy(actor.getId());
        job.setName("Distributed claim coordinator job");
        job.setDescription("Atomic distributed claim fixture");
        job.setJobType(JobType.SIMULATION);
        job.setPriority(JobPriority.NORMAL);
        job.setStatus(JobStatus.ACTIVE);
        job.setPayload(Map.of("durationMs", 500));
        job.setTimeoutSeconds(300);
        job.setMaxRetries(3);
        job.setRetryDelaySeconds(10);

        job = jobs.saveAndFlush(job);

        UUID instanceId = UUID.randomUUID();

        Long workerRegistryId = jdbc.queryForObject(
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
                    'Claim coordinator worker',
                    'ONLINE',
                    'test-1.0',
                    2,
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

        assertNotNull(workerRegistryId);

        UUID executionId = UUID.randomUUID();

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
                job.getId(),
                "{\"durationMs\":500}"
        );

        assertNotNull(executionRowId);

        UUID eventId = UUID.randomUUID();

        Fixture fixture = new Fixture(
                job.getId(),
                workerRegistryId,
                executionRowId,
                executionId,
                new ClaimRequest(
                        eventId,
                        workerId,
                        instanceId
                )
        );

        fixtures.add(fixture);

        insertAssignment(fixture, eventId, 0L);

        AssignmentIntentTestFixtures.authorizeReceipt(
                jdbc,
                eventId
        );

        return fixture;
    }

    private void insertAssignment(
            Fixture fixture,
            UUID eventId,
            long kafkaOffset
    ) {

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
                fixture.executionId(),
                fixture.jobId(),
                fixture.request().workerId(),
                fixture.request().workerInstanceId(),
                eventId,
                kafkaOffset
        );

        assertEquals(1, inserted);
    }

    private void publish(
            Fixture fixture,
            boolean accepting
    ) {

        var snapshot = new WorkerPresenceSnapshot(
                fixture.request().workerId(),
                fixture.request().workerInstanceId(),
                1L,
                2,
                0,
                2,
                0,
                accepting
        );

        assertEquals(
                WorkerPresenceRedisRepository
                        .UpdateResult.ACCEPTED,
                presence.update(snapshot, 60)
        );
    }

    private void assertClaimed(Fixture fixture) {

        assertEquals(
                "CLAIMED",

                AssignmentIntentTestFixtures.status(
                        jdbc,
                        fixture.request().assignmentEventId()
                )
        );

        assertEquals(1, activeJobs(fixture));

        assertEquals(1L, workerVersion(fixture));

        assertEquals(1L, countAttempts(fixture));

        assertEquals(1L, countLeases(fixture));

        assertEquals(1L, countAudits(fixture));

        assertEquals(1L, countOutboxEvents(fixture));

        assertEquals("RUNNING", executionStatus(fixture));

        assertEquals(
                "ACTIVE",
                jdbc.queryForObject(
                        """
                        SELECT status
                        FROM execution_leases
                        WHERE execution_id = ?
                        """,
                        String.class,
                        fixture.executionRowId()
                )
        );
    }

    private void assertUnclaimed(
            Fixture fixture,
            int expectedActiveJobs,
            long expectedVersion
    ) {

        assertEquals(
                expectedActiveJobs,
                activeJobs(fixture)
        );

        assertEquals(0L, workerVersion(fixture));

        assertEquals(0L, countAttempts(fixture));

        assertEquals(0L, countLeases(fixture));

        assertEquals(0L, countAudits(fixture));

        assertEquals(0L, countOutboxEvents(fixture));

        assertEquals("QUEUED", executionStatus(fixture));

        assertEquals(
                expectedVersion,
                jdbc.queryForObject(
                        """
                        SELECT version
                        FROM job_executions
                        WHERE id = ?
                        """,
                        Long.class,
                        fixture.executionRowId()
                )
        );
    }

    private int activeJobs(Fixture fixture) {

        return jdbc.queryForObject(
                "SELECT active_jobs FROM workers WHERE id = ?",
                Integer.class,
                fixture.workerRegistryId()
        );
    }

    private long workerVersion(Fixture fixture) {

        return jdbc.queryForObject(
                "SELECT version FROM workers WHERE id = ?",
                Long.class,
                fixture.workerRegistryId()
        );
    }

    private long countAttempts(Fixture fixture) {

        return jdbc.queryForObject(
                """
                SELECT count(*)
                FROM execution_attempts
                WHERE execution_id = ?
                """,
                Long.class,
                fixture.executionRowId()
        );
    }

    private long countLeases(Fixture fixture) {

        return jdbc.queryForObject(
                """
                SELECT count(*)
                FROM execution_leases
                WHERE execution_id = ?
                """,
                Long.class,
                fixture.executionRowId()
        );
    }

    private long countAudits(Fixture fixture) {

        return jdbc.queryForObject(
                """
                SELECT count(*)
                FROM audit_logs
                WHERE resource_type = 'EXECUTION'
                  AND resource_id = ?
                  AND action = 'EXECUTION_STARTED'
                """,
                Long.class,
                fixture.executionId().toString()
        );
    }

    private long countOutboxEvents(Fixture fixture) {

        return jdbc.queryForObject(
                """
                SELECT count(*)
                FROM outbox_events
                WHERE aggregate_id::text = ?
                  AND event_type = 'EXECUTION_STARTED'
                """,
                Long.class,
                fixture.executionId().toString()
        );
    }

    private String executionStatus(Fixture fixture) {

        return jdbc.queryForObject(
                """
                SELECT status
                FROM job_executions
                WHERE id = ?
                """,
                String.class,
                fixture.executionRowId()
        );
    }

    @org.springframework.beans.factory.annotation.Autowired
    private DistributedAssignmentIntentExpirationService
            runtimeCursorExpiration;

    @org.springframework.beans.factory.annotation.Autowired
    private DistributedAssignmentIntentObsolescenceService
            runtimeCursorObsolescence;

    @org.springframework.beans.factory.annotation.Autowired
    private DistributedExecutionLeaseRecoveryDiscoveryService
            runtimeCursorLeaseDiscovery;

    @org.springframework.beans.factory.annotation.Autowired
    private DistributedExecutionRetryService
            runtimeCursorRetry;

    @org.junit.jupiter.api.Test
    void shouldExecuteAllRuntimeRecoveryCursorQueries() {

        long after = Long.MAX_VALUE;

        org.junit.jupiter.api.Assertions.assertTrue(
                runtimeCursorExpiration
                        .discoverAfter(1, after).isEmpty()
        );

        org.junit.jupiter.api.Assertions.assertTrue(
                runtimeCursorObsolescence
                        .discoverAfter(1, after).isEmpty()
        );

        org.junit.jupiter.api.Assertions.assertTrue(
                runtimeCursorLeaseDiscovery
                        .discoverAfter(1, after).isEmpty()
        );

        org.junit.jupiter.api.Assertions.assertTrue(
                runtimeCursorRetry
                        .discoverAfter(1, after).isEmpty()
        );
    }


    @Autowired
    private DistributedWorkerClaimDiscoveryService
            workerClaimDiscovery;

    @Test
    void shouldDiscoverOnlyCurrentUnclaimedAssignment() {

        Fixture fixture = createFixture();

        publish(fixture, true);

        var request = fixture.request();

        assertEquals(
                List.of(request.assignmentEventId()),
                workerClaimDiscovery.discover(
                        request.workerId(),
                        request.workerInstanceId()
                )
        );

        assertTrue(
                workerClaimDiscovery.discover(
                        request.workerId(),
                        UUID.randomUUID()
                ).isEmpty()
        );

        assertTrue(
                workerClaimDiscovery.discover(
                        "unregistered-worker",
                        request.workerInstanceId()
                ).isEmpty()
        );

        assertTrue(
                claims.claim(request).isPresent()
        );

        assertTrue(
                workerClaimDiscovery.discover(
                        request.workerId(),
                        request.workerInstanceId()
                ).isEmpty()
        );
    }

    @Test
    void shouldExcludeExpiredAssignmentFromWorkerDiscovery() {

        Fixture fixture = createFixture();

        publish(fixture, true);

        var request = fixture.request();

        assertTrue(
                workerClaimDiscovery.discover(
                        request.workerId(),
                        request.workerInstanceId()
                ).contains(
                        request.assignmentEventId()
                )
        );

        int updated = jdbc.update(
                """
                UPDATE execution_assignment_intents

                SET created_at =
                        clock_timestamp() - interval '120 seconds',

                    expires_at =
                        clock_timestamp() - interval '60 seconds'

                WHERE event_id = ?
                  AND status = 'OPEN'
                """,

                request.assignmentEventId()
        );

        assertEquals(1, updated);

        assertTrue(
                workerClaimDiscovery.discover(
                        request.workerId(),
                        request.workerInstanceId()
                ).isEmpty()
        );

        assertTrue(
                claims.claim(request).isEmpty()
        );
    }


    @Autowired
    private WorkerLifecycleService retirementLifecycle;

    @Autowired
    private WorkerResultReceiptService retirementReceipts;

    @Autowired
    private DistributedWorkerResultDiscoveryService
            retirementResultDiscovery;

    @Autowired
    private DistributedWorkerResultApplicationService
            retirementResultApplication;

    @Autowired
    private EntityManager retirementEntityManager;


    private void assertDrainingRetirementRejected(
            Fixture fixture
    ) {

        retirementEntityManager.flush();

        retirementEntityManager.clear();

        var before = cancellationSnapshot(fixture);

        assertThrows(
                WorkerLifecycleService
                        .LifecycleConflictException.class,

                () -> retirementLifecycle.offline(
                        fixture.request().workerId(),
                        fixture.request().workerInstanceId()
                )
        );

        assertEquals(
                before,
                cancellationSnapshot(fixture)
        );

        assertEquals(
                "DRAINING",
                persistedDrainStatus(fixture)
        );
    }

    @Test
    void shouldBlockDrainingRetirementWithOpenIntent() {

        Fixture fixture = createFixture();

        drainOwnedWorker(fixture);

        assertEquals(
                0,
                activeJobs(fixture)
        );

        assertEquals(
                "OPEN",

                AssignmentIntentTestFixtures.status(
                        jdbc,
                        fixture.request().assignmentEventId()
                )
        );

        assertDrainingRetirementRejected(fixture);
    }

    @Test
    void shouldBlockDrainingRetirementWithRunningOwnership() {

        Fixture fixture = createClaimedFixture();

        drainOwnedWorker(fixture);

        assertEquals(
                1,
                activeJobs(fixture)
        );

        assertDrainingRetirementRejected(fixture);

        assertTrue(
                grants.findGrant(
                        fixture.request()
                ).isPresent()
        );
    }

    @Test
    void shouldBlockDrainingRetirementWithPendingResult() {

        Fixture fixture = createClaimedFixture();

        drainOwnedWorker(fixture);

        var report =
                receiveSuccessfulWorkerResult(fixture);

        assertEquals(
                "PENDING",

                jdbc.queryForObject(
                        """
                        SELECT status
                        FROM worker_result_inbox
                        WHERE report_id = ?
                        """,
                        String.class,
                        report.reportId()
                )
        );

        assertDrainingRetirementRejected(fixture);
    }

    @Test
    void shouldRetireDrainingWorkerAfterResultApplication() {

        Fixture fixture = createClaimedFixture();

        drainOwnedWorker(fixture);

        var report =
                receiveSuccessfulWorkerResult(fixture);

        var candidate =
                findResultCandidate(report.reportId());

        assertTrue(
                resultApplication.apply(candidate)
        );

        assertSuccessfullyApplied(
                fixture,
                candidate
        );

        retirementEntityManager.flush();

        retirementEntityManager.clear();

        assertEquals(
                "DRAINING",
                persistedDrainStatus(fixture)
        );

        assertEquals(
                0,
                activeJobs(fixture)
        );

        long originalVersion =
                workerVersion(fixture);

        var before =
                cancellationSnapshot(fixture);

        var response = retirementLifecycle.offline(
                fixture.request().workerId(),
                fixture.request().workerInstanceId()
        );

        assertEquals(
                WorkerStatus.OFFLINE,
                response.status()
        );

        retirementEntityManager.clear();

        assertEquals(
                "OFFLINE",
                persistedDrainStatus(fixture)
        );

        assertEquals(
                originalVersion + 1,
                workerVersion(fixture)
        );

        var after =
                cancellationSnapshot(fixture);

        assertEquals(
                before.size(),
                after.size()
        );

        for (int i = 0; i < before.size(); i++) {

            // Only the worker registry may change.
            if (i != 3) {

                assertEquals(
                        before.get(i),
                        after.get(i)
                );
            }
        }

        retirementLifecycle.offline(
                fixture.request().workerId(),
                fixture.request().workerInstanceId()
        );

        assertEquals(
                after,
                cancellationSnapshot(fixture)
        );

        assertTrue(
                grants.findGrant(
                        fixture.request()
                ).isEmpty()
        );
    }

    @Test
    void shouldBlockRetirementWithOpenAssignment() {

        Fixture fixture = createFixture();

        var request = fixture.request();

        assertThrows(

                WorkerLifecycleService
                        .LifecycleConflictException.class,

                () -> retirementLifecycle.offline(

                        request.workerId(),

                        request.workerInstanceId()
                )
        );
    }

    @Test
    void shouldBlockRetirementWithRunningOwnership() {

        Fixture fixture = createFixture();

        publish(fixture, true);

        assertTrue(
                claims.claim(fixture.request()).isPresent()
        );

        var request = fixture.request();

        assertThrows(

                WorkerLifecycleService
                        .LifecycleConflictException.class,

                () -> retirementLifecycle.offline(

                        request.workerId(),

                        request.workerInstanceId()
                )
        );
    }

    @Test
    void shouldBlockRetirementForIncorrectIncarnation() {

        Fixture fixture = createFixture();

        assertThrows(

                WorkerLifecycleService
                        .LifecycleConflictException.class,

                () -> retirementLifecycle.offline(

                        fixture.request().workerId(),

                        UUID.randomUUID()
                )
        );
    }

    @Test
    void shouldRetireWorkerAfterAppliedResult() {

        Fixture fixture = createFixture();

        publish(fixture, true);

        var request = fixture.request();

        assertTrue(
                claims.claim(request).isPresent()
        );

        var grant = grants.findGrant(request)
                .orElseThrow();

        UUID reportId = UUID.randomUUID();

        var report = WorkerExecutionResult.fromGrant(

                reportId,

                grant,

                grant.startedAt(),

                HandlerExecutionOutcome.success(

                        JobHandlerResult.success(

                                Map.of(
                                        "processed", true
                                )
                        )
                )
        );

        retirementReceipts.receive(

                request.workerId(),

                report
        );

        var candidate = retirementResultDiscovery

                .discover(100, null)

                .candidates()

                .stream()

                .filter(
                        item -> item.reportId()
                                .equals(reportId)
                )

                .findFirst()

                .orElseThrow();

        assertTrue(
                retirementResultApplication.apply(candidate)
        );

        retirementEntityManager.flush();

        retirementEntityManager.clear();

        assertEquals(

                "SUCCEEDED",

                jdbc.queryForObject(
                        """
                        SELECT status

                        FROM job_executions

                        WHERE id = ?
                        """,

                        String.class,

                        fixture.executionRowId()
                )
        );

        retirementLifecycle.offline(

                request.workerId(),

                request.workerInstanceId()
        );

        retirementEntityManager.clear();

        assertEquals(

                "OFFLINE",

                jdbc.queryForObject(
                        """
                        SELECT status

                        FROM workers

                        WHERE id = ?
                        """,

                        String.class,

                        fixture.workerRegistryId()
                )
        );

        UUID replacementInstance = UUID.randomUUID();

        var registration = JsonMapper.builder()

                .build()

                .readValue(

                        """
                        {
                            "workerId": "%s",
                            "instanceId": "%s",
                            "workerName": "Replacement worker",
                            "hostname": "localhost",
                            "softwareVersion": "test-1.0",
                            "maxConcurrentJobs": 2,
                            "heartbeatIntervalSeconds": 60,
                            "supportedJobTypes": ["SIMULATION"]
                        }
                        """.formatted(

                                request.workerId(),

                                replacementInstance
                        ),

                        WorkerRegistrationRequest.class
                );

        retirementLifecycle.replace(

                registration,

                request.workerInstanceId()
        );

        retirementEntityManager.clear();

        assertEquals(

                replacementInstance,

                jdbc.queryForObject(
                        """
                        SELECT instance_id

                        FROM workers

                        WHERE id = ?
                        """,

                        UUID.class,

                        fixture.workerRegistryId()
                )
        );

        assertEquals(

                request.workerInstanceId(),

                jdbc.queryForObject(
                        """
                        SELECT worker_instance_id

                        FROM execution_attempts

                        WHERE execution_id = ?
                        """,

                        UUID.class,

                        fixture.executionRowId()
                )
        );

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

        assertEquals(

                "APPLIED",

                jdbc.queryForObject(
                        """
                        SELECT status

                        FROM worker_result_inbox

                        WHERE report_id = ?
                        """,

                        String.class,

                        reportId
                )
        );

        assertEquals(

                "RELEASED",

                jdbc.queryForObject(
                        """
                        SELECT status

                        FROM execution_leases

                        WHERE execution_id = ?
                        """,

                        String.class,

                        fixture.executionRowId()
                )
        );

        assertTrue(

                grants.findGrant(request).isEmpty()
        );

        retirementLifecycle.ready(

                request.workerId(),

                replacementInstance
        );

        retirementEntityManager.clear();

        assertEquals(

                "ONLINE",

                jdbc.queryForObject(
                        """
                        SELECT status

                        FROM workers

                        WHERE id = ?
                        """,

                        String.class,

                        fixture.workerRegistryId()
                )
        );
    }


    @Test
    void shouldPersistLegacyFixedRetryDelay() {

        Fixture fixture = createClaimedFixture();

        verifyPersistedRetryDelay(
                fixture,
                10,
                10
        );
    }

    @Test
    void shouldPersistFirstExponentialRetryDelay() {

        Fixture fixture = createClaimedFixture();

        configureExponentialRetry(
                fixture,
                120,
                0
        );

        verifyPersistedRetryDelay(
                fixture,
                10,
                10
        );
    }

    @Test
    void shouldDoubleDelayForSecondExponentialRetry() {

        Fixture first = createClaimedFixture();

        configureExponentialRetry(
                first,
                120,
                0
        );

        applyRetryableFailure(
                first,
                "TRANSIENT_FAILURE"
        );

        Fixture second =
                requeueAndClaimNextGeneration(first, 1L);

        assertRetryOwnershipGeneration(
                second,
                2,
                2L
        );

        verifyPersistedRetryDelay(
                second,
                20,
                20
        );
    }

    @Test
    void shouldCapThirdExponentialRetryDelay() {

        Fixture first = createClaimedFixture();

        configureExponentialRetry(
                first,
                25,
                0
        );

        applyRetryableFailure(
                first,
                "TRANSIENT_FAILURE"
        );

        Fixture second =
                requeueAndClaimNextGeneration(first, 1L);

        applyRetryableFailure(
                second,
                "TRANSIENT_FAILURE"
        );

        Fixture third =
                requeueAndClaimNextGeneration(second, 2L);

        assertRetryOwnershipGeneration(
                third,
                3,
                3L
        );

        verifyPersistedRetryDelay(
                third,
                25,
                25
        );
    }

    @Test
    void shouldPersistBoundedJitterWithoutResampling() {

        Fixture fixture = createClaimedFixture();

        configureExponentialRetry(
                fixture,
                12,
                50
        );

        verifyPersistedRetryDelay(
                fixture,
                10,
                12
        );
    }

    private void configureExponentialRetry(
            Fixture fixture,
            int maximumDelay,
            int jitter
    ) {

        assertEquals(
                1,
                jdbc.update(
                        """
                        UPDATE job_executions

                        SET retry_strategy = 'EXPONENTIAL',

                            retry_max_delay_seconds = ?,

                            retry_jitter_percent = ?

                        WHERE id = ?
                        """,
                        maximumDelay,
                        jitter,
                        fixture.executionRowId()
                )
        );

        // The parent job deliberately retains its
        // original FIXED configuration.

        assertEquals(
                "FIXED",
                jdbc.queryForObject(
                        """
                        SELECT retry_strategy
                        FROM jobs
                        WHERE id = ?
                        """,
                        String.class,
                        fixture.jobId()
                )
        );
    }

    private void verifyPersistedRetryDelay(
            Fixture fixture,
            int minimumDelay,
            int maximumDelay
    ) {

        applyRetryableFailure(
                fixture,
                "TRANSIENT_FAILURE"
        );

        var candidate =
                findRetryCandidate(fixture);

        long previousEvents =
                countRetryEvent(
                        fixture,
                        "EXECUTION_RETRY_SCHEDULED"
                );

        assertTrue(
                retryService.advance(candidate)
        );

        assertEquals(
                "RETRY_SCHEDULED",
                executionStatus(fixture)
        );

        var nextRetryAt = jdbc.queryForObject(
                """
                SELECT next_retry_at
                FROM job_executions
                WHERE id = ?
                """,
                OffsetDateTime.class,
                fixture.executionRowId()
        );

        assertNotNull(nextRetryAt);

        var availableAt = jdbc.queryForObject(
                """
                SELECT available_at
                FROM job_executions
                WHERE id = ?
                """,
                OffsetDateTime.class,
                fixture.executionRowId()
        );

        assertEquals(
                nextRetryAt,
                availableAt
        );

        var delay = jdbc.queryForObject(
                """
                SELECT EXTRACT(
                    EPOCH FROM (
                        e.next_retry_at - o.occurred_at
                    )
                )

                FROM job_executions e

                JOIN LATERAL (

                    SELECT occurred_at

                    FROM outbox_events

                    WHERE aggregate_type = 'EXECUTION'

                      AND aggregate_id = e.execution_id::text

                      AND event_type =
                          'EXECUTION_RETRY_SCHEDULED'

                    ORDER BY occurred_at DESC, id DESC

                    LIMIT 1

                ) o ON true

                WHERE e.id = ?
                """,
                java.math.BigDecimal.class,
                fixture.executionRowId()
        );

        assertNotNull(delay);

        int actualDelay = delay.intValueExact();

        assertTrue(
                actualDelay >= minimumDelay,
                "Retry delay below minimum: " + actualDelay
        );

        assertTrue(
                actualDelay <= maximumDelay,
                "Retry delay exceeds maximum: " + actualDelay
        );

        assertEquals(
                previousEvents + 1,
                countRetryEvent(
                        fixture,
                        "EXECUTION_RETRY_SCHEDULED"
                )
        );

        // The same stale candidate cannot create
        // another retry or resample the jitter.

        assertFalse(
                retryService.advance(candidate)
        );

        assertEquals(
                nextRetryAt,
                jdbc.queryForObject(
                        """
                        SELECT next_retry_at
                        FROM job_executions
                        WHERE id = ?
                        """,
                        OffsetDateTime.class,
                        fixture.executionRowId()
                )
        );

        assertEquals(
                previousEvents + 1,
                countRetryEvent(
                        fixture,
                        "EXECUTION_RETRY_SCHEDULED"
                )
        );

        assertEquals(
                0,
                activeJobs(fixture)
        );

        assertEquals(
                (long) candidate.attemptNumber(),
                countAttempts(fixture)
        );

        assertEquals(
                1L,
                countLeases(fixture)
        );
    }


    @Test
    void shouldDiscoverWorkerClaimsInPriorityOrder() {

        Fixture low = createFixture();

        Fixture critical =
                createAdditionalWorkerExecution(low, 1L);

        Fixture high =
                createAdditionalWorkerExecution(low, 2L);

        Fixture normal =
                createAdditionalWorkerExecution(low, 3L);

        configureClaimPriority(low, JobPriority.LOW, 300);

        configureClaimPriority(
                critical, JobPriority.CRITICAL, 30
        );

        configureClaimPriority(high, JobPriority.HIGH, 60);

        configureClaimPriority(
                normal, JobPriority.NORMAL, 120
        );

        configureClaimExpiry(low, 60);
        configureClaimExpiry(normal, 120);
        configureClaimExpiry(high, 180);
        configureClaimExpiry(critical, 240);

        assertEquals(

                List.of(
                        critical.request().assignmentEventId(),
                        high.request().assignmentEventId(),
                        normal.request().assignmentEventId(),
                        low.request().assignmentEventId()
                ),

                workerClaimDiscovery.discover(
                        low.request().workerId(),
                        low.request().workerInstanceId()
                )
        );
    }


    @Test
    void shouldDiscoverEqualPriorityClaimsByAvailability() {

        Fixture newer = createFixture();

        Fixture older =
                createAdditionalWorkerExecution(newer, 1L);

        configureClaimPriority(
                newer, JobPriority.HIGH, 30
        );

        configureClaimPriority(
                older, JobPriority.HIGH, 180
        );

        configureClaimExpiry(newer, 60);
        configureClaimExpiry(older, 120);

        assertEquals(

                List.of(
                        older.request().assignmentEventId(),
                        newer.request().assignmentEventId()
                ),

                workerClaimDiscovery.discover(
                        newer.request().workerId(),
                        newer.request().workerInstanceId()
                )
        );
    }


    @Test
    void shouldBreakEqualPriorityAndAvailabilityTiesById() {

        Fixture first = createFixture();

        Fixture second =
                createAdditionalWorkerExecution(first, 1L);

        configureClaimPriority(
                first, JobPriority.HIGH, 60
        );

        configureClaimPriority(
                second, JobPriority.HIGH, 60
        );

        assertEquals(

                1,

                jdbc.update(
                        """
                        UPDATE job_executions

                        SET available_at = (
                            SELECT available_at
                            FROM job_executions
                            WHERE id = ?
                        )

                        WHERE id = ?
                        """,

                        first.executionRowId(),

                        second.executionRowId()
                )
        );

        configureClaimExpiry(first, 120);
        configureClaimExpiry(second, 60);

        assertTrue(
                first.executionRowId()
                        < second.executionRowId()
        );

        assertEquals(

                List.of(
                        first.request().assignmentEventId(),
                        second.request().assignmentEventId()
                ),

                workerClaimDiscovery.discover(
                        first.request().workerId(),
                        first.request().workerInstanceId()
                )
        );
    }


    @Test
    void shouldExcludeExpiredCriticalAssignmentBeforeLowPriority() {

        Fixture low = createFixture();

        Fixture critical =
                createAdditionalWorkerExecution(low, 1L);

        configureClaimPriority(
                low, JobPriority.LOW, 60
        );

        configureClaimPriority(
                critical, JobPriority.CRITICAL, 30
        );

        configureClaimExpiry(low, 120);

        assertEquals(

                1,

                jdbc.update(
                        """
                        UPDATE execution_assignment_intents

                        SET created_at =
                                clock_timestamp()
                                - interval '120 seconds',

                            expires_at =
                                clock_timestamp()
                                - interval '60 seconds'

                        WHERE event_id = ?
                          AND status = 'OPEN'
                        """,

                        critical.request().assignmentEventId()
                )
        );

        assertEquals(

                List.of(low.request().assignmentEventId()),

                workerClaimDiscovery.discover(
                        low.request().workerId(),
                        low.request().workerInstanceId()
                )
        );
    }


    private void configureClaimPriority(

            Fixture fixture,

            JobPriority priority,

            int waitingSeconds

    ) {

        assertEquals(

                1,

                jdbc.update(
                        """
                        UPDATE job_executions

                        SET priority = ?,

                            scheduled_at =
                                statement_timestamp()
                                - interval '600 seconds',

                            available_at =
                                statement_timestamp()
                                - (? * interval '1 second'),

                            queued_at =
                                statement_timestamp()
                                - interval '5 seconds'

                        WHERE id = ?
                          AND status = 'QUEUED'
                        """,

                        priority.name(),

                        waitingSeconds,

                        fixture.executionRowId()
                )
        );
    }


    private void configureClaimExpiry(

            Fixture fixture,

            int remainingSeconds

    ) {

        assertEquals(

                1,

                jdbc.update(
                        """
                        UPDATE execution_assignment_intents

                        SET expires_at =
                                clock_timestamp()
                                + (? * interval '1 second')

                        WHERE event_id = ?
                          AND status = 'OPEN'
                        """,

                        remainingSeconds,

                        fixture.request().assignmentEventId()
                )
        );
    }


    @Test
    void shouldPreventDispatchToUnsupportedWorker() {

        Fixture fixture = freshDispatchFixture();

        publish(fixture, true);

        changeWorkerCapabilities(
                fixture,
                "[\"CHECKSUM\"]"
        );

        var before = capabilitySafetySnapshot(fixture);

        assertTrue(
                dispatcher.dispatch(
                        dispatchRequestFor(fixture)
                ).isEmpty()
        );

        assertEquals(
                before,
                capabilitySafetySnapshot(fixture)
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

                        fixture.executionRowId()
                )
        );

        assertEquals(0, activeJobs(fixture));

        assertEquals(0L, countAttempts(fixture));

        assertEquals(0L, countLeases(fixture));
    }


    @Test
    void shouldPreventClaimAfterWorkerCapabilityRemoval() {

        Fixture fixture = createFixture();

        publish(fixture, true);

        var request = fixture.request();

        assertTrue(
                workerClaimDiscovery.discover(
                        request.workerId(),
                        request.workerInstanceId()
                ).contains(
                        request.assignmentEventId()
                )
        );

        changeWorkerCapabilities(
                fixture,
                "[\"CHECKSUM\"]"
        );

        var before = capabilitySafetySnapshot(fixture);

        assertFalse(
                workerClaimDiscovery.discover(
                        request.workerId(),
                        request.workerInstanceId()
                ).contains(
                        request.assignmentEventId()
                )
        );

        assertTrue(
                claims.claim(request).isEmpty()
        );

        assertEquals(
                before,
                capabilitySafetySnapshot(fixture)
        );

        assertEquals(0, activeJobs(fixture));

        assertEquals(0L, countAttempts(fixture));

        assertEquals(0L, countLeases(fixture));

        assertEquals(
                "OPEN",

                AssignmentIntentTestFixtures.status(
                        jdbc,
                        request.assignmentEventId()
                )
        );
    }


    @Test
    void shouldAllowClaimAfterCompatibleCapabilityRestoration() {

        Fixture fixture = createFixture();

        publish(fixture, true);

        var request = fixture.request();

        changeWorkerCapabilities(
                fixture,
                "[\"CHECKSUM\"]"
        );

        assertTrue(
                claims.claim(request).isEmpty()
        );

        assertEquals(0, activeJobs(fixture));

        assertEquals(0L, countAttempts(fixture));

        changeWorkerCapabilities(
                fixture,
                "[\"CHECKSUM\", \"SIMULATION\"]"
        );

        assertTrue(
                workerClaimDiscovery.discover(
                        request.workerId(),
                        request.workerInstanceId()
                ).contains(
                        request.assignmentEventId()
                )
        );

        assertTrue(
                claims.claim(request).isPresent()
        );

        assertEquals(1, activeJobs(fixture));

        assertEquals(1L, countAttempts(fixture));

        assertEquals(1L, countLeases(fixture));

        assertEquals(
                "RUNNING",
                executionStatus(fixture)
        );

        assertEquals(
                "CLAIMED",

                AssignmentIntentTestFixtures.status(
                        jdbc,
                        request.assignmentEventId()
                )
        );

        // A repeated claim must not establish
        // another attempt or reserve more capacity.

        assertTrue(
                claims.claim(request).isEmpty()
        );

        assertEquals(1, activeJobs(fixture));

        assertEquals(1L, countAttempts(fixture));

        assertEquals(1L, countLeases(fixture));
    }


    private void changeWorkerCapabilities(
            Fixture fixture,
            String supportedTypes
    ) {

        assertEquals(

                1,

                jdbc.update(
                        """
                        UPDATE workers

                        SET supported_job_types =
                                CAST(? AS jsonb),

                            version = version + 1,

                            updated_at = GREATEST(
                                updated_at,
                                clock_timestamp()
                            )

                        WHERE id = ?
                        """,

                        supportedTypes,

                        fixture.workerRegistryId()
                )
        );
    }


    private java.util.Map<String, Object>
    capabilitySafetySnapshot(Fixture fixture) {

        var snapshot =
                new java.util.LinkedHashMap<String, Object>();

        snapshot.put(
                "worker",

                jdbc.queryForMap(
                        "SELECT * FROM workers WHERE id = ?",

                        fixture.workerRegistryId()
                )
        );

        snapshot.put(
                "execution",

                jdbc.queryForMap(
                        "SELECT * FROM job_executions WHERE id = ?",

                        fixture.executionRowId()
                )
        );

        snapshot.put(
                "intents",

                jdbc.queryForList(
                        """
                        SELECT *
                        FROM execution_assignment_intents
                        WHERE execution_row_id = ?
                        ORDER BY event_id
                        """,

                        fixture.executionRowId()
                )
        );

        snapshot.put(
                "receipts",

                jdbc.queryForList(
                        """
                        SELECT *
                        FROM worker_assignment_inbox
                        WHERE execution_id = ?
                        ORDER BY event_id
                        """,

                        fixture.executionId()
                )
        );

        snapshot.put(
                "attemptCount",
                countAttempts(fixture)
        );

        snapshot.put(
                "leaseCount",
                countLeases(fixture)
        );

        snapshot.put(
                "auditCount",
                countAudits(fixture)
        );

        snapshot.put(
                "outboxCount",
                countOutboxEvents(fixture)
        );

        return snapshot;
    }


    @Autowired
    private com.taskmesh.backend.worker.presence
            .WorkerCandidateSelectionService
            capacityAwareSelection;


    @Test
    void shouldReduceDispatchCapacityForOpenAssignments() {

        Fixture first = createFixture();

        publish(first, true);

        var result = capacityAwareSelection.select(
                JobType.SIMULATION,
                100
        );

        var candidate = result.candidates()
                .stream()
                .filter(worker ->
                        worker.workerId().equals(
                                first.request().workerId()
                        )
                )
                .findFirst()
                .orElseThrow();

        assertEquals(1, candidate.availableSlots());

        assertEquals(0, activeJobs(first));

        assertEquals(0L, countAttempts(first));

        createAdditionalWorkerExecution(
                first,
                1L
        );

        var saturated = capacityAwareSelection.select(
                JobType.SIMULATION,
                100
        );

        assertFalse(
                saturated.candidates()
                        .stream()
                        .anyMatch(worker ->
                                worker.workerId().equals(
                                        first.request().workerId()
                                )
                        )
        );

        assertEquals(0, activeJobs(first));
    }


    @Test
    void shouldRetainExpiredOpenAssignmentCommitment() {

        Fixture fixture = createFixture();

        publish(fixture, true);

        assertEquals(

                1,

                jdbc.update(
                        """
                        UPDATE execution_assignment_intents

                        SET created_at =
                            clock_timestamp()
                            - interval '120 seconds',

                            expires_at =
                            clock_timestamp()
                            - interval '60 seconds'

                        WHERE event_id = ?
                          AND status = 'OPEN'
                        """,

                        fixture.request()
                                .assignmentEventId()
                )
        );

        var result = capacityAwareSelection.select(
                JobType.SIMULATION,
                100
        );

        var candidate = result.candidates()
                .stream()
                .filter(worker ->
                        worker.workerId().equals(
                                fixture.request().workerId()
                        )
                )
                .findFirst()
                .orElseThrow();

        assertEquals(1, candidate.availableSlots());

        assertEquals(
                "OPEN",

                AssignmentIntentTestFixtures.status(
                        jdbc,

                        fixture.request()
                                .assignmentEventId()
                )
        );

        assertEquals(0, activeJobs(fixture));
    }


    @Test
    void shouldNotDoubleCountClaimedAssignmentAndActiveJob() {

        Fixture fixture = createFixture();

        publish(fixture, true);

        assertTrue(
                claims.claim(fixture.request())
                        .isPresent()
        );

        assertEquals(1, activeJobs(fixture));

        assertEquals(
                "CLAIMED",

                AssignmentIntentTestFixtures.status(
                        jdbc,

                        fixture.request()
                                .assignmentEventId()
                )
        );

        var result = capacityAwareSelection.select(
                JobType.SIMULATION,
                100
        );

        var candidate = result.candidates()
                .stream()
                .filter(worker ->
                        worker.workerId().equals(
                                fixture.request().workerId()
                        )
                )
                .findFirst()
                .orElseThrow();

        assertEquals(1, candidate.availableSlots());

        assertEquals(1L, countAttempts(fixture));

        assertEquals(1L, countLeases(fixture));
    }


    @Test
    void shouldRestoreDispatchCapacityAfterIntentExpiration() {

        Fixture fixture = createFixture();

        publish(fixture, true);

        assertEquals(
                1,
                observedDispatchSlots(fixture)
        );

        UUID event =
                fixture.request().assignmentEventId();

        AssignmentIntentTestFixtures.expire(
                jdbc,
                event
        );

        // Expiration time alone must not release
        // the durable OPEN assignment commitment.

        assertEquals(
                1,
                observedDispatchSlots(fixture)
        );

        var candidate =
                expirationCandidate(fixture);

        assertTrue(
                expiration.expire(candidate)
        );

        assertEquals(
                "EXPIRED",

                AssignmentIntentTestFixtures.status(
                        jdbc,
                        event
                )
        );

        assertEquals(
                2,
                observedDispatchSlots(fixture)
        );

        // Duplicate closure must not create capacity.

        assertFalse(
                expiration.expire(candidate)
        );

        assertEquals(
                2,
                observedDispatchSlots(fixture)
        );

        assertEquals(0, activeJobs(fixture));

        assertEquals(0L, countAttempts(fixture));

        assertEquals(0L, countLeases(fixture));
    }


    @Test
    void shouldRestoreDispatchCapacityAfterIntentObsolescence() {

        Fixture fixture = createFixture();

        publish(fixture, true);

        assertEquals(
                1,
                observedDispatchSlots(fixture)
        );

        assertEquals(

                1,

                jdbc.update(
                        """
                        UPDATE jobs

                        SET status = 'PAUSED',
                            version = version + 1

                        WHERE id = ?
                        """,

                        fixture.jobId()
                )
        );

        // Until durable closure, the assignment
        // still occupies dispatch capacity.

        assertEquals(
                1,
                observedDispatchSlots(fixture)
        );

        assertObsoleteClosure(
                fixture,

                DistributedAssignmentIntentObsolescenceService
                        .Reason.JOB_NOT_ACTIVE
        );

        assertEquals(
                2,
                observedDispatchSlots(fixture)
        );

        assertEquals(0, activeJobs(fixture));

        assertEquals(0L, countAttempts(fixture));

        assertEquals(0L, countLeases(fixture));
    }


    @Test
    void shouldRespectOutstandingCapacityAcrossPlanningBatches() {

        Fixture existing = createFixture();

        publish(existing, true);

        Fixture first =
                createUnassignedCapacityFixture(
                        existing,
                        1L
                );

        Fixture second =
                createUnassignedCapacityFixture(
                        existing,
                        2L
                );

        assertEquals(
                1,
                observedDispatchSlots(existing)
        );

        // One OPEN commitment already exists,
        // leaving only one additional dispatch slot.

        var initialPlan = planner.plan(
                100,
                100,
                null
        );

        assertEquals(2, initialPlan.discovered());

        assertEquals(1, initialPlan.planned());

        assertEquals(1, initialPlan.deferred());

        var selected = initialPlan.decisions()
                .stream()
                .filter(decision -> decision.planned())
                .findFirst()
                .orElseThrow();

        var dispatchRequest =
                DistributedDispatchEligibilityService
                        .DispatchRequest.from(selected);

        var dispatched = dispatcher.dispatch(
                dispatchRequest
        ).orElseThrow();

        assertEquals(
                "OPEN",

                AssignmentIntentTestFixtures.status(
                        jdbc,
                        dispatched.event().eventId()
                )
        );

        assertEquals(
                0,
                observedDispatchSlots(existing)
        );

        // A new planning batch must observe
        // both durable outstanding assignments.

        var nextPlan = planner.plan(
                100,
                100,
                null
        );

        assertEquals(1, nextPlan.discovered());

        assertEquals(0, nextPlan.planned());

        assertEquals(1, nextPlan.deferred());

        assertEquals(
                2L,
                outstandingCapacityIntents(existing)
        );

        assertEquals(0, activeJobs(existing));

        // Close the original commitment and
        // verify that planning resumes.

        AssignmentIntentTestFixtures.expire(
                jdbc,

                existing.request()
                        .assignmentEventId()
        );

        assertTrue(
                expiration.expire(
                        expirationCandidate(existing)
                )
        );

        assertEquals(
                1,
                outstandingCapacityIntents(existing)
        );

        assertEquals(
                1,
                observedDispatchSlots(existing)
        );

        var recoveredPlan = planner.plan(
                100,
                100,
                null
        );

        assertEquals(2, recoveredPlan.discovered());

        assertEquals(1, recoveredPlan.planned());

        assertEquals(1, recoveredPlan.deferred());

        assertEquals(0, activeJobs(existing));

        assertEquals(0L, countAttempts(first));

        assertEquals(0L, countAttempts(second));
    }


    private int observedDispatchSlots(
            Fixture fixture
    ) {

        return capacityAwareSelection.select(
                        JobType.SIMULATION,
                        100
                )
                .candidates()
                .stream()
                .filter(worker ->
                        worker.workerId().equals(
                                fixture.request().workerId()
                        )

                        && worker.workerInstanceId().equals(
                                fixture.request().workerInstanceId()
                        )
                )
                .mapToInt(worker ->
                        worker.availableSlots()
                )
                .findFirst()
                .orElse(0);
    }


    private long outstandingCapacityIntents(
            Fixture fixture
    ) {

        return jdbc.queryForObject(
                """
                SELECT COUNT(*)

                FROM execution_assignment_intents

                WHERE worker_registry_id = ?
                  AND worker_instance_id = ?
                  AND status = 'OPEN'
                """,

                Long.class,

                fixture.workerRegistryId(),

                fixture.request().workerInstanceId()
        );
    }


    private Fixture createUnassignedCapacityFixture(
            Fixture existing,
            long kafkaOffset
    ) {

        Fixture fixture =
                createAdditionalWorkerExecution(
                        existing,
                        kafkaOffset
                );

        UUID event =
                fixture.request().assignmentEventId();

        // Remove synthetic assignment authorization
        // from this test fixture so that the real
        // planner and dispatcher create its assignment.

        assertEquals(
                1,

                jdbc.update(
                        """
                        DELETE FROM execution_assignment_intents
                        WHERE event_id = ?
                        """,

                        event
                )
        );

        assertEquals(
                1,

                jdbc.update(
                        """
                        DELETE FROM outbox_events
                        WHERE event_id = ?
                        """,

                        event
                )
        );

        assertEquals(
                1,

                jdbc.update(
                        """
                        DELETE FROM worker_assignment_inbox
                        WHERE event_id = ?
                        """,

                        event
                )
        );

        assertTrue(isDiscoverable(fixture));

        return fixture;
    }


    @Test
    void shouldDiscoverAgedWorkerAssignmentBeforeNewCritical() {

        Fixture low = createFixture();

        Fixture critical =
                createAdditionalWorkerExecution(
                        low,
                        1L
                );

        publish(low, true);

        OffsetDateTime reference =
                jdbc.queryForObject(
                        "SELECT clock_timestamp()",
                        OffsetDateTime.class
                );

        assertNotNull(reference);

        configureAgedAssignment(
                low,
                JobPriority.LOW,
                reference.minusSeconds(240)
        );

        configureAgedAssignment(
                critical,
                JobPriority.CRITICAL,
                reference.minusSeconds(5)
        );

        var agedDiscovery =
                new DistributedWorkerClaimDiscoveryService(
                        jdbc,
                        true
                );

        var request = low.request();

        var assignments = agedDiscovery.discover(
                request.workerId(),
                request.workerInstanceId()
        );

        assertEquals(
                List.of(

                        low.request()
                                .assignmentEventId(),

                        critical.request()
                                .assignmentEventId()
                ),

                assignments
        );

        assertEquals(0, activeJobs(low));

        assertEquals(0L, countAttempts(low));

        assertEquals(0L, countAttempts(critical));

        assertTrue(
                claims.claim(low.request()).isPresent()
        );

        assertEquals(1, activeJobs(low));

        assertEquals(
                "RUNNING",
                executionStatus(low)
        );

        assertEquals(
                "QUEUED",
                executionStatus(critical)
        );
    }


    private void configureAgedAssignment(
            Fixture fixture,
            JobPriority priority,
            OffsetDateTime eligibleSince
    ) {

        assertEquals(

                1,

                jdbc.update(
                        """
                        UPDATE job_executions

                        SET priority = ?,

                            scheduled_at = ?,

                            available_at = ?,

                            queued_at = ?

                        WHERE id = ?
                        """,

                        priority.name(),

                        eligibleSince.minusSeconds(60),

                        eligibleSince,

                        eligibleSince,

                        fixture.executionRowId()
                )
        );
    }


    @Autowired
    private ExecutionQueueAdmissionPolicy
            retryBackpressureAdmission;

    @Autowired
    private ExecutionLifecycleService
            retryBackpressureLifecycle;


    @Test
    void shouldDeferDistributedRetryUntilQueueCapacityRecovers() {

        assertEquals(
                "taskmesh_test",

                jdbc.queryForObject(
                        "SELECT current_database()",
                        String.class
                )
        );

        int limit =
                retryBackpressureAdmission.maximumQueued();

        assertTrue(
                limit >= 1 && limit <= 1000,

                "Run this regression with a bounded "
                        + "positive queue admission limit"
        );

        Fixture fixture = createClaimedFixture();

        applyRetryableFailure(
                fixture,
                "TRANSIENT_FAILURE"
        );

        var failed = findRetryCandidate(fixture);

        assertTrue(
                retryService.advance(failed)
        );

        assertRetryScheduled(
                fixture,
                failed
        );

        makeRetryDue(fixture);

        var due = findRetryCandidate(fixture);

        assertEquals(
                "RETRY_SCHEDULED",
                due.status()
        );

        assertEquals(
                0L,
                retryBackpressureQueuedCount()
        );

        // Populate the isolated test queue to
        // the configured admission threshold.

        assertEquals(

                limit,

                jdbc.update(
                        """
                        INSERT INTO job_executions (

                            job_id,
                            trigger_type,
                            status,
                            job_type,
                            priority,
                            timeout_seconds,
                            max_retries,
                            retry_delay_seconds,
                            attempt_count,
                            execution_engine,
                            scheduled_at,
                            available_at,
                            queued_at
                        )

                        SELECT

                            ?,
                            'DEPENDENCY',
                            'QUEUED',
                            'SIMULATION',
                            'NORMAL',
                            300,
                            3,
                            10,
                            0,
                            'LOCAL',

                            statement_timestamp()
                                - interval '120 seconds',

                            statement_timestamp()
                                - interval '60 seconds',

                            statement_timestamp()
                                - interval '30 seconds'

                        FROM generate_series(1, ?)
                        """,

                        fixture.jobId(),

                        limit
                )
        );

        assertEquals(
                (long) limit,
                retryBackpressureQueuedCount()
        );

        var before = jdbc.queryForMap(
                """
                SELECT *

                FROM job_executions

                WHERE id = ?
                """,

                fixture.executionRowId()
        );

        long queuedEventsBefore = countRetryEvent(
                fixture,
                "EXECUTION_QUEUED"
        );

        long workerVersionBefore =
                workerVersion(fixture);

        // Repeated admission attempts must not
        // alter retry state or create new events.

        for (int attempt = 0; attempt < 3; attempt++) {

            assertFalse(
                    retryService.advance(due)
            );

            assertEquals(

                    before,

                    jdbc.queryForMap(
                            """
                            SELECT *

                            FROM job_executions

                            WHERE id = ?
                            """,

                            fixture.executionRowId()
                    )
            );

            assertEquals(
                    (long) limit,
                    retryBackpressureQueuedCount()
            );

            assertEquals(

                    queuedEventsBefore,

                    countRetryEvent(
                            fixture,
                            "EXECUTION_QUEUED"
                    )
            );
        }

        assertEquals(
                workerVersionBefore,
                workerVersion(fixture)
        );

        assertEquals(0, activeJobs(fixture));

        assertEquals(1L, countAttempts(fixture));

        assertEquals(1L, countLeases(fixture));

        // Release one queue slot through the real
        // local execution lifecycle claim path.

        Long fillerId = jdbc.queryForObject(
                """
                SELECT MIN(id)

                FROM job_executions

                WHERE job_id = ?

                  AND status = 'QUEUED'

                  AND id <> ?
                """,

                Long.class,

                fixture.jobId(),

                fixture.executionRowId()
        );

        assertNotNull(fillerId);

        OffsetDateTime reference = jdbc.queryForObject(
                "SELECT clock_timestamp()",

                OffsetDateTime.class
        );

        assertNotNull(reference);

        assertTrue(

                retryBackpressureLifecycle.claim(
                        fixture.jobId(),

                        fillerId,

                        reference.toInstant()
                ).isPresent()
        );

        assertEquals(
                (long) limit - 1,
                retryBackpressureQueuedCount()
        );

        // The original retry candidate must remain
        // valid because admission denial did not
        // modify its state or execution version.

        assertTrue(
                retryService.advance(due)
        );

        assertRetryRequeued(
                fixture,
                due
        );

        assertEquals(
                (long) limit,
                retryBackpressureQueuedCount()
        );

        assertEquals(

                queuedEventsBefore + 1,

                countRetryEvent(
                        fixture,
                        "EXECUTION_QUEUED"
                )
        );

        assertFalse(
                retryService.advance(due)
        );

        assertEquals(1L, countAttempts(fixture));

        assertEquals(1L, countLeases(fixture));

        assertEquals(0, activeJobs(fixture));

        assertEquals(
                workerVersionBefore,
                workerVersion(fixture)
        );
    }


    private long retryBackpressureQueuedCount() {

        return jdbc.queryForObject(
                """
                SELECT COUNT(*)

                FROM job_executions

                WHERE status = 'QUEUED'
                """,

                Long.class
        );
    }


    @Test
    void shouldReceiveSuccessfulResultAfterCancellationRequest() {

        Fixture fixture = createClaimedFixture();

        var grant = grants.findGrant(
                fixture.request()
        ).orElseThrow();

        var outcome =
                com.taskmesh.common.execution
                        .HandlerExecutionOutcome.success(
                                com.taskmesh.common.execution
                                        .JobHandlerResult.success(
                                                java.util.Map.of(
                                                        "status",
                                                        "completed",
                                                        "processedRecords",
                                                        42
                                                )
                                        )
                        );

        var report =
                com.taskmesh.common.execution
                        .WorkerExecutionResult.fromGrant(
                                java.util.UUID.randomUUID(),
                                grant,
                                grant.startedAt(),
                                outcome
                        );

        requestResultCancellation(fixture);

        assertEquals(
                WorkerResultReceiptService
                        .Disposition.DURABLY_RECEIVED,

                resultReceipts.receive(
                        fixture.request().workerId(),
                        report
                )
        );

        var candidate = findResultCandidate(
                report.reportId()
        );

        assertTrue(
                resultApplication.apply(candidate)
        );

        assertNonSuccessfulResultApplied(
                fixture,
                candidate,
                "CANCELLED",
                "CANCELLED",
                "CANCELLED",
                "EXECUTION_CANCELLED",
                2L
        );

        assertEquals(
                WorkerResultReceiptService
                        .Disposition.DURABLE_DUPLICATE,

                resultReceipts.receive(
                        fixture.request().workerId(),
                        report
                )
        );

        assertFalse(
                resultApplication.apply(candidate)
        );
    }

    @Test
    void shouldRejectResultAfterUnrelatedAdditionalVersionChange() {

        Fixture fixture = createClaimedFixture();

        var report = bindingTestReport(fixture);

        requestResultCancellation(fixture);

        assertEquals(
                1,
                jdbc.update(
                        """
                        UPDATE job_executions

                        SET version = version + 1

                        WHERE id = ?
                        """,
                        fixture.executionRowId()
                )
        );

        assertThrows(
                WorkerResultReceiptService
                        .OwnershipRejectedException.class,

                () -> resultReceipts.receive(
                        fixture.request().workerId(),
                        report
                )
        );

        assertEquals(
                0L,
                bindingResultCount(report.attemptId())
        );
    }

    @Test
    void shouldRejectResultClaimingCancellationVersionAsOwnershipVersion() {

        Fixture fixture = createClaimedFixture();

        var original = bindingTestReport(fixture);

        requestResultCancellation(fixture);

        var invalid =
                new com.taskmesh.common.execution
                        .WorkerExecutionResult(
                                java.util.UUID.randomUUID(),
                                original.assignmentEventId(),
                                original.executionId(),
                                original.jobId(),
                                original.attemptId(),
                                original.attemptNumber(),
                                original.workerId(),
                                original.workerInstanceId(),
                                original.fencingToken(),
                                original.executionVersion() + 1,
                                original.startedAt(),
                                original.finishedAt(),
                                original.outcome()
                        );

        assertThrows(
                WorkerResultReceiptService
                        .OwnershipRejectedException.class,

                () -> resultReceipts.receive(
                        fixture.request().workerId(),
                        invalid
                )
        );

        assertEquals(
                0L,
                bindingResultCount(original.attemptId())
        );
    }


    @Test
    void shouldPreserveDistributedOwnershipAuditIdentityAfterSanitization() {

        Fixture fixture = createFixture();

        publish(fixture, true);

        var claim = claims.claim(
                fixture.request()
        ).orElseThrow();

        assertClaimed(fixture);

        assertEquals(
                1L,

                jdbc.queryForObject(
                        """
                        SELECT COUNT(*)
                        FROM audit_logs
                        WHERE resource_type = 'EXECUTION'
                          AND resource_id = ?
                          AND action = 'EXECUTION_STARTED'
                          AND actor_type = 'SYSTEM'
                          AND actor_identifier =
                              'taskmesh-distributed-executor'
                          AND outcome = 'SUCCESS'
                          AND new_state ->> 'status' = 'RUNNING'
                          AND metadata ->> 'workerId' = ?
                          AND metadata ->> 'workerInstanceId' = ?
                          AND metadata ->> 'assignmentEventId' = ?
                          AND metadata ->> 'attemptId' = ?
                          AND metadata ->> 'attemptNumber' = '1'
                          AND metadata ->> 'leaseId' = ?
                          AND jsonb_typeof(
                              metadata -> 'fencingToken'
                          ) = 'number'
                          AND (metadata ->> 'fencingToken')::bigint = ?
                        """,
                        Long.class,

                        fixture.executionId().toString(),

                        fixture.request().workerId(),

                        fixture.request()
                                .workerInstanceId().toString(),

                        fixture.request()
                                .assignmentEventId().toString(),

                        String.valueOf(
                                claim.attempt().attemptRowId()
                        ),

                        claim.lease().leaseId().toString(),

                        claim.attempt().fencingToken()
                )
        );

        assertEquals(
                "RUNNING",
                executionStatus(fixture)
        );

        assertEquals(1, activeJobs(fixture));
    }

    @Test
    void shouldRedactDistributedFailureMessageWithoutChangingExecutionOutcome() {

        Fixture fixture = createClaimedFixture();

        var candidate = receiveFailureCandidate(
                fixture,
                "TRANSIENT_FAILURE"
        );

        assertTrue(
                resultApplication.apply(candidate)
        );

        assertNonSuccessfulResultApplied(
                fixture,
                candidate,
                "FAILED",
                "FAILED",
                "TRANSIENT_FAILURE",
                "EXECUTION_FAILED",
                1L
        );

        String executionError =
                jdbc.queryForObject(
                        """
                        SELECT error_message
                        FROM job_executions
                        WHERE id = ?
                        """,
                        String.class,
                        fixture.executionRowId()
                );

        assertNotNull(executionError);

        assertTrue(
                executionError.startsWith(
                        "TRANSIENT_FAILURE:"
                )
        );

        assertNotEquals(
                "[REDACTED]",
                executionError
        );

        assertEquals(
                1L,
                jdbc.queryForObject(
                        """
                        SELECT COUNT(*)
                        FROM audit_logs
                        WHERE resource_type = 'EXECUTION'
                          AND resource_id = ?
                          AND action = 'EXECUTION_FAILED'
                          AND actor_identifier =
                              'taskmesh-distributed-result-applier'
                          AND outcome = 'FAILURE'
                          AND new_state ->> 'status' = 'FAILED'
                          AND new_state ->> 'errorMessage' =
                              '[REDACTED]'
                          AND metadata ->> 'errorCode' =
                              'TRANSIENT_FAILURE'
                          AND metadata ->> 'retryPending' = 'true'
                          AND jsonb_typeof(
                              metadata -> 'fencingToken'
                          ) = 'number'
                        """,
                        Long.class,
                        fixture.executionId().toString()
                )
        );

        String auditRow = jdbc.queryForObject(
                """
                SELECT to_jsonb(a)::text
                FROM audit_logs a
                WHERE resource_type = 'EXECUTION'
                  AND resource_id = ?
                  AND action = 'EXECUTION_FAILED'
                """,
                String.class,
                fixture.executionId().toString()
        );

        assertNotNull(auditRow);

        assertFalse(
                auditRow.contains(executionError),
                "Raw execution error reached the audit record"
        );

        assertFalse(
                auditRow.contains(
                        "Controlled worker outcome test"
                ),
                "Raw worker failure details reached the audit record"
        );

        assertEquals(
                0,
                activeJobs(fixture)
        );

        assertFalse(
                resultApplication.apply(candidate)
        );
    }
}
