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

    private static final String NAMESPACE =
            "test-claim-" + UUID.randomUUID()
                    .toString().substring(0, 8);

    @DynamicPropertySource
    static void configure(DynamicPropertyRegistry registry) {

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
    private DistributedExecutionGrantService grants;

    @Autowired
    private DistributedExecutionDiscoveryService discovery;

    @Autowired
    private DistributedAssignmentPlanningService planner;

    @Autowired
    private DistributedAssignmentDispatchService dispatcher;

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

        String workerId =
                "claim-coordinator-" + UUID.randomUUID();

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
}
