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
                                    "DELETE FROM workers WHERE id = ?",
                                    worker.id()
                            );
                        }

                        if (jobId != null) {

                            jdbc.update(
                                    "DELETE FROM jobs WHERE id = ?",
                                    jobId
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

    private RaceResult raceOperations(
            BooleanSupplier first,
            BooleanSupplier second,
            boolean rollbackFirst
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

                                return second.getAsBoolean();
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
