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
    private DistributedAssignmentDispatchService dispatcher;

    @Autowired
    private DistributedExecutionGrantService grants;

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
                                      AND event_type = 'EXECUTION_STARTED'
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
                SET attempt_count = 1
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
}
