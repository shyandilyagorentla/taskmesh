package com.taskmesh.backend.execution;

import com.taskmesh.backend.entity.AppUser;
import com.taskmesh.backend.entity.Job;

import com.taskmesh.backend.repository.AppUserRepository;
import com.taskmesh.backend.repository.JobRepository;

import com.taskmesh.backend.worker.presence.WorkerCandidateSelectionService;
import com.taskmesh.backend.worker.presence.WorkerPresenceRedisPolicy;
import com.taskmesh.backend.worker.presence.WorkerPresenceRedisRepository;

import com.taskmesh.common.domain.*;
import com.taskmesh.common.worker.WorkerPresenceSnapshot;

import jakarta.persistence.EntityManager;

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

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

@SpringBootTest
@ActiveProfiles("test")
@Transactional
class DistributedExecutionCandidateMatchingServiceTest {

    private static final String NAMESPACE =
            "test-match-"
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
                "taskmesh.execution.enabled",
                () -> false
        );

        registry.add(
                "taskmesh.execution.distributed.enabled",
                () -> false
        );
    }

    @Autowired
    private DistributedExecutionCandidateMatchingService matching;

    @Autowired
    private DistributedAssignmentPlanningService planner;

    @Autowired
    private DistributedExecutionDiscoveryService discovery;

    @Autowired
    private JdbcTemplate jdbc;

    @Autowired
    private EntityManager entityManager;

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

    private final List<WorkerFixture> fixtures =
            new ArrayList<>();

    private record WorkerFixture(
            long registryId,
            String workerId,
            UUID instanceId,
            int maximumCapacity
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

        assertEquals(
                NAMESPACE,
                policy.namespace()
        );
    }

    @AfterEach
    void cleanupPresence() {

        for (WorkerFixture worker : fixtures) {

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

    @Test
    void shouldRankWorkersByEffectiveAvailableCapacity() {

        WorkerFixture first = createWorker(
                "a",
                JobType.SIMULATION,
                4,
                0
        );

        WorkerFixture second = createWorker(
                "b",
                JobType.SIMULATION,
                4,
                0
        );

        WorkerFixture third = createWorker(
                "c",
                JobType.SIMULATION,
                8,
                0
        );

        publish(first, 0, 4, 0, true);

        publish(second, 2, 4, 0, true);

        publish(third, 0, 4, 3, true);

        var result = matching.match(
                candidate(JobType.SIMULATION),
                100
        );

        assertEquals(
                List.of(
                        first.workerId(),
                        second.workerId(),
                        third.workerId()
                ),

                workerIds(result)
        );

        assertEquals(
                List.of(4, 2, 1),

                result.selection()
                        .candidates()
                        .stream()
                        .map(
                                WorkerCandidateSelectionService
                                        .Candidate::availableSlots
                        )
                        .toList()
        );

        assertEquals(
                first.workerId(),

                result.preferredWorker()
                        .orElseThrow()
                        .workerId()
        );

        assertTrue(result.hasCandidates());

        assertFalse(
                result.searchMayBeIncomplete()
        );
    }

    @Test
    void shouldBreakEqualCapacityTiesDeterministically() {

        WorkerFixture second = createWorker(
                "z",
                JobType.SIMULATION,
                2,
                0
        );

        WorkerFixture first = createWorker(
                "a",
                JobType.SIMULATION,
                2,
                0
        );

        publish(first, 0, 2, 0, true);

        publish(second, 0, 2, 0, true);

        var result = matching.match(
                candidate(JobType.SIMULATION),
                100
        );

        assertEquals(
                List.of(
                        first.workerId(),
                        second.workerId()
                ),

                workerIds(result)
        );

        assertEquals(
                first.instanceId(),

                result.preferredWorker()
                        .orElseThrow()
                        .workerInstanceId()
        );
    }

    @Test
    void shouldMatchOnlyWorkersSupportingExecutionJobType() {

        WorkerFixture simulation = createWorker(
                "simulation",
                JobType.SIMULATION,
                8,
                0
        );

        WorkerFixture checksum = createWorker(
                "checksum",
                JobType.CHECKSUM,
                2,
                0
        );

        publish(simulation, 0, 8, 0, true);

        publish(checksum, 0, 2, 0, true);

        var execution = candidate(
                JobType.CHECKSUM
        );

        var result = matching.match(
                execution,
                100
        );

        assertEquals(
                execution,
                result.execution()
        );

        assertEquals(
                List.of(checksum.workerId()),
                workerIds(result)
        );

        assertEquals(
                checksum.instanceId(),

                result.preferredWorker()
                        .orElseThrow()
                        .workerInstanceId()
        );
    }

    @Test
    void shouldRejectMissingPresenceAndClosedAdmission() {

        createWorker(
                "missing",
                JobType.SIMULATION,
                4,
                0
        );

        WorkerFixture closed = createWorker(
                "closed",
                JobType.SIMULATION,
                4,
                0
        );

        publish(closed, 0, 4, 0, false);

        var result = matching.match(
                candidate(JobType.SIMULATION),
                100
        );

        assertFalse(result.hasCandidates());

        assertTrue(
                result.preferredWorker().isEmpty()
        );

        assertTrue(
                result.selection()
                        .candidates()
                        .isEmpty()
        );
    }

    @Test
    void shouldRespectDurableDatabaseCapacity() {

        WorkerFixture limited = createWorker(
                "limited",
                JobType.SIMULATION,
                4,
                3
        );

        WorkerFixture exhausted = createWorker(
                "exhausted",
                JobType.SIMULATION,
                4,
                4
        );

        publish(limited, 0, 4, 0, true);

        publish(exhausted, 0, 4, 0, true);

        var result = matching.match(
                candidate(JobType.SIMULATION),
                100
        );

        assertEquals(
                List.of(limited.workerId()),
                workerIds(result)
        );

        assertEquals(
                1,

                result.preferredWorker()
                        .orElseThrow()
                        .availableSlots()
        );
    }

    @Test
    void shouldRejectExecutionAndResultCapacityExhaustion() {

        WorkerFixture executionFull =
                createWorker(
                        "execution-full",
                        JobType.SIMULATION,
                        4,
                        0
                );

        WorkerFixture resultFull =
                createWorker(
                        "result-full",
                        JobType.SIMULATION,
                        4,
                        0
                );

        publish(
                executionFull,
                4,
                4,
                0,
                true
        );

        publish(
                resultFull,
                0,
                4,
                4,
                true
        );

        var result = matching.match(
                candidate(JobType.SIMULATION),
                100
        );

        assertFalse(result.hasCandidates());

        assertTrue(
                result.preferredWorker().isEmpty()
        );
    }

    @Test
    void shouldRejectPresenceFromRetiredWorkerIncarnation() {

        WorkerFixture worker = createWorker(
                "retired",
                JobType.SIMULATION,
                4,
                0
        );

        publish(worker, 0, 4, 0, true);

        assertTrue(
                matching.match(
                        candidate(JobType.SIMULATION),
                        100
                ).hasCandidates()
        );

        // Simulate a newer registered incarnation
        // while the old presence snapshot remains.
        UUID replacementInstance =
                UUID.randomUUID();

        jdbc.update(
                """
                UPDATE workers
                SET instance_id = ?
                WHERE id = ?
                """,

                replacementInstance,

                worker.registryId()
        );

        // JDBC updates bypass the JPA persistence context.
        // Force subsequent repository queries to load
        // the current durable worker incarnation.
        entityManager.clear();

        assertEquals(
                replacementInstance,

                jdbc.queryForObject(
                        "SELECT instance_id FROM workers WHERE id = ?",

                        UUID.class,

                        worker.registryId()
                )
        );

        var result = matching.match(
                candidate(JobType.SIMULATION),
                100
        );

        assertFalse(result.hasCandidates());

        assertTrue(
                result.preferredWorker().isEmpty()
        );
    }

    @Test
    void shouldPreserveBoundedSearchDiagnostics() {

        WorkerFixture first = createWorker(
                "a",
                JobType.SIMULATION,
                2,
                0
        );

        WorkerFixture second = createWorker(
                "b",
                JobType.SIMULATION,
                2,
                0
        );

        publish(first, 0, 2, 0, true);

        publish(second, 0, 2, 0, true);

        var result = matching.match(
                candidate(JobType.SIMULATION),
                1
        );

        assertEquals(
                1,
                result.selection().examined()
        );

        assertEquals(
                1,

                result.selection()
                        .candidates()
                        .size()
        );

        assertTrue(
                result.selection()
                        .windowMayBeTruncated()
        );

        assertTrue(
                result.searchMayBeIncomplete()
        );

        assertEquals(
                0,
                result.selection()
                        .presenceLookupFailures()
        );
    }

    @Test
    void shouldMatchDiscoveredExecutionWithoutMutatingOwnership() {

        WorkerFixture worker = createWorker(
                "integration",
                JobType.SIMULATION,
                4,
                0
        );

        publish(worker, 0, 4, 0, true);

        long executionRowId =
                createQueuedExecution();

        var discovered = discovery.discover(
                100,
                null
        );

        assertEquals(
                1,

                discovered.candidates()
                        .size()
        );

        var execution = discovered.candidates()
                .getFirst();

        assertEquals(
                executionRowId,
                execution.executionRowId()
        );

        Map<String, Object> workerBefore =
                jdbc.queryForMap(
                        "SELECT * FROM workers WHERE id = ?",
                        worker.registryId()
                );

        Map<String, Object> executionBefore =
                jdbc.queryForMap(
                        "SELECT * FROM job_executions WHERE id = ?",
                        executionRowId
                );

        var result = matching.match(
                execution,
                100
        );

        assertEquals(
                execution,
                result.execution()
        );

        assertEquals(
                worker.workerId(),

                result.preferredWorker()
                        .orElseThrow()
                        .workerId()
        );

        assertEquals(
                4,

                result.preferredWorker()
                        .orElseThrow()
                        .availableSlots()
        );

        assertEquals(
                workerBefore,

                jdbc.queryForMap(
                        "SELECT * FROM workers WHERE id = ?",
                        worker.registryId()
                )
        );

        assertEquals(
                executionBefore,

                jdbc.queryForMap(
                        "SELECT * FROM job_executions WHERE id = ?",
                        executionRowId
                )
        );

        assertEquals(
                0L,

                jdbc.queryForObject(
                        """
                        SELECT count(*)
                        FROM execution_attempts
                        WHERE execution_id = ?
                        """,

                        Long.class,

                        executionRowId
                )
        );

        assertEquals(
                0L,

                jdbc.queryForObject(
                        """
                        SELECT count(*)
                        FROM execution_leases
                        WHERE execution_id = ?
                        """,

                        Long.class,

                        executionRowId
                )
        );

        assertEquals(
                0L,

                jdbc.queryForObject(
                        """
                        SELECT count(*)
                        FROM worker_assignment_inbox
                        WHERE execution_id = ?
                        """,

                        Long.class,

                        execution.executionId()
                )
        );

        assertEquals(
                0L,

                jdbc.queryForObject(
                        """
                        SELECT count(*)
                        FROM outbox_events
                        WHERE aggregate_id::text = ?
                        """,

                        Long.class,

                        execution.executionId().toString()
                )
        );
    }

    @Test
    void shouldEnforceSearchLimitsAndSupportEmptyResults() {

        var execution = candidate(
                JobType.SIMULATION
        );

        assertThrows(
                IllegalArgumentException.class,

                () -> matching.match(
                        execution,
                        0
                )
        );

        assertThrows(
                IllegalArgumentException.class,

                () -> matching.match(
                        execution,
                        101
                )
        );

        assertThrows(
                NullPointerException.class,

                () -> matching.match(
                        null,
                        10
                )
        );

        var result = matching.match(
                execution,
                100
        );

        assertEquals(
                execution,
                result.execution()
        );

        assertFalse(result.hasCandidates());

        assertEquals(
                0,
                result.selection().examined()
        );

        assertFalse(
                result.searchMayBeIncomplete()
        );
    }


    @Test
    void shouldPlanHigherPriorityExecutionsBeforeLowerPriority() {

        WorkerFixture worker = createWorker(
                "priority-planner",
                JobType.SIMULATION,
                2,
                0
        );

        publish(worker, 0, 2, 0, true);

        long low = planningExecution(
                JobType.SIMULATION,
                JobPriority.LOW
        );

        long high = planningExecution(
                JobType.SIMULATION,
                JobPriority.HIGH
        );

        long critical = planningExecution(
                JobType.SIMULATION,
                JobPriority.CRITICAL
        );

        var plan = planner.plan(100, 100, null);

        assertEquals(3, plan.discovered());

        assertEquals(2, plan.planned());

        assertEquals(1, plan.deferred());

        assertEquals(
                List.of(critical, high, low),
                plannedExecutionIds(plan)
        );

        assertTrue(
                plan.decisions().get(0).planned()
        );

        assertTrue(
                plan.decisions().get(1).planned()
        );

        assertEquals(
                DistributedAssignmentPlanningService
                        .Disposition.CAPACITY_EXHAUSTED,

                plan.decisions().get(2).disposition()
        );

        assertFalse(
                plan.decisions().get(2)
                        .worker().isPresent()
        );
    }

    @Test
    void shouldDistributePlansAcrossRemainingWorkerCapacity() {

        WorkerFixture first = createWorker(
                "a-planner",
                JobType.SIMULATION,
                2,
                0
        );

        WorkerFixture second = createWorker(
                "b-planner",
                JobType.SIMULATION,
                1,
                0
        );

        publish(first, 0, 2, 0, true);

        publish(second, 0, 1, 0, true);

        for (int i = 0; i < 4; i++) {

            planningExecution(
                    JobType.SIMULATION,
                    JobPriority.NORMAL
            );
        }

        var plan = planner.plan(100, 100, null);

        assertEquals(4, plan.discovered());

        assertEquals(3, plan.planned());

        assertEquals(1, plan.deferred());

        var selectedWorkers = plan.decisions()
                .stream()

                .filter(
                        DistributedAssignmentPlanningService
                                .Decision::planned
                )

                .map(
                        decision -> decision.worker()
                                .orElseThrow()
                                .workerId()
                )

                .toList();

        assertEquals(
                List.of(
                        first.workerId(),
                        first.workerId(),
                        second.workerId()
                ),
                selectedWorkers
        );

        assertEquals(
                DistributedAssignmentPlanningService
                        .Disposition.CAPACITY_EXHAUSTED,

                plan.decisions().getLast()
                        .disposition()
        );
    }

    @Test
    void shouldShareWorkerCapacityAcrossDifferentJobTypes() {

        WorkerFixture worker = createWorker(
                "multi-type-planner",
                JobType.SIMULATION,
                2,
                0
        );

        jdbc.update(
                """
                UPDATE workers
                SET supported_job_types =
                    '["SIMULATION", "CHECKSUM"]'::jsonb
                WHERE id = ?
                """,

                worker.registryId()
        );

        publish(worker, 0, 2, 0, true);

        long simulation = planningExecution(
                JobType.SIMULATION,
                JobPriority.CRITICAL
        );

        long checksum = planningExecution(
                JobType.CHECKSUM,
                JobPriority.HIGH
        );

        long deferred = planningExecution(
                JobType.CHECKSUM,
                JobPriority.LOW
        );

        var plan = planner.plan(100, 100, null);

        assertEquals(2, plan.planned());

        assertEquals(1, plan.deferred());

        assertEquals(
                List.of(
                        simulation,
                        checksum,
                        deferred
                ),
                plannedExecutionIds(plan)
        );

        for (int i = 0; i < 2; i++) {

            assertEquals(
                    worker.workerId(),

                    plan.decisions().get(i)
                            .worker()
                            .orElseThrow()
                            .workerId()
            );
        }

        assertEquals(
                DistributedAssignmentPlanningService
                        .Disposition.CAPACITY_EXHAUSTED,

                plan.decisions().getLast()
                        .disposition()
        );
    }

    @Test
    void shouldContinuePlanningAfterUnmatchedExecution() {

        WorkerFixture worker = createWorker(
                "supported-planner",
                JobType.SIMULATION,
                1,
                0
        );

        publish(worker, 0, 1, 0, true);

        long unsupported = planningExecution(
                JobType.CHECKSUM,
                JobPriority.CRITICAL
        );

        long supported = planningExecution(
                JobType.SIMULATION,
                JobPriority.NORMAL
        );

        var plan = planner.plan(100, 100, null);

        assertEquals(
                List.of(unsupported, supported),
                plannedExecutionIds(plan)
        );

        assertEquals(
                DistributedAssignmentPlanningService
                        .Disposition.NO_CANDIDATE,

                plan.decisions().getFirst()
                        .disposition()
        );

        assertTrue(
                plan.decisions().getLast().planned()
        );

        assertEquals(1, plan.planned());

        assertEquals(1, plan.deferred());
    }

    @Test
    void shouldPreserveIncompleteSearchDiagnosticsDuringPlanning() {

        WorkerFixture first = createWorker(
                "a-bounded-planner",
                JobType.SIMULATION,
                1,
                0
        );

        WorkerFixture second = createWorker(
                "b-bounded-planner",
                JobType.SIMULATION,
                1,
                0
        );

        publish(first, 0, 1, 0, true);

        publish(second, 0, 1, 0, true);

        planningExecution(
                JobType.SIMULATION,
                JobPriority.HIGH
        );

        planningExecution(
                JobType.SIMULATION,
                JobPriority.NORMAL
        );

        var plan = planner.plan(100, 1, null);

        assertEquals(1, plan.planned());

        assertEquals(1, plan.deferred());

        assertTrue(
                plan.decisions().getFirst()
                        .searchMayBeIncomplete()
        );

        assertEquals(
                DistributedAssignmentPlanningService
                        .Disposition.SEARCH_INCOMPLETE,

                plan.decisions().getLast()
                        .disposition()
        );

        assertTrue(
                plan.decisions().getLast()
                        .searchMayBeIncomplete()
        );
    }

    @Test
    void shouldPreserveDiscoveryPagination() {

        WorkerFixture worker = createWorker(
                "pagination-planner",
                JobType.SIMULATION,
                4,
                0
        );

        publish(worker, 0, 4, 0, true);

        long first = planningExecution(
                JobType.SIMULATION,
                JobPriority.CRITICAL
        );

        long second = planningExecution(
                JobType.SIMULATION,
                JobPriority.HIGH
        );

        long third = planningExecution(
                JobType.SIMULATION,
                JobPriority.NORMAL
        );

        var pageOne = planner.plan(
                2,
                100,
                null
        );

        assertEquals(
                List.of(first, second),
                plannedExecutionIds(pageOne)
        );

        assertTrue(pageOne.hasMore());

        var pageTwo = planner.plan(
                2,

                100,

                pageOne.nextCursor()
                        .orElseThrow()
        );

        assertEquals(
                List.of(third),
                plannedExecutionIds(pageTwo)
        );

        assertFalse(pageTwo.hasMore());

        assertEquals(2, pageOne.planned());

        assertEquals(1, pageTwo.planned());
    }

    @Test
    void shouldKeepPlanningReadOnlyAndRefreshPresenceBetweenBatches() {

        WorkerFixture worker = createWorker(
                "read-only-planner",
                JobType.SIMULATION,
                2,
                0
        );

        publish(worker, 0, 2, 0, true);

        long executionRowId = planningExecution(
                JobType.SIMULATION,
                JobPriority.NORMAL
        );

        var workerBefore = jdbc.queryForMap(
                "SELECT * FROM workers WHERE id = ?",

                worker.registryId()
        );

        var executionBefore = jdbc.queryForMap(
                "SELECT * FROM job_executions WHERE id = ?",

                executionRowId
        );

        var first = planner.plan(100, 100, null);

        assertEquals(1, first.planned());

        var repeated = planner.plan(100, 100, null);

        assertEquals(1, repeated.planned());

        // Simulate the worker losing its available
        // pending-result capacity between batches.
        var updatedPresence = new WorkerPresenceSnapshot(
                worker.workerId(),

                worker.instanceId(),

                2L,

                worker.maximumCapacity(),

                0,

                2,

                2,

                true
        );

        assertEquals(
                WorkerPresenceRedisRepository
                        .UpdateResult.ACCEPTED,

                presence.update(
                        updatedPresence,
                        60
                )
        );

        var unavailable = planner.plan(
                100,
                100,
                null
        );

        assertEquals(0, unavailable.planned());

        assertEquals(1, unavailable.deferred());

        assertEquals(
                workerBefore,

                jdbc.queryForMap(
                        "SELECT * FROM workers WHERE id = ?",

                        worker.registryId()
                )
        );

        assertEquals(
                executionBefore,

                jdbc.queryForMap(
                        "SELECT * FROM job_executions WHERE id = ?",

                        executionRowId
                )
        );

        for (String table : List.of(
                "execution_attempts",
                "execution_leases",
                "worker_assignment_inbox",
                "worker_result_inbox",
                "audit_logs",
                "outbox_events"
        )) {

            assertEquals(
                    0L,

                    jdbc.queryForObject(
                            "SELECT count(*) FROM " + table,

                            Long.class
                    ),

                    table
            );
        }
    }

    @Test
    void shouldValidatePlanningLimitsAndReturnImmutableEmptyPlan() {

        assertThrows(
                IllegalArgumentException.class,

                () -> planner.plan(0, 100, null)
        );

        assertThrows(
                IllegalArgumentException.class,

                () -> planner.plan(101, 100, null)
        );

        assertThrows(
                IllegalArgumentException.class,

                () -> planner.plan(100, 0, null)
        );

        assertThrows(
                IllegalArgumentException.class,

                () -> planner.plan(100, 101, null)
        );

        var plan = planner.plan(
                100,
                100,
                null
        );

        assertEquals(0, plan.discovered());

        assertEquals(0, plan.planned());

        assertEquals(0, plan.deferred());

        assertFalse(plan.hasMore());

        assertTrue(plan.decisions().isEmpty());

        assertThrows(
                UnsupportedOperationException.class,

                () -> plan.decisions().clear()
        );
    }

    private long planningExecution(
            JobType jobType,
            JobPriority priority
    ) {

        long executionId = createQueuedExecution();

        jdbc.update(
                """
                UPDATE jobs
                SET job_type = ?,
                    priority = ?
                WHERE id = (
                    SELECT job_id
                    FROM job_executions
                    WHERE id = ?
                )
                """,

                jobType.name(),

                priority.name(),

                executionId
        );

        jdbc.update(
                """
                UPDATE job_executions
                SET job_type = ?,
                    priority = ?
                WHERE id = ?
                """,

                jobType.name(),

                priority.name(),

                executionId
        );

        return executionId;
    }

    private List<Long> plannedExecutionIds(
            DistributedAssignmentPlanningService.Plan plan
    ) {

        return plan.decisions()
                .stream()

                .map(
                        decision ->
                                decision.execution()
                                        .executionRowId()
                )

                .toList();
    }

    private WorkerFixture createWorker(
            String label,
            JobType supportedType,
            int maxCapacity,
            int activeJobs
    ) {

        String workerId =
                "matching-test-"
                + label
                + "-"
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
                    'Candidate matching worker',
                    'ONLINE',
                    'test-1.0',
                    ?, ?,
                    60,
                    CAST(? AS jsonb)
                )
                RETURNING id
                """,

                Long.class,

                workerId,

                instanceId,

                maxCapacity,

                activeJobs,

                "[\"" + supportedType.name() + "\"]"
        );

        assertNotNull(registryId);

        WorkerFixture worker =
                new WorkerFixture(
                        registryId,
                        workerId,
                        instanceId,
                        maxCapacity
                );

        fixtures.add(worker);

        return worker;
    }

    private void publish(
            WorkerFixture worker,
            int occupiedExecutionSlots,
            int pendingResultCapacity,
            int occupiedPendingResults,
            boolean accepting
    ) {

        var snapshot = new WorkerPresenceSnapshot(
                worker.workerId(),

                worker.instanceId(),

                1L,

                worker.maximumCapacity(),

                occupiedExecutionSlots,

                pendingResultCapacity,

                occupiedPendingResults,

                accepting
        );

        assertEquals(
                WorkerPresenceRedisRepository
                        .UpdateResult.ACCEPTED,

                presence.update(
                        snapshot,
                        60
                )
        );
    }

    private DistributedExecutionDiscoveryService.Candidate
    candidate(JobType jobType) {

        return new DistributedExecutionDiscoveryService.Candidate(
                1L,

                UUID.randomUUID(),

                1L,

                jobType,

                JobPriority.NORMAL,

                20,

                0L,

                1,

                300,

                Instant.now().minusSeconds(60)
        );
    }

    private List<String> workerIds(
            DistributedExecutionCandidateMatchingService.Match result
    ) {

        return result.selection()
                .candidates()
                .stream()
                .map(
                        WorkerCandidateSelectionService
                                .Candidate::workerId
                )
                .toList();
    }

    private long createQueuedExecution() {

        AppUser actor = new AppUser();

        actor.setEmail(
                UUID.randomUUID() + "@taskmesh.test"
        );

        actor.setFullName(
                "Distributed Matching Test User"
        );

        actor.setPasswordHash(
                "test-only-password-hash"
        );

        actor.setRole(UserRole.OPERATOR);

        actor.setEnabled(true);

        long actorId = users.saveAndFlush(
                actor
        ).getId();

        Job job = new Job();

        job.setCreatedBy(actorId);

        job.setName(
                "Distributed matching test job"
        );

        job.setDescription(
                "Execution discovery and candidate matching fixture"
        );

        job.setJobType(JobType.SIMULATION);

        job.setPriority(JobPriority.HIGH);

        job.setStatus(JobStatus.ACTIVE);

        job.setPayload(
                Map.of("durationMs", 500)
        );

        job.setTimeoutSeconds(300);

        job.setMaxRetries(3);

        job.setRetryDelaySeconds(10);

        long jobId = jobs.saveAndFlush(job).getId();

        Long executionRowId = jdbc.queryForObject(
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
                    queued_at
                )
                VALUES (
                    ?,
                    'DEPENDENCY',
                    'QUEUED',
                    'SIMULATION',
                    'HIGH',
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

                jobId,

                "{\"durationMs\":500}"
        );

        assertNotNull(executionRowId);

        return executionRowId;
    }

    @Test
    void shouldFilterIncompatibleWorkersBeforeSearchLimit() {

        // Earlier incompatible workers must not
        // consume the compatible search window.

        for (int index = 0; index < 5; index++) {

            var worker = createWorker(
                    "incompatible-" + index,
                    JobType.CHECKSUM,
                    4,
                    0
            );

            publish(worker, 0, 4, 0, true);
        }

        var compatible = createWorker(
                "compatible",
                JobType.SIMULATION,
                4,
                1
        );

        publish(compatible, 1, 4, 0, true);

        var result = matching.match(
                candidate(JobType.SIMULATION),
                2
        );

        assertEquals(
                List.of(compatible.workerId()),
                workerIds(result)
        );

        assertEquals(
                1,
                result.selection().examined()
        );

        assertEquals(
                0,
                result.selection().rejected()
        );

        assertFalse(result.searchMayBeIncomplete());

        assertEquals(
                3,
                result.preferredWorker()
                        .orElseThrow()
                        .availableSlots()
        );
    }


    @Test
    void shouldReturnEmptyWindowWhenNoWorkersSupportJobType() {

        var checksum = createWorker(
                "checksum-only",
                JobType.CHECKSUM,
                4,
                0
        );

        var simulation = createWorker(
                "simulation-only",
                JobType.SIMULATION,
                4,
                0
        );

        publish(checksum, 0, 4, 0, true);

        publish(simulation, 0, 4, 0, true);

        var result = matching.match(
                candidate(JobType.HEALTH_CHECK),
                1
        );

        assertFalse(result.hasCandidates());

        assertEquals(
                0,
                result.selection().examined()
        );

        assertEquals(
                0,
                result.selection().rejected()
        );

        assertFalse(result.searchMayBeIncomplete());
    }


    @Test
    void shouldDiscoverWorkerSupportingMultipleJobTypes() {

        var incompatible = createWorker(
                "health-only",
                JobType.HEALTH_CHECK,
                4,
                0
        );

        var compatible = createWorker(
                "multi-capability",
                JobType.SIMULATION,
                4,
                0
        );

        assertEquals(

                1,

                jdbc.update(
                        """
                        UPDATE workers

                        SET supported_job_types =
                            '["SIMULATION", "CHECKSUM"]'::jsonb

                        WHERE id = ?
                        """,

                        compatible.registryId()
                )
        );

        entityManager.clear();

        publish(incompatible, 0, 4, 0, true);

        publish(compatible, 0, 4, 0, true);

        for (JobType type : List.of(
                JobType.SIMULATION,
                JobType.CHECKSUM
        )) {

            var result = matching.match(
                    candidate(type),
                    1
            );

            assertEquals(
                    List.of(compatible.workerId()),
                    workerIds(result)
            );

            assertEquals(
                    1,
                    result.selection().examined()
            );

            assertEquals(
                    compatible.instanceId(),

                    result.preferredWorker()
                            .orElseThrow()
                            .workerInstanceId()
            );
        }
    }


    @Test
    void shouldDiscoverLiveWorkerBeyondUnavailableFirstPage() {

        createWorker(
                "missing-presence",
                JobType.SIMULATION,
                4,
                0
        );

        var closed = createWorker(
                "closed-admission",
                JobType.SIMULATION,
                4,
                0
        );

        publish(closed, 0, 4, 0, false);

        var healthy = createWorker(
                "available-worker",
                JobType.SIMULATION,
                4,
                1
        );

        publish(healthy, 1, 4, 0, true);

        var result = matching.match(
                candidate(JobType.SIMULATION),
                2
        );

        assertEquals(
                List.of(healthy.workerId()),
                workerIds(result)
        );

        assertEquals(
                3,
                result.selection().examined()
        );

        assertEquals(
                2,
                result.selection().rejected()
        );

        assertEquals(
                0,
                result.selection().presenceLookupFailures()
        );

        assertFalse(result.searchMayBeIncomplete());

        assertEquals(
                3,
                result.preferredWorker()
                        .orElseThrow()
                        .availableSlots()
        );
    }


    @Test
    void shouldRespectBoundedSearchWhenLiveWorkerIsBeyondBudget() {

        for (int index = 0; index < 6; index++) {

            createWorker(
                    "unavailable-" + index,
                    JobType.SIMULATION,
                    4,
                    0
            );
        }

        var healthy = createWorker(
                "beyond-budget",
                JobType.SIMULATION,
                4,
                1
        );

        publish(healthy, 1, 4, 0, true);

        var limited = matching.match(
                candidate(JobType.SIMULATION),
                2
        );

        assertFalse(limited.hasCandidates());

        assertEquals(
                6,
                limited.selection().examined()
        );

        assertEquals(
                6,
                limited.selection().rejected()
        );

        assertTrue(limited.searchMayBeIncomplete());

        // A larger bounded search window can
        // reach the previously undiscovered worker.
        var expanded = matching.match(
                candidate(JobType.SIMULATION),
                3
        );

        assertEquals(
                List.of(healthy.workerId()),
                workerIds(expanded)
        );

        assertEquals(
                7,
                expanded.selection().examined()
        );

        assertEquals(
                6,
                expanded.selection().rejected()
        );

        assertFalse(expanded.searchMayBeIncomplete());
    }

}
