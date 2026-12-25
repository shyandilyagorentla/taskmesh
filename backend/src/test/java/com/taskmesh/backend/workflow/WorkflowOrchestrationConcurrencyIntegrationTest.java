package com.taskmesh.backend.workflow;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;

import org.springframework.security.core.authority.SimpleGrantedAuthority;
import org.springframework.security.core.context.SecurityContextHolder;
import org.springframework.security.oauth2.jwt.Jwt;
import org.springframework.security.oauth2.server.resource.authentication.JwtAuthenticationToken;

import org.springframework.test.context.ActiveProfiles;

import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;

import java.util.List;
import java.util.UUID;
import java.util.Objects;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import java.util.function.Supplier;

import static org.junit.jupiter.api.Assertions.*;

@SpringBootTest
@ActiveProfiles("test")
class WorkflowOrchestrationConcurrencyIntegrationTest {

    @Autowired
    private JdbcTemplate jdbc;

    @Autowired
    private PlatformTransactionManager transactionManager;

    @Autowired
    private WorkflowCreationService creation;

    @Autowired
    private WorkflowRepository workflows;

    @Autowired
    private WorkflowNodeReleaseService releaseService;

    @Autowired
    private WorkflowOrchestrationProcessor orchestration;

    @Autowired
    private WorkflowCancellationCommandService cancellationCommands;

    @Autowired
    private WorkflowCancellationService cancellation;


    private long owner;

    private long a;

    private long b;

    private long c;

    private record Race<A, B>(
            A first,
            B second
    ) {}

    private TransactionTemplate transaction() {

        var template =
                new TransactionTemplate(transactionManager);

        template.setIsolationLevel(
                TransactionDefinition.ISOLATION_READ_COMMITTED
        );

        template.setPropagationBehavior(
                TransactionDefinition.PROPAGATION_REQUIRES_NEW
        );

        template.setTimeout(30);

        return template;
    }

    @BeforeEach
    void prepare() {

        assertEquals(
                "taskmesh_test",
                jdbc.queryForObject(
                        "SELECT current_database()",
                        String.class
                )
        );

        transaction().executeWithoutResult(status -> {

            owner = Objects.requireNonNull(
                    jdbc.queryForObject(
                            """
                            INSERT INTO app_users (
                                email,
                                password_hash,
                                full_name,
                                role,
                                enabled
                            )
                            VALUES (?, ?, ?, 'OPERATOR', true)
                            RETURNING id
                            """,
                            Long.class,
                            "phase13-race-" + UUID.randomUUID()
                                    + "@taskmesh.test",
                            "test-only-password-hash",
                            "Workflow Concurrency Test"
                    )
            );

            a = createJob();

            b = createJob();

            c = createJob();
        });
    }

    private long createJob() {

        return Objects.requireNonNull(
                jdbc.queryForObject(
                        """
                        INSERT INTO jobs (
                            created_by,
                            name,
                            job_type,
                            status,
                            payload
                        )
                        VALUES (
                            ?,
                            ?,
                            'SIMULATION',
                            'ACTIVE',
                            '{"durationMs":100}'::jsonb
                        )
                        RETURNING id
                        """,
                        Long.class,
                        owner,
                        "phase13-race-" + UUID.randomUUID()
                )
        );
    }

    private void authenticate() {

        var jwt = Jwt.withTokenValue("workflow-race-test")

                .header("alg", "none")

                .subject(Long.toString(owner))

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
    }

    private WorkflowModels.Run createWorkflow(long target) {

        authenticate();

        try {

            return creation.create(
                    target,
                    UUID.randomUUID()
            ).run();

        } finally {

            SecurityContextHolder.clearContext();
        }
    }

    private void dependency(
            long dependent,
            long prerequisite
    ) {

        jdbc.update(
                """
                INSERT INTO job_dependencies (
                    job_id,
                    depends_on_job_id,
                    dependency_type,
                    enabled,
                    created_by
                )
                VALUES (?, ?, 'ON_SUCCESS', true, ?)
                """,
                dependent,
                prerequisite,
                owner
        );
    }

    private WorkflowModels.Node node(
            long runId,
            long jobId
    ) {

        return workflows.findNode(
                runId,
                jobId
        ).orElseThrow();
    }

    private long count(
            String sql,
            Object... arguments
    ) {

        return Objects.requireNonNull(
                jdbc.queryForObject(
                        sql,
                        Long.class,
                        arguments
                )
        );
    }

    private long executionCount(long jobId) {

        return count(
                """
                SELECT COUNT(*)
                FROM job_executions
                WHERE job_id = ?
                """,
                jobId
        );
    }

    private UUID executionId(long executionRowId) {

        return jdbc.queryForObject(
                """
                SELECT execution_id
                FROM job_executions
                WHERE id = ?
                """,
                UUID.class,
                executionRowId
        );
    }

    private long executionAuditCount(UUID executionId) {

        return count(
                """
                SELECT COUNT(*)
                FROM audit_logs
                WHERE resource_type = 'EXECUTION'
                  AND resource_id = ?
                  AND action = 'EXECUTION_CREATED'
                  AND actor_identifier =
                      'taskmesh-workflow-orchestrator'
                """,
                executionId.toString()
        );
    }

    private long executionEventCount(UUID executionId) {

        return count(
                """
                SELECT COUNT(*)
                FROM outbox_events
                WHERE aggregate_type = 'EXECUTION'
                  AND aggregate_id = ?
                  AND event_type = 'EXECUTION_CREATED'
                """,
                executionId.toString()
        );
    }

    private long reconciliationAuditCount(UUID workflowId) {

        return count(
                """
                SELECT COUNT(*)
                FROM audit_logs
                WHERE resource_type = 'WORKFLOW'
                  AND resource_id = ?
                  AND action = 'WORKFLOW_NODE_SUCCEEDED'
                """,
                workflowId.toString()
        );
    }

    /*
     * Controlled execution outcome fixture.
     *
     * Updates are committed in a separate transaction.
     * Workflow node state is not modified here.
     */

    private void completeExecution(long executionRowId) {

        transaction().executeWithoutResult(status -> {

            assertEquals(
                    1,
                    jdbc.update(
                            """
                            UPDATE job_executions
                            SET status = 'QUEUED',
                                queued_at = clock_timestamp(),
                                updated_at = clock_timestamp(),
                                version = version + 1
                            WHERE id = ?
                              AND status = 'SCHEDULED'
                            """,
                            executionRowId
                    )
            );

            assertEquals(
                    1,
                    jdbc.update(
                            """
                            UPDATE job_executions
                            SET status = 'RUNNING',
                                execution_engine = 'LOCAL',
                                attempt_count = 1,
                                started_at = clock_timestamp(),
                                updated_at = clock_timestamp(),
                                version = version + 1
                            WHERE id = ?
                              AND status = 'QUEUED'
                            """,
                            executionRowId
                    )
            );

            assertEquals(
                    1,
                    jdbc.update(
                            """
                            UPDATE job_executions
                            SET status = 'SUCCEEDED',
                                completed_at = clock_timestamp(),
                                updated_at = clock_timestamp(),
                                version = version + 1
                            WHERE id = ?
                              AND status = 'RUNNING'
                            """,
                            executionRowId
                    )
            );
        });
    }

    /*
     * The first transaction performs its operation,
     * then deliberately holds its database locks.
     *
     * The second transaction must demonstrably wait
     * for the first transaction before proceeding.
     */

    private <A, B> Race<A, B> race(

            Supplier<A> firstOperation,

            Supplier<B> secondOperation

    ) throws Exception {

        var executor =
                Executors.newFixedThreadPool(2);

        var firstPid =
                new CompletableFuture<Integer>();

        var secondPid =
                new CompletableFuture<Integer>();

        var firstCompleted =
                new CountDownLatch(1);

        var allowCommit =
                new CountDownLatch(1);

        try {

            var first = executor.submit(() ->

                    transaction().execute(status -> {

                        firstPid.complete(
                                jdbc.queryForObject(
                                        "SELECT pg_backend_pid()",
                                        Integer.class
                                )
                        );

                        A result = firstOperation.get();

                        firstCompleted.countDown();

                        try {

                            if (!allowCommit.await(
                                    15,
                                    TimeUnit.SECONDS
                            )) {

                                throw new IllegalStateException(
                                        "Commit signal timeout"
                                );
                            }

                        } catch (InterruptedException exception) {

                            Thread.currentThread().interrupt();

                            throw new IllegalStateException(
                                    exception
                            );
                        }

                        return result;
                    })
            );

            assertTrue(
                    firstCompleted.await(
                            10,
                            TimeUnit.SECONDS
                    ),
                    "First transaction did not reach commit gate"
            );

            var second = executor.submit(() ->

                    transaction().execute(status -> {

                        secondPid.complete(
                                jdbc.queryForObject(
                                        "SELECT pg_backend_pid()",
                                        Integer.class
                                )
                        );

                        return secondOperation.get();
                    })
            );

            int blocker = firstPid.get(
                    5,
                    TimeUnit.SECONDS
            );

            int blocked = secondPid.get(
                    5,
                    TimeUnit.SECONDS
            );

            assertNotEquals(blocker, blocked);

            boolean observed = false;

            long deadline = System.nanoTime()
                    + TimeUnit.SECONDS.toNanos(8);

            while (System.nanoTime() < deadline) {

                Boolean waiting = jdbc.queryForObject(
                        """
                        SELECT ? = ANY(pg_blocking_pids(?))
                        """,
                        Boolean.class,
                        blocker,
                        blocked
                );

                if (Boolean.TRUE.equals(waiting)) {

                    observed = true;

                    break;
                }

                Thread.sleep(50);
            }

            assertTrue(
                    observed,
                    "Expected PostgreSQL transaction lock wait"
            );

            assertFalse(second.isDone());

            allowCommit.countDown();

            return new Race<>(

                    first.get(10, TimeUnit.SECONDS),

                    second.get(10, TimeUnit.SECONDS)
            );

        } finally {

            allowCommit.countDown();

            executor.shutdownNow();

            assertTrue(
                    executor.awaitTermination(
                            30,
                            TimeUnit.SECONDS
                    )
            );
        }
    }

    @Test
    void shouldPreventDuplicateConcurrentWorkflowRelease()
            throws Exception {

        var run = createWorkflow(a);

        var result = race(

                () -> orchestration.process(run.id(), 10),

                () -> orchestration.process(run.id(), 10)
        );

        assertEquals(
                1,
                result.first().releasedNodes()
        );

        assertEquals(
                0,
                result.second().releasedNodes()
        );

        assertEquals(
                0,
                result.second().reconciledNodes()
        );

        var persisted = node(run.id(), a);

        assertEquals(
                WorkflowNodeStatus.RELEASED,
                persisted.status()
        );

        assertEquals(1, persisted.version());

        assertEquals(1, executionCount(a));

        UUID id = executionId(
                persisted.executionRowId()
        );

        assertEquals(1, executionAuditCount(id));

        assertEquals(1, executionEventCount(id));
    }

    @Test
    void shouldSerializeConcurrentReconciliationAndDownstreamRelease()
            throws Exception {

        dependency(b, a);

        var run = createWorkflow(b);

        orchestration.process(run.id(), 10);

        completeExecution(
                node(run.id(), a).executionRowId()
        );

        var result = race(

                () -> orchestration.process(run.id(), 10),

                () -> orchestration.process(run.id(), 10)
        );

        assertEquals(
                1,
                result.first().reconciledNodes()
        );

        assertEquals(
                1,
                result.first().releasedNodes()
        );

        assertEquals(
                0,
                result.second().reconciledNodes()
        );

        assertEquals(
                0,
                result.second().releasedNodes()
        );

        var root = node(run.id(), a);

        var target = node(run.id(), b);

        assertEquals(
                WorkflowNodeStatus.SUCCEEDED,
                root.status()
        );

        assertEquals(
                WorkflowNodeStatus.RELEASED,
                target.status()
        );

        assertEquals(2, root.version());

        assertEquals(1, target.version());

        assertEquals(1, executionCount(a));

        assertEquals(1, executionCount(b));

        assertEquals(
                1,
                reconciliationAuditCount(run.workflowId())
        );

        UUID targetExecutionId =
                executionId(target.executionRowId());

        assertEquals(
                1,
                executionAuditCount(targetExecutionId)
        );

        assertEquals(
                1,
                executionEventCount(targetExecutionId)
        );
    }

    @Test
    void shouldRollbackExecutionBindingAuditAndOutboxTogether() {

        var run = createWorkflow(a);

        var original = node(run.id(), a);

        UUID rolledBackExecution = transaction().execute(
                status -> {

                    var released = releaseService.releaseReady(
                            run.id(),
                            10
                    ).getFirst();

                    assertEquals(1, executionCount(a));

                    assertEquals(
                            WorkflowNodeStatus.RELEASED,
                            node(run.id(), a).status()
                    );

                    assertEquals(
                            1,
                            executionAuditCount(
                                    released.executionId()
                            )
                    );

                    assertEquals(
                            1,
                            executionEventCount(
                                    released.executionId()
                            )
                    );

                    status.setRollbackOnly();

                    return released.executionId();
                }
        );

        assertNotNull(rolledBackExecution);

        assertEquals(original, node(run.id(), a));

        assertEquals(0, executionCount(a));

        assertEquals(
                0,
                executionAuditCount(rolledBackExecution)
        );

        assertEquals(
                0,
                executionEventCount(rolledBackExecution)
        );

        var retry = releaseService.releaseReady(
                run.id(),
                10
        );

        assertEquals(1, retry.size());

        assertEquals(1, executionCount(a));

        assertEquals(
                1,
                executionAuditCount(
                        retry.getFirst().executionId()
                )
        );

        assertEquals(
                1,
                executionEventCount(
                        retry.getFirst().executionId()
                )
        );
    }

    @Test
    void shouldRollbackReconciliationAndDependentReleaseTogether() {

        dependency(b, a);

        var run = createWorkflow(b);

        orchestration.process(run.id(), 10);

        completeExecution(
                node(run.id(), a).executionRowId()
        );

        var originalRoot = node(run.id(), a);

        var originalTarget = node(run.id(), b);

        UUID rolledBackExecution = transaction().execute(
                status -> {

                    var result =
                            orchestration.process(
                                    run.id(),
                                    10
                            );

                    assertEquals(1, result.reconciledNodes());

                    assertEquals(1, result.releasedNodes());

                    assertEquals(
                            WorkflowNodeStatus.SUCCEEDED,
                            node(run.id(), a).status()
                    );

                    UUID id = executionId(
                            node(run.id(), b).executionRowId()
                    );

                    assertEquals(
                            1,
                            reconciliationAuditCount(
                                    run.workflowId()
                            )
                    );

                    assertEquals(1, executionAuditCount(id));

                    assertEquals(1, executionEventCount(id));

                    status.setRollbackOnly();

                    return id;
                }
        );

        assertNotNull(rolledBackExecution);

        assertEquals(
                originalRoot,
                node(run.id(), a)
        );

        assertEquals(
                originalTarget,
                node(run.id(), b)
        );

        assertEquals(1, executionCount(a));

        assertEquals(0, executionCount(b));

        assertEquals(
                0,
                reconciliationAuditCount(run.workflowId())
        );

        assertEquals(
                0,
                executionAuditCount(rolledBackExecution)
        );

        assertEquals(
                0,
                executionEventCount(rolledBackExecution)
        );

        var retry = orchestration.process(
                run.id(),
                10
        );

        assertEquals(1, retry.reconciledNodes());

        assertEquals(1, retry.releasedNodes());

        assertEquals(1, executionCount(b));

        assertEquals(
                1,
                reconciliationAuditCount(run.workflowId())
        );
    }

    @Test
    void shouldPreventReleaseAfterConcurrentCancellationRequest()
            throws Exception {

        var run = createWorkflow(a);

        var result = race(

                () -> jdbc.update(
                        """
                        UPDATE workflow_runs
                        SET status = 'CANCEL_REQUESTED',
                            cancellation_requested_at =
                                clock_timestamp(),
                            updated_at = clock_timestamp(),
                            version = version + 1
                        WHERE id = ?
                          AND status = 'RUNNING'
                        """,
                        run.id()
                ),

                () -> orchestration.process(run.id(), 10)
        );

        assertEquals(1, result.first());

        assertEquals(
                0,
                result.second().releasedNodes()
        );

        assertEquals(
                WorkflowRunStatus.CANCELLED,
                workflows.findById(
                        run.id()
                ).orElseThrow().status()
        );

        var persisted = node(run.id(), a);

        assertEquals(
                WorkflowNodeStatus.CANCELLED,
                persisted.status()
        );

        assertNull(persisted.executionRowId());

        assertEquals(0, executionCount(a));
    }

    @Test
    void shouldIsolateFailedWorkflowTransactionFromHealthyWorkflow() {

        var broken = createWorkflow(a);

        var healthy = createWorkflow(b);

        /*
         * Deliberately bind a MANUAL execution to a
         * workflow node to simulate corrupted state.
         *
         * V23 permits a matching job FK, but the
         * reconciliation service rejects this trigger.
         */

        transaction().executeWithoutResult(status -> {

            Long executionRowId = jdbc.queryForObject(
                    """
                    INSERT INTO job_executions (
                        job_id,
                        triggered_by,
                        trigger_type,
                        status,
                        job_type,
                        priority,
                        payload,
                        timeout_seconds,
                        max_retries,
                        retry_delay_seconds,
                        retry_strategy,
                        retry_max_delay_seconds,
                        retry_jitter_percent,
                        scheduled_at,
                        available_at
                    )
                    SELECT
                        id,
                        created_by,
                        'MANUAL',
                        'SCHEDULED',
                        job_type,
                        priority,
                        payload,
                        timeout_seconds,
                        max_retries,
                        retry_delay_seconds,
                        retry_strategy,
                        retry_max_delay_seconds,
                        retry_jitter_percent,
                        CURRENT_TIMESTAMP,
                        CURRENT_TIMESTAMP
                    FROM jobs
                    WHERE id = ?
                    RETURNING id
                    """,
                    Long.class,
                    a
            );

            assertNotNull(executionRowId);

            assertEquals(
                    1,
                    jdbc.update(
                            """
                            UPDATE workflow_run_nodes
                            SET status = 'RELEASED',
                                execution_row_id = ?,
                                released_at = clock_timestamp(),
                                updated_at = clock_timestamp(),
                                version = version + 1
                            WHERE run_id = ?
                              AND job_id = ?
                            """,
                            executionRowId,
                            broken.id(),
                            a
                    )
            );
        });

        var original = node(broken.id(), a);

        var scheduler =
                new WorkflowOrchestrationScheduler(
                        workflows,
                        orchestration,
                        20,
                        1,
                        10
                );

        var tick = scheduler.runOnce();

        assertEquals(2, tick.attemptedRuns());

        assertEquals(1, tick.failedRuns());

        assertEquals(0, tick.reconciledNodes());

        assertEquals(1, tick.releasedNodes());

        assertFalse(tick.discoveryFailed());

        assertEquals(
                original,
                node(broken.id(), a)
        );

        assertEquals(
                WorkflowNodeStatus.RELEASED,
                node(healthy.id(), b).status()
        );

        assertEquals(1, executionCount(a));

        assertEquals(1, executionCount(b));

        UUID healthyExecution = executionId(
                node(healthy.id(), b).executionRowId()
        );

        assertEquals(
                1,
                executionAuditCount(healthyExecution)
        );

        assertEquals(
                1,
                executionEventCount(healthyExecution)
        );
    }

    @AfterEach
    void cleanup() {

        SecurityContextHolder.clearContext();

        if (owner <= 0) {

            return;
        }

        /*
         * Delete only fixtures owned by this test.
         * Never truncate shared application tables.
         */

        transaction().executeWithoutResult(status -> {

            jdbc.update(
                    """
                    DELETE FROM audit_logs
                    WHERE actor_user_id = ?

                       OR (
                           resource_type = 'WORKFLOW'
                           AND resource_id IN (
                               SELECT workflow_id::text
                               FROM workflow_runs
                               WHERE requested_by = ?
                           )
                       )

                       OR (
                           resource_type = 'EXECUTION'
                           AND resource_id IN (
                               SELECT e.execution_id::text
                               FROM job_executions e
                               JOIN jobs j ON j.id = e.job_id
                               WHERE j.created_by = ?
                           )
                       )
                    """,
                    owner,
                    owner,
                    owner
            );

            jdbc.update(
                    """
                    DELETE FROM outbox_events
                    WHERE aggregate_type = 'EXECUTION'
                      AND aggregate_id IN (
                          SELECT e.execution_id::text
                          FROM job_executions e
                          JOIN jobs j ON j.id = e.job_id
                          WHERE j.created_by = ?
                      )
                    """,
                    owner
            );

            jdbc.update(
                    """
                    DELETE FROM workflow_run_edges
                    WHERE run_id IN (
                        SELECT id FROM workflow_runs
                        WHERE requested_by = ?
                    )
                    """,
                    owner
            );

            jdbc.update(
                    """
                    DELETE FROM workflow_run_nodes
                    WHERE run_id IN (
                        SELECT id FROM workflow_runs
                        WHERE requested_by = ?
                    )
                    """,
                    owner
            );

            jdbc.update(
                    """
                    DELETE FROM workflow_runs
                    WHERE requested_by = ?
                    """,
                    owner
            );

            jdbc.update(
                    """
                    DELETE FROM job_executions
                    WHERE job_id IN (
                        SELECT id FROM jobs
                        WHERE created_by = ?
                    )
                    """,
                    owner
            );

            jdbc.update(
                    """
                    DELETE FROM job_dependencies
                    WHERE created_by = ?
                    """,
                    owner
            );

            jdbc.update(
                    "DELETE FROM jobs WHERE created_by = ?",
                    owner
            );

            jdbc.update(
                    "DELETE FROM app_users WHERE id = ?",
                    owner
            );
        });
    }

    @Test
    void shouldRollbackFinalizationAndReconciliationTogether() {

        var run = createWorkflow(a);

        orchestration.process(run.id(), 10);

        var originalNode = node(run.id(), a);

        completeExecution(
                originalNode.executionRowId()
        );

        var originalRun = workflows.findById(
                run.id()
        ).orElseThrow();

        String auditSql = """
                SELECT COUNT(*)
                FROM audit_logs
                WHERE resource_type = 'WORKFLOW'
                  AND resource_id = ?
                  AND action = 'WORKFLOW_SUCCEEDED'
                """;

        transaction().executeWithoutResult(status -> {

            var result = orchestration.process(
                    run.id(),
                    10
            );

            assertEquals(
                    1,
                    result.reconciledNodes()
            );

            assertEquals(
                    WorkflowRunStatus.SUCCEEDED,
                    workflows.findById(
                            run.id()
                    ).orElseThrow().status()
            );

            assertEquals(
                    WorkflowNodeStatus.SUCCEEDED,
                    node(run.id(), a).status()
            );

            assertEquals(
                    1,
                    count(
                            auditSql,
                            run.workflowId().toString()
                    )
            );

            assertEquals(
                    1,
                    reconciliationAuditCount(
                            run.workflowId()
                    )
            );

            status.setRollbackOnly();
        });

        assertEquals(
                originalRun,
                workflows.findById(
                        run.id()
                ).orElseThrow()
        );

        assertEquals(
                originalNode,
                node(run.id(), a)
        );

        assertEquals(
                0,
                count(
                        auditSql,
                        run.workflowId().toString()
                )
        );

        assertEquals(
                0,
                reconciliationAuditCount(
                        run.workflowId()
                )
        );

        var retry = orchestration.process(
                run.id(),
                10
        );

        assertEquals(1, retry.reconciledNodes());

        assertEquals(
                WorkflowRunStatus.SUCCEEDED,
                workflows.findById(
                        run.id()
                ).orElseThrow().status()
        );

        assertEquals(
                1,
                count(
                        auditSql,
                        run.workflowId().toString()
                )
        );

        assertEquals(
                1,
                reconciliationAuditCount(
                        run.workflowId()
                )
        );

        assertEquals(
                1,
                executionCount(a)
        );
    }


    private WorkflowModels.Run authorizedCancel(
            UUID workflowId,
            long version
    ) {

        authenticate();

        try {

            return cancellationCommands.cancel(
                    workflowId,
                    version
            );

        } finally {

            SecurityContextHolder.clearContext();
        }
    }

    private WorkflowModels.Run persistedRun(long runId) {

        return workflows.findById(runId)
                .orElseThrow();
    }

    private long cancellationRequestCount(UUID workflowId) {

        return count(
                """
                SELECT COUNT(*)
                FROM audit_logs
                WHERE resource_type = 'WORKFLOW'
                  AND resource_id = ?
                  AND action = 'WORKFLOW_CANCEL_REQUESTED'
                """,
                workflowId.toString()
        );
    }

    private long workflowActionCount(
            UUID workflowId,
            String action
    ) {

        return count(
                """
                SELECT COUNT(*)
                FROM audit_logs
                WHERE resource_type = 'WORKFLOW'
                  AND resource_id = ?
                  AND action = ?
                """,
                workflowId.toString(),
                action
        );
    }

    @Test
    void shouldSerializeConcurrentAuthorizedCancellationRequests()
            throws Exception {

        var run = createWorkflow(a);

        var result = race(

                () -> authorizedCancel(
                        run.workflowId(),
                        0
                ),

                () -> authorizedCancel(
                        run.workflowId(),
                        0
                )
        );

        assertEquals(
                result.first(),
                result.second()
        );

        var requested = persistedRun(run.id());

        assertEquals(
                WorkflowRunStatus.CANCEL_REQUESTED,
                requested.status()
        );

        assertEquals(1, requested.version());

        assertNotNull(
                requested.cancellationRequestedAt()
        );

        assertEquals(
                1,
                cancellationRequestCount(
                        run.workflowId()
                )
        );

        assertEquals(
                1,
                count(
                        """
                        SELECT COUNT(*)
                        FROM audit_logs
                        WHERE resource_type = 'WORKFLOW'
                          AND resource_id = ?
                          AND action =
                              'WORKFLOW_CANCEL_REQUESTED'
                          AND actor_type = 'USER'
                          AND actor_user_id = ?
                        """,
                        run.workflowId().toString(),
                        owner
                )
        );

        var processed = orchestration.process(
                run.id(),
                10
        );

        assertEquals(0, processed.releasedNodes());

        assertEquals(
                WorkflowRunStatus.CANCELLED,
                persistedRun(run.id()).status()
        );

        assertEquals(
                WorkflowNodeStatus.CANCELLED,
                node(run.id(), a).status()
        );

        assertEquals(0, executionCount(a));

        assertEquals(
                1,
                workflowActionCount(
                        run.workflowId(),
                        "WORKFLOW_CANCELLED"
                )
        );
    }

    @Test
    void shouldRollbackAuthorizedCancellationRequestAndAudit() {

        var run = createWorkflow(a);

        var originalNode = node(run.id(), a);

        transaction().executeWithoutResult(status -> {

            var requested = authorizedCancel(
                    run.workflowId(),
                    0
            );

            assertEquals(
                    WorkflowRunStatus.CANCEL_REQUESTED,
                    requested.status()
            );

            assertEquals(1, requested.version());

            assertEquals(
                    1,
                    cancellationRequestCount(
                            run.workflowId()
                    )
            );

            status.setRollbackOnly();
        });

        assertEquals(
                run,
                persistedRun(run.id())
        );

        assertEquals(
                originalNode,
                node(run.id(), a)
        );

        assertEquals(
                0,
                cancellationRequestCount(
                        run.workflowId()
                )
        );

        var retry = authorizedCancel(
                run.workflowId(),
                0
        );

        assertEquals(
                WorkflowRunStatus.CANCEL_REQUESTED,
                retry.status()
        );

        assertEquals(1, retry.version());

        assertEquals(
                1,
                cancellationRequestCount(
                        run.workflowId()
                )
        );
    }

    @Test
    void shouldRollbackCancellationProcessingButPreserveDurableRequest() {

        dependency(b, a);

        var run = createWorkflow(b);

        var execution = releaseService.releaseReady(
                run.id(),
                10
        ).getFirst();

        var requested = authorizedCancel(
                run.workflowId(),
                0
        );

        var originalRoot = node(run.id(), a);

        var originalTarget = node(run.id(), b);

        String eventSql = """
                SELECT COUNT(*)
                FROM outbox_events
                WHERE aggregate_type = 'EXECUTION'
                  AND aggregate_id = ?
                  AND event_type = 'EXECUTION_CANCELLED'
                """;

        String auditSql = """
                SELECT COUNT(*)
                FROM audit_logs
                WHERE resource_type = 'EXECUTION'
                  AND resource_id = ?
                  AND action = 'EXECUTION_CANCELLED'
                """;

        String executionSql = """
                SELECT status
                FROM job_executions
                WHERE id = ?
                """;

        transaction().executeWithoutResult(status -> {

            orchestration.process(
                    run.id(),
                    10
            );

            assertEquals(
                    WorkflowRunStatus.CANCELLED,
                    persistedRun(run.id()).status()
            );

            assertEquals(
                    WorkflowNodeStatus.CANCELLED,
                    node(run.id(), a).status()
            );

            assertEquals(
                    WorkflowNodeStatus.CANCELLED,
                    node(run.id(), b).status()
            );

            assertEquals(
                    "CANCELLED",
                    jdbc.queryForObject(
                            executionSql,
                            String.class,
                            execution.executionRowId()
                    )
            );

            assertEquals(
                    1,
                    count(
                            eventSql,
                            execution.executionId().toString()
                    )
            );

            assertEquals(
                    1,
                    count(
                            auditSql,
                            execution.executionId().toString()
                    )
            );

            assertEquals(
                    2,
                    workflowActionCount(
                            run.workflowId(),
                            "WORKFLOW_NODE_CANCELLED"
                    )
            );

            status.setRollbackOnly();
        });

        assertEquals(
                requested,
                persistedRun(run.id())
        );

        assertEquals(
                originalRoot,
                node(run.id(), a)
        );

        assertEquals(
                originalTarget,
                node(run.id(), b)
        );

        assertEquals(
                "SCHEDULED",
                jdbc.queryForObject(
                        executionSql,
                        String.class,
                        execution.executionRowId()
                )
        );

        assertEquals(
                0,
                count(
                        eventSql,
                        execution.executionId().toString()
                )
        );

        assertEquals(
                0,
                count(
                        auditSql,
                        execution.executionId().toString()
                )
        );

        assertEquals(
                0,
                workflowActionCount(
                        run.workflowId(),
                        "WORKFLOW_NODE_CANCELLED"
                )
        );

        assertEquals(
                0,
                workflowActionCount(
                        run.workflowId(),
                        "WORKFLOW_CANCELLED"
                )
        );

        assertEquals(
                1,
                cancellationRequestCount(
                        run.workflowId()
                )
        );

        orchestration.process(run.id(), 10);

        assertEquals(
                WorkflowRunStatus.CANCELLED,
                persistedRun(run.id()).status()
        );

        assertEquals(
                1,
                count(
                        eventSql,
                        execution.executionId().toString()
                )
        );

        assertEquals(
                1,
                count(
                        auditSql,
                        execution.executionId().toString()
                )
        );

        assertEquals(1, executionCount(a));

        assertEquals(0, executionCount(b));
    }

    @Test
    void shouldPreserveSuccessfulWorkflowWhenFinalizationWinsCancellationRace()
            throws Exception {

        var run = createWorkflow(a);

        orchestration.process(run.id(), 10);

        completeExecution(
                node(run.id(), a).executionRowId()
        );

        var result = race(

                () -> orchestration.process(
                        run.id(),
                        10
                ),

                () -> authorizedCancel(
                        run.workflowId(),
                        0
                )
        );

        assertEquals(
                1,
                result.first().reconciledNodes()
        );

        assertEquals(
                WorkflowRunStatus.SUCCEEDED,
                result.second().status()
        );

        var completed = persistedRun(run.id());

        assertEquals(
                WorkflowRunStatus.SUCCEEDED,
                completed.status()
        );

        assertEquals(1, completed.version());

        assertNull(
                completed.cancellationRequestedAt()
        );

        assertEquals(
                0,
                cancellationRequestCount(
                        run.workflowId()
                )
        );

        assertEquals(
                1,
                workflowActionCount(
                        run.workflowId(),
                        "WORKFLOW_SUCCEEDED"
                )
        );

        assertEquals(
                0,
                workflowActionCount(
                        run.workflowId(),
                        "WORKFLOW_CANCELLED"
                )
        );
    }

    @Test
    void shouldPreserveCancellationWhenRequestWinsFinalizationRace()
            throws Exception {

        var run = createWorkflow(a);

        orchestration.process(run.id(), 10);

        completeExecution(
                node(run.id(), a).executionRowId()
        );

        var result = race(

                () -> authorizedCancel(
                        run.workflowId(),
                        0
                ),

                () -> orchestration.process(
                        run.id(),
                        10
                )
        );

        assertEquals(
                WorkflowRunStatus.CANCEL_REQUESTED,
                result.first().status()
        );

        assertEquals(
                1,
                result.second().reconciledNodes()
        );

        assertEquals(
                0,
                result.second().releasedNodes()
        );

        var completed = persistedRun(run.id());

        assertEquals(
                WorkflowRunStatus.CANCELLED,
                completed.status()
        );

        assertEquals(2, completed.version());

        assertEquals(
                WorkflowNodeStatus.SUCCEEDED,
                node(run.id(), a).status()
        );

        assertEquals(
                1,
                cancellationRequestCount(
                        run.workflowId()
                )
        );

        assertEquals(
                1,
                workflowActionCount(
                        run.workflowId(),
                        "WORKFLOW_CANCELLED"
                )
        );

        assertEquals(
                0,
                workflowActionCount(
                        run.workflowId(),
                        "WORKFLOW_SUCCEEDED"
                )
        );

        assertEquals(1, executionCount(a));
    }

    @Test
    void shouldRollbackTransitiveFailurePropagationAndFinalization() {

        dependency(b, a);

        dependency(c, b);

        var run = createWorkflow(c);

        assertEquals(
                1,
                jdbc.update(
                        """
                        UPDATE jobs
                        SET status = 'ARCHIVED',
                            version = version + 1
                        WHERE id = ?
                        """,
                        a
                )
        );

        var originalNodes =
                workflows.findNodes(run.id());

        transaction().executeWithoutResult(status -> {

            var result = orchestration.process(
                    run.id(),
                    10
            );

            assertEquals(3, result.skippedNodes());

            assertEquals(0, result.releasedNodes());

            assertEquals(
                    WorkflowRunStatus.FAILED,
                    persistedRun(run.id()).status()
            );

            for (var item :
                    workflows.findNodes(run.id())) {

                assertEquals(
                        WorkflowNodeStatus.SKIPPED,
                        item.status()
                );

                assertNull(item.executionRowId());
            }

            assertEquals(
                    3,
                    workflowActionCount(
                            run.workflowId(),
                            "WORKFLOW_NODE_SKIPPED"
                    )
            );

            assertEquals(
                    1,
                    workflowActionCount(
                            run.workflowId(),
                            "WORKFLOW_FAILED"
                    )
            );

            status.setRollbackOnly();
        });

        assertEquals(
                run,
                persistedRun(run.id())
        );

        assertEquals(
                originalNodes,
                workflows.findNodes(run.id())
        );

        assertEquals(
                0,
                workflowActionCount(
                        run.workflowId(),
                        "WORKFLOW_NODE_SKIPPED"
                )
        );

        assertEquals(
                0,
                workflowActionCount(
                        run.workflowId(),
                        "WORKFLOW_FAILED"
                )
        );

        var retry = orchestration.process(
                run.id(),
                10
        );

        assertEquals(3, retry.skippedNodes());

        assertEquals(0, retry.releasedNodes());

        assertEquals(
                WorkflowRunStatus.FAILED,
                persistedRun(run.id()).status()
        );

        assertEquals(
                3,
                workflowActionCount(
                        run.workflowId(),
                        "WORKFLOW_NODE_SKIPPED"
                )
        );

        assertEquals(
                1,
                workflowActionCount(
                        run.workflowId(),
                        "WORKFLOW_FAILED"
                )
        );

        assertEquals(0, executionCount(a));

        assertEquals(0, executionCount(b));

        assertEquals(0, executionCount(c));
    }

}
