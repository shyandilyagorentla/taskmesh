package com.taskmesh.backend.workflow;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.dao.InvalidDataAccessApiUsageException;
import org.springframework.jdbc.core.JdbcTemplate;

import org.springframework.test.context.ActiveProfiles;
import org.springframework.transaction.annotation.Transactional;

import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

@SpringBootTest
@ActiveProfiles("test")
@Transactional
class WorkflowSchemaIntegrationTest {

    @Autowired
    private JdbcTemplate jdbc;

    @Autowired
    private WorkflowRepository workflows;

    @Autowired
    private WorkflowCreationService creation;

    @Autowired
    private WorkflowNodeReleaseService releaseService;

    @Autowired
    private WorkflowOutcomeReconciliationService reconciliation;

    @Autowired
    private WorkflowOrchestrationProcessor orchestration;

    @Autowired
    private WorkflowFailurePropagationService propagation;

    @Autowired
    private WorkflowFinalizationService finalization;

    @Autowired
    private WorkflowCancellationService cancellation;

    @Autowired
    private com.taskmesh.backend.execution.ExecutionLifecycleService
            executionLifecycle;

    @Autowired
    private com.taskmesh.backend.execution.ExecutionOutcomeService
            executionOutcomes;









    private long owner;

    private long a;

    private long b;

    private long c;

    private long d;

    @BeforeEach
    void prepare() {

        assertEquals(
                "taskmesh_test",
                jdbc.queryForObject(
                        "SELECT current_database()",
                        String.class
                )
        );

        owner = jdbc.queryForObject(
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
                "phase13-schema-" + UUID.randomUUID()
                        + "@taskmesh.test",
                "test-only-password-hash",
                "Workflow Schema Test"
        );

        a = createJob();

        b = createJob();

        c = createJob();

        d = createJob();
    }

    private long createJob() {

        return jdbc.queryForObject(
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
                "phase13-schema-" + UUID.randomUUID()
        );
    }

    private long run(UUID requestId) {

        return jdbc.queryForObject(
                """
                INSERT INTO workflow_runs (
                    request_id,
                    requested_by,
                    target_job_id
                )
                VALUES (?, ?, ?)
                RETURNING id
                """,
                Long.class,
                requestId,
                owner,
                d
        );
    }

    private long run() {

        return run(UUID.randomUUID());
    }

    private void node(
            long runId,
            long jobId,
            int position
    ) {

        assertEquals(
                1,

                jdbc.update(
                        """
                        INSERT INTO workflow_run_nodes (
                            run_id,
                            job_id,
                            topological_index,
                            job_name,
                            job_version,
                            job_type,
                            priority,
                            payload,
                            timeout_seconds,
                            max_retries,
                            retry_delay_seconds,
                            retry_strategy,
                            retry_max_delay_seconds,
                            retry_jitter_percent
                        )
                        SELECT
                            ?,
                            id,
                            ?,
                            name,
                            version,
                            job_type,
                            priority,
                            payload,
                            timeout_seconds,
                            max_retries,
                            retry_delay_seconds,
                            retry_strategy,
                            retry_max_delay_seconds,
                            retry_jitter_percent
                        FROM jobs
                        WHERE id = ?
                        """,
                        runId,
                        position,
                        jobId
                )
        );
    }

    private void edge(
            long runId,
            long dependent,
            long prerequisite,
            int dependentIndex,
            int prerequisiteIndex,
            String type
    ) {

        jdbc.update(
                """
                INSERT INTO workflow_run_edges (
                    run_id,
                    job_id,
                    depends_on_job_id,
                    dependent_index,
                    prerequisite_index,
                    dependency_type
                )
                VALUES (?, ?, ?, ?, ?, ?)
                """,
                runId,
                dependent,
                prerequisite,
                dependentIndex,
                prerequisiteIndex,
                type
        );
    }

    private long execution(long jobId) {

        return jdbc.queryForObject(
                """
                INSERT INTO job_executions (
                    job_id,
                    trigger_type,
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
                    'DEPENDENCY',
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
                jobId
        );
    }

    private void release(
            long runId,
            long jobId,
            long executionId
    ) {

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
                executionId,
                runId,
                jobId
        );
    }

    private long count(
            String sql,
            Object... arguments
    ) {

        return jdbc.queryForObject(
                sql,
                Long.class,
                arguments
        );
    }

    @Test
    void shouldPersistDiamondWorkflowSnapshot() {

        long runId = run();

        node(runId, a, 0);
        node(runId, b, 1);
        node(runId, c, 2);
        node(runId, d, 3);

        edge(runId, b, a, 1, 0, "ON_SUCCESS");
        edge(runId, c, a, 2, 0, "ON_SUCCESS");
        edge(runId, d, b, 3, 1, "ON_SUCCESS");
        edge(runId, d, c, 3, 2, "ON_COMPLETION");

        assertEquals(
                4,
                count(
                        """
                        SELECT COUNT(*)
                        FROM workflow_run_nodes
                        WHERE run_id = ?
                          AND status = 'WAITING'
                          AND execution_row_id IS NULL
                        """,
                        runId
                )
        );

        assertEquals(
                4,
                count(
                        """
                        SELECT COUNT(*)
                        FROM workflow_run_edges
                        WHERE run_id = ?
                        """,
                        runId
                )
        );

        long executionId = execution(a);

        release(runId, a, executionId);

        assertEquals(
                1,
                count(
                        """
                        SELECT COUNT(*)
                        FROM workflow_run_nodes
                        WHERE run_id = ?
                          AND job_id = ?
                          AND execution_row_id = ?
                          AND status = 'RELEASED'
                          AND released_at IS NOT NULL
                          AND version = 1
                        """,
                        runId,
                        a,
                        executionId
                )
        );

        assertEquals(
                3,
                count(
                        """
                        SELECT COUNT(*)
                        FROM workflow_run_nodes
                        WHERE run_id = ?
                          AND status = 'WAITING'
                          AND execution_row_id IS NULL
                        """,
                        runId
                )
        );
    }

    @Test
    void shouldPersistIndependentRunsOfSameJob() {

        long first = run();

        long second = run();

        assertNotEquals(first, second);

        node(first, a, 0);

        node(second, a, 0);

        long firstExecution = execution(a);

        long secondExecution = execution(a);

        release(first, a, firstExecution);

        release(second, a, secondExecution);

        assertNotEquals(
                firstExecution,
                secondExecution
        );

        assertEquals(
                2,
                count(
                        """
                        SELECT COUNT(DISTINCT execution_row_id)
                        FROM workflow_run_nodes
                        WHERE run_id IN (?, ?)
                          AND job_id = ?
                        """,
                        first,
                        second,
                        a
                )
        );
    }

    @Test
    void shouldRejectDuplicateRequestIdentity() {

        UUID requestId = UUID.randomUUID();

        run(requestId);

        assertThrows(
                DataIntegrityViolationException.class,
                () -> run(requestId)
        );
    }

    @Test
    void shouldRejectDuplicateJobWithinRun() {

        long runId = run();

        node(runId, a, 0);

        assertThrows(
                DataIntegrityViolationException.class,
                () -> node(runId, a, 1)
        );
    }

    @Test
    void shouldRejectDuplicateTopologicalIndex() {

        long runId = run();

        node(runId, a, 0);

        assertThrows(
                DataIntegrityViolationException.class,
                () -> node(runId, b, 0)
        );
    }

    @Test
    void shouldRejectCrossRunDependency() {

        long first = run();

        long second = run();

        node(first, a, 0);

        node(second, b, 1);

        assertThrows(
                DataIntegrityViolationException.class,
                () -> edge(
                        second,
                        b,
                        a,
                        1,
                        0,
                        "ON_SUCCESS"
                )
        );
    }

    @Test
    void shouldRejectBackwardDependencyAndCycle() {

        long runId = run();

        node(runId, a, 0);

        node(runId, b, 1);

        edge(runId, b, a, 1, 0, "ON_SUCCESS");

        assertThrows(
                DataIntegrityViolationException.class,
                () -> edge(
                        runId,
                        a,
                        b,
                        0,
                        1,
                        "ON_COMPLETION"
                )
        );
    }

    @Test
    void shouldRejectDuplicateSnapshotEdge() {

        long runId = run();

        node(runId, a, 0);

        node(runId, b, 1);

        edge(runId, b, a, 1, 0, "ON_SUCCESS");

        assertThrows(
                DataIntegrityViolationException.class,
                () -> edge(
                        runId,
                        b,
                        a,
                        1,
                        0,
                        "ON_COMPLETION"
                )
        );
    }

    @Test
    void shouldRejectExecutionBelongingToDifferentJob() {

        long runId = run();

        node(runId, a, 0);

        long wrongExecution = execution(b);

        assertThrows(
                DataIntegrityViolationException.class,
                () -> release(
                        runId,
                        a,
                        wrongExecution
                )
        );
    }

    @Test
    void shouldRejectExecutionReuseAcrossRuns() {

        long first = run();

        long second = run();

        node(first, a, 0);

        node(second, a, 0);

        long executionId = execution(a);

        release(first, a, executionId);

        assertThrows(
                DataIntegrityViolationException.class,
                () -> release(
                        second,
                        a,
                        executionId
                )
        );
    }

    @Test
    void shouldRejectReleasedNodeWithoutExecution() {

        long runId = run();

        node(runId, a, 0);

        assertThrows(
                DataIntegrityViolationException.class,
                () -> jdbc.update(
                        """
                        UPDATE workflow_run_nodes
                        SET status = 'RELEASED'
                        WHERE run_id = ?
                          AND job_id = ?
                        """,
                        runId,
                        a
                )
        );
    }

    @Test
    void shouldRejectWaitingNodeWithExecution() {

        long runId = run();

        node(runId, a, 0);

        long executionId = execution(a);

        assertThrows(
                DataIntegrityViolationException.class,
                () -> jdbc.update(
                        """
                        UPDATE workflow_run_nodes
                        SET execution_row_id = ?,
                            released_at = clock_timestamp()
                        WHERE run_id = ?
                          AND job_id = ?
                        """,
                        executionId,
                        runId,
                        a
                )
        );
    }

    @Test
    void shouldRejectTerminalNodeWithoutCompletionTime() {

        long runId = run();

        node(runId, a, 0);

        assertThrows(
                DataIntegrityViolationException.class,
                () -> jdbc.update(
                        """
                        UPDATE workflow_run_nodes
                        SET status = 'SKIPPED'
                        WHERE run_id = ?
                          AND job_id = ?
                        """,
                        runId,
                        a
                )
        );
    }

    @Test
    void shouldRejectInvalidRetryConfigurationSnapshot() {

        long runId = run();

        node(runId, a, 0);

        assertThrows(
                DataIntegrityViolationException.class,
                () -> jdbc.update(
                        """
                        UPDATE workflow_run_nodes
                        SET retry_strategy = 'FIXED',
                            retry_jitter_percent = 25
                        WHERE run_id = ?
                          AND job_id = ?
                        """,
                        runId,
                        a
                )
        );
    }

    @Test
    void shouldRejectCompletedWorkflowWithoutTimestamp() {

        long runId = run();

        assertThrows(
                DataIntegrityViolationException.class,
                () -> jdbc.update(
                        """
                        UPDATE workflow_runs
                        SET status = 'SUCCEEDED'
                        WHERE id = ?
                        """,
                        runId
                )
        );
    }

    @Test
    void shouldPreserveJobConfigurationSnapshot() {

        long runId = run();

        node(runId, a, 0);

        jdbc.update(
                """
                UPDATE jobs
                SET priority = 'CRITICAL',
                    payload = '{"durationMs":500}'::jsonb,
                    version = version + 1
                WHERE id = ?
                """,
                a
        );

        assertEquals(
                1,
                count(
                        """
                        SELECT COUNT(*)
                        FROM workflow_run_nodes
                        WHERE run_id = ?
                          AND job_id = ?
                          AND priority = 'NORMAL'
                          AND payload->>'durationMs' = '100'
                          AND job_version = 0
                        """,
                        runId,
                        a
                )
        );
    }

    @Test
    void shouldRetrieveWorkflowByAllIdentities() {

        UUID requestId = UUID.randomUUID();

        long runId = run(requestId);

        var persisted = workflows.findById(
                runId
        ).orElseThrow();

        assertEquals(runId, persisted.id());

        assertNotNull(persisted.workflowId());

        assertEquals(requestId, persisted.requestId());

        assertEquals(owner, persisted.requestedBy());

        assertEquals(d, persisted.targetJobId());

        assertEquals(
                WorkflowRunStatus.RUNNING,
                persisted.status()
        );

        assertEquals(0, persisted.version());

        assertNotNull(persisted.createdAt());

        assertNotNull(persisted.updatedAt());

        assertNull(persisted.completedAt());

        assertNull(persisted.cancellationRequestedAt());

        assertEquals(

                persisted,

                workflows.findByWorkflowId(
                        persisted.workflowId()
                ).orElseThrow()
        );

        assertEquals(

                persisted,

                workflows.findByRequest(
                        owner,
                        requestId
                ).orElseThrow()
        );

        assertTrue(
                workflows.findByRequest(
                        Long.MAX_VALUE,
                        requestId
                ).isEmpty()
        );

        assertTrue(
                workflows.findById(
                        Long.MAX_VALUE
                ).isEmpty()
        );

        assertTrue(
                workflows.findByWorkflowId(
                        UUID.randomUUID()
                ).isEmpty()
        );
    }

    @Test
    void shouldRetrieveGraphInDeterministicOrder() {

        long runId = run();

        node(runId, d, 3);

        node(runId, c, 2);

        node(runId, a, 0);

        node(runId, b, 1);

        edge(runId, d, c, 3, 2, "ON_COMPLETION");

        edge(runId, d, b, 3, 1, "ON_SUCCESS");

        edge(runId, c, a, 2, 0, "ON_SUCCESS");

        edge(runId, b, a, 1, 0, "ON_SUCCESS");

        var nodes = workflows.findNodes(runId);

        assertEquals(

                java.util.List.of(a, b, c, d),

                nodes.stream()
                        .map(WorkflowModels.Node::jobId)
                        .toList()
        );

        for (int index = 0; index < nodes.size(); index++) {

            assertEquals(

                    index,

                    nodes.get(index).topologicalIndex()
            );

            assertEquals(

                    WorkflowNodeStatus.WAITING,

                    nodes.get(index).status()
            );

            assertNull(
                    nodes.get(index).executionRowId()
            );
        }

        var edges = workflows.findEdges(runId);

        assertEquals(4, edges.size());

        assertEquals(b, edges.get(0).jobId());

        assertEquals(c, edges.get(1).jobId());

        assertEquals(b, edges.get(2).dependsOnJobId());

        assertEquals(c, edges.get(3).dependsOnJobId());

        assertEquals(

                com.taskmesh.common.domain.DependencyType.ON_COMPLETION,

                edges.get(3).dependencyType()
        );

        assertThrows(

                UnsupportedOperationException.class,

                () -> nodes.clear()
        );

        assertThrows(

                UnsupportedOperationException.class,

                () -> edges.clear()
        );

        long independent = run();

        assertTrue(
                workflows.findNodes(independent).isEmpty()
        );

        assertTrue(
                workflows.findEdges(independent).isEmpty()
        );
    }

    @Test
    void shouldRetrieveUniqueNodeByExecutionIdentity() {

        long first = run();

        long second = run();

        node(first, a, 0);

        node(second, a, 0);

        long executionId = execution(a);

        assertTrue(
                workflows.findNodeByExecutionRowId(
                        executionId
                ).isEmpty()
        );

        release(first, a, executionId);

        var released = workflows.findNodeByExecutionRowId(
                executionId
        ).orElseThrow();

        assertEquals(first, released.runId());

        assertEquals(a, released.jobId());

        assertEquals(
                executionId,
                released.executionRowId()
        );

        assertEquals(

                WorkflowNodeStatus.RELEASED,

                released.status()
        );

        assertEquals(1, released.version());

        assertNotNull(released.releasedAt());

        assertNull(released.completedAt());

        assertEquals(

                released,

                workflows.findNode(
                        first,
                        a
                ).orElseThrow()
        );

        assertNull(

                workflows.findNode(
                        second,
                        a
                ).orElseThrow().executionRowId()
        );

        assertTrue(

                workflows.findNode(
                        second,
                        b
                ).isEmpty()
        );
    }

    @Test
    void shouldMapCompleteJobConfigurationSnapshot() {

        jdbc.update(
                """
                UPDATE jobs

                SET name = 'Workflow snapshot fixture',

                    priority = 'HIGH',

                    timeout_seconds = 120,

                    max_retries = 5,

                    retry_delay_seconds = 3,

                    retry_strategy = 'EXPONENTIAL',

                    retry_max_delay_seconds = 120,

                    retry_jitter_percent = 25,

                    payload = '{"durationMs":750}'::jsonb,

                    version = 7

                WHERE id = ?
                """,

                a
        );

        long runId = run();

        node(runId, a, 0);

        var snapshot = workflows.findNode(

                runId,

                a

        ).orElseThrow().snapshot();

        assertEquals(
                "Workflow snapshot fixture",
                snapshot.name()
        );

        assertEquals(7, snapshot.jobVersion());

        assertEquals(
                com.taskmesh.common.domain.JobType.SIMULATION,
                snapshot.jobType()
        );

        assertEquals(
                com.taskmesh.common.domain.JobPriority.HIGH,
                snapshot.priority()
        );

        assertEquals(120, snapshot.timeoutSeconds());

        assertEquals(5, snapshot.maxRetries());

        assertEquals(3, snapshot.retryDelaySeconds());

        assertEquals(
                com.taskmesh.common.domain.RetryStrategy.EXPONENTIAL,
                snapshot.retryStrategy()
        );

        assertEquals(
                120,
                snapshot.retryMaxDelaySeconds()
        );

        assertEquals(
                25,
                snapshot.retryJitterPercent()
        );

        assertEquals(

                Boolean.TRUE,

                jdbc.queryForObject(
                        """
                        SELECT CAST(? AS jsonb)
                            = '{"durationMs":750}'::jsonb
                        """,

                        Boolean.class,

                        snapshot.payloadJson()
                )
        );

        jdbc.update(
                """
                UPDATE jobs

                SET name = 'Changed job',

                    priority = 'LOW',

                    payload = '{"durationMs":100}'::jsonb,

                    version = version + 1

                WHERE id = ?
                """,

                a
        );

        assertEquals(

                snapshot,

                workflows.findNode(
                        runId,
                        a
                ).orElseThrow().snapshot()
        );
    }

    @Test
    void shouldDiscoverOnlyActiveWorkflowRuns() {

        long first = run();

        long completed = run();

        long cancelling = run();

        long last = run();

        jdbc.update(
                """
                UPDATE workflow_runs
                SET status = 'SUCCEEDED',
                    completed_at = clock_timestamp(),
                    updated_at = clock_timestamp()
                WHERE id = ?
                """,
                completed
        );

        jdbc.update(
                """
                UPDATE workflow_runs
                SET status = 'CANCEL_REQUESTED',
                    cancellation_requested_at = clock_timestamp(),
                    updated_at = clock_timestamp()
                WHERE id = ?
                """,
                cancelling
        );

        assertEquals(

                java.util.List.of(first, cancelling),

                workflows.findActiveRunIds(
                        first - 1,
                        2
                )
        );

        assertEquals(

                java.util.List.of(last),

                workflows.findActiveRunIds(
                        cancelling,
                        2
                )
        );

        assertTrue(

                workflows.findActiveRunIds(
                        last,
                        100
                ).isEmpty()
        );

        assertInstanceOf(

                IllegalArgumentException.class,

                assertThrows(

                        InvalidDataAccessApiUsageException.class,

                        () -> workflows.findActiveRunIds(
                                -1,
                                20
                        )

                ).getCause()
        );

        assertInstanceOf(

                IllegalArgumentException.class,

                assertThrows(

                        InvalidDataAccessApiUsageException.class,

                        () -> workflows.findActiveRunIds(
                                0,
                                101
                        )

                ).getCause()
        );

        assertInstanceOf(

                IllegalArgumentException.class,

                assertThrows(

                        InvalidDataAccessApiUsageException.class,

                        () -> workflows.findActiveRunIds(
                                0,
                                0
                        )

                ).getCause()
        );
    }

    @Test
    void shouldLockAndRetrieveCurrentWorkflowRun() {

        long runId = run();

        var locked = workflows.lockRun(
                runId
        ).orElseThrow();

        assertEquals(

                workflows.findById(runId).orElseThrow(),

                locked
        );

        jdbc.update(
                """
                UPDATE workflow_runs

                SET status = 'CANCEL_REQUESTED',

                    cancellation_requested_at = clock_timestamp(),

                    updated_at = clock_timestamp(),

                    version = version + 1

                WHERE id = ?
                """,

                runId
        );

        var updated = workflows.lockRun(
                runId
        ).orElseThrow();

        assertEquals(

                WorkflowRunStatus.CANCEL_REQUESTED,

                updated.status()
        );

        assertEquals(1, updated.version());

        assertNotNull(
                updated.cancellationRequestedAt()
        );

        assertNull(updated.completedAt());

        assertTrue(
                workflows.lockRun(
                        Long.MAX_VALUE
                ).isEmpty()
        );
    }


    private void authenticateWorkflowActor(
            long actorId,
            String role
    ) {

        var jwt =
                org.springframework.security.oauth2.jwt.Jwt
                        .withTokenValue("workflow-test")
                        .header("alg", "none")
                        .subject(Long.toString(actorId))
                        .build();

        var authentication =
                new org.springframework.security.oauth2.server
                        .resource.authentication.JwtAuthenticationToken(

                                jwt,

                                java.util.List.of(

                                        new org.springframework.security.core
                                                .authority.SimpleGrantedAuthority(
                                                        "ROLE_" + role
                                                )
                                )
                        );

        var context =
                org.springframework.security.core.context
                        .SecurityContextHolder
                        .createEmptyContext();

        context.setAuthentication(authentication);

        org.springframework.security.core.context
                .SecurityContextHolder
                .setContext(context);
    }

    @org.junit.jupiter.api.AfterEach
    void clearWorkflowAuthentication() {

        org.springframework.security.core.context
                .SecurityContextHolder
                .clearContext();
    }

    private void dependency(
            long dependent,
            long prerequisite,
            String type,
            boolean enabled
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

                VALUES (?, ?, ?, ?, ?)
                """,

                dependent,

                prerequisite,

                type,

                enabled,

                owner
        );
    }

    private void diamond() {

        dependency(b, a, "ON_SUCCESS", true);

        dependency(c, a, "ON_SUCCESS", true);

        dependency(d, b, "ON_SUCCESS", true);

        dependency(d, c, "ON_COMPLETION", true);
    }

    private long ownerRunCount() {

        return count(
                """
                SELECT COUNT(*)

                FROM workflow_runs

                WHERE requested_by = ?
                """,

                owner
        );
    }

    private long workflowAuditCount(UUID workflowId) {

        return count(
                """
                SELECT COUNT(*)

                FROM audit_logs

                WHERE resource_type = 'WORKFLOW'

                  AND resource_id = ?

                  AND action = 'WORKFLOW_CREATED'
                """,

                workflowId.toString()
        );
    }

    @Test
    void shouldCreateSingleJobWorkflow() {

        authenticateWorkflowActor(
                owner,
                "OPERATOR"
        );

        var result = creation.create(
                d,
                UUID.randomUUID()
        );

        assertTrue(result.created());

        var run = result.run();

        assertEquals(owner, run.requestedBy());

        assertEquals(d, run.targetJobId());

        assertEquals(
                WorkflowRunStatus.RUNNING,
                run.status()
        );

        var nodes = workflows.findNodes(run.id());

        assertEquals(1, nodes.size());

        assertEquals(d, nodes.getFirst().jobId());

        assertEquals(
                WorkflowNodeStatus.WAITING,
                nodes.getFirst().status()
        );

        assertEquals(
                0,
                nodes.getFirst().topologicalIndex()
        );

        assertNull(
                nodes.getFirst().executionRowId()
        );

        assertTrue(
                workflows.findEdges(run.id()).isEmpty()
        );

        assertEquals(
                1,
                workflowAuditCount(run.workflowId())
        );

        assertEquals(
                0,
                count("SELECT COUNT(*) FROM job_executions")
        );
    }

    @Test
    void shouldCreateCompleteDiamondWorkflow() {

        diamond();

        authenticateWorkflowActor(
                owner,
                "OPERATOR"
        );

        var run = creation.create(
                d,
                UUID.randomUUID()
        ).run();

        var nodes = workflows.findNodes(run.id());

        assertEquals(

                java.util.List.of(a, b, c, d),

                nodes.stream()
                        .map(WorkflowModels.Node::jobId)
                        .toList()
        );

        assertEquals(
                4,
                workflows.findEdges(run.id()).size()
        );

        for (var node : nodes) {

            assertEquals(
                    WorkflowNodeStatus.WAITING,
                    node.status()
            );

            assertNull(node.executionRowId());

            assertEquals(0, node.version());
        }

        for (var edge : workflows.findEdges(run.id())) {

            assertTrue(

                    edge.prerequisiteIndex()

                            < edge.dependentIndex()
            );
        }

        assertEquals(
                0,
                count("SELECT COUNT(*) FROM job_executions")
        );

        assertEquals(
                1,
                count(
                        """
                        SELECT COUNT(*)

                        FROM audit_logs

                        WHERE resource_type = 'WORKFLOW'

                          AND resource_id = ?

                          AND actor_user_id = ?

                          AND new_state->>'nodeCount' = '4'

                          AND new_state->>'edgeCount' = '4'
                        """,

                        run.workflowId().toString(),

                        owner
                )
        );
    }

    @Test
    void shouldExcludeDisabledAndUnrelatedDependencies() {

        dependency(d, b, "ON_SUCCESS", true);

        dependency(d, a, "ON_SUCCESS", false);

        dependency(c, a, "ON_SUCCESS", true);

        authenticateWorkflowActor(
                owner,
                "OPERATOR"
        );

        var run = creation.create(
                d,
                UUID.randomUUID()
        ).run();

        assertEquals(

                java.util.List.of(b, d),

                workflows.findNodes(run.id())
                        .stream()
                        .map(WorkflowModels.Node::jobId)
                        .toList()
        );

        assertEquals(
                1,
                workflows.findEdges(run.id()).size()
        );
    }

    @Test
    void shouldReturnSameWorkflowForRepeatedRequest() {

        diamond();

        authenticateWorkflowActor(
                owner,
                "OPERATOR"
        );

        UUID requestId = UUID.randomUUID();

        var first = creation.create(d, requestId);

        for (int attempt = 0; attempt < 5; attempt++) {

            var repeated =
                    creation.create(d, requestId);

            assertFalse(repeated.created());

            assertEquals(
                    first.run(),
                    repeated.run()
            );
        }

        assertEquals(1, ownerRunCount());

        assertEquals(
                4,
                workflows.findNodes(
                        first.run().id()
                ).size()
        );

        assertEquals(
                1,
                workflowAuditCount(
                        first.run().workflowId()
                )
        );

        var independent = creation.create(
                d,
                UUID.randomUUID()
        );

        assertTrue(independent.created());

        assertNotEquals(

                first.run().workflowId(),

                independent.run().workflowId()
        );

        assertEquals(2, ownerRunCount());
    }

    @Test
    void shouldRejectRequestIdentityForDifferentTarget() {

        authenticateWorkflowActor(
                owner,
                "OPERATOR"
        );

        UUID requestId = UUID.randomUUID();

        creation.create(d, requestId);

        assertThrows(

                WorkflowCreationService
                        .RequestConflictException.class,

                () -> creation.create(a, requestId)
        );

        assertEquals(1, ownerRunCount());
    }

    @Test
    void shouldPreserveGraphAndJobSnapshotsAfterEdits() {

        dependency(d, a, "ON_SUCCESS", true);

        authenticateWorkflowActor(
                owner,
                "OPERATOR"
        );

        UUID requestId = UUID.randomUUID();

        var original =
                creation.create(d, requestId).run();

        var originalNodes =
                workflows.findNodes(original.id());

        var originalEdges =
                workflows.findEdges(original.id());

        jdbc.update(
                """
                UPDATE jobs

                SET priority = 'CRITICAL',

                    payload = '{"durationMs":900}'::jsonb,

                    version = version + 1

                WHERE id = ?
                """,

                d
        );

        jdbc.update(
                """
                UPDATE job_dependencies

                SET enabled = false,

                    version = version + 1

                WHERE job_id = ?

                  AND depends_on_job_id = ?
                """,

                d,

                a
        );

        dependency(d, b, "ON_COMPLETION", true);

        assertEquals(

                originalNodes,

                workflows.findNodes(original.id())
        );

        assertEquals(

                originalEdges,

                workflows.findEdges(original.id())
        );

        assertFalse(
                creation.create(d, requestId).created()
        );

        var next = creation.create(
                d,
                UUID.randomUUID()
        ).run();

        assertEquals(

                java.util.List.of(b, d),

                workflows.findNodes(next.id())
                        .stream()
                        .map(WorkflowModels.Node::jobId)
                        .toList()
        );

        assertEquals(

                com.taskmesh.common.domain.JobPriority.CRITICAL,

                workflows.findNode(next.id(), d)
                        .orElseThrow()
                        .snapshot()
                        .priority()
        );

        assertEquals(

                com.taskmesh.common.domain.JobPriority.NORMAL,

                workflows.findNode(original.id(), d)
                        .orElseThrow()
                        .snapshot()
                        .priority()
        );

        assertEquals(

                com.taskmesh.common.domain.DependencyType.ON_COMPLETION,

                workflows.findEdges(next.id())
                        .getFirst()
                        .dependencyType()
        );
    }

    @Test
    void shouldRejectInactivePrerequisiteWithoutPartialRun() {

        diamond();

        jdbc.update(
                """
                UPDATE jobs

                SET status = 'PAUSED'

                WHERE id = ?
                """,

                a
        );

        authenticateWorkflowActor(
                owner,
                "OPERATOR"
        );

        assertThrows(

                IllegalArgumentException.class,

                () -> creation.create(
                        d,
                        UUID.randomUUID()
                )
        );

        assertEquals(0, ownerRunCount());

        assertEquals(
                0,
                count("SELECT COUNT(*) FROM workflow_run_nodes")
        );
    }

    @Test
    void shouldRejectInaccessibleTransitivePrerequisite() {

        diamond();

        long foreignOwner = jdbc.queryForObject(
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

                "phase13-schema-" + UUID.randomUUID()
                        + "@taskmesh.test",

                "test-only-password-hash",

                "Foreign Workflow Owner"
        );

        jdbc.update(
                """
                UPDATE jobs

                SET created_by = ?

                WHERE id = ?
                """,

                foreignOwner,

                a
        );

        authenticateWorkflowActor(
                owner,
                "OPERATOR"
        );

        assertThrows(

                org.springframework.security.access
                        .AccessDeniedException.class,

                () -> creation.create(
                        d,
                        UUID.randomUUID()
                )
        );

        assertEquals(0, ownerRunCount());
    }

    @Test
    void shouldRecheckDatabaseActorRole() {

        authenticateWorkflowActor(
                owner,
                "OPERATOR"
        );

        jdbc.update(
                """
                UPDATE app_users

                SET role = 'VIEWER'

                WHERE id = ?
                """,

                owner
        );

        assertThrows(

                org.springframework.security.access
                        .AccessDeniedException.class,

                () -> creation.create(
                        d,
                        UUID.randomUUID()
                )
        );

        assertEquals(0, ownerRunCount());
    }

    @Test
    void shouldRejectOversizedWorkflowGraph() {

        long dependent = d;

        for (int index = 0;

             index < WorkflowCreationService.MAX_NODES;

             index++) {

            long prerequisite = createJob();

            dependency(
                    dependent,
                    prerequisite,
                    "ON_SUCCESS",
                    true
            );

            dependent = prerequisite;
        }

        authenticateWorkflowActor(
                owner,
                "OPERATOR"
        );

        var failure = assertThrows(

                IllegalArgumentException.class,

                () -> creation.create(
                        d,
                        UUID.randomUUID()
                )
        );

        assertTrue(

                failure.getMessage()
                        .contains("node limit")
        );

        assertEquals(0, ownerRunCount());

        assertEquals(
                0,
                count("SELECT COUNT(*) FROM workflow_run_nodes")
        );
    }


    @Test
    void shouldAcceptMaximumWorkflowNodeCount() {

        long dependent = d;

        for (int index = 1;

             index < WorkflowCreationService.MAX_NODES;

             index++) {

            long prerequisite = createJob();

            dependency(
                    dependent,
                    prerequisite,
                    "ON_SUCCESS",
                    true
            );

            dependent = prerequisite;
        }

        authenticateWorkflowActor(
                owner,
                "OPERATOR"
        );

        var result = creation.create(
                d,
                UUID.randomUUID()
        );

        assertTrue(result.created());

        assertEquals(

                WorkflowCreationService.MAX_NODES,

                workflows.findNodes(
                        result.run().id()
                ).size()
        );

        assertEquals(

                WorkflowCreationService.MAX_NODES - 1,

                workflows.findEdges(
                        result.run().id()
                ).size()
        );
    }

    @Test
    void shouldEnforceExactWorkflowEdgeLimit() {

        var graphJobs =
                new java.util.ArrayList<Long>();

        for (int index = 0; index < 46; index++) {

            graphJobs.add(createJob());
        }

        int edgeCount = 0;

        // Establish a chain so every node is
        // reachable from the final target.

        for (int index = 1;

             index < graphJobs.size();

             index++) {

            dependency(

                    graphJobs.get(index),

                    graphJobs.get(index - 1),

                    "ON_SUCCESS",

                    true
            );

            edgeCount++;
        }

        Long additionalDependent = null;

        Long additionalPrerequisite = null;

        outer:

        for (int dependent = 2;

             dependent < graphJobs.size();

             dependent++) {

            for (int prerequisite = 0;

                 prerequisite < dependent - 1;

                 prerequisite++) {

                if (edgeCount ==
                        WorkflowCreationService.MAX_EDGES) {

                    additionalDependent =
                            graphJobs.get(dependent);

                    additionalPrerequisite =
                            graphJobs.get(prerequisite);

                    break outer;
                }

                dependency(

                        graphJobs.get(dependent),

                        graphJobs.get(prerequisite),

                        "ON_SUCCESS",

                        true
                );

                edgeCount++;
            }
        }

        assertEquals(

                WorkflowCreationService.MAX_EDGES,

                edgeCount
        );

        assertNotNull(additionalDependent);

        assertNotNull(additionalPrerequisite);

        authenticateWorkflowActor(
                owner,
                "OPERATOR"
        );

        long target = graphJobs.getLast();

        var accepted = creation.create(
                target,
                UUID.randomUUID()
        ).run();

        assertEquals(
                46,
                workflows.findNodes(accepted.id()).size()
        );

        assertEquals(

                WorkflowCreationService.MAX_EDGES,

                workflows.findEdges(accepted.id()).size()
        );

        dependency(

                additionalDependent,

                additionalPrerequisite,

                "ON_COMPLETION",

                true
        );

        var failure = assertThrows(

                IllegalArgumentException.class,

                () -> creation.create(
                        target,
                        UUID.randomUUID()
                )
        );

        assertTrue(

                failure.getMessage()
                        .contains("dependency limit")
        );

        assertEquals(1, ownerRunCount());

        assertEquals(

                WorkflowCreationService.MAX_EDGES,

                workflows.findEdges(accepted.id()).size()
        );
    }

    @Test
    void shouldRejectPersistedCyclicDependencyGraph() {

        // Simulate malformed configuration written
        // outside the dependency management service.

        dependency(d, a, "ON_SUCCESS", true);

        dependency(a, d, "ON_COMPLETION", true);

        authenticateWorkflowActor(
                owner,
                "OPERATOR"
        );

        var failure = assertThrows(

                IllegalArgumentException.class,

                () -> creation.create(
                        d,
                        UUID.randomUUID()
                )
        );

        assertTrue(

                failure.getMessage()
                        .contains("Invalid workflow dependency graph")
        );

        assertEquals(0, ownerRunCount());

        assertEquals(
                0,
                count("SELECT COUNT(*) FROM workflow_run_nodes")
        );
    }

    @Test
    void shouldReplayExistingWorkflowAfterJobBecomesInactive() {

        dependency(d, a, "ON_SUCCESS", true);

        authenticateWorkflowActor(
                owner,
                "OPERATOR"
        );

        UUID requestId = UUID.randomUUID();

        var original = creation.create(
                d,
                requestId
        );

        jdbc.update(
                """
                UPDATE jobs

                SET status = 'PAUSED',

                    version = version + 1

                WHERE id = ?
                """,

                a
        );

        var repeated = creation.create(
                d,
                requestId
        );

        assertFalse(repeated.created());

        assertEquals(
                original.run(),
                repeated.run()
        );

        assertEquals(

                1,

                workflowAuditCount(
                        original.run().workflowId()
                )
        );

        assertThrows(

                IllegalArgumentException.class,

                () -> creation.create(
                        d,
                        UUID.randomUUID()
                )
        );

        assertEquals(1, ownerRunCount());
    }


    private WorkflowModels.Run createWorkflow(long target) {

        authenticateWorkflowActor(
                owner,
                "OPERATOR"
        );

        return creation.create(

                target,

                UUID.randomUUID()

        ).run();
    }

    private long workflowExecutionCount(long runId) {

        return count(
                """
                SELECT COUNT(*)

                FROM workflow_run_nodes

                WHERE run_id = ?

                  AND execution_row_id IS NOT NULL
                """,

                runId
        );
    }

    private WorkflowModels.Node persistedNode(

            long runId,

            long jobId

    ) {

        return workflows.findNode(

                runId,

                jobId

        ).orElseThrow();
    }

    /*
     * Controlled terminal-outcome fixture.
     *
     * Step 880 will implement automatic reconciliation
     * from real execution outcomes.
     */

    private void markReleasedNodeSucceeded(

            long runId,

            long jobId

    ) {

        var node = persistedNode(
                runId,
                jobId
        );

        assertEquals(
                WorkflowNodeStatus.RELEASED,
                node.status()
        );

        assertNotNull(node.executionRowId());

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

                        node.executionRowId()
                )
        );

        assertEquals(

                1,

                jdbc.update(
                        """
                        UPDATE job_executions

                        SET status = 'RUNNING',

                            attempt_count = 1,

                            execution_engine = 'LOCAL',

                            started_at = clock_timestamp(),

                            updated_at = clock_timestamp(),

                            version = version + 1

                        WHERE id = ?

                          AND status = 'QUEUED'
                        """,

                        node.executionRowId()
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

                        node.executionRowId()
                )
        );

        assertEquals(

                1,

                jdbc.update(
                        """
                        UPDATE workflow_run_nodes n

                        SET status = 'SUCCEEDED',

                            completed_at = e.completed_at,

                            updated_at = clock_timestamp(),

                            version = n.version + 1

                        FROM job_executions e

                        WHERE n.run_id = ?

                          AND n.job_id = ?

                          AND n.execution_row_id = e.id

                          AND e.status = 'SUCCEEDED'
                        """,

                        runId,

                        jobId
                )
        );
    }

    @Test
    void shouldReleaseRootExecutionExactlyOnce() {

        var run = createWorkflow(d);

        var released = releaseService.releaseReady(

                run.id(),

                10
        );

        assertEquals(1, released.size());

        var result = released.getFirst();

        assertEquals(d, result.jobId());

        assertNotNull(result.executionId());

        assertTrue(result.executionRowId() > 0);

        var node = persistedNode(

                run.id(),

                d
        );

        assertEquals(

                WorkflowNodeStatus.RELEASED,

                node.status()
        );

        assertEquals(

                result.executionRowId(),

                node.executionRowId()
        );

        assertEquals(1, node.version());

        assertNotNull(node.releasedAt());

        assertNull(node.completedAt());

        assertEquals(

                1,

                count(
                        """
                        SELECT COUNT(*)

                        FROM job_executions

                        WHERE id = ?

                          AND job_id = ?

                          AND execution_id = ?

                          AND status = 'SCHEDULED'

                          AND trigger_type = 'DEPENDENCY'

                          AND schedule_id IS NULL

                          AND triggered_by IS NULL

                          AND attempt_count = 0

                          AND execution_engine IS NULL

                          AND queued_at IS NULL

                          AND started_at IS NULL

                          AND completed_at IS NULL

                          AND scheduled_at = available_at
                        """,

                        result.executionRowId(),

                        d,

                        result.executionId()
                )
        );

        for (int attempt = 0; attempt < 5; attempt++) {

            assertTrue(

                    releaseService.releaseReady(

                            run.id(),

                            10

                    ).isEmpty()
            );
        }

        assertEquals(

                1,

                workflowExecutionCount(run.id())
        );

        assertEquals(

                1,

                count(
                        """
                        SELECT COUNT(*)

                        FROM job_executions

                        WHERE job_id = ?
                        """,

                        d
                )
        );
    }

    @Test
    void shouldRecordExactlyOneReleaseAuditAndOutboxEvent() {

        var run = createWorkflow(d);

        var released = releaseService.releaseReady(

                run.id(),

                10

        ).getFirst();

        assertEquals(

                1,

                count(
                        """
                        SELECT COUNT(*)

                        FROM audit_logs

                        WHERE resource_type = 'EXECUTION'

                          AND resource_id = ?

                          AND actor_type = 'SYSTEM'

                          AND actor_identifier =
                              'taskmesh-workflow-orchestrator'

                          AND action = 'EXECUTION_CREATED'

                          AND outcome = 'SUCCESS'

                          AND metadata->>'workflowId' = ?

                          AND metadata->>'nodeStatus' = 'RELEASED'

                          AND new_state->>'triggerType' = 'DEPENDENCY'

                          AND new_state->>'status' = 'SCHEDULED'
                        """,

                        released.executionId().toString(),

                        run.workflowId().toString()
                )
        );

        assertEquals(

                1,

                count(
                        """
                        SELECT COUNT(*)

                        FROM outbox_events

                        WHERE aggregate_type = 'EXECUTION'

                          AND aggregate_id = ?

                          AND event_type = 'EXECUTION_CREATED'

                          AND status = 'PENDING'
                        """,

                        released.executionId().toString()
                )
        );

        assertTrue(

                releaseService.releaseReady(

                        run.id(),

                        10

                ).isEmpty()
        );

        assertEquals(

                1,

                count(
                        """
                        SELECT COUNT(*)

                        FROM outbox_events

                        WHERE aggregate_id = ?

                          AND event_type = 'EXECUTION_CREATED'
                        """,

                        released.executionId().toString()
                )
        );
    }

    @Test
    void shouldWaitForEveryDiamondPrerequisiteBeforeRelease() {

        diamond();

        var run = createWorkflow(d);

        var roots = releaseService.releaseReady(

                run.id(),

                10
        );

        assertEquals(

                java.util.List.of(a),

                roots.stream()
                        .map(
                                WorkflowNodeReleaseService
                                        .ReleasedExecution::jobId
                        )
                        .toList()
        );

        assertTrue(

                releaseService.releaseReady(

                        run.id(),

                        10

                ).isEmpty()
        );

        markReleasedNodeSucceeded(
                run.id(),
                a
        );

        var branches = releaseService.releaseReady(

                run.id(),

                10
        );

        assertEquals(

                java.util.List.of(b, c),

                branches.stream()
                        .map(
                                WorkflowNodeReleaseService
                                        .ReleasedExecution::jobId
                        )
                        .toList()
        );

        markReleasedNodeSucceeded(
                run.id(),
                b
        );

        assertTrue(

                releaseService.releaseReady(

                        run.id(),

                        10

                ).isEmpty()
        );

        assertEquals(

                WorkflowNodeStatus.WAITING,

                persistedNode(
                        run.id(),
                        d
                ).status()
        );

        markReleasedNodeSucceeded(
                run.id(),
                c
        );

        var target = releaseService.releaseReady(

                run.id(),

                10
        );

        assertEquals(1, target.size());

        assertEquals(
                d,
                target.getFirst().jobId()
        );

        assertEquals(

                4,

                workflowExecutionCount(run.id())
        );

        assertTrue(

                releaseService.releaseReady(

                        run.id(),

                        10

                ).isEmpty()
        );
    }

    @Test
    void shouldCopyCompleteConfigurationFromWorkflowSnapshot() {

        jdbc.update(
                """
                UPDATE jobs

                SET priority = 'HIGH',

                    payload = '{"durationMs":750}'::jsonb,

                    timeout_seconds = 120,

                    max_retries = 5,

                    retry_delay_seconds = 3,

                    retry_strategy = 'EXPONENTIAL',

                    retry_max_delay_seconds = 120,

                    retry_jitter_percent = 25,

                    version = version + 1

                WHERE id = ?
                """,

                d
        );

        var run = createWorkflow(d);

        var originalSnapshot = persistedNode(

                run.id(),

                d

        ).snapshot();

        jdbc.update(
                """
                UPDATE jobs

                SET priority = 'LOW',

                    payload = '{"durationMs":100}'::jsonb,

                    timeout_seconds = 300,

                    max_retries = 1,

                    retry_delay_seconds = 10,

                    retry_strategy = 'FIXED',

                    retry_max_delay_seconds = 3600,

                    retry_jitter_percent = 0,

                    version = version + 1

                WHERE id = ?
                """,

                d
        );

        var released = releaseService.releaseReady(

                run.id(),

                10

        ).getFirst();

        assertEquals(

                1,

                count(
                        """
                        SELECT COUNT(*)

                        FROM job_executions e

                        JOIN workflow_run_nodes n

                          ON n.execution_row_id = e.id

                        WHERE e.id = ?

                          AND n.run_id = ?

                          AND e.job_type = n.job_type

                          AND e.priority = n.priority

                          AND e.payload = n.payload

                          AND e.timeout_seconds =
                              n.timeout_seconds

                          AND e.max_retries = n.max_retries

                          AND e.retry_delay_seconds =
                              n.retry_delay_seconds

                          AND e.retry_strategy =
                              n.retry_strategy

                          AND e.retry_max_delay_seconds =
                              n.retry_max_delay_seconds

                          AND e.retry_jitter_percent =
                              n.retry_jitter_percent

                          AND e.priority = 'HIGH'

                          AND e.retry_strategy = 'EXPONENTIAL'

                          AND e.payload->>'durationMs' = '750'
                        """,

                        released.executionRowId(),

                        run.id()
                )
        );

        assertEquals(

                originalSnapshot,

                persistedNode(

                        run.id(),

                        d

                ).snapshot()
        );
    }

    @Test
    void shouldKeepIndependentWorkflowExecutionsIsolated() {

        dependency(d, a, "ON_SUCCESS", true);

        var first = createWorkflow(d);

        var second = createWorkflow(d);

        var firstRoot = releaseService.releaseReady(

                first.id(),

                10

        ).getFirst();

        markReleasedNodeSucceeded(

                first.id(),

                a
        );

        var firstTarget = releaseService.releaseReady(

                first.id(),

                10

        ).getFirst();

        assertEquals(

                d,

                firstTarget.jobId()
        );

        var secondRoot = releaseService.releaseReady(

                second.id(),

                10

        ).getFirst();

        assertEquals(

                a,

                secondRoot.jobId()
        );

        assertNotEquals(

                firstRoot.executionId(),

                secondRoot.executionId()
        );

        assertTrue(

                releaseService.releaseReady(

                        second.id(),

                        10

                ).isEmpty()
        );

        assertEquals(

                WorkflowNodeStatus.WAITING,

                persistedNode(

                        second.id(),

                        d

                ).status()
        );

        assertEquals(

                2,

                workflowExecutionCount(first.id())
        );

        assertEquals(

                1,

                workflowExecutionCount(second.id())
        );
    }

    @Test
    void shouldDeferPausedJobUntilItBecomesActive() {

        dependency(d, a, "ON_SUCCESS", true);

        var run = createWorkflow(d);

        jdbc.update(
                """
                UPDATE jobs

                SET status = 'PAUSED',

                    version = version + 1

                WHERE id = ?
                """,

                a
        );

        assertTrue(

                releaseService.releaseReady(

                        run.id(),

                        10

                ).isEmpty()
        );

        assertEquals(

                WorkflowNodeStatus.WAITING,

                persistedNode(

                        run.id(),

                        a

                ).status()
        );

        assertEquals(

                0,

                workflowExecutionCount(run.id())
        );

        jdbc.update(
                """
                UPDATE jobs

                SET status = 'ACTIVE',

                    version = version + 1

                WHERE id = ?
                """,

                a
        );

        var released = releaseService.releaseReady(

                run.id(),

                10
        );

        assertEquals(1, released.size());

        assertEquals(

                a,

                released.getFirst().jobId()
        );
    }

    @Test
    void shouldNeverReleaseNodesAfterWorkflowCancellationRequest() {

        diamond();

        var run = createWorkflow(d);

        jdbc.update(
                """
                UPDATE workflow_runs

                SET status = 'CANCEL_REQUESTED',

                    cancellation_requested_at =
                        clock_timestamp(),

                    updated_at = clock_timestamp(),

                    version = version + 1

                WHERE id = ?
                """,

                run.id()
        );

        assertTrue(

                releaseService.releaseReady(

                        run.id(),

                        10

                ).isEmpty()
        );

        assertEquals(

                0,

                workflowExecutionCount(run.id())
        );

        assertEquals(

                4,

                count(
                        """
                        SELECT COUNT(*)

                        FROM workflow_run_nodes

                        WHERE run_id = ?

                          AND status = 'WAITING'
                        """,

                        run.id()
                )
        );
    }

    @Test
    void shouldRespectReleaseBatchLimitAndTopologicalOrder() {

        dependency(d, a, "ON_SUCCESS", true);

        dependency(d, b, "ON_SUCCESS", true);

        dependency(d, c, "ON_SUCCESS", true);

        var run = createWorkflow(d);

        for (long expected : new long[]{a, b, c}) {

            var batch = releaseService.releaseReady(

                    run.id(),

                    1
            );

            assertEquals(1, batch.size());

            assertEquals(

                    expected,

                    batch.getFirst().jobId()
            );
        }

        assertTrue(

                releaseService.releaseReady(

                        run.id(),

                        1

                ).isEmpty()
        );

        assertEquals(

                3,

                workflowExecutionCount(run.id())
        );

        assertEquals(

                WorkflowNodeStatus.WAITING,

                persistedNode(

                        run.id(),

                        d

                ).status()
        );
    }

    @Test
    void shouldRejectInvalidReleaseParameters() {

        var run = createWorkflow(d);

        assertThrows(

                IllegalArgumentException.class,

                () -> releaseService.releaseReady(

                        run.id(),

                        0
                )
        );

        assertThrows(

                IllegalArgumentException.class,

                () -> releaseService.releaseReady(

                        run.id(),

                        101
                )
        );

        assertThrows(

                IllegalArgumentException.class,

                () -> releaseService.releaseReady(

                        0,

                        10
                )
        );

        assertTrue(

                releaseService.releaseReady(

                        Long.MAX_VALUE,

                        10

                ).isEmpty()
        );

        assertEquals(

                0,

                workflowExecutionCount(run.id())
        );
    }


    /*
     * Controlled execution state fixtures.
     *
     * These update execution records only.
     * Workflow node outcomes must be produced
     * by the reconciliation service.
     */

    private void startExecutionForReconciliation(
            long executionRowId
    ) {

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
    }

    private void setExecutionOutcomeForReconciliation(

            long executionRowId,

            String status

    ) {

        assertEquals(

                1,

                jdbc.update(
                        """
                        UPDATE job_executions

                        SET status = ?,

                            completed_at = CASE

                                WHEN ? IN (
                                    'SUCCEEDED',
                                    'DEAD_LETTER',
                                    'CANCELLED'
                                )

                                THEN clock_timestamp()

                                ELSE NULL
                            END,

                            next_retry_at = CASE

                                WHEN ? = 'RETRY_SCHEDULED'

                                THEN clock_timestamp()
                                    + INTERVAL '30 seconds'

                                ELSE NULL
                            END,

                            cancellation_requested_at = CASE

                                WHEN ? IN (
                                    'CANCEL_REQUESTED',
                                    'CANCELLED'
                                )

                                THEN COALESCE(
                                    cancellation_requested_at,
                                    clock_timestamp()
                                )

                                ELSE cancellation_requested_at
                            END,

                            error_message = CASE

                                WHEN ? IN (
                                    'FAILED',
                                    'TIMED_OUT',
                                    'DEAD_LETTER',
                                    'RETRY_SCHEDULED'
                                )

                                THEN 'Controlled workflow test failure'

                                ELSE NULL
                            END,

                            updated_at = clock_timestamp(),

                            version = version + 1

                        WHERE id = ?
                        """,

                        status,

                        status,

                        status,

                        status,

                        status,

                        executionRowId
                )
        );
    }

    private long reconciliationAuditCount(
            UUID workflowId
    ) {

        return count(
                """
                SELECT COUNT(*)

                FROM audit_logs

                WHERE resource_type = 'WORKFLOW'

                  AND resource_id = ?

                  AND actor_identifier =
                      'taskmesh-workflow-orchestrator'

                  AND action IN (

                      'WORKFLOW_NODE_SUCCEEDED',

                      'WORKFLOW_NODE_FAILED',

                      'WORKFLOW_NODE_CANCELLED'
                  )
                """,

                workflowId.toString()
        );
    }

    @Test
    void shouldReconcileSuccessfulExecutionExactlyOnce() {

        dependency(d, a, "ON_SUCCESS", true);

        var run = createWorkflow(d);

        var root = releaseService.releaseReady(

                run.id(),

                10

        ).getFirst();

        startExecutionForReconciliation(
                root.executionRowId()
        );

        setExecutionOutcomeForReconciliation(

                root.executionRowId(),

                "SUCCEEDED"
        );

        // The execution completed, but the workflow
        // has not yet observed the outcome.

        assertEquals(

                WorkflowNodeStatus.RELEASED,

                persistedNode(
                        run.id(),
                        a
                ).status()
        );

        assertTrue(

                releaseService.releaseReady(

                        run.id(),

                        10

                ).isEmpty()
        );

        var result = reconciliation.reconcile(
                run.id()
        );

        assertEquals(1, result.size());

        var change = result.getFirst();

        assertEquals(a, change.jobId());

        assertEquals(
                root.executionId(),
                change.executionId()
        );

        assertEquals(
                WorkflowNodeStatus.RELEASED,
                change.previousStatus()
        );

        assertEquals(
                WorkflowNodeStatus.SUCCEEDED,
                change.currentStatus()
        );

        assertEquals(2, change.version());

        var persisted = persistedNode(
                run.id(),
                a
        );

        assertEquals(
                WorkflowNodeStatus.SUCCEEDED,
                persisted.status()
        );

        assertNotNull(persisted.completedAt());

        assertEquals(2, persisted.version());

        assertEquals(

                root.executionRowId(),

                persisted.executionRowId()
        );

        assertEquals(

                1,

                count(
                        """
                        SELECT COUNT(*)

                        FROM workflow_run_nodes n

                        JOIN job_executions e

                          ON e.id = n.execution_row_id

                        WHERE n.run_id = ?

                          AND n.job_id = ?

                          AND n.completed_at = e.completed_at
                        """,

                        run.id(),

                        a
                )
        );

        for (int attempt = 0; attempt < 5; attempt++) {

            assertTrue(

                    reconciliation.reconcile(
                            run.id()
                    ).isEmpty()
            );
        }

        assertEquals(

                1,

                reconciliationAuditCount(
                        run.workflowId()
                )
        );

        assertEquals(

                persisted,

                persistedNode(
                        run.id(),
                        a
                )
        );

        var dependent = releaseService.releaseReady(

                run.id(),

                10
        );

        assertEquals(1, dependent.size());

        assertEquals(d, dependent.getFirst().jobId());
    }

    @Test
    void shouldKeepIntermediateExecutionOutcomesReleased() {

        dependency(d, a, "ON_SUCCESS", true);

        var run = createWorkflow(d);

        var root = releaseService.releaseReady(

                run.id(),

                10

        ).getFirst();

        var original = persistedNode(

                run.id(),

                a
        );

        assertTrue(

                reconciliation.reconcile(
                        run.id()
                ).isEmpty()
        );

        startExecutionForReconciliation(
                root.executionRowId()
        );

        assertTrue(

                reconciliation.reconcile(
                        run.id()
                ).isEmpty()
        );

        for (String intermediate : new String[]{

                "FAILED",

                "RETRY_SCHEDULED"
        }) {

            setExecutionOutcomeForReconciliation(

                    root.executionRowId(),

                    intermediate
            );

            assertTrue(

                    reconciliation.reconcile(
                            run.id()
                    ).isEmpty()
            );

            assertEquals(

                    original,

                    persistedNode(
                            run.id(),
                            a
                    )
            );

            assertTrue(

                    releaseService.releaseReady(

                            run.id(),

                            10

                    ).isEmpty()
            );
        }

        assertEquals(

                0,

                reconciliationAuditCount(
                        run.workflowId()
                )
        );

        assertEquals(

                WorkflowNodeStatus.WAITING,

                persistedNode(
                        run.id(),
                        d
                ).status()
        );
    }

    @Test
    void shouldKeepTimedOutExecutionReleasedUntilFinalOutcome() {

        var run = createWorkflow(d);

        var execution = releaseService.releaseReady(

                run.id(),

                10

        ).getFirst();

        startExecutionForReconciliation(
                execution.executionRowId()
        );

        setExecutionOutcomeForReconciliation(

                execution.executionRowId(),

                "TIMED_OUT"
        );

        assertTrue(

                reconciliation.reconcile(
                        run.id()
                ).isEmpty()
        );

        var node = persistedNode(
                run.id(),
                d
        );

        assertEquals(
                WorkflowNodeStatus.RELEASED,
                node.status()
        );

        assertEquals(1, node.version());

        assertNull(node.completedAt());

        assertEquals(

                0,

                reconciliationAuditCount(
                        run.workflowId()
                )
        );
    }

    @Test
    void shouldReconcileDeadLetterAndBlockSuccessDependency() {

        dependency(d, a, "ON_SUCCESS", true);

        var run = createWorkflow(d);

        var root = releaseService.releaseReady(

                run.id(),

                10

        ).getFirst();

        startExecutionForReconciliation(
                root.executionRowId()
        );

        setExecutionOutcomeForReconciliation(

                root.executionRowId(),

                "FAILED"
        );

        assertTrue(

                reconciliation.reconcile(
                        run.id()
                ).isEmpty()
        );

        setExecutionOutcomeForReconciliation(

                root.executionRowId(),

                "DEAD_LETTER"
        );

        var result = reconciliation.reconcile(
                run.id()
        );

        assertEquals(1, result.size());

        assertEquals(

                WorkflowNodeStatus.FAILED,

                result.getFirst().currentStatus()
        );

        var decisions =
                WorkflowDependencyEvaluator.evaluate(

                        workflows.findById(
                                run.id()
                        ).orElseThrow(),

                        workflows.findNodes(
                                run.id()
                        ),

                        workflows.findEdges(
                                run.id()
                        )
                );

        assertEquals(1, decisions.size());

        assertEquals(

                WorkflowDependencyEvaluator.Readiness.BLOCKED,

                decisions.getFirst().readiness()
        );

        assertEquals(

                java.util.List.of(a),

                decisions.getFirst()
                        .blockedPrerequisiteIds()
        );

        assertTrue(

                releaseService.releaseReady(

                        run.id(),

                        10

                ).isEmpty()
        );

        assertEquals(

                1,

                reconciliationAuditCount(
                        run.workflowId()
                )
        );
    }

    @Test
    void shouldAllowCompletionDependencyAfterDeadLetter() {

        dependency(d, a, "ON_COMPLETION", true);

        var run = createWorkflow(d);

        var root = releaseService.releaseReady(

                run.id(),

                10

        ).getFirst();

        startExecutionForReconciliation(
                root.executionRowId()
        );

        setExecutionOutcomeForReconciliation(

                root.executionRowId(),

                "FAILED"
        );

        setExecutionOutcomeForReconciliation(

                root.executionRowId(),

                "DEAD_LETTER"
        );

        assertEquals(

                WorkflowNodeStatus.FAILED,

                reconciliation.reconcile(
                        run.id()
                ).getFirst().currentStatus()
        );

        var released = releaseService.releaseReady(

                run.id(),

                10
        );

        assertEquals(1, released.size());

        assertEquals(d, released.getFirst().jobId());

        assertEquals(

                2,

                workflowExecutionCount(run.id())
        );
    }

    @Test
    void shouldReconcileCancelledExecutionDuringWorkflowCancellation() {

        dependency(d, a, "ON_COMPLETION", true);

        var run = createWorkflow(d);

        var root = releaseService.releaseReady(

                run.id(),

                10

        ).getFirst();

        startExecutionForReconciliation(
                root.executionRowId()
        );

        jdbc.update(
                """
                UPDATE workflow_runs

                SET status = 'CANCEL_REQUESTED',

                    cancellation_requested_at =
                        clock_timestamp(),

                    updated_at = clock_timestamp(),

                    version = version + 1

                WHERE id = ?
                """,

                run.id()
        );

        setExecutionOutcomeForReconciliation(

                root.executionRowId(),

                "CANCEL_REQUESTED"
        );

        assertTrue(

                reconciliation.reconcile(
                        run.id()
                ).isEmpty()
        );

        setExecutionOutcomeForReconciliation(

                root.executionRowId(),

                "CANCELLED"
        );

        var result = reconciliation.reconcile(
                run.id()
        );

        assertEquals(1, result.size());

        assertEquals(

                WorkflowNodeStatus.CANCELLED,

                result.getFirst().currentStatus()
        );

        assertTrue(

                releaseService.releaseReady(

                        run.id(),

                        10

                ).isEmpty()
        );

        assertEquals(

                WorkflowNodeStatus.WAITING,

                persistedNode(
                        run.id(),
                        d
                ).status()
        );

        assertEquals(

                WorkflowRunStatus.CANCEL_REQUESTED,

                workflows.findById(
                        run.id()
                ).orElseThrow().status()
        );
    }

    @Test
    void shouldIgnoreExecutionOutcomeFromAnotherWorkflowRun() {

        dependency(d, a, "ON_SUCCESS", true);

        var first = createWorkflow(d);

        var second = createWorkflow(d);

        var firstExecution = releaseService.releaseReady(

                first.id(),

                10

        ).getFirst();

        var secondExecution = releaseService.releaseReady(

                second.id(),

                10

        ).getFirst();

        assertNotEquals(

                firstExecution.executionId(),

                secondExecution.executionId()
        );

        startExecutionForReconciliation(
                firstExecution.executionRowId()
        );

        setExecutionOutcomeForReconciliation(

                firstExecution.executionRowId(),

                "SUCCEEDED"
        );

        assertTrue(

                reconciliation.reconcile(
                        second.id()
                ).isEmpty()
        );

        assertEquals(

                1,

                reconciliation.reconcile(
                        first.id()
                ).size()
        );

        assertEquals(

                WorkflowNodeStatus.RELEASED,

                persistedNode(
                        second.id(),
                        a
                ).status()
        );

        assertEquals(

                WorkflowNodeStatus.SUCCEEDED,

                persistedNode(
                        first.id(),
                        a
                ).status()
        );

        assertTrue(

                releaseService.releaseReady(

                        second.id(),

                        10

                ).isEmpty()
        );

        assertEquals(

                d,

                releaseService.releaseReady(

                        first.id(),

                        10

                ).getFirst().jobId()
        );

        assertEquals(

                0,

                reconciliationAuditCount(
                        second.workflowId()
                )
        );
    }

    @Test
    void shouldReconcileMultipleCompletedNodesInTopologicalOrder() {

        dependency(d, a, "ON_SUCCESS", true);

        dependency(d, b, "ON_SUCCESS", true);

        dependency(d, c, "ON_SUCCESS", true);

        var run = createWorkflow(d);

        var roots = releaseService.releaseReady(

                run.id(),

                10
        );

        assertEquals(3, roots.size());

        for (var root : roots.reversed()) {

            startExecutionForReconciliation(
                    root.executionRowId()
            );

            setExecutionOutcomeForReconciliation(

                    root.executionRowId(),

                    "SUCCEEDED"
            );
        }

        var results = reconciliation.reconcile(
                run.id()
        );

        assertEquals(

                java.util.List.of(a, b, c),

                results.stream()
                        .map(
                                WorkflowOutcomeReconciliationService
                                        .ReconciledNode::jobId
                        )
                        .toList()
        );

        for (var result : results) {

            assertEquals(

                    WorkflowNodeStatus.SUCCEEDED,

                    result.currentStatus()
            );

            assertEquals(2, result.version());
        }

        assertEquals(

                3,

                reconciliationAuditCount(
                        run.workflowId()
                )
        );

        assertTrue(

                reconciliation.reconcile(
                        run.id()
                ).isEmpty()
        );

        assertEquals(

                d,

                releaseService.releaseReady(

                        run.id(),

                        10

                ).getFirst().jobId()
        );
    }

    @Test
    void shouldHandleUnknownWorkflowAndRejectInvalidIdentity() {

        assertTrue(

                reconciliation.reconcile(
                        Long.MAX_VALUE
                ).isEmpty()
        );

        assertThrows(

                IllegalArgumentException.class,

                () -> reconciliation.reconcile(0)
        );

        assertThrows(

                IllegalArgumentException.class,

                () -> reconciliation.reconcile(-1)
        );

        assertEquals(

                0,

                count("SELECT COUNT(*) FROM workflow_runs")
        );
    }


    @Test
    void shouldOrchestrateCompleteDiamondExecutionSequence() {

        diamond();

        var run = createWorkflow(d);

        var first = orchestration.process(

                run.id(),

                10
        );

        assertEquals(run.id(), first.runId());

        assertEquals(0, first.reconciledNodes());

        assertEquals(1, first.releasedNodes());

        var root = persistedNode(
                run.id(),
                a
        );

        assertEquals(
                WorkflowNodeStatus.RELEASED,
                root.status()
        );

        startExecutionForReconciliation(
                root.executionRowId()
        );

        setExecutionOutcomeForReconciliation(

                root.executionRowId(),

                "SUCCEEDED"
        );

        var second = orchestration.process(

                run.id(),

                10
        );

        assertEquals(1, second.reconciledNodes());

        assertEquals(2, second.releasedNodes());

        assertEquals(

                WorkflowNodeStatus.SUCCEEDED,

                persistedNode(
                        run.id(),
                        a
                ).status()
        );

        var branchB = persistedNode(
                run.id(),
                b
        );

        var branchC = persistedNode(
                run.id(),
                c
        );

        assertEquals(
                WorkflowNodeStatus.RELEASED,
                branchB.status()
        );

        assertEquals(
                WorkflowNodeStatus.RELEASED,
                branchC.status()
        );

        startExecutionForReconciliation(
                branchB.executionRowId()
        );

        setExecutionOutcomeForReconciliation(

                branchB.executionRowId(),

                "SUCCEEDED"
        );

        var third = orchestration.process(

                run.id(),

                10
        );

        assertEquals(1, third.reconciledNodes());

        assertEquals(0, third.releasedNodes());

        assertEquals(

                WorkflowNodeStatus.WAITING,

                persistedNode(
                        run.id(),
                        d
                ).status()
        );

        startExecutionForReconciliation(
                branchC.executionRowId()
        );

        setExecutionOutcomeForReconciliation(

                branchC.executionRowId(),

                "SUCCEEDED"
        );

        var fourth = orchestration.process(

                run.id(),

                10
        );

        assertEquals(1, fourth.reconciledNodes());

        assertEquals(1, fourth.releasedNodes());

        var target = persistedNode(
                run.id(),
                d
        );

        assertEquals(
                WorkflowNodeStatus.RELEASED,
                target.status()
        );

        startExecutionForReconciliation(
                target.executionRowId()
        );

        setExecutionOutcomeForReconciliation(

                target.executionRowId(),

                "SUCCEEDED"
        );

        var fifth = orchestration.process(

                run.id(),

                10
        );

        assertEquals(1, fifth.reconciledNodes());

        assertEquals(0, fifth.releasedNodes());

        for (var node :
                workflows.findNodes(run.id())) {

            assertEquals(

                    WorkflowNodeStatus.SUCCEEDED,

                    node.status()
            );

            assertEquals(2, node.version());

            assertNotNull(node.completedAt());
        }

        assertEquals(

                4,

                workflowExecutionCount(run.id())
        );

        assertEquals(

                4,

                reconciliationAuditCount(
                        run.workflowId()
                )
        );

        var completedRun = workflows.findById(
                run.id()
        ).orElseThrow();

        assertEquals(
                WorkflowRunStatus.SUCCEEDED,
                completedRun.status()
        );

        assertNotNull(completedRun.completedAt());

        assertEquals(1, completedRun.version());
    }

    @Test
    void shouldAutomaticallyDiscoverAndReleaseMultipleWorkflows() {

        var first = createWorkflow(a);

        var second = createWorkflow(b);

        var third = createWorkflow(c);

        var scheduler =
                new WorkflowOrchestrationScheduler(

                        workflows,

                        orchestration,

                        2,

                        1,

                        10
                );

        var firstTick = scheduler.runOnce();

        assertEquals(2, firstTick.attemptedRuns());

        assertEquals(0, firstTick.failedRuns());

        assertEquals(2, firstTick.releasedNodes());

        assertEquals(
                second.id(),
                firstTick.nextCursor()
        );

        assertEquals(

                WorkflowNodeStatus.WAITING,

                persistedNode(
                        third.id(),
                        c
                ).status()
        );

        var secondTick = scheduler.runOnce();

        assertEquals(1, secondTick.attemptedRuns());

        assertEquals(1, secondTick.releasedNodes());

        assertEquals(0, secondTick.nextCursor());

        assertEquals(
                1,
                workflowExecutionCount(first.id())
        );

        assertEquals(
                1,
                workflowExecutionCount(second.id())
        );

        assertEquals(
                1,
                workflowExecutionCount(third.id())
        );

        var thirdTick = scheduler.runOnce();

        assertEquals(2, thirdTick.attemptedRuns());

        assertEquals(0, thirdTick.releasedNodes());

        var fourthTick = scheduler.runOnce();

        assertEquals(1, fourthTick.attemptedRuns());

        assertEquals(0, fourthTick.releasedNodes());

        assertEquals(

                3,

                count("SELECT COUNT(*) FROM job_executions")
        );
    }

    @Test
    void shouldReconcileCancellingWorkflowWithoutReleasingDependents() {

        dependency(d, a, "ON_COMPLETION", true);

        var run = createWorkflow(d);

        var initial = orchestration.process(

                run.id(),

                10
        );

        assertEquals(1, initial.releasedNodes());

        var root = persistedNode(
                run.id(),
                a
        );

        jdbc.update(
                """
                UPDATE workflow_runs

                SET status = 'CANCEL_REQUESTED',

                    cancellation_requested_at =
                        clock_timestamp(),

                    updated_at = clock_timestamp(),

                    version = version + 1

                WHERE id = ?
                """,

                run.id()
        );

        setExecutionOutcomeForReconciliation(

                root.executionRowId(),

                "CANCELLED"
        );

        var result = orchestration.process(

                run.id(),

                10
        );

        assertEquals(1, result.reconciledNodes());

        assertEquals(0, result.releasedNodes());

        assertEquals(

                WorkflowNodeStatus.CANCELLED,

                persistedNode(
                        run.id(),
                        a
                ).status()
        );

        assertEquals(

                WorkflowNodeStatus.CANCELLED,

                persistedNode(
                        run.id(),
                        d
                ).status()
        );

        assertEquals(

                1,

                workflowExecutionCount(run.id())
        );
    }

    @Test
    void shouldKeepRepeatedOrchestrationProcessingIdempotent() {

        var run = createWorkflow(d);

        var initial = orchestration.process(

                run.id(),

                10
        );

        assertEquals(1, initial.releasedNodes());

        for (int attempt = 0;
             attempt < 5;
             attempt++) {

            var repeated = orchestration.process(

                    run.id(),

                    10
            );

            assertEquals(
                    0,
                    repeated.reconciledNodes()
            );

            assertEquals(
                    0,
                    repeated.releasedNodes()
            );
        }

        var node = persistedNode(
                run.id(),
                d
        );

        startExecutionForReconciliation(
                node.executionRowId()
        );

        setExecutionOutcomeForReconciliation(

                node.executionRowId(),

                "SUCCEEDED"
        );

        var completed = orchestration.process(

                run.id(),

                10
        );

        assertEquals(1, completed.reconciledNodes());

        assertEquals(0, completed.releasedNodes());

        for (int attempt = 0;
             attempt < 5;
             attempt++) {

            var repeated = orchestration.process(

                    run.id(),

                    10
            );

            assertEquals(
                    0,
                    repeated.reconciledNodes()
            );

            assertEquals(
                    0,
                    repeated.releasedNodes()
            );
        }

        assertEquals(

                1,

                workflowExecutionCount(run.id())
        );

        assertEquals(

                1,

                reconciliationAuditCount(
                        run.workflowId()
                )
        );

        assertEquals(

                2,

                persistedNode(
                        run.id(),
                        d
                ).version()
        );
    }


    private void permanentlyFailReleasedNode(
            long runId,
            long jobId
    ) {

        var node = persistedNode(
                runId,
                jobId
        );

        assertEquals(
                WorkflowNodeStatus.RELEASED,
                node.status()
        );

        startExecutionForReconciliation(
                node.executionRowId()
        );

        setExecutionOutcomeForReconciliation(
                node.executionRowId(),
                "FAILED"
        );

        setExecutionOutcomeForReconciliation(
                node.executionRowId(),
                "DEAD_LETTER"
        );
    }

    private long skipAuditCount(UUID workflowId) {

        return count(
                """
                SELECT COUNT(*)

                FROM audit_logs

                WHERE resource_type = 'WORKFLOW'

                  AND resource_id = ?

                  AND action = 'WORKFLOW_NODE_SKIPPED'
                """,

                workflowId.toString()
        );
    }

    private void assertSkippedNode(
            long runId,
            long jobId
    ) {

        var node = persistedNode(
                runId,
                jobId
        );

        assertEquals(
                WorkflowNodeStatus.SKIPPED,
                node.status()
        );

        assertNull(node.executionRowId());

        assertNull(node.releasedAt());

        assertNotNull(node.completedAt());

        assertEquals(1, node.version());
    }

    @Test
    void shouldPropagatePermanentFailureThroughEntireChain() {

        dependency(b, a, "ON_SUCCESS", true);

        dependency(c, b, "ON_COMPLETION", true);

        dependency(d, c, "ON_SUCCESS", true);

        var run = createWorkflow(d);

        assertEquals(

                1,

                orchestration.process(
                        run.id(),
                        10
                ).releasedNodes()
        );

        permanentlyFailReleasedNode(
                run.id(),
                a
        );

        assertEquals(

                1,

                reconciliation.reconcile(
                        run.id()
                ).size()
        );

        var skipped =
                propagation.propagate(run.id());

        assertEquals(

                java.util.List.of(b, c, d),

                skipped.stream()
                        .map(
                                WorkflowFailurePropagationService
                                        .SkippedNode::jobId
                        )
                        .toList()
        );

        assertEquals(
                java.util.List.of(a),
                skipped.get(0).blockedPrerequisiteIds()
        );

        assertEquals(
                java.util.List.of(b),
                skipped.get(1).blockedPrerequisiteIds()
        );

        assertEquals(
                java.util.List.of(c),
                skipped.get(2).blockedPrerequisiteIds()
        );

        for (var item : skipped) {

            assertEquals(

                    WorkflowFailurePropagationService
                            .Reason.DEPENDENCY_UNSATISFIED,

                    item.reason()
            );

            assertSkippedNode(
                    run.id(),
                    item.jobId()
            );
        }

        assertEquals(
                1,
                workflowExecutionCount(run.id())
        );

        assertEquals(
                3,
                skipAuditCount(run.workflowId())
        );

        assertEquals(

                3,

                count(
                        """
                        SELECT COUNT(*)

                        FROM audit_logs

                        WHERE resource_type = 'WORKFLOW'

                          AND resource_id = ?

                          AND action =
                              'WORKFLOW_NODE_SKIPPED'

                          AND previous_state->>'status'
                              = 'WAITING'

                          AND new_state->>'status'
                              = 'SKIPPED'

                          AND metadata->>'reason'
                              = 'DEPENDENCY_UNSATISFIED'

                          AND jsonb_array_length(
                              metadata->'blockedPrerequisiteIds'
                          ) = 1
                        """,

                        run.workflowId().toString()
                )
        );

        var originalNodes =
                workflows.findNodes(run.id());

        for (int attempt = 0; attempt < 5; attempt++) {

            assertTrue(
                    propagation.propagate(
                            run.id()
                    ).isEmpty()
            );
        }

        assertEquals(

                originalNodes,

                workflows.findNodes(run.id())
        );

        assertEquals(
                3,
                skipAuditCount(run.workflowId())
        );

        assertTrue(

                releaseService.releaseReady(
                        run.id(),
                        10
                ).isEmpty()
        );
    }

    @Test
    void shouldContinueCompletionBranchAfterSuccessBranchFails() {

        dependency(b, a, "ON_SUCCESS", true);

        dependency(c, a, "ON_COMPLETION", true);

        dependency(d, b, "ON_SUCCESS", true);

        dependency(d, c, "ON_COMPLETION", true);

        var run = createWorkflow(d);

        orchestration.process(
                run.id(),
                10
        );

        permanentlyFailReleasedNode(
                run.id(),
                a
        );

        var result = orchestration.process(
                run.id(),
                10
        );

        assertEquals(1, result.reconciledNodes());

        assertEquals(2, result.skippedNodes());

        assertEquals(1, result.releasedNodes());

        assertEquals(

                WorkflowNodeStatus.FAILED,

                persistedNode(
                        run.id(),
                        a
                ).status()
        );

        assertSkippedNode(run.id(), b);

        assertSkippedNode(run.id(), d);

        var survivingBranch =
                persistedNode(
                        run.id(),
                        c
                );

        assertEquals(

                WorkflowNodeStatus.RELEASED,

                survivingBranch.status()
        );

        assertNotNull(
                survivingBranch.executionRowId()
        );

        assertEquals(
                2,
                workflowExecutionCount(run.id())
        );

        startExecutionForReconciliation(
                survivingBranch.executionRowId()
        );

        setExecutionOutcomeForReconciliation(

                survivingBranch.executionRowId(),

                "SUCCEEDED"
        );

        var completedBranch =
                orchestration.process(
                        run.id(),
                        10
                );

        assertEquals(
                1,
                completedBranch.reconciledNodes()
        );

        assertEquals(
                0,
                completedBranch.skippedNodes()
        );

        assertEquals(
                0,
                completedBranch.releasedNodes()
        );

        assertEquals(
                2,
                skipAuditCount(run.workflowId())
        );
    }

    @Test
    void shouldSkipArchivedWaitingJobAndItsDependents() {

        dependency(d, a, "ON_COMPLETION", true);

        var run = createWorkflow(d);

        jdbc.update(
                """
                UPDATE jobs

                SET status = 'ARCHIVED',

                    version = version + 1

                WHERE id = ?
                """,

                a
        );

        var skipped =
                propagation.propagate(run.id());

        assertEquals(2, skipped.size());

        assertEquals(a, skipped.get(0).jobId());

        assertEquals(

                WorkflowFailurePropagationService
                        .Reason.JOB_ARCHIVED,

                skipped.get(0).reason()
        );

        assertTrue(

                skipped.get(0)
                        .blockedPrerequisiteIds()
                        .isEmpty()
        );

        assertEquals(d, skipped.get(1).jobId());

        assertEquals(

                WorkflowFailurePropagationService
                        .Reason.DEPENDENCY_UNSATISFIED,

                skipped.get(1).reason()
        );

        assertEquals(

                java.util.List.of(a),

                skipped.get(1)
                        .blockedPrerequisiteIds()
        );

        assertSkippedNode(run.id(), a);

        assertSkippedNode(run.id(), d);

        assertEquals(
                0,
                workflowExecutionCount(run.id())
        );

        assertEquals(
                2,
                skipAuditCount(run.workflowId())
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
                              'WORKFLOW_NODE_SKIPPED'

                          AND metadata->>'reason'
                              = 'JOB_ARCHIVED'
                        """,

                        run.workflowId().toString()
                )
        );
    }

    @Test
    void shouldDeferPausedWorkflowJobWithoutSkipping() {

        dependency(d, a, "ON_SUCCESS", true);

        var run = createWorkflow(d);

        jdbc.update(
                """
                UPDATE jobs

                SET status = 'PAUSED',

                    version = version + 1

                WHERE id = ?
                """,

                a
        );

        var deferred = orchestration.process(
                run.id(),
                10
        );

        assertEquals(0, deferred.skippedNodes());

        assertEquals(0, deferred.releasedNodes());

        assertEquals(

                WorkflowNodeStatus.WAITING,

                persistedNode(
                        run.id(),
                        a
                ).status()
        );

        assertEquals(

                WorkflowNodeStatus.WAITING,

                persistedNode(
                        run.id(),
                        d
                ).status()
        );

        assertEquals(
                0,
                skipAuditCount(run.workflowId())
        );

        jdbc.update(
                """
                UPDATE jobs

                SET status = 'ACTIVE',

                    version = version + 1

                WHERE id = ?
                """,

                a
        );

        var resumed = orchestration.process(
                run.id(),
                10
        );

        assertEquals(0, resumed.skippedNodes());

        assertEquals(1, resumed.releasedNodes());

        assertEquals(

                WorkflowNodeStatus.RELEASED,

                persistedNode(
                        run.id(),
                        a
                ).status()
        );
    }

    @Test
    void shouldNeverSkipDependentsDuringRetryableFailure() {

        dependency(d, a, "ON_SUCCESS", true);

        var run = createWorkflow(d);

        orchestration.process(
                run.id(),
                10
        );

        var root = persistedNode(
                run.id(),
                a
        );

        startExecutionForReconciliation(
                root.executionRowId()
        );

        for (String status :
                new String[] {
                    "FAILED",
                    "RETRY_SCHEDULED"
                }) {

            setExecutionOutcomeForReconciliation(
                    root.executionRowId(),
                    status
            );

            var result = orchestration.process(
                    run.id(),
                    10
            );

            assertEquals(0, result.reconciledNodes());

            assertEquals(0, result.skippedNodes());

            assertEquals(0, result.releasedNodes());

            assertEquals(

                    WorkflowNodeStatus.WAITING,

                    persistedNode(
                            run.id(),
                            d
                    ).status()
            );
        }

        assertEquals(
                0,
                skipAuditCount(run.workflowId())
        );
    }

    @Test
    void shouldNotPropagateSkipsDuringWorkflowCancellation() {

        dependency(d, a, "ON_SUCCESS", true);

        var run = createWorkflow(d);

        orchestration.process(
                run.id(),
                10
        );

        permanentlyFailReleasedNode(
                run.id(),
                a
        );

        jdbc.update(
                """
                UPDATE workflow_runs

                SET status = 'CANCEL_REQUESTED',

                    cancellation_requested_at =
                        clock_timestamp(),

                    updated_at = clock_timestamp(),

                    version = version + 1

                WHERE id = ?
                """,

                run.id()
        );

        var result = orchestration.process(
                run.id(),
                10
        );

        assertEquals(1, result.reconciledNodes());

        assertEquals(0, result.skippedNodes());

        assertEquals(0, result.releasedNodes());

        assertEquals(

                WorkflowNodeStatus.FAILED,

                persistedNode(
                        run.id(),
                        a
                ).status()
        );

        assertEquals(

                WorkflowNodeStatus.CANCELLED,

                persistedNode(
                        run.id(),
                        d
                ).status()
        );

        assertEquals(
                0,
                skipAuditCount(run.workflowId())
        );
    }

    @Test
    void shouldIsolateFailurePropagationAcrossWorkflowRuns() {

        dependency(d, a, "ON_SUCCESS", true);

        var first = createWorkflow(d);

        var second = createWorkflow(d);

        orchestration.process(
                first.id(),
                10
        );

        orchestration.process(
                second.id(),
                10
        );

        permanentlyFailReleasedNode(
                first.id(),
                a
        );

        var failed = orchestration.process(
                first.id(),
                10
        );

        assertEquals(1, failed.reconciledNodes());

        assertEquals(1, failed.skippedNodes());

        assertSkippedNode(first.id(), d);

        var healthy = orchestration.process(
                second.id(),
                10
        );

        assertEquals(0, healthy.reconciledNodes());

        assertEquals(0, healthy.skippedNodes());

        assertEquals(

                WorkflowNodeStatus.RELEASED,

                persistedNode(
                        second.id(),
                        a
                ).status()
        );

        assertEquals(

                WorkflowNodeStatus.WAITING,

                persistedNode(
                        second.id(),
                        d
                ).status()
        );

        assertEquals(
                0,
                skipAuditCount(second.workflowId())
        );
    }

    @Test
    void shouldContinueCompletionDependencyAfterBoundCancellation() {

        dependency(b, a, "ON_SUCCESS", true);

        dependency(c, a, "ON_COMPLETION", true);

        dependency(d, b, "ON_COMPLETION", true);

        dependency(d, c, "ON_COMPLETION", true);

        var run = createWorkflow(d);

        orchestration.process(
                run.id(),
                10
        );

        var root = persistedNode(
                run.id(),
                a
        );

        setExecutionOutcomeForReconciliation(

                root.executionRowId(),

                "CANCELLED"
        );

        var result = orchestration.process(
                run.id(),
                10
        );

        assertEquals(1, result.reconciledNodes());

        assertEquals(2, result.skippedNodes());

        assertEquals(1, result.releasedNodes());

        assertEquals(

                WorkflowNodeStatus.CANCELLED,

                persistedNode(
                        run.id(),
                        a
                ).status()
        );

        assertSkippedNode(run.id(), b);

        assertSkippedNode(run.id(), d);

        assertEquals(

                WorkflowNodeStatus.RELEASED,

                persistedNode(
                        run.id(),
                        c
                ).status()
        );

        assertEquals(
                2,
                workflowExecutionCount(run.id())
        );
    }

    @Test
    void shouldBlockCompletionDependencyAfterUnreleasedCancellation() {

        dependency(d, a, "ON_COMPLETION", true);

        var run = createWorkflow(d);

        /*
         * Controlled unreleased cancellation fixture.
         * The full cancellation service is implemented
         * in a subsequent step.
         */

        assertEquals(

                1,

                jdbc.update(
                        """
                        UPDATE workflow_run_nodes

                        SET status = 'CANCELLED',

                            completed_at = clock_timestamp(),

                            updated_at = clock_timestamp(),

                            version = version + 1

                        WHERE run_id = ?

                          AND job_id = ?

                          AND status = 'WAITING'

                          AND execution_row_id IS NULL
                        """,

                        run.id(),

                        a
                )
        );

        var result = orchestration.process(
                run.id(),
                10
        );

        assertEquals(0, result.reconciledNodes());

        assertEquals(1, result.skippedNodes());

        assertEquals(0, result.releasedNodes());

        assertSkippedNode(run.id(), d);

        assertEquals(
                0,
                workflowExecutionCount(run.id())
        );

        assertEquals(
                1,
                skipAuditCount(run.workflowId())
        );
    }


    private long finalizationAuditCount(UUID workflowId) {

        return count(
                """
                SELECT COUNT(*)
                FROM audit_logs
                WHERE resource_type = 'WORKFLOW'
                  AND resource_id = ?
                  AND action IN (
                      'WORKFLOW_SUCCEEDED',
                      'WORKFLOW_FAILED',
                      'WORKFLOW_CANCELLED'
                  )
                """,
                workflowId.toString()
        );
    }

    private WorkflowModels.Run persistedRun(long runId) {

        return workflows.findById(runId).orElseThrow();
    }

    private void succeedReleasedNode(
            long runId,
            long jobId
    ) {

        var node = persistedNode(runId, jobId);

        assertEquals(
                WorkflowNodeStatus.RELEASED,
                node.status()
        );

        startExecutionForReconciliation(
                node.executionRowId()
        );

        setExecutionOutcomeForReconciliation(
                node.executionRowId(),
                "SUCCEEDED"
        );
    }

    @Test
    void shouldFinalizeSuccessfulWorkflowExactlyOnce() {

        var run = createWorkflow(d);

        assertTrue(
                finalization.finalizeIfComplete(
                        run.id()
                ).isEmpty()
        );

        orchestration.process(run.id(), 10);

        assertTrue(
                finalization.finalizeIfComplete(
                        run.id()
                ).isEmpty()
        );

        succeedReleasedNode(run.id(), d);

        var result = orchestration.process(
                run.id(),
                10
        );

        assertEquals(1, result.reconciledNodes());

        assertEquals(0, result.releasedNodes());

        var completed = persistedRun(run.id());

        assertEquals(
                WorkflowRunStatus.SUCCEEDED,
                completed.status()
        );

        assertEquals(1, completed.version());

        assertNotNull(completed.completedAt());

        var node = persistedNode(run.id(), d);

        assertFalse(
                completed.completedAt().isBefore(
                        node.completedAt()
                )
        );

        assertEquals(
                1,
                finalizationAuditCount(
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
                          AND action = 'WORKFLOW_SUCCEEDED'
                          AND actor_type = 'SYSTEM'
                          AND previous_state->>'status' = 'RUNNING'
                          AND new_state->>'status' = 'SUCCEEDED'
                          AND metadata->>'targetStatus' = 'SUCCEEDED'
                          AND metadata->'nodeCounts'->>'SUCCEEDED' = '1'
                        """,
                        run.workflowId().toString()
                )
        );

        for (int attempt = 0; attempt < 5; attempt++) {

            assertTrue(
                    finalization.finalizeIfComplete(
                            run.id()
                    ).isEmpty()
            );

            orchestration.process(run.id(), 10);
        }

        assertEquals(
                completed,
                persistedRun(run.id())
        );

        assertEquals(
                1,
                finalizationAuditCount(
                        run.workflowId()
                )
        );

        assertFalse(
                workflows.findActiveRunIds(
                        run.id() - 1,
                        100
                ).contains(run.id())
        );
    }

    @Test
    void shouldFinalizeSuccessfulTargetAfterToleratedFailure() {

        dependency(d, a, "ON_COMPLETION", true);

        var run = createWorkflow(d);

        orchestration.process(run.id(), 10);

        permanentlyFailReleasedNode(run.id(), a);

        var branches = orchestration.process(
                run.id(),
                10
        );

        assertEquals(1, branches.reconciledNodes());

        assertEquals(1, branches.releasedNodes());

        assertEquals(
                WorkflowRunStatus.RUNNING,
                persistedRun(run.id()).status()
        );

        assertEquals(
                WorkflowNodeStatus.FAILED,
                persistedNode(run.id(), a).status()
        );

        succeedReleasedNode(run.id(), d);

        orchestration.process(run.id(), 10);

        var completed = persistedRun(run.id());

        assertEquals(
                WorkflowRunStatus.SUCCEEDED,
                completed.status()
        );

        assertNotNull(completed.completedAt());

        assertEquals(
                1,
                count(
                        """
                        SELECT COUNT(*)
                        FROM audit_logs
                        WHERE resource_type = 'WORKFLOW'
                          AND resource_id = ?
                          AND action = 'WORKFLOW_SUCCEEDED'
                          AND metadata->'nodeCounts'->>'FAILED' = '1'
                          AND metadata->'nodeCounts'->>'SUCCEEDED' = '1'
                        """,
                        run.workflowId().toString()
                )
        );
    }

    @Test
    void shouldWaitForSurvivingBranchBeforeFinalizingFailure() {

        dependency(b, a, "ON_SUCCESS", true);

        dependency(c, a, "ON_COMPLETION", true);

        dependency(d, b, "ON_SUCCESS", true);

        dependency(d, c, "ON_COMPLETION", true);

        var run = createWorkflow(d);

        orchestration.process(run.id(), 10);

        permanentlyFailReleasedNode(run.id(), a);

        var progress = orchestration.process(
                run.id(),
                10
        );

        assertEquals(2, progress.skippedNodes());

        assertEquals(1, progress.releasedNodes());

        assertSkippedNode(run.id(), d);

        assertEquals(
                WorkflowNodeStatus.RELEASED,
                persistedNode(run.id(), c).status()
        );

        assertEquals(
                WorkflowRunStatus.RUNNING,
                persistedRun(run.id()).status()
        );

        assertNull(
                persistedRun(run.id()).completedAt()
        );

        assertEquals(
                0,
                finalizationAuditCount(
                        run.workflowId()
                )
        );

        succeedReleasedNode(run.id(), c);

        orchestration.process(run.id(), 10);

        var failed = persistedRun(run.id());

        assertEquals(
                WorkflowRunStatus.FAILED,
                failed.status()
        );

        assertNotNull(failed.completedAt());

        assertEquals(1, failed.version());

        assertEquals(
                1,
                finalizationAuditCount(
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
                          AND action = 'WORKFLOW_FAILED'
                          AND metadata->>'targetStatus' = 'SKIPPED'
                          AND metadata->'nodeCounts'->>'FAILED' = '1'
                          AND metadata->'nodeCounts'->>'SKIPPED' = '2'
                          AND metadata->'nodeCounts'->>'SUCCEEDED' = '1'
                        """,
                        run.workflowId().toString()
                )
        );
    }

    @Test
    void shouldFinalizeArchivedWorkflowWithoutExecution() {

        var run = createWorkflow(d);

        jdbc.update(
                """
                UPDATE jobs
                SET status = 'ARCHIVED',
                    version = version + 1
                WHERE id = ?
                """,
                d
        );

        var result = orchestration.process(
                run.id(),
                10
        );

        assertEquals(1, result.skippedNodes());

        assertEquals(0, result.releasedNodes());

        assertSkippedNode(run.id(), d);

        assertEquals(
                WorkflowRunStatus.FAILED,
                persistedRun(run.id()).status()
        );

        assertEquals(
                0,
                workflowExecutionCount(run.id())
        );

        assertEquals(
                1,
                finalizationAuditCount(
                        run.workflowId()
                )
        );
    }

    @Test
    void shouldFinalizeIndividuallyCancelledTargetAsFailed() {

        var run = createWorkflow(d);

        orchestration.process(run.id(), 10);

        var target = persistedNode(run.id(), d);

        setExecutionOutcomeForReconciliation(
                target.executionRowId(),
                "CANCELLED"
        );

        orchestration.process(run.id(), 10);

        assertEquals(
                WorkflowNodeStatus.CANCELLED,
                persistedNode(run.id(), d).status()
        );

        var completed = persistedRun(run.id());

        assertEquals(
                WorkflowRunStatus.FAILED,
                completed.status()
        );

        assertNull(
                completed.cancellationRequestedAt()
        );

        assertNotNull(completed.completedAt());

        assertEquals(
                1,
                finalizationAuditCount(
                        run.workflowId()
                )
        );
    }

    @Test
    void shouldFinalizeCancellationOnlyAfterAllNodesTerminal() {

        dependency(d, a, "ON_COMPLETION", true);

        var run = createWorkflow(d);

        orchestration.process(run.id(), 10);

        var root = persistedNode(run.id(), a);

        jdbc.update(
                """
                UPDATE workflow_runs
                SET status = 'CANCEL_REQUESTED',
                    cancellation_requested_at = clock_timestamp(),
                    updated_at = clock_timestamp(),
                    version = version + 1
                WHERE id = ?
                """,
                run.id()
        );

        reconciliation.reconcile(run.id());

        assertEquals(
                WorkflowRunStatus.CANCEL_REQUESTED,
                persistedRun(run.id()).status()
        );

        assertTrue(
                finalization.finalizeIfComplete(
                        run.id()
                ).isEmpty()
        );

        /*
         * Controlled cancellation fixture.
         * Step 885 will replace these manual
         * cancellation operations with a service.
         */

        setExecutionOutcomeForReconciliation(
                root.executionRowId(),
                "CANCELLED"
        );

        reconciliation.reconcile(run.id());

        assertEquals(
                WorkflowNodeStatus.CANCELLED,
                persistedNode(run.id(), a).status()
        );

        assertEquals(
                WorkflowRunStatus.CANCEL_REQUESTED,
                persistedRun(run.id()).status()
        );

        assertEquals(
                1,
                jdbc.update(
                        """
                        UPDATE workflow_run_nodes
                        SET status = 'CANCELLED',
                            completed_at = clock_timestamp(),
                            updated_at = clock_timestamp(),
                            version = version + 1
                        WHERE run_id = ?
                          AND job_id = ?
                          AND status = 'WAITING'
                          AND execution_row_id IS NULL
                        """,
                        run.id(),
                        d
                )
        );

        var result = finalization.finalizeIfComplete(
                run.id()
        ).orElseThrow();

        assertEquals(
                WorkflowRunStatus.CANCELLED,
                result.status()
        );

        assertEquals(2, result.version());

        var cancelled = persistedRun(run.id());

        assertEquals(
                WorkflowRunStatus.CANCELLED,
                cancelled.status()
        );

        assertNotNull(
                cancelled.cancellationRequestedAt()
        );

        assertNotNull(cancelled.completedAt());

        assertFalse(
                cancelled.completedAt().isBefore(
                        cancelled.cancellationRequestedAt()
                )
        );

        assertEquals(
                1,
                workflowExecutionCount(run.id())
        );

        assertEquals(
                1,
                finalizationAuditCount(
                        run.workflowId()
                )
        );

        assertTrue(
                finalization.finalizeIfComplete(
                        run.id()
                ).isEmpty()
        );
    }

    @Test
    void shouldHandleUnknownAndRejectInvalidFinalizationIds() {

        assertTrue(
                finalization.finalizeIfComplete(
                        Long.MAX_VALUE
                ).isEmpty()
        );

        assertThrows(
                IllegalArgumentException.class,
                () -> finalization.finalizeIfComplete(0)
        );

        assertThrows(
                IllegalArgumentException.class,
                () -> finalization.finalizeIfComplete(-1)
        );

        assertEquals(
                0,
                count("SELECT COUNT(*) FROM workflow_runs")
        );
    }


    private long cancellationRequestAuditCount(UUID workflowId) {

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

    private void assertCancelledWorkflow(long runId) {

        var run = persistedRun(runId);

        assertEquals(
                WorkflowRunStatus.CANCELLED,
                run.status()
        );

        assertNotNull(run.cancellationRequestedAt());

        assertNotNull(run.completedAt());

        assertFalse(
                run.completedAt().isBefore(
                        run.cancellationRequestedAt()
                )
        );

        assertTrue(
                workflows.findNodes(runId)
                        .stream()
                        .allMatch(node ->
                                node.status().isTerminal()
                        )
        );
    }

    @Test
    void shouldCancelUnreleasedWorkflowWithoutExecutions() {

        diamond();

        var run = createWorkflow(d);

        var requested = cancellation.request(run.id());

        assertEquals(
                WorkflowRunStatus.CANCEL_REQUESTED,
                requested.status()
        );

        assertEquals(1, requested.version());

        assertEquals(
                1,
                cancellationRequestAuditCount(
                        run.workflowId()
                )
        );

        for (int attempt = 0; attempt < 5; attempt++) {

            assertEquals(
                    requested,
                    cancellation.request(run.id())
            );
        }

        var result = orchestration.process(
                run.id(),
                10
        );

        assertEquals(0, result.releasedNodes());

        assertEquals(0, result.skippedNodes());

        assertCancelledWorkflow(run.id());

        assertEquals(
                2,
                persistedRun(run.id()).version()
        );

        for (var node : workflows.findNodes(run.id())) {

            assertEquals(
                    WorkflowNodeStatus.CANCELLED,
                    node.status()
            );

            assertNull(node.executionRowId());

            assertNull(node.releasedAt());

            assertNotNull(node.completedAt());

            assertEquals(1, node.version());
        }

        assertEquals(
                0,
                workflowExecutionCount(run.id())
        );

        assertEquals(
                1,
                cancellationRequestAuditCount(
                        run.workflowId()
                )
        );

        assertEquals(
                1,
                finalizationAuditCount(
                        run.workflowId()
                )
        );
    }

    @Test
    void shouldCancelScheduledExecutionAndRecordLifecycleEvent() {

        dependency(d, a, "ON_SUCCESS", true);

        var run = createWorkflow(d);

        var released = releaseService.releaseReady(
                run.id(),
                10
        ).getFirst();

        cancellation.request(run.id());

        orchestration.process(run.id(), 10);

        assertCancelledWorkflow(run.id());

        assertEquals(
                1,
                workflowExecutionCount(run.id())
        );

        assertEquals(
                WorkflowNodeStatus.CANCELLED,
                persistedNode(run.id(), a).status()
        );

        assertEquals(
                WorkflowNodeStatus.CANCELLED,
                persistedNode(run.id(), d).status()
        );

        assertEquals(
                1,
                count(
                        """
                        SELECT COUNT(*)
                        FROM job_executions
                        WHERE id = ?
                          AND status = 'CANCELLED'
                          AND attempt_count = 0
                          AND completed_at IS NOT NULL
                          AND next_retry_at IS NULL
                        """,
                        released.executionRowId()
                )
        );

        assertEquals(
                1,
                count(
                        """
                        SELECT COUNT(*)
                        FROM outbox_events
                        WHERE aggregate_id = ?
                          AND event_type = 'EXECUTION_CANCELLED'
                          AND status = 'PENDING'
                        """,
                        released.executionId().toString()
                )
        );

        assertEquals(
                1,
                count(
                        """
                        SELECT COUNT(*)
                        FROM audit_logs
                        WHERE resource_type = 'EXECUTION'
                          AND resource_id = ?
                          AND action = 'EXECUTION_CANCELLED'
                        """,
                        released.executionId().toString()
                )
        );

        var completed = persistedRun(run.id());

        assertEquals(
                completed,
                cancellation.request(run.id())
        );

        assertEquals(
                0,
                cancellation.advance(run.id())
        );

        assertEquals(
                1,
                finalizationAuditCount(
                        run.workflowId()
                )
        );
    }

    @Test
    void shouldCancelQueuedExecutionWithoutStartingAttempt() {

        var run = createWorkflow(d);

        var execution = releaseService.releaseReady(
                run.id(),
                10
        ).getFirst();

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
                        """,
                        execution.executionRowId()
                )
        );

        cancellation.request(run.id());

        orchestration.process(run.id(), 10);

        assertCancelledWorkflow(run.id());

        assertEquals(
                1,
                count(
                        """
                        SELECT COUNT(*)
                        FROM job_executions
                        WHERE id = ?
                          AND status = 'CANCELLED'
                          AND attempt_count = 0
                          AND started_at IS NULL
                        """,
                        execution.executionRowId()
                )
        );
    }

    @Test
    void shouldCancelExecutionWaitingForRetry() {

        var run = createWorkflow(d);

        var execution = releaseService.releaseReady(
                run.id(),
                10
        ).getFirst();

        startExecutionForReconciliation(
                execution.executionRowId()
        );

        setExecutionOutcomeForReconciliation(
                execution.executionRowId(),
                "FAILED"
        );

        setExecutionOutcomeForReconciliation(
                execution.executionRowId(),
                "RETRY_SCHEDULED"
        );

        cancellation.request(run.id());

        orchestration.process(run.id(), 10);

        assertCancelledWorkflow(run.id());

        assertEquals(
                1,
                count(
                        """
                        SELECT COUNT(*)
                        FROM job_executions
                        WHERE id = ?
                          AND status = 'CANCELLED'
                          AND next_retry_at IS NULL
                          AND attempt_count = 1
                        """,
                        execution.executionRowId()
                )
        );
    }

    @Test
    void shouldRequestRunningExecutionCancellationWithoutPrematureFinalization() {

        dependency(d, a, "ON_SUCCESS", true);

        var run = createWorkflow(d);

        var execution = releaseService.releaseReady(
                run.id(),
                10
        ).getFirst();

        startExecutionForReconciliation(
                execution.executionRowId()
        );

        cancellation.request(run.id());

        orchestration.process(run.id(), 10);

        assertEquals(
                WorkflowRunStatus.CANCEL_REQUESTED,
                persistedRun(run.id()).status()
        );

        assertEquals(
                WorkflowNodeStatus.RELEASED,
                persistedNode(run.id(), a).status()
        );

        assertEquals(
                WorkflowNodeStatus.CANCELLED,
                persistedNode(run.id(), d).status()
        );

        assertEquals(
                1,
                count(
                        """
                        SELECT COUNT(*)
                        FROM job_executions
                        WHERE id = ?
                          AND status = 'CANCEL_REQUESTED'
                          AND cancellation_requested_at IS NOT NULL
                          AND completed_at IS NULL
                          AND attempt_count = 1
                        """,
                        execution.executionRowId()
                )
        );

        for (int attempt = 0; attempt < 5; attempt++) {

            assertEquals(
                    0,
                    cancellation.advance(run.id())
            );
        }

        assertEquals(
                1,
                count(
                        """
                        SELECT COUNT(*)
                        FROM outbox_events
                        WHERE aggregate_id = ?
                          AND event_type =
                              'EXECUTION_CANCEL_REQUESTED'
                        """,
                        execution.executionId().toString()
                )
        );

        assertEquals(
                0,
                finalizationAuditCount(
                        run.workflowId()
                )
        );

        // Controlled worker acknowledgement fixture.

        setExecutionOutcomeForReconciliation(
                execution.executionRowId(),
                "CANCELLED"
        );

        orchestration.process(run.id(), 10);

        assertCancelledWorkflow(run.id());
    }

    @Test
    void shouldGiveCancellationPrecedenceOverActualLocalSuccessOutcome() {

        var run = createWorkflow(d);

        var execution = releaseService.releaseReady(
                run.id(),
                10
        ).getFirst();

        java.time.Instant referenceTime =
                persistedNode(run.id(), d)
                        .releasedAt()
                        .plusSeconds(1);

        assertTrue(
                executionLifecycle.enqueue(
                        d,
                        execution.executionRowId(),
                        referenceTime
                )
        );

        var claim = executionLifecycle.claim(
                d,
                execution.executionRowId(),
                referenceTime
        ).orElseThrow();

        cancellation.request(run.id());

        orchestration.process(run.id(), 10);

        var handlerOutcome =
                com.taskmesh.common.execution
                        .HandlerExecutionOutcome.success(

                                com.taskmesh.common.execution
                                        .JobHandlerResult.success(

                                                java.util.Map.of(
                                                        "processed",
                                                        true
                                                )
                                        )
                        );

        assertEquals(

                com.taskmesh.backend.execution
                        .ExecutionOutcomeService.Result.APPLIED,

                executionOutcomes.complete(
                        claim,
                        handlerOutcome,
                        referenceTime.plusSeconds(5)
                )
        );

        assertEquals(
                1,
                count(
                        """
                        SELECT COUNT(*)
                        FROM job_executions
                        WHERE id = ?
                          AND status = 'CANCELLED'
                          AND completed_at IS NOT NULL
                          AND result_payload IS NULL
                          AND next_retry_at IS NULL
                          AND version = ?
                        """,
                        execution.executionRowId(),
                        claim.version() + 2
                )
        );

        orchestration.process(run.id(), 10);

        assertCancelledWorkflow(run.id());

        assertEquals(
                WorkflowNodeStatus.CANCELLED,
                persistedNode(run.id(), d).status()
        );

        assertEquals(

                com.taskmesh.backend.execution
                        .ExecutionOutcomeService.Result.STALE_OR_MISSING,

                executionOutcomes.complete(
                        claim,
                        handlerOutcome,
                        referenceTime.plusSeconds(6)
                )
        );
    }

    @Test
    void shouldPreserveSuccessfulNodesDuringWorkflowCancellation() {

        dependency(d, a, "ON_SUCCESS", true);

        var run = createWorkflow(d);

        orchestration.process(run.id(), 10);

        succeedReleasedNode(run.id(), a);

        orchestration.process(run.id(), 10);

        var successfulRoot = persistedNode(
                run.id(),
                a
        );

        cancellation.request(run.id());

        orchestration.process(run.id(), 10);

        assertCancelledWorkflow(run.id());

        assertEquals(
                successfulRoot,
                persistedNode(run.id(), a)
        );

        assertEquals(
                WorkflowNodeStatus.CANCELLED,
                persistedNode(run.id(), d).status()
        );
    }

    @Test
    void shouldPreserveAlreadySuccessfulWorkflowWhenCancellationRequested() {

        var run = createWorkflow(d);

        orchestration.process(run.id(), 10);

        succeedReleasedNode(run.id(), d);

        orchestration.process(run.id(), 10);

        var completed = persistedRun(run.id());

        assertEquals(
                WorkflowRunStatus.SUCCEEDED,
                completed.status()
        );

        assertEquals(
                completed,
                cancellation.request(run.id())
        );

        assertEquals(
                0,
                cancellation.advance(run.id())
        );

        assertEquals(
                0,
                cancellationRequestAuditCount(
                        run.workflowId()
                )
        );

        assertEquals(
                1,
                finalizationAuditCount(
                        run.workflowId()
                )
        );
    }

    @Test
    void shouldIsolateCancellationAcrossIndependentRuns() {

        var first = createWorkflow(d);

        var second = createWorkflow(d);

        orchestration.process(first.id(), 10);

        orchestration.process(second.id(), 10);

        var independent = persistedNode(
                second.id(),
                d
        );

        cancellation.request(first.id());

        orchestration.process(first.id(), 10);

        assertCancelledWorkflow(first.id());

        assertEquals(
                independent,
                persistedNode(second.id(), d)
        );

        assertEquals(
                WorkflowRunStatus.RUNNING,
                persistedRun(second.id()).status()
        );

        assertEquals(
                1,
                count(
                        """
                        SELECT COUNT(*)
                        FROM job_executions
                        WHERE id = ?
                          AND status = 'SCHEDULED'
                        """,
                        independent.executionRowId()
                )
        );
    }

}
