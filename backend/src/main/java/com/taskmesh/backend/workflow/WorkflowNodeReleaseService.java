package com.taskmesh.backend.workflow;

import com.taskmesh.backend.entity.AuditLog;
import com.taskmesh.backend.entity.JobExecution;

import com.taskmesh.backend.event.LifecycleEventService;
import com.taskmesh.backend.audit.AuditWriteService;

import com.taskmesh.common.domain.AuditActorType;
import com.taskmesh.common.domain.AuditOutcome;
import com.taskmesh.common.domain.EventType;

import jakarta.persistence.EntityManager;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;

import org.springframework.transaction.annotation.Isolation;
import org.springframework.transaction.annotation.Transactional;

import java.time.OffsetDateTime;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;

import static com.taskmesh.backend.workflow.WorkflowModels.*;

@Service
public class WorkflowNodeReleaseService {

    public static final int MAX_RELEASE_BATCH = 100;

    public record ReleasedExecution(

            long jobId,

            long executionRowId,

            UUID executionId

    ) {}

    private final JdbcTemplate jdbc;

    private final WorkflowRepository workflows;

    private final LifecycleEventService lifecycleEvents;

    private final AuditWriteService auditWriter;

    private final EntityManager entityManager;

    public WorkflowNodeReleaseService(

            JdbcTemplate jdbc,

            WorkflowRepository workflows,

            LifecycleEventService lifecycleEvents,

            AuditWriteService auditWriter,

            EntityManager entityManager

    ) {

        this.jdbc = Objects.requireNonNull(jdbc);

        this.workflows = Objects.requireNonNull(workflows);

        this.lifecycleEvents =
                Objects.requireNonNull(lifecycleEvents);

        this.auditWriter = Objects.requireNonNull(auditWriter);

        this.entityManager =
                Objects.requireNonNull(entityManager);
    }

    @Transactional(isolation = Isolation.READ_COMMITTED)
    public List<ReleasedExecution> releaseReady(

            long runId,

            int limit

    ) {

        if (runId <= 0

                || limit < 1

                || limit > MAX_RELEASE_BATCH) {

            throw new IllegalArgumentException(
                    "Invalid workflow release request"
            );
        }

        requireReadCommitted();

        var locked = workflows.lockRun(runId);

        if (locked.isEmpty()) {

            return List.of();
        }

        Run run = locked.orElseThrow();

        if (run.status()
                != WorkflowRunStatus.RUNNING) {

            return List.of();
        }

        List<Node> nodes =
                workflows.findNodes(runId);

        List<Edge> edges =
                workflows.findEdges(runId);

        var ready = WorkflowDependencyEvaluator.evaluate(

                run,

                nodes,

                edges

        ).stream()

                .filter(
                        decision -> decision.readiness()
                                == WorkflowDependencyEvaluator
                                        .Readiness.READY
                )

                .toList();

        if (ready.isEmpty()) {

            return List.of();
        }

        Map<Long, Node> byJob =
                new HashMap<>();

        for (Node node : nodes) {

            byJob.put(
                    node.jobId(),
                    node
            );
        }

        /*
         * Acquire parent job locks in ascending ID order.
         *
         * This prevents job configuration/status updates
         * from racing with execution creation.
         */

        Set<Long> activeJobs =
                new HashSet<>();

        for (long jobId : ready.stream()

                .map(
                        WorkflowDependencyEvaluator
                                .Decision::jobId
                )

                .sorted()

                .toList()) {

            List<String> statuses = jdbc.query(
                    """
                    SELECT status

                    FROM jobs

                    WHERE id = ?

                    FOR SHARE
                    """,

                    (rs, rowNum) ->
                            rs.getString("status"),

                    jobId
            );

            if (statuses.size() != 1) {

                throw new IllegalStateException(
                        "Workflow job definition unavailable"
                );
            }

            if ("ACTIVE".equals(
                    statuses.getFirst()
            )) {

                activeJobs.add(jobId);
            }
        }

        List<ReleasedExecution> released =
                new ArrayList<>();

        for (var decision : ready) {

            if (released.size() >= limit) {

                break;
            }

            if (!activeJobs.contains(
                    decision.jobId()
            )) {

                continue;
            }

            Node node = byJob.get(
                    decision.jobId()
            );

            released.add(
                    releaseNode(
                            run,
                            node
                    )
            );
        }

        return List.copyOf(released);
    }

    private ReleasedExecution releaseNode(

            Run run,

            Node node

    ) {

        WorkflowStateMachine.validateTransition(

                node.status(),

                WorkflowNodeStatus.RELEASED
        );

        OffsetDateTime now =
                Objects.requireNonNull(

                        jdbc.queryForObject(
                                "SELECT clock_timestamp()",
                                OffsetDateTime.class
                        )
                );

        /*
         * Copy configuration directly from the persisted
         * workflow snapshot, not the mutable jobs table.
         */

        Long executionRowId =
                jdbc.queryForObject(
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

                            retry_strategy,

                            retry_max_delay_seconds,

                            retry_jitter_percent,

                            attempt_count,

                            scheduled_at,

                            available_at
                        )

                        SELECT

                            job_id,

                            'DEPENDENCY',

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

                            0,

                            ?,

                            ?

                        FROM workflow_run_nodes

                        WHERE run_id = ?

                          AND job_id = ?

                          AND status = 'WAITING'

                          AND execution_row_id IS NULL

                          AND version = ?

                        RETURNING id
                        """,

                        Long.class,

                        now,

                        now,

                        run.id(),

                        node.jobId(),

                        node.version()
                );

        if (executionRowId == null) {

            throw new IllegalStateException(
                    "Workflow execution creation failed"
            );
        }

        int changed = jdbc.update(
                """
                UPDATE workflow_run_nodes

                SET status = 'RELEASED',

                    execution_row_id = ?,

                    released_at = ?,

                    updated_at = ?,

                    version = version + 1

                WHERE run_id = ?

                  AND job_id = ?

                  AND status = 'WAITING'

                  AND execution_row_id IS NULL

                  AND version = ?
                """,

                executionRowId,

                now,

                now,

                run.id(),

                node.jobId(),

                node.version()
        );

        if (changed != 1) {

            throw new IllegalStateException(
                    "Workflow node release conflict"
            );
        }

        JobExecution execution =
                entityManager.find(

                        JobExecution.class,

                        executionRowId
                );

        if (execution == null) {

            throw new IllegalStateException(
                    "Released workflow execution unavailable"
            );
        }

        recordAudit(
                run,
                node,
                execution
        );

        lifecycleEvents.appendExecution(

                EventType.EXECUTION_CREATED,

                execution,

                now.toInstant()
        );

        entityManager.flush();

        return new ReleasedExecution(

                node.jobId(),

                executionRowId,

                execution.getExecutionId()
        );
    }

    private void recordAudit(

            Run run,

            Node node,

            JobExecution execution

    ) {

        AuditLog audit = new AuditLog();

        audit.setActorType(
                AuditActorType.SYSTEM
        );

        audit.setActorIdentifier(
                "taskmesh-workflow-orchestrator"
        );

        audit.setAction(
                "EXECUTION_CREATED"
        );

        audit.setResourceType(
                "EXECUTION"
        );

        audit.setResourceId(
                execution.getExecutionId().toString()
        );

        audit.setOutcome(
                AuditOutcome.SUCCESS
        );

        audit.setDescription(
                "Execution released from workflow dependency graph"
        );

        audit.setNewState(

                Map.of(

                        "status",
                        execution.getStatus().name(),

                        "triggerType",
                        execution.getTriggerType().name(),

                        "scheduledAt",
                        execution.getScheduledAt().toString(),

                        "availableAt",
                        execution.getAvailableAt().toString(),

                        "attemptCount",
                        execution.getAttemptCount()
                )
        );

        audit.setMetadata(

                Map.of(

                        "workflowId",
                        run.workflowId().toString(),

                        "jobId",
                        node.jobId(),

                        "requestedBy",
                        run.requestedBy(),

                        "topologicalIndex",
                        node.topologicalIndex(),

                        "jobVersion",
                        node.snapshot().jobVersion(),

                        "nodeStatus",
                        WorkflowNodeStatus.RELEASED.name(),

                        "nodeVersion",
                        node.version() + 1
                )
        );

        auditWriter.append(audit);
    }

    private void requireReadCommitted() {

        String isolation = jdbc.queryForObject(

                "SHOW transaction_isolation",

                String.class
        );

        if (!"read committed".equals(isolation)) {

            throw new IllegalStateException(
                    "Workflow release requires READ COMMITTED"
            );
        }
    }
}
