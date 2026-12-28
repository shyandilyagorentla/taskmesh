package com.taskmesh.backend.workflow;

import com.taskmesh.backend.entity.AuditLog;
import com.taskmesh.backend.audit.AuditWriteService;

import com.taskmesh.common.domain.AuditActorType;
import com.taskmesh.common.domain.AuditOutcome;
import com.taskmesh.common.domain.ExecutionStatus;

import jakarta.persistence.EntityManager;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;

import org.springframework.transaction.annotation.Isolation;
import org.springframework.transaction.annotation.Transactional;

import java.time.OffsetDateTime;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;

import static com.taskmesh.backend.workflow.WorkflowModels.*;

@Service
public class WorkflowOutcomeReconciliationService {

    public record ReconciledNode(

            long jobId,

            UUID executionId,

            WorkflowNodeStatus previousStatus,

            WorkflowNodeStatus currentStatus,

            long version

    ) {}

    private record BoundExecution(

            long jobId,

            long executionRowId,

            long executionJobId,

            UUID executionId,

            String triggerType,

            ExecutionStatus executionStatus,

            OffsetDateTime executionCompletedAt,

            OffsetDateTime releasedAt,

            long nodeVersion

    ) {}

    private final JdbcTemplate jdbc;

    private final WorkflowRepository workflows;

    private final AuditWriteService auditWriter;

    private final EntityManager entityManager;

    public WorkflowOutcomeReconciliationService(

            JdbcTemplate jdbc,

            WorkflowRepository workflows,

            AuditWriteService auditWriter,

            EntityManager entityManager

    ) {

        this.jdbc = Objects.requireNonNull(jdbc);

        this.workflows = Objects.requireNonNull(workflows);

        this.auditWriter = Objects.requireNonNull(auditWriter);

        this.entityManager =
                Objects.requireNonNull(entityManager);
    }

    @Transactional(isolation = Isolation.READ_COMMITTED)
    public List<ReconciledNode> reconcile(long runId) {

        if (runId <= 0) {

            throw new IllegalArgumentException(
                    "Workflow run ID must be positive"
            );
        }

        requireReadCommitted();

        var locked = workflows.lockRun(runId);

        if (locked.isEmpty()) {

            return List.of();
        }

        Run run = locked.orElseThrow();

        if (run.status().isTerminal()) {

            return List.of();
        }

        /*
         * Both RUNNING and CANCEL_REQUESTED workflows
         * may contain executions that have completed.
         *
         * Reconciliation is restricted to executions
         * explicitly bound to this workflow run.
         */

        List<BoundExecution> executions = jdbc.query(
                """
                SELECT

                    n.job_id,

                    n.execution_row_id,

                    e.job_id AS execution_job_id,

                    e.execution_id,

                    e.trigger_type,

                    e.status AS execution_status,

                    e.completed_at AS execution_completed_at,

                    n.released_at,

                    n.version AS node_version

                FROM workflow_run_nodes n

                JOIN job_executions e

                    ON e.id = n.execution_row_id

                WHERE n.run_id = ?

                  AND n.status = 'RELEASED'

                ORDER BY n.topological_index
                """,

                (rs, rowNum) -> new BoundExecution(

                        rs.getLong("job_id"),

                        rs.getLong("execution_row_id"),

                        rs.getLong("execution_job_id"),

                        rs.getObject(
                                "execution_id",
                                UUID.class
                        ),

                        rs.getString("trigger_type"),

                        ExecutionStatus.valueOf(
                                rs.getString("execution_status")
                        ),

                        rs.getObject(
                                "execution_completed_at",
                                OffsetDateTime.class
                        ),

                        rs.getObject(
                                "released_at",
                                OffsetDateTime.class
                        ),

                        rs.getLong("node_version")
                ),

                runId
        );

        List<ReconciledNode> reconciled =
                new ArrayList<>();

        for (BoundExecution execution : executions) {

            validateBinding(execution);

            var terminalOutcome =
                    WorkflowStateMachine
                            .terminalNodeOutcome(
                                    execution.executionStatus()
                            );

            if (terminalOutcome.isEmpty()) {

                continue;
            }

            reconciled.add(

                    applyOutcome(

                            run,

                            execution,

                            terminalOutcome.orElseThrow()
                    )
            );
        }

        if (!reconciled.isEmpty()) {

            entityManager.flush();
        }

        return List.copyOf(reconciled);
    }

    private ReconciledNode applyOutcome(

            Run run,

            BoundExecution execution,

            WorkflowNodeStatus outcome

    ) {

        WorkflowStateMachine.validateTransition(

                WorkflowNodeStatus.RELEASED,

                outcome
        );

        if (execution.executionCompletedAt() == null) {

            throw new IllegalStateException(
                    "Terminal execution completion time unavailable"
            );
        }

        /*
         * Preserve the execution's completion timestamp.
         * Guard against clock skew violating the workflow
         * node's required timestamp ordering.
         */

        OffsetDateTime completedAt =
                execution.executionCompletedAt();

        if (completedAt.isBefore(
                execution.releasedAt()
        )) {

            completedAt = execution.releasedAt();
        }

        int changed = jdbc.update(
                """
                UPDATE workflow_run_nodes

                SET status = ?,

                    completed_at = ?,

                    updated_at = GREATEST(
                        clock_timestamp(),
                        updated_at
                    ),

                    version = version + 1

                WHERE run_id = ?

                  AND job_id = ?

                  AND execution_row_id = ?

                  AND status = 'RELEASED'

                  AND version = ?
                """,

                outcome.name(),

                completedAt,

                run.id(),

                execution.jobId(),

                execution.executionRowId(),

                execution.nodeVersion()
        );

        if (changed != 1) {

            throw new IllegalStateException(
                    "Workflow reconciliation version conflict"
            );
        }

        recordAudit(

                run,

                execution,

                outcome,

                completedAt
        );

        return new ReconciledNode(

                execution.jobId(),

                execution.executionId(),

                WorkflowNodeStatus.RELEASED,

                outcome,

                execution.nodeVersion() + 1
        );
    }

    private void recordAudit(

            Run run,

            BoundExecution execution,

            WorkflowNodeStatus outcome,

            OffsetDateTime completedAt

    ) {

        AuditLog audit = new AuditLog();

        audit.setActorType(
                AuditActorType.SYSTEM
        );

        audit.setActorIdentifier(
                "taskmesh-workflow-orchestrator"
        );

        audit.setAction(
                "WORKFLOW_NODE_" + outcome.name()
        );

        audit.setResourceType("WORKFLOW");

        audit.setResourceId(
                run.workflowId().toString()
        );

        audit.setOutcome(
                AuditOutcome.SUCCESS
        );

        audit.setDescription(
                "Workflow node synchronized with execution outcome"
        );

        audit.setPreviousState(

                Map.of(

                        "status",
                        WorkflowNodeStatus.RELEASED.name(),

                        "version",
                        execution.nodeVersion()
                )
        );

        audit.setNewState(

                Map.of(

                        "status",
                        outcome.name(),

                        "version",
                        execution.nodeVersion() + 1,

                        "completedAt",
                        completedAt.toInstant().toString()
                )
        );

        audit.setMetadata(

                Map.of(

                        "jobId",
                        execution.jobId(),

                        "executionId",
                        execution.executionId().toString(),

                        "executionStatus",
                        execution.executionStatus().name(),

                        "executionCompletedAt",
                        execution.executionCompletedAt()
                                .toInstant().toString()
                )
        );

        auditWriter.append(audit);
    }

    private static void validateBinding(
            BoundExecution execution
    ) {

        if (execution.jobId()
                != execution.executionJobId()

                || execution.executionRowId() <= 0

                || execution.executionId() == null

                || execution.releasedAt() == null

                || !"DEPENDENCY".equals(
                        execution.triggerType()
                )) {

            throw new IllegalStateException(
                    "Invalid workflow execution binding"
            );
        }
    }

    private void requireReadCommitted() {

        String isolation = jdbc.queryForObject(

                "SHOW transaction_isolation",

                String.class
        );

        if (!"read committed".equals(isolation)) {

            throw new IllegalStateException(
                    "Workflow reconciliation requires READ COMMITTED"
            );
        }
    }
}
