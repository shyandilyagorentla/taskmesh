package com.taskmesh.backend.workflow;

import com.taskmesh.backend.entity.AuditLog;
import com.taskmesh.backend.entity.JobExecution;
import com.taskmesh.backend.event.LifecycleEventService;
import com.taskmesh.backend.audit.AuditWriteService;

import com.taskmesh.common.domain.AuditActorType;
import com.taskmesh.common.domain.AuditOutcome;
import com.taskmesh.common.domain.ExecutionStatus;
import com.taskmesh.common.domain.EventType;
import com.taskmesh.common.domain.TriggerType;

import jakarta.persistence.EntityManager;
import jakarta.persistence.LockModeType;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Isolation;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.time.OffsetDateTime;
import java.util.Map;
import java.util.Objects;

import static com.taskmesh.backend.workflow.WorkflowModels.*;

@Service
public class WorkflowCancellationService {

    private final JdbcTemplate jdbc;
    private final WorkflowRepository workflows;
    private final AuditWriteService auditWriter;
    private final LifecycleEventService lifecycleEvents;
    private final EntityManager entityManager;

    public WorkflowCancellationService(
            JdbcTemplate jdbc,
            WorkflowRepository workflows,
            AuditWriteService auditWriter,
            LifecycleEventService lifecycleEvents,
            EntityManager entityManager
    ) {

        this.jdbc = Objects.requireNonNull(jdbc);
        this.workflows = Objects.requireNonNull(workflows);
        this.auditWriter = Objects.requireNonNull(auditWriter);
        this.lifecycleEvents = Objects.requireNonNull(lifecycleEvents);
        this.entityManager = Objects.requireNonNull(entityManager);
    }

    /*
     * Internal operation.
     *
     * User authorization and optimistic request
     * version validation will be added at the API
     * boundary in Step 886.
     */

    @Transactional(isolation = Isolation.READ_COMMITTED)
    public Run request(long runId) {

        return requestInternal(runId, null);
    }

    @Transactional(isolation = Isolation.READ_COMMITTED)
    public Run requestForActor(
            long runId,
            long actorId
    ) {

        if (actorId <= 0) {

            throw new IllegalArgumentException(
                    "Invalid cancellation actor"
            );
        }

        return requestInternal(runId, actorId);
    }

    private Run requestInternal(
            long runId,
            Long actorId
    ) {

        validateTransaction(runId);

        Run run = workflows.lockRun(runId)
                .orElseThrow(
                        () -> new IllegalArgumentException(
                                "Workflow unavailable"
                        )
                );

        if (run.status().isTerminal()
                || run.status() == WorkflowRunStatus.CANCEL_REQUESTED) {

            return run;
        }

        WorkflowStateMachine.validateTransition(
                run.status(),
                WorkflowRunStatus.CANCEL_REQUESTED
        );

        requireSingleWrite(
                jdbc.update(
                        """
                        WITH stamp AS (
                            SELECT clock_timestamp() AS now
                        )

                        UPDATE workflow_runs r

                        SET status = 'CANCEL_REQUESTED',

                            cancellation_requested_at =
                                GREATEST(stamp.now, r.updated_at),

                            updated_at =
                                GREATEST(stamp.now, r.updated_at),

                            version = r.version + 1

                        FROM stamp

                        WHERE r.id = ?

                          AND r.status = 'RUNNING'

                          AND r.version = ?
                        """,
                        run.id(),
                        run.version()
                )
        );

        Run requested = workflows.findById(runId)
                .orElseThrow();

        recordAudit(
                "WORKFLOW_CANCEL_REQUESTED",
                "WORKFLOW",
                run.workflowId().toString(),
                Map.of(
                        "status", run.status().name(),
                        "version", run.version()
                ),
                Map.of(
                        "status", requested.status().name(),
                        "version", requested.version(),
                        "cancellationRequestedAt",
                        requested.cancellationRequestedAt().toString()
                ),
                Map.of(
                        "targetJobId", run.targetJobId()
                ),

                actorId
        );

        entityManager.flush();

        return requested;
    }

    @Transactional(isolation = Isolation.READ_COMMITTED)
    public int advance(long runId) {

        validateTransaction(runId);

        var locked = workflows.lockRun(runId);

        if (locked.isEmpty()) {

            return 0;
        }

        Run run = locked.orElseThrow();

        if (run.status() != WorkflowRunStatus.CANCEL_REQUESTED) {

            return 0;
        }

        var nodes = workflows.findNodes(runId);

        /*
         * Preserve parent-job -> execution lock ordering.
         *
         * All parent locks are acquired in ascending ID
         * order before modifying bound executions.
         *
         * Do not acquire worker locks or directly modify
         * worker capacity, attempts or ownership leases.
         */

        for (long jobId : nodes.stream()
                .filter(node ->
                        node.status() == WorkflowNodeStatus.RELEASED
                )
                .map(Node::jobId)
                .sorted()
                .toList()) {

            Long lockedJob = jdbc.queryForObject(
                    """
                    SELECT id
                    FROM jobs
                    WHERE id = ?
                    FOR UPDATE
                    """,
                    Long.class,
                    jobId
            );

            if (lockedJob == null) {

                throw new IllegalStateException(
                        "Workflow parent job unavailable"
                );
            }
        }

        int changed = 0;

        for (Node node : nodes) {

            if (node.status() == WorkflowNodeStatus.WAITING) {

                cancelWaitingNode(run, node);

                changed++;

            } else if (
                    node.status() == WorkflowNodeStatus.RELEASED
            ) {

                if (cancelBoundExecution(run, node)) {

                    changed++;
                }
            }
        }

        if (changed > 0) {

            entityManager.flush();
        }

        return changed;
    }

    private void cancelWaitingNode(
            Run run,
            Node node
    ) {

        WorkflowStateMachine.validateTransition(
                node.status(),
                WorkflowNodeStatus.CANCELLED
        );

        OffsetDateTime completedAt = jdbc.queryForObject(
                """
                WITH stamp AS (
                    SELECT clock_timestamp() AS now
                )

                UPDATE workflow_run_nodes n

                SET status = 'CANCELLED',

                    completed_at =
                        GREATEST(stamp.now, n.updated_at),

                    updated_at =
                        GREATEST(stamp.now, n.updated_at),

                    version = n.version + 1

                FROM stamp

                WHERE n.run_id = ?

                  AND n.job_id = ?

                  AND n.status = 'WAITING'

                  AND n.execution_row_id IS NULL

                  AND n.version = ?

                RETURNING n.completed_at
                """,
                OffsetDateTime.class,
                run.id(),
                node.jobId(),
                node.version()
        );

        if (completedAt == null) {

            throw new IllegalStateException(
                    "Waiting node cancellation failed"
            );
        }

        recordAudit(
                "WORKFLOW_NODE_CANCELLED",
                "WORKFLOW",
                run.workflowId().toString(),

                Map.of(
                        "status", node.status().name(),
                        "version", node.version()
                ),

                Map.of(
                        "status", "CANCELLED",
                        "version", node.version() + 1,
                        "completedAt",
                        completedAt.toInstant().toString()
                ),

                Map.of(
                        "jobId", node.jobId(),
                        "reason", "WORKFLOW_CANCELLATION",
                        "executionBound", false
                )
        );
    }

    private boolean cancelBoundExecution(
            Run run,
            Node node
    ) {

        if (node.executionRowId() == null) {

            throw new IllegalStateException(
                    "Released workflow node has no execution"
            );
        }

        JobExecution execution = entityManager.find(
                JobExecution.class,
                node.executionRowId()
        );

        if (execution == null) {

            throw new IllegalStateException(
                    "Workflow execution unavailable"
            );
        }

        entityManager.refresh(
                execution,
                LockModeType.PESSIMISTIC_WRITE
        );

        if (!Objects.equals(
                    execution.getJobId(),
                    node.jobId()
                )
                || execution.getTriggerType()
                    != TriggerType.DEPENDENCY) {

            throw new IllegalStateException(
                    "Invalid workflow cancellation binding"
            );
        }

        ExecutionStatus previous = execution.getStatus();

        if (previous.isTerminal()
                || previous == ExecutionStatus.CANCEL_REQUESTED) {

            return false;
        }

        Instant now = Objects.requireNonNull(
                jdbc.queryForObject(
                        "SELECT clock_timestamp()",
                        OffsetDateTime.class
                )
        ).toInstant();

        if (now.isBefore(execution.getScheduledAt())) {

            now = execution.getScheduledAt();
        }

        if (execution.getStartedAt() != null
                && now.isBefore(execution.getStartedAt())) {

            now = execution.getStartedAt();
        }

        long previousVersion = execution.getVersion();

        ExecutionStatus next;

        if (previous == ExecutionStatus.RUNNING) {

            /*
             * Preserve the current execution owner.
             * Its outcome or lease recovery will finish
             * the cancellation.
             */

            next = ExecutionStatus.CANCEL_REQUESTED;

            execution.transitionTo(next);

            execution.setCancellationRequestedAt(now);

        } else {

            next = switch (previous) {

                case SCHEDULED,
                     QUEUED,
                     FAILED,
                     TIMED_OUT,
                     RETRY_SCHEDULED -> ExecutionStatus.CANCELLED;

                default -> throw new IllegalStateException(
                        "Unsupported cancellation state"
                );
            };

            execution.transitionTo(next);

            execution.setCancellationRequestedAt(now);
            execution.setCompletedAt(now);
            execution.setNextRetryAt(null);
            execution.setResultPayload(null);

            execution.setErrorMessage(
                    "CANCELLED: Workflow cancellation requested"
            );
        }

        entityManager.flush();

        EventType eventType =
                next == ExecutionStatus.CANCEL_REQUESTED

                        ? EventType.EXECUTION_CANCEL_REQUESTED

                        : EventType.EXECUTION_CANCELLED;

        recordAudit(
                eventType.name(),
                "EXECUTION",
                execution.getExecutionId().toString(),

                Map.of(
                        "status", previous.name(),
                        "version", previousVersion
                ),

                Map.of(
                        "status", next.name(),
                        "version", execution.getVersion(),
                        "cancellationRequestedAt", now.toString()
                ),

                Map.of(
                        "workflowId", run.workflowId().toString(),
                        "jobId", node.jobId(),
                        "reason", "WORKFLOW_CANCELLATION"
                )
        );

        lifecycleEvents.appendExecution(
                eventType,
                execution,
                now
        );

        return true;
    }

    private void recordAudit(
            String action,
            String resourceType,
            String resourceId,
            Map<String, Object> previous,
            Map<String, Object> current,
            Map<String, Object> metadata
    ) {

        recordAudit(
                action,
                resourceType,
                resourceId,
                previous,
                current,
                metadata,
                null
        );
    }

    private void recordAudit(
            String action,
            String resourceType,
            String resourceId,
            Map<String, Object> previous,
            Map<String, Object> current,
            Map<String, Object> metadata,
            Long actorId
    ) {

        AuditLog audit = new AuditLog();

        if (actorId == null) {

            audit.setActorType(AuditActorType.SYSTEM);

            audit.setActorIdentifier(
                    "taskmesh-workflow-orchestrator"
            );

        } else {

            audit.setActorType(AuditActorType.USER);

            audit.setActorUserId(actorId);

            audit.setActorIdentifier(
                    "user:" + actorId
            );
        }

        audit.setAction(action);
        audit.setResourceType(resourceType);
        audit.setResourceId(resourceId);
        audit.setOutcome(AuditOutcome.SUCCESS);

        audit.setDescription(
                "Workflow cancellation operation"
        );

        audit.setPreviousState(previous);
        audit.setNewState(current);
        audit.setMetadata(metadata);

        auditWriter.append(audit);
    }

    private void validateTransaction(long runId) {

        if (runId <= 0) {

            throw new IllegalArgumentException(
                    "Workflow run ID must be positive"
            );
        }

        String isolation = jdbc.queryForObject(
                "SHOW transaction_isolation",
                String.class
        );

        if (!"read committed".equals(isolation)) {

            throw new IllegalStateException(
                    "Workflow cancellation requires READ COMMITTED"
            );
        }
    }

    private static void requireSingleWrite(int changed) {

        if (changed != 1) {

            throw new IllegalStateException(
                    "Workflow cancellation persistence conflict"
            );
        }
    }
}
