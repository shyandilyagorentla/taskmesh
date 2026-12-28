package com.taskmesh.backend.workflow;

import com.taskmesh.backend.entity.AuditLog;
import com.taskmesh.backend.audit.AuditWriteService;

import com.taskmesh.common.domain.AuditActorType;
import com.taskmesh.common.domain.AuditOutcome;

import jakarta.persistence.EntityManager;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;

import org.springframework.transaction.annotation.Isolation;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

import static com.taskmesh.backend.workflow.WorkflowModels.*;

@Service
public class WorkflowFinalizationService {

    public record FinalizedRun(
            long runId,
            WorkflowRunStatus status,
            Instant completedAt,
            long version
    ) {}

    private final JdbcTemplate jdbc;

    private final WorkflowRepository workflows;

    private final AuditWriteService auditWriter;

    private final EntityManager entityManager;

    public WorkflowFinalizationService(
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
    public Optional<FinalizedRun> finalizeIfComplete(
            long runId
    ) {

        if (runId <= 0) {

            throw new IllegalArgumentException(
                    "Workflow run ID must be positive"
            );
        }

        requireReadCommitted();

        var locked = workflows.lockRun(runId);

        if (locked.isEmpty()) {

            return Optional.empty();
        }

        Run run = locked.orElseThrow();

        if (run.status().isTerminal()) {

            return Optional.empty();
        }

        var nodes = workflows.findNodes(runId);

        Node target = nodes.stream()

                .filter(
                        node -> node.jobId()
                                == run.targetJobId()
                )

                .findFirst()

                .orElseThrow(
                        () -> new IllegalStateException(
                                "Workflow target node unavailable"
                        )
                );

        /*
         * Even if the target has already been skipped,
         * surviving branches must finish before the
         * workflow becomes terminal.
         */

        if (nodes.stream().anyMatch(
                node -> !node.status().isTerminal()
        )) {

            return Optional.empty();
        }

        Instant latestNodeCompletion = nodes.stream()

                .map(Node::completedAt)

                .map(Objects::requireNonNull)

                .max(Instant::compareTo)

                .orElseThrow();

        WorkflowRunStatus outcome;

        if (run.status()
                == WorkflowRunStatus.CANCEL_REQUESTED) {

            outcome = WorkflowRunStatus.CANCELLED;

        } else if (target.status()
                == WorkflowNodeStatus.SUCCEEDED) {

            outcome = WorkflowRunStatus.SUCCEEDED;

        } else {

            outcome = WorkflowRunStatus.FAILED;
        }

        WorkflowStateMachine.validateTransition(
                run.status(),
                outcome
        );

        OffsetDateTime completedAt = jdbc.queryForObject(
                """
                WITH stamp AS (
                    SELECT GREATEST(
                        clock_timestamp(),
                        CAST(? AS timestamptz)
                    ) AS completion_time
                )

                UPDATE workflow_runs r

                SET status = ?,

                    completed_at = GREATEST(
                        stamp.completion_time,
                        r.updated_at,
                        COALESCE(
                            r.cancellation_requested_at,
                            r.created_at
                        )
                    ),

                    updated_at = GREATEST(
                        stamp.completion_time,
                        r.updated_at,
                        COALESCE(
                            r.cancellation_requested_at,
                            r.created_at
                        )
                    ),

                    version = r.version + 1

                FROM stamp

                WHERE r.id = ?

                  AND r.status = ?

                  AND r.version = ?

                  AND NOT EXISTS (
                      SELECT 1
                      FROM workflow_run_nodes n
                      WHERE n.run_id = r.id
                        AND n.status IN (
                            'WAITING',
                            'RELEASED'
                        )
                  )

                RETURNING r.completed_at
                """,

                OffsetDateTime.class,

                OffsetDateTime.ofInstant(
                        latestNodeCompletion,
                        ZoneOffset.UTC
                ),

                outcome.name(),

                run.id(),

                run.status().name(),

                run.version()
        );

        if (completedAt == null) {

            throw new IllegalStateException(
                    "Workflow finalization conflict"
            );
        }

        Map<String, Long> nodeCounts =
                new LinkedHashMap<>();

        for (var status : WorkflowNodeStatus.values()) {

            nodeCounts.put(status.name(), 0L);
        }

        for (Node node : nodes) {

            nodeCounts.merge(
                    node.status().name(),
                    1L,
                    Long::sum
            );
        }

        recordAudit(
                run,
                target,
                outcome,
                completedAt.toInstant(),
                nodeCounts
        );

        entityManager.flush();

        return Optional.of(
                new FinalizedRun(
                        run.id(),
                        outcome,
                        completedAt.toInstant(),
                        run.version() + 1
                )
        );
    }

    private void recordAudit(
            Run run,
            Node target,
            WorkflowRunStatus outcome,
            Instant completedAt,
            Map<String, Long> nodeCounts
    ) {

        AuditLog audit = new AuditLog();

        audit.setActorType(
                AuditActorType.SYSTEM
        );

        audit.setActorIdentifier(
                "taskmesh-workflow-orchestrator"
        );

        audit.setAction(
                "WORKFLOW_" + outcome.name()
        );

        audit.setResourceType("WORKFLOW");

        audit.setResourceId(
                run.workflowId().toString()
        );

        audit.setOutcome(
                AuditOutcome.SUCCESS
        );

        audit.setDescription(
                "Workflow finalized after all nodes "
                        + "reached terminal states"
        );

        audit.setPreviousState(
                Map.of(
                        "status",
                        run.status().name(),

                        "version",
                        run.version()
                )
        );

        audit.setNewState(
                Map.of(
                        "status",
                        outcome.name(),

                        "version",
                        run.version() + 1,

                        "completedAt",
                        completedAt.toString()
                )
        );

        audit.setMetadata(
                Map.of(
                        "targetJobId",
                        target.jobId(),

                        "targetStatus",
                        target.status().name(),

                        "nodeCounts",
                        Map.copyOf(nodeCounts)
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
                    "Workflow finalization requires READ COMMITTED"
            );
        }
    }
}
