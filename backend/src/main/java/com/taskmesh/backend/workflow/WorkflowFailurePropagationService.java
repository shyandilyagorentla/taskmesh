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

import java.time.OffsetDateTime;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeSet;

import static com.taskmesh.backend.workflow.WorkflowModels.*;

@Service
public class WorkflowFailurePropagationService {

    public enum Reason {

        DEPENDENCY_UNSATISFIED,

        JOB_ARCHIVED
    }

    public record SkippedNode(

            long jobId,

            Reason reason,

            List<Long> blockedPrerequisiteIds,

            long version

    ) {

        public SkippedNode {

            Objects.requireNonNull(reason);

            blockedPrerequisiteIds =
                    List.copyOf(blockedPrerequisiteIds);
        }
    }

    private final JdbcTemplate jdbc;

    private final WorkflowRepository workflows;

    private final AuditWriteService auditWriter;

    private final EntityManager entityManager;

    public WorkflowFailurePropagationService(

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
    public List<SkippedNode> propagate(long runId) {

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

        if (run.status() != WorkflowRunStatus.RUNNING) {

            return List.of();
        }

        List<Node> nodes =
                workflows.findNodes(runId);

        List<Edge> edges =
                workflows.findEdges(runId);

        /*
         * Validate the persisted graph and obtain
         * deterministic decisions for waiting nodes.
         */

        var decisions =
                WorkflowDependencyEvaluator.evaluate(
                        run,
                        nodes,
                        edges
                );

        if (decisions.isEmpty()) {

            return List.of();
        }

        Map<Long, Node> byJob = new HashMap<>();

        for (Node node : nodes) {

            byJob.put(node.jobId(), node);
        }

        Map<Long, List<Long>> prerequisites =
                new HashMap<>();

        for (Edge edge : edges) {

            prerequisites.computeIfAbsent(

                    edge.jobId(),

                    ignored -> new ArrayList<>()

            ).add(edge.dependsOnJobId());
        }

        /*
         * Lock waiting job definitions in ascending
         * ID order, consistent with node release.
         */

        Set<Long> archivedJobs =
                new HashSet<>();

        for (long jobId : decisions.stream()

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

            if ("ARCHIVED".equals(statuses.getFirst())) {

                archivedJobs.add(jobId);
            }
        }

        List<SkippedNode> skipped =
                new ArrayList<>();

        Set<Long> newlySkipped =
                new HashSet<>();

        /*
         * Decisions are already in topological order.
         *
         * A newly skipped prerequisite blocks both
         * dependency types. Therefore one forward
         * pass can resolve the entire blocked chain.
         */

        for (var decision : decisions) {

            long jobId = decision.jobId();

            Set<Long> blocked = new TreeSet<>(
                    decision.blockedPrerequisiteIds()
            );

            for (long prerequisite :
                    prerequisites.getOrDefault(
                            jobId,
                            List.of()
                    )) {

                if (newlySkipped.contains(prerequisite)) {

                    blocked.add(prerequisite);
                }
            }

            Reason reason;

            if (!blocked.isEmpty()) {

                reason =
                        Reason.DEPENDENCY_UNSATISFIED;

            } else if (archivedJobs.contains(jobId)) {

                reason = Reason.JOB_ARCHIVED;

            } else {

                continue;
            }

            var result = skipNode(

                    run,

                    byJob.get(jobId),

                    reason,

                    List.copyOf(blocked)
            );

            skipped.add(result);

            newlySkipped.add(jobId);
        }

        if (!skipped.isEmpty()) {

            entityManager.flush();
        }

        return List.copyOf(skipped);
    }

    private SkippedNode skipNode(

            Run run,

            Node node,

            Reason reason,

            List<Long> blockedPrerequisiteIds

    ) {

        WorkflowStateMachine.validateTransition(

                node.status(),

                WorkflowNodeStatus.SKIPPED
        );

        OffsetDateTime completedAt =
                jdbc.queryForObject(
                        """
                        UPDATE workflow_run_nodes

                        SET status = 'SKIPPED',

                            completed_at = GREATEST(
                                clock_timestamp(),
                                updated_at
                            ),

                            updated_at = GREATEST(
                                clock_timestamp(),
                                updated_at
                            ),

                            version = version + 1

                        WHERE run_id = ?

                          AND job_id = ?

                          AND status = 'WAITING'

                          AND execution_row_id IS NULL

                          AND version = ?

                        RETURNING completed_at
                        """,

                        OffsetDateTime.class,

                        run.id(),

                        node.jobId(),

                        node.version()
                );

        if (completedAt == null) {

            throw new IllegalStateException(
                    "Workflow node skip persistence failed"
            );
        }

        recordAudit(

                run,

                node,

                reason,

                blockedPrerequisiteIds,

                completedAt
        );

        return new SkippedNode(

                node.jobId(),

                reason,

                blockedPrerequisiteIds,

                node.version() + 1
        );
    }

    private void recordAudit(

            Run run,

            Node node,

            Reason reason,

            List<Long> blockedPrerequisiteIds,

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
                "WORKFLOW_NODE_SKIPPED"
        );

        audit.setResourceType("WORKFLOW");

        audit.setResourceId(
                run.workflowId().toString()
        );

        audit.setOutcome(
                AuditOutcome.SUCCESS
        );

        audit.setDescription(
                "Workflow node skipped because execution "
                        + "is no longer possible"
        );

        audit.setPreviousState(

                Map.of(

                        "status",
                        node.status().name(),

                        "version",
                        node.version()
                )
        );

        audit.setNewState(

                Map.of(

                        "status",
                        WorkflowNodeStatus.SKIPPED.name(),

                        "completedAt",
                        completedAt.toInstant().toString(),

                        "version",
                        node.version() + 1
                )
        );

        audit.setMetadata(

                Map.of(

                        "jobId",
                        node.jobId(),

                        "reason",
                        reason.name(),

                        "blockedPrerequisiteIds",
                        blockedPrerequisiteIds,

                        "topologicalIndex",
                        node.topologicalIndex()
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
                    "Workflow failure propagation requires READ COMMITTED"
            );
        }
    }
}
