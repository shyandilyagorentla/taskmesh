package com.taskmesh.backend.workflow;

import com.taskmesh.backend.entity.AuditLog;
import com.taskmesh.backend.audit.AuditWriteService;

import com.taskmesh.common.domain.AuditActorType;
import com.taskmesh.common.domain.AuditOutcome;
import com.taskmesh.common.domain.DependencyType;

import jakarta.persistence.EntityManager;

import org.springframework.jdbc.core.JdbcTemplate;

import org.springframework.security.access.AccessDeniedException;
import org.springframework.security.access.prepost.PreAuthorize;
import org.springframework.security.core.context.SecurityContextHolder;
import org.springframework.security.oauth2.server.resource.authentication.JwtAuthenticationToken;

import org.springframework.stereotype.Service;

import org.springframework.transaction.annotation.Isolation;
import org.springframework.transaction.annotation.Transactional;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;

@Service
public class WorkflowCreationService {

    public static final int MAX_NODES = 100;

    public static final int MAX_EDGES = 1000;

    public static final class RequestConflictException
            extends IllegalStateException {

        public RequestConflictException() {

            super("Workflow request identity conflict");
        }
    }

    public record Creation(

            WorkflowModels.Run run,

            boolean created

    ) {}

    private record Actor(

            long id,

            String role

    ) {}

    private record JobEndpoint(

            long id,

            long ownerId,

            String status

    ) {}

    private record Graph(

            List<Long> orderedJobs,

            List<DependencyGraphValidator.Edge> edges

    ) {}

    private final JdbcTemplate jdbc;

    private final WorkflowRepository workflows;

    private final AuditWriteService auditWriter;

    private final EntityManager entityManager;

    public WorkflowCreationService(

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
    @PreAuthorize("hasAnyRole('ADMIN', 'OPERATOR')")
    public Creation create(

            long targetJobId,

            UUID requestId

    ) {

        if (targetJobId <= 0 || requestId == null) {

            throw new IllegalArgumentException(
                    "Invalid workflow creation request"
            );
        }

        lockGraph();

        Actor actor = currentActor();

        var existing = workflows.findByRequest(

                actor.id(),

                requestId
        );

        if (existing.isPresent()) {

            WorkflowModels.Run persisted =
                    existing.orElseThrow();

            if (persisted.targetJobId() != targetJobId) {

                throw new RequestConflictException();
            }

            List<Long> existingJobs =
                    workflows.findNodes(persisted.id())
                            .stream()
                            .map(WorkflowModels.Node::jobId)
                            .sorted()
                            .toList();

            if (!existingJobs.contains(targetJobId)) {

                throw new IllegalStateException(
                        "Existing workflow snapshot is incomplete"
                );
            }

            // Recheck current authorization, but do not
            // require jobs to remain ACTIVE for a replay.

            for (long jobId : existingJobs) {

                requireJob(
                        actor,
                        jobId,
                        true,
                        false
                );
            }

            return new Creation(
                    persisted,
                    false
            );
        }

        Graph graph = discoverGraph(
                actor,
                targetJobId
        );

        /*
         * Lock job definitions in deterministic ID order.
         *
         * This protects configuration snapshots from
         * concurrent updates until the transaction commits.
         */

        for (long jobId :
                graph.orderedJobs().stream().sorted().toList()) {

            requireJob(
                    actor,
                    jobId,
                    true,
                    true
            );
        }

        long runId = Objects.requireNonNull(

                jdbc.queryForObject(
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

                        actor.id(),

                        targetJobId
                )
        );

        Map<Long, Integer> positions =
                new HashMap<>();

        for (int index = 0;
             index < graph.orderedJobs().size();
             index++) {

            long jobId =
                    graph.orderedJobs().get(index);

            positions.put(jobId, index);

            snapshotNode(
                    runId,
                    jobId,
                    index
            );
        }

        for (var edge : graph.edges()) {

            requireSingleWrite(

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

                            edge.jobId(),

                            edge.dependsOnJobId(),

                            positions.get(edge.jobId()),

                            positions.get(edge.dependsOnJobId()),

                            edge.dependencyType().name()
                    )
            );
        }

        WorkflowModels.Run created =
                workflows.findById(runId)
                        .orElseThrow();

        recordAudit(
                actor,
                created,
                graph
        );

        return new Creation(
                created,
                true
        );
    }

    private void lockGraph() {

        String isolation = jdbc.queryForObject(

                "SHOW transaction_isolation",

                String.class
        );

        if (!"read committed".equals(isolation)) {

            throw new IllegalStateException(
                    "Workflow creation requires READ COMMITTED"
            );
        }

        jdbc.execute(
                """
                LOCK TABLE job_dependencies

                IN SHARE ROW EXCLUSIVE MODE
                """
        );
    }

    private Actor currentActor() {

        var authentication =
                SecurityContextHolder
                        .getContext()
                        .getAuthentication();

        if (!(authentication
                instanceof JwtAuthenticationToken jwt)

                || !jwt.isAuthenticated()) {

            throw new AccessDeniedException(
                    "Workflow access denied"
            );
        }

        final long actorId;

        try {

            actorId = Long.parseLong(
                    jwt.getToken().getSubject()
            );

        } catch (NumberFormatException exception) {

            throw new AccessDeniedException(
                    "Workflow access denied"
            );
        }

        List<Actor> actors = jdbc.query(
                """
                SELECT id, role

                FROM app_users

                WHERE id = ?

                  AND enabled = true

                FOR SHARE
                """,

                (rs, rowNum) -> new Actor(

                        rs.getLong("id"),

                        rs.getString("role")
                ),

                actorId
        );

        if (actors.size() != 1) {

            throw new AccessDeniedException(
                    "Workflow access denied"
            );
        }

        Actor actor = actors.getFirst();

        if (!"ADMIN".equals(actor.role())

                && !"OPERATOR".equals(actor.role())) {

            throw new AccessDeniedException(
                    "Workflow access denied"
            );
        }

        return actor;
    }

    private void requireJob(

            Actor actor,

            long jobId,

            boolean lock,

            boolean requireActive

    ) {

        String sql = """
                SELECT id, created_by, status

                FROM jobs

                WHERE id = ?
                """;

        if (lock) {

            sql += " FOR SHARE";
        }

        List<JobEndpoint> endpoints = jdbc.query(

                sql,

                (rs, rowNum) -> new JobEndpoint(

                        rs.getLong("id"),

                        rs.getLong("created_by"),

                        rs.getString("status")
                ),

                jobId
        );

        if (endpoints.size() != 1) {

            throw new AccessDeniedException(
                    "Workflow job unavailable"
            );
        }

        JobEndpoint job = endpoints.getFirst();

        if (!"ADMIN".equals(actor.role())

                && job.ownerId() != actor.id()) {

            throw new AccessDeniedException(
                    "Workflow job unavailable"
            );
        }

        if (requireActive

                && !"ACTIVE".equals(job.status())) {

            throw new IllegalArgumentException(
                    "All workflow jobs must be ACTIVE"
            );
        }
    }

    private Graph discoverGraph(

            Actor actor,

            long targetJobId

    ) {

        Set<Long> discovered =
                new HashSet<>();

        ArrayDeque<Long> pending =
                new ArrayDeque<>();

        List<DependencyGraphValidator.Edge> edges =
                new ArrayList<>();

        requireJob(
                actor,
                targetJobId,
                false,
                true
        );

        discovered.add(targetJobId);

        pending.add(targetJobId);

        while (!pending.isEmpty()) {

            long dependent = pending.removeFirst();

            int remainingEdges =
                    MAX_EDGES - edges.size();

            var incoming = jdbc.query(
                    """
                    SELECT

                        job_id,

                        depends_on_job_id,

                        dependency_type

                    FROM job_dependencies

                    WHERE job_id = ?

                      AND enabled = true

                    ORDER BY id

                    LIMIT ?
                    """,

                    (rs, rowNum) ->
                            new DependencyGraphValidator.Edge(

                                    rs.getLong("job_id"),

                                    rs.getLong("depends_on_job_id"),

                                    DependencyType.valueOf(
                                            rs.getString(
                                                    "dependency_type"
                                            )
                                    ),

                                    true
                            ),

                    dependent,

                    remainingEdges + 1
            );

            if (incoming.size() > remainingEdges) {

                throw new IllegalArgumentException(
                        "Workflow dependency limit exceeded"
                );
            }

            for (var edge : incoming) {

                edges.add(edge);

                long prerequisite =
                        edge.dependsOnJobId();

                if (discovered.add(prerequisite)) {

                    requireJob(
                            actor,
                            prerequisite,
                            false,
                            true
                    );

                    if (discovered.size() > MAX_NODES) {

                        throw new IllegalArgumentException(
                                "Workflow node limit exceeded"
                        );
                    }

                    pending.addLast(prerequisite);
                }
            }
        }

        List<Long> ordered;

        try {

            ordered =
                    DependencyGraphValidator.topologicalOrder(

                            discovered,

                            edges
                    );

        } catch (IllegalArgumentException exception) {

            throw new IllegalArgumentException(
                    "Invalid workflow dependency graph",
                    exception
            );
        }

        return new Graph(

                ordered,

                List.copyOf(edges)
        );
    }

    private void snapshotNode(

            long runId,

            long jobId,

            int index

    ) {

        requireSingleWrite(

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

                          AND status = 'ACTIVE'
                        """,

                        runId,

                        index,

                        jobId
                )
        );
    }

    private void recordAudit(

            Actor actor,

            WorkflowModels.Run run,

            Graph graph

    ) {

        AuditLog audit = new AuditLog();

        audit.setActorType(
                AuditActorType.USER
        );

        audit.setActorUserId(actor.id());

        audit.setActorIdentifier(
                "user:" + actor.id()
        );

        audit.setAction("WORKFLOW_CREATED");

        audit.setResourceType("WORKFLOW");

        audit.setResourceId(
                run.workflowId().toString()
        );

        audit.setOutcome(
                AuditOutcome.SUCCESS
        );

        audit.setDescription(
                "Workflow dependency snapshot created"
        );

        audit.setNewState(
                Map.of(

                        "workflowId",
                        run.workflowId().toString(),

                        "requestId",
                        run.requestId().toString(),

                        "targetJobId",
                        run.targetJobId(),

                        "status",
                        run.status().name(),

                        "nodeCount",
                        graph.orderedJobs().size(),

                        "edgeCount",
                        graph.edges().size(),

                        "version",
                        run.version()
                )
        );

        audit.setMetadata(Map.of());

        auditWriter.append(audit);

        entityManager.flush();
    }

    private static void requireSingleWrite(int count) {

        if (count != 1) {

            throw new IllegalStateException(
                    "Workflow snapshot persistence failed"
            );
        }
    }
}
