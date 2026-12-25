package com.taskmesh.backend.workflow;

import org.springframework.jdbc.core.JdbcTemplate;

import org.springframework.security.access.AccessDeniedException;
import org.springframework.security.access.prepost.PreAuthorize;
import org.springframework.security.core.context.SecurityContextHolder;
import org.springframework.security.oauth2.server.resource.authentication.JwtAuthenticationToken;

import org.springframework.stereotype.Service;

import org.springframework.transaction.annotation.Isolation;
import org.springframework.transaction.annotation.Transactional;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;

import static com.taskmesh.backend.workflow.WorkflowViews.*;

@Service
@PreAuthorize("hasAnyRole('ADMIN', 'OPERATOR', 'VIEWER')")
@Transactional(
        readOnly = true,
        isolation = Isolation.REPEATABLE_READ
)
public class WorkflowQueryService {

    private record Actor(
            long id,
            String role
    ) {

        boolean administrator() {

            return "ADMIN".equals(role);
        }
    }

    private record ExecutionBinding(
            long jobId,
            UUID executionId
    ) {}

    private final JdbcTemplate jdbc;

    private final WorkflowRepository workflows;

    public WorkflowQueryService(
            JdbcTemplate jdbc,
            WorkflowRepository workflows
    ) {

        this.jdbc = Objects.requireNonNull(jdbc);

        this.workflows =
                Objects.requireNonNull(workflows);
    }

    public RunResponse get(UUID workflowId) {

        Actor actor = currentActor();

        return RunResponse.from(
                requireAccessibleRun(
                        actor,
                        workflowId
                )
        );
    }

    public RunPage list(
            long afterId,
            int limit
    ) {

        if (afterId < 0
                || limit < 1
                || limit > 100) {

            throw new IllegalArgumentException(
                    "Invalid workflow pagination"
            );
        }

        Actor actor = currentActor();

        var rows = workflows.findVisibleRuns(
                actor.id(),
                actor.administrator(),
                afterId,
                limit + 1
        );

        boolean hasMore =
                rows.size() > limit;

        var selected = rows.subList(
                0,
                Math.min(rows.size(), limit)
        );

        Long nextCursor = hasMore

                ? selected.getLast().id()

                : null;

        return new RunPage(

                selected.stream()
                        .map(RunResponse::from)
                        .toList(),

                nextCursor
        );
    }

    public GraphResponse graph(UUID workflowId) {

        Actor actor = currentActor();

        var run = requireAccessibleRun(
                actor,
                workflowId
        );

        Map<Long, UUID> executionIds =
                new HashMap<>();

        List<ExecutionBinding> bindings =
                jdbc.query(
                        """
                        SELECT
                            n.job_id,
                            e.execution_id

                        FROM workflow_run_nodes n

                        JOIN job_executions e

                          ON e.id = n.execution_row_id

                         AND e.job_id = n.job_id

                        WHERE n.run_id = ?
                        """,

                        (rs, rowNum) ->
                                new ExecutionBinding(

                                        rs.getLong("job_id"),

                                        rs.getObject(
                                                "execution_id",
                                                UUID.class
                                        )
                                ),

                        run.id()
                );

        for (var binding : bindings) {

            executionIds.put(
                    binding.jobId(),
                    binding.executionId()
            );
        }

        var nodes = workflows.findNodes(
                run.id()
        ).stream().map(node -> {

            UUID executionId =
                    executionIds.get(node.jobId());

            if (node.executionRowId() != null
                    && executionId == null) {

                throw new IllegalStateException(
                        "Workflow execution binding unavailable"
                );
            }

            return NodeResponse.from(
                    node,
                    executionId
            );

        }).toList();

        var edges = workflows.findEdges(
                run.id()
        ).stream()
                .map(EdgeResponse::from)
                .toList();

        return new GraphResponse(

                RunResponse.from(run),

                nodes,

                edges
        );
    }

    private WorkflowModels.Run requireAccessibleRun(
            Actor actor,
            UUID workflowId
    ) {

        Objects.requireNonNull(workflowId);

        var run = workflows.findByWorkflowId(
                workflowId
        ).orElseThrow(
                WorkflowQueryService::unavailable
        );

        if (actor.administrator()) {

            return run;
        }

        if (run.requestedBy() != actor.id()) {

            throw unavailable();
        }

        Boolean accessible = jdbc.queryForObject(
                """
                SELECT

                    EXISTS (

                        SELECT 1

                        FROM workflow_run_nodes n

                        WHERE n.run_id = ?

                          AND n.job_id = ?
                    )

                    AND NOT EXISTS (

                        SELECT 1

                        FROM workflow_run_nodes n

                        JOIN jobs j
                          ON j.id = n.job_id

                        WHERE n.run_id = ?

                          AND j.created_by <> ?
                    )
                """,

                Boolean.class,

                run.id(),

                run.targetJobId(),

                run.id(),

                actor.id()
        );

        if (!Boolean.TRUE.equals(accessible)) {

            throw unavailable();
        }

        return run;
    }

    private Actor currentActor() {

        var authentication =
                SecurityContextHolder
                        .getContext()
                        .getAuthentication();

        if (!(authentication
                instanceof JwtAuthenticationToken jwt)

                || !jwt.isAuthenticated()) {

            throw unavailable();
        }

        final long actorId;

        try {

            actorId = Long.parseLong(
                    jwt.getToken().getSubject()
            );

        } catch (NumberFormatException exception) {

            throw unavailable();
        }

        List<Actor> actors = jdbc.query(
                """
                SELECT id, role

                FROM app_users

                WHERE id = ?

                  AND enabled = true
                """,

                (rs, rowNum) -> new Actor(
                        rs.getLong("id"),
                        rs.getString("role")
                ),

                actorId
        );

        if (actors.size() != 1) {

            throw unavailable();
        }

        Actor actor = actors.getFirst();

        if (!"ADMIN".equals(actor.role())

                && !"OPERATOR".equals(actor.role())

                && !"VIEWER".equals(actor.role())) {

            throw unavailable();
        }

        return actor;
    }

    private static AccessDeniedException unavailable() {

        return new AccessDeniedException(
                "Workflow unavailable"
        );
    }
}
