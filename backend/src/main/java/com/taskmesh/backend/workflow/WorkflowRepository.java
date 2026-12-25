package com.taskmesh.backend.workflow;

import com.taskmesh.common.domain.DependencyType;
import com.taskmesh.common.domain.JobPriority;
import com.taskmesh.common.domain.JobType;
import com.taskmesh.common.domain.RetryStrategy;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;

import org.springframework.stereotype.Repository;

import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

import java.sql.ResultSet;
import java.sql.SQLException;

import java.time.Instant;
import java.time.OffsetDateTime;

import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

import static com.taskmesh.backend.workflow.WorkflowModels.*;

@Repository
public class WorkflowRepository {

    private static final String RUN_COLUMNS = """
            id,
            workflow_id,
            request_id,
            requested_by,
            target_job_id,
            status,
            cancellation_requested_at,
            completed_at,
            created_at,
            updated_at,
            version
            """;

    private static final String NODE_COLUMNS = """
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
            retry_jitter_percent,
            status,
            execution_row_id,
            released_at,
            completed_at,
            created_at,
            updated_at,
            version
            """;

    private static final RowMapper<Run> RUN_MAPPER =
            (rs, rowNum) -> new Run(

                    rs.getLong("id"),

                    rs.getObject(
                            "workflow_id",
                            UUID.class
                    ),

                    rs.getObject(
                            "request_id",
                            UUID.class
                    ),

                    rs.getLong("requested_by"),

                    rs.getLong("target_job_id"),

                    WorkflowRunStatus.valueOf(
                            rs.getString("status")
                    ),

                    instant(
                            rs,
                            "cancellation_requested_at"
                    ),

                    instant(rs, "completed_at"),

                    instant(rs, "created_at"),

                    instant(rs, "updated_at"),

                    rs.getLong("version")
            );

    private static final RowMapper<Node> NODE_MAPPER =
            (rs, rowNum) -> new Node(

                    rs.getLong("run_id"),

                    rs.getLong("job_id"),

                    rs.getInt("topological_index"),

                    new JobSnapshot(

                            rs.getString("job_name"),

                            rs.getLong("job_version"),

                            JobType.valueOf(
                                    rs.getString("job_type")
                            ),

                            JobPriority.valueOf(
                                    rs.getString("priority")
                            ),

                            rs.getString("payload"),

                            rs.getInt("timeout_seconds"),

                            rs.getInt("max_retries"),

                            rs.getInt("retry_delay_seconds"),

                            RetryStrategy.valueOf(
                                    rs.getString("retry_strategy")
                            ),

                            rs.getInt("retry_max_delay_seconds"),

                            rs.getInt("retry_jitter_percent")
                    ),

                    WorkflowNodeStatus.valueOf(
                            rs.getString("status")
                    ),

                    rs.getObject(
                            "execution_row_id",
                            Long.class
                    ),

                    instant(rs, "released_at"),

                    instant(rs, "completed_at"),

                    instant(rs, "created_at"),

                    instant(rs, "updated_at"),

                    rs.getLong("version")
            );

    private static final RowMapper<Edge> EDGE_MAPPER =
            (rs, rowNum) -> new Edge(

                    rs.getLong("run_id"),

                    rs.getLong("job_id"),

                    rs.getLong("depends_on_job_id"),

                    rs.getInt("dependent_index"),

                    rs.getInt("prerequisite_index"),

                    DependencyType.valueOf(
                            rs.getString("dependency_type")
                    ),

                    instant(rs, "created_at")
            );

    private final JdbcTemplate jdbc;

    public WorkflowRepository(JdbcTemplate jdbc) {

        this.jdbc = Objects.requireNonNull(jdbc);
    }

    public Optional<Run> findById(long runId) {

        requirePositive(runId);

        return jdbc.query(

                "SELECT " + RUN_COLUMNS + """
                FROM workflow_runs
                WHERE id = ?
                """,

                RUN_MAPPER,

                runId

        ).stream().findFirst();
    }

    public Optional<Run> findByWorkflowId(
            UUID workflowId
    ) {

        Objects.requireNonNull(workflowId);

        return jdbc.query(

                "SELECT " + RUN_COLUMNS + """
                FROM workflow_runs
                WHERE workflow_id = ?
                """,

                RUN_MAPPER,

                workflowId

        ).stream().findFirst();
    }

    public Optional<Run> findByRequest(
            long requestedBy,
            UUID requestId
    ) {

        requirePositive(requestedBy);

        Objects.requireNonNull(requestId);

        return jdbc.query(

                "SELECT " + RUN_COLUMNS + """
                FROM workflow_runs
                WHERE requested_by = ?
                  AND request_id = ?
                """,

                RUN_MAPPER,

                requestedBy,

                requestId

        ).stream().findFirst();
    }

    /**
     * The workflow run row is the serialization
     * boundary for future orchestration mutations.
     *
     * This operation requires an existing transaction
     * so the lock survives the repository call.
     */
    @Transactional(
            propagation = Propagation.MANDATORY
    )
    public Optional<Run> lockRun(long runId) {

        requirePositive(runId);

        return jdbc.query(

                "SELECT " + RUN_COLUMNS + """
                FROM workflow_runs
                WHERE id = ?
                FOR UPDATE
                """,

                RUN_MAPPER,

                runId

        ).stream().findFirst();
    }

    public List<Node> findNodes(long runId) {

        requirePositive(runId);

        return List.copyOf(

                jdbc.query(

                        "SELECT " + NODE_COLUMNS + """
                        FROM workflow_run_nodes
                        WHERE run_id = ?
                        ORDER BY topological_index
                        """,

                        NODE_MAPPER,

                        runId
                )
        );
    }

    public Optional<Node> findNode(
            long runId,
            long jobId
    ) {

        requirePositive(runId);

        requirePositive(jobId);

        return jdbc.query(

                "SELECT " + NODE_COLUMNS + """
                FROM workflow_run_nodes
                WHERE run_id = ?
                  AND job_id = ?
                """,

                NODE_MAPPER,

                runId,

                jobId

        ).stream().findFirst();
    }

    public Optional<Node> findNodeByExecutionRowId(
            long executionRowId
    ) {

        requirePositive(executionRowId);

        return jdbc.query(

                "SELECT " + NODE_COLUMNS + """
                FROM workflow_run_nodes
                WHERE execution_row_id = ?
                """,

                NODE_MAPPER,

                executionRowId

        ).stream().findFirst();
    }

    public List<Edge> findEdges(long runId) {

        requirePositive(runId);

        return List.copyOf(

                jdbc.query(
                        """
                        SELECT

                            run_id,

                            job_id,

                            depends_on_job_id,

                            dependent_index,

                            prerequisite_index,

                            dependency_type,

                            created_at

                        FROM workflow_run_edges

                        WHERE run_id = ?

                        ORDER BY

                            dependent_index,

                            prerequisite_index
                        """,

                        EDGE_MAPPER,

                        runId
                )
        );
    }

    /**
     * Discovers active workflow runs in bounded pages.
     *
     * Discovery is not an exclusive claim. The caller
     * must lock and revalidate a run before modifying it.
     */
    public List<Long> findActiveRunIds(
            long afterId,
            int limit
    ) {

        if (afterId < 0

                || limit < 1

                || limit > 100) {

            throw new IllegalArgumentException(
                    "Invalid workflow discovery pagination"
            );
        }

        return List.copyOf(

                jdbc.queryForList(
                        """
                        SELECT id

                        FROM workflow_runs

                        WHERE id > ?

                          AND status IN (
                              'RUNNING',
                              'CANCEL_REQUESTED'
                          )

                        ORDER BY id

                        LIMIT ?
                        """,

                        Long.class,

                        afterId,

                        limit
                )
        );
    }


    public List<Run> findVisibleRuns(
            long actorId,
            boolean administrator,
            long afterId,
            int limit
    ) {

        requirePositive(actorId);

        if (afterId < 0
                || limit < 1
                || limit > 101) {

            throw new IllegalArgumentException(
                    "Invalid workflow history pagination"
            );
        }

        return List.copyOf(

                jdbc.query(

                        "SELECT " + RUN_COLUMNS + """
                        FROM workflow_runs r

                        WHERE r.id > ?

                          AND (

                              ?

                              OR (

                                  r.requested_by = ?

                                  AND EXISTS (

                                      SELECT 1

                                      FROM workflow_run_nodes n

                                      WHERE n.run_id = r.id

                                        AND n.job_id = r.target_job_id
                                  )

                                  AND NOT EXISTS (

                                      SELECT 1

                                      FROM workflow_run_nodes n

                                      JOIN jobs j
                                        ON j.id = n.job_id

                                      WHERE n.run_id = r.id

                                        AND j.created_by <> ?
                                  )
                              )
                          )

                        ORDER BY r.id

                        LIMIT ?
                        """,

                        RUN_MAPPER,

                        afterId,

                        administrator,

                        actorId,

                        actorId,

                        limit
                )
        );
    }

    private static void requirePositive(long value) {

        if (value <= 0) {

            throw new IllegalArgumentException(
                    "Workflow identifiers must be positive"
            );
        }
    }

    private static Instant instant(
            ResultSet rs,
            String column
    ) throws SQLException {

        OffsetDateTime timestamp = rs.getObject(

                column,

                OffsetDateTime.class
        );

        return timestamp == null

                ? null

                : timestamp.toInstant();
    }
}
