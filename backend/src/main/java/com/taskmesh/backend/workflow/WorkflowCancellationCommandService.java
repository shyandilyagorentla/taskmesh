package com.taskmesh.backend.workflow;

import org.springframework.jdbc.core.JdbcTemplate;

import org.springframework.security.access.prepost.PreAuthorize;
import org.springframework.security.core.context.SecurityContextHolder;
import org.springframework.security.oauth2.server.resource.authentication.JwtAuthenticationToken;

import org.springframework.stereotype.Service;

import org.springframework.transaction.annotation.Isolation;
import org.springframework.transaction.annotation.Transactional;

import java.util.Objects;
import java.util.UUID;

import static com.taskmesh.backend.workflow.WorkflowModels.*;

@Service
public class WorkflowCancellationCommandService {

    public enum Rejection {

        ACCESS_DENIED,

        VERSION_CONFLICT,

        INVALID_REQUEST
    }

    public static final class CancellationRejected
            extends RuntimeException {

        private final Rejection reason;

        public CancellationRejected(
                Rejection reason,
                String message
        ) {

            super(message);

            this.reason = Objects.requireNonNull(reason);
        }

        public Rejection reason() {

            return reason;
        }
    }

    private record Actor(
            long id,
            String role
    ) {

        boolean administrator() {

            return "ADMIN".equals(role);
        }
    }

    private final JdbcTemplate jdbc;

    private final WorkflowRepository workflows;

    private final WorkflowCancellationService cancellation;

    public WorkflowCancellationCommandService(
            JdbcTemplate jdbc,
            WorkflowRepository workflows,
            WorkflowCancellationService cancellation
    ) {

        this.jdbc = Objects.requireNonNull(jdbc);

        this.workflows = Objects.requireNonNull(workflows);

        this.cancellation =
                Objects.requireNonNull(cancellation);
    }

    @Transactional(isolation = Isolation.READ_COMMITTED)
    @PreAuthorize("hasAnyRole('ADMIN', 'OPERATOR')")
    public Run cancel(
            UUID workflowId,
            long expectedVersion
    ) {

        if (workflowId == null || expectedVersion < 0) {

            throw new CancellationRejected(
                    Rejection.INVALID_REQUEST,
                    "Invalid workflow cancellation request"
            );
        }

        requireReadCommitted();

        /*
         * Verify the authenticated actor using current
         * database state, not solely JWT authorities.
         */

        Actor actor = currentActor();

        Run discovered = workflows.findByWorkflowId(
                workflowId
        ).orElseThrow(
                WorkflowCancellationCommandService::denied
        );

        /*
         * Serialize cancellation with orchestration
         * and other cancellation requests.
         */

        Run run = workflows.lockRun(
                discovered.id()
        ).orElseThrow(
                WorkflowCancellationCommandService::denied
        );

        requireWorkflowAccess(actor, run);

        /*
         * Repeated requests are idempotent.
         *
         * Authorization is always checked first,
         * including for terminal workflows.
         */

        if (run.status().isTerminal()
                || run.status()
                    == WorkflowRunStatus.CANCEL_REQUESTED) {

            return run;
        }

        if (run.version() != expectedVersion) {

            throw new CancellationRejected(
                    Rejection.VERSION_CONFLICT,
                    "Workflow version has changed"
            );
        }

        return cancellation.requestForActor(
                run.id(),
                actor.id()
        );
    }

    private Actor currentActor() {

        var authentication =
                SecurityContextHolder.getContext()
                        .getAuthentication();

        if (!(authentication
                instanceof JwtAuthenticationToken jwt)

                || !authentication.isAuthenticated()) {

            throw denied();
        }

        final long actorId;

        try {

            actorId = Long.parseLong(
                    jwt.getToken().getSubject()
            );

        } catch (RuntimeException exception) {

            throw denied();
        }

        if (actorId <= 0) {

            throw denied();
        }

        var actors = jdbc.query(
                """
                SELECT id, role

                FROM app_users

                WHERE id = ?

                  AND enabled = true

                  AND role IN ('ADMIN', 'OPERATOR')

                FOR SHARE
                """,

                (rs, rowNum) -> new Actor(
                        rs.getLong("id"),
                        rs.getString("role")
                ),

                actorId
        );

        if (actors.size() != 1) {

            throw denied();
        }

        return actors.getFirst();
    }

    private void requireWorkflowAccess(
            Actor actor,
            Run run
    ) {

        if (actor.administrator()) {

            return;
        }

        if (run.requestedBy() != actor.id()) {

            throw denied();
        }

        /*
         * Recheck ownership of every snapshotted job.
         *
         * Ownership of the target alone is insufficient.
         */

        var jobIds = workflows.findNodes(
                run.id()
        ).stream()
                .map(Node::jobId)
                .sorted()
                .toList();

        if (!jobIds.contains(run.targetJobId())) {

            throw new IllegalStateException(
                    "Workflow target node unavailable"
            );
        }

        for (long jobId : jobIds) {

            var owners = jdbc.query(
                    """
                    SELECT created_by

                    FROM jobs

                    WHERE id = ?

                    FOR SHARE
                    """,

                    (rs, rowNum) ->
                            rs.getLong("created_by"),

                    jobId
            );

            if (owners.size() != 1

                    || owners.getFirst() != actor.id()) {

                throw denied();
            }
        }
    }

    private static CancellationRejected denied() {

        return new CancellationRejected(
                Rejection.ACCESS_DENIED,
                "Workflow unavailable or access denied"
        );
    }

    private void requireReadCommitted() {

        String isolation = jdbc.queryForObject(
                "SHOW transaction_isolation",
                String.class
        );

        if (!"read committed".equals(isolation)) {

            throw new IllegalStateException(
                    "Workflow cancellation command requires READ COMMITTED"
            );
        }
    }
}
