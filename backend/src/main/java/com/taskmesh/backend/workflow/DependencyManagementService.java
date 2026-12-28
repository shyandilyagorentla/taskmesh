package com.taskmesh.backend.workflow;

import com.taskmesh.common.domain.DependencyType;
import com.taskmesh.common.domain.AuditActorType;
import com.taskmesh.common.domain.AuditOutcome;

import com.taskmesh.backend.entity.AuditLog;
import com.taskmesh.backend.audit.AuditWriteService;

import java.util.Map;
import jakarta.persistence.EntityManager;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;

import org.springframework.security.access.AccessDeniedException;
import org.springframework.security.access.prepost.PreAuthorize;
import org.springframework.security.core.context.SecurityContextHolder;
import org.springframework.security.oauth2.server.resource.authentication.JwtAuthenticationToken;

import org.springframework.stereotype.Service;

import org.springframework.transaction.annotation.Isolation;
import org.springframework.transaction.annotation.Transactional;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;

@Service
public class DependencyManagementService {

    public static final class DuplicateDependencyException
            extends IllegalArgumentException {

        public DuplicateDependencyException() {

            super("Dependency relationship already exists");
        }
    }

    public static final class VersionConflictException
            extends IllegalStateException {

        public VersionConflictException() {

            super("Dependency version conflict");
        }
    }

    public record DependencyPage(
            List<Dependency> items,
            Long nextCursor
    ) {}

    public record Dependency(
            long id,
            long jobId,
            long dependsOnJobId,
            DependencyType dependencyType,
            boolean enabled,
            long createdBy,
            long version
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

    private static final String COLUMNS = """
            id,
            job_id,
            depends_on_job_id,
            dependency_type,
            enabled,
            created_by,
            version
            """;

    private static final RowMapper<Dependency> MAPPER =
            (rs, rowNum) -> new Dependency(
                    rs.getLong("id"),
                    rs.getLong("job_id"),
                    rs.getLong("depends_on_job_id"),
                    DependencyType.valueOf(
                            rs.getString("dependency_type")
                    ),
                    rs.getBoolean("enabled"),
                    rs.getLong("created_by"),
                    rs.getLong("version")
            );

    private final JdbcTemplate jdbc;

    private final AuditWriteService auditWriter;

    private final EntityManager entityManager;

    public DependencyManagementService(
            JdbcTemplate jdbc,
            AuditWriteService auditWriter,
            EntityManager entityManager
    ) {

        this.jdbc = Objects.requireNonNull(jdbc);

        this.auditWriter = Objects.requireNonNull(auditWriter);

        this.entityManager =
                Objects.requireNonNull(entityManager);
    }

    @Transactional(isolation = Isolation.READ_COMMITTED)
    @PreAuthorize("hasAnyRole('ADMIN', 'OPERATOR')")
    public Dependency create(
            long jobId,
            long dependsOnJobId,
            DependencyType dependencyType,
            boolean enabled
    ) {

        var candidate =
                new DependencyGraphValidator.Edge(
                        jobId,
                        dependsOnJobId,
                        dependencyType,
                        enabled
                );

        lockGraph();

        Actor actor = currentActor();

        requireEndpointAccess(
                actor,
                candidate
        );

        Boolean duplicate = jdbc.queryForObject(
                """
                SELECT EXISTS (
                    SELECT 1
                    FROM job_dependencies
                    WHERE job_id = ?
                      AND depends_on_job_id = ?
                )
                """,
                Boolean.class,
                jobId,
                dependsOnJobId
        );

        if (Boolean.TRUE.equals(duplicate)) {

            throw new DuplicateDependencyException();
        }

        validateGraph(candidate, 0L);

        Dependency created = Objects.requireNonNull(
                jdbc.queryForObject(
                        """
                        INSERT INTO job_dependencies (
                            job_id,
                            depends_on_job_id,
                            dependency_type,
                            enabled,
                            created_by
                        )
                        VALUES (?, ?, ?, ?, ?)
                        RETURNING
                        """ + COLUMNS,
                        MAPPER,
                        jobId,
                        dependsOnJobId,
                        dependencyType.name(),
                        enabled,
                        actor.id()
                )
        );

        recordAudit(
                actor,
                "DEPENDENCY_CREATED",
                null,
                created
        );

        return created;
    }

    @Transactional(isolation = Isolation.READ_COMMITTED)
    @PreAuthorize("hasAnyRole('ADMIN', 'OPERATOR')")
    public Dependency update(
            long dependencyId,
            long expectedVersion,
            DependencyType dependencyType,
            boolean enabled
    ) {

        if (dependencyId <= 0

                || expectedVersion < 0

                || dependencyType == null) {

            throw new IllegalArgumentException(
                    "Invalid dependency update"
            );
        }

        lockGraph();

        Actor actor = currentActor();

        List<Dependency> matches = jdbc.query(
                "SELECT " + COLUMNS + """
                FROM job_dependencies
                WHERE id = ?
                FOR UPDATE
                """,
                MAPPER,
                dependencyId
        );

        if (matches.isEmpty()) {

            throw new AccessDeniedException(
                    "Dependency unavailable"
            );
        }

        Dependency current = matches.getFirst();

        var candidate =
                new DependencyGraphValidator.Edge(
                        current.jobId(),
                        current.dependsOnJobId(),
                        dependencyType,
                        enabled
                );

        requireEndpointAccess(
                actor,
                candidate
        );

        if (current.version() != expectedVersion) {

            throw new VersionConflictException();
        }

        validateGraph(
                candidate,
                current.id()
        );

        if (current.dependencyType() == dependencyType

                && current.enabled() == enabled) {

            return current;
        }

        List<Dependency> updated = jdbc.query(
                """
                UPDATE job_dependencies

                SET dependency_type = ?,

                    enabled = ?,

                    updated_at = clock_timestamp(),

                    version = version + 1

                WHERE id = ?

                  AND version = ?

                RETURNING
                """ + COLUMNS,
                MAPPER,
                dependencyType.name(),
                enabled,
                dependencyId,
                expectedVersion
        );

        if (updated.size() != 1) {

            throw new VersionConflictException();
        }

        Dependency result = updated.getFirst();

        recordAudit(
                actor,
                "DEPENDENCY_UPDATED",
                current,
                result
        );

        return result;
    }


    @Transactional(isolation = Isolation.READ_COMMITTED)
    @PreAuthorize("hasAnyRole('ADMIN', 'OPERATOR', 'VIEWER')")
    public Dependency get(long dependencyId) {

        if (dependencyId <= 0) {

            throw new IllegalArgumentException(
                    "Invalid dependency ID"
            );
        }

        Actor actor = currentActor(false);

        List<Dependency> matches = jdbc.query(
                "SELECT " + COLUMNS + """
                FROM job_dependencies
                WHERE id = ?
                """,
                MAPPER,
                dependencyId
        );

        if (matches.isEmpty()) {

            throw new AccessDeniedException(
                    "Dependency unavailable"
            );
        }

        Dependency result = matches.getFirst();

        // Existing archived relationships remain
        // readable by authorized actors.

        requireEndpointAccess(
                actor,

                new DependencyGraphValidator.Edge(
                        result.jobId(),
                        result.dependsOnJobId(),
                        result.dependencyType(),
                        false
                )
        );

        return result;
    }

    @Transactional(isolation = Isolation.READ_COMMITTED)
    @PreAuthorize("hasAnyRole('ADMIN', 'OPERATOR', 'VIEWER')")
    public DependencyPage listForJob(
            long jobId,
            long afterId,
            int limit
    ) {

        if (jobId <= 0
                || afterId < 0
                || limit < 1
                || limit > 100) {

            throw new IllegalArgumentException(
                    "Invalid dependency pagination"
            );
        }

        Actor actor = currentActor(false);

        List<Long> owners = jdbc.query(
                """
                SELECT created_by
                FROM jobs
                WHERE id = ?
                FOR SHARE
                """,
                (rs, rowNum) -> rs.getLong(1),
                jobId
        );

        boolean administrator =
                "ADMIN".equals(actor.role());

        if (owners.isEmpty()

                || (!administrator

                    && owners.getFirst() != actor.id())) {

            throw new AccessDeniedException(
                    "Dependency endpoint unavailable"
            );
        }

        List<Dependency> rows = jdbc.query(
                """
                SELECT
                    d.id,
                    d.job_id,
                    d.depends_on_job_id,
                    d.dependency_type,
                    d.enabled,
                    d.created_by,
                    d.version

                FROM job_dependencies d

                JOIN jobs p
                    ON p.id = d.depends_on_job_id

                WHERE d.job_id = ?

                  AND d.id > ?

                  AND (? OR p.created_by = ?)

                ORDER BY d.id

                LIMIT ?
                """,
                MAPPER,
                jobId,
                afterId,
                administrator,
                actor.id(),
                limit + 1
        );

        boolean hasMore = rows.size() > limit;

        List<Dependency> items = List.copyOf(
                rows.subList(
                        0,
                        Math.min(rows.size(), limit)
                )
        );

        Long nextCursor = hasMore
                ? items.getLast().id()
                : null;

        return new DependencyPage(
                items,
                nextCursor
        );
    }

    private static Map<String, Object> snapshot(
            Dependency dependency
    ) {

        if (dependency == null) {

            return null;
        }

        return Map.of(
                "id", dependency.id(),
                "jobId", dependency.jobId(),
                "dependsOnJobId", dependency.dependsOnJobId(),
                "dependencyType", dependency.dependencyType().name(),
                "enabled", dependency.enabled(),
                "createdBy", dependency.createdBy(),
                "version", dependency.version()
        );
    }

    private void recordAudit(
            Actor actor,
            String action,
            Dependency previous,
            Dependency current
    ) {

        AuditLog audit = new AuditLog();

        audit.setActorType(AuditActorType.USER);

        audit.setActorUserId(actor.id());

        audit.setActorIdentifier(
                "user:" + actor.id()
        );

        audit.setAction(action);

        audit.setResourceType("DEPENDENCY");

        audit.setResourceId(
                Long.toString(current.id())
        );

        audit.setOutcome(AuditOutcome.SUCCESS);

        audit.setDescription(
                "Dependency configuration operation completed"
        );

        audit.setPreviousState(snapshot(previous));

        audit.setNewState(snapshot(current));

        audit.setMetadata(Map.of());

        auditWriter.append(audit);

        entityManager.flush();
    }

    private void lockGraph() {

        String isolation = jdbc.queryForObject(
                "SHOW transaction_isolation",
                String.class
        );

        if (!"read committed".equals(isolation)) {

            throw new IllegalStateException(
                    "Dependency mutation requires READ COMMITTED"
            );
        }

        /*
         * Serialize graph mutations before reading
         * the current dependency graph.
         *
         * The lock remains held until the enclosing
         * transaction commits or rolls back.
         */

        jdbc.execute(
                """
                LOCK TABLE job_dependencies
                IN SHARE ROW EXCLUSIVE MODE
                """
        );
    }

    private Actor currentActor() {

        return currentActor(true);
    }

    private Actor currentActor(boolean write) {

        var authentication =
                SecurityContextHolder
                        .getContext()
                        .getAuthentication();

        if (!(authentication
                instanceof JwtAuthenticationToken jwt)

                || !jwt.isAuthenticated()) {

            throw new AccessDeniedException(
                    "Dependency access denied"
            );
        }

        final long actorId;

        try {

            actorId = Long.parseLong(
                    jwt.getToken().getSubject()
            );

        } catch (NumberFormatException exception) {

            throw new AccessDeniedException(
                    "Dependency access denied"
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
                    "Dependency access denied"
            );
        }

        Actor actor = actors.getFirst();

        if (!"ADMIN".equals(actor.role())

                && !"OPERATOR".equals(actor.role())

                && (write || !"VIEWER".equals(actor.role()))) {

            throw new AccessDeniedException(
                    "Dependency access denied"
            );
        }

        return actor;
    }

    private void requireEndpointAccess(
            Actor actor,
            DependencyGraphValidator.Edge candidate
    ) {

        List<JobEndpoint> endpoints = jdbc.query(
                """
                SELECT id, created_by, status

                FROM jobs

                WHERE id IN (?, ?)

                ORDER BY id

                FOR SHARE
                """,

                (rs, rowNum) -> new JobEndpoint(
                        rs.getLong("id"),
                        rs.getLong("created_by"),
                        rs.getString("status")
                ),

                candidate.jobId(),
                candidate.dependsOnJobId()
        );

        if (endpoints.size() != 2) {

            throw new AccessDeniedException(
                    "Dependency endpoint unavailable"
            );
        }

        for (JobEndpoint endpoint : endpoints) {

            if (!"ADMIN".equals(actor.role())

                    && endpoint.ownerId() != actor.id()) {

                throw new AccessDeniedException(
                        "Dependency endpoint unavailable"
                );
            }

            if (candidate.enabled()

                    && "ARCHIVED".equals(
                            endpoint.status()
                    )) {

                throw new IllegalArgumentException(
                        "Cannot enable dependency "
                                + "with archived job"
                );
            }
        }
    }

    private void validateGraph(
            DependencyGraphValidator.Edge candidate,
            long excludedDependencyId
    ) {

        List<DependencyGraphValidator.Edge> edges =
                new ArrayList<>(
                        jdbc.query(
                                """
                                SELECT

                                    job_id,

                                    depends_on_job_id,

                                    dependency_type

                                FROM job_dependencies

                                WHERE enabled = true

                                  AND id <> ?
                                """,

                                (rs, rowNum) ->
                                        new DependencyGraphValidator.Edge(
                                                rs.getLong("job_id"),

                                                rs.getLong(
                                                        "depends_on_job_id"
                                                ),

                                                DependencyType.valueOf(
                                                        rs.getString(
                                                                "dependency_type"
                                                        )
                                                ),

                                                true
                                        ),

                                excludedDependencyId
                        )
                );

        edges.add(candidate);

        Set<Long> jobIds = new HashSet<>();

        for (var edge : edges) {

            jobIds.add(edge.jobId());

            jobIds.add(edge.dependsOnJobId());
        }

        try {

            DependencyGraphValidator.topologicalOrder(
                    jobIds,
                    edges
            );

        } catch (IllegalArgumentException exception) {

            // Do not disclose unrelated graph node IDs
            // to the requesting operator.

            throw new IllegalArgumentException(
                    "Dependency graph would contain a cycle",
                    exception
            );
        }
    }
}
