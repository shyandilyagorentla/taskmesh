package com.taskmesh.backend.worker;

import com.taskmesh.backend.entity.AuditLog;
import com.taskmesh.backend.audit.AuditWriteService;

import com.taskmesh.common.domain.AuditActorType;
import com.taskmesh.common.domain.AuditOutcome;
import com.taskmesh.common.domain.WorkerStatus;

import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;

import org.springframework.security.access.prepost.PreAuthorize;
import org.springframework.security.core.context.SecurityContextHolder;
import org.springframework.security.oauth2.server.resource.authentication.JwtAuthenticationToken;

import org.springframework.transaction.annotation.Isolation;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;

@Service
public class WorkerDrainService {

    private static final UUID NIL_UUID =
            new UUID(0L, 0L);

    private final JdbcTemplate jdbc;

    private final AuditWriteService auditWriter;

    public WorkerDrainService(
            JdbcTemplate jdbc,
            AuditWriteService auditWriter
    ) {

        this.jdbc = Objects.requireNonNull(jdbc);

        this.auditWriter = Objects.requireNonNull(auditWriter);
    }

    public record DrainRequest(
            UUID expectedInstanceId,
            Long expectedVersion
    ) {}

    public record WorkerState(
            long id,
            String workerId,
            UUID instanceId,
            WorkerStatus status,
            int activeJobs,
            int maxConcurrentJobs,
            long version
    ) {}


    public record WorkerInventoryItem(
            long id,
            String workerId,
            UUID instanceId,
            String workerName,
            String softwareVersion,
            WorkerStatus status,
            int activeJobs,
            int maxConcurrentJobs,
            int heartbeatIntervalSeconds,
            Instant registeredAt,
            Instant lastHeartbeatAt,
            Instant disconnectedAt,
            boolean heartbeatOverdue,
            long version
    ) {}

    public record WorkerInventoryPage(
            List<WorkerInventoryItem> content,
            int page,
            int size,
            boolean hasNext,
            boolean hasPrevious,
            Instant sampledAt
    ) {
        public WorkerInventoryPage {
            content = List.copyOf(content);
        }
    }

    /**
     * Bounded operational inventory based on durable state.
     *
     * Redis presence and durable heartbeat information
     * are deliberately not treated as interchangeable.
     */
    @PreAuthorize("hasRole('ADMIN')")
    @Transactional(
            isolation = Isolation.READ_COMMITTED,
            timeout = 5
    )
    public WorkerInventoryPage inventory(
            String workerId,
            WorkerStatus status,
            int page,
            int size
    ) {
        requireAdministrator();

        if (page < 0 || page > 1000
                || size < 1 || size > 100) {
            throw invalidRequest();
        }

        if (workerId != null) {
            validateWorkerId(workerId);
        }

        Instant sampledAt = Objects.requireNonNull(
                jdbc.queryForObject(
                        "SELECT statement_timestamp()",
                        OffsetDateTime.class
                )
        ).toInstant();

        StringBuilder sql = new StringBuilder("""
                SELECT id,
                       worker_id,
                       instance_id,
                       worker_name,
                       software_version,
                       status,
                       active_jobs,
                       max_concurrent_jobs,
                       heartbeat_interval_seconds,
                       registered_at,
                       last_heartbeat_at,
                       disconnected_at,
                       version
                FROM workers
                WHERE 1 = 1
                """);

        List<Object> parameters = new ArrayList<>();

        if (workerId != null) {
            sql.append(" AND worker_id = ?");
            parameters.add(workerId);
        }

        if (status != null) {
            sql.append(" AND status = ?");
            parameters.add(status.name());
        }

        sql.append(" ORDER BY id ASC LIMIT ? OFFSET ?");

        parameters.add(size + 1);
        parameters.add(Math.multiplyExact(page, size));

        var rows = jdbc.query(
                sql.toString(),
                (rs, row) -> {
                    WorkerStatus workerStatus =
                            WorkerStatus.valueOf(
                                    rs.getString("status")
                            );

                    int heartbeatInterval =
                            rs.getInt(
                                    "heartbeat_interval_seconds"
                            );

                    OffsetDateTime heartbeat =
                            rs.getObject(
                                    "last_heartbeat_at",
                                    OffsetDateTime.class
                            );

                    Instant lastHeartbeat = heartbeat == null
                            ? null
                            : heartbeat.toInstant();

                    boolean heartbeatExpected =
                            workerStatus == WorkerStatus.ONLINE
                            || workerStatus == WorkerStatus.BUSY
                            || workerStatus == WorkerStatus.DRAINING;

                    boolean overdue = heartbeatExpected
                            && (
                                lastHeartbeat == null
                                || lastHeartbeat.isBefore(
                                    sampledAt.minusSeconds(
                                        3L * heartbeatInterval
                                    )
                                )
                            );

                    OffsetDateTime disconnected =
                            rs.getObject(
                                    "disconnected_at",
                                    OffsetDateTime.class
                            );

                    return new WorkerInventoryItem(
                            rs.getLong("id"),
                            rs.getString("worker_id"),
                            rs.getObject("instance_id", UUID.class),
                            rs.getString("worker_name"),
                            rs.getString("software_version"),
                            workerStatus,
                            rs.getInt("active_jobs"),
                            rs.getInt("max_concurrent_jobs"),
                            heartbeatInterval,
                            rs.getObject(
                                "registered_at",
                                OffsetDateTime.class
                            ).toInstant(),
                            lastHeartbeat,
                            disconnected == null
                                ? null
                                : disconnected.toInstant(),
                            overdue,
                            rs.getLong("version")
                    );
                },
                parameters.toArray()
        );

        boolean hasNext = rows.size() > size;

        return new WorkerInventoryPage(
                rows.subList(0, Math.min(size, rows.size())),
                page,
                size,
                hasNext,
                page > 0,
                sampledAt
        );
    }

    public static final class DrainException
            extends RuntimeException {

        private final HttpStatus status;

        private final String errorCode;

        public DrainException(
                HttpStatus status,
                String errorCode,
                String message
        ) {

            super(message);

            this.status = status;

            this.errorCode = errorCode;
        }

        public HttpStatus status() {

            return status;
        }

        public String getErrorCode() {

            return errorCode;
        }
    }

    private static DrainException forbidden() {

        return new DrainException(
                HttpStatus.FORBIDDEN,
                "WORKER_DRAIN_ACCESS_DENIED",
                "Current administrator access is required"
        );
    }

    private static DrainException invalidRequest() {

        return new DrainException(
                HttpStatus.BAD_REQUEST,
                "INVALID_WORKER_DRAIN_REQUEST",
                "Invalid worker identity or expected version"
        );
    }

    private static DrainException notFound() {

        return new DrainException(
                HttpStatus.NOT_FOUND,
                "WORKER_NOT_FOUND",
                "Worker registration was not found"
        );
    }

    private static DrainException conflict(
            String code,
            String message
    ) {

        return new DrainException(
                HttpStatus.CONFLICT,
                code,
                message
        );
    }

    private long requireAdministrator() {

        var authentication =
                SecurityContextHolder
                        .getContext()
                        .getAuthentication();

        if (!(authentication instanceof
                JwtAuthenticationToken jwt)

                || !jwt.isAuthenticated()) {

            throw forbidden();
        }

        final long actorId;

        try {

            actorId = Long.parseLong(
                    jwt.getToken().getSubject()
            );

        } catch (NumberFormatException exception) {

            throw forbidden();
        }

        if (actorId <= 0) {

            throw forbidden();
        }

        /*
         * The current account is authoritative.
         *
         * FOR SHARE prevents concurrent account
         * modification until this transaction ends.
         */

        var actors = jdbc.query(
                """
                SELECT role, enabled

                FROM app_users

                WHERE id = ?

                FOR SHARE
                """,

                (rs, rowNumber) ->
                        rs.getBoolean("enabled")

                        && "ADMIN".equals(
                                rs.getString("role")
                        ),

                actorId
        );

        if (actors.size() != 1

                || !Boolean.TRUE.equals(
                        actors.getFirst()
                )) {

            throw forbidden();
        }

        return actorId;
    }

    private static void validateWorkerId(
            String workerId
    ) {

        if (workerId == null

                || !workerId.matches(
                        "[A-Za-z0-9][A-Za-z0-9._-]{0,99}"
                )) {

            throw invalidRequest();
        }
    }

    private static void validateRequest(
            DrainRequest request
    ) {

        if (request == null

                || request.expectedInstanceId() == null

                || NIL_UUID.equals(
                        request.expectedInstanceId()
                )

                || request.expectedVersion() == null

                || request.expectedVersion() < 0) {

            throw invalidRequest();
        }
    }

    private WorkerState readWorker(
            String workerId,
            boolean lock
    ) {

        String sql = """
                SELECT
                    id,
                    worker_id,
                    instance_id,
                    status,
                    active_jobs,
                    max_concurrent_jobs,
                    version

                FROM workers

                WHERE worker_id = ?
                """;

        if (lock) {

            sql += " FOR UPDATE";
        }

        var rows = jdbc.query(
                sql,

                (rs, rowNumber) -> new WorkerState(
                        rs.getLong("id"),

                        rs.getString("worker_id"),

                        rs.getObject(
                                "instance_id",
                                UUID.class
                        ),

                        WorkerStatus.valueOf(
                                rs.getString("status")
                        ),

                        rs.getInt("active_jobs"),

                        rs.getInt("max_concurrent_jobs"),

                        rs.getLong("version")
                ),

                workerId
        );

        if (rows.isEmpty()) {

            throw notFound();
        }

        if (rows.size() != 1) {

            throw new IllegalStateException(
                    "Inconsistent worker registration"
            );
        }

        return rows.getFirst();
    }

    @PreAuthorize("hasRole('ADMIN')")
    @Transactional(
            isolation = Isolation.READ_COMMITTED
    )
    public WorkerState get(String workerId) {

        long actorId = requireAdministrator();

        validateWorkerId(workerId);

        WorkerState state = readWorker(
                workerId,
                false
        );

        recordReadAudit(actorId, state);

        return state;
    }

    /**
     * Record successful administrative worker access
     * without copying worker configuration or credentials.
     */
    private void recordReadAudit(
            long actorId,
            WorkerState state
    ) {

        AuditLog audit = new AuditLog();

        audit.setActorType(AuditActorType.USER);
        audit.setActorUserId(actorId);
        audit.setActorIdentifier("user:" + actorId);

        audit.setAction("WORKER_DETAILS_ACCESSED");
        audit.setResourceType("WORKER");
        audit.setResourceId(Long.toString(state.id()));

        audit.setOutcome(AuditOutcome.SUCCESS);

        audit.setDescription(
                "Administrator accessed worker details"
        );

        audit.setMetadata(Map.of());

        auditWriter.append(audit);
    }

    @PreAuthorize("hasRole('ADMIN')")
    @Transactional(
            isolation = Isolation.READ_COMMITTED
    )
    public WorkerState drain(
            String workerId,
            DrainRequest request
    ) {

        long actorId = requireAdministrator();

        validateWorkerId(workerId);

        validateRequest(request);

        WorkerState before = readWorker(
                workerId,
                true
        );

        if (!before.instanceId().equals(
                request.expectedInstanceId()
        )) {

            throw conflict(
                    "WORKER_INSTANCE_CONFLICT",
                    "Worker instance has changed"
            );
        }

        if (before.version()
                != request.expectedVersion()) {

            throw conflict(
                    "WORKER_VERSION_CONFLICT",
                    "Worker has changed; reload before draining"
            );
        }

        /*
         * An already-draining instance with the
         * current version needs no additional mutation.
         */

        if (before.status() == WorkerStatus.DRAINING) {

            return before;
        }

        if (before.status() != WorkerStatus.ONLINE

                && before.status() != WorkerStatus.BUSY) {

            throw conflict(
                    "INVALID_WORKER_DRAIN_TRANSITION",
                    "Only online or busy workers can begin draining"
            );
        }

        /*
         * Deliberately do not modify active_jobs,
         * instance_id, attempts, leases or results.
         *
         * Existing admission SQL rejects DRAINING.
         */

        int changed = jdbc.update(
                """
                UPDATE workers

                SET status = 'DRAINING',

                    updated_at = GREATEST(
                        updated_at,
                        clock_timestamp()
                    ),

                    version = version + 1

                WHERE id = ?

                  AND instance_id = ?

                  AND version = ?

                  AND status IN ('ONLINE', 'BUSY')
                """,

                before.id(),

                before.instanceId(),

                before.version()
        );

        if (changed != 1) {

            throw conflict(
                    "WORKER_VERSION_CONFLICT",
                    "Worker changed during drain"
            );
        }

        WorkerState after = readWorker(
                workerId,
                false
        );

        if (after.status() != WorkerStatus.DRAINING

                || after.version() != before.version() + 1

                || after.activeJobs() != before.activeJobs()

                || after.maxConcurrentJobs()
                    != before.maxConcurrentJobs()

                || !after.instanceId().equals(
                        before.instanceId()
                )) {

            throw new IllegalStateException(
                    "Worker drain invariant violation"
            );
        }

        recordAudit(
                actorId,
                before,
                after
        );

        return after;
    }

    private static Map<String, Object> snapshot(
            WorkerState worker
    ) {

        return Map.of(
                "workerId", worker.workerId(),

                "instanceId",
                        worker.instanceId().toString(),

                "status", worker.status().name(),

                "activeJobs", worker.activeJobs(),

                "maxConcurrentJobs",
                        worker.maxConcurrentJobs(),

                "version", worker.version()
        );
    }

    private void recordAudit(
            long actorId,
            WorkerState before,
            WorkerState after
    ) {

        AuditLog audit = new AuditLog();

        audit.setActorType(AuditActorType.USER);

        audit.setActorUserId(actorId);

        audit.setActorIdentifier(
                "user:" + actorId
        );

        audit.setAction("WORKER_DRAINING");

        audit.setResourceType("WORKER");

        audit.setResourceId(
                Long.toString(after.id())
        );

        audit.setOutcome(AuditOutcome.SUCCESS);

        audit.setDescription(
                "Administrator requested worker drain"
        );

        audit.setPreviousState(snapshot(before));

        audit.setNewState(snapshot(after));

        audit.setMetadata(
                Map.of(
                        "workerId", after.workerId(),

                        "instanceId",
                                after.instanceId().toString(),

                        "expectedVersion",
                                before.version()
                )
        );

        auditWriter.append(audit);
    }
}
