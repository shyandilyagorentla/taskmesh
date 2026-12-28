package com.taskmesh.backend.audit;

import com.taskmesh.backend.entity.AuditLog;

import com.taskmesh.common.domain.AuditActorType;
import com.taskmesh.common.domain.AuditOutcome;
import com.taskmesh.common.execution.JsonValueSnapshot;

import jakarta.persistence.EntityManager;
import jakarta.persistence.criteria.Predicate;

import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.JdbcTemplate;

import org.springframework.security.access.AccessDeniedException;
import org.springframework.security.access.prepost.PreAuthorize;
import org.springframework.security.core.context.SecurityContextHolder;
import org.springframework.security.oauth2.server.resource.authentication.JwtAuthenticationToken;

import org.springframework.stereotype.Service;

import org.springframework.transaction.annotation.Isolation;
import org.springframework.transaction.annotation.Transactional;

import org.springframework.web.server.ResponseStatusException;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;

/**
 * Authorized, read-only audit retrieval boundary.
 *
 * Audit retrieval never mutates persisted entities.
 * The current account authorization and query share
 * a database snapshot when starting a new transaction.
 */
@Service
public class AuditLogQueryService {

    public static final int MAX_PAGE = 1000;
    public static final int MAX_SIZE = 100;
    public static final int DEFAULT_SIZE = 20;

    private static final UUID NIL_UUID =
            new UUID(0L, 0L);

    private static final Instant MIN_TIMESTAMP =
            Instant.parse("0001-01-01T00:00:00Z");

    private static final Instant MAX_TIMESTAMP =
            Instant.parse("9999-12-31T23:59:59.999999Z");

    private final EntityManager entityManager;
    private final JdbcTemplate jdbc;

    public AuditLogQueryService(
            EntityManager entityManager,
            JdbcTemplate jdbc
    ) {

        this.entityManager = entityManager;
        this.jdbc = jdbc;
    }

    /**
     * Exact-match filters are combined with AND.
     *
     * The optional occurrence interval is [from, to).
     */
    public record Filter(
            int page,
            int size,
            AuditActorType actorType,
            Long actorUserId,
            String action,
            String resourceType,
            String resourceId,
            AuditOutcome outcome,
            UUID correlationId,
            Instant from,
            Instant to
    ) {

        public Filter {

            if (page < 0
                    || page > MAX_PAGE
                    || size < 1
                    || size > MAX_SIZE

                    || actorUserId != null
                        && actorUserId <= 0

                    || NIL_UUID.equals(correlationId)) {

                throw invalidQuery();
            }

            if (actorUserId != null
                    && actorType != null
                    && actorType != AuditActorType.USER) {

                throw invalidQuery();
            }

            validateText(
                    action,
                    AuditWriteContract.MAX_ACTION
            );

            validateText(
                    resourceType,
                    AuditWriteContract.MAX_RESOURCE_TYPE
            );

            validateText(
                    resourceId,
                    AuditWriteContract.MAX_RESOURCE_ID
            );

            validateTimestamp(from);
            validateTimestamp(to);

            if (from != null
                    && to != null
                    && !from.isBefore(to)) {

                throw invalidQuery();
            }
        }
    }

    /**
     * Compact list projection.
     *
     * Database row IDs, raw user agents and IP addresses
     * are deliberately not exposed by this initial API.
     */
    public record AuditSummary(
            UUID auditId,
            AuditActorType actorType,
            Long actorUserId,
            String actorIdentifier,
            String action,
            String resourceType,
            String resourceId,
            AuditOutcome outcome,
            String description,
            UUID correlationId,
            Instant occurredAt,
            Instant createdAt
    ) {}

    public record AuditDetail(
            AuditSummary summary,
            Map<String, Object> previousState,
            Map<String, Object> newState,
            Map<String, Object> metadata,
            boolean contentOmitted
    ) {}

    public record AuditSlice(
            List<AuditSummary> content,
            int page,
            int size,
            boolean hasNext,
            boolean hasPrevious
    ) {

        public AuditSlice {
            content = List.copyOf(content);
        }
    }

    @PreAuthorize("hasRole('ADMIN')")
    @Transactional(
            readOnly = true,
            isolation = Isolation.REPEATABLE_READ,
            timeout = 5
    )
    public AuditSlice query(Filter filter) {

        requireCurrentAdministrator();

        if (filter == null) {
            throw invalidQuery();
        }

        var builder =
                entityManager.getCriteriaBuilder();

        var query =
                builder.createQuery(AuditLog.class);

        var audit = query.from(AuditLog.class);

        List<Predicate> predicates =
                new ArrayList<>();

        if (filter.actorType() != null) {

            predicates.add(
                    builder.equal(
                            audit.get("actorType"),
                            filter.actorType()
                    )
            );
        }

        if (filter.actorUserId() != null) {

            predicates.add(
                    builder.equal(
                            audit.get("actorUserId"),
                            filter.actorUserId()
                    )
            );
        }

        if (filter.action() != null) {

            predicates.add(
                    builder.equal(
                            audit.get("action"),
                            filter.action()
                    )
            );
        }

        if (filter.resourceType() != null) {

            predicates.add(
                    builder.equal(
                            audit.get("resourceType"),
                            filter.resourceType()
                    )
            );
        }

        if (filter.resourceId() != null) {

            predicates.add(
                    builder.equal(
                            audit.get("resourceId"),
                            filter.resourceId()
                    )
            );
        }

        if (filter.outcome() != null) {

            predicates.add(
                    builder.equal(
                            audit.get("outcome"),
                            filter.outcome()
                    )
            );
        }

        if (filter.correlationId() != null) {

            predicates.add(
                    builder.equal(
                            audit.get("correlationId"),
                            filter.correlationId()
                    )
            );
        }

        if (filter.from() != null) {

            predicates.add(
                    builder.greaterThanOrEqualTo(
                            audit.<Instant>get("occurredAt"),
                            filter.from()
                    )
            );
        }

        if (filter.to() != null) {

            predicates.add(
                    builder.lessThan(
                            audit.<Instant>get("occurredAt"),
                            filter.to()
                    )
            );
        }

        query.select(audit);

        query.where(
                predicates.toArray(Predicate[]::new)
        );

        query.orderBy(
                builder.desc(audit.get("occurredAt")),
                builder.desc(audit.get("id"))
        );

        int offset = Math.multiplyExact(
                filter.page(),
                filter.size()
        );

        var records = entityManager
                .createQuery(query)
                .setFirstResult(offset)
                .setMaxResults(filter.size() + 1)
                .getResultList();

        return new AuditSlice(

                records.stream()
                        .limit(filter.size())
                        .map(AuditLogQueryService::summary)
                        .toList(),

                filter.page(),
                filter.size(),

                records.size() > filter.size(),

                filter.page() > 0
        );
    }

    @PreAuthorize("hasRole('ADMIN')")
    @Transactional(
            readOnly = true,
            isolation = Isolation.REPEATABLE_READ,
            timeout = 5
    )
    public AuditDetail detail(UUID auditId) {

        requireCurrentAdministrator();

        if (auditId == null || NIL_UUID.equals(auditId)) {
            throw invalidQuery();
        }

        var builder =
                entityManager.getCriteriaBuilder();

        var query =
                builder.createQuery(AuditLog.class);

        var audit = query.from(AuditLog.class);

        query.select(audit);

        query.where(
                builder.equal(
                        audit.get("auditId"),
                        auditId
                )
        );

        var records = entityManager
                .createQuery(query)
                .setMaxResults(1)
                .getResultList();

        if (records.isEmpty()) {

            throw new ResponseStatusException(
                    HttpStatus.NOT_FOUND,
                    "Audit record not found"
            );
        }

        return detailProjection(records.getFirst());
    }

    private void requireCurrentAdministrator() {

        var authentication =
                SecurityContextHolder.getContext()
                        .getAuthentication();

        if (!(authentication
                instanceof JwtAuthenticationToken jwt)

                || !jwt.isAuthenticated()) {

            throw administratorRequired();
        }

        final long actorId;

        try {

            actorId = Long.parseLong(
                    jwt.getToken().getSubject()
            );

        } catch (NumberFormatException exception) {

            throw administratorRequired();
        }

        if (actorId <= 0) {
            throw administratorRequired();
        }

        /*
         * Read-only transaction: no row-locking query.
         * Revalidate current state in the same snapshot
         * used for audit retrieval.
         */
        boolean authorized = Boolean.TRUE.equals(
                jdbc.queryForObject(
                        """
                        SELECT EXISTS (
                            SELECT 1
                            FROM app_users
                            WHERE id = ?
                              AND role = 'ADMIN'
                              AND enabled = true
                        )
                        """,
                        Boolean.class,
                        actorId
                )
        );

        if (!authorized) {
            throw administratorRequired();
        }
    }

    private static AuditSummary summary(AuditLog audit) {

        return new AuditSummary(
                audit.getAuditId(),
                audit.getActorType(),
                audit.getActorUserId(),
                safeText(audit.getActorIdentifier()),
                safeText(audit.getAction()),
                safeText(audit.getResourceType()),
                safeText(audit.getResourceId()),
                audit.getOutcome(),
                safeText(audit.getDescription()),
                audit.getCorrelationId(),
                audit.getOccurredAt(),
                audit.getCreatedAt()
        );
    }

    private static AuditDetail detailProjection(
            AuditLog stored
    ) {

        AuditSummary summary = summary(stored);

        /*
         * The write contract rejects persisted entities.
         * Construct a temporary, unpersisted projection
         * carrying only the historical JSON content.
         *
         * Its synthetic identity is never returned
         * or persisted.
         */
        AuditLog copy = new AuditLog();

        copy.setActorType(AuditActorType.SYSTEM);
        copy.setActorIdentifier("audit-read-projection");
        copy.setAction("AUDIT_READ_PROJECTION");
        copy.setResourceType("AUDIT");
        copy.setOutcome(AuditOutcome.SUCCESS);

        try {

            copy.setPreviousState(stored.getPreviousState());
            copy.setNewState(stored.getNewState());
            copy.setMetadata(stored.getMetadata());

            AuditMetadataSanitizer.sanitize(copy);

            return new AuditDetail(

                    summary,

                    immutable(copy.getPreviousState()),

                    immutable(copy.getNewState()),

                    immutable(copy.getMetadata()),

                    false
            );

        } catch (IllegalArgumentException invalidContent) {

            /*
             * Older rows may violate the current
             * application contract or exceed output
             * limits after redaction.
             *
             * Never return unsanitized fallback content.
             */
            return new AuditDetail(
                    summary,
                    null,
                    null,
                    Map.of(),
                    true
            );
        }
    }

    private static Map<String, Object> immutable(
            Map<String, Object> source
    ) {

        return source == null
                ? null
                : JsonValueSnapshot.copyObject(source);
    }

    private static String safeText(String value) {

        return AuditMetadataSanitizer.sanitizeText(value);
    }

    private static void validateText(
            String value,
            int maximum
    ) {

        if (value == null) {
            return;
        }

        if (value.isBlank()

                || value.codePointCount(
                        0, value.length()
                ) > maximum

                || value.codePoints().anyMatch(
                        code -> Character.isISOControl(code)

                                || code >= 0xD800
                                    && code <= 0xDFFF
                )) {

            throw invalidQuery();
        }
    }

    private static void validateTimestamp(
            Instant value
    ) {

        if (value == null) {
            return;
        }

        if (value.isBefore(MIN_TIMESTAMP)

                || value.isAfter(MAX_TIMESTAMP)

                || value.getNano() % 1000 != 0) {

            throw invalidQuery();
        }
    }

    private static ResponseStatusException invalidQuery() {

        return new ResponseStatusException(
                HttpStatus.BAD_REQUEST,
                "Invalid audit query"
        );
    }

    private static AccessDeniedException
    administratorRequired() {

        return new AccessDeniedException(
                "Administrator access required"
        );
    }
}
