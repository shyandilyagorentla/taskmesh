package com.taskmesh.backend.audit;

import com.taskmesh.backend.entity.AuditLog;
import com.taskmesh.common.domain.AuditActorType;
import com.taskmesh.common.domain.AuditOutcome;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.security.access.AccessDeniedException;
import org.springframework.security.access.prepost.PreAuthorize;
import org.springframework.security.core.context.SecurityContextHolder;
import org.springframework.security.oauth2.server.resource.authentication.JwtAuthenticationToken;

import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Isolation;
import org.springframework.transaction.annotation.Transactional;

import java.util.Map;
import java.util.UUID;

/**
 * Records administrative access after audit retrieval
 * completes, but before its HTTP response is returned.
 *
 * No query filters or returned audit documents are copied.
 */
@Service
public class AuditHistoryAccessService {

    private final AuditWriteService auditWriter;
    private final JdbcTemplate jdbc;

    public AuditHistoryAccessService(
            AuditWriteService auditWriter,
            JdbcTemplate jdbc
    ) {
        this.auditWriter = auditWriter;
        this.jdbc = jdbc;
    }

    @PreAuthorize("hasRole('ADMIN')")
    @Transactional(
            isolation = Isolation.READ_COMMITTED,
            timeout = 5
    )
    public void recordAccess(
            UUID auditId,
            int returnedCount
    ) {

        if (returnedCount < 0
                || returnedCount > AuditLogQueryService.MAX_SIZE
                || auditId != null && returnedCount != 1
                || new UUID(0L, 0L).equals(auditId)) {

            throw new IllegalArgumentException(
                    "Invalid audit history access"
            );
        }

        long actorId = requireCurrentAdministrator();

        AuditLog audit = new AuditLog();

        audit.setActorType(AuditActorType.USER);
        audit.setActorUserId(actorId);
        audit.setActorIdentifier("user:" + actorId);

        audit.setResourceType("AUDIT");
        audit.setOutcome(AuditOutcome.SUCCESS);

        if (auditId == null) {

            audit.setAction("AUDIT_LIST_ACCESSED");

            audit.setDescription(
                    "Administrator accessed audit history"
            );

        } else {

            audit.setAction("AUDIT_DETAILS_ACCESSED");
            audit.setResourceId(auditId.toString());

            audit.setDescription(
                    "Administrator accessed audit details"
            );
        }

        audit.setMetadata(
                Map.of("returnedCount", returnedCount)
        );

        auditWriter.append(audit);
    }

    private long requireCurrentAdministrator() {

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
        } catch (NumberFormatException failure) {
            throw administratorRequired();
        }

        if (actorId <= 0) {
            throw administratorRequired();
        }

        var authorized = jdbc.queryForList(
                """
                SELECT id
                FROM app_users
                WHERE id = ?
                  AND role = 'ADMIN'
                  AND enabled = true
                FOR SHARE
                """,
                Long.class,
                actorId
        );

        if (authorized.size() != 1) {
            throw administratorRequired();
        }

        return actorId;
    }

    private static AccessDeniedException administratorRequired() {

        return new AccessDeniedException(
                "Administrator access required"
        );
    }
}
