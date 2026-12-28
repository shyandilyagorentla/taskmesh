package com.taskmesh.backend.security;

import com.taskmesh.backend.audit.AuditWriteService;
import com.taskmesh.backend.entity.AuditLog;

import com.taskmesh.common.domain.AuditActorType;
import com.taskmesh.common.domain.AuditOutcome;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.Map;

@Service
public class PrivilegedDenialAuditService {

    public enum Operation {

        AUDIT_LIST,
        AUDIT_DETAILS,

        ACCOUNT_LIST,
        ACCOUNT_DETAILS,
        ACCOUNT_ACCESS_UPDATE,

        WORKER_DETAILS,
        WORKER_DRAIN,

        JOB_CREATE,
        JOB_UPDATE,
        JOB_ACTIVATE,
        JOB_PAUSE,
        JOB_RESUME,
        JOB_ARCHIVE,

        EXECUTION_CREATE,
        EXECUTION_CANCEL,
        EXECUTION_RETRY,
        EXECUTION_BATCH_CANCEL,

        DEAD_LETTER_REPLAY,

        SCHEDULE_CREATE,
        SCHEDULE_UPDATE,
        SCHEDULE_PAUSE,
        SCHEDULE_RESUME,
        SCHEDULE_CANCEL,

        DEPENDENCY_CREATE,
        DEPENDENCY_UPDATE,

        WORKFLOW_CREATE,
        WORKFLOW_CANCEL
    }

    private final AuditWriteService auditWriter;

    private final JdbcTemplate jdbc;

    public PrivilegedDenialAuditService(
            AuditWriteService auditWriter,
            JdbcTemplate jdbc
    ) {

        this.auditWriter = auditWriter;
        this.jdbc = jdbc;
    }

    /**
     * Called after the protected HTTP operation returns.
     *
     * A normal HTTP request has no enclosing business
     * transaction at this boundary.
     *
     * If an embedding caller owns a transaction, join it
     * rather than suspend its locks and uncommitted actors.
     */
    @Transactional(timeout = 3)
    public void recordDenied(
            long actorId,
            Operation operation
    ) {

        if (actorId <= 0 || operation == null) {

            throw new IllegalArgumentException(
                    "Invalid privileged denial audit"
            );
        }

        /*
         * Never attribute a denial to an unknown account.
         * Disabled accounts may still be relevant historical
         * actors when a stale authorization is rejected.
         */
        boolean exists = Boolean.TRUE.equals(
                jdbc.queryForObject(
                        """
                        SELECT EXISTS (
                            SELECT 1
                            FROM app_users
                            WHERE id = ?
                        )
                        """,
                        Boolean.class,
                        actorId
                )
        );

        if (!exists) {

            return;
        }

        AuditLog audit = new AuditLog();

        audit.setActorType(AuditActorType.USER);
        audit.setActorUserId(actorId);
        audit.setActorIdentifier("user:" + actorId);

        audit.setAction("PRIVILEGED_ACCESS_DENIED");

        audit.setResourceType("PRIVILEGED_API");

        audit.setOutcome(AuditOutcome.DENIED);

        audit.setDescription(
                "Authenticated privileged operation denied"
        );

        /*
         * Operation is an application-owned enum.
         * No request-controlled paths, IDs, headers,
         * bodies or exception details are retained.
         */
        audit.setMetadata(
                Map.of(
                        "operation", operation.name(),
                        "httpStatus", 403
                )
        );

        auditWriter.append(audit);
    }
}
