package com.taskmesh.backend.security;

import com.taskmesh.backend.entity.AuditLog;
import com.taskmesh.backend.repository.AuditLogRepository;

import com.taskmesh.common.domain.AuditActorType;
import com.taskmesh.common.domain.AuditOutcome;

import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.net.InetAddress;
import java.net.UnknownHostException;
import java.util.Map;

@Service
public class SecurityAuditService {

    private final AuditLogRepository auditRepository;

    public SecurityAuditService(
            AuditLogRepository auditRepository
    ) {
        this.auditRepository = auditRepository;
    }

    @Transactional
    public void recordAuthentication(
            String action,
            Long userId,
            int httpStatus,
            String remoteAddress
    ) {

        AuditLog audit = new AuditLog();

        audit.setActorType(
                userId == null
                        ? AuditActorType.ANONYMOUS
                        : AuditActorType.USER
        );

        audit.setActorUserId(userId);

        audit.setActorIdentifier(
                userId == null
                        ? "anonymous"
                        : "user:" + userId
        );

        audit.setAction(action);
        audit.setResourceType("AUTHENTICATION");

        if (userId != null) {
            audit.setResourceId(userId.toString());
        }

        AuditOutcome outcome;

        if (httpStatus >= 200 && httpStatus < 300) {

            outcome = AuditOutcome.SUCCESS;

        } else if (httpStatus == 401
                || httpStatus == 403
                || httpStatus == 429) {

            outcome = AuditOutcome.DENIED;

        } else {

            outcome = AuditOutcome.FAILURE;
        }

        audit.setOutcome(outcome);

        audit.setDescription(
                action + " completed with HTTP " + httpStatus
        );

        audit.setMetadata(
                Map.of("httpStatus", httpStatus)
        );

        audit.setIpAddress(
                parseAddress(remoteAddress)
        );

        auditRepository.save(audit);
    }

    @Transactional
    public void recordAccessChange(
            Long actorId,
            Long targetId,
            Map<String, Object> previousState,
            Map<String, Object> newState
    ) {

        AuditLog audit = new AuditLog();

        audit.setActorType(AuditActorType.USER);
        audit.setActorUserId(actorId);
        audit.setActorIdentifier("user:" + actorId);

        audit.setAction("USER_ACCESS_UPDATED");
        audit.setResourceType("USER");
        audit.setResourceId(targetId.toString());

        audit.setOutcome(AuditOutcome.SUCCESS);

        audit.setDescription(
                "Administrator updated account access"
        );

        audit.setPreviousState(previousState);
        audit.setNewState(newState);

        audit.setMetadata(Map.of());

        auditRepository.save(audit);
    }

    private static InetAddress parseAddress(
            String address
    ) {

        if (address == null || address.isBlank()) {
            return null;
        }

        boolean ipv4 =
                address.contains(".")
                && address.matches("[0-9.]+");

        boolean ipv6 =
                address.contains(":")
                && address.matches("[0-9a-fA-F:.]+");

        if (!ipv4 && !ipv6) {
            return null;
        }

        try {

            return InetAddress.getByName(address);

        } catch (UnknownHostException exception) {

            return null;
        }
    }
}
