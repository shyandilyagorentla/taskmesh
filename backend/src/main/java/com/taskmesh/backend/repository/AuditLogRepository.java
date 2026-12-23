package com.taskmesh.backend.repository;

import com.taskmesh.backend.entity.AuditLog;
import com.taskmesh.common.domain.AuditActorType;
import com.taskmesh.common.domain.AuditOutcome;

import org.springframework.data.domain.Page;
import org.springframework.data.domain.Pageable;
import org.springframework.data.repository.Repository;

import java.time.Instant;
import java.util.Optional;
import java.util.UUID;

public interface AuditLogRepository
        extends Repository<AuditLog, Long> {

    <S extends AuditLog> S save(S entity);

    Optional<AuditLog> findById(Long id);

    Optional<AuditLog> findByAuditId(UUID auditId);

    Page<AuditLog> findAll(Pageable pageable);

    Page<AuditLog>
    findByActorUserIdOrderByOccurredAtDescIdDesc(
            Long actorUserId,
            Pageable pageable
    );

    Page<AuditLog> findByActorType(
            AuditActorType actorType,
            Pageable pageable
    );

    Page<AuditLog> findByActorIdentifier(
            String actorIdentifier,
            Pageable pageable
    );

    Page<AuditLog> findByAction(
            String action,
            Pageable pageable
    );

    Page<AuditLog> findByResourceType(
            String resourceType,
            Pageable pageable
    );

    Page<AuditLog>
    findByResourceTypeAndResourceIdOrderByOccurredAtDescIdDesc(
            String resourceType,
            String resourceId,
            Pageable pageable
    );

    Page<AuditLog> findByOutcome(
            AuditOutcome outcome,
            Pageable pageable
    );

    Page<AuditLog> findByActionAndOutcome(
            String action,
            AuditOutcome outcome,
            Pageable pageable
    );

    Page<AuditLog> findByCorrelationId(
            UUID correlationId,
            Pageable pageable
    );

    Page<AuditLog> findByOccurredAtBetween(
            Instant from,
            Instant to,
            Pageable pageable
    );

    long count();

    long countByActorUserId(Long actorUserId);

    long countByActorType(AuditActorType actorType);

    long countByAction(String action);

    long countByOutcome(AuditOutcome outcome);

    long countByOutcomeAndOccurredAtBetween(
            AuditOutcome outcome,
            Instant from,
            Instant to
    );
}
