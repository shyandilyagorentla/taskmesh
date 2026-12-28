package com.taskmesh.backend.audit;

import com.taskmesh.backend.entity.AuditLog;
import com.taskmesh.backend.repository.AuditLogRepository;

import org.springframework.stereotype.Service;

import org.springframework.transaction.IllegalTransactionStateException;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import java.util.Objects;

/**
 * Centralized internal audit persistence boundary.
 *
 * The caller owns the business transaction.
 *
 * Audit validation and persistence failures propagate
 * to the caller and mark the participating transaction
 * for rollback according to Spring transaction rules.
 *
 * Structural validation and metadata sanitization occur
 * before persistence within the caller's transaction.
 * This service does not authenticate actor identities
 * or authorize management operations.
 */
@Service
public class AuditWriteService {

    private final AuditLogRepository repository;

    public AuditWriteService(
            AuditLogRepository repository
    ) {

        this.repository = Objects.requireNonNull(
                repository
        );
    }

    @Transactional(propagation = Propagation.MANDATORY)
    public AuditLog append(AuditLog draft) {

        if (!TransactionSynchronizationManager
                .isActualTransactionActive()) {

            throw new IllegalTransactionStateException(
                    "Audit append requires an active transaction"
            );
        }

        if (TransactionSynchronizationManager
                .isCurrentTransactionReadOnly()) {

            throw new IllegalTransactionStateException(
                    "Audit append requires a write transaction"
            );
        }

        AuditLog prepared =
                AuditMetadataSanitizer.sanitize(draft);

        /*
         * Preserve the existing repository persistence
         * semantics and generated audit identity.
         *
         * Do not open an independent transaction,
         * suppress failures, or force unrelated flushes.
         */
        return repository.save(prepared);
    }
}
