package com.taskmesh.backend.repository;

import com.taskmesh.backend.entity.ExecutionLease;
import com.taskmesh.common.domain.LeaseStatus;

import org.springframework.data.domain.Page;
import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.stereotype.Repository;

import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

@Repository
public interface ExecutionLeaseRepository
        extends JpaRepository<ExecutionLease, Long> {

    Optional<ExecutionLease> findByLeaseId(
            UUID leaseId
    );

    Optional<ExecutionLease> findByExecutionId(
            Long executionId
    );

    Optional<ExecutionLease> findByAttemptId(
            Long attemptId
    );

    Optional<ExecutionLease>
    findByExecutionIdAndStatus(
            Long executionId,
            LeaseStatus status
    );

    Optional<ExecutionLease>
    findByExecutionIdAndWorkerIdAndWorkerInstanceIdAndFencingToken(
            Long executionId,
            Long workerId,
            UUID workerInstanceId,
            Long fencingToken
    );

    boolean existsByExecutionId(Long executionId);

    boolean existsByExecutionIdAndStatus(
            Long executionId,
            LeaseStatus status
    );

    Page<ExecutionLease> findByStatus(
            LeaseStatus status,
            Pageable pageable
    );

    Page<ExecutionLease> findByWorkerId(
            Long workerId,
            Pageable pageable
    );

    List<ExecutionLease>
    findByStatusAndExpiresAtLessThanEqualOrderByExpiresAtAscIdAsc(
            LeaseStatus status,
            Instant referenceTime,
            Pageable pageable
    );

    List<ExecutionLease>
    findByWorkerIdAndWorkerInstanceIdAndStatusOrderByIdAsc(
            Long workerId,
            UUID workerInstanceId,
            LeaseStatus status,
            Pageable pageable
    );

    @Query("""
            SELECT l
            FROM ExecutionLease l
            WHERE l.executionId = :executionId
              AND l.workerId = :workerId
              AND l.workerInstanceId = :instanceId
              AND l.fencingToken = :fencingToken
              AND l.status = :status
              AND l.acquiredAt <= :referenceTime
              AND l.expiresAt > :referenceTime
            """)
    Optional<ExecutionLease> findValidOwnedLease(
            @Param("executionId")
            Long executionId,
            @Param("workerId")
            Long workerId,
            @Param("instanceId")
            UUID instanceId,
            @Param("fencingToken")
            Long fencingToken,
            @Param("status")
            LeaseStatus status,
            @Param("referenceTime")
            Instant referenceTime
    );

    long countByStatus(LeaseStatus status);

    long countByWorkerIdAndStatus(
            Long workerId,
            LeaseStatus status
    );

    long countByStatusAndExpiresAtLessThanEqual(
            LeaseStatus status,
            Instant referenceTime
    );
}
