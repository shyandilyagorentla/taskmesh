package com.taskmesh.backend.repository;

import com.taskmesh.backend.entity.ExecutionAttempt;
import com.taskmesh.common.domain.AttemptStatus;

import org.springframework.data.domain.Page;
import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.stereotype.Repository;

import java.time.Instant;
import java.util.Collection;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

@Repository
public interface ExecutionAttemptRepository
        extends JpaRepository<ExecutionAttempt, Long> {

    Optional<ExecutionAttempt> findByAttemptId(
            UUID attemptId
    );

    Optional<ExecutionAttempt>
    findByExecutionIdAndAttemptNumber(
            Long executionId,
            Integer attemptNumber
    );

    Optional<ExecutionAttempt>
    findByExecutionIdAndFencingToken(
            Long executionId,
            Long fencingToken
    );

    Optional<ExecutionAttempt>
    findFirstByExecutionIdOrderByAttemptNumberDesc(
            Long executionId
    );

    List<ExecutionAttempt>
    findByExecutionIdAndStatus(
            Long executionId,
            AttemptStatus status
    );

    boolean existsByAttemptId(UUID attemptId);

    boolean existsByExecutionIdAndStatus(
            Long executionId,
            AttemptStatus status
    );

    List<ExecutionAttempt>
    findByExecutionIdOrderByAttemptNumberAsc(
            Long executionId
    );

    Page<ExecutionAttempt> findByExecutionId(
            Long executionId,
            Pageable pageable
    );

    Page<ExecutionAttempt> findByWorkerId(
            Long workerId,
            Pageable pageable
    );

    Page<ExecutionAttempt> findByWorkerInstanceId(
            UUID workerInstanceId,
            Pageable pageable
    );

    Page<ExecutionAttempt> findByStatus(
            AttemptStatus status,
            Pageable pageable
    );

    Page<ExecutionAttempt> findByWorkerIdAndStatus(
            Long workerId,
            AttemptStatus status,
            Pageable pageable
    );

    List<ExecutionAttempt>
    findByWorkerIdAndWorkerInstanceIdAndStatusOrderByStartedAtAscIdAsc(
            Long workerId,
            UUID workerInstanceId,
            AttemptStatus status,
            Pageable pageable
    );

    List<ExecutionAttempt>
    findByStatusAndStartedAtBeforeOrderByStartedAtAscIdAsc(
            AttemptStatus status,
            Instant threshold,
            Pageable pageable
    );

    long countByExecutionId(Long executionId);

    long countByWorkerId(Long workerId);

    long countByStatus(AttemptStatus status);

    long countByStatusIn(
            Collection<AttemptStatus> statuses
    );

    long countByExecutionIdAndStatus(
            Long executionId,
            AttemptStatus status
    );

    long countByWorkerIdAndStatus(
            Long workerId,
            AttemptStatus status
    );
}
