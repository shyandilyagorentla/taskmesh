package com.taskmesh.backend.repository;

import com.taskmesh.backend.entity.ExecutionLog;
import com.taskmesh.common.domain.LogLevel;

import org.springframework.data.domain.Page;
import org.springframework.data.domain.Pageable;
import org.springframework.data.repository.Repository;

import java.time.Instant;
import java.util.Collection;
import java.util.Optional;
import java.util.UUID;

public interface ExecutionLogRepository
        extends Repository<ExecutionLog, Long> {

    <S extends ExecutionLog> S save(S entity);

    Optional<ExecutionLog> findById(Long id);

    Optional<ExecutionLog> findByLogId(UUID logId);

    Page<ExecutionLog> findAll(Pageable pageable);

    Page<ExecutionLog>
    findByExecutionIdOrderByLoggedAtAscIdAsc(
            Long executionId,
            Pageable pageable
    );

    Page<ExecutionLog>
    findByAttemptIdOrderByLoggedAtAscIdAsc(
            Long attemptId,
            Pageable pageable
    );

    Page<ExecutionLog> findByLogLevel(
            LogLevel logLevel,
            Pageable pageable
    );

    Page<ExecutionLog>
    findByExecutionIdAndLogLevel(
            Long executionId,
            LogLevel logLevel,
            Pageable pageable
    );

    Page<ExecutionLog>
    findByExecutionIdAndLogLevelIn(
            Long executionId,
            Collection<LogLevel> logLevels,
            Pageable pageable
    );

    Page<ExecutionLog>
    findByExecutionIdAndMessageContainingIgnoreCase(
            Long executionId,
            String message,
            Pageable pageable
    );

    Page<ExecutionLog> findBySource(
            String source,
            Pageable pageable
    );

    Page<ExecutionLog> findByCorrelationId(
            UUID correlationId,
            Pageable pageable
    );

    Page<ExecutionLog> findByLoggedAtBetween(
            Instant from,
            Instant to,
            Pageable pageable
    );

    long count();

    long countByExecutionId(Long executionId);

    long countByAttemptId(Long attemptId);

    long countByLogLevel(LogLevel logLevel);

    long countByExecutionIdAndLogLevel(
            Long executionId,
            LogLevel logLevel
    );
}
