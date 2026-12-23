package com.taskmesh.backend.repository;

import com.taskmesh.backend.entity.JobExecution;
import com.taskmesh.common.domain.ExecutionStatus;
import com.taskmesh.common.domain.JobPriority;
import com.taskmesh.common.domain.JobType;
import com.taskmesh.common.domain.TriggerType;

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
public interface JobExecutionRepository
        extends JpaRepository<JobExecution, Long> {

    Optional<JobExecution> findByExecutionId(
            UUID executionId
    );

    Optional<JobExecution> findByIdAndJobId(
            Long id,
            Long jobId
    );

    boolean existsByExecutionId(UUID executionId);

    Optional<JobExecution> findByScheduleIdAndScheduledAt(
            Long scheduleId,
            Instant scheduledAt
    );

    boolean existsByScheduleIdAndScheduledAt(
            Long scheduleId,
            Instant scheduledAt
    );

    Page<JobExecution> findByJobId(
            Long jobId,
            Pageable pageable
    );

    Page<JobExecution> findByScheduleId(
            Long scheduleId,
            Pageable pageable
    );

    Page<JobExecution> findByTriggeredBy(
            Long triggeredBy,
            Pageable pageable
    );

    Page<JobExecution> findByStatus(
            ExecutionStatus status,
            Pageable pageable
    );

    Page<JobExecution> findByStatusIn(
            Collection<ExecutionStatus> statuses,
            Pageable pageable
    );

    Page<JobExecution> findByJobType(
            JobType jobType,
            Pageable pageable
    );

    Page<JobExecution> findByPriority(
            JobPriority priority,
            Pageable pageable
    );

    Page<JobExecution> findByTriggerType(
            TriggerType triggerType,
            Pageable pageable
    );

    Page<JobExecution> findByJobIdAndStatus(
            Long jobId,
            ExecutionStatus status,
            Pageable pageable
    );

    Page<JobExecution> findByCreatedAtBetween(
            Instant from,
            Instant to,
            Pageable pageable
    );

    List<JobExecution>
    findByStatusAndAvailableAtLessThanEqualOrderByAvailableAtAscIdAsc(
            ExecutionStatus status,
            Instant referenceTime,
            Pageable pageable
    );

    List<JobExecution>
    findByStatusAndAvailableAtLessThanEqualOrderByPriorityWeightDescAvailableAtAscIdAsc(
            ExecutionStatus status,
            Instant referenceTime,
            Pageable pageable
    );

    List<JobExecution>
    findByStatusAndNextRetryAtLessThanEqualOrderByNextRetryAtAscIdAsc(
            ExecutionStatus status,
            Instant referenceTime,
            Pageable pageable
    );

    long countByStatus(ExecutionStatus status);

    long countByStatusIn(
            Collection<ExecutionStatus> statuses
    );

    long countByJobId(Long jobId);

    long countByJobIdAndStatus(
            Long jobId,
            ExecutionStatus status
    );

    long countByPriority(JobPriority priority);

    long countByJobType(JobType jobType);

    long countByCreatedAtBetween(
            Instant from,
            Instant to
    );
}
