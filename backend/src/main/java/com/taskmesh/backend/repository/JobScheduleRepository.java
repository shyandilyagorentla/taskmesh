package com.taskmesh.backend.repository;

import com.taskmesh.backend.entity.JobSchedule;
import com.taskmesh.common.domain.ScheduleStatus;
import com.taskmesh.common.domain.ScheduleType;

import org.springframework.data.domain.Page;
import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.stereotype.Repository;

import java.time.Instant;
import java.util.List;
import java.util.Optional;

@Repository
public interface JobScheduleRepository
        extends JpaRepository<JobSchedule, Long> {

    Optional<JobSchedule> findByIdAndJobId(
            Long id,
            Long jobId
    );

    Page<JobSchedule> findByJobId(
            Long jobId,
            Pageable pageable
    );

    Page<JobSchedule> findByStatus(
            ScheduleStatus status,
            Pageable pageable
    );

    Page<JobSchedule> findByScheduleType(
            ScheduleType scheduleType,
            Pageable pageable
    );

    Page<JobSchedule> findByJobIdAndStatus(
            Long jobId,
            ScheduleStatus status,
            Pageable pageable
    );

    Page<JobSchedule> findByScheduleTypeAndStatus(
            ScheduleType scheduleType,
            ScheduleStatus status,
            Pageable pageable
    );

    List<JobSchedule>
    findByStatusAndNextRunAtLessThanEqualOrderByNextRunAtAscIdAsc(
            ScheduleStatus status,
            Instant referenceTime,
            Pageable pageable
    );

    long countByJobId(Long jobId);

    long countByStatus(ScheduleStatus status);

    long countByScheduleType(
            ScheduleType scheduleType
    );

    long countByJobIdAndStatus(
            Long jobId,
            ScheduleStatus status
    );

    boolean existsByJobIdAndStatus(
            Long jobId,
            ScheduleStatus status
    );
}
