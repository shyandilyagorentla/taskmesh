package com.taskmesh.backend.repository;

import com.taskmesh.backend.entity.Job;
import com.taskmesh.common.domain.JobPriority;
import com.taskmesh.common.domain.JobStatus;
import com.taskmesh.common.domain.JobType;

import org.springframework.data.domain.Page;
import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.stereotype.Repository;

import java.util.Optional;

@Repository
public interface JobRepository
        extends JpaRepository<Job, Long>,
        org.springframework.data.jpa.repository.JpaSpecificationExecutor<Job> {

    Optional<Job> findByIdAndCreatedBy(
            Long id,
            Long createdBy
    );

    Page<Job> findByCreatedBy(
            Long createdBy,
            Pageable pageable
    );

    Page<Job> findByStatus(
            JobStatus status,
            Pageable pageable
    );

    Page<Job> findByJobType(
            JobType jobType,
            Pageable pageable
    );

    Page<Job> findByPriority(
            JobPriority priority,
            Pageable pageable
    );

    Page<Job> findByCreatedByAndStatus(
            Long createdBy,
            JobStatus status,
            Pageable pageable
    );

    Page<Job> findByJobTypeAndStatus(
            JobType jobType,
            JobStatus status,
            Pageable pageable
    );

    Page<Job> findByNameContainingIgnoreCase(
            String name,
            Pageable pageable
    );

    Page<Job>
    findByCreatedByAndNameContainingIgnoreCase(
            Long createdBy,
            String name,
            Pageable pageable
    );

    long countByStatus(JobStatus status);

    long countByJobType(JobType jobType);

    long countByPriority(JobPriority priority);

    long countByCreatedBy(Long createdBy);

    long countByCreatedByAndStatus(
            Long createdBy,
            JobStatus status
    );
}
