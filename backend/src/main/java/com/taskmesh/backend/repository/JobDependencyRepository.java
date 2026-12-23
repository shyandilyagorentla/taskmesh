package com.taskmesh.backend.repository;

import com.taskmesh.backend.entity.JobDependency;
import com.taskmesh.common.domain.DependencyType;

import org.springframework.data.domain.Page;
import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.stereotype.Repository;

import java.util.List;
import java.util.Optional;

@Repository
public interface JobDependencyRepository
        extends JpaRepository<JobDependency, Long> {

    Optional<JobDependency>
    findByJobIdAndDependsOnJobId(
            Long jobId,
            Long dependsOnJobId
    );

    boolean existsByJobIdAndDependsOnJobId(
            Long jobId,
            Long dependsOnJobId
    );

    List<JobDependency> findByJobId(
            Long jobId
    );

    List<JobDependency> findByDependsOnJobId(
            Long dependsOnJobId
    );

    List<JobDependency>
    findByJobIdAndEnabledTrueOrderByIdAsc(
            Long jobId
    );

    List<JobDependency>
    findByDependsOnJobIdAndEnabledTrueOrderByIdAsc(
            Long dependsOnJobId
    );

    List<JobDependency>
    findByEnabledTrueOrderByIdAsc();

    Page<JobDependency> findByJobId(
            Long jobId,
            Pageable pageable
    );

    Page<JobDependency> findByCreatedBy(
            Long createdBy,
            Pageable pageable
    );

    Page<JobDependency> findByDependencyType(
            DependencyType dependencyType,
            Pageable pageable
    );

    Page<JobDependency> findByEnabled(
            boolean enabled,
            Pageable pageable
    );

    long countByJobId(Long jobId);

    long countByDependsOnJobId(
            Long dependsOnJobId
    );

    long countByJobIdAndEnabledTrue(
            Long jobId
    );

    long countByDependsOnJobIdAndEnabledTrue(
            Long dependsOnJobId
    );

    long countByEnabled(boolean enabled);

    boolean existsByJobIdAndEnabledTrue(
            Long jobId
    );

    boolean existsByDependsOnJobIdAndEnabledTrue(
            Long dependsOnJobId
    );
}
