package com.taskmesh.backend.entity;

import com.taskmesh.common.domain.DependencyType;
import com.taskmesh.common.domain.ExecutionStatus;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.Table;
import jakarta.persistence.UniqueConstraint;

@Entity
@Table(
        name = "job_dependencies",
        uniqueConstraints = {
                @UniqueConstraint(
                        name = "uq_job_dependencies_relationship",
                        columnNames = {
                                "job_id",
                                "depends_on_job_id"
                        }
                )
        }
)
public class JobDependency
        extends AbstractVersionedEntity {

    @Column(name = "job_id", nullable = false)
    private Long jobId;

    @Column(
            name = "depends_on_job_id",
            nullable = false
    )
    private Long dependsOnJobId;

    @Enumerated(EnumType.STRING)
    @Column(
            name = "dependency_type",
            nullable = false,
            length = 30
    )
    private DependencyType dependencyType =
            DependencyType.ON_SUCCESS;

    @Column(name = "enabled", nullable = false)
    private boolean enabled = true;

    @Column(name = "created_by", nullable = false)
    private Long createdBy;

    public JobDependency() {
    }

    public Long getJobId() {
        return jobId;
    }

    public void setJobId(Long jobId) {
        this.jobId = jobId;
    }

    public Long getDependsOnJobId() {
        return dependsOnJobId;
    }

    public void setDependsOnJobId(
            Long dependsOnJobId
    ) {
        this.dependsOnJobId = dependsOnJobId;
    }

    public DependencyType getDependencyType() {
        return dependencyType;
    }

    public void setDependencyType(
            DependencyType dependencyType
    ) {
        this.dependencyType = dependencyType;
    }

    public boolean isEnabled() {
        return enabled;
    }

    public void setEnabled(boolean enabled) {
        this.enabled = enabled;
    }

    public Long getCreatedBy() {
        return createdBy;
    }

    public void setCreatedBy(Long createdBy) {
        this.createdBy = createdBy;
    }

    public boolean isSelfDependency() {
        return jobId != null
                && jobId.equals(dependsOnJobId);
    }

    public boolean isSatisfiedBy(
            ExecutionStatus prerequisiteStatus
    ) {
        return !enabled
                || (
                    dependencyType != null
                    && dependencyType.isSatisfiedBy(
                            prerequisiteStatus
                    )
                );
    }
}
