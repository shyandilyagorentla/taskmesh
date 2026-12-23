package com.taskmesh.backend.job;

import com.taskmesh.common.domain.JobStatus;

import java.util.Set;

public enum JobLifecycleAction {

    ACTIVATE(
            JobStatus.ACTIVE,
            "JOB_ACTIVATED",
            Set.of(JobStatus.DRAFT)
    ),

    PAUSE(
            JobStatus.PAUSED,
            "JOB_PAUSED",
            Set.of(JobStatus.ACTIVE)
    ),

    RESUME(
            JobStatus.ACTIVE,
            "JOB_RESUMED",
            Set.of(JobStatus.PAUSED)
    ),

    ARCHIVE(
            JobStatus.ARCHIVED,
            "JOB_ARCHIVED",
            Set.of(
                    JobStatus.DRAFT,
                    JobStatus.ACTIVE,
                    JobStatus.PAUSED
            )
    );

    private final JobStatus targetStatus;

    private final String auditAction;

    private final Set<JobStatus> allowedSources;

    JobLifecycleAction(
            JobStatus targetStatus,
            String auditAction,
            Set<JobStatus> allowedSources
    ) {

        this.targetStatus = targetStatus;
        this.auditAction = auditAction;
        this.allowedSources = allowedSources;
    }

    public JobStatus getTargetStatus() {
        return targetStatus;
    }

    public String getAuditAction() {
        return auditAction;
    }

    public boolean isAllowedFrom(JobStatus currentStatus) {

        return currentStatus != null
                && allowedSources.contains(currentStatus);
    }

    public void validate(JobStatus currentStatus) {

        if (!isAllowedFrom(currentStatus)) {
            throw JobApiException.invalidTransition();
        }
    }
}
