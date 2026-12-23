package com.taskmesh.common.execution;

import com.taskmesh.common.domain.JobType;

public interface JobHandler {

    JobType type();

    JobHandlerResult execute(
            JobExecutionContext context
    );
}
