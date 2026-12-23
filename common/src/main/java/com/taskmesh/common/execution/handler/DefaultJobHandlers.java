package com.taskmesh.common.execution.handler;

import com.taskmesh.common.execution.JobHandlerRegistry;

import java.util.List;

public final class DefaultJobHandlers {

    private DefaultJobHandlers() {
    }

    public static JobHandlerRegistry createRegistry() {

        JobHandlerRegistry registry =
                new JobHandlerRegistry(
                        List.of(
                                new SimulationJobHandler(),
                                new DataProcessingJobHandler(),
                                new ReportGenerationJobHandler(),
                                new ChecksumJobHandler(),
                                new BatchProcessingJobHandler(),
                                new HealthCheckJobHandler()
                        )
                );

        registry.requireComplete();

        return registry;
    }
}
