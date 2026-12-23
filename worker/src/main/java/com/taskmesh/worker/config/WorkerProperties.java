package com.taskmesh.worker.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties(prefix = "taskmesh.worker")
public record WorkerProperties(
        String id,
        String name,
        int maxConcurrentJobs,
        int heartbeatIntervalSeconds
) {

    public WorkerProperties {

        if (id == null || id.isBlank()) {
            throw new IllegalArgumentException(
                    "Worker ID must not be blank"
            );
        }

        if (name == null || name.isBlank()) {
            throw new IllegalArgumentException(
                    "Worker name must not be blank"
            );
        }

        if (maxConcurrentJobs < 1 || maxConcurrentJobs > 64) {
            throw new IllegalArgumentException(
                    "Max concurrent jobs must be between 1 and 64"
            );
        }

        if (heartbeatIntervalSeconds < 1
                || heartbeatIntervalSeconds > 300) {
            throw new IllegalArgumentException(
                    "Heartbeat interval must be between 1 and 300 seconds"
            );
        }
    }
}
