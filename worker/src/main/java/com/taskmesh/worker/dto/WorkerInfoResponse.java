package com.taskmesh.worker.dto;

public record WorkerInfoResponse(
        String application,
        String service,
        String workerId,
        String workerName,
        String version,
        String status,
        String javaVersion,
        boolean virtualThreadsEnabled,
        int maxConcurrentJobs,
        int heartbeatIntervalSeconds
) {
}
