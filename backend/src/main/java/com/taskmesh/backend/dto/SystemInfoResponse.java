package com.taskmesh.backend.dto;

public record SystemInfoResponse(
        String application,
        String service,
        String version,
        String status,
        String javaVersion,
        boolean virtualThreadsEnabled
) {
}
