package com.taskmesh.backend.dto;

public record InfrastructureHealthResponse(
        String overallStatus,
        String postgres,
        String kafka,
        String redis
) {
}
