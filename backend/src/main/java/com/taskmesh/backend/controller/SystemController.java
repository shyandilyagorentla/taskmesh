package com.taskmesh.backend.controller;

import com.taskmesh.backend.dto.SystemInfoResponse;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/system")
public class SystemController {

    private final String version;
    private final boolean virtualThreadsEnabled;

    public SystemController(
            @Value("${info.app.version}") String version,
            @Value("${spring.threads.virtual.enabled:false}")
            boolean virtualThreadsEnabled
    ) {
        this.version = version;
        this.virtualThreadsEnabled = virtualThreadsEnabled;
    }

    @GetMapping("/info")
    public SystemInfoResponse getSystemInfo() {
        return new SystemInfoResponse(
                "TaskMesh",
                "backend",
                version,
                "RUNNING",
                Runtime.version().toString(),
                virtualThreadsEnabled
        );
    }
}
