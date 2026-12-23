package com.taskmesh.worker.controller;

import com.taskmesh.worker.config.WorkerProperties;
import com.taskmesh.worker.dto.WorkerInfoResponse;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/worker")
public class WorkerInfoController {

    private final WorkerProperties workerProperties;
    private final String version;
    private final boolean virtualThreadsEnabled;

    public WorkerInfoController(
            WorkerProperties workerProperties,
            @Value("${info.app.version}") String version,
            @Value("${spring.threads.virtual.enabled:false}")
            boolean virtualThreadsEnabled
    ) {
        this.workerProperties = workerProperties;
        this.version = version;
        this.virtualThreadsEnabled = virtualThreadsEnabled;
    }

    @GetMapping("/info")
    public WorkerInfoResponse getWorkerInfo() {

        return new WorkerInfoResponse(
                "TaskMesh",
                "worker",
                workerProperties.id(),
                workerProperties.name(),
                version,
                "RUNNING",
                Runtime.version().toString(),
                virtualThreadsEnabled,
                workerProperties.maxConcurrentJobs(),
                workerProperties.heartbeatIntervalSeconds()
        );
    }
}
