package com.taskmesh.backend.controller;

import com.taskmesh.backend.dto.InfrastructureHealthResponse;
import com.taskmesh.backend.service.InfrastructureHealthService;

import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/system")
public class InfrastructureHealthController {

    private final InfrastructureHealthService healthService;

    public InfrastructureHealthController(
            InfrastructureHealthService healthService
    ) {
        this.healthService = healthService;
    }

    @GetMapping("/infrastructure")
    public InfrastructureHealthResponse getInfrastructureHealth() {
        return healthService.getHealth();
    }
}
