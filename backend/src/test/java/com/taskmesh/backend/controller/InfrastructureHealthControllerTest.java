package com.taskmesh.backend.controller;

import com.taskmesh.backend.dto.InfrastructureHealthResponse;
import com.taskmesh.backend.service.InfrastructureHealthService;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class InfrastructureHealthControllerTest {

    private InfrastructureHealthService healthService;

    private InfrastructureHealthController controller;

    @BeforeEach
    void setUp() {

        healthService =
                mock(InfrastructureHealthService.class);

        controller =
                new InfrastructureHealthController(
                        healthService
                );
    }

    @Test
    void shouldReturnHealthyInfrastructure() {

        InfrastructureHealthResponse expected =
                new InfrastructureHealthResponse(
                        "UP",
                        "UP",
                        "UP",
                        "UP"
                );

        when(healthService.getHealth())
                .thenReturn(expected);

        InfrastructureHealthResponse response =
                controller.getInfrastructureHealth();

        assertEquals(expected, response);

        verify(healthService).getHealth();
    }

    @Test
    void shouldReturnDegradedInfrastructure() {

        InfrastructureHealthResponse expected =
                new InfrastructureHealthResponse(
                        "DEGRADED",
                        "UP",
                        "DOWN",
                        "UP"
                );

        when(healthService.getHealth())
                .thenReturn(expected);

        InfrastructureHealthResponse response =
                controller.getInfrastructureHealth();

        assertEquals("DEGRADED", response.overallStatus());
        assertEquals("UP", response.postgres());
        assertEquals("DOWN", response.kafka());
        assertEquals("UP", response.redis());
    }

    @Test
    void shouldRequestCurrentHealthOnEveryCall() {

        when(healthService.getHealth())
                .thenReturn(
                        new InfrastructureHealthResponse(
                                "DEGRADED",
                                "DOWN",
                                "UP",
                                "UP"
                        ),
                        new InfrastructureHealthResponse(
                                "UP",
                                "UP",
                                "UP",
                                "UP"
                        )
                );

        assertEquals(
                "DEGRADED",
                controller.getInfrastructureHealth()
                        .overallStatus()
        );

        assertEquals(
                "UP",
                controller.getInfrastructureHealth()
                        .overallStatus()
        );

        verify(healthService, times(2)).getHealth();
    }
}
