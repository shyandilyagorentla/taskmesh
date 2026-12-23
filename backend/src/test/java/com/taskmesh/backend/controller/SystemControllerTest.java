package com.taskmesh.backend.controller;

import com.taskmesh.backend.dto.SystemInfoResponse;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class SystemControllerTest {

    private SystemController controller;

    @BeforeEach
    void setUp() {
        controller = new SystemController(
                "0.0.1-SNAPSHOT",
                true
        );
    }

    @Test
    void shouldReturnCorrectApplicationName() {
        SystemInfoResponse response = controller.getSystemInfo();

        assertEquals("TaskMesh", response.application());
    }

    @Test
    void shouldIdentifyBackendService() {
        assertEquals(
                "backend",
                controller.getSystemInfo().service()
        );
    }

    @Test
    void shouldReturnConfiguredVersion() {
        assertEquals(
                "0.0.1-SNAPSHOT",
                controller.getSystemInfo().version()
        );
    }

    @Test
    void shouldReturnRunningStatus() {
        assertEquals(
                "RUNNING",
                controller.getSystemInfo().status()
        );
    }

    @Test
    void shouldReturnJavaVersion() {
        String version = controller.getSystemInfo().javaVersion();

        assertNotNull(version);
        assertFalse(version.isBlank());
    }

    @Test
    void shouldReportVirtualThreadsEnabled() {
        assertTrue(
                controller.getSystemInfo().virtualThreadsEnabled()
        );
    }

    @Test
    void shouldReportVirtualThreadsDisabledWhenConfigured() {
        SystemController disabledController =
                new SystemController("0.0.1-SNAPSHOT", false);

        assertFalse(
                disabledController.getSystemInfo()
                        .virtualThreadsEnabled()
        );
    }
}
