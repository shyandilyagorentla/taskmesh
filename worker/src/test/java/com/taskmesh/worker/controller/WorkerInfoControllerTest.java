package com.taskmesh.worker.controller;

import com.taskmesh.worker.config.WorkerProperties;
import com.taskmesh.worker.dto.WorkerInfoResponse;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class WorkerInfoControllerTest {

    private WorkerInfoController controller;

    @BeforeEach
    void setUp() {

        WorkerProperties properties = new WorkerProperties(
                "worker-1",
                "TaskMesh Worker 1",
                4,
                10
        );

        controller = new WorkerInfoController(
                properties,
                "0.0.1-SNAPSHOT",
                true
        );
    }

    @Test
    void shouldReturnApplicationName() {
        assertEquals(
                "TaskMesh",
                controller.getWorkerInfo().application()
        );
    }

    @Test
    void shouldIdentifyWorkerService() {
        assertEquals(
                "worker",
                controller.getWorkerInfo().service()
        );
    }

    @Test
    void shouldReturnWorkerIdentity() {

        WorkerInfoResponse response = controller.getWorkerInfo();

        assertEquals("worker-1", response.workerId());
        assertEquals("TaskMesh Worker 1", response.workerName());
    }

    @Test
    void shouldReturnVersion() {
        assertEquals(
                "0.0.1-SNAPSHOT",
                controller.getWorkerInfo().version()
        );
    }

    @Test
    void shouldReturnRunningStatus() {
        assertEquals(
                "RUNNING",
                controller.getWorkerInfo().status()
        );
    }

    @Test
    void shouldReturnJavaVersion() {

        String version = controller.getWorkerInfo().javaVersion();

        assertNotNull(version);
        assertFalse(version.isBlank());
    }

    @Test
    void shouldReportVirtualThreadsConfiguration() {
        assertTrue(
                controller.getWorkerInfo().virtualThreadsEnabled()
        );
    }

    @Test
    void shouldReturnConfiguredConcurrencyLimit() {
        assertEquals(
                4,
                controller.getWorkerInfo().maxConcurrentJobs()
        );
    }

    @Test
    void shouldReturnHeartbeatInterval() {
        assertEquals(
                10,
                controller.getWorkerInfo().heartbeatIntervalSeconds()
        );
    }

    @Test
    void shouldSupportDifferentWorkerInstances() {

        WorkerProperties properties = new WorkerProperties(
                "worker-2",
                "TaskMesh Worker 2",
                2,
                15
        );

        WorkerInfoController secondWorker =
                new WorkerInfoController(
                        properties,
                        "0.0.1-SNAPSHOT",
                        false
                );

        WorkerInfoResponse response = secondWorker.getWorkerInfo();

        assertEquals("worker-2", response.workerId());
        assertEquals("TaskMesh Worker 2", response.workerName());
        assertEquals(2, response.maxConcurrentJobs());
        assertEquals(15, response.heartbeatIntervalSeconds());
        assertFalse(response.virtualThreadsEnabled());
    }
}
