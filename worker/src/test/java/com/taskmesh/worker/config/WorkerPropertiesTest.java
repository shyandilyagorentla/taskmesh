package com.taskmesh.worker.config;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class WorkerPropertiesTest {

    @Test
    void shouldAcceptValidConfiguration() {

        WorkerProperties properties = new WorkerProperties(
                "worker-1",
                "TaskMesh Worker 1",
                4,
                10
        );

        assertEquals("worker-1", properties.id());
        assertEquals("TaskMesh Worker 1", properties.name());
        assertEquals(4, properties.maxConcurrentJobs());
        assertEquals(10, properties.heartbeatIntervalSeconds());
    }

    @Test
    void shouldRejectBlankWorkerId() {
        assertThrows(
                IllegalArgumentException.class,
                () -> new WorkerProperties(
                        " ", "Worker", 4, 10
                )
        );
    }

    @Test
    void shouldRejectNullWorkerId() {
        assertThrows(
                IllegalArgumentException.class,
                () -> new WorkerProperties(
                        null, "Worker", 4, 10
                )
        );
    }

    @Test
    void shouldRejectBlankWorkerName() {
        assertThrows(
                IllegalArgumentException.class,
                () -> new WorkerProperties(
                        "worker-1", "", 4, 10
                )
        );
    }

    @Test
    void shouldRejectNullWorkerName() {
        assertThrows(
                IllegalArgumentException.class,
                () -> new WorkerProperties(
                        "worker-1", null, 4, 10
                )
        );
    }

    @Test
    void shouldRejectZeroConcurrentJobs() {
        assertThrows(
                IllegalArgumentException.class,
                () -> new WorkerProperties(
                        "worker-1", "Worker", 0, 10
                )
        );
    }

    @Test
    void shouldRejectExcessiveConcurrentJobs() {
        assertThrows(
                IllegalArgumentException.class,
                () -> new WorkerProperties(
                        "worker-1", "Worker", 65, 10
                )
        );
    }

    @Test
    void shouldRejectZeroHeartbeatInterval() {
        assertThrows(
                IllegalArgumentException.class,
                () -> new WorkerProperties(
                        "worker-1", "Worker", 4, 0
                )
        );
    }

    @Test
    void shouldRejectExcessiveHeartbeatInterval() {
        assertThrows(
                IllegalArgumentException.class,
                () -> new WorkerProperties(
                        "worker-1", "Worker", 4, 301
                )
        );
    }

    @Test
    void shouldAcceptMinimumBoundaryValues() {
        assertDoesNotThrow(
                () -> new WorkerProperties(
                        "worker-1", "Worker", 1, 1
                )
        );
    }

    @Test
    void shouldAcceptMaximumBoundaryValues() {
        assertDoesNotThrow(
                () -> new WorkerProperties(
                        "worker-1", "Worker", 64, 300
                )
        );
    }
}
