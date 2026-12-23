package com.taskmesh.backend.execution;

import com.taskmesh.common.domain.JobType;

import org.junit.jupiter.api.Test;

import org.springframework.beans.factory.annotation.Autowired;

import org.springframework.boot.test.context.SpringBootTest;

import org.springframework.jdbc.core.JdbcTemplate;

import org.springframework.test.context.ActiveProfiles;

import org.springframework.transaction.IllegalTransactionStateException;

import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

@SpringBootTest
@ActiveProfiles("test")
@Transactional
class DistributedWorkerCapacityRepositoryTest {

    @Autowired
    private DistributedWorkerCapacityRepository capacity;

    @Autowired
    private JdbcTemplate jdbc;

    private record WorkerFixture(
            String workerId,
            UUID instanceId
    ) {}

    @Test
    void shouldReserveAvailableWorkerCapacity() {

        var worker = createWorker(
                "ONLINE",
                2,
                0
        );

        assertTrue(reserve(worker));

        assertEquals(1, activeJobs(worker));

        assertEquals(1L, version(worker));
    }

    @Test
    void shouldReserveMultipleSlotsWithinCapacity() {

        var worker = createWorker(
                "ONLINE",
                3,
                0
        );

        assertTrue(reserve(worker));
        assertTrue(reserve(worker));
        assertTrue(reserve(worker));

        assertEquals(3, activeJobs(worker));

        assertEquals(3L, version(worker));

        assertFalse(reserve(worker));

        assertEquals(3, activeJobs(worker));

        assertEquals(3L, version(worker));
    }

    @Test
    void shouldRejectWorkerAtMaximumCapacity() {

        var worker = createWorker(
                "ONLINE",
                2,
                2
        );

        assertFalse(reserve(worker));

        assertEquals(2, activeJobs(worker));

        assertEquals(0L, version(worker));
    }

    @Test
    void shouldAllowBusyWorkerWithAvailableCapacity() {

        var worker = createWorker(
                "BUSY",
                3,
                1
        );

        assertTrue(reserve(worker));

        assertEquals(2, activeJobs(worker));

        assertEquals("BUSY", status(worker));
    }

    @Test
    void shouldRejectOfflineWorker() {

        var worker = createWorker(
                "OFFLINE",
                2,
                0
        );

        assertFalse(reserve(worker));

        assertEquals(0, activeJobs(worker));
    }

    @Test
    void shouldRejectDrainingWorker() {

        var worker = createWorker(
                "DRAINING",
                2,
                0
        );

        assertFalse(reserve(worker));

        assertEquals(0, activeJobs(worker));
    }

    @Test
    void shouldRejectRegisteringWorker() {

        var worker = createWorker(
                "REGISTERING",
                2,
                0
        );

        assertFalse(reserve(worker));

        assertEquals(0, activeJobs(worker));
    }

    @Test
    void shouldRejectUnhealthyWorker() {

        var worker = createWorker(
                "UNHEALTHY",
                2,
                0
        );

        assertFalse(reserve(worker));

        assertEquals(0, activeJobs(worker));
    }

    @Test
    void shouldRejectStaleWorkerInstance() {

        var worker = createWorker(
                "ONLINE",
                2,
                0
        );

        assertFalse(
                capacity.tryReserve(
                        worker.workerId(),
                        UUID.randomUUID(),
                        JobType.SIMULATION
                )
        );

        assertEquals(0, activeJobs(worker));

        assertEquals(0L, version(worker));
    }

    @Test
    void shouldRejectUnsupportedJobType() {

        var worker = createWorker(
                "ONLINE",
                2,
                0
        );

        assertFalse(
                capacity.tryReserve(
                        worker.workerId(),
                        worker.instanceId(),
                        JobType.CHECKSUM
                )
        );

        assertEquals(0, activeJobs(worker));
    }

    @Test
    void shouldRejectUnknownWorker() {

        assertFalse(
                capacity.tryReserve(
                        "missing-" + UUID.randomUUID(),
                        UUID.randomUUID(),
                        JobType.SIMULATION
                )
        );
    }

    @Test
    void shouldPreserveWorkerStatusAndInstance() {

        var worker = createWorker(
                "ONLINE",
                2,
                0
        );

        assertTrue(reserve(worker));

        assertEquals("ONLINE", status(worker));

        UUID instance = jdbc.queryForObject(
                """
                SELECT instance_id
                FROM workers
                WHERE worker_id = ?
                """,
                UUID.class,
                worker.workerId()
        );

        assertEquals(
                worker.instanceId(),
                instance
        );
    }

    @Test
    void shouldRejectInvalidWorkerIdentity() {

        assertThrows(
                IllegalArgumentException.class,
                () -> capacity.tryReserve(
                        "",
                        UUID.randomUUID(),
                        JobType.SIMULATION
                )
        );
    }

    @Test
    void shouldRejectInvalidInstanceIdentity() {

        assertThrows(
                IllegalArgumentException.class,
                () -> capacity.tryReserve(
                        "valid-worker",
                        new UUID(0L, 0L),
                        JobType.SIMULATION
                )
        );
    }

    @Test
    @Transactional(
            propagation = Propagation.NOT_SUPPORTED
    )
    void shouldRequireExistingTransaction() {

        assertThrows(
                IllegalTransactionStateException.class,
                () -> capacity.tryReserve(
                        "missing-" + UUID.randomUUID(),
                        UUID.randomUUID(),
                        JobType.SIMULATION
                )
        );
    }

    private boolean reserve(
            WorkerFixture worker
    ) {

        return capacity.tryReserve(
                worker.workerId(),
                worker.instanceId(),
                JobType.SIMULATION
        );
    }

    private WorkerFixture createWorker(
            String status,
            int maximumCapacity,
            int activeJobs
    ) {

        String database = jdbc.queryForObject(
                "SELECT current_database()",
                String.class
        );

        assertEquals(
                "taskmesh_test",
                database,
                "Worker fixtures require the test database"
        );

        String workerId =
                "capacity-test-" + UUID.randomUUID();

        UUID instanceId =
                UUID.randomUUID();

        int inserted = jdbc.update(
                """
                INSERT INTO workers (
                    worker_id,
                    instance_id,
                    worker_name,
                    status,
                    software_version,
                    max_concurrent_jobs,
                    active_jobs,
                    supported_job_types
                )
                VALUES (
                    ?, ?, ?, ?, ?,
                    ?, ?,
                    CAST(? AS jsonb)
                )
                """,
                workerId,
                instanceId,
                "Capacity test worker",
                status,
                "test-1.0",
                maximumCapacity,
                activeJobs,
                "[\"SIMULATION\"]"
        );

        assertEquals(1, inserted);

        return new WorkerFixture(
                workerId,
                instanceId
        );
    }

    private int activeJobs(
            WorkerFixture worker
    ) {

        return jdbc.queryForObject(
                """
                SELECT active_jobs
                FROM workers
                WHERE worker_id = ?
                """,
                Integer.class,
                worker.workerId()
        );
    }

    private long version(
            WorkerFixture worker
    ) {

        return jdbc.queryForObject(
                """
                SELECT version
                FROM workers
                WHERE worker_id = ?
                """,
                Long.class,
                worker.workerId()
        );
    }

    private String status(
            WorkerFixture worker
    ) {

        return jdbc.queryForObject(
                """
                SELECT status
                FROM workers
                WHERE worker_id = ?
                """,
                String.class,
                worker.workerId()
        );
    }
}
