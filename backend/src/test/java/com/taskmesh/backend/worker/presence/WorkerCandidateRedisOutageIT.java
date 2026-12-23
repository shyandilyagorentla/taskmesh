package com.taskmesh.backend.worker.presence;

import com.taskmesh.backend.entity.Worker;
import com.taskmesh.backend.repository.WorkerRepository;

import com.taskmesh.common.domain.JobType;
import com.taskmesh.common.domain.WorkerStatus;
import com.taskmesh.common.worker.WorkerPresenceSnapshot;

import org.junit.jupiter.api.Test;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.dao.DataAccessException;

import org.springframework.data.redis.connection.RedisStandaloneConfiguration;
import org.springframework.data.redis.connection.lettuce.LettuceClientConfiguration;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.data.redis.core.StringRedisTemplate;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.transaction.annotation.Transactional;

import java.time.Duration;
import java.time.Instant;

import java.nio.charset.StandardCharsets;

import java.util.List;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static com.taskmesh.backend.worker.presence
        .WorkerAvailabilityPolicy.Reason.*;

import static org.junit.jupiter.api.Assertions.*;

@SpringBootTest
@ActiveProfiles("test")
@Transactional
class WorkerCandidateRedisOutageIT {

    private static final String NAMESPACE =
            "test-outage-"
                    + UUID.randomUUID()
                            .toString()
                            .replace("-", "")
                            .substring(0, 12);

    @DynamicPropertySource
    static void properties(
            DynamicPropertyRegistry registry
    ) {

        registry.add(
                "taskmesh.worker.presence.enabled",
                () -> true
        );

        registry.add(
                "taskmesh.worker.presence.namespace",
                () -> NAMESPACE
        );
    }

    @Autowired
    private WorkerRepository workers;

    @Autowired
    private WorkerPresenceRedisPolicy policy;

    @Autowired
    private JdbcTemplate jdbc;

    @Test
    void shouldFailClosedDuringActualRedisOutageAndRecover()
            throws Exception {

        String container = Objects.requireNonNull(
                System.getenv(
                        "TASKMESH_SELECTION_REDIS_CONTAINER"
                ),
                "Dedicated Redis test container required"
        );

        int port = Integer.parseInt(
                Objects.requireNonNull(
                        System.getenv(
                                "TASKMESH_SELECTION_REDIS_PORT"
                        )
                )
        );

        assertTrue(
                container.matches("[a-f0-9]{64}"),
                "Expected full Docker container ID"
        );

        assertTrue(port > 1024 && port <= 65535);

        // Safety checks: never stop the main Redis container.
        assertEquals(
                "true",
                docker(
                        "inspect",
                        "--format",
                        "{{ index .Config.Labels \"taskmesh.selection-outage\" }}",
                        container
                )
        );

        assertEquals(
                "127.0.0.1:" + port,
                docker(
                        "port",
                        container,
                        "6379/tcp"
                )
        );

        assertEquals(
                "taskmesh_test",
                jdbc.queryForObject(
                        "SELECT current_database()",
                        String.class
                )
        );

        assertEquals(0L, workers.count());

        var standalone =
                new RedisStandaloneConfiguration(
                        "127.0.0.1",
                        port
                );

        var clientConfiguration =
                LettuceClientConfiguration.builder()
                        .commandTimeout(
                                Duration.ofSeconds(2)
                        )
                        .shutdownTimeout(
                                Duration.ZERO
                        )
                        .build();

        var factory = new LettuceConnectionFactory(
                standalone,
                clientConfiguration
        );

        try {

            factory.afterPropertiesSet();

            factory.start();

            var redis = new StringRedisTemplate(factory);

            redis.afterPropertiesSet();

            awaitRedis(redis);

            var presence =
                    new WorkerPresenceRedisRepository(
                            redis,
                            policy
                    );

            var availability =
                    new WorkerAvailabilityService(
                            workers,
                            presence
                    );

            var selection =
                    new WorkerCandidateSelectionService(
                            workers,
                            availability
                    );

            var worker = registerWorker();

            var heartbeat =
                    new WorkerHeartbeatService(
                            jdbc,
                            presence
                    );

            var reconciliation =
                    new WorkerPresenceReconciliationService(
                            jdbc,
                            presence,
                            policy
                    );

            // Stage 1: Healthy Redis and available worker.
            publish(heartbeat, worker, 1L, 0);

            var healthy = selection.select(
                    JobType.SIMULATION,
                    100
            );

            assertEquals(1, healthy.examined());
            assertEquals(1, healthy.candidates().size());
            assertEquals(0, healthy.presenceLookupFailures());

            assertEquals(
                    4,
                    healthy.candidates()
                            .getFirst()
                            .availableSlots()
            );

            var baselineReport = reconciliation.reconcile(
                    worker.getWorkerId()
            ).orElseThrow();

            assertEquals(
                    WorkerPresenceReconciliationPolicy
                            .Outcome.CONSISTENT,
                    baselineReport.outcome()
            );

            var baseline = durableState(worker);

            System.out.println(
                    "STAGE 1 PASSED: Worker available and durable heartbeat recorded"
            );

            // Stage 2: Stop the dedicated Redis server.
            docker(
                    "stop",
                    "--time",
                    "2",
                    container
            );

            assertEquals(
                    PRESENCE_LOOKUP_FAILED,

                    availability.evaluate(
                            worker.getWorkerId(),
                            JobType.SIMULATION
                    ).reason()
            );

            var unavailable = selection.select(
                    JobType.SIMULATION,
                    100
            );

            assertTrue(
                    unavailable.candidates().isEmpty()
            );

            assertEquals(
                    1,
                    unavailable.presenceLookupFailures()
            );

            assertEquals(
                    1,
                    unavailable.rejected()
            );

            var outageReport = reconciliation.reconcile(
                    worker.getWorkerId()
            ).orElseThrow();

            assertEquals(
                    WorkerPresenceReconciliationPolicy
                            .Outcome.LOOKUP_FAILED,
                    outageReport.outcome()
            );

            assertEquals(
                    baselineReport.lastHeartbeatAt(),
                    outageReport.lastHeartbeatAt()
            );

            assertEquals(
                    baselineReport.durableVersion(),
                    outageReport.durableVersion()
            );

            assertEquals(baseline, durableState(worker));

            System.out.println(
                    "STAGE 2 PASSED: Selection and reconciliation fail closed"
            );

            // Stage 3: PostgreSQL registration is unaffected.
            var registered = workers.findByWorkerId(
                    worker.getWorkerId()
            ).orElseThrow();

            assertEquals(
                    WorkerStatus.ONLINE,
                    registered.getStatus()
            );

            assertEquals(
                    worker.getInstanceId(),
                    registered.getInstanceId()
            );

            assertEquals(0, registered.getActiveJobs());

            System.out.println(
                    "STAGE 3 PASSED: Durable registration preserved"
            );

            // Stage 4: Restart Redis without persisted presence.
            docker("start", container);

            String restartedBinding = docker(
                    "port",
                    container,
                    "6379/tcp"
            );

            System.out.println(
                    "Redis binding after restart: "
                            + restartedBinding
            );

            assertEquals(
                    "127.0.0.1:" + port,
                    restartedBinding,
                    "Redis published port changed after restart"
            );

            awaitRedis(redis);

            assertEquals(
                    PRESENCE_MISSING,

                    availability.evaluate(
                            worker.getWorkerId(),
                            JobType.SIMULATION
                    ).reason()
            );

            var missing = selection.select(
                    JobType.SIMULATION,
                    100
            );

            assertTrue(missing.candidates().isEmpty());

            assertEquals(
                    0,
                    missing.presenceLookupFailures()
            );

            var missingReport = reconciliation.reconcile(
                    worker.getWorkerId()
            ).orElseThrow();

            assertTrue(
                    missingReport.outcome()
                            == WorkerPresenceReconciliationPolicy
                                    .Outcome.MISSING_WITHIN_GRACE

                    || missingReport.outcome()
                            == WorkerPresenceReconciliationPolicy
                                    .Outcome.MISSING_BEYOND_GRACE
            );

            assertEquals(
                    baselineReport.durableVersion(),
                    missingReport.durableVersion()
            );

            assertEquals(baseline, durableState(worker));

            System.out.println(
                    "STAGE 4 PASSED: Missing presence distinguished from outage"
            );

            // Stage 5: A new heartbeat restores availability.
            publish(heartbeat, worker, 2L, 1);

            var recovered = selection.select(
                    JobType.SIMULATION,
                    100
            );

            assertEquals(1, recovered.candidates().size());

            assertEquals(
                    0,
                    recovered.presenceLookupFailures()
            );

            var candidate =
                    recovered.candidates().getFirst();

            assertEquals(
                    worker.getWorkerId(),
                    candidate.workerId()
            );

            assertEquals(
                    worker.getInstanceId(),
                    candidate.workerInstanceId()
            );

            assertEquals(
                    3,
                    candidate.availableSlots()
            );

            assertEquals(
                    2L,
                    presence.find(
                            worker.getWorkerId(),
                            worker.getInstanceId()
                    ).orElseThrow().heartbeatSequence()
            );

            var recoveredReport = reconciliation.reconcile(
                    worker.getWorkerId()
            ).orElseThrow();

            assertEquals(
                    WorkerPresenceReconciliationPolicy
                            .Outcome.CONSISTENT,
                    recoveredReport.outcome()
            );

            assertEquals(
                    baselineReport.durableVersion() + 1,
                    recoveredReport.durableVersion()
            );

            assertTrue(
                    recoveredReport.lastHeartbeatAt()
                            .isAfter(
                                    baselineReport.lastHeartbeatAt()
                            )
            );

            assertEquals(
                    baselineReport.workerInstanceId(),
                    recoveredReport.workerInstanceId()
            );

            assertEquals(
                    baselineReport.durableStatus(),
                    recoveredReport.durableStatus()
            );

            System.out.println(
                    "STAGE 5 PASSED: Availability and durable heartbeat recovered"
            );

        } finally {

            factory.destroy();
        }
    }

    private Worker registerWorker() {

        var worker = new Worker();

        worker.setWorkerId("selection-outage-worker");

        worker.setInstanceId(UUID.randomUUID());

        worker.setWorkerName("Selection outage worker");

        worker.setHostname("localhost");

        worker.setSoftwareVersion("0.0.1");

        worker.setStatus(WorkerStatus.ONLINE);

        worker.setMaxConcurrentJobs(4);

        worker.setActiveJobs(0);

        worker.setHeartbeatIntervalSeconds(10);

        worker.setRegisteredAt(Instant.now());

        worker.setLastHeartbeatAt(Instant.now());

        worker.setSupportedJobTypes(
                List.of(JobType.SIMULATION)
        );

        return workers.saveAndFlush(worker);
    }

    private void publish(
            WorkerHeartbeatService heartbeat,
            Worker worker,
            long sequence,
            int occupied
    ) {

        var snapshot = new WorkerPresenceSnapshot(
                worker.getWorkerId(),
                worker.getInstanceId(),
                sequence,
                4,
                occupied,
                16,
                occupied,
                true
        );

        assertEquals(
                WorkerPresenceRedisRepository
                        .UpdateResult.ACCEPTED,

                heartbeat.receive(
                        worker.getWorkerId(),
                        snapshot
                )
        );
    }

    private java.util.Map<String, Object> durableState(
            Worker worker
    ) {

        return jdbc.queryForMap(
                """
                SELECT
                    instance_id,
                    status,
                    active_jobs,
                    last_heartbeat_at,
                    disconnected_at,
                    updated_at,
                    version
                FROM workers
                WHERE worker_id = ?
                """,

                worker.getWorkerId()
        );
    }

    private static void awaitRedis(
            StringRedisTemplate redis
    ) throws InterruptedException {

        long deadline = System.nanoTime()
                + Duration.ofSeconds(20).toNanos();

        DataAccessException lastFailure = null;

        while (System.nanoTime() < deadline) {

            try {

                redis.opsForValue().get(
                        "taskmesh:selection-outage:probe"
                );

                return;

            } catch (DataAccessException exception) {

                lastFailure = exception;

                Thread.sleep(200);
            }
        }

        throw new AssertionError(
                "Dedicated Redis server did not recover",
                lastFailure
        );
    }

    private static String docker(
            String... arguments
    ) throws Exception {

        var command =
                new java.util.ArrayList<String>();

        command.add("docker");

        command.addAll(List.of(arguments));

        Process process = new ProcessBuilder(command)
                .redirectErrorStream(true)
                .start();

        if (!process.waitFor(
                30,
                TimeUnit.SECONDS
        )) {

            process.destroyForcibly();

            throw new AssertionError(
                    "Docker command timed out"
            );
        }

        String output = new String(
                process.getInputStream().readAllBytes(),
                StandardCharsets.UTF_8
        ).trim();

        assertEquals(
                0,
                process.exitValue(),
                output
        );

        return output;
    }
}
