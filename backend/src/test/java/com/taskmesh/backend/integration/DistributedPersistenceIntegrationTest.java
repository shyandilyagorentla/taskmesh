package com.taskmesh.backend.integration;

import com.taskmesh.backend.entity.*;
import com.taskmesh.backend.repository.*;
import com.taskmesh.common.domain.*;

import jakarta.persistence.EntityManager;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.data.domain.PageRequest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

@SpringBootTest
@ActiveProfiles("test")
@Transactional
class DistributedPersistenceIntegrationTest {

    @Autowired
    private EntityManager entityManager;

    @Autowired
    private JdbcTemplate jdbcTemplate;

    @Autowired
    private AppUserRepository userRepository;

    @Autowired
    private JobRepository jobRepository;

    @Autowired
    private JobExecutionRepository executionRepository;

    @Autowired
    private WorkerRepository workerRepository;

    @Autowired
    private ExecutionAttemptRepository attemptRepository;

    @Autowired
    private ExecutionLeaseRepository leaseRepository;

    private Instant now;

    @BeforeEach
    void verifyTestDatabase() {

        assertEquals(
                "taskmesh_test",
                jdbcTemplate.queryForObject(
                        "SELECT current_database()",
                        String.class
                ),
                "Refusing to write outside test database"
        );

        now = Instant.now()
                .truncatedTo(ChronoUnit.SECONDS);
    }

    private Worker createWorker(
            WorkerStatus status,
            int maxJobs,
            int activeJobs
    ) {

        Worker worker = new Worker();

        worker.setWorkerId(
                "test-worker-" + UUID.randomUUID()
        );

        worker.setWorkerName("Integration Test Worker");
        worker.setHostname("localhost");
        worker.setSoftwareVersion("0.0.1");
        worker.setStatus(status);

        worker.setMaxConcurrentJobs(maxJobs);
        worker.setActiveJobs(activeJobs);
        worker.setHeartbeatIntervalSeconds(10);

        worker.setSupportedJobTypes(
                List.of(
                        JobType.SIMULATION,
                        JobType.DATA_PROCESSING
                )
        );

        worker.setMetadata(
                Map.of(
                        "environment", "test",
                        "architecture", "arm64"
                )
        );

        worker.setRegisteredAt(
                now.minusSeconds(600)
        );

        worker.setLastHeartbeatAt(now);

        return workerRepository.saveAndFlush(worker);
    }

    private JobExecution createExecution() {

        AppUser user = new AppUser();

        user.setEmail(
                UUID.randomUUID() + "@taskmesh.test"
        );

        user.setFullName("Distributed Test User");
        user.setPasswordHash("test-only-password-hash");
        user.setRole(UserRole.OPERATOR);

        userRepository.saveAndFlush(user);

        Job job = new Job();

        job.setCreatedBy(user.getId());
        job.setName(
                "Distributed Test Job " + UUID.randomUUID()
        );
        job.setJobType(JobType.SIMULATION);
        job.setStatus(JobStatus.ACTIVE);

        job.setPayload(
                Map.of("durationSeconds", 5)
        );

        jobRepository.saveAndFlush(job);

        JobExecution execution = new JobExecution();

        execution.setJobId(job.getId());
        execution.setTriggeredBy(user.getId());
        execution.setTriggerType(TriggerType.MANUAL);

        execution.setJobType(job.getJobType());
        execution.setPriority(JobPriority.NORMAL);
        execution.setPayload(job.getPayload());

        execution.setTimeoutSeconds(
                job.getTimeoutSeconds()
        );

        execution.setMaxRetries(
                job.getMaxRetries()
        );

        execution.setRetryDelaySeconds(
                job.getRetryDelaySeconds()
        );

        execution.setScheduledAt(
                now.minusSeconds(60)
        );

        execution.setAvailableAt(
                now.minusSeconds(60)
        );

        executionRepository.saveAndFlush(execution);

        execution.transitionTo(
                ExecutionStatus.QUEUED
        );

        execution.setQueuedAt(
                now.minusSeconds(50)
        );

        entityManager.flush();

        execution.transitionTo(
                ExecutionStatus.RUNNING
        );

        execution.setStartedAt(
                now.minusSeconds(40)
        );

        execution.setAttemptCount(1);

        return executionRepository.saveAndFlush(
                execution
        );
    }

    private ExecutionAttempt createAttempt(
            JobExecution execution,
            Worker worker,
            int attemptNumber,
            long fencingToken
    ) {

        ExecutionAttempt attempt =
                new ExecutionAttempt();

        attempt.setExecutionId(execution.getId());
        attempt.setWorkerId(worker.getId());

        attempt.setWorkerInstanceId(
                worker.getInstanceId()
        );

        attempt.setAttemptNumber(attemptNumber);
        attempt.setFencingToken(fencingToken);
        attempt.setStatus(AttemptStatus.RUNNING);

        attempt.setStartedAt(
                now.minusSeconds(40)
        );

        return attemptRepository.saveAndFlush(
                attempt
        );
    }

    private ExecutionLease createLease(
            ExecutionAttempt attempt,
            Instant expiresAt
    ) {

        ExecutionLease lease = new ExecutionLease();

        lease.setExecutionId(
                attempt.getExecutionId()
        );

        lease.setAttemptId(attempt.getId());

        lease.setWorkerId(
                attempt.getWorkerId()
        );

        lease.setWorkerInstanceId(
                attempt.getWorkerInstanceId()
        );

        lease.setFencingToken(
                attempt.getFencingToken()
        );

        lease.setStatus(LeaseStatus.ACTIVE);

        Instant acquiredAt =
                now.minusSeconds(30);

        lease.setAcquiredAt(acquiredAt);
        lease.setRenewedAt(acquiredAt);
        lease.setExpiresAt(expiresAt);

        return leaseRepository.saveAndFlush(lease);
    }

    private void reloadEntities() {
        entityManager.flush();
        entityManager.clear();
    }

    // ========================================
    // WORKER PERSISTENCE TESTS
    // ========================================

    @Test
    void shouldPersistWorkerWithJsonAttributes() {

        Worker worker = createWorker(
                WorkerStatus.ONLINE, 4, 1
        );

        reloadEntities();

        Worker saved = workerRepository
                .findById(worker.getId())
                .orElseThrow();

        assertEquals(
                worker.getWorkerId(),
                saved.getWorkerId()
        );

        assertEquals(
                worker.getInstanceId(),
                saved.getInstanceId()
        );

        assertEquals(
                WorkerStatus.ONLINE,
                saved.getStatus()
        );

        assertEquals(4, saved.getMaxConcurrentJobs());
        assertEquals(1, saved.getActiveJobs());
        assertEquals(3, saved.getAvailableSlots());

        assertEquals(
                List.of(
                        JobType.SIMULATION,
                        JobType.DATA_PROCESSING
                ),
                saved.getSupportedJobTypes()
        );

        assertEquals(
                "test",
                saved.getMetadata().get("environment")
        );

        assertTrue(
                saved.supportsJobType(JobType.SIMULATION)
        );

        assertFalse(
                saved.supportsJobType(JobType.CHECKSUM)
        );
    }

    @Test
    void shouldFindWorkerByLogicalAndInstanceIdentity() {

        Worker worker = createWorker(
                WorkerStatus.ONLINE, 4, 0
        );

        reloadEntities();

        assertTrue(
                workerRepository.existsByWorkerId(
                        worker.getWorkerId()
                )
        );

        assertTrue(
                workerRepository.existsByInstanceId(
                        worker.getInstanceId()
                )
        );

        assertEquals(
                worker.getId(),
                workerRepository.findByWorkerId(
                        worker.getWorkerId()
                ).orElseThrow().getId()
        );

        assertEquals(
                worker.getId(),
                workerRepository.findByInstanceId(
                        worker.getInstanceId()
                ).orElseThrow().getId()
        );

        assertTrue(
                workerRepository
                        .findByWorkerIdAndInstanceId(
                                worker.getWorkerId(),
                                UUID.randomUUID()
                        )
                        .isEmpty()
        );
    }

    @Test
    void shouldRetrieveWorkersWithAvailableCapacity() {

        Worker available = createWorker(
                WorkerStatus.ONLINE, 4, 1
        );

        Worker full = createWorker(
                WorkerStatus.BUSY, 4, 4
        );

        Worker draining = createWorker(
                WorkerStatus.DRAINING, 4, 0
        );

        Worker idle = createWorker(
                WorkerStatus.ONLINE, 4, 0
        );

        reloadEntities();

        List<Long> ids = workerRepository
                .findWorkersWithAvailableCapacity(
                        List.of(
                                WorkerStatus.ONLINE,
                                WorkerStatus.BUSY
                        ),
                        PageRequest.of(0, 100)
                )
                .stream()
                .map(Worker::getId)
                .toList();

        assertTrue(ids.contains(available.getId()));
        assertTrue(ids.contains(idle.getId()));

        assertFalse(ids.contains(full.getId()));
        assertFalse(ids.contains(draining.getId()));

        assertTrue(
                ids.indexOf(idle.getId())
                        < ids.indexOf(available.getId())
        );
    }

    @Test
    void shouldDetectWorkersWithStaleHeartbeats() {

        Worker stale = createWorker(
                WorkerStatus.ONLINE, 4, 0
        );

        Worker healthy = createWorker(
                WorkerStatus.ONLINE, 4, 0
        );

        stale.setLastHeartbeatAt(
                now.minusSeconds(120)
        );

        reloadEntities();

        List<Long> ids = workerRepository
                .findByStatusInAndLastHeartbeatAtBeforeOrderByLastHeartbeatAtAscIdAsc(
                        List.of(WorkerStatus.ONLINE),
                        now.minusSeconds(30),
                        PageRequest.of(0, 100)
                )
                .stream()
                .map(Worker::getId)
                .toList();

        assertTrue(ids.contains(stale.getId()));
        assertFalse(ids.contains(healthy.getId()));
    }

    @Test
    void shouldDetectWorkersWithoutInitialHeartbeat() {

        Worker stale = createWorker(
                WorkerStatus.REGISTERING, 4, 0
        );

        stale.setLastHeartbeatAt(null);

        Worker recent = createWorker(
                WorkerStatus.REGISTERING, 4, 0
        );

        recent.setRegisteredAt(
                now.minusSeconds(5)
        );

        recent.setLastHeartbeatAt(null);

        reloadEntities();

        List<Long> ids = workerRepository
                .findByStatusInAndLastHeartbeatAtIsNullAndRegisteredAtBeforeOrderByRegisteredAtAscIdAsc(
                        List.of(WorkerStatus.REGISTERING),
                        now.minusSeconds(30),
                        PageRequest.of(0, 100)
                )
                .stream()
                .map(Worker::getId)
                .toList();

        assertTrue(ids.contains(stale.getId()));
        assertFalse(ids.contains(recent.getId()));
    }

    // ========================================
    // EXECUTION ATTEMPT TESTS
    // ========================================

    @Test
    void shouldPersistRunningExecutionAttempt() {

        Worker worker = createWorker(
                WorkerStatus.ONLINE, 4, 1
        );

        JobExecution execution = createExecution();

        ExecutionAttempt attempt = createAttempt(
                execution, worker, 1, 1L
        );

        reloadEntities();

        ExecutionAttempt saved = attemptRepository
                .findByAttemptId(attempt.getAttemptId())
                .orElseThrow();

        assertEquals(
                execution.getId(),
                saved.getExecutionId()
        );

        assertEquals(
                worker.getId(),
                saved.getWorkerId()
        );

        assertEquals(
                worker.getInstanceId(),
                saved.getWorkerInstanceId()
        );

        assertEquals(1, saved.getAttemptNumber());
        assertEquals(1L, saved.getFencingToken());

        assertTrue(saved.isRunning());
        assertFalse(saved.isTerminal());

        assertNull(saved.getCompletedAt());
        assertNull(saved.getDurationMs());
    }

    @Test
    void shouldRetrieveOrderedAttemptHistory() {

        Worker worker = createWorker(
                WorkerStatus.ONLINE, 4, 1
        );

        JobExecution execution = createExecution();

        ExecutionAttempt first = createAttempt(
                execution, worker, 1, 1L
        );

        first.setStatus(AttemptStatus.FAILED);
        first.setCompletedAt(now.minusSeconds(20));
        first.setDurationMs(20000L);
        first.setErrorCode("SIMULATED_FAILURE");

        entityManager.flush();

        ExecutionAttempt second = createAttempt(
                execution, worker, 2, 2L
        );

        second.setStartedAt(
                now.minusSeconds(10)
        );

        execution.setAttemptCount(2);

        reloadEntities();

        List<ExecutionAttempt> attempts =
                attemptRepository
                        .findByExecutionIdOrderByAttemptNumberAsc(
                                execution.getId()
                        );

        assertEquals(2, attempts.size());

        assertEquals(
                first.getId(),
                attempts.get(0).getId()
        );

        assertEquals(
                second.getId(),
                attempts.get(1).getId()
        );

        assertEquals(
                second.getId(),
                attemptRepository
                        .findFirstByExecutionIdOrderByAttemptNumberDesc(
                                execution.getId()
                        )
                        .orElseThrow()
                        .getId()
        );
    }

    @Test
    void shouldPersistSuccessfulAttemptResult() {

        Worker worker = createWorker(
                WorkerStatus.ONLINE, 4, 1
        );

        JobExecution execution = createExecution();

        ExecutionAttempt attempt = createAttempt(
                execution, worker, 1, 1L
        );

        attempt.setStatus(AttemptStatus.SUCCEEDED);
        attempt.setCompletedAt(now);
        attempt.setDurationMs(40000L);

        attempt.setResultPayload(
                Map.of(
                        "success", true,
                        "processedItems", 250
                )
        );

        reloadEntities();

        ExecutionAttempt saved = attemptRepository
                .findById(attempt.getId())
                .orElseThrow();

        assertTrue(saved.isSuccessful());
        assertTrue(saved.isTerminal());
        assertFalse(saved.isRunning());

        assertEquals(40000L, saved.getDurationMs());
        assertEquals(now, saved.getCompletedAt());

        Map<?, ?> result = assertInstanceOf(
                Map.class,
                saved.getResultPayload()
        );

        assertEquals(true, result.get("success"));

        assertEquals(
                250,
                ((Number) result.get(
                        "processedItems"
                )).intValue()
        );
    }

    @Test
    void shouldFindAttemptByFencingToken() {

        Worker worker = createWorker(
                WorkerStatus.ONLINE, 4, 1
        );

        JobExecution execution = createExecution();

        ExecutionAttempt attempt = createAttempt(
                execution, worker, 1, 7L
        );

        reloadEntities();

        assertEquals(
                attempt.getId(),
                attemptRepository
                        .findByExecutionIdAndFencingToken(
                                execution.getId(),
                                7L
                        )
                        .orElseThrow()
                        .getId()
        );

        assertTrue(
                attemptRepository
                        .findByExecutionIdAndFencingToken(
                                execution.getId(),
                                6L
                        )
                        .isEmpty()
        );

        assertTrue(
                attemptRepository
                        .findByExecutionIdAndAttemptNumber(
                                execution.getId(),
                                1
                        )
                        .isPresent()
        );
    }

    @Test
    void shouldFilterAttemptsByWorkerInstance() {

        Worker first = createWorker(
                WorkerStatus.ONLINE, 4, 1
        );

        Worker second = createWorker(
                WorkerStatus.ONLINE, 4, 1
        );

        ExecutionAttempt firstAttempt =
                createAttempt(
                        createExecution(),
                        first,
                        1,
                        1L
                );

        ExecutionAttempt secondAttempt =
                createAttempt(
                        createExecution(),
                        second,
                        1,
                        1L
                );

        reloadEntities();

        List<Long> ids = attemptRepository
                .findByWorkerIdAndWorkerInstanceIdAndStatusOrderByStartedAtAscIdAsc(
                        first.getId(),
                        first.getInstanceId(),
                        AttemptStatus.RUNNING,
                        PageRequest.of(0, 100)
                )
                .stream()
                .map(ExecutionAttempt::getId)
                .toList();

        assertTrue(ids.contains(firstAttempt.getId()));
        assertFalse(ids.contains(secondAttempt.getId()));

        assertEquals(
                1L,
                attemptRepository.countByWorkerIdAndStatus(
                        first.getId(),
                        AttemptStatus.RUNNING
                )
        );
    }

    // ========================================
    // EXECUTION LEASE TESTS
    // ========================================

    @Test
    void shouldPersistActiveExecutionLease() {

        Worker worker = createWorker(
                WorkerStatus.ONLINE, 4, 1
        );

        JobExecution execution = createExecution();

        ExecutionAttempt attempt = createAttempt(
                execution, worker, 1, 1L
        );

        ExecutionLease lease = createLease(
                attempt, now.plusSeconds(60)
        );

        reloadEntities();

        ExecutionLease saved = leaseRepository
                .findByLeaseId(lease.getLeaseId())
                .orElseThrow();

        assertEquals(
                execution.getId(),
                saved.getExecutionId()
        );

        assertEquals(
                attempt.getId(),
                saved.getAttemptId()
        );

        assertEquals(
                worker.getId(),
                saved.getWorkerId()
        );

        assertEquals(
                worker.getInstanceId(),
                saved.getWorkerInstanceId()
        );

        assertEquals(1L, saved.getFencingToken());
        assertEquals(0L, saved.getRenewalCount());

        assertTrue(saved.isActive());
        assertTrue(saved.isValidAt(now));

        assertNull(saved.getReleasedAt());
    }

    @Test
    void shouldValidateLeaseOwnershipAndFencingToken() {

        Worker worker = createWorker(
                WorkerStatus.ONLINE, 4, 1
        );

        JobExecution execution = createExecution();

        ExecutionAttempt attempt = createAttempt(
                execution, worker, 1, 5L
        );

        ExecutionLease lease = createLease(
                attempt, now.plusSeconds(60)
        );

        reloadEntities();

        assertTrue(
                leaseRepository.findValidOwnedLease(
                        execution.getId(),
                        worker.getId(),
                        worker.getInstanceId(),
                        5L,
                        LeaseStatus.ACTIVE,
                        now
                ).isPresent()
        );

        assertTrue(
                leaseRepository.findValidOwnedLease(
                        execution.getId(),
                        worker.getId(),
                        worker.getInstanceId(),
                        4L,
                        LeaseStatus.ACTIVE,
                        now
                ).isEmpty()
        );

        assertTrue(
                leaseRepository.findValidOwnedLease(
                        execution.getId(),
                        worker.getId(),
                        UUID.randomUUID(),
                        5L,
                        LeaseStatus.ACTIVE,
                        now
                ).isEmpty()
        );

        ExecutionLease saved = leaseRepository
                .findById(lease.getId())
                .orElseThrow();

        assertTrue(
                saved.canBeUsedBy(
                        worker.getId(),
                        worker.getInstanceId(),
                        5L,
                        now
                )
        );

        assertFalse(
                saved.canBeUsedBy(
                        worker.getId(),
                        worker.getInstanceId(),
                        4L,
                        now
                )
        );
    }

    @Test
    void shouldRetrieveExpiredLeases() {

        Worker worker = createWorker(
                WorkerStatus.ONLINE, 4, 2
        );

        ExecutionAttempt expiredAttempt =
                createAttempt(
                        createExecution(),
                        worker,
                        1,
                        1L
                );

        ExecutionAttempt validAttempt =
                createAttempt(
                        createExecution(),
                        worker,
                        1,
                        1L
                );

        ExecutionLease expired = createLease(
                expiredAttempt,
                now
        );

        ExecutionLease valid = createLease(
                validAttempt,
                now.plusSeconds(60)
        );

        reloadEntities();

        List<Long> expiredIds = leaseRepository
                .findByStatusAndExpiresAtLessThanEqualOrderByExpiresAtAscIdAsc(
                        LeaseStatus.ACTIVE,
                        now,
                        PageRequest.of(0, 100)
                )
                .stream()
                .map(ExecutionLease::getId)
                .toList();

        assertTrue(expiredIds.contains(expired.getId()));
        assertFalse(expiredIds.contains(valid.getId()));

        ExecutionLease saved = leaseRepository
                .findById(expired.getId())
                .orElseThrow();

        assertTrue(saved.isExpiredAt(now));
        assertFalse(saved.isValidAt(now));

        assertTrue(
                leaseRepository.findValidOwnedLease(
                        expiredAttempt.getExecutionId(),
                        worker.getId(),
                        worker.getInstanceId(),
                        1L,
                        LeaseStatus.ACTIVE,
                        now
                ).isEmpty()
        );
    }

    @Test
    void shouldPersistLeaseRenewal() {

        Worker worker = createWorker(
                WorkerStatus.ONLINE, 4, 1
        );

        ExecutionAttempt attempt = createAttempt(
                createExecution(),
                worker,
                1,
                1L
        );

        ExecutionLease lease = createLease(
                attempt, now.plusSeconds(30)
        );

        long originalVersion = lease.getVersion();

        lease.setRenewedAt(now);

        lease.setExpiresAt(
                now.plusSeconds(120)
        );

        lease.setRenewalCount(1);

        reloadEntities();

        ExecutionLease saved = leaseRepository
                .findById(lease.getId())
                .orElseThrow();

        assertEquals(now, saved.getRenewedAt());

        assertEquals(
                now.plusSeconds(120),
                saved.getExpiresAt()
        );

        assertEquals(1L, saved.getRenewalCount());
        assertEquals(1L, saved.getFencingToken());

        assertTrue(
                saved.getVersion() > originalVersion
        );

        assertTrue(
                saved.isValidAt(now.plusSeconds(60))
        );
    }

    @Test
    void shouldPersistLeaseReleaseAndRejectFurtherUse() {

        Worker worker = createWorker(
                WorkerStatus.ONLINE, 4, 1
        );

        ExecutionAttempt attempt = createAttempt(
                createExecution(),
                worker,
                1,
                1L
        );

        ExecutionLease lease = createLease(
                attempt, now.plusSeconds(60)
        );

        lease.setStatus(LeaseStatus.RELEASED);
        lease.setReleasedAt(now);

        lease.setReleaseReason(
                "Execution completed"
        );

        reloadEntities();

        ExecutionLease saved = leaseRepository
                .findById(lease.getId())
                .orElseThrow();

        assertEquals(
                LeaseStatus.RELEASED,
                saved.getStatus()
        );

        assertEquals(now, saved.getReleasedAt());

        assertEquals(
                "Execution completed",
                saved.getReleaseReason()
        );

        assertFalse(saved.isActive());
        assertFalse(saved.isValidAt(now));

        assertFalse(
                saved.canBeUsedBy(
                        worker.getId(),
                        worker.getInstanceId(),
                        1L,
                        now
                )
        );

        assertTrue(
                leaseRepository
                        .findByExecutionIdAndStatus(
                                attempt.getExecutionId(),
                                LeaseStatus.ACTIVE
                        )
                        .isEmpty()
        );
    }
}
