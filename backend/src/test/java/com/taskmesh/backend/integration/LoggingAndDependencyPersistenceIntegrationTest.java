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

import java.net.InetAddress;
import java.net.UnknownHostException;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

@SpringBootTest
@ActiveProfiles("test")
@Transactional
class LoggingAndDependencyPersistenceIntegrationTest {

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
    private JobDependencyRepository dependencyRepository;

    @Autowired
    private ExecutionLogRepository logRepository;

    @Autowired
    private AuditLogRepository auditRepository;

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

    private AppUser createUser() {

        AppUser user = new AppUser();

        user.setEmail(
                UUID.randomUUID() + "@taskmesh.test"
        );

        user.setFullName("Persistence Test User");
        user.setPasswordHash("test-only-password-hash");
        user.setRole(UserRole.OPERATOR);

        return userRepository.saveAndFlush(user);
    }

    private Job createJob(AppUser user) {

        Job job = new Job();

        job.setCreatedBy(user.getId());
        job.setName("Test Job " + UUID.randomUUID());
        job.setJobType(JobType.SIMULATION);
        job.setStatus(JobStatus.ACTIVE);

        job.setPayload(
                Map.of("durationSeconds", 5)
        );

        return jobRepository.saveAndFlush(job);
    }

    private JobDependency createDependency(
            Job dependent,
            Job prerequisite,
            AppUser user,
            DependencyType type,
            boolean enabled
    ) {

        JobDependency dependency =
                new JobDependency();

        dependency.setJobId(dependent.getId());

        dependency.setDependsOnJobId(
                prerequisite.getId()
        );

        dependency.setCreatedBy(user.getId());
        dependency.setDependencyType(type);
        dependency.setEnabled(enabled);

        return dependencyRepository.saveAndFlush(
                dependency
        );
    }

    private JobExecution createExecution() {

        AppUser user = createUser();
        Job job = createJob(user);

        JobExecution execution =
                new JobExecution();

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

        execution.setScheduledAt(now.minusSeconds(60));
        execution.setAvailableAt(now.minusSeconds(60));

        executionRepository.saveAndFlush(execution);

        execution.transitionTo(
                ExecutionStatus.QUEUED
        );

        execution.setQueuedAt(now.minusSeconds(50));

        entityManager.flush();

        execution.transitionTo(
                ExecutionStatus.RUNNING
        );

        execution.setStartedAt(now.minusSeconds(40));
        execution.setAttemptCount(1);

        return executionRepository.saveAndFlush(
                execution
        );
    }

    private ExecutionAttempt createAttempt(
            JobExecution execution
    ) {

        Worker worker = new Worker();

        worker.setWorkerId(
                "test-worker-" + UUID.randomUUID()
        );

        worker.setWorkerName("Logging Test Worker");
        worker.setSoftwareVersion("0.0.1");
        worker.setStatus(WorkerStatus.ONLINE);
        worker.setActiveJobs(1);

        worker.setRegisteredAt(
                now.minusSeconds(600)
        );

        worker.setLastHeartbeatAt(now);

        worker.setSupportedJobTypes(
                List.of(JobType.SIMULATION)
        );

        workerRepository.saveAndFlush(worker);

        ExecutionAttempt attempt =
                new ExecutionAttempt();

        attempt.setExecutionId(execution.getId());
        attempt.setWorkerId(worker.getId());

        attempt.setWorkerInstanceId(
                worker.getInstanceId()
        );

        attempt.setAttemptNumber(1);
        attempt.setFencingToken(1L);
        attempt.setStatus(AttemptStatus.RUNNING);
        attempt.setStartedAt(now.minusSeconds(40));

        return attemptRepository.saveAndFlush(attempt);
    }

    private ExecutionLog createLog(
            JobExecution execution,
            ExecutionAttempt attempt,
            LogLevel level,
            String message,
            Instant timestamp
    ) {

        ExecutionLog log = new ExecutionLog();

        log.setExecutionId(execution.getId());

        if (attempt != null) {
            log.setAttemptId(attempt.getId());
        }

        log.setLogLevel(level);
        log.setSource("integration-test");
        log.setMessage(message);
        log.setLoggedAt(timestamp);

        log.setContext(
                Map.of(
                        "environment", "test",
                        "processedItems", 100
                )
        );

        log.setCorrelationId(UUID.randomUUID());

        ExecutionLog saved = logRepository.save(log);

        entityManager.flush();

        return saved;
    }

    private AuditLog createAudit(
            AppUser user,
            String action,
            String resourceType,
            String resourceId,
            AuditOutcome outcome,
            Instant timestamp
    ) {

        AuditLog audit = new AuditLog();

        if (user != null) {

            audit.setActorType(AuditActorType.USER);
            audit.setActorUserId(user.getId());
            audit.setActorIdentifier(user.getEmail());

        } else {

            audit.setActorType(AuditActorType.SYSTEM);
            audit.setActorIdentifier("taskmesh-system");
        }

        audit.setAction(action);
        audit.setResourceType(resourceType);
        audit.setResourceId(resourceId);
        audit.setOutcome(outcome);
        audit.setOccurredAt(timestamp);

        audit.setDescription(
                "Integration test audit event"
        );

        audit.setMetadata(
                Map.of("environment", "test")
        );

        audit.setCorrelationId(UUID.randomUUID());

        return audit;
    }

    private AuditLog saveAudit(AuditLog audit) {

        AuditLog saved = auditRepository.save(audit);

        entityManager.flush();

        return saved;
    }

    private void reloadEntities() {

        entityManager.flush();
        entityManager.clear();
    }

    // ========================================
    // JOB DEPENDENCY TESTS
    // ========================================

    @Test
    void shouldPersistJobDependency() {

        AppUser user = createUser();

        Job prerequisite = createJob(user);
        Job dependent = createJob(user);

        JobDependency dependency =
                createDependency(
                        dependent,
                        prerequisite,
                        user,
                        DependencyType.ON_SUCCESS,
                        true
                );

        reloadEntities();

        JobDependency saved = dependencyRepository
                .findById(dependency.getId())
                .orElseThrow();

        assertEquals(
                dependent.getId(),
                saved.getJobId()
        );

        assertEquals(
                prerequisite.getId(),
                saved.getDependsOnJobId()
        );

        assertEquals(
                user.getId(),
                saved.getCreatedBy()
        );

        assertEquals(
                DependencyType.ON_SUCCESS,
                saved.getDependencyType()
        );

        assertTrue(saved.isEnabled());
        assertFalse(saved.isSelfDependency());

        assertNotNull(saved.getCreatedAt());
        assertEquals(0L, saved.getVersion());
    }

    @Test
    void shouldTraverseForwardDependencies() {

        AppUser user = createUser();

        Job first = createJob(user);
        Job second = createJob(user);
        Job dependent = createJob(user);

        createDependency(
                dependent,
                first,
                user,
                DependencyType.ON_SUCCESS,
                true
        );

        createDependency(
                dependent,
                second,
                user,
                DependencyType.ON_SUCCESS,
                true
        );

        reloadEntities();

        List<Long> prerequisiteIds =
                dependencyRepository
                        .findByJobIdAndEnabledTrueOrderByIdAsc(
                                dependent.getId()
                        )
                        .stream()
                        .map(JobDependency::getDependsOnJobId)
                        .toList();

        assertEquals(
                List.of(first.getId(), second.getId()),
                prerequisiteIds
        );

        assertEquals(
                2L,
                dependencyRepository.countByJobId(
                        dependent.getId()
                )
        );
    }

    @Test
    void shouldTraverseReverseDependencies() {

        AppUser user = createUser();

        Job prerequisite = createJob(user);
        Job firstDependent = createJob(user);
        Job secondDependent = createJob(user);

        createDependency(
                firstDependent,
                prerequisite,
                user,
                DependencyType.ON_SUCCESS,
                true
        );

        createDependency(
                secondDependent,
                prerequisite,
                user,
                DependencyType.ON_COMPLETION,
                true
        );

        reloadEntities();

        List<Long> dependentIds =
                dependencyRepository
                        .findByDependsOnJobIdAndEnabledTrueOrderByIdAsc(
                                prerequisite.getId()
                        )
                        .stream()
                        .map(JobDependency::getJobId)
                        .toList();

        assertEquals(
                List.of(
                        firstDependent.getId(),
                        secondDependent.getId()
                ),
                dependentIds
        );

        assertTrue(
                dependencyRepository
                        .existsByJobIdAndDependsOnJobId(
                                firstDependent.getId(),
                                prerequisite.getId()
                        )
        );
    }

    @Test
    void shouldEvaluatePersistedDependencyConditions() {

        AppUser user = createUser();

        Job prerequisite = createJob(user);
        Job first = createJob(user);
        Job second = createJob(user);

        JobDependency success = createDependency(
                first,
                prerequisite,
                user,
                DependencyType.ON_SUCCESS,
                true
        );

        JobDependency completion = createDependency(
                second,
                prerequisite,
                user,
                DependencyType.ON_COMPLETION,
                true
        );

        reloadEntities();

        JobDependency savedSuccess =
                dependencyRepository
                        .findById(success.getId())
                        .orElseThrow();

        JobDependency savedCompletion =
                dependencyRepository
                        .findById(completion.getId())
                        .orElseThrow();

        assertTrue(
                savedSuccess.isSatisfiedBy(
                        ExecutionStatus.SUCCEEDED
                )
        );

        assertFalse(
                savedSuccess.isSatisfiedBy(
                        ExecutionStatus.DEAD_LETTER
                )
        );

        assertTrue(
                savedCompletion.isSatisfiedBy(
                        ExecutionStatus.DEAD_LETTER
                )
        );

        assertTrue(
                savedCompletion.isSatisfiedBy(
                        ExecutionStatus.CANCELLED
                )
        );

        assertFalse(
                savedCompletion.isSatisfiedBy(
                        ExecutionStatus.RETRY_SCHEDULED
                )
        );
    }

    @Test
    void shouldExcludeDisabledDependencies() {

        AppUser user = createUser();

        Job dependent = createJob(user);
        Job prerequisite = createJob(user);

        JobDependency dependency =
                createDependency(
                        dependent,
                        prerequisite,
                        user,
                        DependencyType.ON_SUCCESS,
                        true
                );

        long originalVersion = dependency.getVersion();

        dependency.setEnabled(false);

        reloadEntities();

        JobDependency saved = dependencyRepository
                .findById(dependency.getId())
                .orElseThrow();

        assertFalse(saved.isEnabled());

        assertTrue(
                saved.getVersion() > originalVersion
        );

        assertTrue(
                saved.isSatisfiedBy(
                        ExecutionStatus.RUNNING
                )
        );

        assertTrue(
                dependencyRepository
                        .findByJobIdAndEnabledTrueOrderByIdAsc(
                                dependent.getId()
                        )
                        .isEmpty()
        );

        assertEquals(
                0L,
                dependencyRepository
                        .countByJobIdAndEnabledTrue(
                                dependent.getId()
                        )
        );
    }

    // ========================================
    // EXECUTION LOG TESTS
    // ========================================

    @Test
    void shouldPersistStructuredExecutionLog() {

        JobExecution execution = createExecution();

        ExecutionLog log = createLog(
                execution,
                null,
                LogLevel.INFO,
                "Execution started",
                now
        );

        reloadEntities();

        ExecutionLog saved = logRepository
                .findByLogId(log.getLogId())
                .orElseThrow();

        assertNotNull(saved.getId());
        assertNotNull(saved.getLogId());

        assertEquals(
                execution.getId(),
                saved.getExecutionId()
        );

        assertEquals(LogLevel.INFO, saved.getLogLevel());

        assertEquals(
                "Execution started",
                saved.getMessage()
        );

        assertEquals(
                "integration-test",
                saved.getSource()
        );

        assertEquals(
                "test",
                saved.getContext().get("environment")
        );

        assertEquals(
                100,
                ((Number) saved.getContext()
                        .get("processedItems")).intValue()
        );

        assertEquals(
                log.getCorrelationId(),
                saved.getCorrelationId()
        );

        assertEquals(now, saved.getLoggedAt());
        assertNotNull(saved.getCreatedAt());
    }

    @Test
    void shouldRetrieveLogsChronologically() {

        JobExecution execution = createExecution();

        ExecutionLog latest = createLog(
                execution,
                null,
                LogLevel.INFO,
                "Completed",
                now
        );

        ExecutionLog earliest = createLog(
                execution,
                null,
                LogLevel.INFO,
                "Started",
                now.minusSeconds(30)
        );

        ExecutionLog middle = createLog(
                execution,
                null,
                LogLevel.DEBUG,
                "Processing",
                now.minusSeconds(15)
        );

        reloadEntities();

        List<Long> actual = logRepository
                .findByExecutionIdOrderByLoggedAtAscIdAsc(
                        execution.getId(),
                        PageRequest.of(0, 10)
                )
                .stream()
                .map(ExecutionLog::getId)
                .toList();

        assertEquals(
                List.of(
                        earliest.getId(),
                        middle.getId(),
                        latest.getId()
                ),
                actual
        );
    }

    @Test
    void shouldFilterLogsBySeverity() {

        JobExecution execution = createExecution();

        createLog(
                execution,
                null,
                LogLevel.INFO,
                "Informational message",
                now
        );

        createLog(
                execution,
                null,
                LogLevel.WARN,
                "Warning message",
                now
        );

        ExecutionLog error = createLog(
                execution,
                null,
                LogLevel.ERROR,
                "Error message",
                now
        );

        reloadEntities();

        var results = logRepository
                .findByExecutionIdAndLogLevelIn(
                        execution.getId(),
                        List.of(
                                LogLevel.WARN,
                                LogLevel.ERROR
                        ),
                        PageRequest.of(0, 10)
                );

        assertEquals(2L, results.getTotalElements());

        assertTrue(
                results.getContent()
                        .stream()
                        .allMatch(log ->
                                log.meetsMinimumLevel(
                                        LogLevel.WARN
                                )
                        )
        );

        ExecutionLog savedError = logRepository
                .findById(error.getId())
                .orElseThrow();

        assertTrue(savedError.isError());

        assertEquals(
                1L,
                logRepository.countByExecutionIdAndLogLevel(
                        execution.getId(),
                        LogLevel.ERROR
                )
        );
    }

    @Test
    void shouldRetrieveAttemptSpecificLogs() {

        JobExecution execution = createExecution();

        ExecutionAttempt attempt =
                createAttempt(execution);

        ExecutionLog workerLog = createLog(
                execution,
                attempt,
                LogLevel.INFO,
                "Worker processing execution",
                now
        );

        createLog(
                execution,
                null,
                LogLevel.INFO,
                "Backend execution event",
                now
        );

        reloadEntities();

        var results = logRepository
                .findByAttemptIdOrderByLoggedAtAscIdAsc(
                        attempt.getId(),
                        PageRequest.of(0, 10)
                );

        assertEquals(1L, results.getTotalElements());

        ExecutionLog saved =
                results.getContent().getFirst();

        assertEquals(
                workerLog.getId(),
                saved.getId()
        );

        assertEquals(
                attempt.getId(),
                saved.getAttemptId()
        );

        assertEquals(
                execution.getId(),
                saved.getExecutionId()
        );

        assertEquals(
                2L,
                logRepository.countByExecutionId(
                        execution.getId()
                )
        );
    }

    @Test
    void shouldIgnoreOrmUpdatesToImmutableExecutionLog() {

        JobExecution execution = createExecution();

        ExecutionLog log = createLog(
                execution,
                null,
                LogLevel.INFO,
                "Original message",
                now
        );

        reloadEntities();

        ExecutionLog saved = logRepository
                .findById(log.getId())
                .orElseThrow();

        saved.setMessage("Modified message");
        saved.setLogLevel(LogLevel.ERROR);

        reloadEntities();

        ExecutionLog unchanged = logRepository
                .findById(log.getId())
                .orElseThrow();

        assertEquals(
                "Original message",
                unchanged.getMessage()
        );

        assertEquals(
                LogLevel.INFO,
                unchanged.getLogLevel()
        );
    }

    // ========================================
    // AUDIT LOG TESTS
    // ========================================

    @Test
    void shouldPersistUserAuditAndStateSnapshots() {

        AppUser user = createUser();

        AuditLog audit = createAudit(
                user,
                "JOB_ACTIVATED",
                "JOB",
                UUID.randomUUID().toString(),
                AuditOutcome.SUCCESS,
                now
        );

        audit.setPreviousState(
                Map.of("status", "DRAFT")
        );

        audit.setNewState(
                Map.of("status", "ACTIVE")
        );

        AuditLog saved = saveAudit(audit);

        reloadEntities();

        AuditLog actual = auditRepository
                .findByAuditId(saved.getAuditId())
                .orElseThrow();

        assertEquals(
                AuditActorType.USER,
                actual.getActorType()
        );

        assertEquals(
                user.getId(),
                actual.getActorUserId()
        );

        assertEquals(
                user.getEmail(),
                actual.getActorIdentifier()
        );

        assertEquals(
                "DRAFT",
                actual.getPreviousState().get("status")
        );

        assertEquals(
                "ACTIVE",
                actual.getNewState().get("status")
        );

        assertEquals(
                "test",
                actual.getMetadata().get("environment")
        );

        assertTrue(actual.isSuccessful());
        assertTrue(actual.isUserAction());
        assertFalse(actual.isDenied());
    }

    @Test
    void shouldPersistIpv4AndIpv6Addresses()
            throws UnknownHostException {

        AppUser user = createUser();

        InetAddress ipv4 = InetAddress.getByName(
                "192.0.2.10"
        );

        InetAddress ipv6 = InetAddress.getByName(
                "2001:db8::10"
        );

        AuditLog first = createAudit(
                user,
                "LOGIN",
                "AUTHENTICATION",
                null,
                AuditOutcome.SUCCESS,
                now
        );

        first.setIpAddress(ipv4);
        first.setUserAgent("Integration Test Client");

        AuditLog second = createAudit(
                user,
                "LOGIN",
                "AUTHENTICATION",
                null,
                AuditOutcome.SUCCESS,
                now
        );

        second.setIpAddress(ipv6);

        saveAudit(first);
        saveAudit(second);

        reloadEntities();

        AuditLog savedFirst = auditRepository
                .findById(first.getId())
                .orElseThrow();

        AuditLog savedSecond = auditRepository
                .findById(second.getId())
                .orElseThrow();

        assertEquals(ipv4, savedFirst.getIpAddress());
        assertEquals(ipv6, savedSecond.getIpAddress());

        assertEquals(
                "Integration Test Client",
                savedFirst.getUserAgent()
        );
    }

    @Test
    void shouldRetrieveResourceAuditHistory() {

        AppUser user = createUser();

        String resourceId =
                UUID.randomUUID().toString();

        AuditLog created = saveAudit(
                createAudit(
                        user,
                        "JOB_CREATED",
                        "JOB",
                        resourceId,
                        AuditOutcome.SUCCESS,
                        now.minusSeconds(60)
                )
        );

        AuditLog updated = saveAudit(
                createAudit(
                        user,
                        "JOB_UPDATED",
                        "JOB",
                        resourceId,
                        AuditOutcome.SUCCESS,
                        now.minusSeconds(30)
                )
        );

        AuditLog activated = saveAudit(
                createAudit(
                        user,
                        "JOB_ACTIVATED",
                        "JOB",
                        resourceId,
                        AuditOutcome.SUCCESS,
                        now
                )
        );

        reloadEntities();

        List<Long> actual = auditRepository
                .findByResourceTypeAndResourceIdOrderByOccurredAtDescIdDesc(
                        "JOB",
                        resourceId,
                        PageRequest.of(0, 10)
                )
                .stream()
                .map(AuditLog::getId)
                .toList();

        assertEquals(
                List.of(
                        activated.getId(),
                        updated.getId(),
                        created.getId()
                ),
                actual
        );
    }

    @Test
    void shouldRetrieveDeniedActionsAndSystemEvents() {

        AppUser user = createUser();

        AuditLog denied = saveAudit(
                createAudit(
                        user,
                        "ACCESS_DENIED",
                        "SECURITY",
                        UUID.randomUUID().toString(),
                        AuditOutcome.DENIED,
                        now
                )
        );

        AuditLog system = saveAudit(
                createAudit(
                        null,
                        "LEASE_RECOVERY",
                        "EXECUTION",
                        UUID.randomUUID().toString(),
                        AuditOutcome.SUCCESS,
                        now
                )
        );

        reloadEntities();

        var results = auditRepository
                .findByActionAndOutcome(
                        "ACCESS_DENIED",
                        AuditOutcome.DENIED,
                        PageRequest.of(0, 10)
                );

        assertTrue(
                results.getContent()
                        .stream()
                        .anyMatch(log ->
                                log.getId().equals(
                                        denied.getId()
                                )
                        )
        );

        AuditLog savedDenied = auditRepository
                .findById(denied.getId())
                .orElseThrow();

        assertTrue(savedDenied.isDenied());
        assertFalse(savedDenied.isSuccessful());

        AuditLog savedSystem = auditRepository
                .findById(system.getId())
                .orElseThrow();

        assertEquals(
                AuditActorType.SYSTEM,
                savedSystem.getActorType()
        );

        assertNull(savedSystem.getActorUserId());

        assertEquals(
                "taskmesh-system",
                savedSystem.getActorIdentifier()
        );
    }

    @Test
    void shouldIgnoreOrmUpdatesToImmutableAuditLog() {

        AppUser user = createUser();

        AuditLog audit = saveAudit(
                createAudit(
                        user,
                        "JOB_CREATED",
                        "JOB",
                        UUID.randomUUID().toString(),
                        AuditOutcome.SUCCESS,
                        now
                )
        );

        reloadEntities();

        AuditLog saved = auditRepository
                .findById(audit.getId())
                .orElseThrow();

        saved.setAction("MODIFIED_ACTION");
        saved.setOutcome(AuditOutcome.FAILURE);

        reloadEntities();

        AuditLog unchanged = auditRepository
                .findById(audit.getId())
                .orElseThrow();

        assertEquals(
                "JOB_CREATED",
                unchanged.getAction()
        );

        assertEquals(
                AuditOutcome.SUCCESS,
                unchanged.getOutcome()
        );
    }
}
