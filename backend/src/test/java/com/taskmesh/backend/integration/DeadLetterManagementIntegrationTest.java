package com.taskmesh.backend.integration;

import com.taskmesh.backend.deadletter.*;
import com.taskmesh.backend.entity.AppUser;
import com.taskmesh.backend.entity.JobExecution;

import com.taskmesh.backend.execution.*;

import com.taskmesh.common.domain.*;
import com.taskmesh.common.execution.*;

import org.junit.jupiter.api.Test;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;

import org.springframework.security.core.authority.SimpleGrantedAuthority;
import org.springframework.security.core.context.SecurityContextHolder;
import org.springframework.security.oauth2.jwt.Jwt;
import org.springframework.security.oauth2.server.resource.authentication.JwtAuthenticationToken;

import org.springframework.test.context.ActiveProfiles;

import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.function.Supplier;


import com.taskmesh.backend.event.LifecycleEventService;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;

import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicReference;

import static org.mockito.Mockito.*;
import static org.mockito.ArgumentMatchers.*;

import static org.junit.jupiter.api.Assertions.*;

@SpringBootTest
@ActiveProfiles("test")
class DeadLetterManagementIntegrationTest
        extends ExecutionOutcomeRegressionSupport {

    private static final Instant FAILED_AT =
            START.plusSeconds(5);

    @Autowired
    private DeadLetterManagementService management;

    @Autowired
    private DeadLetterReplayService replayService;

    @MockitoSpyBean
    private LifecycleEventService replayLifecycleEvents;



    @Autowired
    private DeadLetterRepository deadLetters;

    @Autowired
    private PlatformTransactionManager transactionManager;


    private ExecutionLifecycleService.ClaimedExecution
    deadLetter(JobHandlerException.Code code) {

        var claim = createClaim(0);

        assertEquals(
                ExecutionOutcomeService.Result.APPLIED,

                complete(
                        claim,

                        HandlerExecutionOutcome.failure(
                                code,
                                "Controlled management test failure"
                        )
                )
        );

        assertEquals(
                ExecutionStatus.DEAD_LETTER,
                reload(claim).getStatus()
        );

        return claim;
    }


    private AppUser createUser(
            UserRole role,
            boolean enabled
    ) {

        AppUser user = new AppUser();

        user.setEmail(
                UUID.randomUUID() + "@taskmesh.test"
        );

        user.setFullName(
                "Dead-letter authorization test"
        );

        user.setPasswordHash(
                "test-only-password-hash"
        );

        user.setRole(role);

        user.setEnabled(enabled);

        return userRepository.saveAndFlush(
                user
        );
    }


    private <T> T asUser(

            AppUser user,

            Supplier<T> action

    ) {

        var previousContext =
                SecurityContextHolder.getContext();

        var context =
                SecurityContextHolder.createEmptyContext();

        Jwt jwt = Jwt.withTokenValue(
                        "dead-letter-integration-test"
                )

                .header("alg", "RS256")

                .subject(
                        user.getId().toString()
                )

                .build();

        var authentication =
                new JwtAuthenticationToken(

                        jwt,

                        List.of(
                                new SimpleGrantedAuthority(
                                        "ROLE_"
                                        + user.getRole().name()
                                )
                        )
                );

        context.setAuthentication(
                authentication
        );

        SecurityContextHolder.setContext(
                context
        );

        try {

            return action.get();

        } finally {

            SecurityContextHolder.setContext(
                    previousContext
            );
        }
    }


    private DeadLetterException assertCode(

            DeadLetterException.Code code,

            org.junit.jupiter.api.function.Executable operation

    ) {

        var exception = assertThrows(
                DeadLetterException.class,
                operation
        );

        assertEquals(
                code,
                exception.getCode()
        );

        return exception;
    }


    private JobExecution createReplayTarget(
            long jobId
    ) {

        JobExecution execution =
                new JobExecution();

        execution.setJobId(jobId);

        execution.setTriggeredBy(actor.getId());

        execution.setTriggerType(
                TriggerType.MANUAL
        );

        execution.setJobType(
                JobType.SIMULATION
        );

        execution.setPriority(
                JobPriority.NORMAL
        );

        execution.setPayload(
                Map.of("durationMs", 0)
        );

        execution.setTimeoutSeconds(120);

        execution.setMaxRetries(2);

        execution.setRetryDelaySeconds(15);

        execution.setScheduledAt(
                FAILED_AT.plusSeconds(1)
        );

        execution.setAvailableAt(
                FAILED_AT.plusSeconds(1)
        );

        return executionRepository.saveAndFlush(
                execution
        );
    }


    @Test
    void shouldReturnAuthorizedDeadLetterManagementDetails() {

        var claim = deadLetter(
                JobHandlerException.Code.TRANSIENT_FAILURE
        );

        var original = reload(claim);

        var response = asUser(
                actor,

                () -> management.getByExecutionId(
                        claim.executionId()
                )
        );

        assertEquals(
                claim.executionId(),
                response.executionId()
        );

        assertEquals(
                claim.jobId().longValue(),
                response.jobId()
        );

        assertEquals(
                JobType.SIMULATION,
                response.jobType()
        );

        assertEquals(
                ExecutionEngine.LOCAL,
                response.executionEngine()
        );

        assertEquals(
                ExecutionStatus.DEAD_LETTER,
                response.executionStatus()
        );

        assertEquals(
                DeadLetterStatus.OPEN,
                response.status()
        );

        assertEquals(
                "TRANSIENT_FAILURE",
                response.failureCode()
        );

        assertEquals(
                1,
                response.attemptCount()
        );

        assertEquals(
                0,
                response.maxRetries()
        );

        assertEquals(
                1,
                response.maximumAttempts()
        );

        assertEquals(
                RetryStrategy.FIXED,
                response.retryStrategy()
        );

        assertEquals(
                15,
                response.retryDelaySeconds()
        );

        assertEquals(
                FAILED_AT,
                response.deadLetteredAt()
        );

        assertEquals(
                original.getVersion().longValue(),
                response.executionVersion()
        );

        assertEquals(
                0L,
                response.version()
        );

        assertNull(response.replayExecutionId());

        assertNull(response.replayRequestId());

        assertNull(response.replayedAt());

        assertEquals(
                original.getVersion(),
                reload(claim).getVersion()
        );
    }


    @Test
    void shouldClassifyTerminalFailuresWithoutExposingRawErrors() {

        for (var code : List.of(

                JobHandlerException.Code.INVALID_PAYLOAD,

                JobHandlerException.Code.HANDLER_NOT_FOUND,

                JobHandlerException.Code.PERMANENT_FAILURE,

                JobHandlerException.Code.TRANSIENT_FAILURE,

                JobHandlerException.Code.TIMED_OUT

        )) {

            var claim = deadLetter(code);

            var response = asUser(
                    actor,

                    () -> management.getByExecutionId(
                            claim.executionId()
                    )
            );

            assertEquals(
                    code.name(),
                    response.failureCode()
            );

            assertNotNull(
                    response.failureDescription()
            );

            assertFalse(
                    response.failureDescription()
                            .contains(
                                    "Controlled management test failure"
                            )
            );
        }

        var unknown = deadLetter(
                JobHandlerException.Code.PERMANENT_FAILURE
        );

        String sensitiveFixture =
                "UNRECOGNIZED: controlled-sensitive-value";

        jdbcTemplate.update(
                """
                UPDATE job_executions

                SET error_message = ?

                WHERE id = ?
                """,

                sensitiveFixture,

                unknown.id()
        );

        var response = asUser(
                actor,

                () -> management.getByExecutionId(
                        unknown.executionId()
                )
        );

        assertEquals(
                "UNKNOWN",
                response.failureCode()
        );

        assertFalse(
                response.toString()
                        .contains(
                                "controlled-sensitive-value"
                        )
        );
    }


    @Test
    void shouldHideDeadLettersFromUnrelatedOperators() {

        var claim = deadLetter(
                JobHandlerException.Code.PERMANENT_FAILURE
        );

        var outsider = createUser(
                UserRole.OPERATOR,
                true
        );

        try {

            asUser(outsider, () -> {

                assertCode(

                        DeadLetterException.Code
                                .DEAD_LETTER_NOT_FOUND,

                        () -> management.getByExecutionId(
                                claim.executionId()
                        )
                );

                var page = management.list(
                        null,
                        null,
                        null,
                        null,
                        100
                );

                assertTrue(page.entries().isEmpty());

                assertFalse(page.hasMore());

                assertCode(

                        DeadLetterException.Code
                                .DEAD_LETTER_NOT_FOUND,

                        () -> management.list(
                                null,
                                claim.jobId(),
                                null,
                                null,
                                100
                        )
                );

                assertCode(

                        DeadLetterException.Code
                                .DEAD_LETTER_FORBIDDEN,

                        () -> management.list(
                                null,
                                null,
                                actor.getId(),
                                null,
                                100
                        )
                );

                assertCode(

                        DeadLetterException.Code
                                .DEAD_LETTER_NOT_FOUND,

                        () -> management.list(
                                null,
                                null,
                                null,
                                claim.executionId(),
                                100
                        )
                );

                return null;
            });

        } finally {

            userRepository.deleteById(
                    outsider.getId()
            );
        }
    }


    @Test
    void shouldAllowAdministratorAccessAcrossJobOwners() {

        var claim = deadLetter(
                JobHandlerException.Code.PERMANENT_FAILURE
        );

        var administrator = createUser(
                UserRole.ADMIN,
                true
        );

        try {

            asUser(administrator, () -> {

                var response =
                        management.getByExecutionId(
                                claim.executionId()
                        );

                assertEquals(
                        claim.executionId(),
                        response.executionId()
                );

                var page = management.list(

                        DeadLetterStatus.OPEN,

                        claim.jobId(),

                        actor.getId(),

                        null,

                        100
                );

                assertEquals(
                        1,
                        page.entries().size()
                );

                assertEquals(
                        claim.executionId(),
                        page.entries()
                                .getFirst()
                                .executionId()
                );

                var excluded = management.list(

                        null,

                        claim.jobId(),

                        administrator.getId(),

                        null,

                        100
                );

                assertTrue(
                        excluded.entries().isEmpty()
                );

                return null;
            });

        } finally {

            userRepository.deleteById(
                    administrator.getId()
            );
        }
    }


    @Test
    void shouldAllowViewerReadAccessOnlyWithinOwnedJobs() {

        var claim = deadLetter(
                JobHandlerException.Code.PERMANENT_FAILURE
        );

        actor.setRole(UserRole.VIEWER);

        actor = userRepository.saveAndFlush(actor);

        asUser(actor, () -> {

            var response =
                    management.getByExecutionId(
                            claim.executionId()
                    );

            assertEquals(
                    claim.executionId(),
                    response.executionId()
            );

            var page = management.list(

                    DeadLetterStatus.OPEN,

                    null,

                    null,

                    null,

                    100
            );

            assertEquals(
                    1,
                    page.entries().size()
            );

            assertEquals(
                    claim.executionId(),
                    page.entries()
                            .getFirst()
                            .executionId()
            );

            assertCode(

                    DeadLetterException.Code
                            .DEAD_LETTER_FORBIDDEN,

                    () -> management.list(
                            null,
                            null,
                            actor.getId(),
                            null,
                            100
                    )
            );

            return null;
        });
    }


    @Test
    void shouldRejectDisabledAndUnauthenticatedUsers() {

        var claim = deadLetter(
                JobHandlerException.Code.TRANSIENT_FAILURE
        );

        actor.setEnabled(false);

        actor = userRepository.saveAndFlush(actor);

        asUser(actor, () -> {

            assertCode(

                    DeadLetterException.Code
                            .DEAD_LETTER_FORBIDDEN,

                    () -> management.getByExecutionId(
                            claim.executionId()
                    )
            );

            assertCode(

                    DeadLetterException.Code
                            .DEAD_LETTER_FORBIDDEN,

                    () -> management.list(
                            null,
                            null,
                            null,
                            null,
                            10
                    )
            );

            return null;
        });

        var previous =
                SecurityContextHolder.getContext();

        try {

            SecurityContextHolder.clearContext();

            assertThrows(
                    org.springframework.security.core
                            .AuthenticationException.class,

                    () -> management.getByExecutionId(
                            claim.executionId()
                    )
            );

        } finally {

            SecurityContextHolder.setContext(
                    previous
            );
        }
    }


    @Test
    void shouldPaginateManagementResponsesUsingPublicUuids() {

        var first = deadLetter(
                JobHandlerException.Code.PERMANENT_FAILURE
        );

        var second = deadLetter(
                JobHandlerException.Code.PERMANENT_FAILURE
        );

        var third = deadLetter(
                JobHandlerException.Code.PERMANENT_FAILURE
        );

        asUser(actor, () -> {

            var pageOne = management.list(

                    DeadLetterStatus.OPEN,

                    null,

                    null,

                    null,

                    2
            );

            assertEquals(

                    List.of(
                            third.executionId(),
                            second.executionId()
                    ),

                    pageOne.entries()
                            .stream()
                            .map(
                                    DeadLetterDtos
                                            .DeadLetterResponse
                                            ::executionId
                            )
                            .toList()
            );

            assertTrue(pageOne.hasMore());

            assertEquals(
                    second.executionId(),
                    pageOne.nextCursor()
            );

            var pageTwo = management.list(

                    DeadLetterStatus.OPEN,

                    null,

                    null,

                    pageOne.nextCursor(),

                    2
            );

            assertEquals(
                    1,
                    pageTwo.entries().size()
            );

            assertEquals(
                    first.executionId(),
                    pageTwo.entries()
                            .getFirst()
                            .executionId()
            );

            assertFalse(pageTwo.hasMore());

            assertNull(pageTwo.nextCursor());

            assertThrows(
                    UnsupportedOperationException.class,

                    () -> pageOne.entries().clear()
            );

            assertCode(

                    DeadLetterException.Code
                            .INVALID_DEAD_LETTER_QUERY,

                    () -> management.list(
                            null,
                            null,
                            null,
                            null,
                            101
                    )
            );

            assertCode(

                    DeadLetterException.Code
                            .INVALID_DEAD_LETTER_QUERY,

                    () -> management.getByExecutionId(
                            new UUID(0L, 0L)
                    )
            );

            assertCode(

                    DeadLetterException.Code
                            .DEAD_LETTER_NOT_FOUND,

                    () -> management.getByExecutionId(
                            UUID.randomUUID()
                    )
            );

            return null;
        });
    }


    @Test
    void shouldExposeReplayLineageUsingPublicExecutionIdentity() {

        var original = deadLetter(
                JobHandlerException.Code.TRANSIENT_FAILURE
        );

        var replacement =
                createReplayTarget(
                        original.jobId()
                );

        UUID requestId =
                UUID.randomUUID();

        new TransactionTemplate(
                transactionManager
        ).executeWithoutResult(transaction -> {

            assertTrue(
                    deadLetters.markReplayed(

                            original.id(),

                            replacement.getId(),

                            actor.getId(),

                            requestId,

                            FAILED_AT.plusSeconds(1),

                            0L
                    )
            );
        });

        asUser(actor, () -> {

            var response =
                    management.getByExecutionId(
                            original.executionId()
                    );

            assertEquals(
                    DeadLetterStatus.REPLAYED,
                    response.status()
            );

            assertEquals(
                    ExecutionStatus.DEAD_LETTER,
                    response.executionStatus()
            );

            assertEquals(
                    replacement.getExecutionId(),
                    response.replayExecutionId()
            );

            assertEquals(
                    requestId,
                    response.replayRequestId()
            );

            assertEquals(
                    actor.getId(),
                    response.replayRequestedBy()
            );

            assertEquals(
                    FAILED_AT.plusSeconds(1),
                    response.replayedAt()
            );

            assertEquals(
                    1L,
                    response.version()
            );

            var replayed = management.list(

                    DeadLetterStatus.REPLAYED,

                    original.jobId(),

                    null,

                    null,

                    10
            );

            assertEquals(
                    1,
                    replayed.entries().size()
            );

            assertEquals(
                    response,
                    replayed.entries().getFirst()
            );

            var open = management.list(

                    DeadLetterStatus.OPEN,

                    original.jobId(),

                    null,

                    null,

                    10
            );

            assertTrue(open.entries().isEmpty());

            return null;
        });
    }


    /*
     * Existing management fixtures use timestamps in
     * 2030. Replay uses the real database clock, so
     * create separate fixtures with past timestamps.
     */
    private ExecutionLifecycleService.ClaimedExecution
    createReplayableFailure() {

        var job = createStoredJob(
                JobStatus.ACTIVE
        );

        var execution =
                createReplayTarget(job.getId());

        Instant startedAt =
                Instant.now()
                        .minusSeconds(30)
                        .truncatedTo(
                                java.time.temporal.ChronoUnit.MICROS
                        );

        execution.setScheduledAt(startedAt);

        execution.setAvailableAt(startedAt);

        execution.setPayload(
                Map.of(
                        "durationMs", 0
                )
        );

        execution.setPriority(
                JobPriority.HIGH
        );

        execution.setMaxRetries(2);

        execution.setRetryStrategy(
                RetryStrategy.EXPONENTIAL
        );

        execution.setRetryDelaySeconds(15);

        execution.setRetryMaxDelaySeconds(60);

        execution.setRetryJitterPercent(25);

        execution = executionRepository
                .saveAndFlush(execution);

        assertTrue(
                lifecycleService.enqueue(

                        job.getId(),

                        execution.getId(),

                        startedAt
                )
        );

        var claim = lifecycleService.claim(

                job.getId(),

                execution.getId(),

                startedAt

        ).orElseThrow();

        assertEquals(

                ExecutionOutcomeService.Result.APPLIED,

                outcomeService.complete(

                        claim,

                        HandlerExecutionOutcome.failure(

                                JobHandlerException.Code
                                        .PERMANENT_FAILURE,

                                "Controlled replay fixture"
                        ),

                        startedAt.plusSeconds(1)
                )
        );

        assertEquals(
                ExecutionStatus.DEAD_LETTER,
                reload(claim).getStatus()
        );

        return claim;
    }


    private long executionCount(long jobId) {

        return jdbcTemplate.queryForObject(

                """
                SELECT COUNT(*)

                FROM job_executions

                WHERE job_id = ?
                """,

                Long.class,

                jobId
        );
    }


    private DeadLetterDtos.ReplayResponse replay(

            UUID originalExecutionId,

            UUID requestId,

            long version

    ) {

        return asUser(

                actor,

                () -> replayService.replay(

                        originalExecutionId,

                        new DeadLetterDtos.ReplayRequest(

                                requestId,

                                version
                        )
                )
        );
    }


    private DeadLetterEntry registry(long executionRowId) {

        return deadLetters.findByExecutionRowId(
                executionRowId
        ).orElseThrow();
    }


    private void assertOriginalUnchanged(

            JobExecution before,

            JobExecution after

    ) {

        assertEquals(
                before.getExecutionId(),
                after.getExecutionId()
        );

        assertEquals(
                before.getVersion(),
                after.getVersion()
        );

        assertEquals(
                before.getStatus(),
                after.getStatus()
        );

        assertEquals(
                before.getAttemptCount(),
                after.getAttemptCount()
        );

        assertEquals(
                before.getExecutionEngine(),
                after.getExecutionEngine()
        );

        assertEquals(
                before.getPayload(),
                after.getPayload()
        );

        assertEquals(
                before.getCompletedAt(),
                after.getCompletedAt()
        );

        assertEquals(
                before.getErrorMessage(),
                after.getErrorMessage()
        );
    }


    @Test
    void shouldReplayUsingOriginalExecutionSnapshot() {

        var claim = createReplayableFailure();

        var original = reload(claim);

        /*
         * Change the reusable job configuration.
         * Replay must use the original snapshot.
         */
        var job = jobRepository.findById(
                claim.jobId()
        ).orElseThrow();

        job.setPayload(
                Map.of("durationMs", 900)
        );

        job.setPriority(JobPriority.LOW);

        job.setMaxRetries(5);

        jobRepository.saveAndFlush(job);

        UUID requestId = UUID.randomUUID();

        var response = replay(

                claim.executionId(),

                requestId,

                0
        );

        assertFalse(response.duplicate());

        assertEquals(
                claim.executionId(),
                response.originalExecutionId()
        );

        assertNotEquals(

                claim.executionId(),

                response.replayExecutionId()
        );

        assertEquals(
                requestId,
                response.requestId()
        );

        assertEquals(
                1L,
                response.version()
        );

        assertEquals(
                2L,
                executionCount(claim.jobId())
        );

        var replacement =
                executionRepository.findByExecutionId(

                        response.replayExecutionId()

                ).orElseThrow();

        assertEquals(
                original.getJobId(),
                replacement.getJobId()
        );

        assertEquals(
                actor.getId(),
                replacement.getTriggeredBy()
        );

        assertEquals(
                TriggerType.MANUAL,
                replacement.getTriggerType()
        );

        assertEquals(
                ExecutionStatus.SCHEDULED,
                replacement.getStatus()
        );

        assertEquals(
                original.getPayload(),
                replacement.getPayload()
        );

        assertEquals(
                original.getJobType(),
                replacement.getJobType()
        );

        assertEquals(
                original.getPriority(),
                replacement.getPriority()
        );

        assertEquals(
                original.getTimeoutSeconds(),
                replacement.getTimeoutSeconds()
        );

        assertEquals(
                original.getMaxRetries(),
                replacement.getMaxRetries()
        );

        assertEquals(
                original.getRetryStrategy(),
                replacement.getRetryStrategy()
        );

        assertEquals(
                original.getRetryDelaySeconds(),
                replacement.getRetryDelaySeconds()
        );

        assertEquals(
                original.getRetryMaxDelaySeconds(),
                replacement.getRetryMaxDelaySeconds()
        );

        assertEquals(
                original.getRetryJitterPercent(),
                replacement.getRetryJitterPercent()
        );

        assertEquals(
                0,
                replacement.getAttemptCount()
        );

        assertNull(replacement.getExecutionEngine());

        assertNull(replacement.getScheduleId());

        assertNull(replacement.getStartedAt());

        assertNull(replacement.getCompletedAt());

        assertNull(replacement.getNextRetryAt());

        assertNull(replacement.getErrorMessage());

        assertNull(replacement.getResultPayload());

        assertNull(
                replacement.getCancellationRequestedAt()
        );

        assertEquals(
                response.replayedAt(),
                replacement.getScheduledAt()
        );

        assertEquals(
                response.replayedAt(),
                replacement.getAvailableAt()
        );

        var entry = registry(claim.id());

        assertTrue(entry.isReplayed());

        assertEquals(
                replacement.getId(),
                entry.replayExecutionRowId()
        );

        assertEquals(
                requestId,
                entry.replayRequestId()
        );

        assertEquals(
                actor.getId(),
                entry.replayRequestedBy()
        );

        assertEquals(
                original.getCompletedAt(),
                entry.deadLetteredAt()
        );

        assertOriginalUnchanged(
                original,
                reload(claim)
        );

        var details = asUser(
                actor,

                () -> management.getByExecutionId(
                        claim.executionId()
                )
        );

        assertEquals(
                replacement.getExecutionId(),
                details.replayExecutionId()
        );

        assertEquals(

                1L,

                jdbcTemplate.queryForObject(

                        """
                        SELECT COUNT(*)

                        FROM outbox_events

                        WHERE aggregate_type = 'EXECUTION'

                          AND aggregate_id = ?

                          AND event_type = 'EXECUTION_CREATED'
                        """,

                        Long.class,

                        replacement.getExecutionId()
                                   .toString()
                )
        );

        assertEquals(

                1L,

                jdbcTemplate.queryForObject(

                        """
                        SELECT COUNT(*)

                        FROM audit_logs

                        WHERE resource_type = 'EXECUTION'

                          AND resource_id = ?

                          AND action = 'EXECUTION_CREATED'

                          AND actor_user_id = ?
                        """,

                        Long.class,

                        replacement.getExecutionId()
                                   .toString(),

                        actor.getId()
                )
        );
    }


    @Test
    void shouldRejectStaleReplayVersionWithoutMutation() {

        var claim = createReplayableFailure();

        var original = reload(claim);

        var before = registry(claim.id());

        assertCode(

                DeadLetterException.Code
                        .DEAD_LETTER_VERSION_CONFLICT,

                () -> replay(

                        claim.executionId(),

                        UUID.randomUUID(),

                        1
                )
        );

        assertEquals(
                before,
                registry(claim.id())
        );

        assertEquals(
                1L,
                executionCount(claim.jobId())
        );

        assertOriginalUnchanged(
                original,
                reload(claim)
        );
    }


    @Test
    void shouldRejectReplayForInactiveParentJobs() {

        var claim = createReplayableFailure();

        var before = registry(claim.id());

        for (var status : List.of(

                JobStatus.PAUSED,

                JobStatus.ARCHIVED

        )) {

            var job = jobRepository.findById(
                    claim.jobId()
            ).orElseThrow();

            job.setStatus(status);

            jobRepository.saveAndFlush(job);

            assertCode(

                    DeadLetterException.Code
                            .DEAD_LETTER_JOB_NOT_ACTIVE,

                    () -> replay(

                            claim.executionId(),

                            UUID.randomUUID(),

                            0
                    )
            );

            assertEquals(
                    before,
                    registry(claim.id())
            );

            assertEquals(
                    1L,
                    executionCount(claim.jobId())
            );
        }
    }


    @Test
    void shouldRejectViewerReplayRequests() {

        var claim = createReplayableFailure();

        actor.setRole(UserRole.VIEWER);

        actor = userRepository.saveAndFlush(actor);

        assertThrows(

                org.springframework.security.access
                        .AccessDeniedException.class,

                () -> replay(

                        claim.executionId(),

                        UUID.randomUUID(),

                        0
                )
        );

        assertTrue(
                registry(claim.id()).isOpen()
        );

        assertEquals(
                1L,
                executionCount(claim.jobId())
        );
    }


    @Test
    void shouldRejectReplayFromUnrelatedOperator() {

        var claim = createReplayableFailure();

        var outsider = createUser(

                UserRole.OPERATOR,

                true
        );

        try {

            assertCode(

                    DeadLetterException.Code
                            .DEAD_LETTER_NOT_FOUND,

                    () -> asUser(

                            outsider,

                            () -> replayService.replay(

                                    claim.executionId(),

                                    new DeadLetterDtos.ReplayRequest(

                                            UUID.randomUUID(),

                                            0
                                    )
                            )
                    )
            );

            assertTrue(
                    registry(claim.id()).isOpen()
            );

            assertEquals(
                    1L,
                    executionCount(claim.jobId())
            );

        } finally {

            userRepository.deleteById(
                    outsider.getId()
            );
        }
    }


    @Test
    void shouldReturnExistingReplayForRepeatedRequest() {

        var claim = createReplayableFailure();

        UUID requestId = UUID.randomUUID();

        var first = replay(

                claim.executionId(),

                requestId,

                0
        );

        var before = registry(claim.id());

        var duplicate = replay(

                claim.executionId(),

                requestId,

                0
        );

        assertFalse(first.duplicate());

        assertTrue(duplicate.duplicate());

        assertEquals(

                first.replayExecutionId(),

                duplicate.replayExecutionId()
        );

        assertEquals(
                first.replayedAt(),
                duplicate.replayedAt()
        );

        assertEquals(
                first.version(),
                duplicate.version()
        );

        assertEquals(
                before,
                registry(claim.id())
        );

        assertEquals(
                2L,
                executionCount(claim.jobId())
        );

        assertCode(

                DeadLetterException.Code
                        .DEAD_LETTER_ALREADY_REPLAYED,

                () -> replay(

                        claim.executionId(),

                        UUID.randomUUID(),

                        1
                )
        );

        assertEquals(
                2L,
                executionCount(claim.jobId())
        );
    }


    @Test
    void shouldRejectReplayRequestReuseForDifferentExecution() {

        var first = createReplayableFailure();

        var second = createReplayableFailure();

        UUID requestId = UUID.randomUUID();

        replay(

                first.executionId(),

                requestId,

                0
        );

        var before = registry(second.id());

        assertCode(

                DeadLetterException.Code
                        .DEAD_LETTER_REQUEST_CONFLICT,

                () -> replay(

                        second.executionId(),

                        requestId,

                        0
                )
        );

        assertEquals(
                before,
                registry(second.id())
        );

        assertTrue(
                registry(second.id()).isOpen()
        );

        assertEquals(
                1L,
                executionCount(second.jobId())
        );
    }


    @Test
    void shouldRollbackReplayCreationAndLineageTogether() {

        var claim = createReplayableFailure();

        var original = reload(claim);

        var before = registry(claim.id());

        UUID requestId = UUID.randomUUID();

        var created =
                new java.util.concurrent.atomic.AtomicReference<
                        UUID>();

        new TransactionTemplate(
                transactionManager

        ).executeWithoutResult(transaction -> {

            var response = replay(

                    claim.executionId(),

                    requestId,

                    0
            );

            created.set(
                    response.replayExecutionId()
            );

            assertEquals(
                    2L,
                    executionCount(claim.jobId())
            );

            assertTrue(
                    registry(claim.id()).isReplayed()
            );

            transaction.setRollbackOnly();
        });

        assertNotNull(created.get());

        assertTrue(

                executionRepository.findByExecutionId(

                        created.get()

                ).isEmpty()
        );

        assertEquals(
                1L,
                executionCount(claim.jobId())
        );

        assertEquals(
                before,
                registry(claim.id())
        );

        assertTrue(

                deadLetters.findByReplayRequestId(

                        requestId

                ).isEmpty()
        );

        assertEquals(

                0L,

                jdbcTemplate.queryForObject(

                        """
                        SELECT COUNT(*)

                        FROM outbox_events

                        WHERE aggregate_type = 'EXECUTION'

                          AND aggregate_id = ?
                        """,

                        Long.class,

                        created.get().toString()
                )
        );

        assertEquals(

                0L,

                jdbcTemplate.queryForObject(

                        """
                        SELECT COUNT(*)

                        FROM audit_logs

                        WHERE resource_type = 'EXECUTION'

                          AND resource_id = ?
                        """,

                        Long.class,

                        created.get().toString()
                )
        );

        assertOriginalUnchanged(
                original,
                reload(claim)
        );

        var recovered = replay(

                claim.executionId(),

                requestId,

                0
        );

        assertFalse(recovered.duplicate());

        assertTrue(
                registry(claim.id()).isReplayed()
        );

        assertEquals(
                2L,
                executionCount(claim.jobId())
        );
    }



    private record ReplayAttempt(

            DeadLetterDtos.ReplayResponse response,

            DeadLetterException.Code error

    ) {

        boolean successful() {
            return response != null;
        }
    }


    private ReplayAttempt attemptReplay(
            Supplier<DeadLetterDtos.ReplayResponse> operation
    ) {

        try {

            return new ReplayAttempt(
                    operation.get(),
                    null
            );

        } catch (DeadLetterException exception) {

            return new ReplayAttempt(
                    null,
                    exception.getCode()
            );
        }
    }


    private List<ReplayAttempt> raceReplays(

            Supplier<DeadLetterDtos.ReplayResponse> first,

            Supplier<DeadLetterDtos.ReplayResponse> second

    ) throws Exception {

        CountDownLatch ready =
                new CountDownLatch(2);

        CountDownLatch start =
                new CountDownLatch(1);

        ExecutorService executor =
                Executors.newFixedThreadPool(2);

        try {

            Future<ReplayAttempt> firstResult =
                    executor.submit(() -> {

                        ready.countDown();

                        assertTrue(
                                start.await(10, TimeUnit.SECONDS)
                        );

                        return attemptReplay(first);
                    });

            Future<ReplayAttempt> secondResult =
                    executor.submit(() -> {

                        ready.countDown();

                        assertTrue(
                                start.await(10, TimeUnit.SECONDS)
                        );

                        return attemptReplay(second);
                    });

            assertTrue(
                    ready.await(10, TimeUnit.SECONDS)
            );

            start.countDown();

            return List.of(

                    firstResult.get(30, TimeUnit.SECONDS),

                    secondResult.get(30, TimeUnit.SECONDS)
            );

        } finally {

            start.countDown();

            executor.shutdownNow();

            assertTrue(
                    executor.awaitTermination(
                            30,
                            TimeUnit.SECONDS
                    )
            );
        }
    }


    private long replayCreationEventCount(UUID executionId) {

        return jdbcTemplate.queryForObject(
                """
                SELECT COUNT(*)

                FROM outbox_events

                WHERE aggregate_type = 'EXECUTION'

                  AND aggregate_id = ?

                  AND event_type = 'EXECUTION_CREATED'
                """,

                Long.class,

                executionId.toString()
        );
    }


    private long replayCreationAuditCount(UUID executionId) {

        return jdbcTemplate.queryForObject(
                """
                SELECT COUNT(*)

                FROM audit_logs

                WHERE resource_type = 'EXECUTION'

                  AND resource_id = ?

                  AND action = 'EXECUTION_CREATED'
                """,

                Long.class,

                executionId.toString()
        );
    }


    private void assertReplayRecordedExactlyOnce(

            ExecutionLifecycleService.ClaimedExecution original,

            DeadLetterDtos.ReplayResponse response

    ) {

        var entry = registry(original.id());

        assertTrue(entry.isReplayed());

        assertEquals(
                1L,
                entry.version()
        );

        assertEquals(
                response.requestId(),
                entry.replayRequestId()
        );

        var replacement = executionRepository
                .findByExecutionId(
                        response.replayExecutionId()
                ).orElseThrow();

        assertEquals(
                replacement.getId(),
                entry.replayExecutionRowId()
        );

        assertEquals(
                2L,
                executionCount(original.jobId())
        );

        assertEquals(
                ExecutionStatus.DEAD_LETTER,
                reload(original).getStatus()
        );

        assertEquals(
                0,
                replacement.getAttemptCount()
        );

        assertEquals(
                1L,
                replayCreationEventCount(
                        response.replayExecutionId()
                )
        );

        assertEquals(
                1L,
                replayCreationAuditCount(
                        response.replayExecutionId()
                )
        );
    }


    @Test
    void shouldDeduplicateConcurrentIdenticalReplayRequests()
            throws Exception {

        var claim = createReplayableFailure();

        var original = reload(claim);

        UUID requestId = UUID.randomUUID();

        var results = raceReplays(

                () -> replay(
                        claim.executionId(),
                        requestId,
                        0
                ),

                () -> replay(
                        claim.executionId(),
                        requestId,
                        0
                )
        );

        assertTrue(
                results.stream()
                        .allMatch(ReplayAttempt::successful)
        );

        var first = results.getFirst().response();

        var second = results.getLast().response();

        assertNotEquals(
                first.duplicate(),
                second.duplicate()
        );

        assertEquals(
                first.replayExecutionId(),
                second.replayExecutionId()
        );

        assertEquals(
                first.replayedAt(),
                second.replayedAt()
        );

        assertEquals(
                first.version(),
                second.version()
        );

        assertReplayRecordedExactlyOnce(
                claim,
                first
        );

        assertOriginalUnchanged(
                original,
                reload(claim)
        );
    }


    @Test
    void shouldAllowOnlyOneConcurrentReplayForOriginalExecution()
            throws Exception {

        var claim = createReplayableFailure();

        var original = reload(claim);

        UUID firstRequest = UUID.randomUUID();

        UUID secondRequest = UUID.randomUUID();

        var results = raceReplays(

                () -> replay(
                        claim.executionId(),
                        firstRequest,
                        0
                ),

                () -> replay(
                        claim.executionId(),
                        secondRequest,
                        0
                )
        );

        assertEquals(
                1L,

                results.stream()
                        .filter(ReplayAttempt::successful)
                        .count()
        );

        var winner = results.stream()
                .filter(ReplayAttempt::successful)
                .findFirst()
                .orElseThrow()
                .response();

        var loser = results.stream()
                .filter(result -> !result.successful())
                .findFirst()
                .orElseThrow();

        assertFalse(winner.duplicate());

        assertEquals(
                DeadLetterException.Code
                        .DEAD_LETTER_ALREADY_REPLAYED,

                loser.error()
        );

        UUID losingRequest =
                winner.requestId().equals(firstRequest)
                        ? secondRequest
                        : firstRequest;

        assertTrue(
                deadLetters.findByReplayRequestId(
                        losingRequest
                ).isEmpty()
        );

        assertReplayRecordedExactlyOnce(
                claim,
                winner
        );

        assertOriginalUnchanged(
                original,
                reload(claim)
        );
    }


    @Test
    void shouldSerializeSharedRequestIdentityAcrossDifferentJobs()
            throws Exception {

        var first = createReplayableFailure();

        var second = createReplayableFailure();

        var firstBefore = registry(first.id());

        var secondBefore = registry(second.id());

        UUID requestId = UUID.randomUUID();

        var results = raceReplays(

                () -> replay(
                        first.executionId(),
                        requestId,
                        0
                ),

                () -> replay(
                        second.executionId(),
                        requestId,
                        0
                )
        );

        assertEquals(
                1L,

                results.stream()
                        .filter(ReplayAttempt::successful)
                        .count()
        );

        var winner = results.stream()
                .filter(ReplayAttempt::successful)
                .findFirst()
                .orElseThrow()
                .response();

        var loser = results.stream()
                .filter(result -> !result.successful())
                .findFirst()
                .orElseThrow();

        assertEquals(
                DeadLetterException.Code
                        .DEAD_LETTER_REQUEST_CONFLICT,

                loser.error()
        );

        boolean firstWon =
                winner.originalExecutionId()
                        .equals(first.executionId());

        var winningClaim =
                firstWon ? first : second;

        var losingClaim =
                firstWon ? second : first;

        var losingBefore =
                firstWon ? secondBefore : firstBefore;

        assertReplayRecordedExactlyOnce(
                winningClaim,
                winner
        );

        assertEquals(
                losingBefore,
                registry(losingClaim.id())
        );

        assertTrue(
                registry(losingClaim.id()).isOpen()
        );

        assertEquals(
                1L,
                executionCount(losingClaim.jobId())
        );

        assertEquals(

                winningClaim.id().longValue(),

                deadLetters.findByReplayRequestId(
                        requestId
                ).orElseThrow().executionRowId()
        );
    }


    @Test
    void shouldAllowIndependentConcurrentReplays()
            throws Exception {

        var first = createReplayableFailure();

        var second = createReplayableFailure();

        UUID firstRequest = UUID.randomUUID();

        UUID secondRequest = UUID.randomUUID();

        var results = raceReplays(

                () -> replay(
                        first.executionId(),
                        firstRequest,
                        0
                ),

                () -> replay(
                        second.executionId(),
                        secondRequest,
                        0
                )
        );

        assertTrue(
                results.stream()
                        .allMatch(ReplayAttempt::successful)
        );

        var firstReplay =
                results.getFirst().response();

        var secondReplay =
                results.getLast().response();

        assertFalse(firstReplay.duplicate());

        assertFalse(secondReplay.duplicate());

        assertNotEquals(

                firstReplay.replayExecutionId(),

                secondReplay.replayExecutionId()
        );

        assertReplayRecordedExactlyOnce(
                first,
                firstReplay
        );

        assertReplayRecordedExactlyOnce(
                second,
                secondReplay
        );
    }


    @Test
    void shouldRejectReplayRequestReuseByDifferentActor() {

        var claim = createReplayableFailure();

        UUID requestId = UUID.randomUUID();

        var response = replay(
                claim.executionId(),
                requestId,
                0
        );

        var before = registry(claim.id());

        var administrator = createUser(
                UserRole.ADMIN,
                true
        );

        try {

            assertCode(

                    DeadLetterException.Code
                            .DEAD_LETTER_REQUEST_CONFLICT,

                    () -> asUser(

                            administrator,

                            () -> replayService.replay(

                                    claim.executionId(),

                                    new DeadLetterDtos.ReplayRequest(
                                            requestId,
                                            0
                                    )
                            )
                    )
            );

            assertEquals(
                    before,
                    registry(claim.id())
            );

            assertReplayRecordedExactlyOnce(
                    claim,
                    response
            );

        } finally {

            userRepository.deleteById(
                    administrator.getId()
            );
        }
    }


    @Test
    void shouldReturnExistingReplayAfterParentJobIsPaused() {

        var claim = createReplayableFailure();

        UUID requestId = UUID.randomUUID();

        var first = replay(
                claim.executionId(),
                requestId,
                0
        );

        var before = registry(claim.id());

        var job = jobRepository.findById(
                claim.jobId()
        ).orElseThrow();

        job.setStatus(JobStatus.PAUSED);

        jobRepository.saveAndFlush(job);

        /*
         * This is retrieval of the already committed
         * replay, not creation of another execution.
         */

        var duplicate = replay(
                claim.executionId(),
                requestId,
                0
        );

        assertTrue(duplicate.duplicate());

        assertEquals(
                first.replayExecutionId(),
                duplicate.replayExecutionId()
        );

        assertEquals(
                first.replayedAt(),
                duplicate.replayedAt()
        );

        assertEquals(
                before,
                registry(claim.id())
        );

        assertReplayRecordedExactlyOnce(
                claim,
                duplicate
        );
    }


    @Test
    void shouldRollbackReplayAfterCreationOutboxFailure() {

        var claim = createReplayableFailure();

        var original = reload(claim);

        var before = registry(claim.id());

        UUID requestId = UUID.randomUUID();

        AtomicReference<UUID> attemptedExecution =
                new AtomicReference<>();

        doAnswer(invocation -> {

            JobExecution replacement =
                    invocation.getArgument(
                            1,
                            JobExecution.class
                    );

            Object persistedEvent =
                    invocation.callRealMethod();

            UUID executionId =
                    replacement.getExecutionId();

            attemptedExecution.set(executionId);

            assertNotNull(persistedEvent);

            assertEquals(
                    2L,
                    executionCount(claim.jobId())
            );

            assertTrue(
                    registry(claim.id()).isReplayed()
            );

            assertEquals(
                    1L,
                    replayCreationEventCount(executionId)
            );

            assertEquals(
                    1L,
                    replayCreationAuditCount(executionId)
            );

            throw new IllegalStateException(
                    "Controlled replay outbox failure"
            );

        }).when(replayLifecycleEvents).appendExecution(

                eq(EventType.EXECUTION_CREATED),

                any(JobExecution.class),

                any(Instant.class)
        );

        try {

            var failure = assertThrows(

                    IllegalStateException.class,

                    () -> replay(
                            claim.executionId(),
                            requestId,
                            0
                    )
            );

            assertEquals(

                    "Controlled replay outbox failure",

                    failure.getMessage()
            );

            assertNotNull(
                    attemptedExecution.get()
            );

            assertEquals(
                    before,
                    registry(claim.id())
            );

            assertTrue(
                    registry(claim.id()).isOpen()
            );

            assertTrue(

                    executionRepository.findByExecutionId(

                            attemptedExecution.get()

                    ).isEmpty()
            );

            assertEquals(
                    1L,
                    executionCount(claim.jobId())
            );

            assertTrue(

                    deadLetters.findByReplayRequestId(
                            requestId
                    ).isEmpty()
            );

            assertEquals(

                    0L,

                    replayCreationEventCount(
                            attemptedExecution.get()
                    )
            );

            assertEquals(

                    0L,

                    replayCreationAuditCount(
                            attemptedExecution.get()
                    )
            );

            assertOriginalUnchanged(
                    original,
                    reload(claim)
            );

        } finally {

            doCallRealMethod()

                    .when(replayLifecycleEvents)

                    .appendExecution(

                            eq(EventType.EXECUTION_CREATED),

                            any(JobExecution.class),

                            any(Instant.class)
                    );
        }

        /*
         * The failed transaction must release
         * its advisory lock and request identity.
         */

        var recovered = replay(
                claim.executionId(),
                requestId,
                0
        );

        assertFalse(recovered.duplicate());

        assertReplayRecordedExactlyOnce(
                claim,
                recovered
        );
    }


    @Test
    void shouldRetainReplayRequestLockUntilTransactionCompletes() {

        var claim = createReplayableFailure();

        UUID requestId = UUID.randomUUID();

        String lockKey =
                "taskmesh.deadletter.replay:"
                        + requestId;

        String probeSql = """
                SELECT pg_try_advisory_xact_lock(
                    hashtextextended(
                        CAST(? AS text),
                        0
                    )
                )
                """;

        ExecutorService executor =
                Executors.newSingleThreadExecutor();

        try {

            new TransactionTemplate(
                    transactionManager

            ).executeWithoutResult(transaction -> {

                var response = replay(
                        claim.executionId(),
                        requestId,
                        0
                );

                assertFalse(response.duplicate());

                /*
                 * replay() returned, but the outer
                 * transaction has not yet committed.
                 *
                 * An independent database connection
                 * must be unable to acquire the lock.
                 */

                Boolean acquired = assertDoesNotThrow(

                        () -> executor.submit(

                                () -> jdbcTemplate.queryForObject(
                                        probeSql,
                                        Boolean.class,
                                        lockKey
                                )

                        ).get(10, TimeUnit.SECONDS)
                );

                assertEquals(
                        Boolean.FALSE,
                        acquired
                );

                assertTrue(
                        registry(claim.id()).isReplayed()
                );
            });

            // Commit releases the transaction lock.

            Boolean afterCommit = assertDoesNotThrow(

                    () -> executor.submit(

                            () -> jdbcTemplate.queryForObject(
                                    probeSql,
                                    Boolean.class,
                                    lockKey
                            )

                    ).get(10, TimeUnit.SECONDS)
            );

            assertEquals(
                    Boolean.TRUE,
                    afterCommit
            );

            assertTrue(
                    registry(claim.id()).isReplayed()
            );

        } finally {

            executor.shutdownNow();
        }
    }




    private int replayAuthorizationBackendPid() {

        return jdbcTemplate.queryForObject(
                "SELECT pg_backend_pid()",
                Integer.class
        );
    }

    private void configureReplayAuthorizationTimeouts() {

        jdbcTemplate.execute(
                "SET LOCAL lock_timeout = '15s'"
        );

        jdbcTemplate.execute(
                "SET LOCAL statement_timeout = '20s'"
        );
    }

    private void awaitReplayAuthorizationBlocking(
            int blockingPid,
            int waitingPid
    ) throws InterruptedException {

        assertNotEquals(
                blockingPid,
                waitingPid
        );

        long deadline = System.nanoTime()
                + TimeUnit.SECONDS.toNanos(10);

        while (System.nanoTime() < deadline) {

            Boolean blocked = jdbcTemplate.queryForObject(
                    """
                    SELECT CAST(? AS integer) =
                           ANY(
                               pg_blocking_pids(
                                   CAST(? AS integer)
                               )
                           )
                    """,
                    Boolean.class,
                    blockingPid,
                    waitingPid
            );

            if (Boolean.TRUE.equals(blocked)) {

                return;
            }

            Thread.sleep(20);
        }

        fail(
                "Expected PostgreSQL authorization contention"
        );
    }

    private void changeReplayActorAuthorization(
            boolean demote
    ) {

        int updated;

        if (demote) {

            updated = jdbcTemplate.update(
                    """
                    UPDATE app_users

                    SET role = 'VIEWER',
                        version = version + 1

                    WHERE id = ?
                      AND enabled = TRUE
                      AND role IN ('ADMIN', 'OPERATOR')
                    """,
                    actor.getId()
            );

        } else {

            updated = jdbcTemplate.update(
                    """
                    UPDATE app_users

                    SET enabled = FALSE,
                        version = version + 1

                    WHERE id = ?
                      AND enabled = TRUE
                    """,
                    actor.getId()
            );
        }

        assertEquals(1, updated);
    }

    private void verifyReplayAuthorizationRace(
            boolean replayFirst,
            boolean demote
    ) throws Exception {

        assertEquals(
                "taskmesh_test",

                jdbcTemplate.queryForObject(
                        "SELECT current_database()",
                        String.class
                )
        );

        var claim = createReplayableFailure();

        var original = reload(claim);

        var registryBefore = registry(claim.id());

        UUID requestId = UUID.randomUUID();

        var accountBefore = jdbcTemplate.queryForMap(
                """
                SELECT enabled, role, version
                FROM app_users
                WHERE id = ?
                """,
                actor.getId()
        );

        assertEquals(
                Boolean.TRUE,
                accountBefore.get("enabled")
        );

        assertTrue(
                List.of("ADMIN", "OPERATOR")
                        .contains(
                                accountBefore.get("role")
                        )
        );

        long accountVersion =
                ((Number) accountBefore.get("version"))
                        .longValue();

        var tx = new TransactionTemplate(
                transactionManager
        );

        tx.setPropagationBehavior(
                org.springframework.transaction
                        .TransactionDefinition
                        .PROPAGATION_REQUIRES_NEW
        );

        tx.setIsolationLevel(
                org.springframework.transaction
                        .TransactionDefinition
                        .ISOLATION_READ_COMMITTED
        );

        tx.setTimeout(30);

        var firstPid =
                new CompletableFuture<Integer>();

        var secondPid =
                new CompletableFuture<Integer>();

        var releaseFirst =
                new CountDownLatch(1);

        var replayResponse =
                new AtomicReference<
                        DeadLetterDtos.ReplayResponse
                >();

        Runnable replayOperation = () -> {

            // Existing JWT identity is intentionally
            // retained even if the database role changes.

            replayResponse.set(
                    replay(
                            claim.executionId(),
                            requestId,
                            0L
                    )
            );
        };

        Runnable accountOperation =
                () -> changeReplayActorAuthorization(
                        demote
                );

        Runnable firstOperation = replayFirst
                ? replayOperation
                : accountOperation;

        Runnable secondOperation = replayFirst
                ? accountOperation
                : replayOperation;

        ExecutorService executor =
                Executors.newFixedThreadPool(2);

        try {

            Future<?> first = executor.submit(
                    () -> tx.executeWithoutResult(
                            status -> {

                                try {

                                    configureReplayAuthorizationTimeouts();

                                    int pid =
                                            replayAuthorizationBackendPid();

                                    firstOperation.run();

                                    firstPid.complete(pid);

                                    try {

                                        assertTrue(
                                                releaseFirst.await(
                                                        20,
                                                        TimeUnit.SECONDS
                                                )
                                        );

                                    } catch (
                                            InterruptedException exception
                                    ) {

                                        Thread.currentThread()
                                                .interrupt();

                                        throw new IllegalStateException(
                                                "Replay race interrupted",
                                                exception
                                        );
                                    }

                                } catch (
                                        RuntimeException | Error failure
                                ) {

                                    firstPid.completeExceptionally(
                                            failure
                                    );

                                    throw failure;
                                }
                            }
                    )
            );

            int blockingPid = firstPid.get(
                    15,
                    TimeUnit.SECONDS
            );

            Future<?> second = executor.submit(
                    () -> tx.executeWithoutResult(
                            status -> {

                                configureReplayAuthorizationTimeouts();

                                secondPid.complete(
                                        replayAuthorizationBackendPid()
                                );

                                secondOperation.run();
                            }
                    )
            );

            int waitingPid = secondPid.get(
                    10,
                    TimeUnit.SECONDS
            );

            awaitReplayAuthorizationBlocking(
                    blockingPid,
                    waitingPid
            );

            assertFalse(
                    second.isDone(),
                    "Competing transaction must remain blocked"
            );

            releaseFirst.countDown();

            first.get(
                    20,
                    TimeUnit.SECONDS
            );

            if (replayFirst) {

                second.get(
                        20,
                        TimeUnit.SECONDS
                );

            } else {

                ExecutionException failure = assertThrows(
                        ExecutionException.class,

                        () -> second.get(
                                20,
                                TimeUnit.SECONDS
                        )
                );

                var rejection = assertInstanceOf(
                        DeadLetterException.class,

                        failure.getCause()
                );

                assertEquals(
                        DeadLetterException.Code
                                .DEAD_LETTER_FORBIDDEN,

                        rejection.getCode()
                );
            }

        } finally {

            releaseFirst.countDown();

            executor.shutdownNow();

            assertTrue(
                    executor.awaitTermination(
                            30,
                            TimeUnit.SECONDS
                    )
            );
        }

        var accountAfter = jdbcTemplate.queryForMap(
                """
                SELECT enabled, role, version
                FROM app_users
                WHERE id = ?
                """,
                actor.getId()
        );

        assertEquals(
                accountVersion + 1,

                ((Number) accountAfter.get("version"))
                        .longValue()
        );

        if (demote) {

            assertEquals(
                    "VIEWER",
                    accountAfter.get("role")
            );

            assertEquals(
                    Boolean.TRUE,
                    accountAfter.get("enabled")
            );

        } else {

            assertEquals(
                    Boolean.FALSE,
                    accountAfter.get("enabled")
            );

            assertEquals(
                    accountBefore.get("role"),
                    accountAfter.get("role")
            );
        }

        assertOriginalUnchanged(
                original,
                reload(claim)
        );

        if (replayFirst) {

            var response = replayResponse.get();

            assertNotNull(response);

            assertFalse(response.duplicate());

            assertEquals(
                    requestId,
                    response.requestId()
            );

            assertReplayRecordedExactlyOnce(
                    claim,
                    response
            );

            assertEquals(
                    1L,
                    dedicatedReplayEventCount(
                            claim.executionId()
                    )
            );

            assertEquals(
                    1L,
                    dedicatedReplayAuditCount(
                            claim.executionId()
                    )
            );

            // An existing replay request identifier
            // must never bypass current authorization.

            assertCode(
                    DeadLetterException.Code
                            .DEAD_LETTER_FORBIDDEN,

                    () -> replay(
                            claim.executionId(),
                            requestId,
                            0L
                    )
            );

            assertReplayRecordedExactlyOnce(
                    claim,
                    response
            );

            assertEquals(
                    1L,
                    dedicatedReplayEventCount(
                            claim.executionId()
                    )
            );

            assertEquals(
                    1L,
                    dedicatedReplayAuditCount(
                            claim.executionId()
                    )
            );

        } else {

            assertNull(replayResponse.get());

            assertEquals(
                    registryBefore,
                    registry(claim.id())
            );

            assertTrue(
                    registry(claim.id()).isOpen()
            );

            assertEquals(
                    1L,
                    executionCount(claim.jobId())
            );

            assertTrue(
                    deadLetters.findByReplayRequestId(
                            requestId
                    ).isEmpty()
            );

            assertEquals(
                    0L,
                    dedicatedReplayEventCount(
                            claim.executionId()
                    )
            );

            assertEquals(
                    0L,
                    dedicatedReplayAuditCount(
                            claim.executionId()
                    )
            );
        }
    }

    @Test
    void shouldRejectReplayAfterConcurrentAccountDeactivation()
            throws Exception {

        verifyReplayAuthorizationRace(
                false,
                false
        );
    }

    @Test
    void shouldRejectReplayAfterConcurrentRoleDemotion()
            throws Exception {

        verifyReplayAuthorizationRace(
                false,
                true
        );
    }

    @Test
    void shouldCommitAuthorizedReplayBeforeWaitingDeactivation()
            throws Exception {

        verifyReplayAuthorizationRace(
                true,
                false
        );
    }

    @Test
    void shouldCommitAuthorizedReplayBeforeWaitingRoleDemotion()
            throws Exception {

        verifyReplayAuthorizationRace(
                true,
                true
        );
    }


    private long dedicatedReplayEventCount(
            UUID originalExecutionId
    ) {

        return jdbcTemplate.queryForObject(

                """
                SELECT COUNT(*)

                FROM outbox_events

                WHERE aggregate_type = 'EXECUTION'

                  AND aggregate_id = ?

                  AND event_type =
                      'EXECUTION_DEAD_LETTER_REPLAYED'
                """,

                Long.class,

                originalExecutionId.toString()
        );
    }


    private long dedicatedReplayAuditCount(
            UUID originalExecutionId
    ) {

        return jdbcTemplate.queryForObject(

                """
                SELECT COUNT(*)

                FROM audit_logs

                WHERE resource_type = 'EXECUTION'

                  AND resource_id = ?

                  AND action = 'DEAD_LETTER_REPLAYED'
                """,

                Long.class,

                originalExecutionId.toString()
        );
    }


    @Test
    void shouldPersistDedicatedReplayLifecycleEvent() {

        var claim = createReplayableFailure();

        var original = reload(claim);

        UUID requestId = UUID.randomUUID();

        var response = replay(

                claim.executionId(),

                requestId,

                0
        );

        var event = jdbcTemplate.queryForMap(

                """
                SELECT

                    aggregate_type,

                    aggregate_id,

                    event_type,

                    event_version,

                    topic,

                    partition_key,

                    status,

                    occurred_at,

                    payload ->> 'executionId'
                        AS original_id,

                    payload ->> 'replayExecutionId'
                        AS replacement_id,

                    payload ->> 'jobId'
                        AS job_id,

                    payload ->> 'replayRequestId'
                        AS request_id,

                    payload ->> 'replayRequestedBy'
                        AS requested_by,

                    payload ->> 'deadLetteredAt'
                        AS dead_lettered_at,

                    payload ->> 'replayedAt'
                        AS replayed_at,

                    payload ->> 'deadLetterVersion'
                        AS registry_version

                FROM outbox_events

                WHERE aggregate_id = ?

                  AND event_type =
                      'EXECUTION_DEAD_LETTER_REPLAYED'
                """,

                claim.executionId().toString()
        );

        assertEquals(
                "EXECUTION",
                event.get("aggregate_type")
        );

        assertEquals(
                claim.executionId().toString(),
                event.get("aggregate_id")
        );

        assertEquals(
                "EXECUTION_DEAD_LETTER_REPLAYED",
                event.get("event_type")
        );

        assertEquals(
                1,
                event.get("event_version")
        );

        assertEquals(

                com.taskmesh.common.event.KafkaTopic
                        .EXECUTIONS.topicName(),

                event.get("topic")
        );

        assertEquals(
                claim.executionId().toString(),
                event.get("partition_key")
        );

        assertEquals(
                "PENDING",
                event.get("status")
        );

        assertEquals(
                claim.executionId().toString(),
                event.get("original_id")
        );

        assertEquals(
                response.replayExecutionId().toString(),
                event.get("replacement_id")
        );

        assertEquals(
                claim.jobId().toString(),
                event.get("job_id")
        );

        assertEquals(
                requestId.toString(),
                event.get("request_id")
        );

        assertEquals(
                actor.getId().toString(),
                event.get("requested_by")
        );

        assertEquals(
                original.getCompletedAt().toString(),
                event.get("dead_lettered_at")
        );

        assertEquals(
                response.replayedAt().toString(),
                event.get("replayed_at")
        );

        assertEquals(
                "1",
                event.get("registry_version")
        );

        assertEquals(
                1L,
                dedicatedReplayEventCount(
                        claim.executionId()
                )
        );

        assertEquals(
                1L,
                dedicatedReplayAuditCount(
                        claim.executionId()
                )
        );

        assertReplayRecordedExactlyOnce(
                claim,
                response
        );

        assertOriginalUnchanged(
                original,
                reload(claim)
        );
    }


    @Test
    void shouldNotDuplicateReplayLifecycleEvents() {

        var claim = createReplayableFailure();

        UUID requestId = UUID.randomUUID();

        var initial = replay(

                claim.executionId(),

                requestId,

                0
        );

        for (int attempt = 0; attempt < 3; attempt++) {

            var duplicate = replay(

                    claim.executionId(),

                    requestId,

                    0
            );

            assertTrue(duplicate.duplicate());

            assertEquals(

                    initial.replayExecutionId(),

                    duplicate.replayExecutionId()
            );
        }

        assertEquals(
                1L,
                dedicatedReplayEventCount(
                        claim.executionId()
                )
        );

        assertEquals(
                1L,
                dedicatedReplayAuditCount(
                        claim.executionId()
                )
        );

        assertReplayRecordedExactlyOnce(
                claim,
                initial
        );
    }


    @Test
    void shouldNotEmitReplayEventForRejectedRequest() {

        var claim = createReplayableFailure();

        var before = registry(claim.id());

        assertCode(

                DeadLetterException.Code
                        .DEAD_LETTER_VERSION_CONFLICT,

                () -> replay(

                        claim.executionId(),

                        UUID.randomUUID(),

                        10
                )
        );

        assertEquals(
                before,
                registry(claim.id())
        );

        assertEquals(
                1L,
                executionCount(claim.jobId())
        );

        assertEquals(
                0L,
                dedicatedReplayEventCount(
                        claim.executionId()
                )
        );

        assertEquals(
                0L,
                dedicatedReplayAuditCount(
                        claim.executionId()
                )
        );
    }


    @Test
    void shouldRollbackBothOutboxEventsAfterReplayEventFailure() {

        var claim = createReplayableFailure();

        var original = reload(claim);

        var before = registry(claim.id());

        UUID requestId = UUID.randomUUID();

        AtomicReference<UUID> replacementId =
                new AtomicReference<>();

        doAnswer(invocation -> {

            JobExecution replacement =
                    invocation.getArgument(
                            1,
                            JobExecution.class
                    );

            replacementId.set(
                    replacement.getExecutionId()
            );

            Object event =
                    invocation.callRealMethod();

            assertNotNull(event);

            assertEquals(
                    2L,
                    executionCount(claim.jobId())
            );

            assertTrue(
                    registry(claim.id()).isReplayed()
            );

            assertEquals(
                    1L,
                    dedicatedReplayEventCount(
                            claim.executionId()
                    )
            );

            assertEquals(
                    1L,
                    dedicatedReplayAuditCount(
                            claim.executionId()
                    )
            );

            assertEquals(
                    1L,
                    replayCreationEventCount(
                            replacementId.get()
                    )
            );

            assertEquals(
                    1L,
                    replayCreationAuditCount(
                            replacementId.get()
                    )
            );

            throw new IllegalStateException(
                    "Controlled replay lifecycle event failure"
            );

        }).when(replayLifecycleEvents)
                .appendDeadLetterReplay(

                        any(JobExecution.class),

                        any(JobExecution.class),

                        anyLong(),

                        any(UUID.class),

                        anyLong(),

                        any(Instant.class)
                );

        try {

            var failure = assertThrows(

                    IllegalStateException.class,

                    () -> replay(

                            claim.executionId(),

                            requestId,

                            0
                    )
            );

            assertEquals(

                    "Controlled replay lifecycle event failure",

                    failure.getMessage()
            );

            assertNotNull(replacementId.get());

            assertEquals(
                    before,
                    registry(claim.id())
            );

            assertEquals(
                    1L,
                    executionCount(claim.jobId())
            );

            assertTrue(

                    executionRepository.findByExecutionId(

                            replacementId.get()

                    ).isEmpty()
            );

            assertEquals(
                    0L,
                    dedicatedReplayEventCount(
                            claim.executionId()
                    )
            );

            assertEquals(
                    0L,
                    dedicatedReplayAuditCount(
                            claim.executionId()
                    )
            );

            assertEquals(
                    0L,
                    replayCreationEventCount(
                            replacementId.get()
                    )
            );

            assertEquals(
                    0L,
                    replayCreationAuditCount(
                            replacementId.get()
                    )
            );

            assertTrue(

                    deadLetters.findByReplayRequestId(

                            requestId

                    ).isEmpty()
            );

            assertOriginalUnchanged(
                    original,
                    reload(claim)
            );

        } finally {

            doCallRealMethod()

                    .when(replayLifecycleEvents)

                    .appendDeadLetterReplay(

                            any(JobExecution.class),

                            any(JobExecution.class),

                            anyLong(),

                            any(UUID.class),

                            anyLong(),

                            any(Instant.class)
                    );
        }

        var recovered = replay(

                claim.executionId(),

                requestId,

                0
        );

        assertFalse(recovered.duplicate());

        assertEquals(
                1L,
                dedicatedReplayEventCount(
                        claim.executionId()
                )
        );

        assertEquals(
                1L,
                dedicatedReplayAuditCount(
                        claim.executionId()
                )
        );

        assertReplayRecordedExactlyOnce(
                claim,
                recovered
        );
    }



    private JobExecution replayReplacement(
            DeadLetterDtos.ReplayResponse response
    ) {

        return executionRepository.findByExecutionId(
                response.replayExecutionId()
        ).orElseThrow();
    }


    private ExecutionLifecycleService.ClaimedExecution
    claimReplacement(
            DeadLetterDtos.ReplayResponse response
    ) {

        var replacement = replayReplacement(response);

        Instant availableAt =
                replacement.getAvailableAt();

        assertTrue(
                lifecycleService.enqueue(
                        replacement.getJobId(),
                        replacement.getId(),
                        availableAt
                )
        );

        return lifecycleService.claim(
                replacement.getJobId(),
                replacement.getId(),
                availableAt
        ).orElseThrow();
    }


    @Test
    void shouldCompleteReplayedExecutionSuccessfully() {

        var originalClaim = createReplayableFailure();

        var original = reload(originalClaim);

        UUID requestId = UUID.randomUUID();

        var response = replay(
                originalClaim.executionId(),
                requestId,
                0
        );

        assertReplayRecordedExactlyOnce(
                originalClaim,
                response
        );

        var originalRegistry =
                registry(originalClaim.id());

        var replacementClaim =
                claimReplacement(response);

        assertEquals(
                1,
                replacementClaim.attemptNumber()
        );

        assertEquals(
                ExecutionOutcomeService.Result.APPLIED,

                outcomeService.complete(
                        replacementClaim,

                        HandlerExecutionOutcome.success(
                                JobHandlerResult.success(
                                        Map.of("recovered", true)
                                )
                        ),

                        replacementClaim.startedAt()
                                .plusSeconds(1)
                )
        );

        var completed = reload(replacementClaim);

        assertEquals(
                ExecutionStatus.SUCCEEDED,
                completed.getStatus()
        );

        assertEquals(
                ExecutionEngine.LOCAL,
                completed.getExecutionEngine()
        );

        assertEquals(
                1,
                completed.getAttemptCount()
        );

        assertNull(completed.getErrorMessage());

        assertNotNull(completed.getCompletedAt());

        assertTrue(
                deadLetters.findByExecutionRowId(
                        completed.getId()
                ).isEmpty()
        );

        assertEquals(
                originalRegistry,
                registry(originalClaim.id())
        );

        assertOriginalUnchanged(
                original,
                reload(originalClaim)
        );

        // Repeating the original replay request after
        // successful completion must not create another job.

        var duplicate = replay(
                originalClaim.executionId(),
                requestId,
                0
        );

        assertTrue(duplicate.duplicate());

        assertEquals(
                response.replayExecutionId(),
                duplicate.replayExecutionId()
        );

        assertEquals(
                2L,
                executionCount(originalClaim.jobId())
        );

        assertEquals(
                1L,
                dedicatedReplayEventCount(
                        originalClaim.executionId()
                )
        );

        assertEquals(
                1L,
                dedicatedReplayAuditCount(
                        originalClaim.executionId()
                )
        );
    }


    @Test
    void shouldGiveReplayedExecutionIndependentRetryBudget() {

        var originalClaim = createReplayableFailure();

        var original = reload(originalClaim);

        var response = replay(
                originalClaim.executionId(),
                UUID.randomUUID(),
                0
        );

        var replacement = replayReplacement(response);

        assertEquals(
                0,
                replacement.getAttemptCount()
        );

        assertEquals(
                2,
                replacement.getMaxRetries()
        );

        var current = claimReplacement(response);

        for (int attempt = 1; attempt <= 3; attempt++) {

            assertEquals(
                    attempt,
                    current.attemptNumber()
            );

            Instant finishedAt =
                    current.startedAt().plusSeconds(1);

            assertEquals(
                    ExecutionOutcomeService.Result.APPLIED,

                    outcomeService.complete(
                            current,

                            HandlerExecutionOutcome.failure(
                                    JobHandlerException.Code
                                            .TRANSIENT_FAILURE,

                                    "Controlled replay retry failure"
                            ),

                            finishedAt
                    )
            );

            var failed = reload(current);

            assertEquals(
                    attempt,
                    failed.getAttemptCount()
            );

            if (attempt == 3) {

                assertEquals(
                        ExecutionStatus.DEAD_LETTER,
                        failed.getStatus()
                );

                assertNotNull(failed.getCompletedAt());

                assertNull(failed.getNextRetryAt());

                assertTrue(
                        registry(failed.getId()).isOpen()
                );

                break;
            }

            assertEquals(
                    ExecutionStatus.FAILED,
                    failed.getStatus()
            );

            assertTrue(
                    deadLetters.findByExecutionRowId(
                            failed.getId()
                    ).isEmpty()
            );

            assertTrue(
                    lifecycleService.scheduleRetry(
                            current.jobId(),
                            current.id(),
                            finishedAt
                    )
            );

            var scheduled = reload(current);

            assertEquals(
                    ExecutionStatus.RETRY_SCHEDULED,
                    scheduled.getStatus()
            );

            Instant dueAt =
                    scheduled.getNextRetryAt();

            assertNotNull(dueAt);

            assertFalse(
                    lifecycleService.requeueRetry(
                            current.jobId(),
                            current.id(),
                            dueAt.minusNanos(1000)
                    )
            );

            assertTrue(
                    lifecycleService.requeueRetry(
                            current.jobId(),
                            current.id(),
                            dueAt
                    )
            );

            current = lifecycleService.claim(
                    current.jobId(),
                    current.id(),
                    dueAt
            ).orElseThrow();
        }

        var exhausted = reload(current);

        assertEquals(
                ExecutionStatus.DEAD_LETTER,
                exhausted.getStatus()
        );

        assertEquals(
                3,
                exhausted.getAttemptCount()
        );

        assertEquals(
                ExecutionEngine.LOCAL,
                exhausted.getExecutionEngine()
        );

        assertEquals(
                2L,
                executionCount(originalClaim.jobId())
        );

        assertTrue(
                registry(originalClaim.id()).isReplayed()
        );

        assertTrue(
                registry(exhausted.getId()).isOpen()
        );

        assertOriginalUnchanged(
                original,
                reload(originalClaim)
        );
    }


    @Test
    void shouldPreserveIndependentReplayGenerations() {

        var firstClaim = createReplayableFailure();

        var firstOriginal = reload(firstClaim);

        UUID firstRequestId = UUID.randomUUID();

        var firstReplay = replay(
                firstClaim.executionId(),
                firstRequestId,
                0
        );

        var secondClaim =
                claimReplacement(firstReplay);

        /*
         * Complete at the current attempt timestamp so
         * the fixture does not introduce a future terminal
         * timestamp relative to the database clock.
         */
        assertEquals(
                ExecutionOutcomeService.Result.APPLIED,

                outcomeService.complete(
                        secondClaim,

                        HandlerExecutionOutcome.failure(
                                JobHandlerException.Code
                                        .PERMANENT_FAILURE,

                                "Controlled second-generation failure"
                        ),

                        secondClaim.startedAt()
                )
        );

        var secondOriginal = reload(secondClaim);

        assertEquals(
                ExecutionStatus.DEAD_LETTER,
                secondOriginal.getStatus()
        );

        var firstRegistry =
                registry(firstClaim.id());

        assertTrue(firstRegistry.isReplayed());

        assertTrue(
                registry(secondClaim.id()).isOpen()
        );

        UUID secondRequestId = UUID.randomUUID();

        var secondReplay = replay(
                secondClaim.executionId(),
                secondRequestId,
                0
        );

        var third = replayReplacement(secondReplay);

        assertEquals(
                3L,
                executionCount(firstClaim.jobId())
        );

        assertNotEquals(
                firstClaim.executionId(),
                third.getExecutionId()
        );

        assertNotEquals(
                secondClaim.executionId(),
                third.getExecutionId()
        );

        assertEquals(
                firstRegistry,
                registry(firstClaim.id())
        );

        assertEquals(
                secondOriginal.getId(),
                firstRegistry.replayExecutionRowId()
        );

        var secondRegistry =
                registry(secondClaim.id());

        assertTrue(secondRegistry.isReplayed());

        assertEquals(
                third.getId(),
                secondRegistry.replayExecutionRowId()
        );

        assertEquals(
                secondRequestId,
                secondRegistry.replayRequestId()
        );

        assertEquals(
                ExecutionStatus.SCHEDULED,
                third.getStatus()
        );

        assertEquals(
                0,
                third.getAttemptCount()
        );

        assertNull(third.getExecutionEngine());

        assertEquals(
                1L,
                dedicatedReplayEventCount(
                        firstClaim.executionId()
                )
        );

        assertEquals(
                1L,
                dedicatedReplayEventCount(
                        secondClaim.executionId()
                )
        );

        assertEquals(
                1L,
                dedicatedReplayAuditCount(
                        firstClaim.executionId()
                )
        );

        assertEquals(
                1L,
                dedicatedReplayAuditCount(
                        secondClaim.executionId()
                )
        );

        assertOriginalUnchanged(
                firstOriginal,
                reload(firstClaim)
        );

        assertOriginalUnchanged(
                secondOriginal,
                reload(secondClaim)
        );

        // The original request still points to generation B,
        // not the most recently created generation C.

        var duplicate = replay(
                firstClaim.executionId(),
                firstRequestId,
                0
        );

        assertTrue(duplicate.duplicate());

        assertEquals(
                secondClaim.executionId(),
                duplicate.replayExecutionId()
        );

        assertEquals(
                3L,
                executionCount(firstClaim.jobId())
        );
    }


    @Test
    void shouldPreventReplacementExecutionWhileParentIsPaused() {

        var claim = createReplayableFailure();

        var response = replay(
                claim.executionId(),
                UUID.randomUUID(),
                0
        );

        var replacement = replayReplacement(response);

        var before = registry(claim.id());

        var job = jobRepository.findById(
                claim.jobId()
        ).orElseThrow();

        job.setStatus(JobStatus.PAUSED);

        jobRepository.saveAndFlush(job);

        Instant dueAt =
                replacement.getAvailableAt();

        assertFalse(
                lifecycleService.enqueue(
                        replacement.getJobId(),
                        replacement.getId(),
                        dueAt
                )
        );

        assertTrue(
                lifecycleService.claim(
                        replacement.getJobId(),
                        replacement.getId(),
                        dueAt
                ).isEmpty()
        );

        var paused = replayReplacement(response);

        assertEquals(
                ExecutionStatus.SCHEDULED,
                paused.getStatus()
        );

        assertEquals(
                replacement.getVersion(),
                paused.getVersion()
        );

        assertEquals(
                0,
                paused.getAttemptCount()
        );

        assertEquals(
                before,
                registry(claim.id())
        );

        job = jobRepository.findById(
                claim.jobId()
        ).orElseThrow();

        job.setStatus(JobStatus.ACTIVE);

        jobRepository.saveAndFlush(job);

        var resumed = claimReplacement(response);

        assertEquals(
                replacement.getId(),
                resumed.id()
        );

        assertEquals(
                1,
                resumed.attemptNumber()
        );

        assertEquals(
                before,
                registry(claim.id())
        );

        assertEquals(
                2L,
                executionCount(claim.jobId())
        );
    }


    @Test
    void shouldNotRegisterCancelledReplacementAsDeadLetter() {

        var originalClaim = createReplayableFailure();

        var original = reload(originalClaim);

        var response = replay(
                originalClaim.executionId(),
                UUID.randomUUID(),
                0
        );

        var before = registry(originalClaim.id());

        var replacementClaim =
                claimReplacement(response);

        assertEquals(
                ExecutionOutcomeService.Result.APPLIED,

                outcomeService.complete(
                        replacementClaim,

                        HandlerExecutionOutcome.failure(
                                JobHandlerException.Code.CANCELLED,

                                "Controlled replay cancellation"
                        ),

                        replacementClaim.startedAt()
                                .plusSeconds(1)
                )
        );

        var cancelled = reload(replacementClaim);

        assertEquals(
                ExecutionStatus.CANCELLED,
                cancelled.getStatus()
        );

        assertNotNull(cancelled.getCompletedAt());

        assertNull(cancelled.getNextRetryAt());

        assertTrue(
                deadLetters.findByExecutionRowId(
                        cancelled.getId()
                ).isEmpty()
        );

        assertEquals(
                before,
                registry(originalClaim.id())
        );

        assertEquals(
                1L,
                dedicatedReplayEventCount(
                        originalClaim.executionId()
                )
        );

        assertOriginalUnchanged(
                original,
                reload(originalClaim)
        );
    }

}
