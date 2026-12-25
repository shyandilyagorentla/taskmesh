package com.taskmesh.backend.integration;

import com.taskmesh.backend.deadletter.*;
import com.taskmesh.backend.entity.AppUser;
import com.taskmesh.backend.entity.JobExecution;
import com.taskmesh.backend.execution.*;

import com.taskmesh.common.domain.*;
import com.taskmesh.common.execution.*;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;

import org.springframework.http.MediaType;

import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.web.servlet.ResultActions;

import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.*;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

@SpringBootTest
@ActiveProfiles("test")
class DeadLetterRestIntegrationTest
        extends ExecutionOutcomeRegressionSupport {

    private static final String API =
            "/api/dead-letters";

    @Autowired
    private DeadLetterRepository deadLetters;

    private final List<Long> additionalUsers =
            new ArrayList<>();


    @Override
    @AfterEach
    void cleanupRegression() {

        // Remove executions and replay registry rows
        // before deleting users referenced by replay metadata.

        super.cleanupRegression();

        for (Long id : additionalUsers) {

            jdbcTemplate.update(
                    """
                    DELETE FROM audit_logs
                    WHERE actor_user_id = ?
                    """,
                    id
            );

            userRepository.deleteById(id);
        }
    }


    private AppUser createUser(
            UserRole role
    ) {

        AppUser user = new AppUser();

        user.setEmail(
                UUID.randomUUID()
                + "@taskmesh.test"
        );

        user.setFullName(
                "Dead-letter REST test user"
        );

        user.setPasswordHash(
                "test-only-password-hash"
        );

        user.setRole(role);

        user.setEnabled(true);

        user = userRepository.saveAndFlush(user);

        additionalUsers.add(user.getId());

        return user;
    }


    private String token(AppUser user) {

        return jwtService.issueAccessToken(user)
                .getTokenValue();
    }


    private ExecutionLifecycleService.ClaimedExecution
    failedExecution() {

        var job = createStoredJob(
                JobStatus.ACTIVE
        );

        Instant startedAt = Instant.now()

                .minusSeconds(30)

                .truncatedTo(ChronoUnit.MICROS);

        JobExecution execution =
                new JobExecution();

        execution.setJobId(job.getId());

        execution.setTriggeredBy(actor.getId());

        execution.setTriggerType(TriggerType.MANUAL);

        execution.setJobType(JobType.SIMULATION);

        execution.setPriority(JobPriority.NORMAL);

        execution.setPayload(
                Map.of("durationMs", 0)
        );

        execution.setTimeoutSeconds(120);

        execution.setMaxRetries(0);

        execution.setRetryDelaySeconds(15);

        execution.setScheduledAt(startedAt);

        execution.setAvailableAt(startedAt);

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

                                "Controlled REST test failure"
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


    private ResultActions replay(
            String accessToken,
            UUID executionId,
            UUID requestId,
            long version
    ) throws Exception {

        return mockMvc.perform(

                post(
                        API + "/{id}/replay",
                        executionId
                )

                .header(
                        "Authorization",
                        "Bearer " + accessToken
                )

                .contentType(
                        MediaType.APPLICATION_JSON
                )

                .content(
                        """
                        {
                            "requestId": "%s",
                            "expectedVersion": %d
                        }
                        """.formatted(
                                requestId,
                                version
                        )
                )
        );
    }


    private DeadLetterEntry registry(long id) {

        return deadLetters.findByExecutionRowId(id)
                .orElseThrow();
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


    private long auditCount(
            UUID executionId,
            String action
    ) {

        return jdbcTemplate.queryForObject(
                """
                SELECT COUNT(*)
                FROM audit_logs
                WHERE resource_type = 'EXECUTION'
                  AND resource_id = ?
                  AND action = ?
                """,

                Long.class,

                executionId.toString(),

                action
        );
    }


    @Test
    void shouldListAndRetrieveOwnedDeadLettersThroughRest()
            throws Exception {

        var claim = failedExecution();

        mockMvc.perform(
                get(API)

                        .header(
                                "Authorization",
                                "Bearer " + accessToken
                        )

                        .param("status", "OPEN")

                        .param(
                                "jobId",
                                claim.jobId().toString()
                        )
        )
                .andExpect(status().isOk())

                .andExpect(jsonPath("$.entries.length()")
                        .value(1))

                .andExpect(jsonPath("$.entries[0].executionId")
                        .value(claim.executionId().toString()))

                .andExpect(jsonPath("$.hasMore")
                        .value(false));

        mockMvc.perform(
                get(
                        API + "/{id}",
                        claim.executionId()
                )

                .header(
                        "Authorization",
                        "Bearer " + accessToken
                )
        )
                .andExpect(status().isOk())

                .andExpect(jsonPath("$.status")
                        .value("OPEN"))

                .andExpect(jsonPath("$.executionStatus")
                        .value("DEAD_LETTER"))

                .andExpect(jsonPath("$.failureCode")
                        .value("PERMANENT_FAILURE"))

                .andExpect(jsonPath("$.attemptCount")
                        .value(1))

                .andExpect(jsonPath("$.maximumAttempts")
                        .value(1))

                .andExpect(jsonPath("$.version")
                        .value(0))

                .andExpect(jsonPath("$.payload")
                        .doesNotExist())

                .andExpect(jsonPath("$.errorMessage")
                        .doesNotExist())

                .andExpect(jsonPath("$.executionRowId")
                        .doesNotExist());
    }


    @Test
    void shouldPaginateDeadLettersThroughPublicUuidCursor()
            throws Exception {

        var first = failedExecution();

        var second = failedExecution();

        var third = failedExecution();

        var ordered = deadLetters.findPage(
                DeadLetterStatus.OPEN,
                null,
                actor.getId(),
                null,
                100
        ).entries();

        assertEquals(3, ordered.size());

        UUID cursor = executionRepository.findById(
                ordered.get(1).executionRowId()
        ).orElseThrow().getExecutionId();

        UUID last = executionRepository.findById(
                ordered.get(2).executionRowId()
        ).orElseThrow().getExecutionId();

        mockMvc.perform(
                get(API)

                        .header(
                                "Authorization",
                                "Bearer " + accessToken
                        )

                        .param("limit", "2")
        )
                .andExpect(status().isOk())

                .andExpect(jsonPath("$.entries.length()")
                        .value(2))

                .andExpect(jsonPath("$.hasMore")
                        .value(true))

                .andExpect(jsonPath("$.nextCursor")
                        .value(cursor.toString()));

        mockMvc.perform(
                get(API)

                        .header(
                                "Authorization",
                                "Bearer " + accessToken
                        )

                        .param("limit", "2")

                        .param(
                                "afterExecutionId",
                                cursor.toString()
                        )
        )
                .andExpect(status().isOk())

                .andExpect(jsonPath("$.entries.length()")
                        .value(1))

                .andExpect(jsonPath("$.entries[0].executionId")
                        .value(last.toString()))

                .andExpect(jsonPath("$.hasMore")
                        .value(false));
    }


    @Test
    void shouldRejectUnauthenticatedDeadLetterRequests()
            throws Exception {

        var claim = failedExecution();

        mockMvc.perform(
                get(API)
        ).andExpect(status().isUnauthorized());

        mockMvc.perform(
                get(API + "/{id}", claim.executionId())
        ).andExpect(status().isUnauthorized());

        mockMvc.perform(

                post(
                        API + "/{id}/replay",
                        claim.executionId()
                )

                .contentType(MediaType.APPLICATION_JSON)

                .content("{}")

        ).andExpect(status().isUnauthorized());

        assertTrue(
                registry(claim.id()).isOpen()
        );

        assertEquals(
                1L,
                executionCount(claim.jobId())
        );
    }


    @Test
    void shouldRejectDisabledAccountWithPreviouslyIssuedToken()
            throws Exception {

        var claim = failedExecution();

        actor.setEnabled(false);

        actor = userRepository.saveAndFlush(actor);

        var result = mockMvc.perform(

                get(API)

                        .header(
                                "Authorization",
                                "Bearer " + accessToken
                        )

        ).andReturn();

        int responseStatus =
                result.getResponse().getStatus();

        assertTrue(
                responseStatus == 401
                || responseStatus == 403
        );

        var replayResult = replay(
                accessToken,
                claim.executionId(),
                UUID.randomUUID(),
                0
        ).andReturn();

        int replayStatus =
                replayResult.getResponse().getStatus();

        assertTrue(
                replayStatus == 401
                || replayStatus == 403
        );

        assertTrue(
                registry(claim.id()).isOpen()
        );
    }


    @Test
    void shouldAllowViewerReadsButRejectReplayThroughRest()
            throws Exception {

        var claim = failedExecution();

        actor.setRole(UserRole.VIEWER);

        actor = userRepository.saveAndFlush(actor);

        String viewerToken = token(actor);

        mockMvc.perform(

                get(API + "/{id}", claim.executionId())

                        .header(
                                "Authorization",
                                "Bearer " + viewerToken
                        )

        ).andExpect(status().isOk());

        replay(
                viewerToken,
                claim.executionId(),
                UUID.randomUUID(),
                0
        ).andExpect(status().isForbidden());

        assertEquals(
                1L,
                executionCount(claim.jobId())
        );

        assertTrue(
                registry(claim.id()).isOpen()
        );
    }


    @Test
    void shouldHideDeadLettersFromUnrelatedOperatorsThroughRest()
            throws Exception {

        var claim = failedExecution();

        String outsiderToken = token(
                createUser(UserRole.OPERATOR)
        );

        mockMvc.perform(

                get(API)

                        .header(
                                "Authorization",
                                "Bearer " + outsiderToken
                        )

        )
                .andExpect(status().isOk())

                .andExpect(jsonPath("$.entries.length()")
                        .value(0));

        mockMvc.perform(

                get(API + "/{id}", claim.executionId())

                        .header(
                                "Authorization",
                                "Bearer " + outsiderToken
                        )

        )
                .andExpect(status().isNotFound())

                .andExpect(jsonPath("$.errorCode")
                        .value("DEAD_LETTER_NOT_FOUND"));

        replay(
                outsiderToken,
                claim.executionId(),
                UUID.randomUUID(),
                0
        )
                .andExpect(status().isNotFound())

                .andExpect(jsonPath("$.errorCode")
                        .value("DEAD_LETTER_NOT_FOUND"));

        assertEquals(
                1L,
                executionCount(claim.jobId())
        );
    }


    @Test
    void shouldAllowAdministratorToReplayAnotherOwnersExecution()
            throws Exception {

        var claim = failedExecution();

        var administrator = createUser(
                UserRole.ADMIN
        );

        String adminToken = token(administrator);

        mockMvc.perform(

                get(API)

                        .header(
                                "Authorization",
                                "Bearer " + adminToken
                        )

                        .param(
                                "ownerId",
                                actor.getId().toString()
                        )

                        .param(
                                "jobId",
                                claim.jobId().toString()
                        )

        )
                .andExpect(status().isOk())

                .andExpect(jsonPath("$.entries.length()")
                        .value(1));

        replay(
                adminToken,
                claim.executionId(),
                UUID.randomUUID(),
                0
        )
                .andExpect(status().isCreated())

                .andExpect(jsonPath("$.duplicate")
                        .value(false));

        var entry = registry(claim.id());

        assertTrue(entry.isReplayed());

        assertEquals(
                administrator.getId(),
                entry.replayRequestedBy()
        );

        var replacement =
                executionRepository.findById(
                        entry.replayExecutionRowId()
                ).orElseThrow();

        assertEquals(
                administrator.getId(),
                replacement.getTriggeredBy()
        );

        assertEquals(
                2L,
                executionCount(claim.jobId())
        );
    }


    @Test
    void shouldCreateReplayOnceAndPersistBothAuditRecords()
            throws Exception {

        var claim = failedExecution();

        UUID requestId = UUID.randomUUID();

        replay(
                accessToken,
                claim.executionId(),
                requestId,
                0
        )
                .andExpect(status().isCreated())

                .andExpect(jsonPath("$.duplicate")
                        .value(false))

                .andExpect(jsonPath("$.version")
                        .value(1));

        var entry = registry(claim.id());

        var replacement = executionRepository
                .findById(
                        entry.replayExecutionRowId()
                ).orElseThrow();

        UUID replacementId =
                replacement.getExecutionId();

        replay(
                accessToken,
                claim.executionId(),
                requestId,
                0
        )
                .andExpect(status().isOk())

                .andExpect(jsonPath("$.duplicate")
                        .value(true))

                .andExpect(jsonPath("$.replayExecutionId")
                        .value(replacementId.toString()));

        assertEquals(
                2L,
                executionCount(claim.jobId())
        );

        assertEquals(
                entry,
                registry(claim.id())
        );

        assertEquals(
                1L,

                auditCount(
                        claim.executionId(),
                        "DEAD_LETTER_REPLAYED"
                )
        );

        assertEquals(
                1L,

                auditCount(
                        replacementId,
                        "EXECUTION_CREATED"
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
                          AND action = 'DEAD_LETTER_REPLAYED'
                          AND actor_user_id = ?
                          AND metadata ->> 'replayRequestId' = ?
                          AND metadata ->> 'replayExecutionId' = ?
                        """,

                        Long.class,

                        claim.executionId().toString(),

                        actor.getId(),

                        requestId.toString(),

                        replacementId.toString()
                )
        );

        assertEquals(
                ExecutionStatus.DEAD_LETTER,
                reload(claim).getStatus()
        );

        mockMvc.perform(

                get(API + "/{id}", claim.executionId())

                        .header(
                                "Authorization",
                                "Bearer " + accessToken
                        )

        )
                .andExpect(status().isOk())

                .andExpect(jsonPath("$.status")
                        .value("REPLAYED"))

                .andExpect(jsonPath("$.replayExecutionId")
                        .value(replacementId.toString()));
    }


    @Test
    void shouldReturnControlledReplayConflicts()
            throws Exception {

        var claim = failedExecution();

        var other = failedExecution();

        UUID requestId = UUID.randomUUID();

        replay(
                accessToken,
                claim.executionId(),
                requestId,
                99
        )
                .andExpect(status().isConflict())

                .andExpect(jsonPath("$.errorCode")
                        .value("DEAD_LETTER_VERSION_CONFLICT"));

        var job = jobRepository.findById(
                claim.jobId()
        ).orElseThrow();

        job.setStatus(JobStatus.PAUSED);

        jobRepository.saveAndFlush(job);

        replay(
                accessToken,
                claim.executionId(),
                requestId,
                0
        )
                .andExpect(status().isConflict())

                .andExpect(jsonPath("$.errorCode")
                        .value("DEAD_LETTER_JOB_NOT_ACTIVE"));

        assertEquals(
                1L,
                executionCount(claim.jobId())
        );

        // Reload the persisted optimistic locking version.
        job = jobRepository.findById(
                claim.jobId()
        ).orElseThrow();

        assertEquals(
                JobStatus.PAUSED,
                job.getStatus()
        );

        job.setStatus(JobStatus.ACTIVE);

        jobRepository.saveAndFlush(job);

        replay(
                accessToken,
                claim.executionId(),
                requestId,
                0
        ).andExpect(status().isCreated());

        replay(
                accessToken,
                claim.executionId(),
                UUID.randomUUID(),
                1
        )
                .andExpect(status().isConflict())

                .andExpect(jsonPath("$.errorCode")
                        .value("DEAD_LETTER_ALREADY_REPLAYED"));

        replay(
                accessToken,
                other.executionId(),
                requestId,
                0
        )
                .andExpect(status().isConflict())

                .andExpect(jsonPath("$.errorCode")
                        .value("DEAD_LETTER_REQUEST_CONFLICT"));

        assertTrue(
                registry(other.id()).isOpen()
        );

        assertEquals(
                1L,
                executionCount(other.jobId())
        );

        assertEquals(
                1L,

                auditCount(
                        claim.executionId(),
                        "DEAD_LETTER_REPLAYED"
                )
        );

        assertEquals(
                0L,

                auditCount(
                        other.executionId(),
                        "DEAD_LETTER_REPLAYED"
                )
        );
    }


    @Test
    void shouldRejectInvalidDeadLetterRestRequests()
            throws Exception {

        var claim = failedExecution();

        for (String body : List.of(

                "{}",

                """
                {"requestId":"%s"}
                """.formatted(UUID.randomUUID()),

                """
                {
                    "requestId":null,
                    "expectedVersion":0
                }
                """,

                """
                {
                    "requestId":"00000000-0000-0000-0000-000000000000",
                    "expectedVersion":0
                }
                """,

                """
                {
                    "requestId":"%s",
                    "expectedVersion":-1
                }
                """.formatted(UUID.randomUUID()),

                "{invalid-json"

        )) {

            mockMvc.perform(

                    post(
                            API + "/{id}/replay",
                            claim.executionId()
                    )

                    .header(
                            "Authorization",
                            "Bearer " + accessToken
                    )

                    .contentType(
                            MediaType.APPLICATION_JSON
                    )

                    .content(body)
            )
                    .andExpect(status().isBadRequest())

                    .andExpect(jsonPath("$.errorCode")
                            .value("INVALID_DEAD_LETTER_QUERY"));
        }

        mockMvc.perform(

                get(API)

                        .header(
                                "Authorization",
                                "Bearer " + accessToken
                        )

                        .param("limit", "101")

        )
                .andExpect(status().isBadRequest())

                .andExpect(jsonPath("$.errorCode")
                        .value("INVALID_DEAD_LETTER_QUERY"));

        mockMvc.perform(

                get(API)

                        .header(
                                "Authorization",
                                "Bearer " + accessToken
                        )

                        .param("status", "INVALID")

        ).andExpect(status().isBadRequest());

        mockMvc.perform(

                get(API + "/invalid-uuid")

                        .header(
                                "Authorization",
                                "Bearer " + accessToken
                        )

        ).andExpect(status().isBadRequest());

        mockMvc.perform(

                get(API + "/{id}", UUID.randomUUID())

                        .header(
                                "Authorization",
                                "Bearer " + accessToken
                        )

        ).andExpect(status().isNotFound());

        assertTrue(
                registry(claim.id()).isOpen()
        );

        assertEquals(
                1L,
                executionCount(claim.jobId())
        );

        assertEquals(
                0L,

                auditCount(
                        claim.executionId(),
                        "DEAD_LETTER_REPLAYED"
                )
        );
    }
}
