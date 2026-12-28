package com.taskmesh.backend.integration;

import com.taskmesh.common.execution.HandlerExecutionOutcome;

import com.taskmesh.backend.entity.JobExecution;
import com.taskmesh.backend.execution.*;

import com.taskmesh.common.domain.*;
import com.taskmesh.common.execution.*;

import org.junit.jupiter.api.Test;

import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.ActiveProfiles;

import java.util.Collections;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

@SpringBootTest
@ActiveProfiles("test")
class ExecutionOutcomeIntegrationTest
        extends ExecutionOutcomeRegressionSupport {

    private HandlerExecutionOutcome success() {

        return HandlerExecutionOutcome.success(
                JobHandlerResult.success(
                        Map.of(
                                "processed", true,
                                "count", 10
                        )
                )
        );
    }

    private HandlerExecutionOutcome failure(
            JobHandlerException.Code code
    ) {

        return HandlerExecutionOutcome.failure(
                code,
                "Controlled integration test failure"
        );
    }

    @Test
    void shouldPersistSuccessfulExecutionResult() {

        var claim = createClaim(2);

        assertEquals(
                ExecutionOutcomeService.Result.APPLIED,
                complete(claim, success())
        );

        JobExecution persisted = reload(claim);

        assertEquals(
                ExecutionStatus.SUCCEEDED,
                persisted.getStatus()
        );

        assertEquals(
                START.plusSeconds(5),
                persisted.getCompletedAt()
        );

        assertEquals(1, persisted.getAttemptCount());

        assertEquals(
                claim.version() + 1,
                persisted.getVersion()
        );

        assertNull(persisted.getErrorMessage());

        assertNull(persisted.getNextRetryAt());

        Map<?, ?> output =
                (Map<?, ?>) persisted.getResultPayload();

        assertEquals(true, output.get("processed"));

        assertEquals(
                10,
                ((Number) output.get("count"))
                        .intValue()
        );

        assertEquals(
                1L,
                auditCount(
                        claim,
                        "EXECUTION_SUCCEEDED"
                )
        );
    }

    @Test
    void shouldDeadLetterPermanentAndInvalidPayloadFailures() {

        for (var code : new JobHandlerException.Code[]{
                JobHandlerException.Code.INVALID_PAYLOAD,
                JobHandlerException.Code.HANDLER_NOT_FOUND,
                JobHandlerException.Code.PERMANENT_FAILURE
        }) {

            var claim = createClaim(2);

            assertEquals(
                    ExecutionOutcomeService.Result.APPLIED,
                    complete(claim, failure(code))
            );

            JobExecution persisted = reload(claim);

            assertEquals(
                    ExecutionStatus.DEAD_LETTER,
                    persisted.getStatus()
            );

            assertEquals(
                    START.plusSeconds(5),
                    persisted.getCompletedAt()
            );

            assertTrue(
                    persisted.getErrorMessage()
                            .startsWith(code.name() + ":")
            );

            assertNull(persisted.getResultPayload());

            assertNull(persisted.getNextRetryAt());

            assertEquals(
                    1L,
                    auditCount(
                            claim,
                            "EXECUTION_DEAD_LETTERED"
                    )
            );
        }
    }

    @Test
    void shouldRetainRetryableTransientFailure() {

        var claim = createClaim(2);

        assertEquals(
                ExecutionOutcomeService.Result.APPLIED,
                complete(
                        claim,
                        failure(
                                JobHandlerException.Code.TRANSIENT_FAILURE
                        )
                )
        );

        JobExecution persisted = reload(claim);

        assertEquals(
                ExecutionStatus.FAILED,
                persisted.getStatus()
        );

        assertNull(persisted.getCompletedAt());

        assertNull(persisted.getNextRetryAt());

        assertNull(persisted.getResultPayload());

        assertEquals(
                1L,
                auditCount(
                        claim,
                        "EXECUTION_FAILED"
                )
        );

        String retryPending =
                jdbcTemplate.queryForObject(
                        """
                        SELECT metadata ->> 'retryPending'
                        FROM audit_logs
                        WHERE resource_type = 'EXECUTION'
                          AND resource_id = ?
                          AND action = 'EXECUTION_FAILED'
                        """,
                        String.class,
                        claim.executionId().toString()
                );

        assertEquals("true", retryPending);
    }

    @Test
    void shouldRetainRetryableTimeout() {

        var claim = createClaim(2);

        assertEquals(
                ExecutionOutcomeService.Result.APPLIED,
                complete(
                        claim,
                        failure(
                                JobHandlerException.Code.TIMED_OUT
                        )
                )
        );

        JobExecution persisted = reload(claim);

        assertEquals(
                ExecutionStatus.TIMED_OUT,
                persisted.getStatus()
        );

        assertNull(persisted.getCompletedAt());

        assertNull(persisted.getNextRetryAt());

        assertTrue(
                persisted.getErrorMessage()
                        .startsWith("TIMED_OUT:")
        );

        assertEquals(
                1L,
                auditCount(
                        claim,
                        "EXECUTION_TIMED_OUT"
                )
        );
    }

    @Test
    void shouldDeadLetterWhenAttemptBudgetIsExhausted() {

        for (var code : new JobHandlerException.Code[]{
                JobHandlerException.Code.TRANSIENT_FAILURE,
                JobHandlerException.Code.TIMED_OUT
        }) {

            // Zero retries permits exactly one attempt.
            var claim = createClaim(0);

            assertEquals(1, claim.attemptNumber());

            assertEquals(
                    ExecutionOutcomeService.Result.APPLIED,
                    complete(claim, failure(code))
            );

            JobExecution persisted = reload(claim);

            assertEquals(
                    ExecutionStatus.DEAD_LETTER,
                    persisted.getStatus()
            );

            assertNotNull(
                    persisted.getCompletedAt()
            );

            assertEquals(
                    1L,
                    auditCount(
                            claim,
                            "EXECUTION_DEAD_LETTERED"
                    )
            );
        }
    }

    @Test
    void shouldPersistCancelledExecution() {

        var claim = createClaim(2);

        assertEquals(
                ExecutionOutcomeService.Result.APPLIED,
                complete(
                        claim,
                        failure(
                                JobHandlerException.Code.CANCELLED
                        )
                )
        );

        JobExecution persisted = reload(claim);

        assertEquals(
                ExecutionStatus.CANCELLED,
                persisted.getStatus()
        );

        assertEquals(
                START.plusSeconds(5),
                persisted.getCancellationRequestedAt()
        );

        assertEquals(
                START.plusSeconds(5),
                persisted.getCompletedAt()
        );

        assertNull(persisted.getResultPayload());

        assertEquals(
                1L,
                auditCount(
                        claim,
                        "EXECUTION_CANCELLED"
                )
        );
    }

    @Test
    void shouldIgnoreDuplicateCompletionRequests() {

        var claim = createClaim(2);

        assertEquals(
                ExecutionOutcomeService.Result.APPLIED,
                complete(claim, success())
        );

        long version = reload(claim).getVersion();

        assertEquals(
                ExecutionOutcomeService.Result.STALE_OR_MISSING,
                complete(
                        claim,
                        failure(
                                JobHandlerException.Code.PERMANENT_FAILURE
                        )
                )
        );

        JobExecution persisted = reload(claim);

        assertEquals(
                ExecutionStatus.SUCCEEDED,
                persisted.getStatus()
        );

        assertEquals(version, persisted.getVersion());

        assertEquals(
                1L,
                auditCount(
                        claim,
                        "EXECUTION_SUCCEEDED"
                )
        );

        assertEquals(
                0L,
                auditCount(
                        claim,
                        "EXECUTION_DEAD_LETTERED"
                )
        );
    }

    private ExecutionLifecycleService.ClaimedExecution
    modifiedClaim(
            ExecutionLifecycleService.ClaimedExecution claim,
            UUID executionId,
            int attemptNumber,
            long version
    ) {

        return new ExecutionLifecycleService.ClaimedExecution(
                claim.id(),
                executionId,
                claim.jobId(),
                claim.jobType(),
                claim.priority(),
                claim.payload(),
                claim.timeoutSeconds(),
                attemptNumber,
                claim.maxRetries(),
                claim.retryDelaySeconds(),
                claim.startedAt(),
                version
        );
    }

    @Test
    void shouldRejectStaleClaimIdentityAttemptAndVersion() {

        var claim = createClaim(2);

        var invalidClaims = java.util.List.of(

                modifiedClaim(
                        claim,
                        UUID.randomUUID(),
                        claim.attemptNumber(),
                        claim.version()
                ),

                modifiedClaim(
                        claim,
                        claim.executionId(),
                        claim.attemptNumber() + 1,
                        claim.version()
                ),

                modifiedClaim(
                        claim,
                        claim.executionId(),
                        claim.attemptNumber(),
                        claim.version() + 1
                )
        );

        for (var invalidClaim : invalidClaims) {

            assertEquals(
                    ExecutionOutcomeService.Result.STALE_OR_MISSING,
                    complete(
                            invalidClaim,
                            success()
                    )
            );
        }

        JobExecution persisted = reload(claim);

        assertEquals(
                ExecutionStatus.RUNNING,
                persisted.getStatus()
        );

        assertEquals(
                claim.version(),
                persisted.getVersion()
        );

        assertNull(persisted.getResultPayload());

        assertEquals(
                0L,
                auditCount(
                        claim,
                        "EXECUTION_SUCCEEDED"
                )
        );
    }

    @Test
    void shouldAllowCompletionAfterParentJobIsArchived() {

        var claim = createClaim(2);

        var job = jobRepository
                .findById(claim.jobId())
                .orElseThrow();

        job.setStatus(JobStatus.ARCHIVED);

        jobRepository.saveAndFlush(job);

        assertEquals(
                ExecutionOutcomeService.Result.APPLIED,
                complete(claim, success())
        );

        assertEquals(
                ExecutionStatus.SUCCEEDED,
                reload(claim).getStatus()
        );
    }

    private void assertRejectedResult(
            ExecutionLifecycleService.ClaimedExecution claim,
            Map<String, Object> output
    ) {

        assertEquals(
                ExecutionOutcomeService.Result.APPLIED,
                complete(
                        claim,
                        HandlerExecutionOutcome.success(
                                JobHandlerResult.success(output)
                        )
                )
        );

        JobExecution persisted = reload(claim);

        assertEquals(
                ExecutionStatus.DEAD_LETTER,
                persisted.getStatus()
        );

        assertNull(persisted.getResultPayload());

        assertTrue(
                persisted.getErrorMessage()
                        .contains("Invalid result payload")
        );

        assertNotNull(persisted.getCompletedAt());

        String rejected = jdbcTemplate.queryForObject(
                """
                SELECT metadata ->> 'resultRejected'
                FROM audit_logs
                WHERE resource_type = 'EXECUTION'
                  AND resource_id = ?
                  AND action = 'EXECUTION_DEAD_LETTERED'
                """,
                String.class,
                claim.executionId().toString()
        );

        assertEquals("true", rejected);
    }

    @Test
    void shouldRejectOversizedSerializedResults() {

        var claim = createClaim(2);

        assertRejectedResult(
                claim,
                Map.of(
                        "data",
                        "x".repeat(1048576)
                )
        );
    }

    @Test
    void shouldRejectOversizedNormalizedPostgresJsonbResults() {

        var claim = createClaim(2);

        // Compact JSON fits below 1 MiB, but PostgreSQL
        // adds whitespace to its normalized representation.
        assertRejectedResult(
                claim,
                Map.of(
                        "values",
                        Collections.nCopies(
                                360000,
                                0
                        )
                )
        );
    }

    @Test
    void shouldRejectJsonbIncompatibleResultValues() {

        var claim = createClaim(2);

        assertRejectedResult(
                claim,
                Map.of(
                        "invalid",
                        String.valueOf((char) 0)
                )
        );
    }

    @Test
    void shouldRejectCompletionBeforeExecutionStarted() {

        var claim = createClaim(2);

        assertThrows(
                IllegalArgumentException.class,
                () -> outcomeService.complete(
                        claim,
                        success(),
                        START.minusSeconds(1)
                )
        );

        JobExecution persisted = reload(claim);

        assertEquals(
                ExecutionStatus.RUNNING,
                persisted.getStatus()
        );

        assertNull(persisted.getCompletedAt());

        assertEquals(
                claim.version(),
                persisted.getVersion()
        );
    }

    @Test
    void shouldRejectNullCharactersInNestedKeysAndValues() {

        String invalid = String.valueOf((char) 0);

        assertRejectedResult(
                createClaim(2),
                Map.of(
                        "nested",
                        java.util.List.of(
                                Map.of(
                                        "value",
                                        "before" + invalid + "after"
                                )
                        )
                )
        );

        assertRejectedResult(
                createClaim(2),
                Map.of(
                        "nested",
                        Map.of(
                                "invalid" + invalid,
                                "value"
                        )
                )
        );
    }

    @Test
    void shouldRejectUnpairedUnicodeSurrogates() {

        String invalid =
                String.valueOf((char) 0xD800);

        assertRejectedResult(
                createClaim(2),
                Map.of(
                        "invalid",
                        invalid
                )
        );
    }

    @Test
    void shouldPreserveValidUnicodeAndLiteralEscapeText() {

        var claim = createClaim(2);

        String literalEscape = "\\" + "u0000";

        String unicode = "TaskMesh \uD83D\uDE00";

        var outcome = HandlerExecutionOutcome.success(
                JobHandlerResult.success(
                        Map.of(
                                "literal", literalEscape,
                                "unicode", unicode
                        )
                )
        );

        assertEquals(
                ExecutionOutcomeService.Result.APPLIED,
                complete(claim, outcome)
        );

        JobExecution persisted = reload(claim);

        assertEquals(
                ExecutionStatus.SUCCEEDED,
                persisted.getStatus()
        );

        Map<?, ?> result =
                (Map<?, ?>) persisted.getResultPayload();

        assertEquals(
                literalEscape,
                result.get("literal")
        );

        assertEquals(
                unicode,
                result.get("unicode")
        );
    }

    @Test
    void shouldRecoverFromPostgresNumericOverflow() {

        var claim = createClaim(2);

        assertRejectedResult(
                claim,
                Map.of(
                        "number",
                        new java.math.BigDecimal("1E+131072")
                )
        );

        assertEquals(
                ExecutionStatus.DEAD_LETTER,
                reload(claim).getStatus()
        );

        assertEquals(
                1L,
                auditCount(
                        claim,
                        "EXECUTION_DEAD_LETTERED"
                )
        );
    }

    @Test
    void shouldKeepConfidentialExecutionResultOutOfOperationalAudit() {

        var claim = createClaim(2);

        String hidden =
                "synthetic-result-909-" + UUID.randomUUID();

        var outcome = HandlerExecutionOutcome.success(
                JobHandlerResult.success(
                        Map.of(
                                "processed", true,
                                "secret", hidden
                        )
                )
        );

        assertEquals(
                ExecutionOutcomeService.Result.APPLIED,
                complete(claim, outcome)
        );

        JobExecution persisted = reload(claim);

        assertEquals(
                ExecutionStatus.SUCCEEDED,
                persisted.getStatus()
        );

        Map<?, ?> result =
                (Map<?, ?>) persisted.getResultPayload();

        /*
         * Sanitization is an audit-boundary policy,
         * not a mutation of the actual execution result.
         */
        assertEquals(hidden, result.get("secret"));
        assertEquals(true, result.get("processed"));

        assertEquals(
                1L,
                auditCount(
                        claim,
                        "EXECUTION_SUCCEEDED"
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
                          AND action = 'EXECUTION_SUCCEEDED'
                          AND outcome = 'SUCCESS'
                          AND new_state ->> 'status' = 'SUCCEEDED'
                          AND new_state ->> 'hasResult' = 'true'
                          AND metadata ->> 'resultRejected' = 'false'
                          AND NOT jsonb_exists(new_state, 'result')
                          AND NOT jsonb_exists(new_state, 'resultPayload')
                          AND NOT jsonb_exists(metadata, 'payload')
                        """,
                        Long.class,
                        claim.executionId().toString()
                )
        );

        String auditRow = jdbcTemplate.queryForObject(
                """
                SELECT to_jsonb(a)::text
                FROM audit_logs a
                WHERE resource_type = 'EXECUTION'
                  AND resource_id = ?
                  AND action = 'EXECUTION_SUCCEEDED'
                """,
                String.class,
                claim.executionId().toString()
        );

        assertNotNull(auditRow);

        assertFalse(
                auditRow.contains(hidden),
                "Confidential result content reached the audit record"
        );
    }
}
