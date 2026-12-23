package com.taskmesh.backend.integration;

import com.taskmesh.common.execution.HandlerExecutionOutcome;

import com.taskmesh.backend.execution.*;

import com.taskmesh.common.domain.ExecutionStatus;
import com.taskmesh.common.execution.JobHandlerException;
import com.taskmesh.common.execution.JobHandlerResult;

import org.junit.jupiter.api.Test;

import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.ActiveProfiles;

import java.util.List;
import java.util.Map;

import java.util.concurrent.*;

import static org.junit.jupiter.api.Assertions.*;

@SpringBootTest
@ActiveProfiles("test")
class ExecutionOutcomeConcurrencyIntegrationTest
        extends ExecutionOutcomeRegressionSupport {

    @Test
    void shouldApplyOnlyOneConcurrentExecutionOutcome()
            throws Exception {

        var claim = createClaim(2);

        CountDownLatch ready =
                new CountDownLatch(2);

        CountDownLatch start =
                new CountDownLatch(1);

        var success = HandlerExecutionOutcome.success(
                JobHandlerResult.success(
                        Map.of("processed", true)
                )
        );

        var failure = HandlerExecutionOutcome.failure(
                JobHandlerException.Code.PERMANENT_FAILURE,
                "Controlled failure"
        );

        ExecutorService executor =
                Executors.newFixedThreadPool(2);

        try {

            Future<ExecutionOutcomeService.Result> first =
                    executor.submit(() -> {

                        ready.countDown();

                        assertTrue(
                                start.await(
                                        10,
                                        TimeUnit.SECONDS
                                )
                        );

                        return complete(claim, success);
                    });

            Future<ExecutionOutcomeService.Result> second =
                    executor.submit(() -> {

                        ready.countDown();

                        assertTrue(
                                start.await(
                                        10,
                                        TimeUnit.SECONDS
                                )
                        );

                        return complete(claim, failure);
                    });

            assertTrue(
                    ready.await(
                            10,
                            TimeUnit.SECONDS
                    )
            );

            start.countDown();

            var results = List.of(
                    first.get(30, TimeUnit.SECONDS),
                    second.get(30, TimeUnit.SECONDS)
            );

            assertEquals(
                    1L,
                    results.stream()
                            .filter(result ->
                                    result ==
                                    ExecutionOutcomeService.Result.APPLIED)
                            .count()
            );

            assertEquals(
                    1L,
                    results.stream()
                            .filter(result ->
                                    result ==
                                    ExecutionOutcomeService.Result
                                            .STALE_OR_MISSING)
                            .count()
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

        var persisted = reload(claim);

        assertTrue(
                persisted.getStatus()
                        == ExecutionStatus.SUCCEEDED
                || persisted.getStatus()
                        == ExecutionStatus.DEAD_LETTER
        );

        assertEquals(
                claim.version() + 1,
                persisted.getVersion()
        );

        assertNotNull(persisted.getCompletedAt());

        long audits =
                auditCount(
                        claim,
                        "EXECUTION_SUCCEEDED"
                )
                + auditCount(
                        claim,
                        "EXECUTION_DEAD_LETTERED"
                );

        assertEquals(1L, audits);
    }
}
