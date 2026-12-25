package com.taskmesh.backend.execution;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import org.springframework.transaction.support
        .TransactionSynchronizationManager;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

import static com.taskmesh.backend.execution
        .DistributedRuntimeScheduler.Stage.*;

class DistributedRuntimeSchedulerTest {

    private DistributedAssignmentRecoveryCoordinator assignments;

    private DistributedWorkerResultCoordinator results;

    private DistributedExecutionLeaseRecoveryCoordinator leases;

    private DistributedRetryReconciliationCoordinator retries;

    private DistributedAssignmentDispatchCoordinator dispatch;

    private DistributedRuntimeScheduler scheduler;

    private DistributedAssignmentRecoveryCoordinator.RunResult
            assignmentResult;

    private DistributedRuntimeBatchProcessor.RunResult
            workerResult;

    private DistributedExecutionLeaseRecoveryCoordinator.RunResult
            leaseResult;

    private DistributedRetryReconciliationCoordinator.RunResult
            retryResult;

    private DistributedAssignmentDispatchCoordinator.RunResult
            dispatchResult;

    @BeforeEach
    @SuppressWarnings("unchecked")
    void prepare() {

        assignments = mock(
                DistributedAssignmentRecoveryCoordinator.class
        );

        results = mock(
                DistributedWorkerResultCoordinator.class
        );

        leases = mock(
                DistributedExecutionLeaseRecoveryCoordinator.class
        );

        retries = mock(
                DistributedRetryReconciliationCoordinator.class
        );

        dispatch = mock(
                DistributedAssignmentDispatchCoordinator.class
        );

        assignmentResult = mock(
                DistributedAssignmentRecoveryCoordinator.RunResult.class
        );

        workerResult = mock(
                DistributedRuntimeBatchProcessor.RunResult.class
        );

        leaseResult = mock(
                DistributedExecutionLeaseRecoveryCoordinator.RunResult.class
        );

        retryResult = mock(
                DistributedRetryReconciliationCoordinator.RunResult.class
        );

        dispatchResult = mock(
                DistributedAssignmentDispatchCoordinator.RunResult.class
        );

        when(assignmentResult.mutations()).thenReturn(2);

        when(workerResult.applied()).thenReturn(3);

        when(leaseResult.recovered()).thenReturn(4);

        when(retryResult.mutations()).thenReturn(5);

        when(dispatchResult.dispatched()).thenReturn(6);

        when(assignments.runOnce()).thenReturn(assignmentResult);

        when(results.runOnce()).thenReturn(workerResult);

        when(leases.runOnce()).thenReturn(leaseResult);

        when(retries.runOnce()).thenReturn(retryResult);

        when(dispatch.runOnce()).thenReturn(dispatchResult);

        scheduler = new DistributedRuntimeScheduler(

                assignments,

                results,

                leases,

                retries,

                dispatch
        );
    }

    @Test
    void shouldRunEveryStageInLifecycleOrder() {

        var result = scheduler.runOnce();

        var order = inOrder(

                assignments,

                results,

                leases,

                retries,

                dispatch
        );

        order.verify(assignments).runOnce();

        order.verify(results).runOnce();

        order.verify(leases).runOnce();

        order.verify(retries).runOnce();

        order.verify(dispatch).runOnce();

        assertEquals(5, result.stages().size());

        assertEquals(20, result.mutations());

        assertEquals(0, result.failedStages());

        assertEquals(0, result.degradedStages());

        assertFalse(result.degraded());

        assertFalse(result.skippedOverlap());

        assertFalse(scheduler.isRunning());

        assertTrue(result.elapsedMs() >= 0);
    }

    @Test
    void shouldReportDegradedStagesWithoutLosingProgress() {

        when(leaseResult.degraded()).thenReturn(true);

        when(retryResult.degraded()).thenReturn(true);

        var result = scheduler.runOnce();

        assertEquals(20, result.mutations());

        assertEquals(2, result.degradedStages());

        assertEquals(0, result.failedStages());

        assertTrue(result.degraded());

        assertTrue(
                result.stages().get(LEASE_RECOVERY).degraded()
        );

        assertTrue(
                result.stages().get(RETRY_RECONCILIATION).degraded()
        );

        assertFalse(
                result.stages().get(ASSIGNMENT_DISPATCH).degraded()
        );

        verify(dispatch).runOnce();
    }

    @Test
    void shouldIsolateIndividualStageFailures() {

        when(results.runOnce())
                .thenThrow(
                        new IllegalStateException("Controlled failure")
                );

        var result = scheduler.runOnce();

        assertEquals(17, result.mutations());

        assertEquals(1, result.failedStages());

        assertEquals(1, result.degradedStages());

        assertTrue(result.degraded());

        var failed = result.stages().get(RESULT_APPLICATION);

        assertEquals(0, failed.mutations());

        assertEquals(

                "IllegalStateException",

                failed.failure().orElseThrow()
        );

        verify(leases).runOnce();

        verify(retries).runOnce();

        verify(dispatch).runOnce();
    }

    @Test
    void shouldRecoverOnNextCycleAfterMultipleFailures() {

        when(assignments.runOnce())

                .thenThrow(
                        new IllegalStateException("Temporary failure")
                )

                .thenReturn(assignmentResult);

        when(dispatch.runOnce())

                .thenThrow(
                        new IllegalStateException("Temporary failure")
                )

                .thenReturn(dispatchResult);

        var first = scheduler.runOnce();

        assertEquals(12, first.mutations());

        assertEquals(2, first.failedStages());

        assertTrue(first.degraded());

        var second = scheduler.runOnce();

        assertEquals(20, second.mutations());

        assertEquals(0, second.failedStages());

        assertFalse(second.degraded());

        verify(results, times(2)).runOnce();

        verify(leases, times(2)).runOnce();

        verify(retries, times(2)).runOnce();
    }

    @Test
    void shouldRejectEnclosingTransactionBeforeProcessing() {

        boolean previous =
                TransactionSynchronizationManager
                        .isActualTransactionActive();

        TransactionSynchronizationManager
                .setActualTransactionActive(true);

        try {

            assertThrows(

                    IllegalStateException.class,

                    scheduler::runOnce
            );

            verifyNoInteractions(

                    assignments,

                    results,

                    leases,

                    retries,

                    dispatch
            );

            assertFalse(scheduler.isRunning());

        } finally {

            TransactionSynchronizationManager
                    .setActualTransactionActive(previous);
        }
    }

    @Test
    void shouldPreventOverlappingRuntimeCycles() throws Exception {

        var entered = new CountDownLatch(1);

        var release = new CountDownLatch(1);

        when(assignments.runOnce()).thenAnswer(invocation -> {

            entered.countDown();

            if (!release.await(5, TimeUnit.SECONDS)) {

                throw new IllegalStateException(
                        "Controlled cycle release timed out"
                );
            }

            return assignmentResult;
        });

        var executor = Executors.newSingleThreadExecutor();

        try {

            var first = executor.submit(scheduler::runOnce);

            assertTrue(
                    entered.await(5, TimeUnit.SECONDS)
            );

            assertTrue(scheduler.isRunning());

            var second = scheduler.runOnce();

            assertTrue(second.skippedOverlap());

            assertTrue(second.stages().isEmpty());

            assertEquals(0, second.mutations());

            release.countDown();

            var completed = first.get(5, TimeUnit.SECONDS);

            assertFalse(completed.skippedOverlap());

            assertEquals(0, completed.failedStages());

            assertEquals(0, completed.degradedStages());

            assertEquals(20, completed.mutations());

            verify(assignments, times(1)).runOnce();

            verify(results, times(1)).runOnce();

            verify(leases, times(1)).runOnce();

            verify(retries, times(1)).runOnce();

            verify(dispatch, times(1)).runOnce();

            assertFalse(scheduler.isRunning());

        } finally {

            release.countDown();

            executor.shutdownNow();

            assertTrue(
                    executor.awaitTermination(5, TimeUnit.SECONDS)
            );
        }
    }

    @Test
    void shouldReleaseCycleGuardAfterFatalError() {

        when(assignments.runOnce())

                .thenThrow(
                        new AssertionError("Controlled fatal error")
                )

                .thenReturn(assignmentResult);

        assertThrows(

                AssertionError.class,

                scheduler::runOnce
        );

        assertFalse(scheduler.isRunning());

        var next = scheduler.runOnce();

        assertEquals(20, next.mutations());

        assertFalse(next.degraded());
    }

    @Test
    void shouldExecuteLifecycleThroughScheduledEntryPoint() {

        scheduler.tick();

        verify(assignments).runOnce();

        verify(results).runOnce();

        verify(leases).runOnce();

        verify(retries).runOnce();

        verify(dispatch).runOnce();

        assertFalse(scheduler.isRunning());
    }
}
