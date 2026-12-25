package com.taskmesh.backend.execution;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import org.springframework.transaction.support
        .TransactionSynchronizationManager;

import java.time.OffsetDateTime;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import com.taskmesh.backend.execution
        .DistributedWorkerResultDiscoveryService.Candidate;

import com.taskmesh.backend.execution
        .DistributedWorkerResultDiscoveryService.Cursor;

import com.taskmesh.backend.execution
        .DistributedWorkerResultDiscoveryService.Page;

import static com.taskmesh.backend.execution
        .DistributedWorkerResultReconciliationService.Diagnosis.*;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class DistributedRetryReconciliationCoordinatorTest {

    private DistributedExecutionRetryService retry;

    private DistributedWorkerResultDiscoveryService discovery;

    private DistributedWorkerResultReconciliationService
            reconciliation;

    @BeforeEach
    void prepare() {

        retry = mock(
                DistributedExecutionRetryService.class
        );

        discovery = mock(
                DistributedWorkerResultDiscoveryService.class
        );

        reconciliation = mock(
                DistributedWorkerResultReconciliationService.class
        );

        when(retry.discoverAfter(3, 0L))
                .thenReturn(List.of());

        when(discovery.discover(3, null))
                .thenReturn(page());
    }

    private DistributedRetryReconciliationCoordinator coordinator(
            int maxPages
    ) {

        var settings = new DistributedRuntimeSettings(

                3,

                25,

                maxPages,

                1000L,

                3000L
        );

        return new DistributedRetryReconciliationCoordinator(

                new DistributedRuntimeBatchProcessor(settings),

                retry,

                discovery,

                reconciliation
        );
    }

    private long nextCandidateId;

    private DistributedExecutionRetryService.Candidate retryCandidate() {

        var candidate = mock(
                DistributedExecutionRetryService.Candidate.class
        );

        when(candidate.executionRowId())
                .thenReturn(++nextCandidateId);

        return candidate;
    }

    private Candidate receipt() {

        return mock(Candidate.class);
    }

    private Cursor cursor() {

        return new Cursor(

                OffsetDateTime.now(),

                UUID.randomUUID()
        );
    }

    private Page page(Candidate... candidates) {

        return new Page(

                List.of(candidates),

                Optional.empty()
        );
    }

    private Page page(Cursor next, Candidate... candidates) {

        return new Page(

                List.of(candidates),

                Optional.of(next)
        );
    }

    @Test
    void shouldCompleteEmptyRecoveryCycle() {

        var coordinator = coordinator(4);

        var result = coordinator.runOnce();

        assertEquals(0, result.advanced());

        assertEquals(0, result.rejected());

        assertEquals(0, result.mutations());

        assertEquals(0, result.unresolvedAnomalies());

        assertTrue(result.diagnoses().isEmpty());

        assertFalse(result.degraded());

        assertTrue(result.reconciliation().sweepCompleted());

        assertTrue(coordinator.continuationCursor().isEmpty());

        verifyNoInteractions(reconciliation);
    }

    @Test
    void shouldAdvanceRetriesBeforeReconcilingResults() {

        var first = retryCandidate();

        var second = retryCandidate();

        var report = receipt();

        when(retry.discoverAfter(3, 0L))
                .thenReturn(List.of(first, second));

        when(retry.advance(first))
                .thenReturn(true);

        when(retry.advance(second))
                .thenReturn(false);

        when(discovery.discover(3, null))
                .thenReturn(page(report));

        when(reconciliation.inspect(report))
                .thenReturn(SUPERSEDED_OWNERSHIP);

        when(reconciliation.rejectSuperseded(report))
                .thenReturn(true);

        var result = coordinator(4).runOnce();

        assertEquals(1, result.advanced());

        assertEquals(1, result.retry().skipped());

        assertEquals(1, result.rejected());

        assertEquals(2, result.mutations());

        assertFalse(result.degraded());

        var order = inOrder(
                retry,
                discovery,
                reconciliation
        );

        order.verify(retry).discoverAfter(3, 0L);

        order.verify(retry).advance(first);

        order.verify(retry).advance(second);

        order.verify(discovery).discover(3, null);

        order.verify(reconciliation).inspect(report);

        order.verify(reconciliation).rejectSuperseded(report);
    }

    @Test
    void shouldIsolateIndividualRetryFailures() {

        var first = retryCandidate();

        var second = retryCandidate();

        var report = receipt();

        when(retry.discoverAfter(3, 0L))
                .thenReturn(List.of(first, second));

        when(retry.advance(first))
                .thenThrow(
                        new IllegalStateException("Retry failure")
                );

        when(retry.advance(second))
                .thenReturn(true);

        when(discovery.discover(3, null))
                .thenReturn(page(report));

        when(reconciliation.inspect(report))
                .thenReturn(SUPERSEDED_OWNERSHIP);

        when(reconciliation.rejectSuperseded(report))
                .thenReturn(true);

        var result = coordinator(4).runOnce();

        assertEquals(1, result.retry().failed());

        assertEquals(1, result.advanced());

        assertEquals(1, result.rejected());

        assertTrue(result.degraded());

        verify(retry).advance(second);

        verify(reconciliation).rejectSuperseded(report);
    }

    @Test
    void shouldContinueAfterRetryDiscoveryFailure() {

        var report = receipt();

        when(retry.discoverAfter(3, 0L))
                .thenThrow(
                        new IllegalStateException("Discovery outage")
                );

        when(discovery.discover(3, null))
                .thenReturn(page(report));

        when(reconciliation.inspect(report))
                .thenReturn(SUPERSEDED_OWNERSHIP);

        when(reconciliation.rejectSuperseded(report))
                .thenReturn(true);

        var result = coordinator(4).runOnce();

        assertTrue(result.retry().discoveryFailure().isPresent());

        assertEquals(0, result.advanced());

        assertEquals(1, result.rejected());

        assertTrue(result.degraded());
    }

    @Test
    void shouldRejectOnlyProvenSupersededOwnership() {

        var current = receipt();

        var superseded = receipt();

        var retired = receipt();

        var invalid = receipt();

        var inconsistent = receipt();

        var stale = receipt();

        var next = cursor();

        var firstPage = page(
                next,
                current,
                superseded,
                retired
        );

        var secondPage = page(
                invalid,
                inconsistent,
                stale
        );

        when(discovery.discover(3, null))
                .thenReturn(firstPage);

        when(discovery.discover(3, next))
                .thenReturn(secondPage);

        when(reconciliation.inspect(current))
                .thenReturn(CURRENT_OWNERSHIP);

        when(reconciliation.inspect(superseded))
                .thenReturn(SUPERSEDED_OWNERSHIP);

        when(reconciliation.inspect(retired))
                .thenReturn(RETIRED_WORKER_INCARNATION);

        when(reconciliation.inspect(invalid))
                .thenReturn(INVALID_COMPLETION_TIME);

        when(reconciliation.inspect(inconsistent))
                .thenReturn(OWNERSHIP_INCONSISTENT);

        when(reconciliation.inspect(stale))
                .thenReturn(STALE_OR_PROCESSED);

        when(reconciliation.rejectSuperseded(superseded))
                .thenReturn(true);

        var result = coordinator(4).runOnce();

        assertEquals(2, result.reconciliation().pages());

        assertEquals(6, result.reconciliation().discovered());

        assertEquals(1, result.rejected());

        assertEquals(5, result.reconciliation().skipped());

        assertEquals(3, result.unresolvedAnomalies());

        assertEquals(6, result.diagnoses().size());

        assertEquals(1, result.count(CURRENT_OWNERSHIP));

        assertEquals(1, result.count(SUPERSEDED_OWNERSHIP));

        assertTrue(result.degraded());

        verify(reconciliation, times(1))
                .rejectSuperseded(any(Candidate.class));

        verify(reconciliation).rejectSuperseded(superseded);

        verify(reconciliation, never()).rejectSuperseded(current);

        verify(reconciliation, never()).rejectSuperseded(retired);

        verify(reconciliation, never()).rejectSuperseded(invalid);

        verify(reconciliation, never()).rejectSuperseded(inconsistent);

        verify(reconciliation, never()).rejectSuperseded(stale);
    }

    @Test
    void shouldRespectTransactionalRevalidationFailure() {

        var report = receipt();

        when(discovery.discover(3, null))
                .thenReturn(page(report));

        when(reconciliation.inspect(report))
                .thenReturn(SUPERSEDED_OWNERSHIP);

        when(reconciliation.rejectSuperseded(report))
                .thenReturn(false);

        var result = coordinator(4).runOnce();

        assertEquals(1, result.count(SUPERSEDED_OWNERSHIP));

        assertEquals(0, result.rejected());

        assertEquals(1, result.reconciliation().skipped());

        assertEquals(0, result.reconciliation().failed());

        assertFalse(result.degraded());
    }

    @Test
    void shouldIsolateInspectionAndRejectionFailures() {

        var first = receipt();

        var second = receipt();

        var third = receipt();

        when(discovery.discover(3, null))
                .thenReturn(page(first, second, third));

        when(reconciliation.inspect(first))
                .thenThrow(
                        new IllegalStateException("Inspection failure")
                );

        when(reconciliation.inspect(second))
                .thenReturn(SUPERSEDED_OWNERSHIP);

        when(reconciliation.inspect(third))
                .thenReturn(SUPERSEDED_OWNERSHIP);

        when(reconciliation.rejectSuperseded(second))
                .thenThrow(
                        new IllegalStateException("Rejection failure")
                );

        when(reconciliation.rejectSuperseded(third))
                .thenReturn(true);

        var result = coordinator(4).runOnce();

        assertEquals(3, result.reconciliation().discovered());

        assertEquals(2, result.reconciliation().failed());

        assertEquals(1, result.rejected());

        assertEquals(2, result.count(SUPERSEDED_OWNERSHIP));

        assertTrue(result.degraded());

        verify(reconciliation, never()).rejectSuperseded(first);

        verify(reconciliation).rejectSuperseded(third);
    }

    @Test
    void shouldPreserveRetryProgressWhenResultDiscoveryFails() {

        var candidate = retryCandidate();

        when(retry.discoverAfter(3, 0L))
                .thenReturn(List.of(candidate));

        when(retry.advance(candidate))
                .thenReturn(true);

        when(discovery.discover(3, null))
                .thenThrow(
                        new IllegalStateException("Inbox unavailable")
                );

        var result = coordinator(4).runOnce();

        assertEquals(1, result.advanced());

        assertEquals(0, result.rejected());

        assertTrue(
                result.reconciliation()
                        .discoveryFailure()
                        .isPresent()
        );

        assertTrue(result.degraded());

        verifyNoInteractions(reconciliation);
    }

    @Test
    void shouldRetainCursorWhenPageBudgetIsExhausted() {

        var first = receipt();

        var second = receipt();

        var next = cursor();

        when(discovery.discover(3, null))
                .thenReturn(page(next, first));

        when(discovery.discover(3, next))
                .thenReturn(page(second));

        when(reconciliation.inspect(first))
                .thenReturn(CURRENT_OWNERSHIP);

        when(reconciliation.inspect(second))
                .thenReturn(SUPERSEDED_OWNERSHIP);

        when(reconciliation.rejectSuperseded(second))
                .thenReturn(true);

        var coordinator = coordinator(1);

        var initial = coordinator.runOnce();

        assertEquals(1, initial.reconciliation().pages());

        assertEquals(0, initial.rejected());

        assertFalse(initial.reconciliation().sweepCompleted());

        assertEquals(
                Optional.of(next),
                coordinator.continuationCursor()
        );

        verify(discovery, never()).discover(3, next);

        var resumed = coordinator.runOnce();

        assertEquals(1, resumed.rejected());

        assertTrue(resumed.reconciliation().sweepCompleted());

        assertTrue(coordinator.continuationCursor().isEmpty());

        verify(reconciliation, times(1)).inspect(first);

        verify(reconciliation, times(1)).inspect(second);
    }

    @Test
    void shouldPreserveCursorAfterLaterPageFailure() {

        var first = receipt();

        var second = receipt();

        var next = cursor();

        when(discovery.discover(3, null))
                .thenReturn(page(next, first));

        when(discovery.discover(3, next))

                .thenThrow(
                        new IllegalStateException("Temporary outage")
                )

                .thenReturn(page(second));

        when(reconciliation.inspect(first))
                .thenReturn(SUPERSEDED_OWNERSHIP);

        when(reconciliation.inspect(second))
                .thenReturn(SUPERSEDED_OWNERSHIP);

        when(reconciliation.rejectSuperseded(any(Candidate.class)))
                .thenReturn(true);

        var coordinator = coordinator(4);

        var initial = coordinator.runOnce();

        assertEquals(1, initial.rejected());

        assertTrue(initial.degraded());

        assertEquals(
                Optional.of(next),
                coordinator.continuationCursor()
        );

        var resumed = coordinator.runOnce();

        assertEquals(1, resumed.rejected());

        assertFalse(resumed.degraded());

        assertTrue(coordinator.continuationCursor().isEmpty());

        verify(reconciliation, times(1)).inspect(first);

        verify(reconciliation, times(1)).inspect(second);
    }

    @Test
    void shouldRevisitUnresolvedReceiptDuringNextSweep() {

        var report = receipt();

        when(discovery.discover(3, null))
                .thenReturn(page(report));

        when(reconciliation.inspect(report))

                .thenReturn(CURRENT_OWNERSHIP)

                .thenReturn(SUPERSEDED_OWNERSHIP);

        when(reconciliation.rejectSuperseded(report))
                .thenReturn(true);

        var coordinator = coordinator(4);

        var first = coordinator.runOnce();

        assertEquals(0, first.rejected());

        assertEquals(1, first.count(CURRENT_OWNERSHIP));

        assertFalse(first.degraded());

        var second = coordinator.runOnce();

        assertEquals(1, second.rejected());

        assertTrue(second.reconciliation().sweepCompleted());

        verify(reconciliation, times(2)).inspect(report);

        verify(reconciliation, times(1)).rejectSuperseded(report);
    }

    @Test
    void shouldRejectEnclosingTransactionBeforeProcessing() {

        boolean previous =
                TransactionSynchronizationManager
                        .isActualTransactionActive();

        TransactionSynchronizationManager
                .setActualTransactionActive(true);

        try {

            var coordinator = coordinator(4);

            assertThrows(

                    IllegalStateException.class,

                    coordinator::runOnce
            );

            assertTrue(coordinator.continuationCursor().isEmpty());

            verifyNoInteractions(

                    retry,

                    discovery,

                    reconciliation
            );

        } finally {

            TransactionSynchronizationManager
                    .setActualTransactionActive(previous);
        }
    }
}
