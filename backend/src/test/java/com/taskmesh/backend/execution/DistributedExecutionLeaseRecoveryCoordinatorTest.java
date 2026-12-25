package com.taskmesh.backend.execution;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import org.springframework.transaction.support
        .TransactionSynchronizationManager;

import java.util.List;

import com.taskmesh.backend.execution
        .DistributedExecutionLeaseRecoveryDiscoveryService.Candidate;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class DistributedExecutionLeaseRecoveryCoordinatorTest {

    private DistributedExecutionLeaseRecoveryDiscoveryService
            discovery;

    private DistributedExecutionLeaseRecoveryService recovery;

    private DistributedExecutionLeaseRecoveryCoordinator coordinator;

    @BeforeEach
    void prepare() {

        discovery = mock(
                DistributedExecutionLeaseRecoveryDiscoveryService.class
        );

        recovery = mock(
                DistributedExecutionLeaseRecoveryService.class
        );

        var settings = new DistributedRuntimeSettings(

                3,

                25,

                4,

                1000L,

                3000L
        );

        coordinator =
                new DistributedExecutionLeaseRecoveryCoordinator(

                        new DistributedRuntimeBatchProcessor(settings),

                        discovery,

                        recovery
                );
    }

    private long nextCandidateId;

    private Candidate candidate(boolean incarnationMatches) {

        var candidate = mock(Candidate.class);

        when(candidate.executionRowId())
                .thenReturn(++nextCandidateId);

        when(candidate.workerIncarnationMatches())
                .thenReturn(incarnationMatches);

        return candidate;
    }

    @Test
    void shouldCompleteEmptyLeaseRecoveryBatch() {

        when(discovery.discoverAfter(3, 0L))
                .thenReturn(List.of());

        var result = coordinator.runOnce();

        assertEquals(0, result.discovered());

        assertEquals(0, result.recovered());

        assertEquals(0, result.retiredIncarnations());

        assertEquals(0, result.staleOrProtected());

        assertEquals(0, result.failed());

        assertFalse(result.degraded());

        verifyNoInteractions(recovery);
    }

    @Test
    void shouldRecoverAuthorizedExpiredOwnership() {

        var expired = candidate(true);

        when(discovery.discoverAfter(3, 0L))
                .thenReturn(List.of(expired));

        when(recovery.recover(expired))
                .thenReturn(true);

        var result = coordinator.runOnce();

        assertEquals(1, result.discovered());

        assertEquals(1, result.recovered());

        assertEquals(0, result.failed());

        assertFalse(result.degraded());

        var order = inOrder(discovery, recovery);

        order.verify(discovery).discoverAfter(3, 0L);

        order.verify(recovery).recover(expired);
    }

    @Test
    void shouldDistinguishStaleOrProtectedOwnership() {

        var expired = candidate(true);

        when(discovery.discoverAfter(3, 0L))
                .thenReturn(List.of(expired));

        when(recovery.recover(expired))
                .thenReturn(false);

        var result = coordinator.runOnce();

        assertEquals(1, result.discovered());

        assertEquals(0, result.recovered());

        assertEquals(1, result.staleOrProtected());

        assertEquals(0, result.retiredIncarnations());

        assertEquals(0, result.failed());

        assertFalse(result.degraded());
    }

    @Test
    void shouldDeferRetiredWorkerIncarnation() {

        var retired = candidate(false);

        when(discovery.discoverAfter(3, 0L))
                .thenReturn(List.of(retired));

        var result = coordinator.runOnce();

        assertEquals(1, result.discovered());

        assertEquals(0, result.recovered());

        assertEquals(1, result.retiredIncarnations());

        assertEquals(0, result.staleOrProtected());

        assertEquals(0, result.failed());

        assertTrue(result.degraded());

        verifyNoInteractions(recovery);
    }

    @Test
    void shouldContinueAfterRetiredWorkerIncarnation() {

        var retired = candidate(false);

        var valid = candidate(true);

        when(discovery.discoverAfter(3, 0L))
                .thenReturn(List.of(retired, valid));

        when(recovery.recover(valid))
                .thenReturn(true);

        var result = coordinator.runOnce();

        assertEquals(2, result.discovered());

        assertEquals(1, result.recovered());

        assertEquals(1, result.retiredIncarnations());

        assertTrue(result.degraded());

        verify(recovery, never()).recover(retired);

        verify(recovery).recover(valid);
    }

    @Test
    void shouldIsolateIndividualRecoveryFailures() {

        var first = candidate(true);

        var second = candidate(true);

        var third = candidate(true);

        when(discovery.discoverAfter(3, 0L))
                .thenReturn(List.of(first, second, third));

        when(recovery.recover(first))
                .thenThrow(
                        new IllegalStateException(
                                "Controlled recovery failure"
                        )
                );

        when(recovery.recover(second))
                .thenReturn(false);

        when(recovery.recover(third))
                .thenReturn(true);

        var result = coordinator.runOnce();

        assertEquals(3, result.discovered());

        assertEquals(1, result.recovered());

        assertEquals(1, result.staleOrProtected());

        assertEquals(1, result.failed());

        assertTrue(result.degraded());

        verify(recovery).recover(second);

        verify(recovery).recover(third);
    }

    @Test
    void shouldReportLeaseDiscoveryFailure() {

        when(discovery.discoverAfter(3, 0L))
                .thenThrow(
                        new IllegalStateException(
                                "Controlled database outage"
                        )
                );

        var result = coordinator.runOnce();

        assertEquals(0, result.discovered());

        assertEquals(0, result.recovered());

        assertEquals(0, result.failed());

        assertTrue(
                result.processing()
                        .discoveryFailure()
                        .isPresent()
        );

        assertTrue(result.degraded());

        verifyNoInteractions(recovery);
    }

    @Test
    void shouldRecoverAfterTemporaryDiscoveryFailure() {

        var valid = candidate(true);

        when(discovery.discoverAfter(3, 0L))

                .thenThrow(
                        new IllegalStateException(
                                "Temporary discovery failure"
                        )
                )

                .thenReturn(List.of(valid));

        when(recovery.recover(valid))
                .thenReturn(true);

        var first = coordinator.runOnce();

        assertTrue(first.degraded());

        assertEquals(0, first.recovered());

        var second = coordinator.runOnce();

        assertFalse(second.degraded());

        assertEquals(1, second.recovered());

        verify(recovery, times(1)).recover(valid);
    }

    @Test
    void shouldRetryPreviouslyFailedRecoveryOnNextCycle() {

        var valid = candidate(true);

        when(discovery.discoverAfter(3, 0L))
                .thenReturn(List.of(valid));

        when(recovery.recover(valid))

                .thenThrow(
                        new IllegalStateException(
                                "Temporary transaction failure"
                        )
                )

                .thenReturn(true);

        var first = coordinator.runOnce();

        assertEquals(1, first.failed());

        assertTrue(first.degraded());

        var second = coordinator.runOnce();

        assertEquals(1, second.recovered());

        assertEquals(0, second.failed());

        assertFalse(second.degraded());

        verify(recovery, times(2)).recover(valid);
    }

    @Test
    void shouldApplySingleBoundedRecoveryBatch() {

        var first = candidate(true);

        var second = candidate(false);

        var third = candidate(true);

        when(discovery.discoverAfter(3, 0L))
                .thenReturn(List.of(first, second, third));

        when(recovery.recover(first))
                .thenReturn(true);

        when(recovery.recover(third))
                .thenReturn(false);

        var result = coordinator.runOnce();

        assertEquals(1, result.processing().pages());

        assertEquals(3, result.discovered());

        assertEquals(1, result.recovered());

        assertEquals(1, result.retiredIncarnations());

        assertEquals(1, result.staleOrProtected());

        assertEquals(0, result.failed());

        verify(discovery, times(1)).discoverAfter(3, 0L);

        verify(recovery, times(2)).recover(any(Candidate.class));

        verify(recovery, never()).recover(second);
    }

    @Test
    void shouldRejectOversizedLeaseDiscoveryBatch() {

        var candidates = List.of(

                candidate(true),

                candidate(true),

                candidate(false),

                candidate(true)
        );

        when(discovery.discoverAfter(3, 0L))
                .thenReturn(candidates);

        var result = coordinator.runOnce();

        assertEquals(0, result.discovered());

        assertEquals(0, result.recovered());

        assertEquals(0, result.retiredIncarnations());

        assertTrue(
                result.processing()
                        .discoveryFailure()
                        .isPresent()
        );

        assertTrue(result.degraded());

        verifyNoInteractions(recovery);
    }

    @Test
    void shouldRejectEnclosingTransactionBeforeRecovery() {

        boolean previous =
                TransactionSynchronizationManager
                        .isActualTransactionActive();

        TransactionSynchronizationManager
                .setActualTransactionActive(true);

        try {

            assertThrows(

                    IllegalStateException.class,

                    coordinator::runOnce
            );

            verifyNoInteractions(discovery, recovery);

        } finally {

            TransactionSynchronizationManager
                    .setActualTransactionActive(previous);
        }
    }
}
