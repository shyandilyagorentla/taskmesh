package com.taskmesh.backend.execution;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import org.springframework.transaction.support
        .TransactionSynchronizationManager;

import java.time.OffsetDateTime;
import java.util.List;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class DistributedAssignmentRecoveryCoordinatorTest {

    private DistributedAssignmentIntentExpirationService expiration;

    private DistributedAssignmentIntentObsolescenceService obsolescence;

    private DistributedAssignmentOutboxRecoveryService outbox;

    private DistributedAssignmentRecoveryCoordinator coordinator;

    @BeforeEach
    void prepare() {

        expiration = mock(
                DistributedAssignmentIntentExpirationService.class
        );

        obsolescence = mock(
                DistributedAssignmentIntentObsolescenceService.class
        );

        outbox = mock(
                DistributedAssignmentOutboxRecoveryService.class
        );

        var settings = new DistributedRuntimeSettings(

                3,

                25,

                4,

                1000L,

                3000L
        );

        coordinator = new DistributedAssignmentRecoveryCoordinator(

                settings,

                new DistributedRuntimeBatchProcessor(settings),

                expiration,

                obsolescence,

                outbox
        );

        when(expiration.discoverAfter(3, 0L))
                .thenReturn(List.of());

        when(obsolescence.discoverAfter(3, 0L))
                .thenReturn(List.of());
    }

    private DistributedAssignmentIntentExpirationService.Candidate
    expiredCandidate(long id) {

        return new DistributedAssignmentIntentExpirationService.Candidate(

                UUID.randomUUID(),

                id,

                1L,

                1L,

                UUID.randomUUID(),

                OffsetDateTime.now().minusMinutes(1),

                0L
        );
    }

    private DistributedAssignmentIntentObsolescenceService.Candidate
    obsoleteCandidate(long id) {

        return new DistributedAssignmentIntentObsolescenceService.Candidate(

                UUID.randomUUID(),

                id,

                1L,

                1L,

                UUID.randomUUID(),

                OffsetDateTime.now().plusMinutes(1),

                0L,

                DistributedAssignmentIntentObsolescenceService
                        .Reason.EXECUTION_VERSION_CHANGED
        );
    }

    @Test
    void shouldCompleteEmptyRecoveryCycle() {

        var result = coordinator.runOnce();

        assertEquals(0, result.expired());

        assertEquals(0, result.obsolete());

        assertEquals(0, result.suppressed());

        assertEquals(0, result.mutations());

        assertFalse(result.degraded());
    }

    @Test
    void shouldProcessExpirationBeforeObsolescenceAndSuppression() {

        var expired = expiredCandidate(1L);

        var obsolete = obsoleteCandidate(2L);

        when(expiration.discoverAfter(3, 0L))
                .thenReturn(List.of(expired));

        when(expiration.expire(expired))
                .thenReturn(true);

        when(obsolescence.discoverAfter(3, 0L))
                .thenReturn(List.of(obsolete));

        when(obsolescence.close(obsolete))
                .thenReturn(true);

        when(outbox.suppressClosedAssignments(3))
                .thenReturn(2);

        var result = coordinator.runOnce();

        var order = inOrder(
                expiration,
                obsolescence,
                outbox
        );

        order.verify(expiration).discoverAfter(3, 0L);

        order.verify(expiration).expire(expired);

        order.verify(obsolescence).discoverAfter(3, 0L);

        order.verify(obsolescence).close(obsolete);

        order.verify(outbox).suppressClosedAssignments(3);

        assertEquals(1, result.expired());

        assertEquals(1, result.obsolete());

        assertEquals(2, result.suppressed());

        assertEquals(4, result.mutations());

        assertFalse(result.degraded());
    }

    @Test
    void shouldDistinguishStaleCandidatesFromSuccessfulClosures() {

        var first = expiredCandidate(1L);

        var second = expiredCandidate(2L);

        var obsolete = obsoleteCandidate(3L);

        when(expiration.discoverAfter(3, 0L))
                .thenReturn(List.of(first, second));

        when(expiration.expire(first))
                .thenReturn(true);

        when(expiration.expire(second))
                .thenReturn(false);

        when(obsolescence.discoverAfter(3, 0L))
                .thenReturn(List.of(obsolete));

        when(obsolescence.close(obsolete))
                .thenReturn(false);

        var result = coordinator.runOnce();

        assertEquals(1, result.expired());

        assertEquals(1, result.expiration().skipped());

        assertEquals(0, result.obsolete());

        assertEquals(1, result.obsolescence().skipped());

        assertEquals(0, result.failedCandidates());

        assertFalse(result.degraded());
    }

    @Test
    void shouldContinueAfterExpirationDiscoveryFailure() {

        var candidate = obsoleteCandidate(1L);

        when(expiration.discoverAfter(3, 0L))
                .thenThrow(new IllegalStateException("Controlled failure"));

        when(obsolescence.discoverAfter(3, 0L))
                .thenReturn(List.of(candidate));

        when(obsolescence.close(candidate))
                .thenReturn(true);

        when(outbox.suppressClosedAssignments(3))
                .thenReturn(1);

        var result = coordinator.runOnce();

        assertTrue(result.expiration().discoveryFailure().isPresent());

        assertEquals(1, result.obsolete());

        assertEquals(1, result.suppressed());

        assertTrue(result.degraded());
    }

    @Test
    void shouldContinueAfterObsolescenceDiscoveryFailure() {

        var candidate = expiredCandidate(1L);

        when(expiration.discoverAfter(3, 0L))
                .thenReturn(List.of(candidate));

        when(expiration.expire(candidate))
                .thenReturn(true);

        when(obsolescence.discoverAfter(3, 0L))
                .thenThrow(new IllegalStateException("Controlled failure"));

        when(outbox.suppressClosedAssignments(3))
                .thenReturn(1);

        var result = coordinator.runOnce();

        assertEquals(1, result.expired());

        assertTrue(
                result.obsolescence().discoveryFailure().isPresent()
        );

        assertEquals(1, result.suppressed());

        assertTrue(result.degraded());
    }

    @Test
    void shouldIsolateIndividualExpirationFailures() {

        var first = expiredCandidate(1L);

        var second = expiredCandidate(2L);

        when(expiration.discoverAfter(3, 0L))
                .thenReturn(List.of(first, second));

        when(expiration.expire(first))
                .thenThrow(new IllegalStateException("Controlled failure"));

        when(expiration.expire(second))
                .thenReturn(true);

        var result = coordinator.runOnce();

        assertEquals(2, result.expiration().discovered());

        assertEquals(1, result.expired());

        assertEquals(1, result.failedCandidates());

        assertTrue(result.degraded());

        verify(expiration).expire(second);

        verify(obsolescence).discoverAfter(3, 0L);

        verify(outbox).suppressClosedAssignments(3);
    }

    @Test
    void shouldIsolateIndividualObsolescenceFailures() {

        var first = obsoleteCandidate(1L);

        var second = obsoleteCandidate(2L);

        when(obsolescence.discoverAfter(3, 0L))
                .thenReturn(List.of(first, second));

        when(obsolescence.close(first))
                .thenThrow(new IllegalStateException("Controlled failure"));

        when(obsolescence.close(second))
                .thenReturn(true);

        var result = coordinator.runOnce();

        assertEquals(1, result.obsolete());

        assertEquals(1, result.failedCandidates());

        assertTrue(result.degraded());

        verify(obsolescence).close(second);

        verify(outbox).suppressClosedAssignments(3);
    }

    @Test
    void shouldPreserveClosureSummaryAfterSuppressionFailure() {

        var expired = expiredCandidate(1L);

        var obsolete = obsoleteCandidate(2L);

        when(expiration.discoverAfter(3, 0L))
                .thenReturn(List.of(expired));

        when(expiration.expire(expired))
                .thenReturn(true);

        when(obsolescence.discoverAfter(3, 0L))
                .thenReturn(List.of(obsolete));

        when(obsolescence.close(obsolete))
                .thenReturn(true);

        when(outbox.suppressClosedAssignments(3))
                .thenThrow(new IllegalStateException("Controlled failure"));

        var result = coordinator.runOnce();

        assertEquals(1, result.expired());

        assertEquals(1, result.obsolete());

        assertEquals(0, result.suppressed());

        assertEquals(
                "IllegalStateException",
                result.suppressionFailure().orElseThrow()
        );

        assertEquals(2, result.mutations());

        assertTrue(result.degraded());
    }

    @Test
    void shouldRejectInvalidSuppressionCounts() {

        when(outbox.suppressClosedAssignments(3))
                .thenReturn(-1, 4);

        var negative = coordinator.runOnce();

        var oversized = coordinator.runOnce();

        assertTrue(negative.degraded());

        assertTrue(oversized.degraded());

        assertEquals(0, negative.suppressed());

        assertEquals(0, oversized.suppressed());

        assertTrue(negative.suppressionFailure().isPresent());

        assertTrue(oversized.suppressionFailure().isPresent());
    }

    @Test
    void shouldApplyIndependentBoundedBudgetsToEveryStage() {

        var expired = List.of(

                expiredCandidate(1L),

                expiredCandidate(2L),

                expiredCandidate(3L)
        );

        var obsolete = List.of(

                obsoleteCandidate(4L),

                obsoleteCandidate(5L),

                obsoleteCandidate(6L)
        );

        when(expiration.discoverAfter(3, 0L))
                .thenReturn(expired);

        when(expiration.expire(any()))
                .thenReturn(true);

        when(obsolescence.discoverAfter(3, 0L))
                .thenReturn(obsolete);

        when(obsolescence.close(any()))
                .thenReturn(true);

        when(outbox.suppressClosedAssignments(3))
                .thenReturn(3);

        var result = coordinator.runOnce();

        assertEquals(3, result.expired());

        assertEquals(3, result.obsolete());

        assertEquals(3, result.suppressed());

        assertEquals(9, result.mutations());

        verify(expiration, times(1)).discoverAfter(3, 0L);

        verify(obsolescence, times(1)).discoverAfter(3, 0L);

        verify(expiration, times(3)).expire(any());

        verify(obsolescence, times(3)).close(any());

        verify(outbox, times(1)).suppressClosedAssignments(3);
    }

    @Test
    void shouldRejectEnclosingTransactionBeforeAnyRecovery() {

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

            verifyNoInteractions(

                    expiration,

                    obsolescence,

                    outbox
            );

        } finally {

            TransactionSynchronizationManager
                    .setActualTransactionActive(previous);
        }
    }

    @Test
    void shouldRecoverOnSubsequentCycleAfterInfrastructureFailure() {

        var candidate = expiredCandidate(1L);

        when(expiration.discoverAfter(3, 0L))

                .thenThrow(
                        new IllegalStateException("Temporary failure")
                )

                .thenReturn(List.of(candidate));

        when(expiration.expire(candidate))
                .thenReturn(true);

        when(outbox.suppressClosedAssignments(3))
                .thenReturn(0, 1);

        var first = coordinator.runOnce();

        assertTrue(first.degraded());

        assertEquals(0, first.mutations());

        var second = coordinator.runOnce();

        assertFalse(second.degraded());

        assertEquals(1, second.expired());

        assertEquals(1, second.suppressed());

        assertEquals(2, second.mutations());
    }
}
