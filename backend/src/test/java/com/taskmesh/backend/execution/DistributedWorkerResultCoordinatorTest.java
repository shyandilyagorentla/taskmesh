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

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class DistributedWorkerResultCoordinatorTest {

    private DistributedWorkerResultDiscoveryService discovery;

    private DistributedWorkerResultApplicationService application;

    @BeforeEach
    void prepare() {

        discovery = mock(
                DistributedWorkerResultDiscoveryService.class
        );

        application = mock(
                DistributedWorkerResultApplicationService.class
        );
    }

    private DistributedWorkerResultCoordinator coordinator(
            int maxPages
    ) {

        var settings = new DistributedRuntimeSettings(

                3,

                25,

                maxPages,

                1000L,

                3000L
        );

        return new DistributedWorkerResultCoordinator(

                new DistributedRuntimeBatchProcessor(settings),

                discovery,

                application
        );
    }

    private Candidate candidate() {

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

    private Page page(
            Cursor next,
            Candidate... candidates
    ) {

        return new Page(

                List.of(candidates),

                Optional.of(next)
        );
    }

    @Test
    void shouldCompleteEmptyDurableInboxSweep() {

        when(discovery.discover(3, null))
                .thenReturn(page());

        var coordinator = coordinator(4);

        var result = coordinator.runOnce();

        assertEquals(1, result.pages());

        assertEquals(0, result.discovered());

        assertEquals(0, result.applied());

        assertEquals(0, result.skipped());

        assertEquals(0, result.failed());

        assertTrue(result.sweepCompleted());

        assertFalse(result.degraded());

        assertTrue(
                coordinator.continuationCursor().isEmpty()
        );

        verifyNoInteractions(application);
    }

    @Test
    void shouldDistinguishAppliedAndUnresolvedReceipts() {

        var first = candidate();

        var second = candidate();

        var third = candidate();

        when(discovery.discover(3, null))

                .thenReturn(page(first, second, third));

        when(application.apply(first))
                .thenReturn(true);

        when(application.apply(second))
                .thenReturn(false);

        when(application.apply(third))
                .thenReturn(true);

        var result = coordinator(4).runOnce();

        assertEquals(3, result.discovered());

        assertEquals(2, result.applied());

        assertEquals(1, result.skipped());

        assertEquals(0, result.failed());

        assertFalse(result.degraded());

        var order = inOrder(discovery, application);

        order.verify(discovery).discover(3, null);

        order.verify(application).apply(first);

        order.verify(application).apply(second);

        order.verify(application).apply(third);
    }

    @Test
    void shouldContinueAfterIndividualResultApplicationFailure() {

        var first = candidate();

        var second = candidate();

        var third = candidate();

        when(discovery.discover(3, null))

                .thenReturn(page(first, second, third));

        when(application.apply(first))
                .thenThrow(
                        new IllegalStateException("Controlled failure")
                );

        when(application.apply(second))
                .thenReturn(false);

        when(application.apply(third))
                .thenReturn(true);

        var result = coordinator(4).runOnce();

        assertEquals(3, result.discovered());

        assertEquals(1, result.applied());

        assertEquals(1, result.skipped());

        assertEquals(1, result.failed());

        assertTrue(result.degraded());

        verify(application).apply(second);

        verify(application).apply(third);
    }

    @Test
    void shouldProcessMultipleDiscoveryPagesWithinBudget() {

        var first = candidate();

        var second = candidate();

        var third = candidate();

        var next = cursor();

        when(discovery.discover(3, null))
                .thenReturn(page(next, first, second));

        when(discovery.discover(3, next))
                .thenReturn(page(third));

        when(application.apply(any(Candidate.class)))
                .thenReturn(true);

        var coordinator = coordinator(4);

        var result = coordinator.runOnce();

        assertEquals(2, result.pages());

        assertEquals(3, result.discovered());

        assertEquals(3, result.applied());

        assertTrue(result.sweepCompleted());

        assertTrue(
                coordinator.continuationCursor().isEmpty()
        );

        verify(discovery).discover(3, null);

        verify(discovery).discover(3, next);
    }

    @Test
    void shouldRetainContinuationWhenPageBudgetIsExhausted() {

        var first = candidate();

        var second = candidate();

        var third = candidate();

        var next = cursor();

        when(discovery.discover(3, null))
                .thenReturn(page(next, first, second));

        when(discovery.discover(3, next))
                .thenReturn(page(third));

        when(application.apply(any(Candidate.class)))
                .thenReturn(true);

        var coordinator = coordinator(1);

        var initial = coordinator.runOnce();

        assertEquals(1, initial.pages());

        assertEquals(2, initial.applied());

        assertFalse(initial.sweepCompleted());

        assertEquals(

                Optional.of(next),

                coordinator.continuationCursor()
        );

        verify(discovery, never()).discover(3, next);

        var resumed = coordinator.runOnce();

        assertEquals(1, resumed.pages());

        assertEquals(1, resumed.applied());

        assertTrue(resumed.sweepCompleted());

        assertTrue(
                coordinator.continuationCursor().isEmpty()
        );

        verify(discovery).discover(3, next);

        verify(application, times(1)).apply(first);

        verify(application, times(1)).apply(second);

        verify(application, times(1)).apply(third);
    }

    @Test
    void shouldRevisitUnresolvedReceiptsAfterCompletingSweep() {

        var unresolved = candidate();

        var later = candidate();

        var next = cursor();

        when(discovery.discover(3, null))

                .thenReturn(page(next, unresolved))

                .thenReturn(page(unresolved));

        when(discovery.discover(3, next))
                .thenReturn(page(later));

        when(application.apply(unresolved))
                .thenReturn(false, true);

        when(application.apply(later))
                .thenReturn(true);

        var coordinator = coordinator(1);

        var first = coordinator.runOnce();

        assertEquals(1, first.skipped());

        assertEquals(

                Optional.of(next),

                coordinator.continuationCursor()
        );

        var second = coordinator.runOnce();

        assertEquals(1, second.applied());

        assertTrue(second.sweepCompleted());

        var third = coordinator.runOnce();

        assertEquals(1, third.applied());

        assertTrue(third.sweepCompleted());

        verify(application, times(2)).apply(unresolved);

        verify(application, times(1)).apply(later);
    }

    @Test
    void shouldRetryFailedReceiptsDuringNextSweep() {

        var receipt = candidate();

        when(discovery.discover(3, null))
                .thenReturn(page(receipt));

        when(application.apply(receipt))

                .thenThrow(
                        new IllegalStateException("Temporary failure")
                )

                .thenReturn(true);

        var coordinator = coordinator(2);

        var first = coordinator.runOnce();

        assertEquals(1, first.failed());

        assertTrue(first.degraded());

        var second = coordinator.runOnce();

        assertEquals(1, second.applied());

        assertEquals(0, second.failed());

        assertFalse(second.degraded());

        verify(application, times(2)).apply(receipt);
    }

    @Test
    void shouldRecoverAfterInitialDiscoveryFailure() {

        var receipt = candidate();

        when(discovery.discover(3, null))

                .thenThrow(
                        new IllegalStateException("Temporary outage")
                )

                .thenReturn(page(receipt));

        when(application.apply(receipt))
                .thenReturn(true);

        var coordinator = coordinator(4);

        var first = coordinator.runOnce();

        assertEquals(0, first.pages());

        assertTrue(first.discoveryFailure().isPresent());

        assertTrue(first.degraded());

        assertTrue(
                coordinator.continuationCursor().isEmpty()
        );

        verifyNoInteractions(application);

        var second = coordinator.runOnce();

        assertEquals(1, second.applied());

        assertFalse(second.degraded());
    }

    @Test
    void shouldResumeFailedDiscoveryPageWithoutRepeatingEarlierPage() {

        var first = candidate();

        var second = candidate();

        var next = cursor();

        when(discovery.discover(3, null))
                .thenReturn(page(next, first));

        when(discovery.discover(3, next))

                .thenThrow(
                        new IllegalStateException("Page unavailable")
                )

                .thenReturn(page(second));

        when(application.apply(any(Candidate.class)))
                .thenReturn(true);

        var coordinator = coordinator(4);

        var initial = coordinator.runOnce();

        assertEquals(1, initial.pages());

        assertEquals(1, initial.applied());

        assertTrue(initial.degraded());

        assertEquals(

                Optional.of(next),

                coordinator.continuationCursor()
        );

        var resumed = coordinator.runOnce();

        assertEquals(1, resumed.applied());

        assertTrue(resumed.sweepCompleted());

        assertFalse(resumed.degraded());

        verify(discovery, times(1)).discover(3, null);

        verify(discovery, times(2)).discover(3, next);

        verify(application, times(1)).apply(first);

        verify(application, times(1)).apply(second);
    }

    @Test
    void shouldEnforceMaximumCandidatesAcrossPageBudget() {

        var first = cursor();

        var second = cursor();

        when(discovery.discover(3, null))

                .thenReturn(
                        page(
                                first,
                                candidate(),
                                candidate(),
                                candidate()
                        )
                );

        when(discovery.discover(3, first))

                .thenReturn(
                        page(
                                second,
                                candidate(),
                                candidate(),
                                candidate()
                        )
                );

        when(application.apply(any(Candidate.class)))
                .thenReturn(true);

        var coordinator = coordinator(2);

        var result = coordinator.runOnce();

        assertEquals(2, result.pages());

        assertEquals(6, result.discovered());

        assertEquals(6, result.applied());

        assertEquals(

                Optional.of(second),

                coordinator.continuationCursor()
        );

        verify(discovery, never()).discover(3, second);

        verify(application, times(6)).apply(any(Candidate.class));
    }

    @Test
    void shouldRejectMalformedOversizedDiscoveryPage() {

        when(discovery.discover(3, null))

                .thenReturn(
                        page(
                                candidate(),
                                candidate(),
                                candidate(),
                                candidate()
                        )
                );

        var coordinator = coordinator(4);

        var result = coordinator.runOnce();

        assertEquals(0, result.pages());

        assertEquals(0, result.discovered());

        assertTrue(result.discoveryFailure().isPresent());

        assertTrue(result.degraded());

        assertTrue(
                coordinator.continuationCursor().isEmpty()
        );

        verifyNoInteractions(application);
    }

    @Test
    void shouldRejectEnclosingTransactionBeforeDiscoveringResults() {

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

            assertTrue(
                    coordinator.continuationCursor().isEmpty()
            );

            verifyNoInteractions(discovery, application);

        } finally {

            TransactionSynchronizationManager
                    .setActualTransactionActive(previous);
        }
    }
}
