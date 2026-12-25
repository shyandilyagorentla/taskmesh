package com.taskmesh.backend.execution;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import org.springframework.transaction.support
        .TransactionSynchronizationManager;

import com.taskmesh.common.domain.JobType;

import com.taskmesh.backend.worker.presence
        .WorkerCandidateSelectionService;

import com.taskmesh.backend.execution
        .DistributedAssignmentPlanningService.Decision;

import com.taskmesh.backend.execution
        .DistributedAssignmentPlanningService.Disposition;

import com.taskmesh.backend.execution
        .DistributedAssignmentPlanningService.Plan;

import com.taskmesh.backend.execution
        .DistributedExecutionDiscoveryService.Cursor;

import com.taskmesh.backend.execution
        .DistributedDispatchEligibilityService.DispatchRequest;

import java.util.List;
import java.util.Optional;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

import static com.taskmesh.backend.execution
        .DistributedAssignmentPlanningService.Disposition.*;

class DistributedAssignmentDispatchCoordinatorTest {

    private DistributedAssignmentPlanningService planning;

    private DistributedAssignmentDispatchService dispatch;

    @BeforeEach
    void prepare() {

        planning = mock(
                DistributedAssignmentPlanningService.class
        );

        dispatch = mock(
                DistributedAssignmentDispatchService.class
        );

        when(planning.plan(3, 10, null))
                .thenReturn(plan());
    }

    private DistributedAssignmentDispatchCoordinator coordinator(
            int maxPages
    ) {

        var settings = new DistributedRuntimeSettings(

                3,

                10,

                maxPages,

                1000L,

                3000L
        );

        return new DistributedAssignmentDispatchCoordinator(

                settings,

                new DistributedRuntimeBatchProcessor(settings),

                planning,

                dispatch
        );
    }

    private DistributedExecutionDiscoveryService.Candidate
    execution(long id) {

        var candidate = mock(
                DistributedExecutionDiscoveryService.Candidate.class
        );

        when(candidate.executionRowId()).thenReturn(id);

        when(candidate.executionId()).thenReturn(UUID.randomUUID());

        when(candidate.jobId()).thenReturn(10L);

        when(candidate.jobType()).thenReturn(JobType.SIMULATION);

        when(candidate.executionVersion()).thenReturn(7L);

        return candidate;
    }

    private Decision planned(long id) {

        return planned(id, false);
    }

    private Decision planned(long id, boolean incomplete) {

        var execution = execution(id);

        var worker = new WorkerCandidateSelectionService.Candidate(

                "worker-" + id,

                UUID.randomUUID(),

                2
        );

        return new Decision(

                execution,

                Optional.of(worker),

                PLANNED,

                incomplete
        );
    }

    private Decision deferred(
            long id,
            Disposition disposition
    ) {

        var execution = execution(id);

        return new Decision(

                execution,

                Optional.empty(),

                disposition,

                disposition == SEARCH_INCOMPLETE
                        || disposition == SEARCH_FAILED
        );
    }

    private DispatchRequest request(Decision decision) {

        var execution = decision.execution();

        var worker = decision.worker().orElseThrow();

        return new DispatchRequest(

                execution.executionRowId(),

                execution.executionId(),

                execution.jobId(),

                execution.jobType(),

                execution.executionVersion(),

                worker.workerId(),

                worker.workerInstanceId()
        );
    }

    private Optional<DistributedAssignmentDispatchService.DispatchResult>
    success() {

        return Optional.of(
                mock(
                        DistributedAssignmentDispatchService
                                .DispatchResult.class
                )
        );
    }

    private Cursor cursor(long id) {

        return mock(
                Cursor.class,
                "discovery-cursor-" + id
        );
    }

    private Plan plan(Decision... decisions) {

        return new Plan(

                List.of(decisions),

                Optional.empty()
        );
    }

    private Plan plan(Cursor next, Decision... decisions) {

        return new Plan(

                List.of(decisions),

                Optional.of(next)
        );
    }

    @Test
    void shouldCompleteEmptyPlanningSweep() {

        var coordinator = coordinator(4);

        var result = coordinator.runOnce();

        assertEquals(0, result.discovered());

        assertEquals(0, result.planned());

        assertEquals(0, result.dispatched());

        assertEquals(0, result.deferred());

        assertTrue(result.processing().sweepCompleted());

        assertTrue(coordinator.continuationCursor().isEmpty());

        assertFalse(result.degraded());

        verifyNoInteractions(dispatch);
    }

    @Test
    void shouldDispatchExactPlannedOwnershipRequest() {

        var decision = planned(1L);

        var expected = request(decision);

        var accepted = success();

        when(planning.plan(3, 10, null))
                .thenReturn(plan(decision));

        when(dispatch.dispatch(expected))
                .thenReturn(accepted);

        var result = coordinator(4).runOnce();

        assertEquals(1, result.discovered());

        assertEquals(1, result.planned());

        assertEquals(1, result.dispatched());

        assertFalse(result.degraded());

        verify(dispatch).dispatch(expected);

        verifyNoMoreInteractions(dispatch);
    }

    @Test
    void shouldDeferUnavailableOrCapacityExhaustedWorkers() {

        var first = deferred(1L, NO_CANDIDATE);

        var second = deferred(2L, CAPACITY_EXHAUSTED);

        when(planning.plan(3, 10, null))
                .thenReturn(plan(first, second));

        var result = coordinator(4).runOnce();

        assertEquals(2, result.discovered());

        assertEquals(2, result.deferred());

        assertEquals(1, result.count(NO_CANDIDATE));

        assertEquals(1, result.count(CAPACITY_EXHAUSTED));

        assertEquals(2, result.processing().skipped());

        assertEquals(0, result.dispatched());

        assertFalse(result.degraded());

        verifyNoInteractions(dispatch);
    }

    @Test
    void shouldReportIncompleteAndFailedWorkerSearches() {

        var first = deferred(1L, SEARCH_INCOMPLETE);

        var second = deferred(2L, SEARCH_FAILED);

        when(planning.plan(3, 10, null))
                .thenReturn(plan(first, second));

        var result = coordinator(4).runOnce();

        assertEquals(2, result.deferred());

        assertEquals(1, result.count(SEARCH_INCOMPLETE));

        assertEquals(1, result.count(SEARCH_FAILED));

        assertEquals(2, result.incompleteSearches());

        assertTrue(result.degraded());

        verifyNoInteractions(dispatch);
    }

    @Test
    void shouldDispatchAuthorizedPlanDespiteIncompleteSearch() {

        var decision = planned(1L, true);

        var expected = request(decision);

        var accepted = success();

        when(planning.plan(3, 10, null))
                .thenReturn(plan(decision));

        when(dispatch.dispatch(expected))
                .thenReturn(accepted);

        var result = coordinator(4).runOnce();

        assertEquals(1, result.dispatched());

        assertEquals(1, result.incompleteSearches());

        assertTrue(result.degraded());

        verify(dispatch).dispatch(expected);
    }

    @Test
    void shouldRespectTransactionalDispatchRejection() {

        var decision = planned(1L);

        var expected = request(decision);

        when(planning.plan(3, 10, null))
                .thenReturn(plan(decision));

        when(dispatch.dispatch(expected))
                .thenReturn(Optional.empty());

        var result = coordinator(4).runOnce();

        assertEquals(1, result.planned());

        assertEquals(0, result.dispatched());

        assertEquals(1, result.processing().skipped());

        assertEquals(0, result.processing().failed());

        assertFalse(result.degraded());
    }

    @Test
    void shouldIsolateIndividualDispatchFailures() {

        var first = planned(1L);

        var second = planned(2L);

        var third = planned(3L);

        var firstRequest = request(first);

        var secondRequest = request(second);

        var thirdRequest = request(third);

        var accepted = success();

        when(planning.plan(3, 10, null))
                .thenReturn(plan(first, second, third));

        when(dispatch.dispatch(firstRequest))
                .thenThrow(
                        new IllegalStateException("Controlled failure")
                );

        when(dispatch.dispatch(secondRequest))
                .thenReturn(Optional.empty());

        when(dispatch.dispatch(thirdRequest))
                .thenReturn(accepted);

        var result = coordinator(4).runOnce();

        assertEquals(3, result.planned());

        assertEquals(1, result.dispatched());

        assertEquals(1, result.processing().skipped());

        assertEquals(1, result.processing().failed());

        assertTrue(result.degraded());

        verify(dispatch).dispatch(thirdRequest);
    }

    @Test
    void shouldRecoverAfterPlanningDiscoveryFailure() {

        var decision = planned(1L);

        var expected = request(decision);

        var accepted = success();

        when(planning.plan(3, 10, null))

                .thenThrow(
                        new IllegalStateException("Temporary outage")
                )

                .thenReturn(plan(decision));

        when(dispatch.dispatch(expected))
                .thenReturn(accepted);

        var coordinator = coordinator(4);

        var first = coordinator.runOnce();

        assertEquals(0, first.dispatched());

        assertTrue(first.processing().discoveryFailure().isPresent());

        assertTrue(first.degraded());

        verifyNoInteractions(dispatch);

        var second = coordinator.runOnce();

        assertEquals(1, second.dispatched());

        assertFalse(second.degraded());
    }

    @Test
    void shouldProcessMultiplePlanningPagesWithinBudget() {

        var first = planned(1L);

        var second = planned(2L);

        var third = planned(3L);

        var next = cursor(2L);

        var accepted = success();

        when(planning.plan(3, 10, null))
                .thenReturn(plan(next, first, second));

        when(planning.plan(3, 10, next))
                .thenReturn(plan(third));

        when(dispatch.dispatch(any(DispatchRequest.class)))
                .thenReturn(accepted);

        var result = coordinator(4).runOnce();

        assertEquals(2, result.processing().pages());

        assertEquals(3, result.dispatched());

        assertTrue(result.processing().sweepCompleted());

        verify(dispatch, times(3))
                .dispatch(any(DispatchRequest.class));
    }

    @Test
    void shouldRetainCursorAndRevisitDeferredExecutions() {

        var deferred = deferred(1L, NO_CANDIDATE);

        var later = planned(2L);

        var recovered = planned(1L);

        var next = cursor(1L);

        var accepted = success();

        when(planning.plan(3, 10, null))

                .thenReturn(plan(next, deferred))

                .thenReturn(plan(recovered));

        when(planning.plan(3, 10, next))
                .thenReturn(plan(later));

        when(dispatch.dispatch(any(DispatchRequest.class)))
                .thenReturn(accepted);

        var coordinator = coordinator(1);

        var first = coordinator.runOnce();

        assertEquals(1, first.deferred());

        assertEquals(

                Optional.of(next),

                coordinator.continuationCursor()
        );

        verifyNoInteractions(dispatch);

        var second = coordinator.runOnce();

        assertEquals(1, second.dispatched());

        assertTrue(coordinator.continuationCursor().isEmpty());

        var third = coordinator.runOnce();

        assertEquals(1, third.dispatched());

        verify(dispatch, times(2))
                .dispatch(any(DispatchRequest.class));
    }

    @Test
    void shouldPreserveCursorAfterLaterPlanningFailure() {

        var first = planned(1L);

        var second = planned(2L);

        var next = cursor(1L);

        var accepted = success();

        when(planning.plan(3, 10, null))
                .thenReturn(plan(next, first));

        when(planning.plan(3, 10, next))

                .thenThrow(
                        new IllegalStateException("Page unavailable")
                )

                .thenReturn(plan(second));

        when(dispatch.dispatch(any(DispatchRequest.class)))
                .thenReturn(accepted);

        var coordinator = coordinator(4);

        var initial = coordinator.runOnce();

        assertEquals(1, initial.dispatched());

        assertTrue(initial.degraded());

        assertEquals(

                Optional.of(next),

                coordinator.continuationCursor()
        );

        var resumed = coordinator.runOnce();

        assertEquals(1, resumed.dispatched());

        assertFalse(resumed.degraded());

        assertTrue(coordinator.continuationCursor().isEmpty());

        verify(planning, times(1)).plan(3, 10, null);

        verify(planning, times(2)).plan(3, 10, next);
    }

    @Test
    void shouldRejectEnclosingTransactionBeforePlanning() {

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

            verifyNoInteractions(planning, dispatch);

        } finally {

            TransactionSynchronizationManager
                    .setActualTransactionActive(previous);
        }
    }
}
