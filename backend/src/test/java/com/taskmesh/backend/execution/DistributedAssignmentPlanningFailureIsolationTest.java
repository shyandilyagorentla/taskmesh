package com.taskmesh.backend.execution;

import com.taskmesh.backend.worker.presence.WorkerCandidateSelectionService;

import com.taskmesh.common.domain.JobPriority;
import com.taskmesh.common.domain.JobType;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.dao.InvalidDataAccessResourceUsageException;
import org.springframework.dao.QueryTimeoutException;
import org.springframework.dao.RecoverableDataAccessException;

import java.time.Instant;

import java.util.List;
import java.util.Optional;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class DistributedAssignmentPlanningFailureIsolationTest {

    private DistributedExecutionDiscoveryService discovery;

    private DistributedExecutionCandidateMatchingService matching;

    private DistributedAssignmentPlanningService planner;

    private static final Instant AVAILABLE_AT =
            Instant.parse("2026-01-01T00:00:00Z");

    @BeforeEach
    void prepare() {

        discovery = mock(
                DistributedExecutionDiscoveryService.class
        );

        matching = mock(
                DistributedExecutionCandidateMatchingService.class
        );

        planner = new DistributedAssignmentPlanningService(
                discovery,
                matching
        );
    }

    @Test
    void shouldIsolateFailedJobTypeAndContinueHealthySearches() {

        var failedFirst = execution(
                1,
                JobType.CHECKSUM
        );

        var healthy = execution(
                2,
                JobType.SIMULATION
        );

        var failedSecond = execution(
                3,
                JobType.CHECKSUM
        );

        var anotherHealthy = execution(
                4,
                JobType.REPORT_GENERATION
        );

        page(
                failedFirst,
                healthy,
                failedSecond,
                anotherHealthy
        );

        when(matching.match(failedFirst, 100))
                .thenThrow(
                        new DataAccessResourceFailureException(
                                "Simulated candidate search outage"
                        )
                );

        var simulationWorker = worker(
                "simulation-worker",
                UUID.randomUUID(),
                1
        );

        var reportWorker = worker(
                "report-worker",
                UUID.randomUUID(),
                1
        );

        observe(
                healthy,
                false,
                0,
                simulationWorker
        );

        observe(
                anotherHealthy,
                false,
                0,
                reportWorker
        );

        var plan = planner.plan(
                100,
                100,
                null
        );

        assertEquals(4, plan.discovered());

        assertEquals(2, plan.planned());

        assertEquals(2, plan.deferred());

        assertEquals(2, plan.searchFailed());

        assertFailed(
                plan.decisions().get(0)
        );

        assertTrue(
                plan.decisions().get(1).planned()
        );

        assertFailed(
                plan.decisions().get(2)
        );

        assertTrue(
                plan.decisions().get(3).planned()
        );

        assertEquals(
                simulationWorker,

                plan.decisions().get(1)
                        .worker().orElseThrow()
        );

        assertEquals(
                reportWorker,

                plan.decisions().get(3)
                        .worker().orElseThrow()
        );

        verify(matching).match(
                failedFirst,
                100
        );

        verify(matching).match(
                healthy,
                100
        );

        verify(matching).match(
                anotherHealthy,
                100
        );

        verifyNoMoreInteractions(matching);
    }

    @Test
    void shouldHandleTransientAndRecoverableFailures() {

        var first = execution(
                1,
                JobType.SIMULATION
        );

        var second = execution(
                2,
                JobType.CHECKSUM
        );

        page(first, second);

        when(matching.match(first, 100))
                .thenThrow(
                        new QueryTimeoutException(
                                "Simulated query timeout"
                        )
                );

        when(matching.match(second, 100))
                .thenThrow(
                        new RecoverableDataAccessException(
                                "Simulated recoverable connection failure"
                        )
                );

        var plan = planner.plan(
                100,
                100,
                null
        );

        assertEquals(2, plan.discovered());

        assertEquals(0, plan.planned());

        assertEquals(2, plan.searchFailed());

        plan.decisions().forEach(
                this::assertFailed
        );
    }

    @Test
    void shouldRetryPreviouslyFailedSearchInNextPlanningBatch() {

        var execution = execution(
                1,
                JobType.SIMULATION
        );

        page(execution);

        var availableWorker = worker(
                "recovered-worker",
                UUID.randomUUID(),
                1
        );

        var recovered = observation(
                execution,
                false,
                0,
                availableWorker
        );

        when(matching.match(execution, 100))

                .thenThrow(
                        new DataAccessResourceFailureException(
                                "Temporary search failure"
                        )
                )

                .thenReturn(recovered);

        var first = planner.plan(
                100,
                100,
                null
        );

        assertEquals(0, first.planned());

        assertEquals(1, first.searchFailed());

        var second = planner.plan(
                100,
                100,
                null
        );

        assertEquals(1, second.planned());

        assertEquals(0, second.searchFailed());

        assertEquals(
                availableWorker,

                second.decisions().getFirst()
                        .worker().orElseThrow()
        );

        verify(matching, times(2)).match(
                execution,
                100
        );
    }

    @Test
    void shouldPropagateUnexpectedProgrammingErrors() {

        var execution = execution(
                1,
                JobType.SIMULATION
        );

        page(execution);

        var failure = new IllegalStateException(
                "Unexpected invariant violation"
        );

        when(matching.match(execution, 100))
                .thenThrow(failure);

        var thrown = assertThrows(
                IllegalStateException.class,

                () -> planner.plan(
                        100,
                        100,
                        null
                )
        );

        assertSame(failure, thrown);
    }

    @Test
    void shouldPropagateNonRecoverableDataAccessErrors() {

        var execution = execution(
                1,
                JobType.SIMULATION
        );

        page(execution);

        var failure =
                new InvalidDataAccessResourceUsageException(
                        "Simulated invalid database query"
                );

        when(matching.match(execution, 100))
                .thenThrow(failure);

        var thrown = assertThrows(
                InvalidDataAccessResourceUsageException.class,

                () -> planner.plan(
                        100,
                        100,
                        null
                )
        );

        assertSame(failure, thrown);
    }

    @Test
    void shouldPropagateExecutionDiscoveryFailure() {

        var failure =
                new DataAccessResourceFailureException(
                        "Execution discovery unavailable"
                );

        when(discovery.discover(100, null))
                .thenThrow(failure);

        var thrown = assertThrows(
                DataAccessResourceFailureException.class,

                () -> planner.plan(
                        100,
                        100,
                        null
                )
        );

        assertSame(failure, thrown);

        verifyNoInteractions(matching);
    }

    @Test
    void shouldUseMinimumObservedCapacityAcrossJobTypes() {

        var simulation = execution(
                1,
                JobType.SIMULATION
        );

        var checksum = execution(
                2,
                JobType.CHECKSUM
        );

        var anotherSimulation = execution(
                3,
                JobType.SIMULATION
        );

        page(
                simulation,
                checksum,
                anotherSimulation
        );

        UUID instance = UUID.randomUUID();

        observe(
                simulation,
                false,
                0,
                worker(
                        "shared-worker",
                        instance,
                        4
                )
        );

        observe(
                checksum,
                false,
                0,
                worker(
                        "shared-worker",
                        instance,
                        1
                )
        );

        var plan = planner.plan(
                100,
                100,
                null
        );

        assertEquals(1, plan.planned());

        assertEquals(2, plan.deferred());

        assertEquals(0, plan.searchFailed());

        assertTrue(
                plan.decisions().getFirst()
                        .planned()
        );

        for (int index = 1; index < 3; index++) {

            assertEquals(
                    DistributedAssignmentPlanningService
                            .Disposition.CAPACITY_EXHAUSTED,

                    plan.decisions().get(index)
                            .disposition()
            );
        }

        verify(matching).match(
                simulation,
                100
        );

        verify(matching).match(
                checksum,
                100
        );

        verifyNoMoreInteractions(matching);
    }

    @Test
    void shouldExcludeConflictingIncarnationsAndUseHealthyFallback() {

        var simulation = execution(
                1,
                JobType.SIMULATION
        );

        var checksum = execution(
                2,
                JobType.CHECKSUM
        );

        page(simulation, checksum);

        var original = worker(
                "conflicting-worker",
                UUID.randomUUID(),
                8
        );

        var replacement = worker(
                "conflicting-worker",
                UUID.randomUUID(),
                8
        );

        var fallback = worker(
                "healthy-fallback",
                UUID.randomUUID(),
                1
        );

        observe(
                simulation,
                false,
                0,
                original,
                fallback
        );

        observe(
                checksum,
                false,
                0,
                replacement
        );

        var plan = planner.plan(
                100,
                100,
                null
        );

        assertEquals(1, plan.planned());

        assertEquals(1, plan.deferred());

        assertEquals(
                fallback,

                plan.decisions().getFirst()
                        .worker().orElseThrow()
        );

        assertTrue(
                plan.decisions().getFirst()
                        .searchMayBeIncomplete()
        );

        assertIncomplete(
                plan.decisions().getLast()
        );
    }

    @Test
    void shouldDeferAllObservationsOfConflictingWorkerIncarnation() {

        var simulation = execution(
                1,
                JobType.SIMULATION
        );

        var checksum = execution(
                2,
                JobType.CHECKSUM
        );

        page(simulation, checksum);

        observe(
                simulation,
                false,
                0,
                worker(
                        "conflicting-worker",
                        UUID.randomUUID(),
                        4
                )
        );

        observe(
                checksum,
                false,
                0,
                worker(
                        "conflicting-worker",
                        UUID.randomUUID(),
                        4
                )
        );

        var plan = planner.plan(
                100,
                100,
                null
        );

        assertEquals(0, plan.planned());

        assertEquals(2, plan.deferred());

        assertEquals(0, plan.searchFailed());

        plan.decisions().forEach(
                this::assertIncomplete
        );
    }

    @Test
    void shouldPreservePartialSearchDiagnosticsAndAvailableCandidates() {

        var first = execution(
                1,
                JobType.SIMULATION
        );

        var second = execution(
                2,
                JobType.SIMULATION
        );

        var third = execution(
                3,
                JobType.CHECKSUM
        );

        page(first, second, third);

        var healthy = worker(
                "available-worker",
                UUID.randomUUID(),
                1
        );

        // Some worker presence lookups failed,
        // but one healthy worker was found.
        observe(
                first,
                false,
                2,
                healthy
        );

        // Truncated search with no known candidates.
        observe(
                third,
                true,
                0
        );

        var plan = planner.plan(
                100,
                100,
                null
        );

        assertEquals(3, plan.discovered());

        assertEquals(1, plan.planned());

        assertEquals(2, plan.deferred());

        assertEquals(0, plan.searchFailed());

        var planned =
                plan.decisions().getFirst();

        assertEquals(
                healthy,
                planned.worker().orElseThrow()
        );

        assertTrue(
                planned.searchMayBeIncomplete()
        );

        assertIncomplete(
                plan.decisions().get(1)
        );

        assertIncomplete(
                plan.decisions().get(2)
        );

        verify(matching).match(
                first,
                100
        );

        verify(matching).match(
                third,
                100
        );

        verifyNoMoreInteractions(matching);
    }

    private DistributedExecutionDiscoveryService.Candidate
    execution(
            long id,
            JobType type
    ) {

        return new DistributedExecutionDiscoveryService.Candidate(
                id,
                UUID.randomUUID(),
                id,
                type,
                JobPriority.NORMAL,
                20,
                0L,
                1,
                300,
                AVAILABLE_AT
        );
    }

    private WorkerCandidateSelectionService.Candidate
    worker(
            String workerId,
            UUID instanceId,
            int slots
    ) {

        return new WorkerCandidateSelectionService.Candidate(
                workerId,
                instanceId,
                slots
        );
    }

    private void page(
            DistributedExecutionDiscoveryService.Candidate... executions
    ) {

        when(discovery.discover(100, null))
                .thenReturn(
                        new DistributedExecutionDiscoveryService.Page(
                                List.of(executions),
                                Optional.empty()
                        )
                );
    }

    private DistributedExecutionCandidateMatchingService.Match
    observation(
            DistributedExecutionDiscoveryService.Candidate execution,

            boolean truncated,

            int lookupFailures,

            WorkerCandidateSelectionService.Candidate... candidates
    ) {

        var selection = mock(
                WorkerCandidateSelectionService.Selection.class
        );

        when(selection.candidates())
                .thenReturn(
                        List.of(candidates)
                );

        when(selection.windowMayBeTruncated())
                .thenReturn(truncated);

        when(selection.presenceLookupFailures())
                .thenReturn(lookupFailures);

        return new DistributedExecutionCandidateMatchingService.Match(
                execution,
                selection
        );
    }

    private void observe(
            DistributedExecutionDiscoveryService.Candidate execution,

            boolean truncated,

            int lookupFailures,

            WorkerCandidateSelectionService.Candidate... candidates
    ) {

        var result = observation(
                execution,
                truncated,
                lookupFailures,
                candidates
        );

        when(matching.match(execution, 100))
                .thenReturn(result);
    }

    private void assertFailed(
            DistributedAssignmentPlanningService.Decision decision
    ) {

        assertEquals(
                DistributedAssignmentPlanningService
                        .Disposition.SEARCH_FAILED,

                decision.disposition()
        );

        assertFalse(decision.planned());

        assertTrue(decision.worker().isEmpty());

        assertTrue(
                decision.searchMayBeIncomplete()
        );
    }

    private void assertIncomplete(
            DistributedAssignmentPlanningService.Decision decision
    ) {

        assertEquals(
                DistributedAssignmentPlanningService
                        .Disposition.SEARCH_INCOMPLETE,

                decision.disposition()
        );

        assertFalse(decision.planned());

        assertTrue(decision.worker().isEmpty());

        assertTrue(
                decision.searchMayBeIncomplete()
        );
    }
}
