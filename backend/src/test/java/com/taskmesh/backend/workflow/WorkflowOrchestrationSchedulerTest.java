package com.taskmesh.backend.workflow;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class WorkflowOrchestrationSchedulerTest {

    private WorkflowRepository workflows;

    private WorkflowOrchestrationProcessor processor;

    @BeforeEach
    void prepare() {

        workflows = mock(
                WorkflowRepository.class
        );

        processor = mock(
                WorkflowOrchestrationProcessor.class
        );

        when(processor.process(
                anyLong(),
                anyInt()
        )).thenAnswer(invocation ->

                new WorkflowOrchestrationProcessor.Result(

                        invocation.getArgument(0, Long.class),

                        0,

                        0
                )
        );
    }

    private WorkflowOrchestrationScheduler scheduler(

            int pageSize,

            int pages,

            int releaseLimit

    ) {

        return new WorkflowOrchestrationScheduler(

                workflows,

                processor,

                pageSize,

                pages,

                releaseLimit
        );
    }

    @Test
    void shouldBoundPagesAndRetainCursorAcrossTicks() {

        var scheduler = scheduler(
                2,
                2,
                5
        );

        when(workflows.findActiveRunIds(0, 2))
                .thenReturn(List.of(1L, 2L));

        when(workflows.findActiveRunIds(2, 2))
                .thenReturn(List.of(3L, 4L));

        when(workflows.findActiveRunIds(4, 2))
                .thenReturn(List.of(5L, 6L));

        when(workflows.findActiveRunIds(6, 2))
                .thenReturn(List.of(7L));

        var first = scheduler.runOnce();

        assertEquals(2, first.pages());

        assertEquals(4, first.attemptedRuns());

        assertEquals(4, first.nextCursor());

        verify(workflows, never())
                .findActiveRunIds(4, 2);

        var second = scheduler.runOnce();

        assertEquals(2, second.pages());

        assertEquals(3, second.attemptedRuns());

        assertEquals(0, second.nextCursor());

        for (long id = 1; id <= 7; id++) {

            verify(processor).process(id, 5);
        }
    }

    @Test
    void shouldAggregateReconciliationAndReleaseResults() {

        var scheduler = scheduler(
                10,
                2,
                5
        );

        when(workflows.findActiveRunIds(0, 10))
                .thenReturn(List.of(1L, 2L, 3L));

        when(processor.process(1, 5))
                .thenReturn(
                        new WorkflowOrchestrationProcessor.Result(
                                1, 2, 3, 2
                        )
                );

        when(processor.process(2, 5))
                .thenReturn(
                        new WorkflowOrchestrationProcessor.Result(
                                2, 1, 0
                        )
                );

        when(processor.process(3, 5))
                .thenReturn(
                        new WorkflowOrchestrationProcessor.Result(
                                3, 0, 4
                        )
                );

        var result = scheduler.runOnce();

        assertEquals(1, result.pages());

        assertEquals(3, result.attemptedRuns());

        assertEquals(0, result.failedRuns());

        assertEquals(3, result.reconciledNodes());

        assertEquals(7, result.releasedNodes());

        assertEquals(2, result.skippedNodes());

        assertEquals(0, result.nextCursor());

        assertFalse(result.discoveryFailed());
    }

    @Test
    void shouldContinueAfterIndividualWorkflowFailure() {

        var scheduler = scheduler(
                10,
                1,
                5
        );

        when(workflows.findActiveRunIds(0, 10))
                .thenReturn(List.of(1L, 2L, 3L));

        when(processor.process(2, 5))
                .thenThrow(
                        new IllegalStateException(
                                "Controlled workflow failure"
                        )
                );

        var result = scheduler.runOnce();

        assertEquals(3, result.attemptedRuns());

        assertEquals(1, result.failedRuns());

        assertEquals(0, result.nextCursor());

        var ordered = inOrder(processor);

        ordered.verify(processor).process(1, 5);

        ordered.verify(processor).process(2, 5);

        ordered.verify(processor).process(3, 5);
    }

    @Test
    void shouldRetryDiscoveryWithoutLosingCursor() {

        var scheduler = scheduler(
                2,
                2,
                5
        );

        when(workflows.findActiveRunIds(0, 2))
                .thenReturn(List.of(1L, 2L));

        when(workflows.findActiveRunIds(2, 2))

                .thenThrow(
                        new IllegalStateException(
                                "Controlled discovery failure"
                        )
                )

                .thenReturn(List.of(3L));

        var first = scheduler.runOnce();

        assertTrue(first.discoveryFailed());

        assertEquals(2, first.attemptedRuns());

        assertEquals(2, first.nextCursor());

        var second = scheduler.runOnce();

        assertFalse(second.discoveryFailed());

        assertEquals(1, second.attemptedRuns());

        assertEquals(0, second.nextCursor());

        verify(processor).process(1, 5);

        verify(processor).process(2, 5);

        verify(processor).process(3, 5);
    }

    @Test
    void shouldResetCursorAtEndOfDiscoverySweep() {

        var scheduler = scheduler(
                2,
                1,
                5
        );

        when(workflows.findActiveRunIds(0, 2))
                .thenReturn(List.of(10L, 11L));

        when(workflows.findActiveRunIds(11, 2))
                .thenReturn(List.of());

        var first = scheduler.runOnce();

        assertEquals(11, first.nextCursor());

        var second = scheduler.runOnce();

        assertEquals(0, second.attemptedRuns());

        assertEquals(0, second.nextCursor());

        var third = scheduler.runOnce();

        assertEquals(2, third.attemptedRuns());

        verify(processor, times(2))
                .process(10, 5);

        verify(processor, times(2))
                .process(11, 5);
    }

    @Test
    void shouldRejectInvalidSchedulerConfiguration() {

        assertThrows(

                IllegalArgumentException.class,

                () -> scheduler(0, 1, 1)
        );

        assertThrows(

                IllegalArgumentException.class,

                () -> scheduler(101, 1, 1)
        );

        assertThrows(

                IllegalArgumentException.class,

                () -> scheduler(1, 0, 1)
        );

        assertThrows(

                IllegalArgumentException.class,

                () -> scheduler(1, 21, 1)
        );

        assertThrows(

                IllegalArgumentException.class,

                () -> scheduler(1, 1, 0)
        );

        assertThrows(

                IllegalArgumentException.class,

                () -> scheduler(1, 1, 101)
        );

        assertDoesNotThrow(
                () -> scheduler(100, 20, 100)
        );
    }
}
