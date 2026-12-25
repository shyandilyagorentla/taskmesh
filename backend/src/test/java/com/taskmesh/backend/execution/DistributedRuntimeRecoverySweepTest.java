package com.taskmesh.backend.execution;

import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.ArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BiFunction;

import static org.junit.jupiter.api.Assertions.*;

class DistributedRuntimeRecoverySweepTest {

    private DistributedRuntimeRecoverySweep<Long> sweep(

            BiFunction<Integer, Long, List<Long>> discovery

    ) {

        var settings = new DistributedRuntimeSettings(
                2,
                25,
                4,
                1000L,
                3000L
        );

        return new DistributedRuntimeRecoverySweep<>(
                new DistributedRuntimeBatchProcessor(settings),
                discovery,
                Long::longValue
        );
    }

    @Test
    void shouldAdvancePastUnresolvedCandidates() {

        var sweep = sweep((limit, after) ->
                after == 0L
                        ? List.of(1L, 2L)
                        : List.of(3L)
        );

        var first = sweep.runOnce(candidate -> false);

        assertEquals(2, first.skipped());
        assertEquals(2L, sweep.continuationRowId());

        var second = sweep.runOnce(candidate -> true);

        assertEquals(1, second.applied());
        assertEquals(0L, sweep.continuationRowId());
    }

    @Test
    void shouldAdvancePastFailedCandidates() {

        var sweep = sweep((limit, after) ->
                after == 0L
                        ? List.of(1L, 2L)
                        : List.of(3L)
        );

        var first = sweep.runOnce(candidate -> {
            throw new IllegalStateException("Controlled failure");
        });

        assertEquals(2, first.failed());
        assertEquals(2L, sweep.continuationRowId());

        var second = sweep.runOnce(candidate -> true);

        assertEquals(1, second.applied());
        assertEquals(0L, sweep.continuationRowId());
    }

    @Test
    void shouldWrapAfterEmptyContinuationPage() {

        var sweep = sweep((limit, after) ->
                after == 0L
                        ? List.of(1L, 2L)
                        : List.of()
        );

        sweep.runOnce(candidate -> false);

        assertEquals(2L, sweep.continuationRowId());

        var empty = sweep.runOnce(candidate -> true);

        assertEquals(0, empty.discovered());
        assertEquals(0L, sweep.continuationRowId());

        var revisited = sweep.runOnce(candidate -> true);

        assertEquals(2, revisited.applied());
    }

    @Test
    void shouldPreserveCursorAfterDiscoveryFailure() {

        AtomicInteger calls = new AtomicInteger();

        var sweep = sweep((limit, after) -> {

            int call = calls.incrementAndGet();

            if (call == 1) {
                return List.of(1L, 2L);
            }

            assertEquals(2L, after.longValue());

            if (call == 2) {
                throw new IllegalStateException("Temporary outage");
            }

            return List.of(3L);
        });

        sweep.runOnce(candidate -> true);

        var failed = sweep.runOnce(candidate -> true);

        assertTrue(failed.discoveryFailure().isPresent());
        assertEquals(2L, sweep.continuationRowId());

        var resumed = sweep.runOnce(candidate -> true);

        assertEquals(1, resumed.applied());
        assertEquals(0L, sweep.continuationRowId());
    }

    @Test
    void shouldRejectUnorderedDiscoveryResults() {

        var sweep = sweep((limit, after) ->
                List.of(2L, 1L)
        );

        var result = sweep.runOnce(candidate -> {
            fail("Invalid page must not be processed");
            return false;
        });

        assertTrue(result.discoveryFailure().isPresent());
        assertEquals(0L, sweep.continuationRowId());
    }

    @Test
    void shouldRejectRepeatedExecutionIdentity() {

        var sweep = sweep((limit, after) ->
                List.of(1L, 1L)
        );

        var result = sweep.runOnce(candidate -> {
            fail("Repeated candidate must not be processed");
            return false;
        });

        assertTrue(result.discoveryFailure().isPresent());
        assertEquals(0L, sweep.continuationRowId());
    }

    @Test
    void shouldRejectOversizedDiscoveryBatch() {

        var sweep = sweep((limit, after) ->
                List.of(1L, 2L, 3L)
        );

        var result = sweep.runOnce(candidate -> {
            fail("Oversized page must not be processed");
            return false;
        });

        assertTrue(result.discoveryFailure().isPresent());
        assertEquals(0L, sweep.continuationRowId());
    }

    @Test
    void shouldMaintainIndependentSweepCursors() {

        List<Long> firstCursors = new ArrayList<>();

        List<Long> secondCursors = new ArrayList<>();

        var first = sweep((limit, after) -> {

            firstCursors.add(after);

            return List.of(after + 1, after + 2);
        });

        var second = sweep((limit, after) -> {

            secondCursors.add(after);

            return List.of();
        });

        first.runOnce(candidate -> false);

        second.runOnce(candidate -> false);

        first.runOnce(candidate -> false);

        second.runOnce(candidate -> false);

        assertEquals(List.of(0L, 2L), firstCursors);

        assertEquals(List.of(0L, 0L), secondCursors);

        assertEquals(4L, first.continuationRowId());

        assertEquals(0L, second.continuationRowId());
    }
}
