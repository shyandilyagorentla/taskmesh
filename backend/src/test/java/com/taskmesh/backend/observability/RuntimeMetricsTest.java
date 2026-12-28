package com.taskmesh.backend.observability;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;
import java.util.concurrent.atomic.AtomicInteger;
import static org.junit.jupiter.api.Assertions.*;
import static com.taskmesh.backend.observability.RuntimeMetrics.Operation.*;
import static com.taskmesh.backend.observability.RuntimeMetrics.Outcome.*;
class RuntimeMetricsTest {
    @Test void recordsBoundedOutcomesAndMutations() {
        var registry = new SimpleMeterRegistry();
        try {
            var metrics = new RuntimeMetrics(registry);
            assertEquals(65, registry.getMeters().size());
            assertEquals(3, metrics.observe(ASSIGNMENT_DISPATCH, () -> 3, value -> SUCCESS));
            metrics.mutations(ASSIGNMENT_DISPATCH, 3);
            metrics.mutations(ASSIGNMENT_DISPATCH, 0);
            assertEquals(3.0, registry.get("taskmesh.runtime.reported.mutations").tag("operation","assignment_dispatch").counter().count());
            assertEquals(1, registry.get("taskmesh.runtime.operation").tags("operation","assignment_dispatch","outcome","success").timer().count());
        } finally {
            registry.close();
        }
    }
    @Test void recordsFailureAndRethrowsSameException() {
        var registry = new SimpleMeterRegistry();
        try {
            var metrics = new RuntimeMetrics(registry);
            var failure = new IllegalStateException("original");
            assertSame(failure, assertThrows(IllegalStateException.class, () -> metrics.observe(LOCAL_POLL, () -> { throw failure; }, value -> SUCCESS)));
            assertEquals(1, registry.get("taskmesh.runtime.operation").tags("operation","local_poll","outcome","failed").timer().count());
        } finally {
            registry.close();
        }
    }
    @Test void disabledExecutesExactlyOnce() {
        var calls = new AtomicInteger();
        assertEquals(1, RuntimeMetrics.disabled().observe(LOCAL_POLL, calls::incrementAndGet, value -> SUCCESS));
        assertEquals(1, calls.get());
    }
    @Test void keepsDegradedAndSkippedIndependent() {
        var registry = new SimpleMeterRegistry();
        try {
            var metrics = new RuntimeMetrics(registry);
            metrics.observe(DISTRIBUTED_CYCLE, () -> 0, value -> DEGRADED);
            metrics.observe(DISTRIBUTED_CYCLE, () -> 0, value -> SKIPPED);
            assertEquals(1, registry.get("taskmesh.runtime.operation").tags("operation","distributed_cycle","outcome","degraded").timer().count());
            assertEquals(1, registry.get("taskmesh.runtime.operation").tags("operation","distributed_cycle","outcome","skipped").timer().count());
        } finally {
            registry.close();
        }
    }
}
