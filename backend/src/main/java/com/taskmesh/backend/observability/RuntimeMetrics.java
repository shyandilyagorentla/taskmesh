package com.taskmesh.backend.observability;

import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import io.micrometer.core.instrument.Counter;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.stereotype.Component;
import java.util.EnumMap;
import java.util.Locale;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;
import java.util.function.Function;

/** Measures existing calls, including degraded results, without changing control flow. */
@Component
public final class RuntimeMetrics {
    public enum Operation { LOCAL_POLL, DISTRIBUTED_CYCLE, DISTRIBUTED_ENQUEUE,
        SCHEDULE_COMPLETION, SCHEDULE_DUE, WORKFLOW, PRESENCE_RECONCILIATION,
        ASSIGNMENT_RECOVERY, RESULT_APPLICATION, LEASE_RECOVERY,
        RETRY_RECONCILIATION, ASSIGNMENT_DISPATCH, FENCING_CALCULATION }
    public enum Outcome { SUCCESS, DEGRADED, FAILED, SKIPPED }
    private final EnumMap<Operation, EnumMap<Outcome, Timer>> timers = new EnumMap<>(Operation.class);
    private final EnumMap<Operation, Counter> changes = new EnumMap<>(Operation.class);
    @org.springframework.beans.factory.annotation.Autowired
    public RuntimeMetrics(ObjectProvider<MeterRegistry> provider) {
        this(provider.getIfAvailable());
    }
    RuntimeMetrics(MeterRegistry registry) {
        if (registry == null) return;
        for (var operation : Operation.values()) {
            var byOutcome = new EnumMap<Outcome, Timer>(Outcome.class);
            for (var outcome : Outcome.values()) {
                byOutcome.put(outcome, Timer.builder("taskmesh.runtime.operation")
                    .tag("operation", label(operation)).tag("outcome", label(outcome)).register(registry));
            }
            timers.put(operation, byOutcome);
            changes.put(operation, Counter.builder("taskmesh.runtime.reported.mutations")
                    .tag("operation", label(operation)).register(registry));
        }
    }
    public static RuntimeMetrics disabled() { return new RuntimeMetrics((MeterRegistry) null); }
    private static String label(Enum<?> e) { return e.name().toLowerCase(Locale.ROOT); }
    public <T> T observe(Operation operation, Supplier<T> action, Function<T, Outcome> classify) {
        if (timers.isEmpty()) return action.get();
        long start = System.nanoTime();
        Outcome outcome = Outcome.FAILED;
        try {
            T result = action.get();
            // Instrumentation/classification must not affect business results.
            try { outcome = classify.apply(result); } catch (RuntimeException ignored) { outcome = Outcome.DEGRADED; }
            return result;
        } finally {
            try { timers.get(operation).get(outcome).record(System.nanoTime() - start, TimeUnit.NANOSECONDS); }
            catch (RuntimeException ignored) { /* Observational only. */ }
        }
    }
    public void mutations(Operation operation, long count) {
        if (count <= 0 || changes.isEmpty()) return;
        try { changes.get(operation).increment(count); } catch (RuntimeException ignored) { }
    }
}
