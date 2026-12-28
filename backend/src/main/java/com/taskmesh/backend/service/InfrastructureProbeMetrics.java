package com.taskmesh.backend.service;

import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;

import java.util.EnumMap;
import java.util.Map;
import java.util.Objects;
import java.util.function.Supplier;

/**
 * Bounded instrumentation for existing infrastructure probes.
 * Does not initiate any infrastructure requests.
 */
final class InfrastructureProbeMetrics {

    static final String METRIC_NAME =
            "taskmesh.infrastructure.probe";

    enum Dependency {

        POSTGRES("postgres"),
        KAFKA("kafka"),
        REDIS("redis");

        private final String label;

        Dependency(String label) {
            this.label = label;
        }
    }

    private enum Outcome {

        UP("up"),
        NOT_UP("not_up");

        private final String label;

        Outcome(String label) {
            this.label = label;
        }
    }

    private final MeterRegistry registry;

    private final Map<Dependency, Map<Outcome, Timer>> timers;

    private InfrastructureProbeMetrics() {

        this.registry = null;
        this.timers = Map.of();
    }

    static InfrastructureProbeMetrics disabled() {

        return new InfrastructureProbeMetrics();
    }

    InfrastructureProbeMetrics(MeterRegistry registry) {

        this.registry = Objects.requireNonNull(registry);

        Map<Dependency, Map<Outcome, Timer>> registered =
                new EnumMap<>(Dependency.class);

        for (Dependency dependency : Dependency.values()) {

            Map<Outcome, Timer> outcomes =
                    new EnumMap<>(Outcome.class);

            for (Outcome outcome : Outcome.values()) {

                Timer timer = Timer.builder(METRIC_NAME)
                        .description(
                                "Duration of TaskMesh infrastructure probes"
                        )
                        .tag("dependency", dependency.label)
                        .tag("outcome", outcome.label)
                        .register(registry);

                outcomes.put(outcome, timer);
            }

            registered.put(dependency, Map.copyOf(outcomes));
        }

        this.timers = Map.copyOf(registered);
    }

    String record(
            Dependency dependency,
            Supplier<String> probe
    ) {

        Objects.requireNonNull(dependency);
        Objects.requireNonNull(probe);

        if (registry == null) {
            return probe.get();
        }

        Timer.Sample sample = Timer.start(registry);

        Outcome outcome = Outcome.NOT_UP;

        try {

            String result = probe.get();

            if ("UP".equals(result)) {
                outcome = Outcome.UP;
            }

            return result;

        } finally {

            sample.stop(
                    timers.get(dependency).get(outcome)
            );
        }
    }
}
