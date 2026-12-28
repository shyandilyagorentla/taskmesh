package com.taskmesh.backend.event;

import com.taskmesh.common.domain.EventType;
import com.taskmesh.common.event.LifecycleEventPayloads;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import java.time.Duration;
import java.time.Instant;
import java.util.EnumMap;
import java.util.EnumSet;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/**
 * Instruments committed execution lifecycle events.
 *
 * Metrics are observational and do not participate
 * in durable execution state or event delivery.
 */
final class ExecutionLifecycleMetrics {

    static final String EVENT_METRIC =
            "taskmesh.execution.lifecycle.events";

    static final String ELAPSED_METRIC =
            "taskmesh.execution.lifecycle.elapsed";

    private static final Logger LOGGER =
            LoggerFactory.getLogger(
                    ExecutionLifecycleMetrics.class
            );

    private static final Set<EventType> TRACKED_EVENTS =
            Set.copyOf(EnumSet.of(
                    EventType.EXECUTION_CREATED,
                    EventType.EXECUTION_SCHEDULED,
                    EventType.EXECUTION_QUEUED,
                    EventType.EXECUTION_STARTED,
                    EventType.EXECUTION_SUCCEEDED,
                    EventType.EXECUTION_FAILED,
                    EventType.EXECUTION_TIMED_OUT,
                    EventType.EXECUTION_RETRY_SCHEDULED,
                    EventType.EXECUTION_CANCEL_REQUESTED,
                    EventType.EXECUTION_CANCELLED,
                    EventType.EXECUTION_DEAD_LETTERED
            ));

    private static final Set<EventType> TERMINAL_EVENTS =
            Set.copyOf(EnumSet.of(
                    EventType.EXECUTION_SUCCEEDED,
                    EventType.EXECUTION_CANCELLED,
                    EventType.EXECUTION_DEAD_LETTERED
            ));

    private final Map<EventType, Counter> counters;

    private final Map<EventType, Timer> timers;

    private ExecutionLifecycleMetrics() {

        this.counters = Map.of();
        this.timers = Map.of();
    }

    static ExecutionLifecycleMetrics disabled() {

        return new ExecutionLifecycleMetrics();
    }

    ExecutionLifecycleMetrics(MeterRegistry registry) {

        Objects.requireNonNull(registry);

        Map<EventType, Counter> registeredCounters =
                new EnumMap<>(EventType.class);

        Map<EventType, Timer> registeredTimers =
                new EnumMap<>(EventType.class);

        for (EventType event : TRACKED_EVENTS) {

            Counter counter = Counter.builder(EVENT_METRIC)
                    .description(
                            "Committed execution lifecycle events"
                    )
                    .tag("event", label(event))
                    .register(registry);

            registeredCounters.put(event, counter);
        }

        for (EventType event : TERMINAL_EVENTS) {

            Timer timer = Timer.builder(ELAPSED_METRIC)
                    .description(
                            "Elapsed time from scheduled execution "
                            + "to terminal completion"
                    )
                    .tag("outcome", label(event))
                    .register(registry);

            registeredTimers.put(event, timer);
        }

        this.counters = Map.copyOf(registeredCounters);
        this.timers = Map.copyOf(registeredTimers);
    }

    void recordAfterCommit(
            EventType eventType,
            LifecycleEventPayloads.Payload payload
    ) {

        if (eventType == null
                || counters.isEmpty()
                || !(payload instanceof
                    LifecycleEventPayloads.ExecutionLifecycle execution)) {

            return;
        }

        Counter counter = counters.get(eventType);

        if (counter == null) {
            return;
        }

        if (!TransactionSynchronizationManager
                    .isActualTransactionActive()
                || !TransactionSynchronizationManager
                    .isSynchronizationActive()) {

            return;
        }

        Timer timer = timers.get(eventType);

        // Capture immutable timestamps before the transaction
        // completes. Never retain a managed JPA entity.
        Instant scheduledAt = execution.scheduledAt();
        Instant completedAt = execution.completedAt();

        try {

            TransactionSynchronizationManager
                    .registerSynchronization(
                            new TransactionSynchronization() {

                @Override
                public void afterCommit() {

                    incrementSafely(counter);

                    recordElapsedSafely(
                            timer,
                            scheduledAt,
                            completedAt
                    );
                }
            });

        } catch (RuntimeException exception) {

            LOGGER.warn(
                    "Execution metrics synchronization unavailable"
            );
        }
    }

    private static void incrementSafely(Counter counter) {

        try {

            counter.increment();

        } catch (RuntimeException exception) {

            LOGGER.warn(
                    "Execution lifecycle counter recording failed"
            );
        }
    }

    private static void recordElapsedSafely(
            Timer timer,
            Instant scheduledAt,
            Instant completedAt
    ) {

        if (timer == null
                || scheduledAt == null
                || completedAt == null
                || completedAt.isBefore(scheduledAt)) {

            return;
        }

        try {

            timer.record(
                    Duration.between(
                            scheduledAt,
                            completedAt
                    )
            );

        } catch (RuntimeException exception) {

            LOGGER.warn(
                    "Execution lifecycle duration recording failed"
            );
        }
    }

    private static String label(EventType eventType) {

        return eventType.name()
                .substring("EXECUTION_".length())
                .toLowerCase(Locale.ROOT);
    }
}
