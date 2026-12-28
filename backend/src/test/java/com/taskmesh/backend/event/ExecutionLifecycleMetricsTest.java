package com.taskmesh.backend.event;

import com.taskmesh.backend.entity.OutboxEvent;
import com.taskmesh.backend.repository.OutboxEventRepository;

import com.taskmesh.common.domain.*;
import com.taskmesh.common.event.EventEnvelope;
import com.taskmesh.common.event.LifecycleEventPayloads;

import io.micrometer.core.instrument.Timer;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.AbstractPlatformTransactionManager;
import org.springframework.transaction.support.DefaultTransactionStatus;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.Instant;
import java.time.ZoneOffset;
import java.time.OffsetDateTime;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class ExecutionLifecycleMetricsTest {

    private static final Instant NOW =
            Instant.parse("2026-12-28T08:00:00Z");

    private SimpleMeterRegistry registry;

    private ExecutionLifecycleMetrics metrics;

    private OutboxEventRepository repository;

    private JdbcTemplate jdbc;

    private OutboxEventWriter writer;

    private TransactionTemplate transaction;

    @BeforeEach
    void initialize() {

        registry = new SimpleMeterRegistry();

        metrics = new ExecutionLifecycleMetrics(registry);

        repository = mock(OutboxEventRepository.class);

        jdbc = mock(JdbcTemplate.class);

        when(jdbc.queryForObject(
                "SELECT transaction_timestamp()",
                OffsetDateTime.class
        )).thenReturn(NOW.atOffset(ZoneOffset.UTC));

        writer = new OutboxEventWriter(
                repository,
                jdbc
        );

        writer.configureMetrics(registry);

        transaction = new TransactionTemplate(
                new TestTransactionManager()
        );
    }

    @AfterEach
    void cleanup() {

        registry.close();
    }

    @Test
    void shouldRegisterExactlyFourteenBoundedMeters() {

        assertEquals(14, registry.getMeters().size());

        assertEquals(
                11,
                registry.find(
                        ExecutionLifecycleMetrics.EVENT_METRIC
                ).counters().size()
        );

        assertEquals(
                3,
                registry.find(
                        ExecutionLifecycleMetrics.ELAPSED_METRIC
                ).timers().size()
        );

        registry.getMeters().forEach(meter -> {

            assertEquals(
                    1,
                    meter.getId().getTags().size()
            );
        });
    }

    @Test
    void shouldRecordLifecycleEventOnlyAfterCommit() {

        transaction.executeWithoutResult(status -> {

            EventEnvelope event = writer.append(
                    EventType.EXECUTION_SUCCEEDED,
                    execution(
                            ExecutionStatus.SUCCEEDED,
                            NOW,
                            NOW.plusSeconds(4)
                    ),
                    NOW.plusSeconds(4)
            );

            assertNotNull(event);

            assertEquals(
                    0.0,
                    count("succeeded")
            );

            assertEquals(
                    0L,
                    timer("succeeded").count()
            );
        });

        assertEquals(1.0, count("succeeded"));
        assertEquals(1L, timer("succeeded").count());

        assertEquals(
                4.0,
                timer("succeeded").totalTime(
                        TimeUnit.SECONDS
                ),
                0.001
        );

        verify(repository, times(1))
                .saveAndFlush(any(OutboxEvent.class));
    }

    @Test
    void shouldDiscardMeasurementsOnRollback() {

        transaction.executeWithoutResult(status -> {

            writer.append(
                    EventType.EXECUTION_SUCCEEDED,
                    execution(
                            ExecutionStatus.SUCCEEDED,
                            NOW,
                            NOW.plusSeconds(2)
                    ),
                    NOW.plusSeconds(2)
            );

            status.setRollbackOnly();
        });

        assertEquals(0.0, count("succeeded"));
        assertEquals(0L, timer("succeeded").count());
    }

    @Test
    void shouldDiscardMeasurementsOnTransactionException() {

        assertThrows(
                IllegalStateException.class,
                () -> transaction.executeWithoutResult(status -> {

                    writer.append(
                            EventType.EXECUTION_STARTED,
                            execution(
                                    ExecutionStatus.RUNNING,
                                    NOW,
                                    null
                            ),
                            NOW
                    );

                    throw new IllegalStateException(
                            "Force transaction rollback"
                    );
                })
        );

        assertEquals(0.0, count("started"));
    }

    @Test
    void shouldPreserveOriginalOutboxPersistenceFailure() {

        IllegalStateException original =
                new IllegalStateException("Persistence failed");

        when(repository.saveAndFlush(
                any(OutboxEvent.class)
        )).thenThrow(original);

        IllegalStateException actual = assertThrows(
                IllegalStateException.class,
                () -> transaction.executeWithoutResult(status -> {

                    writer.append(
                            EventType.EXECUTION_STARTED,
                            execution(
                                    ExecutionStatus.RUNNING,
                                    NOW,
                                    null
                            ),
                            NOW
                    );
                })
        );

        assertSame(original, actual);
        assertEquals(0.0, count("started"));
    }

    @Test
    void shouldIgnoreCallsWithoutActiveTransaction() {

        metrics.recordAfterCommit(
                EventType.EXECUTION_SUCCEEDED,
                execution(
                        ExecutionStatus.SUCCEEDED,
                        NOW,
                        NOW.plusSeconds(1)
                )
        );

        assertEquals(0.0, count("succeeded"));
        assertEquals(0L, timer("succeeded").count());
    }

    @Test
    void shouldCountEverySupportedLifecycleEvent() {

        Map<EventType, ExecutionStatus> events =
                Map.ofEntries(
                        Map.entry(
                                EventType.EXECUTION_CREATED,
                                ExecutionStatus.SCHEDULED
                        ),
                        Map.entry(
                                EventType.EXECUTION_SCHEDULED,
                                ExecutionStatus.SCHEDULED
                        ),
                        Map.entry(
                                EventType.EXECUTION_QUEUED,
                                ExecutionStatus.QUEUED
                        ),
                        Map.entry(
                                EventType.EXECUTION_STARTED,
                                ExecutionStatus.RUNNING
                        ),
                        Map.entry(
                                EventType.EXECUTION_SUCCEEDED,
                                ExecutionStatus.SUCCEEDED
                        ),
                        Map.entry(
                                EventType.EXECUTION_FAILED,
                                ExecutionStatus.FAILED
                        ),
                        Map.entry(
                                EventType.EXECUTION_TIMED_OUT,
                                ExecutionStatus.TIMED_OUT
                        ),
                        Map.entry(
                                EventType.EXECUTION_RETRY_SCHEDULED,
                                ExecutionStatus.RETRY_SCHEDULED
                        ),
                        Map.entry(
                                EventType.EXECUTION_CANCEL_REQUESTED,
                                ExecutionStatus.CANCEL_REQUESTED
                        ),
                        Map.entry(
                                EventType.EXECUTION_CANCELLED,
                                ExecutionStatus.CANCELLED
                        ),
                        Map.entry(
                                EventType.EXECUTION_DEAD_LETTERED,
                                ExecutionStatus.DEAD_LETTER
                        )
                );

        transaction.executeWithoutResult(status -> {

            events.forEach((event, state) -> {

                Instant completedAt = state.isTerminal()
                        ? NOW.plusSeconds(5)
                        : null;

                writer.append(
                        event,
                        execution(
                                state,
                                NOW,
                                completedAt
                        ),
                        NOW.plusSeconds(5)
                );
            });
        });

        registry.find(
                ExecutionLifecycleMetrics.EVENT_METRIC
        ).counters().forEach(counter -> {

            assertEquals(1.0, counter.count());
        });

        registry.find(
                ExecutionLifecycleMetrics.ELAPSED_METRIC
        ).timers().forEach(timer -> {

            assertEquals(1L, timer.count());

            assertEquals(
                    5.0,
                    timer.totalTime(TimeUnit.SECONDS),
                    0.001
            );
        });
    }

    @Test
    void shouldNotTreatRetryableFailuresAsTerminal() {

        transaction.executeWithoutResult(status -> {

            writer.append(
                    EventType.EXECUTION_FAILED,
                    execution(
                            ExecutionStatus.FAILED,
                            NOW,
                            null
                    ),
                    NOW.plusSeconds(1)
            );

            writer.append(
                    EventType.EXECUTION_TIMED_OUT,
                    execution(
                            ExecutionStatus.TIMED_OUT,
                            NOW,
                            null
                    ),
                    NOW.plusSeconds(2)
            );

            writer.append(
                    EventType.EXECUTION_RETRY_SCHEDULED,
                    execution(
                            ExecutionStatus.RETRY_SCHEDULED,
                            NOW,
                            null
                    ),
                    NOW.plusSeconds(3)
            );
        });

        assertEquals(1.0, count("failed"));
        assertEquals(1.0, count("timed_out"));
        assertEquals(1.0, count("retry_scheduled"));

        assertEquals(0L, timer("succeeded").count());
        assertEquals(0L, timer("cancelled").count());
        assertEquals(0L, timer("dead_lettered").count());
    }

    @Test
    void shouldCountCancellationBeforeScheduledTimeWithoutNegativeDuration() {

        transaction.executeWithoutResult(status -> {

            writer.append(
                    EventType.EXECUTION_CANCELLED,
                    execution(
                            ExecutionStatus.CANCELLED,
                            NOW.plusSeconds(60),
                            NOW
                    ),
                    NOW
            );
        });

        assertEquals(1.0, count("cancelled"));
        assertEquals(0L, timer("cancelled").count());
    }

    @Test
    void shouldRecordZeroElapsedDuration() {

        transaction.executeWithoutResult(status -> {

            writer.append(
                    EventType.EXECUTION_CANCELLED,
                    execution(
                            ExecutionStatus.CANCELLED,
                            NOW,
                            NOW
                    ),
                    NOW
            );
        });

        assertEquals(1.0, count("cancelled"));
        assertEquals(1L, timer("cancelled").count());

        assertEquals(
                0.0,
                timer("cancelled").totalTime(
                        TimeUnit.MILLISECONDS
                )
        );
    }

    @Test
    void shouldAccumulateMeasurementsWithoutDynamicLabels() {

        for (int index = 0; index < 30; index++) {

            transaction.executeWithoutResult(status -> {

                writer.append(
                        EventType.EXECUTION_SUCCEEDED,
                        execution(
                                ExecutionStatus.SUCCEEDED,
                                NOW,
                                NOW.plusSeconds(2)
                        ),
                        NOW.plusSeconds(2)
                );
            });
        }

        assertEquals(30.0, count("succeeded"));
        assertEquals(30L, timer("succeeded").count());

        assertEquals(
                60.0,
                timer("succeeded").totalTime(
                        TimeUnit.SECONDS
                ),
                0.001
        );

        assertEquals(14, registry.getMeters().size());
    }

    @Test
    void shouldIgnoreUnrelatedLifecycleAndReplayEvents() {

        transaction.executeWithoutResult(status -> {

            writer.append(
                    EventType.JOB_ACTIVATED,
                    new LifecycleEventPayloads.JobLifecycle(
                            42L,
                            JobType.SIMULATION,
                            JobStatus.ACTIVE,
                            JobPriority.NORMAL,
                            1L
                    ),
                    NOW
            );

            metrics.recordAfterCommit(
                    EventType.EXECUTION_DEAD_LETTER_REPLAYED,
                    new LifecycleEventPayloads.DeadLetterReplayLifecycle(
                            UUID.randomUUID(),
                            UUID.randomUUID(),
                            42L,
                            UUID.randomUUID(),
                            1L,
                            NOW,
                            NOW.plusSeconds(1),
                            2L
                    )
            );
        });

        registry.find(
                ExecutionLifecycleMetrics.EVENT_METRIC
        ).counters().forEach(counter -> {

            assertEquals(0.0, counter.count());
        });
    }

    @Test
    void shouldPreserveOutboxBehaviorWithoutMeterRegistry() {

        OutboxEventWriter disabledWriter =
                new OutboxEventWriter(
                        repository,
                        jdbc
                );

        transaction.executeWithoutResult(status -> {

            EventEnvelope event = disabledWriter.append(
                    EventType.EXECUTION_STARTED,
                    execution(
                            ExecutionStatus.RUNNING,
                            NOW,
                            null
                    ),
                    NOW
            );

            assertNotNull(event);

            assertEquals(
                    EventType.EXECUTION_STARTED,
                    event.eventType()
            );
        });

        verify(repository, times(1))
                .saveAndFlush(any(OutboxEvent.class));

        assertEquals(0.0, count("started"));
    }

    @Test
    void shouldInstrumentCausedByEventsThroughSameWriter() {

        var created = execution(
                ExecutionStatus.SCHEDULED,
                NOW,
                null
        );

        transaction.executeWithoutResult(status -> {

            EventEnvelope parent = writer.append(
                    EventType.EXECUTION_CREATED,
                    created,
                    NOW
            );

            var queued =
                    new LifecycleEventPayloads.ExecutionLifecycle(
                            created.executionId(),
                            created.jobId(),
                            created.scheduleId(),
                            created.jobType(),
                            created.priority(),
                            created.triggerType(),
                            ExecutionStatus.QUEUED,
                            0,
                            NOW,
                            null,
                            2L
                    );

            EventEnvelope child = writer.appendCausedBy(
                    parent,
                    EventType.EXECUTION_QUEUED,
                    queued,
                    NOW.plusSeconds(1)
            );

            assertEquals(
                    parent.eventId(),
                    child.causationId()
            );

            assertEquals(
                    parent.correlationId(),
                    child.correlationId()
            );

            assertEquals(0.0, count("created"));
            assertEquals(0.0, count("queued"));
        });

        assertEquals(1.0, count("created"));
        assertEquals(1.0, count("queued"));
    }

    private LifecycleEventPayloads.ExecutionLifecycle execution(
            ExecutionStatus status,
            Instant scheduledAt,
            Instant completedAt
    ) {

        int attempts = switch (status) {

            case SCHEDULED, QUEUED -> 0;

            default -> 1;
        };

        return new LifecycleEventPayloads.ExecutionLifecycle(
                UUID.randomUUID(),
                42L,
                null,
                JobType.SIMULATION,
                JobPriority.NORMAL,
                TriggerType.MANUAL,
                status,
                attempts,
                scheduledAt,
                completedAt,
                3L
        );
    }

    private double count(String event) {

        return registry.get(
                ExecutionLifecycleMetrics.EVENT_METRIC
        ).tag(
                "event",
                event
        ).counter().count();
    }

    private Timer timer(String outcome) {

        return registry.get(
                ExecutionLifecycleMetrics.ELAPSED_METRIC
        ).tag(
                "outcome",
                outcome
        ).timer();
    }

    /**
     * Exercises Spring's transaction synchronization
     * lifecycle without requiring database mutations.
     */
    private static final class TestTransactionManager
            extends AbstractPlatformTransactionManager {

        @Override
        protected Object doGetTransaction() {

            return new Object();
        }

        @Override
        protected void doBegin(
                Object transaction,
                TransactionDefinition definition
        ) {
        }

        @Override
        protected void doCommit(
                DefaultTransactionStatus status
        ) {
        }

        @Override
        protected void doRollback(
                DefaultTransactionStatus status
        ) {
        }
    }
}
