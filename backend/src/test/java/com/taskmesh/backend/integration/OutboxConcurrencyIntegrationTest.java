package com.taskmesh.backend.integration;

import com.taskmesh.backend.entity.OutboxEvent;
import com.taskmesh.backend.event.OutboxClaimService;
import com.taskmesh.backend.event.OutboxEventWriter;
import com.taskmesh.backend.event.OutboxPublicationStateService;
import com.taskmesh.backend.repository.OutboxEventRepository;

import com.taskmesh.common.domain.*;
import com.taskmesh.common.event.EventEnvelope;
import com.taskmesh.common.event.LifecycleEventPayloads.JobLifecycle;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;

import static com.taskmesh.backend.event.OutboxClaimService.ClaimedEvent;
import static com.taskmesh.backend.event.OutboxPublicationStateService.FailureCode;
import static org.junit.jupiter.api.Assertions.*;

@SpringBootTest
@ActiveProfiles("test")
class OutboxConcurrencyIntegrationTest {

    @Autowired
    private OutboxClaimService claimService;

    @Autowired
    private OutboxPublicationStateService publicationState;

    @Autowired
    private OutboxEventWriter writer;

    @Autowired
    private OutboxEventRepository repository;

    @Autowired
    private JdbcTemplate jdbcTemplate;

    @Autowired
    private PlatformTransactionManager transactionManager;

    private TransactionTemplate transactions;

    private final List<UUID> createdEvents =
            new ArrayList<>();

    @BeforeEach
    void initialize() {

        assertTestDatabase();

        assertEquals(
                0L,
                repository.count()
        );

        transactions = new TransactionTemplate(
                transactionManager
        );
    }

    @AfterEach
    void cleanup() {

        assertTestDatabase();

        for (UUID eventId : createdEvents) {

            jdbcTemplate.update(
                    "DELETE FROM outbox_events WHERE event_id = ?",
                    eventId
            );
        }
    }

    private void assertTestDatabase() {

        assertEquals(
                "taskmesh_test",
                jdbcTemplate.queryForObject(
                        "SELECT current_database()",
                        String.class
                )
        );
    }

    private long aggregateId() {

        return ThreadLocalRandom.current()
                .nextLong(1, Long.MAX_VALUE);
    }

    private EventEnvelope append(
            long jobId,
            EventType type,
            long version
    ) {

        EventEnvelope event = transactions.execute(
                status -> writer.append(
                        type,
                        new JobLifecycle(
                                jobId,
                                JobType.SIMULATION,
                                JobStatus.DRAFT,
                                JobPriority.NORMAL,
                                version
                        ),
                        Instant.now()
                )
        );

        assertNotNull(event);

        createdEvents.add(event.eventId());

        return event;
    }

    private EventEnvelope createEvent() {

        return append(
                aggregateId(),
                EventType.JOB_CREATED,
                0L
        );
    }

    private OutboxEvent reload(EventEnvelope event) {

        return repository
                .findByEventId(event.eventId())
                .orElseThrow();
    }

    private ClaimedEvent claimOne(
            String publisherId,
            int timeoutSeconds
    ) {

        var claims = claimService.claim(
                publisherId,
                1,
                timeoutSeconds
        );

        assertEquals(1, claims.size());

        return claims.getFirst();
    }

    private void lockEvent(UUID eventId) {

        assertNotNull(
                jdbcTemplate.queryForObject(
                        """
                        SELECT id
                        FROM outbox_events
                        WHERE event_id = ?
                        FOR UPDATE
                        """,
                        Long.class,
                        eventId
                )
        );
    }

    private void expire(ClaimedEvent claim) {

        assertEquals(
                1,
                jdbcTemplate.update(
                        """
                        UPDATE outbox_events
                        SET claimed_at =
                            statement_timestamp()
                            - INTERVAL '120 seconds',
                            claim_expires_at =
                            statement_timestamp()
                            - INTERVAL '60 seconds'
                        WHERE event_id = ?
                          AND claim_token = ?
                        """,
                        claim.eventId(),
                        claim.claimToken()
                )
        );
    }

    private static <T> T result(Future<T> future) {

        try {

            return future.get(
                    10,
                    TimeUnit.SECONDS
            );

        } catch (InterruptedException exception) {

            Thread.currentThread().interrupt();

            throw new AssertionError(
                    "Concurrent test interrupted",
                    exception
            );

        } catch (Exception exception) {

            throw new AssertionError(
                    "Concurrent operation failed",
                    exception
            );
        }
    }

    private static void await(CountDownLatch latch) {

        try {

            assertTrue(
                    latch.await(
                            5,
                            TimeUnit.SECONDS
                    )
            );

        } catch (InterruptedException exception) {

            Thread.currentThread().interrupt();

            throw new AssertionError(
                    "Latch interrupted",
                    exception
            );
        }
    }

    private <T> List<T> race(
            Callable<T> first,
            Callable<T> second
    ) {

        CountDownLatch ready = new CountDownLatch(2);
        CountDownLatch start = new CountDownLatch(1);

        try (var executor =
                     Executors.newFixedThreadPool(2)) {

            var left = executor.submit(() -> {

                ready.countDown();
                await(start);

                return first.call();
            });

            var right = executor.submit(() -> {

                ready.countDown();
                await(start);

                return second.call();
            });

            await(ready);
            start.countDown();

            return List.of(
                    result(left),
                    result(right)
            );
        }
    }

    @Test
    void shouldClaimOnlyEarliestEventDuringSameAggregateRace() {

        long jobId = aggregateId();

        var first = append(
                jobId,
                EventType.JOB_CREATED,
                0L
        );

        var second = append(
                jobId,
                EventType.JOB_UPDATED,
                1L
        );

        var third = append(
                jobId,
                EventType.JOB_UPDATED,
                2L
        );

        var results = race(
                () -> claimService.claim(
                        "publisher-a", 10, 180
                ),
                () -> claimService.claim(
                        "publisher-b", 10, 180
                )
        );

        var combined = results.stream()
                .flatMap(List::stream)
                .toList();

        assertEquals(1, combined.size());

        assertEquals(
                first.eventId(),
                combined.getFirst().eventId()
        );

        assertEquals(
                OutboxStatus.PROCESSING,
                reload(first).getStatus()
        );

        for (var event : List.of(second, third)) {

            var blocked = reload(event);

            assertEquals(
                    OutboxStatus.PENDING,
                    blocked.getStatus()
            );

            assertEquals(
                    0,
                    blocked.getPublishAttempts()
            );
        }

        assertTrue(
                publicationState.acknowledge(
                        combined.getFirst(),
                        0,
                        100L
                )
        );

        var next = claimOne(
                "publisher-c",
                180
        );

        assertEquals(
                second.eventId(),
                next.eventId()
        );

        assertEquals(
                OutboxStatus.PENDING,
                reload(third).getStatus()
        );
    }

    @Test
    void shouldSkipLockedAggregateHeadAndClaimIndependentEvent() {

        long jobId = aggregateId();

        var head = append(
                jobId,
                EventType.JOB_CREATED,
                0L
        );

        var blocked = append(
                jobId,
                EventType.JOB_UPDATED,
                1L
        );

        var independent = createEvent();

        try (var executor =
                     Executors.newSingleThreadExecutor()) {

            transactions.executeWithoutResult(status -> {

                lockEvent(head.eventId());

                var future = executor.submit(
                        () -> claimService.claim(
                                "publisher-b",
                                10,
                                180
                        )
                );

                var claims = result(future);

                assertEquals(1, claims.size());

                assertEquals(
                        independent.eventId(),
                        claims.getFirst().eventId()
                );
            });
        }

        assertEquals(
                OutboxStatus.PENDING,
                reload(head).getStatus()
        );

        assertEquals(
                OutboxStatus.PENDING,
                reload(blocked).getStatus()
        );

        assertEquals(
                OutboxStatus.PROCESSING,
                reload(independent).getStatus()
        );

        var next = claimOne(
                "publisher-c",
                180
        );

        assertEquals(
                head.eventId(),
                next.eventId()
        );
    }

    @Test
    void shouldAllowExactlyOneCompetingPublicationTransition() {

        var event = createEvent();

        var claim = claimOne(
                "publisher-a",
                180
        );

        var results = race(
                () -> publicationState.acknowledge(
                        claim,
                        1,
                        250L
                ),
                () -> publicationState.fail(
                        claim,
                        FailureCode.KAFKA_TIMEOUT,
                        true,
                        600
                )
        );

        assertEquals(
                1L,
                results.stream()
                        .filter(Boolean::booleanValue)
                        .count()
        );

        var stored = reload(event);

        assertNull(stored.getClaimToken());
        assertNull(stored.getClaimedBy());
        assertNull(stored.getClaimExpiresAt());
        assertEquals(1, stored.getPublishAttempts());

        if (results.getFirst()) {

            assertEquals(
                    OutboxStatus.PUBLISHED,
                    stored.getStatus()
            );

            assertEquals(
                    250L,
                    stored.getKafkaOffset()
            );

            assertNull(stored.getLastError());

        } else {

            assertEquals(
                    OutboxStatus.PENDING,
                    stored.getStatus()
            );

            assertNull(stored.getKafkaOffset());

            assertEquals(
                    "KAFKA_TIMEOUT",
                    stored.getLastError()
            );
        }

        assertFalse(
                publicationState.acknowledge(
                        claim,
                        1,
                        251L
                )
        );
    }

    @Test
    void shouldRecoverEachExpiredClaimOnlyOnceAcrossWorkers() {

        var events = new ArrayList<EventEnvelope>();

        for (int i = 0; i < 4; i++) {
            events.add(createEvent());
        }

        var claims = claimService.claim(
                "publisher-a",
                4,
                180
        );

        assertEquals(4, claims.size());

        claims.forEach(this::expire);

        var versionsBeforeRecovery =
                new java.util.HashMap<UUID, Long>();

        for (var event : events) {
            versionsBeforeRecovery.put(
                    event.eventId(),
                    reload(event).getVersion()
            );
        }

        var results = race(
                () -> publicationState.recoverExpiredClaims(2),
                () -> publicationState.recoverExpiredClaims(2)
        );

        assertEquals(
                4,
                results.get(0) + results.get(1)
        );

        assertEquals(
                0,
                publicationState.recoverExpiredClaims(10)
        );

        for (var event : events) {

            var recovered = reload(event);

            assertEquals(
                    OutboxStatus.PENDING,
                    recovered.getStatus()
            );

            assertEquals(
                    1,
                    recovered.getPublishAttempts()
            );

            assertEquals(
                    "CLAIM_EXPIRED",
                    recovered.getLastError()
            );

            assertNull(recovered.getClaimToken());

            long previousVersion =
                    versionsBeforeRecovery.get(
                            event.eventId()
                    );

            System.out.printf(
                    "Recovery version: %d -> %d%n",
                    previousVersion,
                    recovered.getVersion()
            );

            assertEquals(
                    previousVersion + 1,
                    recovered.getVersion(),
                    "Recovery must increment the version exactly once"
            );
        }
    }

    @Test
    void shouldSkipLockedExpiredClaimDuringRecovery() {

        var first = createEvent();
        var second = createEvent();

        var claims = claimService.claim(
                "publisher-a",
                2,
                180
        );

        assertEquals(2, claims.size());

        claims.forEach(this::expire);

        try (var executor =
                     Executors.newSingleThreadExecutor()) {

            transactions.executeWithoutResult(status -> {

                lockEvent(first.eventId());

                var future = executor.submit(
                        () -> publicationState
                                .recoverExpiredClaims(10)
                );

                assertEquals(
                        1,
                        result(future)
                );

                assertEquals(
                        OutboxStatus.PROCESSING,
                        reload(first).getStatus()
                );

                assertEquals(
                        OutboxStatus.PENDING,
                        reload(second).getStatus()
                );
            });
        }

        assertEquals(
                1,
                publicationState.recoverExpiredClaims(10)
        );

        assertEquals(
                OutboxStatus.PENDING,
                reload(first).getStatus()
        );

        assertEquals(
                0,
                publicationState.recoverExpiredClaims(10)
        );
    }

    @Test
    void shouldRejectAcknowledgmentAfterWaitingPastClaimDeadline() {

        var event = createEvent();

        var claim = claimOne(
                "publisher-a",
                2
        );

        CountDownLatch started = new CountDownLatch(1);

        try (var executor =
                     Executors.newSingleThreadExecutor()) {

            Future<Boolean> acknowledgment =
                    transactions.execute(status -> {

                        lockEvent(event.eventId());

                        var future = executor.submit(() -> {

                            started.countDown();

                            return publicationState
                                    .acknowledge(
                                            claim,
                                            0,
                                            300L
                                    );
                        });

                        await(started);

                        // Hold the row lock beyond the
                        // two-second publication deadline.
                        jdbcTemplate.execute(
                                "SELECT pg_sleep(2.2)"
                        );

                        assertFalse(
                                future.isDone(),
                                "Acknowledgment must wait for row lock"
                        );

                        return future;
                    });

            assertNotNull(acknowledgment);

            assertFalse(
                    result(acknowledgment),
                    "Expired acknowledgment must be rejected"
            );
        }

        var expired = reload(event);

        assertEquals(
                OutboxStatus.PROCESSING,
                expired.getStatus()
        );

        assertNull(expired.getPublishedAt());
        assertNull(expired.getKafkaOffset());

        assertEquals(
                1,
                publicationState.recoverExpiredClaims(10)
        );

        var recovered = reload(event);

        assertEquals(
                OutboxStatus.PENDING,
                recovered.getStatus()
        );

        assertNull(recovered.getClaimToken());

        var replacement = claimOne(
                "publisher-b",
                180
        );

        assertNotEquals(
                claim.claimToken(),
                replacement.claimToken()
        );

        assertTrue(
                publicationState.acknowledge(
                        replacement,
                        0,
                        301L
                )
        );

        assertEquals(
                301L,
                reload(event).getKafkaOffset()
        );
    }
}
