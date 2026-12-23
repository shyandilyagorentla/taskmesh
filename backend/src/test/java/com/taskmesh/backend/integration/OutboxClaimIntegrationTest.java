package com.taskmesh.backend.integration;

import com.taskmesh.backend.event.OutboxClaimService;
import com.taskmesh.backend.event.OutboxEventWriter;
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
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.Set;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

@SpringBootTest
@ActiveProfiles("test")
class OutboxClaimIntegrationTest {

    @Autowired
    private OutboxClaimService claimService;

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

        assertEquals(
                "taskmesh_test",
                jdbcTemplate.queryForObject(
                        "SELECT current_database()",
                        String.class
                )
        );

        assertEquals(
                0L,
                repository.count(),
                "Test outbox must be empty before claim tests"
        );

        transactions = new TransactionTemplate(
                transactionManager
        );
    }

    @AfterEach
    void cleanup() {

        assertEquals(
                "taskmesh_test",
                jdbcTemplate.queryForObject(
                        "SELECT current_database()",
                        String.class
                )
        );

        for (UUID eventId : createdEvents) {

            jdbcTemplate.update(
                    """
                    DELETE FROM outbox_events
                    WHERE event_id = ?
                    """,
                    eventId
            );
        }
    }

    private long aggregateId() {

        return ThreadLocalRandom.current()
                .nextLong(1, Long.MAX_VALUE);
    }

    private EventEnvelope append(
            long aggregateId,
            EventType eventType,
            long version
    ) {

        EventEnvelope event = transactions.execute(
                status -> writer.append(
                        eventType,
                        new JobLifecycle(
                                aggregateId,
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

    @Test
    void shouldAtomicallyClaimPendingEvent() {

        EventEnvelope event = createEvent();

        var claims = claimService.claim(
                "publisher-a",
                10,
                180
        );

        assertEquals(1, claims.size());

        var claim = claims.getFirst();

        assertEquals(
                event.eventId(),
                claim.eventId()
        );

        assertEquals(
                "publisher-a",
                claim.publisherId()
        );

        assertNotNull(claim.claimToken());

        assertEquals(1, claim.publishAttempts());
        assertEquals(10, claim.maxPublishAttempts());

        assertEquals(
                Duration.ofSeconds(180),
                Duration.between(
                        claim.claimedAt(),
                        claim.expiresAt()
                )
        );

        var stored = repository
                .findByEventId(event.eventId())
                .orElseThrow();

        assertEquals(
                OutboxStatus.PROCESSING,
                stored.getStatus()
        );

        assertEquals(
                claim.claimToken(),
                stored.getClaimToken()
        );

        assertEquals(
                claim.publisherId(),
                stored.getClaimedBy()
        );

        assertEquals(
                claim.expiresAt(),
                stored.getClaimExpiresAt()
        );

        assertEquals(1, stored.getPublishAttempts());

        assertTrue(
                claimService.claim(
                        "publisher-b",
                        10,
                        180
                ).isEmpty()
        );
    }

    @Test
    void shouldPreservePerAggregateOrdering() {

        long jobId = aggregateId();

        EventEnvelope first = append(
                jobId,
                EventType.JOB_CREATED,
                0L
        );

        EventEnvelope second = append(
                jobId,
                EventType.JOB_UPDATED,
                1L
        );

        EventEnvelope independent = createEvent();

        var claims = claimService.claim(
                "publisher-a",
                10,
                180
        );

        assertEquals(2, claims.size());

        Set<UUID> claimedIds = Set.of(
                claims.get(0).eventId(),
                claims.get(1).eventId()
        );

        assertEquals(
                Set.of(
                        first.eventId(),
                        independent.eventId()
                ),
                claimedIds
        );

        var blocked = repository
                .findByEventId(second.eventId())
                .orElseThrow();

        assertEquals(
                OutboxStatus.PENDING,
                blocked.getStatus()
        );

        assertEquals(0, blocked.getPublishAttempts());

        assertTrue(
                claimService.claim(
                        "publisher-b",
                        10,
                        180
                ).isEmpty()
        );
    }

    @Test
    void shouldBlockEventsBehindDelayedAggregateHead() {

        long jobId = aggregateId();

        EventEnvelope first = append(
                jobId,
                EventType.JOB_CREATED,
                0L
        );

        EventEnvelope second = append(
                jobId,
                EventType.JOB_UPDATED,
                1L
        );

        EventEnvelope independent = createEvent();

        jdbcTemplate.update(
                """
                UPDATE outbox_events
                SET next_attempt_at =
                    statement_timestamp() + INTERVAL '1 hour'
                WHERE event_id = ?
                """,
                first.eventId()
        );

        var claims = claimService.claim(
                "publisher-a",
                10,
                180
        );

        assertEquals(1, claims.size());

        assertEquals(
                independent.eventId(),
                claims.getFirst().eventId()
        );

        for (EventEnvelope blocked : List.of(
                first,
                second
        )) {

            var stored = repository
                    .findByEventId(blocked.eventId())
                    .orElseThrow();

            assertEquals(
                    OutboxStatus.PENDING,
                    stored.getStatus()
            );

            assertEquals(0, stored.getPublishAttempts());
        }
    }

    @Test
    void shouldPreventConcurrentPublishersFromClaimingSameEvent()
            throws Exception {

        EventEnvelope first = createEvent();
        EventEnvelope second = createEvent();

        CountDownLatch start = new CountDownLatch(1);

        try (var executor =
                     Executors.newFixedThreadPool(2)) {

            var publisherA = executor.submit(() -> {

                start.await();

                return claimService.claim(
                        "publisher-a",
                        1,
                        180
                );
            });

            var publisherB = executor.submit(() -> {

                start.await();

                return claimService.claim(
                        "publisher-b",
                        1,
                        180
                );
            });

            start.countDown();

            var claimsA = publisherA.get(
                    10,
                    TimeUnit.SECONDS
            );

            var claimsB = publisherB.get(
                    10,
                    TimeUnit.SECONDS
            );

            assertEquals(1, claimsA.size());
            assertEquals(1, claimsB.size());

            var claimA = claimsA.getFirst();
            var claimB = claimsB.getFirst();

            assertNotEquals(
                    claimA.eventId(),
                    claimB.eventId()
            );

            assertNotEquals(
                    claimA.claimToken(),
                    claimB.claimToken()
            );

            assertEquals(
                    Set.of(
                            first.eventId(),
                            second.eventId()
                    ),
                    Set.of(
                            claimA.eventId(),
                            claimB.eventId()
                    )
            );
        }

        assertTrue(
                claimService.claim(
                        "publisher-c",
                        10,
                        180
                ).isEmpty()
        );
    }

    @Test
    void shouldRollbackClaimWithEnclosingTransaction() {

        EventEnvelope event = createEvent();

        assertThrows(
                IllegalStateException.class,
                () -> transactions.executeWithoutResult(
                        status -> {

                            var claims = claimService.claim(
                                    "publisher-a",
                                    1,
                                    180
                            );

                            assertEquals(1, claims.size());

                            throw new IllegalStateException(
                                    "Controlled claim rollback"
                            );
                        }
                )
        );

        var stored = repository
                .findByEventId(event.eventId())
                .orElseThrow();

        assertEquals(
                OutboxStatus.PENDING,
                stored.getStatus()
        );

        assertNull(stored.getClaimToken());
        assertNull(stored.getClaimedBy());

        assertEquals(0, stored.getPublishAttempts());

        var retry = claimService.claim(
                "publisher-b",
                1,
                180
        );

        assertEquals(1, retry.size());

        assertEquals(
                event.eventId(),
                retry.getFirst().eventId()
        );

        assertEquals(
                1,
                retry.getFirst().publishAttempts()
        );
    }

    @Test
    void shouldRejectInvalidClaimParameters() {

        EventEnvelope event = createEvent();

        assertThrows(
                IllegalArgumentException.class,
                () -> claimService.claim(
                        null,
                        10,
                        180
                )
        );

        assertThrows(
                IllegalArgumentException.class,
                () -> claimService.claim(
                        "invalid publisher",
                        10,
                        180
                )
        );

        assertThrows(
                IllegalArgumentException.class,
                () -> claimService.claim(
                        "publisher-a",
                        0,
                        180
                )
        );

        assertThrows(
                IllegalArgumentException.class,
                () -> claimService.claim(
                        "publisher-a",
                        101,
                        180
                )
        );

        assertThrows(
                IllegalArgumentException.class,
                () -> claimService.claim(
                        "publisher-a",
                        10,
                        0
                )
        );

        assertThrows(
                IllegalArgumentException.class,
                () -> claimService.claim(
                        "publisher-a",
                        10,
                        3601
                )
        );

        var stored = repository
                .findByEventId(event.eventId())
                .orElseThrow();

        assertEquals(
                OutboxStatus.PENDING,
                stored.getStatus()
        );

        assertEquals(0, stored.getPublishAttempts());
    }

    @Test
    void shouldUseDatabaseClockForInitialPublicationReadiness() {

        // Create and verify the event in its business transaction.
        var event = transactions.execute(status -> {

            var created = createEvent();

            Boolean usesDatabaseClock =
                    jdbcTemplate.queryForObject(
                            """
                            SELECT next_attempt_at =
                                   transaction_timestamp()
                            FROM outbox_events
                            WHERE event_id = ?
                            """,
                            Boolean.class,
                            created.eventId()
                    );

            assertEquals(
                    Boolean.TRUE,
                    usesDatabaseClock,
                    "New event readiness must use PostgreSQL time"
            );

            Boolean immediatelyEligible =
                    jdbcTemplate.queryForObject(
                            """
                            SELECT next_attempt_at <=
                                   statement_timestamp()
                            FROM outbox_events
                            WHERE event_id = ?
                            """,
                            Boolean.class,
                            created.eventId()
                    );

            assertEquals(
                    Boolean.TRUE,
                    immediatelyEligible
            );

            return created;
        });

        assertNotNull(event);

        // Claim only after the business transaction commits.
        // This matches the actual publisher runtime.
        var claims = claimService.claim(
                "database-clock-test",
                1,
                180
        );

        assertEquals(1, claims.size());

        assertEquals(
                event.eventId(),
                claims.getFirst().eventId()
        );

        assertEquals(
                1,
                claims.getFirst().publishAttempts()
        );
    }
}
