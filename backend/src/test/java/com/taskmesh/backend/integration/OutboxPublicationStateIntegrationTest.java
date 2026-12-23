package com.taskmesh.backend.integration;

import com.taskmesh.backend.event.OutboxClaimService;
import com.taskmesh.backend.event.OutboxEventWriter;
import com.taskmesh.backend.event.OutboxPublicationStateService;

import com.taskmesh.backend.entity.OutboxEvent;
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
import java.util.concurrent.ThreadLocalRandom;

import static com.taskmesh.backend.event.OutboxClaimService.ClaimedEvent;
import static com.taskmesh.backend.event.OutboxPublicationStateService.FailureCode;
import static org.junit.jupiter.api.Assertions.*;

@SpringBootTest
@ActiveProfiles("test")
class OutboxPublicationStateIntegrationTest {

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

        assertEquals(
                "taskmesh_test",
                jdbcTemplate.queryForObject(
                        "SELECT current_database()",
                        String.class
                )
        );

        assertEquals(0L, repository.count());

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
            EventType type,
            long version
    ) {

        EventEnvelope event = transactions.execute(
                status -> writer.append(
                        type,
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

    private OutboxEvent reload(EventEnvelope event) {

        return repository
                .findByEventId(event.eventId())
                .orElseThrow();
    }

    private ClaimedEvent claimOne(String publisher) {

        var claims = claimService.claim(
                publisher,
                1,
                180
        );

        assertEquals(1, claims.size());

        return claims.getFirst();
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

    private void assertClaimCleared(OutboxEvent event) {

        assertNull(event.getClaimedBy());
        assertNull(event.getClaimToken());
        assertNull(event.getClaimedAt());
        assertNull(event.getClaimExpiresAt());
    }

    private void assertPublicationCleared(
            OutboxEvent event
    ) {

        assertNull(event.getPublishedAt());
        assertNull(event.getKafkaPartition());
        assertNull(event.getKafkaOffset());
    }

    @Test
    void shouldAcknowledgePublicationAndReleaseNextEvent() {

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

        long originalVersion = reload(first).getVersion();

        var claim = claimOne("publisher-a");

        assertEquals(first.eventId(), claim.eventId());

        assertEquals(
                originalVersion + 1,
                reload(first).getVersion()
        );

        assertTrue(
                publicationState.acknowledge(
                        claim,
                        2,
                        125L
                )
        );

        var published = reload(first);

        assertEquals(
                OutboxStatus.PUBLISHED,
                published.getStatus()
        );

        assertEquals(
                2,
                published.getKafkaPartition()
        );

        assertEquals(
                125L,
                published.getKafkaOffset()
        );

        assertNotNull(published.getPublishedAt());
        assertNull(published.getLastError());

        assertEquals(
                originalVersion + 2,
                published.getVersion()
        );

        assertClaimCleared(published);

        assertFalse(
                publicationState.acknowledge(
                        claim,
                        2,
                        126L
                )
        );

        assertEquals(
                125L,
                reload(first).getKafkaOffset()
        );

        var next = claimOne("publisher-b");

        assertEquals(second.eventId(), next.eventId());
    }

    @Test
    void shouldDelayRetryAndPreserveAggregateOrdering() {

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

        var claim = claimOne("publisher-a");

        assertTrue(
                publicationState.fail(
                        claim,
                        FailureCode.KAFKA_UNAVAILABLE,
                        true,
                        600
                )
        );

        var pending = reload(first);

        assertEquals(
                OutboxStatus.PENDING,
                pending.getStatus()
        );

        assertEquals(
                "KAFKA_UNAVAILABLE",
                pending.getLastError()
        );

        assertEquals(1, pending.getPublishAttempts());

        assertClaimCleared(pending);
        assertPublicationCleared(pending);

        assertTrue(
                pending.getNextAttemptAt()
                        .isAfter(Instant.now())
        );

        assertTrue(
                claimService.claim(
                        "publisher-b",
                        10,
                        180
                ).isEmpty()
        );

        assertEquals(
                0,
                reload(second).getPublishAttempts()
        );
    }

    @Test
    void shouldRejectStaleTokenAfterRetryClaim() {

        var event = createEvent();

        var first = claimOne("publisher-a");

        assertTrue(
                publicationState.fail(
                        first,
                        FailureCode.KAFKA_TIMEOUT,
                        true,
                        0
                )
        );

        var second = claimOne("publisher-b");

        assertEquals(first.eventId(), second.eventId());

        assertNotEquals(
                first.claimToken(),
                second.claimToken()
        );

        assertEquals(2, second.publishAttempts());

        assertFalse(
                publicationState.acknowledge(
                        first,
                        0,
                        10L
                )
        );

        assertFalse(
                publicationState.fail(
                        first,
                        FailureCode.KAFKA_SEND_FAILED,
                        false,
                        0
                )
        );

        assertEquals(
                second.claimToken(),
                reload(event).getClaimToken()
        );

        assertTrue(
                publicationState.acknowledge(
                        second,
                        0,
                        11L
                )
        );

        var published = reload(event);

        assertEquals(
                OutboxStatus.PUBLISHED,
                published.getStatus()
        );

        assertEquals(11L, published.getKafkaOffset());
        assertNull(published.getLastError());
    }

    @Test
    void shouldRecoverExpiredClaimAndRejectLatePublisher() {

        var event = createEvent();

        var abandoned = claimOne("publisher-a");

        expire(abandoned);

        assertFalse(
                publicationState.acknowledge(
                        abandoned,
                        0,
                        20L
                )
        );

        assertFalse(
                publicationState.fail(
                        abandoned,
                        FailureCode.KAFKA_TIMEOUT,
                        true,
                        0
                )
        );

        assertEquals(
                1,
                publicationState.recoverExpiredClaims(10)
        );

        var recovered = reload(event);

        assertEquals(
                OutboxStatus.PENDING,
                recovered.getStatus()
        );

        assertEquals(
                "CLAIM_EXPIRED",
                recovered.getLastError()
        );

        assertEquals(1, recovered.getPublishAttempts());

        assertClaimCleared(recovered);
        assertPublicationCleared(recovered);

        var replacement = claimOne("publisher-b");

        assertEquals(2, replacement.publishAttempts());

        assertNotEquals(
                abandoned.claimToken(),
                replacement.claimToken()
        );

        assertFalse(
                publicationState.acknowledge(
                        abandoned,
                        0,
                        21L
                )
        );

        assertTrue(
                publicationState.acknowledge(
                        replacement,
                        0,
                        22L
                )
        );

        assertEquals(
                OutboxStatus.PUBLISHED,
                reload(event).getStatus()
        );
    }

    @Test
    void shouldRecoverOnlyExpiredClaimsWithinBatchLimit() {

        var first = createEvent();
        var second = createEvent();
        var third = createEvent();

        var claims = claimService.claim(
                "publisher-a",
                3,
                180
        );

        assertEquals(3, claims.size());

        var expiredOne = claims.get(0);
        var expiredTwo = claims.get(1);
        var valid = claims.get(2);

        expire(expiredOne);
        expire(expiredTwo);

        assertEquals(
                1,
                publicationState.recoverExpiredClaims(1)
        );

        assertEquals(
                1,
                publicationState.recoverExpiredClaims(1)
        );

        assertEquals(
                0,
                publicationState.recoverExpiredClaims(10)
        );

        for (var event : List.of(first, second, third)) {

            var stored = reload(event);

            if (event.eventId().equals(valid.eventId())) {

                assertEquals(
                        OutboxStatus.PROCESSING,
                        stored.getStatus()
                );

                assertEquals(
                        valid.claimToken(),
                        stored.getClaimToken()
                );

            } else {

                assertEquals(
                        OutboxStatus.PENDING,
                        stored.getStatus()
                );

                assertClaimCleared(stored);
            }
        }
    }

    @Test
    void shouldFailExhaustedPublicationAndExpiredFinalAttempt() {

        for (boolean abandoned : List.of(false, true)) {

            var event = createEvent();

            jdbcTemplate.update(
                    """
                    UPDATE outbox_events
                    SET max_publish_attempts = 1
                    WHERE event_id = ?
                    """,
                    event.eventId()
            );

            var claim = claimOne("publisher-a");

            assertEquals(1, claim.publishAttempts());
            assertEquals(1, claim.maxPublishAttempts());

            if (abandoned) {

                expire(claim);

                assertEquals(
                        1,
                        publicationState.recoverExpiredClaims(10)
                );

            } else {

                assertTrue(
                        publicationState.fail(
                                claim,
                                FailureCode.KAFKA_TIMEOUT,
                                true,
                                0
                        )
                );
            }

            var failed = reload(event);

            assertEquals(
                    OutboxStatus.FAILED,
                    failed.getStatus()
            );

            assertEquals(1, failed.getPublishAttempts());

            assertClaimCleared(failed);
            assertPublicationCleared(failed);

            assertTrue(
                    claimService.claim(
                            "publisher-b",
                            10,
                            180
                    ).isEmpty()
            );
        }
    }

    @Test
    void shouldFailNonRetryableEventAndBlockLaterEvents() {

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

        var claim = claimOne("publisher-a");

        assertTrue(
                publicationState.fail(
                        claim,
                        FailureCode.INVALID_EVENT,
                        false,
                        0
                )
        );

        var failed = reload(first);

        assertEquals(
                OutboxStatus.FAILED,
                failed.getStatus()
        );

        assertEquals(
                "INVALID_EVENT",
                failed.getLastError()
        );

        assertEquals(1, failed.getPublishAttempts());

        assertClaimCleared(failed);

        assertTrue(
                claimService.claim(
                        "publisher-b",
                        10,
                        180
                ).isEmpty()
        );

        assertEquals(
                OutboxStatus.PENDING,
                reload(second).getStatus()
        );

        assertEquals(
                0,
                reload(second).getPublishAttempts()
        );
    }

    @Test
    void shouldRejectInvalidMetadataAndIncorrectPublisher() {

        var event = createEvent();
        var claim = claimOne("publisher-a");

        assertThrows(
                IllegalArgumentException.class,
                () -> publicationState.acknowledge(
                        claim,
                        -1,
                        10L
                )
        );

        assertThrows(
                IllegalArgumentException.class,
                () -> publicationState.acknowledge(
                        claim,
                        0,
                        -1L
                )
        );

        assertThrows(
                IllegalArgumentException.class,
                () -> publicationState.fail(
                        claim,
                        FailureCode.KAFKA_TIMEOUT,
                        true,
                        -1
                )
        );

        assertThrows(
                IllegalArgumentException.class,
                () -> publicationState.fail(
                        claim,
                        FailureCode.KAFKA_TIMEOUT,
                        true,
                        86401
                )
        );

        assertThrows(
                IllegalArgumentException.class,
                () -> publicationState.recoverExpiredClaims(0)
        );

        assertThrows(
                IllegalArgumentException.class,
                () -> publicationState.recoverExpiredClaims(101)
        );

        var wrongPublisher = new ClaimedEvent(
                claim.id(),
                claim.eventId(),
                claim.claimToken(),
                "publisher-b",
                claim.claimedAt(),
                claim.expiresAt(),
                claim.publishAttempts(),
                claim.maxPublishAttempts()
        );

        assertFalse(
                publicationState.acknowledge(
                        wrongPublisher,
                        0,
                        10L
                )
        );

        assertFalse(
                publicationState.fail(
                        wrongPublisher,
                        FailureCode.KAFKA_TIMEOUT,
                        true,
                        0
                )
        );

        var stored = reload(event);

        assertEquals(
                OutboxStatus.PROCESSING,
                stored.getStatus()
        );

        assertEquals(
                claim.claimToken(),
                stored.getClaimToken()
        );

        assertEquals(1, stored.getPublishAttempts());

        assertPublicationCleared(stored);
    }

    @Test
    void shouldVerifyPublicationBudgetUsingDatabaseClock() {

        var event = createEvent();
        var claim = claimOne("publisher-a");

        assertTrue(
                publicationState.hasSendBudget(
                        claim,
                        145
                )
        );

        assertFalse(
                publicationState.hasSendBudget(
                        claim,
                        181
                )
        );

        var wrongPublisher = new ClaimedEvent(
                claim.id(),
                claim.eventId(),
                claim.claimToken(),
                "publisher-b",
                claim.claimedAt(),
                claim.expiresAt(),
                claim.publishAttempts(),
                claim.maxPublishAttempts()
        );

        assertFalse(
                publicationState.hasSendBudget(
                        wrongPublisher,
                        145
                )
        );

        assertThrows(
                IllegalArgumentException.class,
                () -> publicationState.hasSendBudget(
                        claim,
                        0
                )
        );

        expire(claim);

        assertFalse(
                publicationState.hasSendBudget(
                        claim,
                        1
                )
        );

        assertEquals(
                OutboxStatus.PROCESSING,
                reload(event).getStatus()
        );
    }
}
