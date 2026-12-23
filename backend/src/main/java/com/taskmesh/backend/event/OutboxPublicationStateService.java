package com.taskmesh.backend.event;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.Objects;

import static com.taskmesh.backend.event.OutboxClaimService.ClaimedEvent;

@Service
public class OutboxPublicationStateService {

    private static final String LOCK_CLAIM_SQL = """
            SELECT id
            FROM outbox_events
            WHERE event_id = ?
              AND status = 'PROCESSING'
              AND claim_token = ?
              AND claimed_by = ?
            FOR UPDATE
            """;

    private static final String ACKNOWLEDGE_SQL = """
            UPDATE outbox_events
            SET status = 'PUBLISHED',
                published_at = clock_timestamp(),
                kafka_partition = ?,
                kafka_offset = ?,
                claimed_by = NULL,
                claim_token = NULL,
                claimed_at = NULL,
                claim_expires_at = NULL,
                last_error = NULL,
                updated_at = GREATEST(
                    updated_at,
                    clock_timestamp()
                ),
                version = version + 1
            WHERE event_id = ?
              AND status = 'PROCESSING'
              AND claim_token = ?
              AND claimed_by = ?
              AND claim_expires_at > clock_timestamp()
            """;

    private static final String FAIL_SQL = """
            UPDATE outbox_events
            SET status = CASE
                    WHEN ?
                     AND publish_attempts < max_publish_attempts
                    THEN 'PENDING'
                    ELSE 'FAILED'
                END,
                next_attempt_at = statement_timestamp()
                    + (? * INTERVAL '1 second'),
                claimed_by = NULL,
                claim_token = NULL,
                claimed_at = NULL,
                claim_expires_at = NULL,
                last_error = ?,
                updated_at = GREATEST(
                    updated_at,
                    clock_timestamp()
                ),
                version = version + 1
            WHERE event_id = ?
              AND status = 'PROCESSING'
              AND claim_token = ?
              AND claimed_by = ?
              AND claim_expires_at > clock_timestamp()
            """;

    private static final String RECOVER_SQL = """
            WITH expired AS (
                SELECT id
                FROM outbox_events
                WHERE status = 'PROCESSING'
                  AND claim_expires_at <= statement_timestamp()
                ORDER BY claim_expires_at, id
                LIMIT ?
                FOR UPDATE SKIP LOCKED
            )
            UPDATE outbox_events e
            SET status = CASE
                    WHEN e.publish_attempts >= e.max_publish_attempts
                    THEN 'FAILED'
                    ELSE 'PENDING'
                END,
                next_attempt_at = statement_timestamp(),
                claimed_by = NULL,
                claim_token = NULL,
                claimed_at = NULL,
                claim_expires_at = NULL,
                last_error = 'CLAIM_EXPIRED',
                updated_at = GREATEST(
                    e.updated_at,
                    statement_timestamp()
                ),
                version = e.version + 1
            FROM expired
            WHERE e.id = expired.id
            """;

    public enum FailureCode {
        KAFKA_TIMEOUT,
        KAFKA_UNAVAILABLE,
        KAFKA_SEND_FAILED,
        SERIALIZATION_FAILED,
        INVALID_EVENT,
        INVALID_ACKNOWLEDGMENT,
        PUBLICATION_INTERRUPTED
    }

    private final JdbcTemplate jdbcTemplate;

    public OutboxPublicationStateService(
            JdbcTemplate jdbcTemplate
    ) {
        this.jdbcTemplate = jdbcTemplate;
    }

    @Transactional
    public boolean acknowledge(
            ClaimedEvent claim,
            int kafkaPartition,
            long kafkaOffset
    ) {

        validateClaim(claim);

        if (kafkaPartition < 0 || kafkaOffset < 0) {
            throw new IllegalArgumentException(
                    "Invalid Kafka acknowledgment metadata"
            );
        }

        if (!lockCurrentClaim(claim)) {
            return false;
        }

        return jdbcTemplate.update(
                ACKNOWLEDGE_SQL,
                kafkaPartition,
                kafkaOffset,
                claim.eventId(),
                claim.claimToken(),
                claim.publisherId()
        ) == 1;
    }

    @Transactional
    public boolean fail(
            ClaimedEvent claim,
            FailureCode failureCode,
            boolean retryable,
            int retryDelaySeconds
    ) {

        validateClaim(claim);
        Objects.requireNonNull(failureCode);

        if (retryDelaySeconds < 0
                || retryDelaySeconds > 86400) {

            throw new IllegalArgumentException(
                    "Publication retry delay must be between 0 and 86400 seconds"
            );
        }

        if (!lockCurrentClaim(claim)) {
            return false;
        }

        return jdbcTemplate.update(
                FAIL_SQL,
                retryable,
                retryDelaySeconds,
                failureCode.name(),
                claim.eventId(),
                claim.claimToken(),
                claim.publisherId()
        ) == 1;
    }

    @Transactional
    public int recoverExpiredClaims(int batchSize) {

        if (batchSize < 1 || batchSize > 100) {

            throw new IllegalArgumentException(
                    "Recovery batch size must be between 1 and 100"
            );
        }

        return jdbcTemplate.update(
                RECOVER_SQL,
                batchSize
        );
    }

    @Transactional(readOnly = true)
    public boolean hasSendBudget(
            ClaimedEvent claim,
            int minimumSeconds
    ) {

        validateClaim(claim);

        if (minimumSeconds < 1 || minimumSeconds > 3600) {

            throw new IllegalArgumentException(
                    "Invalid minimum publication lifetime"
            );
        }

        return Boolean.TRUE.equals(
                jdbcTemplate.queryForObject(
                        """
                        SELECT EXISTS (
                            SELECT 1
                            FROM outbox_events
                            WHERE event_id = ?
                              AND status = 'PROCESSING'
                              AND claim_token = ?
                              AND claimed_by = ?
                              AND claim_expires_at >
                                  clock_timestamp()
                                  + (? * INTERVAL '1 second')
                        )
                        """,
                        Boolean.class,
                        claim.eventId(),
                        claim.claimToken(),
                        claim.publisherId(),
                        minimumSeconds
                )
        );
    }

    private boolean lockCurrentClaim(
            ClaimedEvent claim
    ) {

        return !jdbcTemplate.queryForList(
                LOCK_CLAIM_SQL,
                Long.class,
                claim.eventId(),
                claim.claimToken(),
                claim.publisherId()
        ).isEmpty();
    }

    private static void validateClaim(
            ClaimedEvent claim
    ) {

        Objects.requireNonNull(claim);
        Objects.requireNonNull(claim.eventId());
        Objects.requireNonNull(claim.claimToken());

        if (claim.publisherId() == null
                || claim.publisherId().isBlank()) {

            throw new IllegalArgumentException(
                    "Invalid publication claim identity"
            );
        }
    }
}
