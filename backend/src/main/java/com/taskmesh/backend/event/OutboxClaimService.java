package com.taskmesh.backend.event;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.time.OffsetDateTime;
import java.util.Comparator;
import java.util.List;
import java.util.UUID;

@Service
public class OutboxClaimService {

    private static final int MAX_BATCH_SIZE = 100;

    private static final String CLAIM_SQL = """
            WITH candidates AS (
                SELECT e.id
                FROM outbox_events e
                WHERE e.status = 'PENDING'
                  AND e.next_attempt_at <= statement_timestamp()
                  AND e.publish_attempts < e.max_publish_attempts

                  AND NOT EXISTS (
                      SELECT 1
                      FROM execution_assignment_intents i
                      WHERE i.event_id = e.event_id
                        AND e.event_type =
                            'EXECUTION_ASSIGNMENT_REQUESTED'
                        AND (
                            i.status IN (
                                'EXPIRED',
                                'OBSOLETE'
                            )
                            OR
                            (
                                i.status = 'OPEN'
                                AND i.expires_at <=
                                    statement_timestamp()
                            )
                        )
                  )

                  AND NOT EXISTS (
                      SELECT 1
                      FROM outbox_events earlier
                      WHERE earlier.aggregate_type = e.aggregate_type
                        AND earlier.aggregate_id = e.aggregate_id
                        AND earlier.id < e.id
                        AND earlier.status NOT IN (
                            'PUBLISHED',
                            'SUPPRESSED'
                        )
                  )
                ORDER BY e.next_attempt_at, e.id
                LIMIT ?
                FOR UPDATE OF e SKIP LOCKED
            )
            UPDATE outbox_events e
            SET status = 'PROCESSING',
                claimed_by = ?,
                claim_token = gen_random_uuid(),
                claimed_at = statement_timestamp(),
                claim_expires_at = statement_timestamp()
                    + (? * INTERVAL '1 second'),
                publish_attempts = e.publish_attempts + 1,
                updated_at = GREATEST(
                    e.updated_at,
                    statement_timestamp()
                ),
                version = e.version + 1
            FROM candidates c
            WHERE e.id = c.id
            RETURNING
                e.id,
                e.event_id,
                e.claim_token,
                e.claimed_by,
                e.claimed_at,
                e.claim_expires_at,
                e.publish_attempts,
                e.max_publish_attempts
            """;

    private final JdbcTemplate jdbcTemplate;

    public OutboxClaimService(
            JdbcTemplate jdbcTemplate
    ) {
        this.jdbcTemplate = jdbcTemplate;
    }

    public record ClaimedEvent(
            long id,
            UUID eventId,
            UUID claimToken,
            String publisherId,
            Instant claimedAt,
            Instant expiresAt,
            int publishAttempts,
            int maxPublishAttempts
    ) {}

    @Transactional
    public List<ClaimedEvent> claim(
            String publisherId,
            int batchSize,
            int claimTimeoutSeconds
    ) {

        validate(
                publisherId,
                batchSize,
                claimTimeoutSeconds
        );

        return jdbcTemplate.query(
                CLAIM_SQL,
                (rs, rowNum) -> new ClaimedEvent(
                        rs.getLong("id"),
                        rs.getObject("event_id", UUID.class),
                        rs.getObject("claim_token", UUID.class),
                        rs.getString("claimed_by"),
                        rs.getObject(
                                "claimed_at",
                                OffsetDateTime.class
                        ).toInstant(),
                        rs.getObject(
                                "claim_expires_at",
                                OffsetDateTime.class
                        ).toInstant(),
                        rs.getInt("publish_attempts"),
                        rs.getInt("max_publish_attempts")
                ),
                batchSize,
                publisherId,
                claimTimeoutSeconds
        ).stream()
                .sorted(
                        Comparator.comparingLong(
                                ClaimedEvent::id
                        )
                )
                .toList();
    }

    private static void validate(
            String publisherId,
            int batchSize,
            int claimTimeoutSeconds
    ) {

        if (publisherId == null
                || !publisherId.matches(
                        "[A-Za-z0-9][A-Za-z0-9._:-]{0,63}"
                )) {

            throw new IllegalArgumentException(
                    "Invalid outbox publisher identity"
            );
        }

        if (batchSize < 1
                || batchSize > MAX_BATCH_SIZE) {

            throw new IllegalArgumentException(
                    "Outbox claim batch size must be between 1 and 100"
            );
        }

        if (claimTimeoutSeconds < 1
                || claimTimeoutSeconds > 3600) {

            throw new IllegalArgumentException(
                    "Outbox claim timeout must be between 1 and 3600 seconds"
            );
        }
    }
}
