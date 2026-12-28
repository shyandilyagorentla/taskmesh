package com.taskmesh.backend.integration;

import com.taskmesh.backend.audit.AuditWriteService;
import com.taskmesh.backend.entity.AuditLog;
import com.taskmesh.backend.repository.AuditLogRepository;

import com.taskmesh.common.domain.AuditActorType;
import com.taskmesh.common.domain.AuditOutcome;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.ActiveProfiles;

import org.springframework.transaction.IllegalTransactionStateException;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.UnexpectedRollbackException;
import org.springframework.transaction.support.TransactionTemplate;

import java.sql.SQLException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

@SpringBootTest
@ActiveProfiles("test")
class AuditWriteTransactionIntegrationTest {

    private static final Instant OCCURRED =
            Instant.parse("2026-12-27T12:00:00Z");

    @Autowired
    private AuditWriteService writer;

    @Autowired
    private AuditLogRepository repository;

    @Autowired
    private JdbcTemplate jdbc;

    @Autowired
    private PlatformTransactionManager transactionManager;

    private Long actorId;

    private TransactionTemplate transaction() {

        var template = new TransactionTemplate(
                transactionManager
        );

        template.setPropagationBehavior(
                TransactionDefinition.PROPAGATION_REQUIRES_NEW
        );

        template.setIsolationLevel(
                TransactionDefinition.ISOLATION_READ_COMMITTED
        );

        template.setTimeout(15);

        return template;
    }

    private void verifyDatabase() {

        assertEquals(

                "taskmesh_test",

                jdbc.queryForObject(
                        "SELECT current_database()",
                        String.class
                )
        );
    }

    @BeforeEach
    void createActor() {

        verifyDatabase();

        actorId = jdbc.queryForObject(
                """
                INSERT INTO app_users (
                    email,
                    password_hash,
                    full_name,
                    role,
                    enabled
                )
                VALUES (
                    ?,
                    'test-only-password-hash',
                    'Audit Write Transaction Test',
                    'OPERATOR',
                    true
                )
                RETURNING id
                """,
                Long.class,
                UUID.randomUUID() + "@taskmesh.test"
        );

        assertNotNull(actorId);
    }

    @AfterEach
    void cleanup() {

        if (actorId == null) {

            return;
        }

        verifyDatabase();

        transaction().executeWithoutResult(status -> {

            jdbc.update(

                    """
                    DELETE FROM audit_logs
                    WHERE actor_user_id = ?
                    """,

                    actorId
            );

            jdbc.update(

                    "DELETE FROM app_users WHERE id = ?",

                    actorId
            );
        });
    }

    private AuditLog draft() {

        var audit = new AuditLog();

        audit.setActorType(AuditActorType.USER);

        audit.setActorUserId(actorId);

        audit.setActorIdentifier("user:" + actorId);

        audit.setAction("AUDIT_WRITER_TEST");

        audit.setResourceType("USER");

        audit.setResourceId(actorId.toString());

        audit.setOutcome(AuditOutcome.SUCCESS);

        audit.setOccurredAt(OCCURRED);

        audit.setCorrelationId(UUID.randomUUID());

        audit.setDescription(
                "Transaction-aware audit fixture"
        );

        audit.setPreviousState(
                Map.of("enabled", true)
        );

        audit.setNewState(
                Map.of("enabled", false)
        );

        audit.setMetadata(
                Map.of("operation", "access-update")
        );

        return audit;
    }

    private long count(UUID auditId) {

        return jdbc.queryForObject(

                """
                SELECT COUNT(*)
                FROM audit_logs
                WHERE audit_id = ?
                """,

                Long.class,

                auditId
        );
    }

    private boolean enabled() {

        return jdbc.queryForObject(

                """
                SELECT enabled
                FROM app_users
                WHERE id = ?
                """,

                Boolean.class,

                actorId
        );
    }

    private void disableActor() {

        assertEquals(

                1,

                jdbc.update(

                        """
                        UPDATE app_users
                        SET enabled = false,
                            version = version + 1
                        WHERE id = ?
                        """,

                        actorId
                )
        );
    }

    private int backendPid() {

        return jdbc.queryForObject(
                "SELECT pg_backend_pid()",
                Integer.class
        );
    }

    @Test
    void shouldRejectAuditAppendWithoutActiveTransaction() {

        var audit = draft();

        assertThrows(

                IllegalTransactionStateException.class,

                () -> writer.append(audit)
        );

        assertNull(audit.getId());

        assertEquals(0L, count(audit.getAuditId()));

        assertTrue(enabled());
    }

    @Test
    void shouldRejectAuditAppendInsideReadOnlyTransaction() {

        var audit = draft();

        var readOnly = transaction();

        readOnly.setReadOnly(true);

        assertThrows(

                IllegalTransactionStateException.class,

                () -> readOnly.executeWithoutResult(

                        status -> writer.append(audit)
                )
        );

        assertNull(audit.getId());

        assertEquals(0L, count(audit.getAuditId()));
    }

    @Test
    void shouldCommitAuditAndBusinessStateAtomically() {

        var audit = draft();

        UUID auditId = audit.getAuditId();

        transaction().executeWithoutResult(status -> {

            int writerPid = backendPid();

            disableActor();

            var saved = writer.append(audit);

            assertNotNull(saved.getId());

            assertEquals(auditId, saved.getAuditId());

            assertFalse(enabled());

            assertEquals(1L, count(auditId));

            /*
             * An independent reader cannot see either
             * uncommitted business state or audit data.
             */
            transaction().executeWithoutResult(reader -> {

                assertNotEquals(writerPid, backendPid());

                assertTrue(enabled());

                assertEquals(0L, count(auditId));
            });

            assertEquals(writerPid, backendPid());
        });

        assertFalse(enabled());

        assertEquals(1L, count(auditId));

        var stored = repository.findByAuditId(auditId)
                .orElseThrow();

        assertEquals(actorId, stored.getActorUserId());

        assertEquals(
                AuditOutcome.SUCCESS,
                stored.getOutcome()
        );

        assertEquals(
                Map.of("enabled", true),
                stored.getPreviousState()
        );

        assertEquals(
                Map.of("enabled", false),
                stored.getNewState()
        );
    }

    @Test
    void shouldRollbackAuditAndBusinessStateTogether() {

        var audit = draft();

        UUID auditId = audit.getAuditId();

        transaction().executeWithoutResult(status -> {

            disableActor();

            writer.append(audit);

            assertFalse(enabled());

            assertEquals(1L, count(auditId));

            status.setRollbackOnly();
        });

        assertTrue(enabled());

        assertEquals(0L, count(auditId));

        assertTrue(
                repository.findByAuditId(auditId)
                        .isEmpty()
        );
    }

    @Test
    void shouldMarkTransactionRollbackOnlyAfterAuditValidationFailure() {

        var valid = draft();

        var invalid = draft();

        invalid.setAction(" ");

        /*
         * Deliberately catch the validation exception
         * inside the outer transaction.
         *
         * The participating audit transaction must still
         * prevent the enclosing transaction from committing.
         */
        assertThrows(

                UnexpectedRollbackException.class,

                () -> transaction().executeWithoutResult(status -> {

                    disableActor();

                    writer.append(valid);

                    assertThrows(

                            IllegalArgumentException.class,

                            () -> writer.append(invalid)
                    );

                    assertTrue(status.isRollbackOnly());
                })
        );

        assertTrue(enabled());

        assertEquals(0L, count(valid.getAuditId()));

        assertEquals(0L, count(invalid.getAuditId()));
    }

    private boolean containsSqlState(
            Throwable error,
            String expected
    ) {

        for (
                Throwable cause = error;
                cause != null;
                cause = cause.getCause()
        ) {

            if (cause instanceof SQLException sql
                    && expected.equals(sql.getSQLState())) {

                return true;
            }
        }

        return false;
    }

    @Test
    void shouldRollbackBusinessStateWhenAuditForeignKeyFails() {

        var valid = draft();

        var invalid = draft();

        long absentActor = Long.MAX_VALUE;

        assertEquals(

                0L,

                jdbc.queryForObject(

                        "SELECT COUNT(*) FROM app_users WHERE id = ?",

                        Long.class,

                        absentActor
                )
        );

        invalid.setActorUserId(absentActor);

        invalid.setActorIdentifier(
                "user:" + absentActor
        );

        /*
         * The draft passes structural validation.
         * PostgreSQL rejects the nonexistent actor FK.
         */
        var failure = assertThrows(

                RuntimeException.class,

                () -> transaction().executeWithoutResult(status -> {

                    disableActor();

                    writer.append(valid);

                    writer.append(invalid);
                })
        );

        assertTrue(

                containsSqlState(failure, "23503"),

                "Expected PostgreSQL foreign key violation"
        );

        assertTrue(enabled());

        assertEquals(0L, count(valid.getAuditId()));

        assertEquals(0L, count(invalid.getAuditId()));
    }

    @Test
    void shouldRejectReappendingAnAlreadyPersistedAudit() {

        var audit = draft();

        var saved = transaction().execute(

                status -> writer.append(audit)
        );

        assertNotNull(saved);

        assertNotNull(saved.getId());

        UUID auditId = saved.getAuditId();

        String before = jdbc.queryForObject(

                """
                SELECT to_jsonb(a)::text
                FROM audit_logs a
                WHERE audit_id = ?
                """,

                String.class,

                auditId
        );

        assertThrows(

                IllegalArgumentException.class,

                () -> transaction().executeWithoutResult(

                        status -> writer.append(saved)
                )
        );

        assertEquals(1L, count(auditId));

        assertEquals(

                before,

                jdbc.queryForObject(

                        """
                        SELECT to_jsonb(a)::text
                        FROM audit_logs a
                        WHERE audit_id = ?
                        """,

                        String.class,

                        auditId
                )
        );
    }

    @Test
    void shouldPersistIndependentJsonSnapshotsAndOriginalAuditIdentity() {

        var audit = draft();

        var values = new ArrayList<Object>();

        values.add("RUNNING");

        var nested = new LinkedHashMap<String, Object>();

        nested.put("statuses", values);

        nested.put("attemptNumber", 1);

        audit.setMetadata(
                Map.of("execution", nested)
        );

        UUID auditId = audit.getAuditId();

        UUID correlationId = audit.getCorrelationId();

        Long persistedId = transaction().execute(status -> {

            var saved = writer.append(audit);

            /*
             * Subsequent mutations of caller-owned
             * nested objects must not change audit data.
             */
            values.add("CANCELLED");

            nested.put("attemptNumber", 2);

            return saved.getId();
        });

        var stored = repository.findByAuditId(auditId)
                .orElseThrow();

        assertEquals(persistedId, stored.getId());

        assertEquals(auditId, stored.getAuditId());

        assertEquals(
                correlationId,
                stored.getCorrelationId()
        );

        assertEquals(
                OCCURRED,
                stored.getOccurredAt()
        );

        assertEquals(
                Map.of(

                        "execution",

                        Map.of(

                                "statuses",
                                List.of("RUNNING"),

                                "attemptNumber",
                                1
                        )
                ),

                stored.getMetadata()
        );

        assertNotNull(stored.getCreatedAt());

        assertEquals(1L, count(auditId));
    }

    @Autowired
    private com.taskmesh.backend.security
            .SecurityAuditService securityAudits;

    private long securityAuditCount(String action) {

        return jdbc.queryForObject(
                """
                SELECT COUNT(*)
                FROM audit_logs
                WHERE actor_user_id = ?
                  AND action = ?
                """,
                Long.class,
                actorId,
                action
        );
    }

    @Test
    void shouldPreserveAuthenticationSuccessAuditOutsideCallerTransaction() {

        /*
         * SecurityAuditService owns this transaction.
         * AuditWriteService must join it.
         */
        securityAudits.recordAuthentication(
                "AUTH_LOGIN",
                actorId,
                200,
                "127.0.0.1"
        );

        assertEquals(
                1L,
                securityAuditCount("AUTH_LOGIN")
        );

        assertEquals(
                1L,
                jdbc.queryForObject(
                        """
                        SELECT COUNT(*)
                        FROM audit_logs
                        WHERE actor_user_id = ?
                          AND actor_type = 'USER'
                          AND actor_identifier = ?
                          AND action = 'AUTH_LOGIN'
                          AND resource_type = 'AUTHENTICATION'
                          AND resource_id = ?
                          AND outcome = 'SUCCESS'
                          AND metadata = '{"httpStatus":200}'::jsonb
                          AND host(ip_address) = '127.0.0.1'
                        """,
                        Long.class,
                        actorId,
                        "user:" + actorId,
                        actorId.toString()
                )
        );
    }

    @Test
    void shouldPreserveAnonymousAuthenticationOutcomesWithinCallerTransaction() {

        String action =
                "AUDIT_AUTH_TEST_" + UUID.randomUUID();

        transaction().executeWithoutResult(status -> {

            for (int code : new int[]{401, 403, 429, 500}) {

                securityAudits.recordAuthentication(
                        action,
                        null,
                        code,
                        "127.0.0.1"
                );
            }

            assertEquals(
                    List.of(
                            "DENIED",
                            "DENIED",
                            "DENIED",
                            "FAILURE"
                    ),
                    jdbc.queryForList(
                            """
                            SELECT outcome
                            FROM audit_logs
                            WHERE action = ?
                              AND actor_type = 'ANONYMOUS'
                              AND actor_user_id IS NULL
                              AND actor_identifier = 'anonymous'
                              AND resource_type = 'AUTHENTICATION'
                              AND resource_id IS NULL
                            ORDER BY id
                            """,
                            String.class,
                            action
                    )
            );

            assertEquals(
                    List.of(401, 403, 429, 500),
                    jdbc.queryForList(
                            """
                            SELECT (metadata->>'httpStatus')::integer
                            FROM audit_logs
                            WHERE action = ?
                            ORDER BY id
                            """,
                            Integer.class,
                            action
                    )
            );

            status.setRollbackOnly();
        });

        assertEquals(
                0L,
                jdbc.queryForObject(
                        "SELECT COUNT(*) FROM audit_logs WHERE action = ?",
                        Long.class,
                        action
                )
        );
    }

    @Test
    void shouldRollbackSecurityAccessAuditWithEnclosingBusinessChange() {

        transaction().executeWithoutResult(status -> {

            disableActor();

            securityAudits.recordAccessChange(
                    actorId,
                    actorId,
                    Map.of("enabled", true),
                    Map.of("enabled", false)
            );

            assertEquals(
                    1L,
                    securityAuditCount("USER_ACCESS_UPDATED")
            );

            assertFalse(enabled());

            status.setRollbackOnly();
        });

        assertTrue(enabled());

        assertEquals(
                0L,
                securityAuditCount("USER_ACCESS_UPDATED")
        );

        transaction().executeWithoutResult(status -> {

            disableActor();

            securityAudits.recordAccessChange(
                    actorId,
                    actorId,
                    Map.of("enabled", true),
                    Map.of("enabled", false)
            );
        });

        assertFalse(enabled());

        assertEquals(
                1L,
                securityAuditCount("USER_ACCESS_UPDATED")
        );

        assertEquals(
                1L,
                jdbc.queryForObject(
                        """
                        SELECT COUNT(*)
                        FROM audit_logs
                        WHERE actor_user_id = ?
                          AND action = 'USER_ACCESS_UPDATED'
                          AND resource_type = 'USER'
                          AND resource_id = ?
                          AND previous_state = '{"enabled":true}'::jsonb
                          AND new_state = '{"enabled":false}'::jsonb
                          AND outcome = 'SUCCESS'
                        """,
                        Long.class,
                        actorId,
                        actorId.toString()
                )
        );
    }

    @Test
    void shouldRejectInvalidSecurityAuditDraftAndRollbackBusinessChange() {

        var failure = assertThrows(
                IllegalArgumentException.class,

                () -> transaction().executeWithoutResult(status -> {

                    disableActor();

                    /*
                     * The legacy producer must now route
                     * through the shared structural contract.
                     */
                    securityAudits.recordAccessChange(
                            actorId,
                            actorId,
                            Map.of("enabled", true),
                            Map.of("unsupported", new Object())
                    );
                })
        );

        assertEquals(
                "Invalid audit field: newState",
                failure.getMessage()
        );

        assertTrue(enabled());

        assertEquals(
                0L,
                securityAuditCount("USER_ACCESS_UPDATED")
        );
    }

    @Test
    void shouldPersistOnlySanitizedAuditContentAcrossAllFields() {

        var audit = draft();

        String hidden =
                "synthetic-audit-secret-909-" + UUID.randomUUID();

        UUID auditId = audit.getAuditId();

        UUID correlationId = audit.getCorrelationId();

        audit.setDescription(
                "password=" + hidden
        );

        audit.setUserAgent(
                "Bearer " + hidden
        );

        audit.setPreviousState(
                Map.of(
                        "password", hidden,
                        "enabled", true
                )
        );

        audit.setNewState(
                Map.of(
                        "enabled", false,
                        "errorMessage", hidden,
                        "errorCode", "HANDLER_FAILURE"
                )
        );

        audit.setMetadata(
                Map.of(
                        "execution",
                        List.of(
                                Map.of(
                                        "status", "RUNNING",
                                        "accessToken", hidden,
                                        "fencingToken", 7
                                ),
                                Map.of(
                                        "payload",
                                        Map.of("unlabeled", hidden)
                                )
                        ),
                        "jobId", 15,
                        "secret=" + hidden, hidden
                )
        );

        transaction().executeWithoutResult(status -> {

            disableActor();

            var saved = writer.append(audit);

            assertNotNull(saved.getId());

            assertEquals(auditId, saved.getAuditId());

            assertEquals(1L, count(auditId));

            assertFalse(enabled());
        });

        assertFalse(enabled());

        assertEquals(1L, count(auditId));

        /*
         * Read the committed row directly from PostgreSQL,
         * independently of the original mutable audit draft.
         */
        assertEquals(
                1L,
                jdbc.queryForObject(
                        """
                        SELECT COUNT(*)
                        FROM audit_logs
                        WHERE audit_id = ?
                          AND actor_user_id = ?
                          AND actor_identifier = ?
                          AND action = 'AUDIT_WRITER_TEST'
                          AND resource_type = 'USER'
                          AND resource_id = ?
                          AND outcome = 'SUCCESS'
                          AND correlation_id = ?
                          AND description = '[REDACTED]'
                          AND user_agent = '[REDACTED]'
                          AND previous_state =
                              '{"password":"[REDACTED]",
                                "enabled":true}'::jsonb
                          AND new_state =
                              '{"enabled":false,
                                "errorMessage":"[REDACTED]",
                                "errorCode":"HANDLER_FAILURE"}'::jsonb
                          AND metadata =
                              '{"execution":[
                                  {"status":"RUNNING",
                                   "accessToken":"[REDACTED]",
                                   "fencingToken":7},
                                  {"payload":"[REDACTED]"}
                                ],
                                "jobId":15}'::jsonb
                        """,
                        Long.class,
                        auditId,
                        actorId,
                        "user:" + actorId,
                        actorId.toString(),
                        correlationId
                )
        );

        String stored = jdbc.queryForObject(
                """
                SELECT to_jsonb(a)::text
                FROM audit_logs a
                WHERE audit_id = ?
                """,
                String.class,
                auditId
        );

        assertNotNull(stored);

        assertFalse(
                stored.contains(hidden),
                "Synthetic confidential content reached PostgreSQL"
        );

        var persisted = repository.findByAuditId(auditId)
                .orElseThrow();

        assertEquals(OCCURRED, persisted.getOccurredAt());

        assertEquals(correlationId, persisted.getCorrelationId());

        assertEquals(auditId, persisted.getAuditId());
    }

    @Test
    void shouldSanitizeExistingSecurityAccessProducerBeforeCommit() {

        String hidden =
                "synthetic-access-value-909-" + UUID.randomUUID();

        transaction().executeWithoutResult(status -> {

            disableActor();

            securityAudits.recordAccessChange(
                    actorId,
                    actorId,
                    Map.of(
                            "enabled", true,
                            "passwordHash", hidden
                    ),
                    Map.of(
                            "enabled", false,
                            "refreshToken", hidden,
                            "role", "OPERATOR"
                    )
            );

            assertEquals(
                    1L,
                    securityAuditCount("USER_ACCESS_UPDATED")
            );
        });

        assertFalse(enabled());

        assertEquals(
                1L,
                jdbc.queryForObject(
                        """
                        SELECT COUNT(*)
                        FROM audit_logs
                        WHERE actor_user_id = ?
                          AND action = 'USER_ACCESS_UPDATED'
                          AND resource_type = 'USER'
                          AND resource_id = ?
                          AND outcome = 'SUCCESS'
                          AND previous_state =
                              '{"enabled":true,
                                "passwordHash":"[REDACTED]"}'::jsonb
                          AND new_state =
                              '{"enabled":false,
                                "refreshToken":"[REDACTED]",
                                "role":"OPERATOR"}'::jsonb
                          AND metadata = '{}'::jsonb
                        """,
                        Long.class,
                        actorId,
                        actorId.toString()
                )
        );

        String stored = jdbc.queryForObject(
                """
                SELECT to_jsonb(a)::text
                FROM audit_logs a
                WHERE actor_user_id = ?
                  AND action = 'USER_ACCESS_UPDATED'
                """,
                String.class,
                actorId
        );

        assertNotNull(stored);

        assertFalse(
                stored.contains(hidden),
                "Security producer retained confidential state"
        );
    }

    @Test
    void shouldRollbackBusinessAndEarlierAuditWhenSensitiveInputIsInvalid() {

        var valid = draft();

        var invalid = draft();

        invalid.setMetadata(
                Map.of(
                        "password",
                        new Object()
                )
        );

        /*
         * Catch the validation exception deliberately.
         * The mandatory participating audit transaction
         * must still prevent a partial commit.
         */
        assertThrows(
                UnexpectedRollbackException.class,

                () -> transaction().executeWithoutResult(status -> {

                    disableActor();

                    writer.append(valid);

                    assertEquals(
                            1L,
                            count(valid.getAuditId())
                    );

                    var failure = assertThrows(
                            IllegalArgumentException.class,

                            () -> writer.append(invalid)
                    );

                    assertEquals(
                            "Invalid audit field: metadata",
                            failure.getMessage()
                    );

                    assertTrue(status.isRollbackOnly());
                })
        );

        assertTrue(enabled());

        assertEquals(0L, count(valid.getAuditId()));

        assertEquals(0L, count(invalid.getAuditId()));
    }

    @Test
    void shouldRollbackWhenSanitizedMetadataExceedsOutputSizeLimit() {

        var valid = draft();

        var expanding = draft();

        List<Map<String, String>> entries =
                new ArrayList<>();

        for (int index = 0; index < 800; index++) {

            entries.add(
                    Map.of("password", "")
            );
        }

        expanding.setMetadata(
                Map.of("entries", entries)
        );

        /*
         * The original JSON fits the 16 KiB application
         * limit. Replacing empty passwords with redaction
         * markers increases the serialized size beyond it.
         *
         * Explicitly establish that input validation
         * succeeds before testing the output-size guard.
         */
        assertDoesNotThrow(
                () -> com.taskmesh.backend.audit
                        .AuditWriteContract.prepare(expanding)
        );

        assertThrows(
                UnexpectedRollbackException.class,

                () -> transaction().executeWithoutResult(status -> {

                    disableActor();

                    writer.append(valid);

                    var failure = assertThrows(
                            IllegalArgumentException.class,

                            () -> writer.append(expanding)
                    );

                    assertEquals(
                            "Invalid audit field: metadata",
                            failure.getMessage()
                    );

                    assertTrue(status.isRollbackOnly());
                })
        );

        assertTrue(enabled());

        assertEquals(0L, count(valid.getAuditId()));

        assertEquals(0L, count(expanding.getAuditId()));
    }
}
