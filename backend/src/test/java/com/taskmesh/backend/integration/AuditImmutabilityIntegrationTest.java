package com.taskmesh.backend.integration;

import com.taskmesh.backend.audit.AuditWriteService;
import com.taskmesh.backend.entity.AuditLog;
import com.taskmesh.common.domain.AuditActorType;
import com.taskmesh.common.domain.AuditOutcome;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.ActiveProfiles;

import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import java.util.Map;
import java.util.UUID;
import java.util.function.Consumer;

import static org.junit.jupiter.api.Assertions.*;

@SpringBootTest
@ActiveProfiles("test")
class AuditImmutabilityIntegrationTest {

    private static final String GUARD =
            "trg_audit_logs_append_only";

    @Autowired
    private JdbcTemplate jdbc;

    @Autowired
    private AuditWriteService writer;

    @Autowired
    private PlatformTransactionManager transactionManager;

    @BeforeEach
    void verifyTestDatabase() {

        assertEquals(
                "taskmesh_test",
                jdbc.queryForObject(
                        "SELECT current_database()",
                        String.class
                )
        );

        assertTrue(Boolean.TRUE.equals(
                jdbc.queryForObject(
                        """
                        SELECT rolsuper
                        FROM pg_roles
                        WHERE rolname = current_user
                        """,
                        Boolean.class
                )
        ));

        assertFalse(
                TransactionSynchronizationManager
                        .isActualTransactionActive()
        );

        assertEquals(1L, jdbc.queryForObject(
                """
                SELECT COUNT(*)
                FROM flyway_schema_history
                WHERE version = '24'
                  AND success
                """,
                Long.class
        ));

        assertEquals("D", triggerMode());
    }

    private String triggerMode() {

        return jdbc.queryForObject(
                """
                SELECT tgenabled::text
                FROM pg_trigger
                WHERE tgrelid = 'public.audit_logs'::regclass
                  AND tgname = ?
                """,
                String.class,
                GUARD
        );
    }

    private void withEnabledGuard(Runnable operation) {

        verifyTestDatabase();

        var transaction = new TransactionTemplate(
                transactionManager
        );

        transaction.setPropagationBehavior(
                TransactionDefinition.PROPAGATION_REQUIRES_NEW
        );

        transaction.setTimeout(20);

        transaction.executeWithoutResult(status -> {

            status.setRollbackOnly();

            jdbc.execute("SET LOCAL lock_timeout = '5s'");
            jdbc.execute("SET LOCAL statement_timeout = '10s'");

            jdbc.execute(
                    """
                    ALTER TABLE public.audit_logs
                    ENABLE ALWAYS TRIGGER
                        trg_audit_logs_append_only
                    """
            );

            assertEquals("A", triggerMode());

            operation.run();
        });

        // The transactional DDL must also have rolled back.
        assertEquals("D", triggerMode());

        assertFalse(
                TransactionSynchronizationManager
                        .isActualTransactionActive()
        );
    }

    private AuditLog appendFixture() {

        AuditLog draft = new AuditLog();

        draft.setActorType(AuditActorType.SYSTEM);
        draft.setActorIdentifier("audit-integrity-test");

        draft.setAction("AUDIT_INTEGRITY_TEST");
        draft.setResourceType("AUDIT_INTEGRITY_TEST");

        draft.setOutcome(AuditOutcome.SUCCESS);

        draft.setDescription("Immutable audit fixture");

        draft.setMetadata(Map.of(
                "password", "synthetic-integrity-secret",
                "verified", true
        ));

        AuditLog saved = writer.append(draft);

        assertNotNull(saved.getId());
        assertNotNull(saved.getAuditId());

        assertEquals(1L, count(saved.getAuditId()));

        return saved;
    }

    private long count(UUID id) {

        return jdbc.queryForObject(
                """
                SELECT COUNT(*)
                FROM public.audit_logs
                WHERE audit_id = ?
                """,
                Long.class,
                id
        );
    }

    private String stored(UUID id) {

        return jdbc.queryForObject(
                """
                SELECT to_jsonb(a)::text
                FROM public.audit_logs a
                WHERE audit_id = ?
                """,
                String.class,
                id
        );
    }

    private String predicate(UUID id) {

        // The only interpolated input is a typed fixture UUID.
        return " WHERE audit_id = '" + id + "'::uuid";
    }

    /**
     * PostgreSQL exception blocks create subtransactions.
     * An expected statement failure must not invalidate
     * the surrounding test transaction.
     */
    private void expectRejected(
            String statement,
            String sqlState,
            boolean checkGuardMessage
    ) {

        String check = checkGuardMessage
                ? """
                  IF SQLERRM <> 'Audit records are append-only'
                  THEN
                      RAISE;
                  END IF;
                  """
                : "";

        jdbc.execute(
                """
                DO $probe$
                BEGIN
                    BEGIN

                        EXECUTE $statement$%s$statement$;

                        RAISE EXCEPTION
                            'Mutation unexpectedly succeeded';

                    EXCEPTION WHEN SQLSTATE '%s' THEN

                        %s

                    END;
                END;
                $probe$;
                """.formatted(
                        statement,
                        sqlState,
                        check
                )
        );
    }

    private void rejectMutation(String statement) {

        expectRejected(statement, "55000", true);
    }

    private void rejectPermission(String statement) {

        expectRejected(statement, "42501", false);
    }

    private void withRestrictedRole(Consumer<String> operation) {

        String role = "tm_audit_probe_"
                + UUID.randomUUID()
                    .toString()
                    .replace("-", "");

        withEnabledGuard(() -> {

            jdbc.execute(
                    "CREATE ROLE " + role
                    + " NOLOGIN NOSUPERUSER NOCREATEDB"
                    + " NOCREATEROLE NOREPLICATION"
                    + " NOBYPASSRLS NOINHERIT"
            );

            jdbc.execute(
                    "GRANT USAGE ON SCHEMA public TO " + role
            );

            jdbc.execute(
                    "GRANT SELECT, INSERT ON TABLE"
                    + " public.audit_logs TO " + role
            );

            jdbc.execute(
                    "GRANT USAGE ON SEQUENCE"
                    + " public.audit_logs_id_seq TO " + role
            );

            jdbc.execute("SET LOCAL ROLE " + role);

            assertEquals(role, jdbc.queryForObject(
                    "SELECT current_user",
                    String.class
            ));

            assertFalse(Boolean.TRUE.equals(
                    jdbc.queryForObject(
                            """
                            SELECT rolsuper
                            FROM pg_roles
                            WHERE rolname = current_user
                            """,
                            Boolean.class
                    )
            ));

            operation.accept(role);

            jdbc.execute("RESET ROLE");
        });

        assertEquals(0L, jdbc.queryForObject(
                """
                SELECT COUNT(*)
                FROM pg_roles
                WHERE rolname = ?
                """,
                Long.class,
                role
        ));
    }

    @Test
    void shouldInstallFlywayMigrationAndIsolateTestMaintenance() {

        assertEquals(24L, jdbc.queryForObject(
                """
                SELECT COUNT(*)
                FROM flyway_schema_history
                WHERE success
                """,
                Long.class
        ));

        // BEFORE + UPDATE + DELETE + TRUNCATE,
        // with statement-level rather than row-level scope.
        assertEquals(58, jdbc.queryForObject(
                """
                SELECT tgtype::integer
                FROM pg_trigger
                WHERE tgrelid = 'public.audit_logs'::regclass
                  AND tgname = ?
                """,
                Integer.class,
                GUARD
        ));

        assertEquals("D", triggerMode());

        withEnabledGuard(() ->
                assertEquals("A", triggerMode())
        );

        assertEquals("D", triggerMode());
    }

    @Test
    void shouldAllowCentralizedAppendAndSanitizedReadWithGuardEnabled() {

        withEnabledGuard(() -> {

            AuditLog audit = appendFixture();

            String row = stored(audit.getAuditId());

            assertTrue(row.contains("[REDACTED]"));
            assertFalse(row.contains("synthetic-integrity-secret"));
            assertTrue(row.contains("AUDIT_INTEGRITY_TEST"));
        });
    }

    @Test
    void shouldRejectAuditUpdateAndPreserveOriginalRecord() {

        withEnabledGuard(() -> {

            var audit = appendFixture();
            UUID id = audit.getAuditId();
            String before = stored(id);

            rejectMutation(
                    "UPDATE public.audit_logs"
                    + " SET description = 'modified'"
                    + predicate(id)
            );

            assertEquals(before, stored(id));
        });
    }

    @Test
    void shouldRejectAuditDeleteAndPreserveOriginalRecord() {

        withEnabledGuard(() -> {

            UUID id = appendFixture().getAuditId();
            String before = stored(id);

            rejectMutation(
                    "DELETE FROM public.audit_logs"
                    + predicate(id)
            );

            assertEquals(before, stored(id));
            assertEquals(1L, count(id));
        });
    }

    @Test
    void shouldRejectAuditTruncateAndPreserveAllFixtures() {

        withEnabledGuard(() -> {

            UUID first = appendFixture().getAuditId();
            UUID second = appendFixture().getAuditId();

            String firstBefore = stored(first);
            String secondBefore = stored(second);

            rejectMutation("TRUNCATE TABLE public.audit_logs");

            assertEquals(firstBefore, stored(first));
            assertEquals(secondBefore, stored(second));
        });
    }

    @Test
    void shouldRejectZeroRowAndNoOpMutations() {

        withEnabledGuard(() -> {

            UUID id = appendFixture().getAuditId();
            String before = stored(id);

            rejectMutation(
                    "UPDATE public.audit_logs"
                    + " SET description = description"
                    + predicate(id)
            );

            rejectMutation(
                    "UPDATE public.audit_logs"
                    + " SET description = description"
                    + " WHERE false"
            );

            rejectMutation(
                    "DELETE FROM public.audit_logs WHERE false"
            );

            assertEquals(before, stored(id));
        });
    }

    @Test
    void shouldPreserveAppendOnlyGuardInReplicaMode() {

        withEnabledGuard(() -> {

            UUID id = appendFixture().getAuditId();
            String before = stored(id);

            jdbc.execute(
                    "SET LOCAL session_replication_role = replica"
            );

            assertEquals("A", triggerMode());

            rejectMutation(
                    "DELETE FROM public.audit_logs"
                    + predicate(id)
            );

            rejectMutation(
                    "UPDATE public.audit_logs"
                    + " SET description = 'modified'"
                    + predicate(id)
            );

            rejectMutation(
                    "TRUNCATE TABLE public.audit_logs"
            );

            jdbc.execute(
                    "SET LOCAL session_replication_role = origin"
            );

            assertEquals(before, stored(id));
        });
    }

    @Test
    void shouldRejectConflictUpdateAgainstExistingAuditIdentity() {

        withEnabledGuard(() -> {

            UUID id = appendFixture().getAuditId();
            String before = stored(id);

            rejectMutation(
                    """
                    INSERT INTO public.audit_logs (
                        audit_id,
                        actor_type,
                        actor_identifier,
                        action,
                        resource_type
                    )
                    VALUES (
                        '%s',
                        'SYSTEM',
                        'audit-integrity-test',
                        'AUDIT_INTEGRITY_TEST',
                        'AUDIT_INTEGRITY_TEST'
                    )
                    ON CONFLICT (audit_id)
                    DO UPDATE SET description = 'modified'
                    """.formatted(id)
            );

            assertEquals(before, stored(id));
            assertEquals(1L, count(id));
        });
    }

    @Test
    void shouldRejectMultiRecordMutationAtomically() {

        withEnabledGuard(() -> {

            UUID first = appendFixture().getAuditId();
            UUID second = appendFixture().getAuditId();

            String firstBefore = stored(first);
            String secondBefore = stored(second);

            rejectMutation(
                    """
                    UPDATE public.audit_logs
                    SET action = 'MODIFIED'
                    WHERE audit_id IN ('%s', '%s')
                    """.formatted(first, second)
            );

            assertEquals(firstBefore, stored(first));
            assertEquals(secondBefore, stored(second));
        });
    }

    @Test
    void shouldRollbackAuditAppendWithEnabledGuard() {

        UUID[] identity = new UUID[1];

        withEnabledGuard(() -> {

            identity[0] = appendFixture().getAuditId();

            assertEquals(1L, count(identity[0]));
        });

        assertNotNull(identity[0]);
        assertEquals(0L, count(identity[0]));

        assertEquals("D", triggerMode());
    }

    @Test
    void shouldAllowRestrictedAppendButRejectMutationPrivileges() {

        withRestrictedRole(role -> {

            for (String permission : new String[]{
                    "SELECT", "INSERT"
            }) {

                assertTrue(Boolean.TRUE.equals(
                        jdbc.queryForObject(
                                """
                                SELECT has_table_privilege(
                                    current_user,
                                    'public.audit_logs',
                                    ?
                                )
                                """,
                                Boolean.class,
                                permission
                        )
                ));
            }

            for (String permission : new String[]{
                    "UPDATE", "DELETE", "TRUNCATE", "TRIGGER"
            }) {

                assertFalse(Boolean.TRUE.equals(
                        jdbc.queryForObject(
                                """
                                SELECT has_table_privilege(
                                    current_user,
                                    'public.audit_logs',
                                    ?
                                )
                                """,
                                Boolean.class,
                                permission
                        )
                ));
            }

            UUID id = appendFixture().getAuditId();

            String before = stored(id);

            rejectPermission(
                    "UPDATE public.audit_logs"
                    + " SET description = 'modified'"
                    + predicate(id)
            );

            rejectPermission(
                    "DELETE FROM public.audit_logs"
                    + predicate(id)
            );

            rejectPermission(
                    "TRUNCATE TABLE public.audit_logs"
            );

            assertEquals(before, stored(id));
        });
    }

    @Test
    void shouldRejectRestrictedRoleSchemaAndTriggerModification() {

        withRestrictedRole(role -> {

            rejectPermission(
                    """
                    ALTER TABLE public.audit_logs
                    DISABLE TRIGGER trg_audit_logs_append_only
                    """
            );

            rejectPermission(
                    """
                    DROP TRIGGER trg_audit_logs_append_only
                    ON public.audit_logs
                    """
            );

            rejectPermission(
                    "DROP TABLE public.audit_logs"
            );

            rejectPermission(
                    """
                    DROP FUNCTION
                    public.reject_audit_log_mutation()
                    """
            );

            assertEquals("A", triggerMode());
        });
    }
}
