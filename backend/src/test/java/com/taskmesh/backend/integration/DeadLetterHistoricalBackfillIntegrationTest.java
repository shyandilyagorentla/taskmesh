package com.taskmesh.backend.integration;

import org.junit.jupiter.api.Test;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;

import org.springframework.core.io.ClassPathResource;

import org.springframework.jdbc.core.JdbcTemplate;

import org.springframework.test.context.ActiveProfiles;

import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

@SpringBootTest
@ActiveProfiles("test")
class DeadLetterHistoricalBackfillIntegrationTest {

    @Autowired
    private JdbcTemplate jdbc;

    @Autowired
    private PlatformTransactionManager transactionManager;


    @Test
    void shouldBackfillHistoricalDeadLettersAndRegisterFutureFailures()
            throws Exception {

        assertEquals(
                "taskmesh_test",
                jdbc.queryForObject(
                        "SELECT current_database()",
                        String.class
                )
        );

        String schema = "dl_backfill_"
                + UUID.randomUUID()
                      .toString()
                      .replace("-", "");

        var resource = new ClassPathResource(
                "db/migration/"
                + "V22__create_execution_dead_letters.sql"
        );

        String migration;

        try (var input = resource.getInputStream()) {

            migration = new String(
                    input.readAllBytes(),
                    StandardCharsets.UTF_8
            );
        }

        new TransactionTemplate(
                transactionManager
        ).executeWithoutResult(transaction -> {

            /*
             * The schema exists only inside this
             * rollback-only test transaction.
             */

            jdbc.execute(
                    "CREATE SCHEMA " + schema
            );

            jdbc.execute(
                    "SET LOCAL search_path TO "
                    + schema
                    + ", pg_catalog"
            );

            assertEquals(
                    schema,
                    jdbc.queryForObject(
                            "SELECT current_schema()",
                            String.class
                    )
            );

            jdbc.execute(
                    """
                    CREATE TABLE app_users (
                        id BIGINT PRIMARY KEY
                    )
                    """
            );

            jdbc.execute(
                    """
                    CREATE TABLE job_executions (

                        id BIGINT PRIMARY KEY,

                        job_id BIGINT NOT NULL,

                        status VARCHAR(30) NOT NULL,

                        completed_at TIMESTAMPTZ
                    )
                    """
            );

            jdbc.execute(
                    """
                    INSERT INTO app_users (id)
                    VALUES (1)
                    """
            );

            jdbc.execute(
                    """
                    INSERT INTO job_executions (
                        id,
                        job_id,
                        status,
                        completed_at
                    )
                    VALUES

                        (
                            101,
                            10,
                            'DEAD_LETTER',
                            '2025-01-01T10:00:00Z'
                        ),

                        (
                            102,
                            10,
                            'SUCCEEDED',
                            '2025-01-01T10:01:00Z'
                        ),

                        (
                            103,
                            20,
                            'DEAD_LETTER',
                            '2025-01-01T10:02:00Z'
                        ),

                        (
                            104,
                            20,
                            'QUEUED',
                            NULL
                        )
                    """
            );

            // Execute the actual Flyway migration resource.

            jdbc.execute(migration);

            assertEquals(
                    2L,
                    countEntries()
            );

            assertEquals(
                    2L,

                    jdbc.queryForObject(
                            """
                            SELECT COUNT(*)

                            FROM execution_dead_letters

                            WHERE status = 'OPEN'

                              AND version = 0

                              AND replay_execution_row_id IS NULL

                              AND replay_request_id IS NULL

                              AND replay_requested_by IS NULL

                              AND replayed_at IS NULL
                            """,

                            Long.class
                    )
            );

            assertEquals(
                    Instant.parse(
                            "2025-01-01T10:00:00Z"
                    ),

                    jdbc.queryForObject(
                            """
                            SELECT dead_lettered_at

                            FROM execution_dead_letters

                            WHERE execution_row_id = 101
                            """,

                            OffsetDateTime.class
                    ).toInstant()
            );

            assertEquals(
                    0L,

                    jdbc.queryForObject(
                            """
                            SELECT COUNT(*)

                            FROM execution_dead_letters

                            WHERE execution_row_id IN (102, 104)
                            """,

                            Long.class
                    )
            );

            // Verify automatic registration on UPDATE.

            jdbc.execute(
                    """
                    UPDATE job_executions

                    SET status = 'DEAD_LETTER',

                        completed_at =
                            '2025-01-01T10:03:00Z'

                    WHERE id = 104
                    """
            );

            assertEquals(
                    3L,
                    countEntries()
            );

            // Verify automatic registration on INSERT.

            jdbc.execute(
                    """
                    INSERT INTO job_executions (
                        id,
                        job_id,
                        status,
                        completed_at
                    )
                    VALUES (
                        105,
                        20,
                        'DEAD_LETTER',
                        '2025-01-01T10:04:00Z'
                    )
                    """
            );

            assertEquals(
                    4L,
                    countEntries()
            );

            // Repeated terminal status updates must
            // not create duplicate registry rows.

            jdbc.execute(
                    """
                    UPDATE job_executions

                    SET status = 'DEAD_LETTER'

                    WHERE id = 105
                    """
            );

            assertEquals(
                    4L,
                    countEntries()
            );

            assertEquals(
                    0L,

                    jdbc.queryForObject(
                            """
                            SELECT COUNT(*)

                            FROM execution_dead_letters d

                            JOIN job_executions e
                              ON e.id = d.execution_row_id

                            WHERE d.job_id <> e.job_id

                               OR e.status <> 'DEAD_LETTER'

                               OR d.dead_lettered_at
                                  IS DISTINCT FROM e.completed_at
                            """,

                            Long.class
                    )
            );

            transaction.setRollbackOnly();
        });

        // Confirm that the test schema did not survive.

        assertEquals(
                0L,

                jdbc.queryForObject(
                        """
                        SELECT COUNT(*)

                        FROM pg_namespace

                        WHERE nspname = ?
                        """,

                        Long.class,

                        schema
                )
        );
    }


    private long countEntries() {

        return jdbc.queryForObject(
                """
                SELECT COUNT(*)
                FROM execution_dead_letters
                """,

                Long.class
        );
    }
}
