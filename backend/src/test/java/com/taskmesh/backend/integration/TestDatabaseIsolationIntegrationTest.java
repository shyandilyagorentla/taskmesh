package com.taskmesh.backend.integration;

import org.junit.jupiter.api.Test;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.ActiveProfiles;

import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

@SpringBootTest
@ActiveProfiles("test")
class TestDatabaseIsolationIntegrationTest {

    @Autowired
    private JdbcTemplate jdbcTemplate;

    @Test
    void shouldConnectToIsolatedTestDatabase() {

        String databaseName =
                jdbcTemplate.queryForObject(
                        "SELECT current_database()",
                        String.class
                );

        assertEquals(
                "taskmesh_test",
                databaseName,
                "Integration tests must use the test database"
        );
    }

    @Test
    void shouldApplyAllRequiredFlywayMigrations() {

        Long successfulMigrations =
                jdbcTemplate.queryForObject(
                        """
                        SELECT COUNT(*)
                        FROM flyway_schema_history
                        WHERE success = TRUE
                        """,
                        Long.class
                );

        assertNotNull(successfulMigrations);
        assertTrue(successfulMigrations >= 13);

        Long failedMigrations =
                jdbcTemplate.queryForObject(
                        """
                        SELECT COUNT(*)
                        FROM flyway_schema_history
                        WHERE success = FALSE
                        """,
                        Long.class
                );

        assertEquals(0L, failedMigrations);
    }

    @Test
    void shouldContainAllRequiredBusinessTables() {

        List<String> tables =
                jdbcTemplate.queryForList(
                        """
                        SELECT table_name
                        FROM information_schema.tables
                        WHERE table_schema = 'public'
                          AND table_type = 'BASE TABLE'
                        """,
                        String.class
                );

        List<String> expectedTables = List.of(
                "app_users",
                "jobs",
                "job_schedules",
                "job_executions",
                "workers",
                "execution_attempts",
                "execution_leases",
                "job_dependencies",
                "execution_logs",
                "audit_logs",
                "outbox_events",
                "processed_events"
        );

        for (String table : expectedTables) {
            assertTrue(
                    tables.contains(table),
                    "Missing table: " + table
            );
        }
    }
}
