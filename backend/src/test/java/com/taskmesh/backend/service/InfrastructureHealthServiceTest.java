package com.taskmesh.backend.service;

import com.taskmesh.backend.dto.InfrastructureHealthResponse;
import com.taskmesh.backend.health.KafkaHealthIndicator;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import org.springframework.boot.health.contributor.Health;
import org.springframework.data.redis.connection.RedisConnection;
import org.springframework.data.redis.connection.RedisConnectionFactory;
import org.springframework.jdbc.core.JdbcTemplate;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class InfrastructureHealthServiceTest {

    private JdbcTemplate jdbcTemplate;
    private KafkaHealthIndicator kafkaHealthIndicator;
    private RedisConnectionFactory redisConnectionFactory;
    private RedisConnection redisConnection;

    private InfrastructureHealthService healthService;

    @BeforeEach
    void setUp() {

        jdbcTemplate = mock(JdbcTemplate.class);

        kafkaHealthIndicator =
                mock(KafkaHealthIndicator.class);

        redisConnectionFactory =
                mock(RedisConnectionFactory.class);

        redisConnection = mock(RedisConnection.class);

        when(jdbcTemplate.queryForObject(
                "SELECT 1", Integer.class
        )).thenReturn(1);

        when(kafkaHealthIndicator.health())
                .thenReturn(Health.up().build());

        when(redisConnectionFactory.getConnection())
                .thenReturn(redisConnection);

        when(redisConnection.ping())
                .thenReturn("PONG");

        healthService = new InfrastructureHealthService(
                jdbcTemplate,
                kafkaHealthIndicator,
                redisConnectionFactory
        );
    }

    @Test
    void shouldReportHealthyInfrastructure() {

        InfrastructureHealthResponse response =
                healthService.getHealth();

        assertEquals("UP", response.overallStatus());
        assertEquals("UP", response.postgres());
        assertEquals("UP", response.kafka());
        assertEquals("UP", response.redis());
    }

    @Test
    void shouldReportPostgresFailure() {

        when(jdbcTemplate.queryForObject(
                "SELECT 1", Integer.class
        )).thenThrow(new RuntimeException(
                "Database unavailable"
        ));

        InfrastructureHealthResponse response =
                healthService.getHealth();

        assertEquals("DEGRADED", response.overallStatus());
        assertEquals("DOWN", response.postgres());
        assertEquals("UP", response.kafka());
        assertEquals("UP", response.redis());
    }

    @Test
    void shouldRejectUnexpectedPostgresResult() {

        when(jdbcTemplate.queryForObject(
                "SELECT 1", Integer.class
        )).thenReturn(0);

        InfrastructureHealthResponse response =
                healthService.getHealth();

        assertEquals("DEGRADED", response.overallStatus());
        assertEquals("DOWN", response.postgres());
    }

    @Test
    void shouldHandleNullPostgresResult() {

        when(jdbcTemplate.queryForObject(
                "SELECT 1", Integer.class
        )).thenReturn(null);

        InfrastructureHealthResponse response =
                healthService.getHealth();

        assertEquals("DEGRADED", response.overallStatus());
        assertEquals("DOWN", response.postgres());
    }

    @Test
    void shouldReportKafkaFailure() {

        when(kafkaHealthIndicator.health())
                .thenReturn(Health.down().build());

        InfrastructureHealthResponse response =
                healthService.getHealth();

        assertEquals("DEGRADED", response.overallStatus());
        assertEquals("UP", response.postgres());
        assertEquals("DOWN", response.kafka());
        assertEquals("UP", response.redis());
    }

    @Test
    void shouldHandleKafkaException() {

        when(kafkaHealthIndicator.health())
                .thenThrow(new RuntimeException(
                        "Kafka unavailable"
                ));

        InfrastructureHealthResponse response =
                healthService.getHealth();

        assertEquals("DEGRADED", response.overallStatus());
        assertEquals("DOWN", response.kafka());
    }

    @Test
    void shouldReportRedisConnectionFailure() {

        when(redisConnectionFactory.getConnection())
                .thenThrow(new RuntimeException(
                        "Redis unavailable"
                ));

        InfrastructureHealthResponse response =
                healthService.getHealth();

        assertEquals("DEGRADED", response.overallStatus());
        assertEquals("UP", response.postgres());
        assertEquals("UP", response.kafka());
        assertEquals("DOWN", response.redis());
    }

    @Test
    void shouldRejectUnexpectedRedisResponse() {

        when(redisConnection.ping())
                .thenReturn("ERROR");

        InfrastructureHealthResponse response =
                healthService.getHealth();

        assertEquals("DEGRADED", response.overallStatus());
        assertEquals("DOWN", response.redis());
    }

    @Test
    void shouldHandleNullRedisResponse() {

        when(redisConnection.ping())
                .thenReturn(null);

        InfrastructureHealthResponse response =
                healthService.getHealth();

        assertEquals("DEGRADED", response.overallStatus());
        assertEquals("DOWN", response.redis());
    }

    @Test
    void shouldCloseRedisConnectionAfterHealthCheck() {

        healthService.getHealth();

        verify(redisConnection).close();
    }

    @Test
    void shouldCloseRedisConnectionAfterPingFailure() {

        when(redisConnection.ping())
                .thenThrow(new RuntimeException(
                        "Redis ping failed"
                ));

        InfrastructureHealthResponse response =
                healthService.getHealth();

        assertEquals("DOWN", response.redis());

        verify(redisConnection).close();
    }

    @Test
    void shouldHandleCompleteInfrastructureFailure() {

        when(jdbcTemplate.queryForObject(
                "SELECT 1", Integer.class
        )).thenThrow(new RuntimeException(
                "Postgres unavailable"
        ));

        when(kafkaHealthIndicator.health())
                .thenReturn(Health.down().build());

        when(redisConnectionFactory.getConnection())
                .thenThrow(new RuntimeException(
                        "Redis unavailable"
                ));

        InfrastructureHealthResponse response =
                healthService.getHealth();

        assertEquals("DEGRADED", response.overallStatus());
        assertEquals("DOWN", response.postgres());
        assertEquals("DOWN", response.kafka());
        assertEquals("DOWN", response.redis());
    }

    @Test
    void shouldRecoverWhenInfrastructureBecomesAvailable() {

        when(kafkaHealthIndicator.health())
                .thenReturn(
                        Health.down().build(),
                        Health.up().build()
                );

        assertEquals(
                "DEGRADED",
                healthService.getHealth().overallStatus()
        );

        assertEquals(
                "UP",
                healthService.getHealth().overallStatus()
        );
    }
}
