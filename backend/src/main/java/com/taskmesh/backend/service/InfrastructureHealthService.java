package com.taskmesh.backend.service;

import com.taskmesh.backend.dto.InfrastructureHealthResponse;
import com.taskmesh.backend.health.KafkaHealthIndicator;

import org.springframework.data.redis.connection.RedisConnection;
import org.springframework.data.redis.connection.RedisConnectionFactory;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;

@Service
public class InfrastructureHealthService {

    private final JdbcTemplate jdbcTemplate;
    private final KafkaHealthIndicator kafkaHealthIndicator;
    private final RedisConnectionFactory redisConnectionFactory;

    public InfrastructureHealthService(
            JdbcTemplate jdbcTemplate,
            KafkaHealthIndicator kafkaHealthIndicator,
            RedisConnectionFactory redisConnectionFactory
    ) {
        this.jdbcTemplate = jdbcTemplate;
        this.kafkaHealthIndicator = kafkaHealthIndicator;
        this.redisConnectionFactory = redisConnectionFactory;
    }

    public InfrastructureHealthResponse getHealth() {

        String postgres = checkPostgres();
        String kafka = checkKafka();
        String redis = checkRedis();

        boolean healthy =
                "UP".equals(postgres)
                && "UP".equals(kafka)
                && "UP".equals(redis);

        return new InfrastructureHealthResponse(
                healthy ? "UP" : "DEGRADED",
                postgres,
                kafka,
                redis
        );
    }

    private String checkPostgres() {

        try {
            Integer result = jdbcTemplate.queryForObject(
                    "SELECT 1",
                    Integer.class
            );

            return Integer.valueOf(1).equals(result)
                    ? "UP"
                    : "DOWN";

        } catch (RuntimeException exception) {
            return "DOWN";
        }
    }

    private String checkKafka() {

        try {
            return kafkaHealthIndicator.health()
                    .getStatus()
                    .getCode();

        } catch (RuntimeException exception) {
            return "DOWN";
        }
    }

    private String checkRedis() {

        try (RedisConnection connection =
                     redisConnectionFactory.getConnection()) {

            String response = connection.ping();

            return "PONG".equalsIgnoreCase(response)
                    ? "UP"
                    : "DOWN";

        } catch (RuntimeException exception) {
            return "DOWN";
        }
    }
}
