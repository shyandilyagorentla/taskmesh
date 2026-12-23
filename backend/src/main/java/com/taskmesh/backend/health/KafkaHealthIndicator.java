package com.taskmesh.backend.health;

import java.util.Map;
import java.util.concurrent.TimeUnit;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.health.contributor.Health;
import org.springframework.boot.health.contributor.HealthIndicator;
import org.springframework.stereotype.Component;

@Component("kafka")
public class KafkaHealthIndicator implements HealthIndicator {

    private final String bootstrapServers;

    public KafkaHealthIndicator(
            @Value("${spring.kafka.bootstrap-servers}")
            String bootstrapServers
    ) {
        this.bootstrapServers = bootstrapServers;
    }

    @Override
    public Health health() {

        Map<String, Object> configuration = Map.of(
                AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG,
                bootstrapServers,

                AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG,
                3000,

                AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG,
                3000
        );

        Admin admin = null;

        try {
            admin = Admin.create(configuration);

            var cluster = admin.describeCluster();

            var nodes = cluster.nodes()
                    .get(3, TimeUnit.SECONDS);

            if (nodes.isEmpty()) {
                return Health.down()
                        .withDetail("reason", "No brokers available")
                        .build();
            }

            return Health.up()
                    .withDetail("brokers", nodes.size())
                    .build();

        } catch (InterruptedException exception) {

            Thread.currentThread().interrupt();

            return Health.down()
                    .withDetail("reason", "Health check interrupted")
                    .build();

        } catch (Exception exception) {

            return Health.down()
                    .withDetail("reason", "Kafka unavailable")
                    .build();

        } finally {

            if (admin != null) {
                admin.close(java.time.Duration.ofSeconds(1));
            }
        }
    }
}
