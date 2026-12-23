package com.taskmesh.backend.worker.presence;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import org.springframework.core.env.Environment;
import org.springframework.core.env.Profiles;

import org.springframework.data.redis.core.StringRedisTemplate;

@Configuration(proxyBeanMethods = false)
@ConditionalOnProperty(
        prefix = "taskmesh.worker.presence",
        name = "enabled",
        havingValue = "true"
)
public class WorkerPresenceRedisConfiguration {

    @Bean
    public WorkerPresenceRedisPolicy workerPresenceRedisPolicy(
            Environment environment,

            @Value("${taskmesh.worker.presence.namespace:}")
            String configuredNamespace
    ) {

        boolean testProfile =
                environment.acceptsProfiles(
                        Profiles.of("test")
                );

        String namespace = configuredNamespace.isEmpty()
                ? (testProfile ? "test" : "dev")
                : configuredNamespace;

        var policy = new WorkerPresenceRedisPolicy(
                namespace
        );

        boolean testNamespace =
                namespace.equals("test")
                        || namespace.startsWith("test-");

        if (testProfile && !testNamespace) {

            throw new IllegalStateException(
                    "Test profile requires an isolated Redis test namespace"
            );
        }

        if (!testProfile && testNamespace) {

            throw new IllegalStateException(
                    "Redis test namespace requires the test profile"
            );
        }

        return policy;
    }

    @Bean
    public WorkerPresenceRedisRepository
    workerPresenceRedisRepository(
            StringRedisTemplate redis,
            WorkerPresenceRedisPolicy policy
    ) {

        return new WorkerPresenceRedisRepository(
                redis,
                policy
        );
    }
}
