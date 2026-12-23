package com.taskmesh.backend.worker.presence;

import org.junit.jupiter.api.Test;

import org.springframework.boot.test.context.runner.ApplicationContextRunner;

import org.springframework.data.redis.core.StringRedisTemplate;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class WorkerPresenceRedisConfigurationTest {

    private final StringRedisTemplate redis =
            mock(StringRedisTemplate.class);

    private final ApplicationContextRunner runner =
            new ApplicationContextRunner()
                    .withUserConfiguration(
                            WorkerPresenceRedisConfiguration.class
                    )
                    .withBean(
                            StringRedisTemplate.class,
                            () -> redis
                    );

    private ApplicationContextRunner enabled() {

        return runner.withPropertyValues(
                "taskmesh.worker.presence.enabled=true"
        );
    }

    private ApplicationContextRunner testProfile() {

        return enabled().withInitializer(
                context ->
                        context.getEnvironment()
                                .setActiveProfiles("test")
        );
    }

    @Test
    void shouldDisablePresenceBeansByDefault() {

        runner.run(context -> {

            assertNull(context.getStartupFailure());

            assertTrue(
                    context.getBeansOfType(
                            WorkerPresenceRedisPolicy.class
                    ).isEmpty()
            );

            assertTrue(
                    context.getBeansOfType(
                            WorkerPresenceRedisRepository.class
                    ).isEmpty()
            );
        });

        runner.withPropertyValues(
                "taskmesh.worker.presence.enabled=false"
        ).run(context -> {

            assertNull(context.getStartupFailure());

            assertTrue(
                    context.getBeansOfType(
                            WorkerPresenceRedisRepository.class
                    ).isEmpty()
            );
        });
    }

    @Test
    void shouldCreatePresenceBeansWhenEnabled() {

        enabled().run(context -> {

            assertNull(context.getStartupFailure());

            var policy = context.getBean(
                    WorkerPresenceRedisPolicy.class
            );

            assertEquals(
                    "dev",
                    policy.namespace()
            );

            assertNotNull(
                    context.getBean(
                            WorkerPresenceRedisRepository.class
                    )
            );

            assertSame(
                    redis,
                    context.getBean(
                            StringRedisTemplate.class
                    )
            );
        });
    }

    @Test
    void shouldSupportExplicitNamespace() {

        enabled().withPropertyValues(
                "taskmesh.worker.presence.namespace=staging"
        ).run(context -> {

            assertNull(context.getStartupFailure());

            assertEquals(
                    "staging",
                    context.getBean(
                            WorkerPresenceRedisPolicy.class
                    ).namespace()
            );

            assertNotNull(
                    context.getBean(
                            WorkerPresenceRedisRepository.class
                    )
            );
        });
    }

    @Test
    void shouldAutomaticallyIsolateTestProfile() {

        testProfile().run(context -> {

            assertNull(context.getStartupFailure());

            assertEquals(
                    "test",
                    context.getBean(
                            WorkerPresenceRedisPolicy.class
                    ).namespace()
            );
        });
    }

    @Test
    void shouldAllowDedicatedTestNamespaces() {

        testProfile().withPropertyValues(
                "taskmesh.worker.presence.namespace=test-integration"
        ).run(context -> {

            assertNull(context.getStartupFailure());

            assertEquals(
                    "test-integration",
                    context.getBean(
                            WorkerPresenceRedisPolicy.class
                    ).namespace()
            );
        });
    }

    @Test
    void shouldRejectCrossEnvironmentNamespaces() {

        testProfile().withPropertyValues(
                "taskmesh.worker.presence.namespace=dev"
        ).run(context -> {

            assertNotNull(
                    context.getStartupFailure()
            );
        });

        testProfile().withPropertyValues(
                "taskmesh.worker.presence.namespace=production"
        ).run(context -> {

            assertNotNull(
                    context.getStartupFailure()
            );
        });

        enabled().withPropertyValues(
                "taskmesh.worker.presence.namespace=test"
        ).run(context -> {

            assertNotNull(
                    context.getStartupFailure()
            );
        });

        enabled().withPropertyValues(
                "taskmesh.worker.presence.namespace=test-integration"
        ).run(context -> {

            assertNotNull(
                    context.getStartupFailure()
            );
        });
    }

    @Test
    void shouldRejectInvalidNamespaceConfiguration() {

        for (String invalid : new String[]{
                "DEV",
                "dev:production",
                "dev/test",
                "dev{worker}",
                "a".repeat(33)
        }) {

            enabled().withPropertyValues(
                    "taskmesh.worker.presence.namespace="
                            + invalid
            ).run(context -> {

                assertNotNull(
                        context.getStartupFailure()
                );
            });
        }
    }

    @Test
    void shouldRequireRedisTemplateOnlyWhenEnabled() {

        var withoutRedis =
                new ApplicationContextRunner()
                        .withUserConfiguration(
                                WorkerPresenceRedisConfiguration.class
                        );

        withoutRedis.run(context -> {

            assertNull(context.getStartupFailure());

            assertTrue(
                    context.getBeansOfType(
                            WorkerPresenceRedisRepository.class
                    ).isEmpty()
            );
        });

        withoutRedis.withPropertyValues(
                "taskmesh.worker.presence.enabled=true"
        ).run(context -> {

            assertNotNull(
                    context.getStartupFailure()
            );
        });
    }
}
