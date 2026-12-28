package com.taskmesh.backend.service;

import com.taskmesh.backend.health.KafkaHealthIndicator;
import io.micrometer.core.instrument.MockClock;
import io.micrometer.core.instrument.Timer;
import io.micrometer.core.instrument.simple.SimpleConfig;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.boot.health.contributor.Health;
import org.springframework.data.redis.connection.RedisConnection;
import org.springframework.data.redis.connection.RedisConnectionFactory;
import org.springframework.jdbc.core.JdbcTemplate;

import java.time.Duration;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;

import static com.taskmesh.backend.service.InfrastructureProbeMetrics.Dependency.*;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class InfrastructureProbeMetricsTest {

    private MockClock clock;
    private SimpleMeterRegistry registry;
    private InfrastructureProbeMetrics metrics;

    @BeforeEach
    void setUp() {

        clock = new MockClock();

        registry = new SimpleMeterRegistry(
                SimpleConfig.DEFAULT, clock
        );

        metrics = new InfrastructureProbeMetrics(registry);
    }

    @AfterEach
    void tearDown() {

        registry.close();
    }

    private Timer timer(String dependency, String outcome) {

        return registry
                .get(InfrastructureProbeMetrics.METRIC_NAME)
                .tags(
                        "dependency", dependency,
                        "outcome", outcome
                )
                .timer();
    }

    @Test
    void shouldRegisterExactlySixBoundedTimers() {

        assertEquals(6, registry.getMeters().size());

        Set<String> actual = registry.getMeters()
                .stream()
                .map(meter -> {
                    var id = meter.getId();

                    assertEquals(2, id.getTags().size());

                    return id.getTag("dependency")
                            + ":" + id.getTag("outcome");
                })
                .collect(Collectors.toSet());

        assertEquals(
                Set.of(
                        "postgres:up",
                        "postgres:not_up",
                        "kafka:up",
                        "kafka:not_up",
                        "redis:up",
                        "redis:not_up"
                ),
                actual
        );

        for (var meter : registry.getMeters()) {

            assertInstanceOf(Timer.class, meter);
            assertEquals(0L, ((Timer) meter).count());
        }
    }

    @Test
    void shouldRecordSuccessfulProbeDuration() {

        String result = metrics.record(POSTGRES, () -> {

            clock.add(Duration.ofMillis(25));

            return "UP";
        });

        assertEquals("UP", result);

        Timer measured = timer("postgres", "up");

        assertEquals(1L, measured.count());

        assertEquals(
                25.0,
                measured.totalTime(TimeUnit.MILLISECONDS),
                0.001
        );

        assertEquals(0L, timer("postgres", "not_up").count());
    }

    @Test
    void shouldPreserveUnexpectedStatusWithoutDynamicTags() {

        assertEquals(
                "UNKNOWN",
                metrics.record(KAFKA, () -> "UNKNOWN")
        );

        assertEquals(1L, timer("kafka", "not_up").count());
        assertEquals(0L, timer("kafka", "up").count());

        assertEquals(6, registry.getMeters().size());
    }

    @Test
    void shouldPreserveNullProbeResult() {

        assertNull(metrics.record(REDIS, () -> null));

        assertEquals(1L, timer("redis", "not_up").count());
        assertEquals(6, registry.getMeters().size());
    }

    @Test
    void shouldRecordFailureAndPreserveOriginalException() {

        IllegalStateException failure =
                new IllegalStateException("Synthetic probe failure");

        var actual = assertThrows(
                IllegalStateException.class,
                () -> metrics.record(POSTGRES, () -> {

                    clock.add(Duration.ofMillis(7));

                    throw failure;
                })
        );

        assertSame(failure, actual);

        Timer measured = timer("postgres", "not_up");

        assertEquals(1L, measured.count());

        assertEquals(
                7.0,
                measured.totalTime(TimeUnit.MILLISECONDS),
                0.001
        );

        assertEquals(6, registry.getMeters().size());
    }

    @Test
    void shouldKeepDependencyAndOutcomeMeasurementsIndependent() {

        metrics.record(POSTGRES, () -> "UP");
        metrics.record(KAFKA, () -> "DOWN");
        metrics.record(REDIS, () -> "UP");

        assertEquals(1L, timer("postgres", "up").count());
        assertEquals(0L, timer("postgres", "not_up").count());

        assertEquals(0L, timer("kafka", "up").count());
        assertEquals(1L, timer("kafka", "not_up").count());

        assertEquals(1L, timer("redis", "up").count());
        assertEquals(0L, timer("redis", "not_up").count());
    }

    @Test
    void shouldAccumulateRepeatedDurationsWithoutNewMeters() {

        for (int index = 0; index < 3; index++) {

            metrics.record(POSTGRES, () -> {

                clock.add(Duration.ofMillis(10));

                return "UP";
            });
        }

        Timer measured = timer("postgres", "up");

        assertEquals(3L, measured.count());

        assertEquals(
                30.0,
                measured.totalTime(TimeUnit.MILLISECONDS),
                0.001
        );

        assertEquals(6, registry.getMeters().size());
    }

    @Test
    void shouldExecuteProbeExactlyOnceWhenMetricsDisabled() {

        AtomicInteger calls = new AtomicInteger();

        String result = InfrastructureProbeMetrics
                .disabled()
                .record(POSTGRES, () -> {

                    calls.incrementAndGet();

                    return "UP";
                });

        assertEquals("UP", result);
        assertEquals(1, calls.get());
        assertEquals(0L, timer("postgres", "up").count());
    }

    private record Fixture(
            InfrastructureHealthService service,
            JdbcTemplate jdbc,
            KafkaHealthIndicator kafka,
            RedisConnectionFactory redis,
            RedisConnection connection
    ) {
    }

    private Fixture fixture(boolean enableMetrics) {

        JdbcTemplate jdbc = mock(JdbcTemplate.class);

        KafkaHealthIndicator kafka =
                mock(KafkaHealthIndicator.class);

        RedisConnectionFactory redis =
                mock(RedisConnectionFactory.class);

        RedisConnection connection =
                mock(RedisConnection.class);

        when(jdbc.queryForObject("SELECT 1", Integer.class))
                .thenReturn(1);

        when(kafka.health())
                .thenReturn(Health.up().build());

        when(redis.getConnection()).thenReturn(connection);
        when(connection.ping()).thenReturn("PONG");

        InfrastructureHealthService service =
                new InfrastructureHealthService(
                        jdbc, kafka, redis
                );

        if (enableMetrics) {

            service.configureMetrics(registry);
        }

        return new Fixture(
                service, jdbc, kafka, redis, connection
        );
    }

    @Test
    void shouldInstrumentAllThreeExistingHealthyProbes() {

        Fixture fixture = fixture(true);

        var response = fixture.service().getHealth();

        assertEquals("UP", response.overallStatus());

        assertEquals("UP", response.postgres());
        assertEquals("UP", response.kafka());
        assertEquals("UP", response.redis());

        assertEquals(1L, timer("postgres", "up").count());
        assertEquals(1L, timer("kafka", "up").count());
        assertEquals(1L, timer("redis", "up").count());

        verify(fixture.jdbc(), times(1))
                .queryForObject("SELECT 1", Integer.class);

        verify(fixture.kafka(), times(1)).health();
        verify(fixture.redis(), times(1)).getConnection();
        verify(fixture.connection(), times(1)).ping();
        verify(fixture.connection(), times(1)).close();
    }

    @Test
    void shouldPreserveDegradedHealthWhenPostgresFails() {

        Fixture fixture = fixture(true);

        when(fixture.jdbc().queryForObject(
                "SELECT 1", Integer.class
        )).thenThrow(new IllegalStateException("Unavailable"));

        var response = fixture.service().getHealth();

        assertEquals("DEGRADED", response.overallStatus());
        assertEquals("DOWN", response.postgres());
        assertEquals("UP", response.kafka());
        assertEquals("UP", response.redis());

        assertEquals(1L, timer("postgres", "not_up").count());
        assertEquals(1L, timer("kafka", "up").count());
        assertEquals(1L, timer("redis", "up").count());
    }

    @Test
    void shouldRecordKafkaAndRedisFailuresIndependently() {

        Fixture fixture = fixture(true);

        when(fixture.kafka().health())
                .thenReturn(Health.down().build());

        when(fixture.connection().ping())
                .thenReturn("INVALID");

        var response = fixture.service().getHealth();

        assertEquals("DEGRADED", response.overallStatus());
        assertEquals("UP", response.postgres());
        assertEquals("DOWN", response.kafka());
        assertEquals("DOWN", response.redis());

        assertEquals(1L, timer("postgres", "up").count());
        assertEquals(1L, timer("kafka", "not_up").count());
        assertEquals(1L, timer("redis", "not_up").count());

        verify(fixture.connection()).close();
    }

    @Test
    void shouldPreserveHealthBehaviorWithoutMeterRegistry() {

        Fixture fixture = fixture(false);

        var response = fixture.service().getHealth();

        assertEquals("UP", response.overallStatus());

        assertEquals(
                0L,
                registry.getMeters().stream()
                        .mapToLong(meter -> ((Timer) meter).count())
                        .sum()
        );

        verify(fixture.jdbc())
                .queryForObject("SELECT 1", Integer.class);

        verify(fixture.kafka()).health();
        verify(fixture.connection()).ping();
    }
}
