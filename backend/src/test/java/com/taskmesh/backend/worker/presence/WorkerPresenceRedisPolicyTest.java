package com.taskmesh.backend.worker.presence;

import com.taskmesh.common.worker.WorkerPresenceSnapshot;

import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

class WorkerPresenceRedisPolicyTest {

    private static final UUID INSTANCE_ID =
            UUID.fromString(
                    "7c92b133-6a75-4b41-8e63-74632c631760"
            );

    private final WorkerPresenceRedisPolicy policy =
            new WorkerPresenceRedisPolicy("dev");

    @Test
    void shouldGenerateDeterministicVersionedKeys() {

        var keys = policy.keysFor(
                "worker-1",
                INSTANCE_ID
        );

        String prefix =
                "taskmesh:dev:presence:v1:"
                        + "{dev:worker-1}:"
                        + INSTANCE_ID;

        assertEquals(
                prefix + ":snapshot",
                keys.presenceKey()
        );

        assertEquals(
                prefix + ":watermark",
                keys.watermarkKey()
        );

        assertEquals(
                keys,
                policy.keysFor(
                        "worker-1",
                        INSTANCE_ID
                )
        );

        assertEquals("dev", policy.namespace());
    }

    @Test
    void shouldGenerateKeysFromPresenceSnapshot() {

        var snapshot = new WorkerPresenceSnapshot(
                "worker-1",
                INSTANCE_ID,
                1L,
                4,
                1,
                8,
                2,
                true
        );

        assertEquals(
                policy.keysFor(
                        "worker-1",
                        INSTANCE_ID
                ),
                policy.keysFor(snapshot)
        );

        assertThrows(
                NullPointerException.class,
                () -> policy.keysFor(null)
        );
    }

    @Test
    void shouldUseSameClusterHashTagForRelatedKeys() {

        var keys = policy.keysFor(
                "worker-1",
                INSTANCE_ID
        );

        assertEquals(
                "dev:worker-1",
                hashTag(keys.presenceKey())
        );

        assertEquals(
                hashTag(keys.presenceKey()),
                hashTag(keys.watermarkKey())
        );

        assertNotEquals(
                keys.presenceKey(),
                keys.watermarkKey()
        );
    }

    @Test
    void shouldIsolateRedisNamespaces() {

        var development = policy.keysFor(
                "worker-1",
                INSTANCE_ID
        );

        var testing =
                new WorkerPresenceRedisPolicy("test")
                        .keysFor(
                                "worker-1",
                                INSTANCE_ID
                        );

        assertNotEquals(
                development.presenceKey(),
                testing.presenceKey()
        );

        assertNotEquals(
                development.watermarkKey(),
                testing.watermarkKey()
        );

        assertNotEquals(
                hashTag(development.presenceKey()),
                hashTag(testing.presenceKey())
        );
    }

    @Test
    void shouldIsolateDifferentLogicalWorkers() {

        var first = policy.keysFor(
                "worker-1",
                INSTANCE_ID
        );

        var second = policy.keysFor(
                "worker-2",
                INSTANCE_ID
        );

        assertNotEquals(
                first.presenceKey(),
                second.presenceKey()
        );

        assertNotEquals(
                first.watermarkKey(),
                second.watermarkKey()
        );

        assertNotEquals(
                hashTag(first.presenceKey()),
                hashTag(second.presenceKey())
        );
    }

    @Test
    void shouldIsolateDifferentWorkerIncarnations() {

        var first = policy.keysFor(
                "worker-1",
                INSTANCE_ID
        );

        var replacement = policy.keysFor(
                "worker-1",
                UUID.randomUUID()
        );

        assertNotEquals(
                first.presenceKey(),
                replacement.presenceKey()
        );

        assertNotEquals(
                first.watermarkKey(),
                replacement.watermarkKey()
        );

        assertEquals(
                hashTag(first.presenceKey()),
                hashTag(replacement.presenceKey())
        );
    }

    @Test
    void shouldRejectInvalidNamespaces() {

        for (String invalid : new String[]{
                "",
                "Dev",
                "-dev",
                "dev:test",
                "dev{test}",
                "dev test",
                "dev/test",
                "a".repeat(33)
        }) {

            assertThrows(
                    IllegalArgumentException.class,

                    () -> new WorkerPresenceRedisPolicy(
                            invalid
                    )
            );
        }

        assertThrows(
                NullPointerException.class,

                () -> new WorkerPresenceRedisPolicy(
                        null
                )
        );

        assertDoesNotThrow(
                () -> new WorkerPresenceRedisPolicy(
                        "a".repeat(32)
                )
        );
    }

    @Test
    void shouldRejectInvalidWorkerIdentities() {

        for (String invalid : new String[]{
                "",
                "-worker",
                "worker:1",
                "worker{1}",
                "worker/1",
                "worker 1",
                "a".repeat(101)
        }) {

            assertThrows(
                    IllegalArgumentException.class,

                    () -> policy.keysFor(
                            invalid,
                            INSTANCE_ID
                    )
            );
        }

        assertThrows(
                IllegalArgumentException.class,

                () -> policy.keysFor(
                        "worker-1",
                        new UUID(0L, 0L)
                )
        );

        assertThrows(
                NullPointerException.class,

                () -> policy.keysFor(
                        null,
                        INSTANCE_ID
                )
        );

        assertThrows(
                NullPointerException.class,

                () -> policy.keysFor(
                        "worker-1",
                        null
                )
        );

        assertDoesNotThrow(
                () -> policy.keysFor(
                        "worker-A.1_test",
                        INSTANCE_ID
                )
        );
    }

    @Test
    void shouldCalculateBoundedHeartbeatTtl() {

        int[][] examples = {
                {1, 5},
                {2, 6},
                {5, 15},
                {10, 30},
                {30, 90},
                {60, 180},
                {300, 900}
        };

        for (int[] example : examples) {

            assertEquals(
                    Duration.ofSeconds(example[1]),
                    policy.presenceTtl(example[0])
            );
        }

        for (int invalid : new int[]{
                Integer.MIN_VALUE,
                -1,
                0,
                301,
                Integer.MAX_VALUE
        }) {

            assertThrows(
                    IllegalArgumentException.class,

                    () -> policy.presenceTtl(invalid)
            );
        }
    }

    @Test
    void shouldRetainWatermarkLongerThanPresence() {

        assertEquals(
                Duration.ofHours(24),
                policy.watermarkTtl()
        );

        assertEquals(
                Duration.ofSeconds(86400),
                policy.watermarkTtl()
        );

        for (int interval = 1; interval <= 300; interval++) {

            var ttl = policy.presenceTtl(interval);

            assertTrue(
                    ttl.compareTo(
                            WorkerPresenceRedisPolicy
                                    .MIN_PRESENCE_TTL
                    ) >= 0
            );

            assertTrue(
                    ttl.compareTo(
                            WorkerPresenceRedisPolicy
                                    .MAX_PRESENCE_TTL
                    ) <= 0
            );

            assertTrue(
                    policy.watermarkTtl()
                            .compareTo(ttl) > 0
            );
        }
    }

    private static String hashTag(String key) {

        int start = key.indexOf('{');

        int end = key.indexOf('}', start + 1);

        assertTrue(start >= 0);

        assertTrue(end > start);

        return key.substring(start + 1, end);
    }
}
