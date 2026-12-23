package com.taskmesh.backend.worker.presence;

import com.taskmesh.common.worker.WorkerPresenceSnapshot;

import org.junit.jupiter.api.*;

import org.springframework.dao.DataAccessException;

import org.springframework.data.redis.connection.RedisStandaloneConfiguration;
import org.springframework.data.redis.connection.lettuce.LettuceClientConfiguration;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.data.redis.core.StringRedisTemplate;

import java.time.Duration;

import java.util.*;
import java.util.concurrent.*;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.*;

import static com.taskmesh.backend.worker.presence
        .WorkerPresenceRedisRepository.UpdateResult.*;

class WorkerPresenceRedisIT {

    private static LettuceConnectionFactory factory;

    private static StringRedisTemplate redis;

    private WorkerPresenceRedisPolicy policy;

    private WorkerPresenceRedisRepository repository;

    private UUID instanceId;

    private final Set<String> ownedKeys =
            new HashSet<>();

    @BeforeAll
    static void connect() {

        int port = Integer.getInteger(
                "taskmesh.redis.it.port",
                6383
        );

        var server =
                new RedisStandaloneConfiguration(
                        "127.0.0.1",
                        port
                );

        var client =
                LettuceClientConfiguration.builder()
                        .commandTimeout(
                                Duration.ofSeconds(2)
                        )
                        .shutdownTimeout(
                                Duration.ofMillis(100)
                        )
                        .build();

        factory = new LettuceConnectionFactory(
                server,
                client
        );

        factory.afterPropertiesSet();

        redis = new StringRedisTemplate(factory);

        redis.afterPropertiesSet();

        try (var connection = factory.getConnection()) {

            assertEquals(
                    "PONG",
                    connection.ping()
            );
        }
    }

    @AfterAll
    static void disconnect() {

        if (factory != null) {

            factory.destroy();
        }
    }

    @BeforeEach
    void setup() {

        String namespace =
                "test-presence-"
                + UUID.randomUUID()
                        .toString()
                        .replace("-", "")
                        .substring(0, 12);

        policy = new WorkerPresenceRedisPolicy(
                namespace
        );

        repository =
                new WorkerPresenceRedisRepository(
                        redis,
                        policy
                );

        instanceId = UUID.randomUUID();

        System.out.println(
                "Redis test namespace: " + namespace
        );
    }

    @AfterEach
    void cleanup() {

        if (ownedKeys.isEmpty()) {

            return;
        }

        redis.delete(ownedKeys);

        for (String key : ownedKeys) {

            assertFalse(
                    Boolean.TRUE.equals(
                            redis.hasKey(key)
                    ),
                    "Test key was not removed"
            );
        }

        ownedKeys.clear();
    }

    private WorkerPresenceSnapshot snapshot(
            long sequence,
            int occupied
    ) {

        return snapshot(
                "worker-1",
                instanceId,
                sequence,
                occupied
        );
    }

    private WorkerPresenceSnapshot snapshot(
            String workerId,
            UUID workerInstanceId,
            long sequence,
            int occupied
    ) {

        return new WorkerPresenceSnapshot(
                workerId,
                workerInstanceId,
                sequence,
                8,
                occupied,
                16,
                occupied,
                true
        );
    }

    private WorkerPresenceRedisPolicy.Keys track(
            WorkerPresenceRedisPolicy targetPolicy,
            WorkerPresenceSnapshot snapshot
    ) {

        var keys = targetPolicy.keysFor(snapshot);

        ownedKeys.add(keys.presenceKey());

        ownedKeys.add(keys.watermarkKey());

        return keys;
    }

    private WorkerPresenceRedisPolicy.Keys track(
            WorkerPresenceSnapshot snapshot
    ) {

        return track(policy, snapshot);
    }

    private long ttl(String key) {

        Long remaining = redis.getExpire(
                key,
                TimeUnit.MILLISECONDS
        );

        assertNotNull(remaining);

        return remaining;
    }

    private void expire(
            String key,
            Duration duration
    ) {

        assertTrue(
                Boolean.TRUE.equals(
                        redis.expire(key, duration)
                )
        );
    }

    private Optional<WorkerPresenceSnapshot> find() {

        return repository.find(
                "worker-1",
                instanceId
        );
    }

    private static void awaitCondition(
            BooleanSupplier condition
    ) throws InterruptedException {

        long deadline = System.nanoTime()
                + TimeUnit.SECONDS.toNanos(10);

        while (!condition.getAsBoolean()
                && System.nanoTime() < deadline) {

            Thread.sleep(50);
        }

        assertTrue(
                condition.getAsBoolean(),
                "Redis condition did not become true"
        );
    }

    private static <T> List<T> concurrently(
            List<Callable<T>> operations
    ) throws Exception {

        var executor =
                Executors.newVirtualThreadPerTaskExecutor();

        var ready = new CountDownLatch(
                operations.size()
        );

        var start = new CountDownLatch(1);

        try {

            List<Future<T>> futures =
                    new ArrayList<>();

            for (var operation : operations) {

                futures.add(
                        executor.submit(() -> {

                            ready.countDown();

                            if (!start.await(
                                    5,
                                    TimeUnit.SECONDS
                            )) {

                                throw new IllegalStateException(
                                        "Concurrent Redis test timed out"
                                );
                            }

                            return operation.call();
                        })
                );
            }

            assertTrue(
                    ready.await(
                            5,
                            TimeUnit.SECONDS
                    )
            );

            start.countDown();

            List<T> results = new ArrayList<>();

            for (var future : futures) {

                results.add(
                        future.get(
                                10,
                                TimeUnit.SECONDS
                        )
                );
            }

            return results;

        } finally {

            start.countDown();

            executor.shutdownNow();

            assertTrue(
                    executor.awaitTermination(
                            5,
                            TimeUnit.SECONDS
                    )
            );
        }
    }

    @Test
    void shouldStoreInitialPresenceWithCorrectExpiration() {

        var first = snapshot(1L, 2);

        var keys = track(first);

        assertTrue(find().isEmpty());

        assertEquals(
                ACCEPTED,
                repository.update(first, 10)
        );

        assertEquals(
                first,
                find().orElseThrow()
        );

        long presenceTtl = ttl(
                keys.presenceKey()
        );

        long watermarkTtl = ttl(
                keys.watermarkKey()
        );

        assertTrue(presenceTtl > 20_000);

        assertTrue(presenceTtl <= 30_000);

        assertTrue(watermarkTtl > 82_800_000);

        assertTrue(watermarkTtl <= 86_400_000);

        assertEquals(
                redis.opsForValue()
                        .get(keys.presenceKey()),

                redis.opsForValue()
                        .get(keys.watermarkKey())
        );
    }

    @Test
    void shouldReplaceOlderPresenceAndRefreshBothTtls() {

        var first = snapshot(1L, 2);

        var second = snapshot(2L, 4);

        var keys = track(first);

        assertEquals(
                ACCEPTED,
                repository.update(first, 10)
        );

        expire(
                keys.presenceKey(),
                Duration.ofSeconds(10)
        );

        expire(
                keys.watermarkKey(),
                Duration.ofSeconds(60)
        );

        assertEquals(
                ACCEPTED,
                repository.update(second, 10)
        );

        assertEquals(
                second,
                find().orElseThrow()
        );

        assertTrue(
                ttl(keys.presenceKey()) > 20_000
        );

        assertTrue(
                ttl(keys.watermarkKey()) > 82_800_000
        );
    }

    @Test
    void shouldRejectDuplicatesStaleAndConflictingUpdatesWithoutRefreshingTtls() {

        var accepted = snapshot(10L, 3);

        var keys = track(accepted);

        assertEquals(
                ACCEPTED,
                repository.update(accepted, 10)
        );

        expire(
                keys.presenceKey(),
                Duration.ofSeconds(10)
        );

        expire(
                keys.watermarkKey(),
                Duration.ofSeconds(60)
        );

        assertEquals(
                DUPLICATE,
                repository.update(accepted, 10)
        );

        assertEquals(
                STALE,
                repository.update(
                        snapshot(9L, 1),
                        10
                )
        );

        assertEquals(
                CONFLICT,
                repository.update(
                        snapshot(10L, 7),
                        10
                )
        );

        assertEquals(
                accepted,
                find().orElseThrow()
        );

        long presenceTtl = ttl(
                keys.presenceKey()
        );

        long watermarkTtl = ttl(
                keys.watermarkKey()
        );

        assertTrue(presenceTtl > 0);

        assertTrue(presenceTtl <= 10_000);

        assertTrue(watermarkTtl > 0);

        assertTrue(watermarkTtl <= 60_000);
    }

    @Test
    void shouldExpirePresenceWithoutAllowingOldHeartbeatReplay()
            throws Exception {

        var first = snapshot(10L, 2);

        var keys = track(first);

        // A one-second heartbeat interval
        // produces an actual five-second TTL.

        assertEquals(
                ACCEPTED,
                repository.update(first, 1)
        );

        assertTrue(find().isPresent());

        awaitCondition(
                () -> find().isEmpty()
        );

        assertEquals(
                -2L,
                ttl(keys.presenceKey())
        );

        assertTrue(
                ttl(keys.watermarkKey()) > 0
        );

        assertEquals(
                DUPLICATE,
                repository.update(first, 1)
        );

        assertEquals(
                STALE,
                repository.update(
                        snapshot(9L, 1),
                        1
                )
        );

        assertEquals(
                CONFLICT,
                repository.update(
                        snapshot(10L, 5),
                        1
                )
        );

        assertTrue(find().isEmpty());

        assertEquals(
                ACCEPTED,
                repository.update(
                        snapshot(11L, 4),
                        1
                )
        );

        assertEquals(
                snapshot(11L, 4),
                find().orElseThrow()
        );

        System.out.println(
                "PASS: Expired presence cannot be restored by replay"
        );
    }

    @Test
    void shouldPreserveFullLongSequenceOrdering() {

        long[] sequences = {
                1L,
                9007199254740991L,
                9007199254740992L,
                9007199254740993L,
                Long.MAX_VALUE - 1,
                Long.MAX_VALUE
        };

        track(snapshot(1L, 0));

        for (long sequence : sequences) {

            assertEquals(
                    ACCEPTED,
                    repository.update(
                            snapshot(sequence, 0),
                            10
                    )
            );
        }

        assertEquals(
                Long.MAX_VALUE,
                find().orElseThrow()
                        .heartbeatSequence()
        );

        assertEquals(
                STALE,
                repository.update(
                        snapshot(Long.MAX_VALUE - 1, 0),
                        10
                )
        );

        assertEquals(
                DUPLICATE,
                repository.update(
                        snapshot(Long.MAX_VALUE, 0),
                        10
                )
        );
    }

    @Test
    void shouldRetainHighestSequenceUnderConcurrentUpdates()
            throws Exception {

        track(snapshot(1L, 0));

        List<Long> sequences =
                new ArrayList<>();

        for (long sequence = 1; sequence <= 32; sequence++) {

            sequences.add(sequence);
        }

        Collections.shuffle(
                sequences,
                new Random(42)
        );

        List<Callable<
                WorkerPresenceRedisRepository.UpdateResult
        >> operations = new ArrayList<>();

        for (long sequence : sequences) {

            operations.add(() ->
                    repository.update(
                            snapshot(
                                    sequence,
                                    (int) (sequence % 8)
                            ),
                            10
                    )
            );
        }

        var outcomes = concurrently(operations);

        assertEquals(32, outcomes.size());

        assertTrue(
                outcomes.stream()
                        .allMatch(result ->
                                result == ACCEPTED
                                || result == STALE
                        )
        );

        assertTrue(outcomes.contains(ACCEPTED));

        assertEquals(
                snapshot(32L, 0),
                find().orElseThrow()
        );

        System.out.println(
                "PASS: Highest sequence retained across 32 concurrent updates"
        );
    }

    @Test
    void shouldAcceptExactlyOneOfEightConcurrentIdenticalHeartbeats()
            throws Exception {

        var first = snapshot(1L, 2);

        track(first);

        List<Callable<
                WorkerPresenceRedisRepository.UpdateResult
        >> operations = new ArrayList<>();

        for (int i = 0; i < 8; i++) {

            operations.add(() ->
                    repository.update(first, 10)
            );
        }

        var outcomes = concurrently(operations);

        assertEquals(
                1L,
                outcomes.stream()
                        .filter(result ->
                                result == ACCEPTED
                        )
                        .count()
        );

        assertEquals(
                7L,
                outcomes.stream()
                        .filter(result ->
                                result == DUPLICATE
                        )
                        .count()
        );

        assertEquals(
                first,
                find().orElseThrow()
        );
    }

    @Test
    void shouldRejectConcurrentConflictingHeartbeatPayloads()
            throws Exception {

        var first = snapshot(1L, 2);

        var second = snapshot(1L, 6);

        track(first);

        var outcomes = concurrently(
                List.<Callable<
                        WorkerPresenceRedisRepository.UpdateResult
                >>of(
                        () -> repository.update(first, 10),
                        () -> repository.update(second, 10)
                )
        );

        assertEquals(
                1L,
                outcomes.stream()
                        .filter(result ->
                                result == ACCEPTED
                        )
                        .count()
        );

        assertEquals(
                1L,
                outcomes.stream()
                        .filter(result ->
                                result == CONFLICT
                        )
                        .count()
        );

        var winner = outcomes.getFirst() == ACCEPTED
                ? first
                : second;

        assertEquals(
                winner,
                find().orElseThrow()
        );
    }

    @Test
    void shouldIsolateWorkersIncarnationsAndNamespaces() {

        var first = snapshot(50L, 2);

        var second = snapshot(
                "worker-2",
                instanceId,
                1L,
                3
        );

        var replacement = snapshot(
                "worker-1",
                UUID.randomUUID(),
                1L,
                4
        );

        var otherNamespace =
                new WorkerPresenceRedisPolicy(
                        policy.namespace() + "-b"
                );

        var otherRepository =
                new WorkerPresenceRedisRepository(
                        redis,
                        otherNamespace
                );

        track(first);

        track(second);

        track(replacement);

        var isolated = snapshot(1L, 7);

        track(otherNamespace, isolated);

        assertEquals(
                ACCEPTED,
                repository.update(first, 10)
        );

        assertEquals(
                ACCEPTED,
                repository.update(second, 10)
        );

        assertEquals(
                ACCEPTED,
                repository.update(replacement, 10)
        );

        assertEquals(
                ACCEPTED,
                otherRepository.update(isolated, 10)
        );

        assertEquals(
                first,
                find().orElseThrow()
        );

        assertEquals(
                second,
                repository.find(
                        second.workerId(),
                        second.workerInstanceId()
                ).orElseThrow()
        );

        assertEquals(
                replacement,
                repository.find(
                        replacement.workerId(),
                        replacement.workerInstanceId()
                ).orElseThrow()
        );

        assertEquals(
                isolated,
                otherRepository.find(
                        isolated.workerId(),
                        isolated.workerInstanceId()
                ).orElseThrow()
        );

        assertEquals(8, ownedKeys.size());
    }

    @Test
    void shouldFailClosedWhenWatermarkIsMissing() {

        var first = snapshot(1L, 2);

        var keys = track(first);

        assertEquals(
                ACCEPTED,
                repository.update(first, 10)
        );

        redis.delete(keys.watermarkKey());

        assertThrows(
                DataAccessException.class,
                this::find
        );

        assertThrows(
                IllegalStateException.class,
                () -> repository.update(
                        snapshot(2L, 3),
                        10
                )
        );
    }

    @Test
    void shouldFailClosedWhenSnapshotAndWatermarkDisagree() {

        var first = snapshot(1L, 2);

        var keys = track(first);

        assertEquals(
                ACCEPTED,
                repository.update(first, 10)
        );

        redis.opsForValue().set(
                keys.watermarkKey(),
                WorkerPresenceRedisCodec.encode(
                        snapshot(2L, 4)
                ),
                Duration.ofHours(24)
        );

        assertThrows(
                DataAccessException.class,
                this::find
        );

        assertThrows(
                IllegalStateException.class,
                () -> repository.update(
                        snapshot(3L, 5),
                        10
                )
        );
    }

    @Test
    void shouldRejectPresenceOrWatermarkWithoutExpiration() {

        var first = snapshot(1L, 2);

        var keys = track(first);

        assertEquals(
                ACCEPTED,
                repository.update(first, 10)
        );

        String value =
                WorkerPresenceRedisCodec.encode(first);

        // SET without an expiration intentionally
        // removes the existing snapshot TTL.

        redis.opsForValue().set(
                keys.presenceKey(),
                value
        );

        assertEquals(
                -1L,
                ttl(keys.presenceKey())
        );

        assertThrows(
                DataAccessException.class,
                this::find
        );

        assertThrows(
                IllegalStateException.class,
                () -> repository.update(
                        snapshot(2L, 3),
                        10
                )
        );

        expire(
                keys.presenceKey(),
                Duration.ofSeconds(30)
        );

        redis.opsForValue().set(
                keys.watermarkKey(),
                value
        );

        assertEquals(
                -1L,
                ttl(keys.watermarkKey())
        );

        assertThrows(
                DataAccessException.class,
                this::find
        );

        assertThrows(
                IllegalStateException.class,
                () -> repository.update(
                        snapshot(2L, 3),
                        10
                )
        );
    }

    @Test
    void shouldDemonstrateBoundedWatermarkReplayProtection()
            throws Exception {

        var first = snapshot(1L, 2);

        var keys = track(first);

        assertEquals(
                ACCEPTED,
                repository.update(first, 10)
        );

        // Simulate the snapshot and watermark
        // reaching the end of their retention windows.

        redis.delete(keys.presenceKey());

        expire(
                keys.watermarkKey(),
                Duration.ofMillis(200)
        );

        awaitCondition(
                () -> !Boolean.TRUE.equals(
                        redis.hasKey(keys.watermarkKey())
                )
        );

        assertTrue(find().isEmpty());

        // Once both keys have expired, Redis alone
        // cannot distinguish replay from a new heartbeat.
        // PostgreSQL incarnation validation is required.

        assertEquals(
                ACCEPTED,
                repository.update(first, 10)
        );

        assertEquals(
                first,
                find().orElseThrow()
        );
    }
}
