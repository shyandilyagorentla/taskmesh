package com.taskmesh.backend.worker.presence;

import com.taskmesh.common.worker.WorkerPresenceSnapshot;

import org.junit.jupiter.api.Test;
import org.springframework.data.redis.core.StringRedisTemplate;

import java.util.List;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

import static com.taskmesh.backend.worker.presence
        .WorkerPresenceRedisRepository.UpdateResult.*;

class WorkerPresenceRedisRepositoryTest {

    private static final UUID INSTANCE_ID =
            UUID.fromString(
                    "7c92b133-6a75-4b41-8e63-74632c631760"
            );

    private final StringRedisTemplate redis =
            mock(StringRedisTemplate.class);

    private final WorkerPresenceRedisPolicy policy =
            new WorkerPresenceRedisPolicy("test");

    private final WorkerPresenceRedisRepository repository =
            new WorkerPresenceRedisRepository(
                    redis,
                    policy
            );

    private WorkerPresenceSnapshot snapshot(long sequence) {

        return new WorkerPresenceSnapshot(
                "worker-1",
                INSTANCE_ID,
                sequence,
                8,
                3,
                16,
                6,
                true
        );
    }

    private List<String> keys() {

        var keys = policy.keysFor(
                "worker-1",
                INSTANCE_ID
        );

        return List.of(
                keys.presenceKey(),
                keys.watermarkKey()
        );
    }

    private void stubUpdate(
            WorkerPresenceSnapshot snapshot,
            Long result
    ) {

        when(redis.execute(
                WorkerPresenceRedisRepository.UPDATE_SCRIPT,
                keys(),
                WorkerPresenceRedisCodec.encode(snapshot),
                "30000",
                "86400000"
        )).thenReturn(result);
    }

    @Test
    void shouldEncodeAndDecodeCanonicalSnapshot() {

        var original = snapshot(42L);

        String encoded =
                WorkerPresenceRedisCodec.encode(original);

        assertEquals(
                "0000000000000000042|worker-1|"
                        + INSTANCE_ID
                        + "|8|3|16|6|1",
                encoded
        );

        assertEquals(
                original,
                WorkerPresenceRedisCodec.decode(encoded)
        );
    }

    @Test
    void shouldPreserveFullLongSequencePrecision() {

        long[] sequences = {
                1L,
                2L,
                9L,
                10L,
                9007199254740991L,
                9007199254740992L,
                9007199254740993L,
                Long.MAX_VALUE - 1,
                Long.MAX_VALUE
        };

        String previous = "";

        for (long sequence : sequences) {

            var original = snapshot(sequence);

            String encoded =
                    WorkerPresenceRedisCodec.encode(original);

            String current = encoded.substring(0, 19);

            assertTrue(
                    current.compareTo(previous) > 0
            );

            assertEquals(
                    original,
                    WorkerPresenceRedisCodec.decode(encoded)
            );

            previous = current;
        }

        assertEquals(
                "9223372036854775807",
                previous
        );
    }

    @Test
    void shouldPreserveClosedAdmissionState() {

        var original = new WorkerPresenceSnapshot(
                "worker-1",
                INSTANCE_ID,
                5L,
                4,
                0,
                8,
                0,
                false
        );

        var decoded =
                WorkerPresenceRedisCodec.decode(
                        WorkerPresenceRedisCodec.encode(original)
                );

        assertEquals(original, decoded);

        assertFalse(decoded.acceptingWork());

        assertEquals(
                0,
                decoded.availableExecutionSlots()
        );
    }

    @Test
    void shouldRejectMalformedAndNoncanonicalSnapshots() {

        String valid =
                WorkerPresenceRedisCodec.encode(snapshot(1L));

        List<String> invalid = List.of(
                "",
                "invalid",
                valid + "|extra",
                valid.substring(1),
                valid.replace("|8|", "|08|"),
                valid.replace("|8|", "|65|"),
                valid.replace("|worker-1|", "|worker:1|"),
                "0000000000000000000" + valid.substring(19),
                "9223372036854775808" + valid.substring(19),
                valid.substring(0, valid.length() - 1) + "2",
                "a".repeat(257)
        );

        for (String value : invalid) {

            assertThrows(
                    IllegalArgumentException.class,
                    () -> WorkerPresenceRedisCodec.decode(value)
            );
        }
    }

    @Test
    void shouldSubmitCanonicalPayloadAndRegisteredTtl() {

        var snapshot = snapshot(1L);

        stubUpdate(snapshot, 1L);

        assertEquals(
                ACCEPTED,
                repository.update(snapshot, 10)
        );

        verify(redis).execute(
                WorkerPresenceRedisRepository.UPDATE_SCRIPT,
                keys(),
                WorkerPresenceRedisCodec.encode(snapshot),
                "30000",
                "86400000"
        );

        verifyNoMoreInteractions(redis);
    }

    @Test
    void shouldMapAllExpectedRedisUpdateResults() {

        var snapshot = snapshot(42L);

        stubUpdate(snapshot, 0L);

        assertEquals(
                DUPLICATE,
                repository.update(snapshot, 10)
        );

        stubUpdate(snapshot, -1L);

        assertEquals(
                STALE,
                repository.update(snapshot, 10)
        );

        stubUpdate(snapshot, -2L);

        assertEquals(
                CONFLICT,
                repository.update(snapshot, 10)
        );
    }

    @Test
    void shouldFailClosedForInconsistentOrUnknownResults() {

        var snapshot = snapshot(1L);

        for (Long invalid : new Long[]{
                null,
                -3L,
                2L,
                Long.MAX_VALUE
        }) {

            stubUpdate(snapshot, invalid);

            assertThrows(
                    IllegalStateException.class,
                    () -> repository.update(snapshot, 10)
            );
        }
    }

    @Test
    void shouldRejectInvalidTtlWithoutAccessingRedis() {

        assertThrows(
                IllegalArgumentException.class,
                () -> repository.update(snapshot(1L), 0)
        );

        assertThrows(
                IllegalArgumentException.class,
                () -> repository.update(snapshot(1L), 301)
        );

        verifyNoInteractions(redis);
    }

    @Test
    void shouldReadExistingOrMissingPresence() {

        when(redis.execute(
                WorkerPresenceRedisRepository.READ_SCRIPT,
                keys()
        )).thenReturn(null);

        assertTrue(
                repository.find(
                        "worker-1",
                        INSTANCE_ID
                ).isEmpty()
        );

        var snapshot = snapshot(Long.MAX_VALUE);

        when(redis.execute(
                WorkerPresenceRedisRepository.READ_SCRIPT,
                keys()
        )).thenReturn(
                WorkerPresenceRedisCodec.encode(snapshot)
        );

        assertEquals(
                snapshot,
                repository.find(
                        "worker-1",
                        INSTANCE_ID
                ).orElseThrow()
        );
    }

    @Test
    void shouldRejectCorruptOrForeignStoredPresence() {

        when(redis.execute(
                WorkerPresenceRedisRepository.READ_SCRIPT,
                keys()
        )).thenReturn("corrupt");

        assertThrows(
                IllegalArgumentException.class,
                () -> repository.find(
                        "worker-1",
                        INSTANCE_ID
                )
        );

        var foreign = new WorkerPresenceSnapshot(
                "worker-2",
                INSTANCE_ID,
                1L,
                4,
                0,
                8,
                0,
                true
        );

        when(redis.execute(
                WorkerPresenceRedisRepository.READ_SCRIPT,
                keys()
        )).thenReturn(
                WorkerPresenceRedisCodec.encode(foreign)
        );

        assertThrows(
                IllegalStateException.class,
                () -> repository.find(
                        "worker-1",
                        INSTANCE_ID
                )
        );
    }
}
