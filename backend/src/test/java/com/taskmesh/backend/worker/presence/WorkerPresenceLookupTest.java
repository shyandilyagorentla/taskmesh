package com.taskmesh.backend.worker.presence;

import com.taskmesh.common.worker.WorkerPresenceSnapshot;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.dao.QueryTimeoutException;

import java.util.Optional;
import java.util.UUID;

import static com.taskmesh.backend.worker.presence
        .WorkerPresenceLookup.Status.*;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class WorkerPresenceLookupTest {

    private static final String WORKER_ID =
            "lookup-worker";

    private static final UUID INSTANCE_ID =
            UUID.fromString(
                    "11111111-2222-4333-8444-555555555555"
            );

    private WorkerPresenceRedisRepository repository;

    @BeforeEach
    void initialize() {

        repository = mock(
                WorkerPresenceRedisRepository.class
        );
    }

    private WorkerPresenceSnapshot snapshot() {

        return new WorkerPresenceSnapshot(
                WORKER_ID,
                INSTANCE_ID,
                1L,
                4,
                0,
                16,
                0,
                true
        );
    }

    private WorkerPresenceLookup.Observation observe() {

        return WorkerPresenceLookup.observe(
                repository,
                WORKER_ID,
                INSTANCE_ID
        );
    }

    private void assertEmpty(
            WorkerPresenceLookup.Status expected,
            boolean failed,
            WorkerPresenceLookup.Observation observation
    ) {

        assertEquals(
                expected,
                observation.status()
        );

        assertFalse(observation.present());

        assertEquals(
                failed,
                observation.failed()
        );

        assertTrue(observation.snapshot().isEmpty());
    }

    @Test
    void shouldClassifyPresentSnapshot() {

        var snapshot = snapshot();

        when(repository.find(WORKER_ID, INSTANCE_ID))
                .thenReturn(Optional.of(snapshot));

        var observation = observe();

        assertEquals(PRESENT, observation.status());

        assertTrue(observation.present());

        assertFalse(observation.failed());

        assertEquals(
                snapshot,
                observation.snapshot().orElseThrow()
        );
    }

    @Test
    void shouldClassifyMissingPresence() {

        when(repository.find(WORKER_ID, INSTANCE_ID))
                .thenReturn(Optional.empty());

        assertEmpty(
                MISSING,
                false,
                observe()
        );
    }

    @Test
    void shouldClassifyRedisConnectionFailure() {

        when(repository.find(WORKER_ID, INSTANCE_ID))
                .thenThrow(
                        new DataAccessResourceFailureException(
                                "Redis unavailable"
                        )
                );

        assertEmpty(
                LOOKUP_FAILED,
                true,
                observe()
        );
    }

    @Test
    void shouldClassifyRedisTimeout() {

        when(repository.find(WORKER_ID, INSTANCE_ID))
                .thenThrow(
                        new QueryTimeoutException(
                                "Redis command timed out"
                        )
                );

        assertEmpty(
                LOOKUP_FAILED,
                true,
                observe()
        );
    }

    @Test
    void shouldClassifyInconsistentPresence() {

        when(repository.find(WORKER_ID, INSTANCE_ID))
                .thenThrow(
                        new IllegalStateException(
                                "Inconsistent presence"
                        )
                );

        assertEmpty(
                INVALID_PRESENCE,
                true,
                observe()
        );
    }

    @Test
    void shouldClassifyMalformedPresence() {

        when(repository.find(WORKER_ID, INSTANCE_ID))
                .thenThrow(
                        new IllegalArgumentException(
                                "Malformed presence"
                        )
                );

        assertEmpty(
                INVALID_PRESENCE,
                true,
                observe()
        );
    }

    @Test
    void shouldRecoverWithoutCachingPreviousFailure() {

        when(repository.find(WORKER_ID, INSTANCE_ID))
                .thenThrow(
                        new DataAccessResourceFailureException(
                                "Redis unavailable"
                        )
                )
                .thenReturn(Optional.empty())
                .thenReturn(Optional.of(snapshot()));

        assertEmpty(
                LOOKUP_FAILED,
                true,
                observe()
        );

        assertEmpty(
                MISSING,
                false,
                observe()
        );

        var recovered = observe();

        assertTrue(recovered.present());

        assertFalse(recovered.failed());

        assertEquals(
                snapshot(),
                recovered.snapshot().orElseThrow()
        );

        verify(repository, times(3)).find(
                WORKER_ID,
                INSTANCE_ID
        );
    }

    @Test
    void shouldRejectInvalidLookupArguments() {

        assertThrows(
                NullPointerException.class,
                () -> WorkerPresenceLookup.observe(
                        null,
                        WORKER_ID,
                        INSTANCE_ID
                )
        );

        assertThrows(
                NullPointerException.class,
                () -> WorkerPresenceLookup.observe(
                        repository,
                        null,
                        INSTANCE_ID
                )
        );

        assertThrows(
                NullPointerException.class,
                () -> WorkerPresenceLookup.observe(
                        repository,
                        WORKER_ID,
                        null
                )
        );

        assertThrows(
                IllegalArgumentException.class,
                () -> WorkerPresenceLookup.observe(
                        repository,
                        " ",
                        INSTANCE_ID
                )
        );

        verifyNoInteractions(repository);
    }

    @Test
    void shouldRejectInconsistentObservationContracts() {

        assertThrows(
                IllegalArgumentException.class,
                () -> new WorkerPresenceLookup.Observation(
                        PRESENT,
                        Optional.empty()
                )
        );

        for (var status : new WorkerPresenceLookup.Status[]{
                MISSING,
                LOOKUP_FAILED,
                INVALID_PRESENCE
        }) {

            assertThrows(
                    IllegalArgumentException.class,
                    () -> new WorkerPresenceLookup.Observation(
                            status,
                            Optional.of(snapshot())
                    )
            );
        }
    }

    @Test
    void shouldNotSwallowUnexpectedProgrammingErrors() {

        when(repository.find(WORKER_ID, INSTANCE_ID))
                .thenThrow(
                        new UnsupportedOperationException(
                                "Unexpected implementation error"
                        )
                );

        assertThrows(
                UnsupportedOperationException.class,
                this::observe
        );
    }
}
