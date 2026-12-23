package com.taskmesh.worker.registration;

import com.taskmesh.common.domain.JobType;
import com.taskmesh.common.domain.WorkerStatus;

import com.taskmesh.worker.config.WorkerProperties;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import org.mockito.ArgumentCaptor;

import java.time.Instant;
import java.util.HashSet;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class WorkerStartupRegistrationTest {

    private static final String SECRET =
            "a".repeat(64);

    private WorkerProperties properties;

    private WorkerRegistrationClient client;

    private WorkerStartupRegistration startup;

    @BeforeEach
    void initialize() {

        properties = new WorkerProperties(
                "worker-test",
                "Test Worker",
                2,
                10
        );

        client = mock(
                WorkerRegistrationClient.class
        );

        startup = new WorkerStartupRegistration(
                properties,
                client,
                SECRET,
                "localhost",
                "0.0.1-SNAPSHOT"
        );
    }

    private WorkerRegistrationClient.RegistrationResponse
    response(
            WorkerRegistrationClient.RegistrationRequest request
    ) {

        return new WorkerRegistrationClient
                .RegistrationResponse(
                        1L,
                        request.workerId(),
                        request.instanceId(),
                        request.workerName(),
                        WorkerStatus.REGISTERING,
                        request.maxConcurrentJobs(),
                        0,
                        request.heartbeatIntervalSeconds(),
                        request.supportedJobTypes(),
                        Instant.now().toString()
                );
    }

    private void stubSuccessfulRegistration() {

        when(client.register(
                any(),
                eq(SECRET)
        )).thenAnswer(invocation ->
                response(invocation.getArgument(0))
        );
    }

    @Test
    void shouldRegisterWorkerDuringApplicationStartup() {

        stubSuccessfulRegistration();

        assertFalse(startup.isRegistered());
        assertTrue(startup.registration().isEmpty());

        verifyNoInteractions(client);

        startup.run(null);

        var captured = ArgumentCaptor.forClass(
                WorkerRegistrationClient
                        .RegistrationRequest.class
        );

        verify(client).register(
                captured.capture(),
                eq(SECRET)
        );

        var request = captured.getValue();

        assertEquals("worker-test", request.workerId());
        assertEquals("Test Worker", request.workerName());
        assertEquals(startup.instanceId(), request.instanceId());
        assertEquals("localhost", request.hostname());
        assertEquals("0.0.1-SNAPSHOT", request.softwareVersion());
        assertEquals(2, request.maxConcurrentJobs());
        assertEquals(10, request.heartbeatIntervalSeconds());

        assertEquals(
                new HashSet<>(List.of(JobType.values())),
                new HashSet<>(request.supportedJobTypes())
        );

        assertTrue(startup.isRegistered());

        assertEquals(
                WorkerStatus.REGISTERING,
                startup.registration()
                        .orElseThrow()
                        .status()
        );
    }

    @Test
    void shouldNotRegisterAgainAfterSuccessfulStartup() {

        stubSuccessfulRegistration();

        startup.run(null);

        var original = startup.registration()
                .orElseThrow();

        startup.run(null);
        startup.run(null);

        assertSame(
                original,
                startup.registration().orElseThrow()
        );

        verify(client, times(1)).register(
                any(),
                eq(SECRET)
        );
    }

    @Test
    void shouldPropagateRegistrationFailureAndPreserveInstanceId() {

        var failure =
                new WorkerRegistrationClient.RegistrationException(
                        "Controlled registration failure"
                );

        when(client.register(
                any(),
                eq(SECRET)
        ))
        .thenThrow(failure)
        .thenAnswer(invocation ->
                response(invocation.getArgument(0))
        );

        var instanceId = startup.instanceId();

        assertSame(
                failure,
                assertThrows(
                        WorkerRegistrationClient.RegistrationException.class,
                        () -> startup.run(null)
                )
        );

        assertFalse(startup.isRegistered());
        assertTrue(startup.registration().isEmpty());

        // Explicit retry on the same runtime object.
        startup.run(null);

        var captured = ArgumentCaptor.forClass(
                WorkerRegistrationClient
                        .RegistrationRequest.class
        );

        verify(client, times(2)).register(
                captured.capture(),
                eq(SECRET)
        );

        for (var request : captured.getAllValues()) {

            assertEquals(
                    instanceId,
                    request.instanceId()
            );
        }

        assertTrue(startup.isRegistered());
    }

    @Test
    void shouldGenerateIndependentProcessInstanceIdentities() {

        var second = new WorkerStartupRegistration(
                properties,
                client,
                SECRET,
                "localhost",
                "0.0.1-SNAPSHOT"
        );

        assertNotEquals(
                startup.instanceId(),
                second.instanceId()
        );

        assertFalse(startup.isRegistered());
        assertFalse(second.isRegistered());

        verifyNoInteractions(client);
    }

    @Test
    void shouldRejectMissingOrInvalidCredentialsBeforeRegistration() {

        for (String invalid : List.of(
                "",
                "invalid",
                "short"
        )) {

            assertThrows(
                    IllegalArgumentException.class,
                    () -> new WorkerStartupRegistration(
                            properties,
                            client,
                            invalid,
                            null,
                            "0.0.1-SNAPSHOT"
                    )
            );
        }

        verifyNoInteractions(client);
    }

    @Test
    void shouldUseExplicitReplacementDuringStartup() {

        var previous = java.util.UUID.randomUUID();

        var replacement = new WorkerStartupRegistration(
                properties,
                client,
                SECRET,
                "localhost",
                "0.0.1-SNAPSHOT",
                previous
        );

        when(client.replace(
                any(),
                eq(SECRET),
                eq(previous)
        )).thenAnswer(invocation ->
                response(invocation.getArgument(0))
        );

        replacement.run(null);
        replacement.run(null);

        assertTrue(replacement.isRegistered());

        assertNotEquals(
                previous,
                replacement.instanceId()
        );

        verify(client, times(1)).replace(
                eq(replacement.request()),
                eq(SECRET),
                eq(previous)
        );

        verify(client, never()).register(
                any(),
                anyString()
        );
    }
}
