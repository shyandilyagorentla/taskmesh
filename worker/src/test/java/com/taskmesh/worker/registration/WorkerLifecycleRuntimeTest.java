package com.taskmesh.worker.registration;

import com.taskmesh.common.domain.WorkerStatus;
import com.taskmesh.worker.config.WorkerProperties;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Instant;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class WorkerLifecycleRuntimeTest {

    private static final String SECRET =
            "a".repeat(64);

    private WorkerRegistrationClient client;

    private WorkerStartupRegistration startup;

    private WorkerLifecycleRuntime runtime;

    @BeforeEach
    void initialize() {

        client = mock(WorkerRegistrationClient.class);

        startup = new WorkerStartupRegistration(
                new WorkerProperties(
                        "worker-test",
                        "Test Worker",
                        2,
                        10
                ),
                client,
                SECRET,
                "localhost",
                "0.0.1-SNAPSHOT"
        );

        runtime = new WorkerLifecycleRuntime(
                startup,
                client,
                SECRET
        );

        when(client.register(any(), eq(SECRET)))
                .thenAnswer(invocation ->
                        response(WorkerStatus.REGISTERING)
                );

        when(client.ready(any(), eq(SECRET)))
                .thenAnswer(invocation ->
                        response(WorkerStatus.ONLINE)
                );

        when(client.offline(any(), eq(SECRET)))
                .thenAnswer(invocation ->
                        response(WorkerStatus.OFFLINE)
                );
    }

    private WorkerRegistrationClient.RegistrationResponse
    response(WorkerStatus status) {

        var request = startup.request();

        return new WorkerRegistrationClient.RegistrationResponse(
                1L,
                request.workerId(),
                request.instanceId(),
                request.workerName(),
                status,
                request.maxConcurrentJobs(),
                0,
                request.heartbeatIntervalSeconds(),
                request.supportedJobTypes(),
                Instant.now().toString()
        );
    }


    @Test
    void shouldRetryDrainedOfflineUntilBackendAcknowledges() {

        startup.run(null);

        runtime.run(null);

        doThrow(
                new WorkerRegistrationClient
                        .RegistrationException(
                                "Controlled retirement rejection"
                        )
        ).doAnswer(
                invocation -> response(
                        WorkerStatus.OFFLINE
                )
        ).when(client).offline(
                any(),
                eq(SECRET)
        );

        assertFalse(
                runtime.tryReportDrainedOffline()
        );

        assertTrue(runtime.isOnline());

        assertFalse(runtime.isOfflineReported());

        assertTrue(
                runtime.tryReportDrainedOffline()
        );

        assertFalse(runtime.isOnline());

        assertTrue(runtime.isOfflineReported());

        assertTrue(
                runtime.tryReportDrainedOffline()
        );

        assertThrows(
                IllegalStateException.class,
                () -> runtime.run(null)
        );

        runtime.destroy();

        verify(client, times(2)).offline(
                startup.request(),
                SECRET
        );
    }

    @Test
    void shouldNotRetireAfterOfflineNotificationWasSuppressed() {

        startup.run(null);

        runtime.run(null);

        runtime.suppressOfflineNotification();

        assertFalse(
                runtime.tryReportDrainedOffline()
        );

        assertFalse(runtime.isOfflineReported());

        runtime.destroy();

        verify(client, never()).offline(
                any(),
                anyString()
        );
    }

    @Test
    void shouldRegisterBeforeReadyAndReportOfflineOnShutdown() {

        startup.run(null);

        assertFalse(runtime.isOnline());

        runtime.run(null);
        runtime.run(null);

        assertTrue(runtime.isOnline());

        runtime.destroy();
        runtime.destroy();

        assertFalse(runtime.isOnline());
        assertTrue(runtime.isOfflineReported());

        var order = inOrder(client);

        order.verify(client).register(
                eq(startup.request()),
                eq(SECRET)
        );

        order.verify(client).ready(
                eq(startup.request()),
                eq(SECRET)
        );

        order.verify(client).offline(
                eq(startup.request()),
                eq(SECRET)
        );

        order.verifyNoMoreInteractions();
    }

    @Test
    void shouldRejectReadinessBeforeRegistration() {

        assertThrows(
                IllegalStateException.class,
                () -> runtime.run(null)
        );

        runtime.destroy();

        assertFalse(runtime.isOnline());
        assertFalse(runtime.isOfflineReported());

        verifyNoInteractions(client);
    }

    @Test
    void shouldReportOfflineAfterFailedReadiness() {

        startup.run(null);

        when(client.ready(any(), eq(SECRET)))
                .thenThrow(
                        new WorkerRegistrationClient
                                .RegistrationException(
                                "Controlled readiness failure"
                        )
                );

        assertThrows(
                WorkerRegistrationClient.RegistrationException.class,
                () -> runtime.run(null)
        );

        assertFalse(runtime.isOnline());

        runtime.destroy();

        verify(client).offline(
                startup.request(),
                SECRET
        );

        assertTrue(runtime.isOfflineReported());
    }

    @Test
    void shouldNotClaimOfflineNotificationSucceededWhenItFailed() {

        startup.run(null);
        runtime.run(null);

        when(client.offline(any(), eq(SECRET)))
                .thenThrow(
                        new WorkerRegistrationClient
                                .RegistrationException(
                                "Controlled offline failure"
                        )
                );

        assertDoesNotThrow(runtime::destroy);

        assertFalse(runtime.isOnline());
        assertFalse(runtime.isOfflineReported());

        verify(client).offline(
                startup.request(),
                SECRET
        );
    }

    @Test
    void shouldSuppressOfflineNotificationAfterUnsafeShutdown() {

        startup.run(null);

        runtime.run(null);

        assertTrue(runtime.isOnline());

        runtime.suppressOfflineNotification();

        runtime.destroy();

        assertFalse(runtime.isOnline());

        assertFalse(runtime.isOfflineReported());

        verify(client, never()).offline(
                any(),
                anyString()
        );
    }
}
