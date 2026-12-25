package com.taskmesh.backend.execution;

import com.taskmesh.common.execution.WorkerExecutionGrant;

import org.junit.jupiter.api.Test;

import org.springframework.security.core.Authentication;

import java.util.Optional;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class DistributedWorkerClaimControllerTest {

    @Test
    void shouldReturnGrantForAuthenticatedWorker() {

        var handoff = mock(
                DistributedWorkerClaimHandoffService.class
        );

        var authentication = mock(Authentication.class);

        var grant = mock(WorkerExecutionGrant.class);

        UUID instanceId = UUID.randomUUID();

        when(authentication.getName())
                .thenReturn("authenticated-worker");

        when(handoff.claimNext(
                "authenticated-worker",
                instanceId
        )).thenReturn(Optional.of(grant));

        var controller =
                new DistributedWorkerClaimController(handoff);

        var response = controller.claimNext(
                new DistributedWorkerClaimController
                        .ClaimNextRequest(instanceId),
                authentication
        );

        assertEquals(
                200,
                response.getStatusCode().value()
        );

        assertSame(grant, response.getBody());

        assertEquals(
                "no-store",
                response.getHeaders().getCacheControl()
        );

        verify(handoff).claimNext(
                "authenticated-worker",
                instanceId
        );
    }

    @Test
    void shouldReturnNoContentWithoutAvailableWork() {

        var handoff = mock(
                DistributedWorkerClaimHandoffService.class
        );

        var authentication = mock(Authentication.class);

        UUID instanceId = UUID.randomUUID();

        when(authentication.getName())
                .thenReturn("authenticated-worker");

        when(handoff.claimNext(
                "authenticated-worker",
                instanceId
        )).thenReturn(Optional.empty());

        var controller =
                new DistributedWorkerClaimController(handoff);

        var response = controller.claimNext(
                new DistributedWorkerClaimController
                        .ClaimNextRequest(instanceId),
                authentication
        );

        assertEquals(
                204,
                response.getStatusCode().value()
        );

        assertNull(response.getBody());

        assertEquals(
                "no-store",
                response.getHeaders().getCacheControl()
        );
    }

    @Test
    void shouldMapInvalidAndUnavailableResponses() {

        var controller =
                new DistributedWorkerClaimController(
                        mock(
                                DistributedWorkerClaimHandoffService.class
                        )
                );

        assertEquals(
                400,
                controller.invalidRequest()
                        .getStatusCode().value()
        );

        assertEquals(
                503,
                controller.unavailable()
                        .getStatusCode().value()
        );
    }
}
