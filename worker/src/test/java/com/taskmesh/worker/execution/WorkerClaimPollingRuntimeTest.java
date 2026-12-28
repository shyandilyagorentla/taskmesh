package com.taskmesh.worker.execution;

import com.taskmesh.common.execution.WorkerExecutionGrant;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.Optional;
import java.util.function.Supplier;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class WorkerClaimPollingRuntimeTest {

    private WorkerExecutionClaimClient client;

    private WorkerExecutionRuntime execution;

    private WorkerClaimPollingRuntime polling;

    @BeforeEach
    void prepare() {

        client = mock(
                WorkerExecutionClaimClient.class
        );

        execution = mock(
                WorkerExecutionRuntime.class
        );

        when(execution.isAccepting())
                .thenReturn(true);

        when(client.claimNext())
                .thenReturn(Optional.empty());

        /*
         * Long interval prevents background scheduling
         * from interfering with deterministic unit tests.
         */
        polling = new WorkerClaimPollingRuntime(

                client,

                execution,

                2,

                Duration.ofSeconds(60)
        );
    }

    @AfterEach
    void cleanup() {

        polling.destroy();
    }


    @Test
    void shouldAllowPollingStartupAfterDrainNotification() {

        when(execution.isAccepting())
                .thenReturn(false);

        when(execution.isDraining())
                .thenReturn(true);

        assertDoesNotThrow(
                () -> polling.run(null)
        );

        assertTrue(polling.isRunning());

        polling.pollOnce();

        verifyNoInteractions(client);

        verify(execution, never())
                .claimAndExecute(any());
    }

    @Test
    void shouldNotPollBeforeStartup() {

        polling.pollOnce();

        assertFalse(polling.isRunning());

        verifyNoInteractions(client);

        verify(execution, never())
                .claimAndExecute(any());
    }

    @Test
    @SuppressWarnings("unchecked")
    void shouldDelegateClaimThroughExecutionAdmission() {

        when(execution.claimAndExecute(any()))
                .thenAnswer(invocation -> {

                    Supplier<Optional<WorkerExecutionGrant>>
                            claim = invocation.getArgument(0);

                    assertTrue(claim.get().isEmpty());

                    return Optional.empty();
                });

        polling.run(null);

        assertTrue(polling.isRunning());

        assertEquals(2, polling.lanes());

        polling.pollOnce();

        verify(execution).claimAndExecute(any());

        verify(client).claimNext();
    }

    @Test
    void shouldNotClaimWhenExecutionStopsAccepting() {

        polling.run(null);

        when(execution.isAccepting())
                .thenReturn(false);

        polling.pollOnce();

        verifyNoInteractions(client);

        verify(execution, never())
                .claimAndExecute(any());
    }

    @Test
    @SuppressWarnings("unchecked")
    void shouldContinuePollingAfterTemporaryClaimFailure() {

        when(client.claimNext())

                .thenThrow(
                        new WorkerExecutionClaimClient
                                .ClaimException(
                                        WorkerExecutionClaimClient
                                                .FailureReason
                                                .HTTP_REJECTED,
                                        503
                                )
                )

                .thenReturn(Optional.empty());

        when(execution.claimAndExecute(any()))
                .thenAnswer(invocation -> {

                    Supplier<Optional<WorkerExecutionGrant>>
                            claim = invocation.getArgument(0);

                    claim.get();

                    return Optional.empty();
                });

        polling.run(null);

        assertDoesNotThrow(polling::pollOnce);

        assertDoesNotThrow(polling::pollOnce);

        assertTrue(polling.isRunning());

        verify(client, times(2)).claimNext();
    }

    @Test
    void shouldStopPollingBeforeClosingAdmission() {

        polling.run(null);

        polling.destroy();

        polling.destroy();

        assertFalse(polling.isRunning());

        polling.pollOnce();

        var order = inOrder(execution);

        order.verify(execution).awaitClaimAdmission();

        order.verify(execution).stopAdmission();

        verify(execution, times(1))
                .stopAdmission();

        verifyNoInteractions(client);
    }

    @Test
    void shouldRejectStartupWithoutExecutionReadiness() {

        when(execution.isAccepting())
                .thenReturn(false);

        assertThrows(
                IllegalStateException.class,
                () -> polling.run(null)
        );

        assertFalse(polling.isRunning());

        verifyNoInteractions(client);
    }
}
