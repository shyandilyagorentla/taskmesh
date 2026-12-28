package com.taskmesh.worker.execution;

import com.taskmesh.common.execution.WorkerCancellationPoll;

import org.junit.jupiter.api.*;

import java.util.List;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class WorkerCancellationRuntimeTest {

    private final WorkerExecutionRuntime execution =
            mock(WorkerExecutionRuntime.class);

    private final WorkerCancellationHttpClient client =
            mock(WorkerCancellationHttpClient.class);

    private final WorkerCancellationRuntime runtime =
            new WorkerCancellationRuntime(
                    execution,
                    client,
                    500L
            );

    private final WorkerCancellationPoll.Command command =
            new WorkerCancellationPoll.Command(
                    UUID.randomUUID(),
                    10L,
                    20L
            );

    private final UUID instance =
            UUID.randomUUID();

    private WorkerCancellationPoll.Response response(
            WorkerCancellationPoll.Command... commands
    ) {

        return new WorkerCancellationPoll.Response(
                "worker-1",
                instance,
                List.of(commands)
        );
    }

    @AfterEach
    void cleanup() {

        runtime.destroy();
    }


    @Test
    void shouldAllowCancellationStartupDuringGracefulDrain() {

        when(execution.isAccepting())
                .thenReturn(false);

        when(execution.isDraining())
                .thenReturn(true);

        when(execution.hasActiveExecutions())
                .thenReturn(false);

        assertDoesNotThrow(
                () -> runtime.run(null)
        );

        verifyNoInteractions(client);

        verify(execution, never())
                .cancelOwnedExecution(any());
    }

    @Test
    void shouldNotPollWhenWorkerIsIdle() {

        when(execution.hasActiveExecutions())
                .thenReturn(false);

        runtime.pollOnce();

        verifyNoInteractions(client);

        verify(execution, never())
                .cancelOwnedExecution(any());
    }

    @Test
    void shouldDeliverCancellationWithAdmissionClosed() {

        when(execution.hasActiveExecutions())
                .thenReturn(true);

        when(execution.isAccepting())
                .thenReturn(false);

        when(client.poll())
                .thenReturn(response(command));

        runtime.pollOnce();

        verify(execution)
                .cancelOwnedExecution(command);

        verify(execution, never()).isAccepting();
    }

    @Test
    void shouldNotCancelAfterTransportFailureAndShouldRetry() {

        when(execution.hasActiveExecutions())
                .thenReturn(true);

        when(client.poll())
                .thenThrow(
                        new IllegalStateException(
                                "Controlled outage"
                        )
                )
                .thenReturn(response(command));

        runtime.pollOnce();

        verify(execution, never())
                .cancelOwnedExecution(any());

        runtime.pollOnce();

        verify(client, times(2)).poll();

        verify(execution)
                .cancelOwnedExecution(command);
    }

    @Test
    void shouldContinueAfterStaleCommandRejection() {

        var another =
                new WorkerCancellationPoll.Command(
                        UUID.randomUUID(),
                        11L,
                        21L
                );

        when(execution.hasActiveExecutions())
                .thenReturn(true);

        when(client.poll())
                .thenReturn(
                        response(command, another)
                );

        when(execution.cancelOwnedExecution(command))
                .thenReturn(false);

        when(execution.cancelOwnedExecution(another))
                .thenReturn(true);

        runtime.pollOnce();

        var order = inOrder(execution);

        order.verify(execution)
                .cancelOwnedExecution(command);

        order.verify(execution)
                .cancelOwnedExecution(another);
    }

    @Test
    void shouldIgnoreEmptyCancellationResponse() {

        when(execution.hasActiveExecutions())
                .thenReturn(true);

        when(client.poll())
                .thenReturn(response());

        runtime.pollOnce();

        verify(client).poll();

        verify(execution, never())
                .cancelOwnedExecution(any());
    }

    @Test
    void shouldStartAndStopSchedulerSafely() {

        when(execution.isAccepting())
                .thenReturn(true);

        when(execution.hasActiveExecutions())
                .thenReturn(true);

        when(client.poll())
                .thenReturn(response(command));

        runtime.run(null);
        runtime.run(null);

        assertTrue(runtime.isRunning());

        verify(
                execution,
                timeout(3000).atLeastOnce()
        ).cancelOwnedExecution(command);

        runtime.destroy();
        runtime.destroy();

        assertFalse(runtime.isRunning());
        assertTrue(runtime.isTerminated());

        verify(client, times(1)).close();

        clearInvocations(client, execution);

        runtime.pollOnce();

        verifyNoInteractions(client, execution);
    }

    @Test
    void shouldRequireExecutionRuntimeBeforeStartup() {

        when(execution.isAccepting())
                .thenReturn(false);

        assertThrows(
                IllegalStateException.class,
                () -> runtime.run(null)
        );

        assertFalse(runtime.isRunning());

        verifyNoInteractions(client);
    }

    @Test
    void shouldRejectInvalidPollingInterval() {

        assertThrows(
                IllegalArgumentException.class,
                () -> new WorkerCancellationRuntime(
                        execution,
                        client,
                        0L
                )
        );
    }
}
