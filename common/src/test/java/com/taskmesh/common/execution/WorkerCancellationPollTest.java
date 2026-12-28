package com.taskmesh.common.execution;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.*;

class WorkerCancellationPollTest {

    private static final UUID INSTANCE =
            UUID.randomUUID();

    private WorkerCancellationPoll.Command command() {

        return new WorkerCancellationPoll.Command(
                UUID.randomUUID(),
                10L,
                20L
        );
    }

    @Test
    void shouldAcceptValidCancellationCommand() {

        var command = command();

        assertNotNull(command.executionId());
        assertEquals(10L, command.attemptId());
        assertEquals(20L, command.fencingToken());
    }

    @Test
    void shouldRejectInvalidExecutionIdentity() {

        assertThrows(
                IllegalArgumentException.class,
                () -> new WorkerCancellationPoll.Command(
                        null, 10L, 20L
                )
        );

        assertThrows(
                IllegalArgumentException.class,
                () -> new WorkerCancellationPoll.Command(
                        new UUID(0, 0), 10L, 20L
                )
        );
    }

    @Test
    void shouldRejectInvalidOwnershipNumbers() {

        assertThrows(
                IllegalArgumentException.class,
                () -> new WorkerCancellationPoll.Command(
                        UUID.randomUUID(), 0L, 20L
                )
        );

        assertThrows(
                IllegalArgumentException.class,
                () -> new WorkerCancellationPoll.Command(
                        UUID.randomUUID(), 10L, -1L
                )
        );
    }

    @Test
    void shouldAcceptEmptyCancellationResponse() {

        var response =
                new WorkerCancellationPoll.Response(
                        "worker-1",
                        INSTANCE,
                        List.of()
                );

        assertTrue(response.commands().isEmpty());

        assertEquals(
                INSTANCE,
                response.workerInstanceId()
        );
    }

    @Test
    void shouldRejectInvalidWorkerIdentity() {

        assertThrows(
                IllegalArgumentException.class,
                () -> new WorkerCancellationPoll.Response(
                        "invalid worker",
                        INSTANCE,
                        List.of()
                )
        );

        assertThrows(
                IllegalArgumentException.class,
                () -> new WorkerCancellationPoll.Response(
                        "worker-1",
                        new UUID(0, 0),
                        List.of()
                )
        );
    }

    @Test
    void shouldRejectDuplicateExecutionCommands() {

        var command = command();

        assertThrows(
                IllegalArgumentException.class,
                () -> new WorkerCancellationPoll.Response(
                        "worker-1",
                        INSTANCE,
                        List.of(
                                command,
                                new WorkerCancellationPoll.Command(
                                        command.executionId(),
                                        11L,
                                        21L
                                )
                        )
                )
        );
    }

    @Test
    void shouldEnforceMaximumCommandCount() {

        var maximum = IntStream.range(
                0,
                WorkerCancellationPoll.MAX_COMMANDS
        ).mapToObj(
                index -> command()
        ).toList();

        assertDoesNotThrow(
                () -> new WorkerCancellationPoll.Response(
                        "worker-1",
                        INSTANCE,
                        maximum
                )
        );

        var excessive = new ArrayList<>(maximum);

        excessive.add(command());

        assertThrows(
                IllegalArgumentException.class,
                () -> new WorkerCancellationPoll.Response(
                        "worker-1",
                        INSTANCE,
                        excessive
                )
        );
    }

    @Test
    void shouldPreserveImmutableCommandSnapshot() {

        var original =
                new ArrayList<>(List.of(command()));

        var response =
                new WorkerCancellationPoll.Response(
                        "worker-1",
                        INSTANCE,
                        original
                );

        original.clear();

        assertEquals(1, response.commands().size());

        assertThrows(
                UnsupportedOperationException.class,
                () -> response.commands().clear()
        );
    }

    @Test
    void shouldRejectNullCommandElements() {

        var commands =
                new ArrayList<WorkerCancellationPoll.Command>();

        commands.add(null);

        assertThrows(
                IllegalArgumentException.class,
                () -> new WorkerCancellationPoll.Response(
                        "worker-1",
                        INSTANCE,
                        commands
                )
        );
    }
}
