package com.taskmesh.backend.execution;

import com.taskmesh.common.execution.WorkerCancellationPoll;

import org.junit.jupiter.api.Test;

import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;

import java.util.List;
import java.util.UUID;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;
import static org.mockito.ArgumentMatchers.*;

class WorkerCancellationServiceTest {

    private static final String WORKER = "worker-1";

    private static final UUID INSTANCE =
            UUID.randomUUID();

    private final JdbcTemplate jdbc =
            mock(JdbcTemplate.class);

    private final WorkerCancellationService service =
            new WorkerCancellationService(jdbc);

    private void rows(
            List<WorkerCancellationService.Row> rows
    ) {

        when(jdbc.query(
                eq(
                        WorkerCancellationService
                                .DISCOVER_SQL
                ),

                org.mockito.ArgumentMatchers
                        .<RowMapper<
                                WorkerCancellationService.Row
                        >>any(),

                eq(WORKER),
                eq(INSTANCE)

        )).thenReturn(rows);
    }

    @Test
    void shouldReturnOwnedCancellationCommand() {

        UUID executionId = UUID.randomUUID();

        rows(List.of(
                new WorkerCancellationService.Row(
                        executionId,
                        10L,
                        20L
                )
        ));

        var result = service.poll(
                WORKER,
                INSTANCE
        );

        assertEquals(
                WORKER,
                result.workerId()
        );

        assertEquals(
                INSTANCE,
                result.workerInstanceId()
        );

        assertEquals(
                List.of(
                        new WorkerCancellationPoll.Command(
                                executionId,
                                10L,
                                20L
                        )
                ),
                result.commands()
        );

        verify(jdbc).query(
                eq(
                        WorkerCancellationService
                                .DISCOVER_SQL
                ),

                org.mockito.ArgumentMatchers
                        .<RowMapper<
                                WorkerCancellationService.Row
                        >>any(),

                eq(WORKER),
                eq(INSTANCE)
        );

        verifyNoMoreInteractions(jdbc);
    }

    @Test
    void shouldReturnEmptyResponseForRegisteredWorker() {

        rows(List.of(
                new WorkerCancellationService.Row(
                        null,
                        0L,
                        0L
                )
        ));

        var result = service.poll(
                WORKER,
                INSTANCE
        );

        assertTrue(result.commands().isEmpty());
    }

    @Test
    void shouldRejectUnregisteredOrStaleWorker() {

        rows(List.of());

        assertThrows(
                WorkerCancellationService
                        .StaleWorkerException.class,

                () -> service.poll(
                        WORKER,
                        INSTANCE
                )
        );
    }

    @Test
    void shouldRejectInvalidIdentityWithoutDatabaseAccess() {

        assertThrows(
                IllegalArgumentException.class,
                () -> service.poll(
                        "invalid worker",
                        INSTANCE
                )
        );

        verifyNoInteractions(jdbc);
    }

    @Test
    void shouldRejectUnexpectedCommandCardinality() {

        var excessive = IntStream.range(
                0,
                WorkerCancellationPoll.MAX_COMMANDS + 1
        ).mapToObj(
                index -> new WorkerCancellationService.Row(
                        UUID.randomUUID(),
                        index + 1L,
                        index + 1L
                )
        ).toList();

        rows(excessive);

        assertThrows(
                IllegalStateException.class,
                () -> service.poll(
                        WORKER,
                        INSTANCE
                )
        );
    }

    @Test
    void shouldRejectInconsistentEmptyDiscoveryRow() {

        rows(List.of(
                new WorkerCancellationService.Row(
                        null,
                        0L,
                        0L
                ),
                new WorkerCancellationService.Row(
                        UUID.randomUUID(),
                        10L,
                        20L
                )
        ));

        assertThrows(
                IllegalStateException.class,
                () -> service.poll(
                        WORKER,
                        INSTANCE
                )
        );
    }

    @Test
    void shouldPropagateDatabaseFailureWithoutCommands() {

        when(jdbc.query(
                eq(
                        WorkerCancellationService
                                .DISCOVER_SQL
                ),

                org.mockito.ArgumentMatchers
                        .<RowMapper<
                                WorkerCancellationService.Row
                        >>any(),

                eq(WORKER),
                eq(INSTANCE)

        )).thenThrow(
                new DataAccessResourceFailureException(
                        "Controlled database failure"
                )
        );

        assertThrows(
                DataAccessResourceFailureException.class,
                () -> service.poll(
                        WORKER,
                        INSTANCE
                )
        );
    }

    @Test
    void shouldReturnSameCommandDuringRepeatedPolling() {

        UUID executionId = UUID.randomUUID();

        rows(List.of(
                new WorkerCancellationService.Row(
                        executionId,
                        10L,
                        20L
                )
        ));

        var first = service.poll(
                WORKER,
                INSTANCE
        );

        var second = service.poll(
                WORKER,
                INSTANCE
        );

        assertEquals(first, second);
    }
}
