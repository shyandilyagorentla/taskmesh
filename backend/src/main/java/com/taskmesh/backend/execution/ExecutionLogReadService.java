package com.taskmesh.backend.execution;

import org.springframework.security.access.prepost.PreAuthorize;
import org.springframework.stereotype.Service;

import org.springframework.transaction.annotation.Isolation;
import org.springframework.transaction.annotation.Transactional;

import java.util.Objects;
import java.util.UUID;

/**
 * Authorized execution diagnostic retrieval boundary.
 *
 * Authorization and retrieval share a database snapshot
 * when this operation starts its own transaction.
 */
@Service
public class ExecutionLogReadService {

    private final ExecutionService executions;

    private final ExecutionLogQueryService queries;

    public ExecutionLogReadService(
            ExecutionService executions,
            ExecutionLogQueryService queries
    ) {

        this.executions = Objects.requireNonNull(executions);

        this.queries = Objects.requireNonNull(queries);
    }

    @Transactional(
            readOnly = true,
            isolation = Isolation.REPEATABLE_READ,
            timeout = 5
    )
    @PreAuthorize("hasAnyRole('ADMIN', 'OPERATOR', 'VIEWER')")
    public ExecutionLogQueryService.LogSlice read(

            UUID executionId,

            ExecutionLogQueryService.Filter filter

    ) {

        long rowId = executions.requireReadableExecutionRowId(
                executionId
        );

        return queries.query(rowId, filter);
    }
}
