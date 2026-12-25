package com.taskmesh.backend.deadletter;

import com.taskmesh.common.domain.DeadLetterStatus;

import java.time.Instant;
import java.util.UUID;

/**
 * Immutable representation of a durable dead-letter entry.
 *
 * Execution payload, retry configuration and failure
 * details remain in the original job execution.
 */
public record DeadLetterEntry(

        long executionRowId,

        long jobId,

        Instant deadLetteredAt,

        DeadLetterStatus status,

        Long replayExecutionRowId,

        Long replayRequestedBy,

        UUID replayRequestId,

        Instant replayedAt,

        long version

) {

    public boolean isOpen() {

        return status == DeadLetterStatus.OPEN;
    }

    public boolean isReplayed() {

        return status == DeadLetterStatus.REPLAYED;
    }
}
