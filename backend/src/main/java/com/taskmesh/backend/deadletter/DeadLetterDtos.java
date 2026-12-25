package com.taskmesh.backend.deadletter;

import com.taskmesh.common.domain.*;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

public final class DeadLetterDtos {

    private DeadLetterDtos() {
    }

    public record DeadLetterResponse(

            UUID executionId,

            long jobId,

            JobType jobType,

            JobPriority priority,

            ExecutionEngine executionEngine,

            ExecutionStatus executionStatus,

            DeadLetterStatus status,

            String failureCode,

            String failureDescription,

            int attemptCount,

            int maxRetries,

            int maximumAttempts,

            RetryStrategy retryStrategy,

            int retryDelaySeconds,

            int retryMaxDelaySeconds,

            int retryJitterPercent,

            Instant deadLetteredAt,

            UUID replayExecutionId,

            Long replayRequestedBy,

            UUID replayRequestId,

            Instant replayedAt,

            long executionVersion,

            long version

    ) {
    }

    public record DeadLetterPageResponse(

            List<DeadLetterResponse> entries,

            UUID nextCursor,

            boolean hasMore

    ) {

        public DeadLetterPageResponse {

            entries = List.copyOf(entries);
        }
    }


    public record ReplayRequest(

            UUID requestId,

            long expectedVersion

    ) {
    }

    public record ReplayResponse(

            UUID originalExecutionId,

            UUID replayExecutionId,

            long jobId,

            UUID requestId,

            Instant replayedAt,

            long version,

            boolean duplicate

    ) {
    }

}
