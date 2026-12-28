package com.taskmesh.common.execution;

import com.taskmesh.common.worker.WorkerPresenceSnapshot;

import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;

public final class WorkerCancellationPoll {

    public static final String PATH =
            "/api/internal/workers/cancellations/poll";

    public static final int MAX_COMMANDS =
            WorkerPresenceSnapshot.MAX_EXECUTION_CAPACITY;

    private static final UUID NIL_UUID =
            new UUID(0L, 0L);

    private WorkerCancellationPoll() {
    }

    public record Command(
            UUID executionId,
            long attemptId,
            long fencingToken
    ) {

        public Command {

            requireUuid(executionId);

            if (attemptId <= 0 || fencingToken <= 0) {

                throw new IllegalArgumentException(
                        "Invalid cancellation ownership identity"
                );
            }
        }
    }

    public record Response(
            String workerId,
            UUID workerInstanceId,
            List<Command> commands
    ) {

        public Response {

            validateWorkerIdentity(
                    workerId,
                    workerInstanceId
            );

            if (commands == null
                    || commands.size() > MAX_COMMANDS) {

                throw new IllegalArgumentException(
                        "Invalid cancellation command count"
                );
            }

            Set<UUID> executions = new HashSet<>();

            for (Command command : commands) {

                if (command == null
                        || !executions.add(
                                command.executionId()
                        )) {

                    throw new IllegalArgumentException(
                            "Invalid or duplicate cancellation command"
                    );
                }
            }

            commands = List.copyOf(commands);
        }
    }

    public static void validateWorkerIdentity(
            String workerId,
            UUID workerInstanceId
    ) {

        if (workerId == null
                || !workerId.matches(
                        "[A-Za-z0-9][A-Za-z0-9._-]{0,99}"
                )) {

            throw new IllegalArgumentException(
                    "Invalid worker identity"
            );
        }

        requireUuid(workerInstanceId);
    }

    private static void requireUuid(UUID value) {

        if (value == null || NIL_UUID.equals(value)) {

            throw new IllegalArgumentException(
                    "Invalid cancellation UUID"
            );
        }
    }
}
