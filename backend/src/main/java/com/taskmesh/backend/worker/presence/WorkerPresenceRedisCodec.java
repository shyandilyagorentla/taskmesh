package com.taskmesh.backend.worker.presence;

import com.taskmesh.common.worker.WorkerPresenceSnapshot;

import java.util.Locale;
import java.util.Objects;
import java.util.UUID;

final class WorkerPresenceRedisCodec {

    private WorkerPresenceRedisCodec() {}

    static String encode(WorkerPresenceSnapshot snapshot) {

        Objects.requireNonNull(snapshot);

        return String.join(
                "|",
                String.format(
                        Locale.ROOT,
                        "%019d",
                        snapshot.heartbeatSequence()
                ),
                snapshot.workerId(),
                snapshot.workerInstanceId().toString(),
                Integer.toString(snapshot.maxConcurrentJobs()),
                Integer.toString(snapshot.occupiedExecutionSlots()),
                Integer.toString(snapshot.pendingResultCapacity()),
                Integer.toString(snapshot.occupiedPendingResultSlots()),
                snapshot.acceptingWork() ? "1" : "0"
        );
    }

    static WorkerPresenceSnapshot decode(String value) {

        Objects.requireNonNull(value);

        try {

            if (value.length() > 256) {
                throw new IllegalArgumentException();
            }

            String[] fields = value.split("[|]", -1);

            if (fields.length != 8
                    || fields[0].length() != 19
                    || !fields[0].matches("[0-9]{19}")
                    || !(
                            fields[7].equals("0")
                            || fields[7].equals("1")
                    )) {

                throw new IllegalArgumentException();
            }

            var snapshot = new WorkerPresenceSnapshot(
                    fields[1],
                    UUID.fromString(fields[2]),
                    Long.parseLong(fields[0]),
                    Integer.parseInt(fields[3]),
                    Integer.parseInt(fields[4]),
                    Integer.parseInt(fields[5]),
                    Integer.parseInt(fields[6]),
                    fields[7].equals("1")
            );

            // Reject noncanonical stored representations.
            if (!encode(snapshot).equals(value)) {

                throw new IllegalArgumentException();
            }

            return snapshot;

        } catch (RuntimeException exception) {

            throw new IllegalArgumentException(
                    "Invalid stored worker presence snapshot"
            );
        }
    }
}
