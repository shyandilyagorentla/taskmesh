package com.taskmesh.backend.event;

public final class OutboxRetryPolicy {

    private static final int INITIAL_DELAY_SECONDS = 2;
    private static final int MAX_DELAY_SECONDS = 300;

    private OutboxRetryPolicy() {
    }

    public static int delaySeconds(int publishAttempts) {

        if (publishAttempts < 1 || publishAttempts > 100) {

            throw new IllegalArgumentException(
                    "Invalid publication attempt number"
            );
        }

        int delay = INITIAL_DELAY_SECONDS;

        for (int attempt = 1;
             attempt < publishAttempts;
             attempt++) {

            delay = Math.min(
                    MAX_DELAY_SECONDS,
                    delay * 2
            );

            if (delay == MAX_DELAY_SECONDS) {
                break;
            }
        }

        return delay;
    }
}
