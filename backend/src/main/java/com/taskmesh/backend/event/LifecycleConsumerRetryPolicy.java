package com.taskmesh.backend.event;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.springframework.dao.TransientDataAccessException;
import org.springframework.dao.RecoverableDataAccessException;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.transaction.CannotCreateTransactionException;

import java.util.Objects;
import java.util.function.Supplier;

public final class LifecycleConsumerRetryPolicy {

    private static final Logger log =
            LoggerFactory.getLogger(
                    LifecycleConsumerRetryPolicy.class
            );

    private static final long[] RETRY_DELAYS_MS = {
            250L,
            500L,
            1000L
    };

    @FunctionalInterface
    interface Sleeper {

        void sleep(long milliseconds)
                throws InterruptedException;
    }

    private final Sleeper sleeper;

    public LifecycleConsumerRetryPolicy() {

        this(Thread::sleep);
    }

    LifecycleConsumerRetryPolicy(Sleeper sleeper) {

        this.sleeper = Objects.requireNonNull(sleeper);
    }

    public <T> T execute(Supplier<T> operation) {

        Objects.requireNonNull(operation);

        for (int attempt = 0; ; attempt++) {

            if (Thread.currentThread().isInterrupted()) {

                throw new IllegalStateException(
                        "Consumer processing interrupted"
                );
            }

            try {

                return operation.get();

            } catch (RuntimeException exception) {

                if (Thread.currentThread().isInterrupted()
                        || !isRetryable(exception)
                        || attempt >= RETRY_DELAYS_MS.length) {

                    throw exception;
                }

                long delay = RETRY_DELAYS_MS[attempt];

                log.warn(
                        "Consumer database processing failed: type={}, retry={}, delayMs={}",
                        exception.getClass().getSimpleName(),
                        attempt + 1,
                        delay
                );

                try {

                    sleeper.sleep(delay);

                } catch (InterruptedException interrupted) {

                    Thread.currentThread().interrupt();

                    throw new IllegalStateException(
                            "Consumer retry interrupted",
                            interrupted
                    );
                }
            }
        }
    }

    static boolean isRetryable(
            RuntimeException exception
    ) {

        return exception instanceof TransientDataAccessException
                || exception instanceof RecoverableDataAccessException
                || exception instanceof DataAccessResourceFailureException
                || exception instanceof CannotCreateTransactionException;
    }
}
