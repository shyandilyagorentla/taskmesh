package com.taskmesh.common.execution;

import java.util.Objects;

public final class JobHandlerException
        extends RuntimeException {

    public enum Code {

        INVALID_PAYLOAD(false),
        HANDLER_NOT_FOUND(false),
        PERMANENT_FAILURE(false),
        TRANSIENT_FAILURE(true),
        TIMED_OUT(true),
        CANCELLED(false);

        private final boolean retryable;

        Code(boolean retryable) {

            this.retryable = retryable;
        }

        public boolean isRetryable() {

            return retryable;
        }
    }

    private final Code code;

    public JobHandlerException(
            Code code,
            String message
    ) {

        super(Objects.requireNonNull(message));

        this.code = Objects.requireNonNull(code);
    }

    public Code getCode() {

        return code;
    }

    public boolean isRetryable() {

        return code.isRetryable();
    }
}
