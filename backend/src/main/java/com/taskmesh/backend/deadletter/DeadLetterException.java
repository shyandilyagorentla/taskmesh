package com.taskmesh.backend.deadletter;

public final class DeadLetterException
        extends RuntimeException {

    public enum Code {

        DEAD_LETTER_NOT_FOUND,

        DEAD_LETTER_FORBIDDEN,

        INVALID_DEAD_LETTER_QUERY,

        DEAD_LETTER_VERSION_CONFLICT,

        DEAD_LETTER_ALREADY_REPLAYED,

        DEAD_LETTER_REQUEST_CONFLICT,

        DEAD_LETTER_JOB_NOT_ACTIVE
    }

    private final Code code;

    public DeadLetterException(
            Code code,
            String message
    ) {

        super(message);

        this.code = code;
    }

    public Code getCode() {

        return code;
    }

    public static DeadLetterException notFound() {

        return new DeadLetterException(

                Code.DEAD_LETTER_NOT_FOUND,

                "Dead-letter entry not found"
        );
    }

    public static DeadLetterException forbidden() {

        return new DeadLetterException(

                Code.DEAD_LETTER_FORBIDDEN,

                "Dead-letter access is not permitted"
        );
    }

    public static DeadLetterException invalidQuery() {

        return new DeadLetterException(

                Code.INVALID_DEAD_LETTER_QUERY,

                "Invalid dead-letter query parameters"
        );
    }
}
