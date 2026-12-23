package com.taskmesh.common.execution.handler;

import com.taskmesh.common.domain.JobType;
import com.taskmesh.common.execution.*;

import java.nio.charset.StandardCharsets;

import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;

import java.util.HexFormat;
import java.util.Map;

public final class ChecksumJobHandler implements JobHandler {

    private static final int MAX_INPUT_BYTES = 32768;

    private static final int CHUNK_SIZE = 4096;

    @Override
    public JobType type() {

        return JobType.CHECKSUM;
    }

    @Override
    public JobHandlerResult execute(
            JobExecutionContext context
    ) {

        HandlerPayload.validate(
                context,
                type(),
                "input",
                "algorithm"
        );

        Map<String, Object> payload = context.payload();

        String algorithm = HandlerPayload.choice(
                payload,
                "algorithm",
                "SHA-256",
                "SHA-256",
                "SHA-512"
        );

        String input = HandlerPayload.text(
                payload,
                "input",
                MAX_INPUT_BYTES
        );

        byte[] bytes = input.getBytes(
                StandardCharsets.UTF_8
        );

        if (bytes.length > MAX_INPUT_BYTES) {

            throw HandlerPayload.invalid(
                    "Input exceeds maximum UTF-8 byte length"
            );
        }

        MessageDigest digest;

        try {

            digest = MessageDigest.getInstance(
                    algorithm
            );

        } catch (NoSuchAlgorithmException exception) {

            throw new JobHandlerException(
                    JobHandlerException.Code.PERMANENT_FAILURE,
                    "Checksum algorithm unavailable"
            );
        }

        for (int offset = 0;
                offset < bytes.length;
                offset += CHUNK_SIZE) {

            context.checkpoint();

            int length = Math.min(
                    CHUNK_SIZE,
                    bytes.length - offset
            );

            digest.update(
                    bytes,
                    offset,
                    length
            );
        }

        context.checkpoint();

        String checksum = HexFormat.of()
                .formatHex(digest.digest());

        return JobHandlerResult.success(
                Map.of(
                        "handler", type().name(),
                        "algorithm", algorithm,
                        "inputBytes", bytes.length,
                        "checksum", checksum
                )
        );
    }
}
