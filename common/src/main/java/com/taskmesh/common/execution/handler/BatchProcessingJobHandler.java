package com.taskmesh.common.execution.handler;

import com.taskmesh.common.domain.JobType;
import com.taskmesh.common.execution.*;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;

public final class BatchProcessingJobHandler implements JobHandler {

    private static final int MAX_ITEMS = 1000;

    private static final int MAX_ITEM_LENGTH = 1024;

    private static final int MAX_TOTAL_LENGTH = 32768;

    @Override
    public JobType type() {

        return JobType.BATCH_PROCESSING;
    }

    @Override
    public JobHandlerResult execute(
            JobExecutionContext context
    ) {

        HandlerPayload.validate(
                context,
                type(),
                "operation",
                "items"
        );

        Map<String, Object> payload = context.payload();

        String operation = HandlerPayload.choice(
                payload,
                "operation",
                null,
                "UPPERCASE",
                "LOWERCASE",
                "TRIM",
                "REVERSE",
                "LENGTH"
        );

        Object rawItems = payload.get("items");

        if (!(rawItems instanceof List<?> items)
                || items.isEmpty()
                || items.size() > MAX_ITEMS) {

            throw HandlerPayload.invalid(
                    "items must contain between 1 and 1000 strings"
            );
        }

        List<String> validated =
                new ArrayList<>(items.size());

        int totalLength = 0;

        for (Object item : items) {

            context.checkpoint();

            if (!(item instanceof String text)
                    || text.length() > MAX_ITEM_LENGTH) {

                throw HandlerPayload.invalid(
                        "Each item must be a string of at most 1024 characters"
                );
            }

            totalLength = Math.addExact(
                    totalLength,
                    text.length()
            );

            if (totalLength > MAX_TOTAL_LENGTH) {

                throw HandlerPayload.invalid(
                        "Batch exceeds maximum combined input length"
                );
            }

            validated.add(text);
        }

        List<Object> results =
                new ArrayList<>(validated.size());

        for (String item : validated) {

            context.checkpoint();

            Object result = switch (operation) {

                case "UPPERCASE" ->
                        item.toUpperCase(Locale.ROOT);

                case "LOWERCASE" ->
                        item.toLowerCase(Locale.ROOT);

                case "TRIM" ->
                        item.strip();

                case "REVERSE" ->
                        new StringBuilder(item)
                                .reverse()
                                .toString();

                case "LENGTH" ->
                        item.codePointCount(
                                0,
                                item.length()
                        );

                default ->
                        throw HandlerPayload.invalid(
                                "Unsupported batch operation"
                        );
            };

            results.add(result);
        }

        context.checkpoint();

        return JobHandlerResult.success(
                Map.of(
                        "handler", type().name(),
                        "operation", operation,
                        "processedCount", results.size(),
                        "results", results
                )
        );
    }
}
