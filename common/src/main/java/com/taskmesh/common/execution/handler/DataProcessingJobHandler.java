package com.taskmesh.common.execution.handler;

import com.taskmesh.common.domain.JobType;
import com.taskmesh.common.execution.*;

import java.math.BigDecimal;
import java.math.MathContext;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

public final class DataProcessingJobHandler implements JobHandler {

    private static final int MAX_ITEMS = 1000;

    @Override
    public JobType type() {

        return JobType.DATA_PROCESSING;
    }

    @Override
    public JobHandlerResult execute(
            JobExecutionContext context
    ) {

        HandlerPayload.validate(
                context,
                type(),
                "operation",
                "values",
                "factor"
        );

        Map<String, Object> payload = context.payload();

        String operation = HandlerPayload.choice(
                payload,
                "operation",
                null,
                "SUM",
                "AVERAGE",
                "MIN",
                "MAX",
                "SCALE"
        );

        if (!operation.equals("SCALE")
                && payload.containsKey("factor")) {

            throw HandlerPayload.invalid(
                    "factor is supported only for SCALE"
            );
        }

        List<BigDecimal> values =
                HandlerPayload.numbers(
                        context,
                        "values",
                        MAX_ITEMS
                );

        Map<String, Object> output =
                new LinkedHashMap<>();

        output.put("handler", type().name());
        output.put("operation", operation);
        output.put("count", values.size());

        if (operation.equals("SCALE")) {

            BigDecimal factor = HandlerPayload.number(
                    payload.get("factor"),
                    "factor"
            );

            List<BigDecimal> scaled =
                    new ArrayList<>(values.size());

            for (BigDecimal value : values) {

                context.checkpoint();

                scaled.add(value.multiply(factor));
            }

            output.put("factor", factor);
            output.put("result", scaled);

        } else {

            BigDecimal sum = BigDecimal.ZERO;

            BigDecimal minimum = values.getFirst();
            BigDecimal maximum = values.getFirst();

            for (BigDecimal value : values) {

                context.checkpoint();

                sum = sum.add(value);
                minimum = minimum.min(value);
                maximum = maximum.max(value);
            }

            BigDecimal result = switch (operation) {

                case "SUM" -> sum;

                case "AVERAGE" -> sum.divide(
                        BigDecimal.valueOf(values.size()),
                        MathContext.DECIMAL128
                );

                case "MIN" -> minimum;

                case "MAX" -> maximum;

                default ->
                        throw HandlerPayload.invalid(
                                "Unsupported operation"
                        );
            };

            output.put("result", result);
        }

        context.checkpoint();

        return JobHandlerResult.success(output);
    }
}
