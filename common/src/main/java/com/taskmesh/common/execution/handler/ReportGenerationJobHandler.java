package com.taskmesh.common.execution.handler;

import com.taskmesh.common.domain.JobType;
import com.taskmesh.common.execution.*;

import java.math.BigDecimal;
import java.math.MathContext;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

public final class ReportGenerationJobHandler implements JobHandler {

    private static final int MAX_ITEMS = 1000;

    @Override
    public JobType type() {

        return JobType.REPORT_GENERATION;
    }

    @Override
    public JobHandlerResult execute(
            JobExecutionContext context
    ) {

        HandlerPayload.validate(
                context,
                type(),
                "title",
                "values"
        );

        Map<String, Object> payload = context.payload();

        String title = payload.containsKey("title")
                ? HandlerPayload.text(payload, "title", 120)
                : "Statistical Report";

        if (title.isBlank()) {

            throw HandlerPayload.invalid(
                    "Report title cannot be blank"
            );
        }

        List<BigDecimal> values =
                HandlerPayload.numbers(
                        context,
                        "values",
                        MAX_ITEMS
                );

        BigDecimal sum = BigDecimal.ZERO;

        for (BigDecimal value : values) {

            context.checkpoint();

            sum = sum.add(value);
        }

        List<BigDecimal> sorted =
                new ArrayList<>(values);

        sorted.sort((left, right) -> {

            context.checkpoint();

            return left.compareTo(right);
        });

        int count = sorted.size();

        BigDecimal minimum = sorted.getFirst();
        BigDecimal maximum = sorted.getLast();

        BigDecimal mean = sum.divide(
                BigDecimal.valueOf(count),
                MathContext.DECIMAL128
        );

        BigDecimal median;

        if (count % 2 == 0) {

            median = sorted.get(count / 2 - 1)
                    .add(sorted.get(count / 2))
                    .divide(BigDecimal.valueOf(2));

        } else {

            median = sorted.get(count / 2);
        }

        BigDecimal range =
                maximum.subtract(minimum);

        Map<String, Object> statistics =
                new LinkedHashMap<>();

        statistics.put("count", count);
        statistics.put("sum", sum);
        statistics.put("mean", mean);
        statistics.put("median", median);
        statistics.put("minimum", minimum);
        statistics.put("maximum", maximum);
        statistics.put("range", range);

        context.checkpoint();

        return JobHandlerResult.success(
                Map.of(
                        "handler", type().name(),
                        "title", title,
                        "statistics", statistics
                )
        );
    }
}
