package com.taskmesh.common.execution.handler;

import com.taskmesh.common.domain.JobType;
import com.taskmesh.common.execution.JobExecutionContext;
import com.taskmesh.common.execution.JobHandlerException;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;

final class HandlerPayload {

    private HandlerPayload() {
    }

    static void validate(
            JobExecutionContext context,
            JobType expectedType,
            String... allowedFields
    ) {

        context.checkpoint();

        if (context.jobType() != expectedType) {

            throw invalid("Incorrect job type for handler");
        }

        Set<String> allowed = Set.of(allowedFields);

        for (String key : context.payload().keySet()) {

            if (!allowed.contains(key)) {

                throw invalid("Unexpected payload field");
            }
        }
    }

    static String text(
            Map<String, Object> payload,
            String field,
            int maxLength
    ) {

        Object value = payload.get(field);

        if (!(value instanceof String text)
                || text.length() > maxLength) {

            throw invalid(
                    field + " must be a valid string"
            );
        }

        return text;
    }

    static String choice(
            Map<String, Object> payload,
            String field,
            String defaultValue,
            String... supported
    ) {

        String value = payload.containsKey(field)
                ? text(payload, field, 100)
                : defaultValue;

        if (value == null
                || !Set.of(supported).contains(value)) {

            throw invalid(
                    "Unsupported value for " + field
            );
        }

        return value;
    }

    static BigDecimal number(
            Object value,
            String field
    ) {

        if (!(value instanceof Number number)) {

            throw invalid(
                    field + " must be numeric"
            );
        }

        BigDecimal decimal;

        try {

            decimal = new BigDecimal(
                    number.toString()
            );

        } catch (NumberFormatException exception) {

            throw invalid(
                    field + " contains an invalid number"
            );
        }

        if (decimal.precision() > 34
                || Math.abs((long) decimal.scale()) > 18) {

            throw invalid(
                    field + " exceeds supported numeric precision"
            );
        }

        return decimal;
    }

    static long integer(
            Map<String, Object> payload,
            String field,
            long minimum,
            long maximum
    ) {

        long result;

        try {

            result = number(
                    payload.get(field),
                    field
            ).longValueExact();

        } catch (ArithmeticException exception) {

            throw invalid(
                    field + " must be an integer"
            );
        }

        if (result < minimum || result > maximum) {

            throw invalid(
                    field + " must be between "
                    + minimum + " and " + maximum
            );
        }

        return result;
    }

    static List<BigDecimal> numbers(
            JobExecutionContext context,
            String field,
            int maximumItems
    ) {

        Object value = context.payload().get(field);

        if (!(value instanceof List<?> items)
                || items.isEmpty()
                || items.size() > maximumItems) {

            throw invalid(
                    field + " must contain between 1 and "
                    + maximumItems + " numbers"
            );
        }

        List<BigDecimal> result =
                new ArrayList<>(items.size());

        for (Object item : items) {

            context.checkpoint();

            result.add(number(item, field));
        }

        return List.copyOf(result);
    }

    static JobHandlerException invalid(String message) {

        return new JobHandlerException(
                JobHandlerException.Code.INVALID_PAYLOAD,
                message
        );
    }
}
