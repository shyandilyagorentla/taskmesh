package com.taskmesh.backend.execution;

import com.taskmesh.common.execution.JobHandlerResult;

import org.springframework.jdbc.core.ConnectionCallback;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;

import tools.jackson.core.JacksonException;
import tools.jackson.databind.json.JsonMapper;

import java.nio.charset.StandardCharsets;

import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Savepoint;

import java.util.List;
import java.util.Map;

@Component
public class ExecutionResultValidator {

    public static final int MAX_RESULT_BYTES = 1048576;

    private final JsonMapper jsonMapper;

    private final JdbcTemplate jdbcTemplate;

    public ExecutionResultValidator(
            JsonMapper jsonMapper,
            JdbcTemplate jdbcTemplate
    ) {

        this.jsonMapper = jsonMapper;
        this.jdbcTemplate = jdbcTemplate;
    }

    public boolean isValid(JobHandlerResult result) {

        if (result == null) {

            return false;
        }

        // Validate original strings before serialization.
        // JSON serialization may escape invalid characters.
        if (!containsValidUnicode(result.output())) {

            return false;
        }

        String json;

        try {

            json = jsonMapper.writeValueAsString(
                    result.output()
            );

        } catch (JacksonException exception) {

            return false;
        }

        if (!StandardCharsets.UTF_8
                .newEncoder()
                .canEncode(json)) {

            return false;
        }

        if (json.getBytes(StandardCharsets.UTF_8).length
                > MAX_RESULT_BYTES) {

            return false;
        }

        Boolean valid = jdbcTemplate.execute(
                (ConnectionCallback<Boolean>) connection ->
                        validatePostgresJsonb(
                                connection,
                                json
                        )
        );

        return Boolean.TRUE.equals(valid);
    }

    private boolean validatePostgresJsonb(
            Connection connection,
            String json
    ) throws SQLException {

        // Protect the enclosing execution transaction
        // from PostgreSQL input-conversion errors.
        Savepoint savepoint = connection.getAutoCommit()
                ? null
                : connection.setSavepoint();

        boolean valid;

        try (
                var statement = connection.prepareStatement(
                        """
                        SELECT octet_length(
                            CAST(? AS jsonb)::text
                        ) <= ?
                        """
                )
        ) {

            statement.setString(1, json);
            statement.setInt(2, MAX_RESULT_BYTES);

            try (var resultSet = statement.executeQuery()) {

                valid = resultSet.next()
                        && resultSet.getBoolean(1);
            }

        } catch (SQLException exception) {

            String sqlState = exception.getSQLState();

            // SQLSTATE class 22 represents data exceptions.
            // Infrastructure and connection failures must
            // propagate rather than become invalid results.
            if (sqlState == null
                    || !sqlState.startsWith("22")) {

                throw exception;
            }

            if (savepoint != null) {

                connection.rollback(savepoint);
            }

            valid = false;
        }

        if (savepoint != null) {

            connection.releaseSavepoint(savepoint);
        }

        return valid;
    }

    private boolean containsValidUnicode(Object value) {

        if (value instanceof String text) {

            return isValidText(text);
        }

        if (value instanceof Map<?, ?> map) {

            for (var entry : map.entrySet()) {

                if (!(entry.getKey() instanceof String key)
                        || !isValidText(key)
                        || !containsValidUnicode(
                                entry.getValue()
                        )) {

                    return false;
                }
            }
        }

        if (value instanceof List<?> list) {

            for (Object item : list) {

                if (!containsValidUnicode(item)) {

                    return false;
                }
            }
        }

        return true;
    }

    private boolean isValidText(String text) {

        // PostgreSQL text and JSONB cannot represent NUL.
        if (text.indexOf(0) >= 0) {

            return false;
        }

        // Reject unpaired UTF-16 surrogates.
        return StandardCharsets.UTF_8
                .newEncoder()
                .canEncode(text);
    }
}
