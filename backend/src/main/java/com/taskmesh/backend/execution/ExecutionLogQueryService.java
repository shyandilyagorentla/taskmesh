package com.taskmesh.backend.execution;

import com.taskmesh.backend.entity.ExecutionLog;

import com.taskmesh.common.domain.LogLevel;
import com.taskmesh.common.execution.ExecutionLogSanitizer;

import jakarta.persistence.EntityManager;
import jakarta.persistence.criteria.Predicate;

import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;

/**
 * Internal read-only execution log query boundary.
 *
 * Callers must establish execution access before
 * invoking this service. Numeric execution row IDs
 * are internal identifiers, not authorization tokens.
 */
@Service
public class ExecutionLogQueryService {

    public static final int MAX_PAGE = 1000;

    public static final int MAX_SIZE = 100;

    private static final Instant MIN_TIMESTAMP =
            Instant.parse("0001-01-01T00:00:00Z");

    private static final Instant MAX_TIMESTAMP =
            Instant.parse("9999-12-31T23:59:59.999999Z");

    private final EntityManager entityManager;

    public ExecutionLogQueryService(
            EntityManager entityManager
    ) {

        this.entityManager = entityManager;
    }

    /**
     * Time interval semantics: [from, to).
     *
     * PostgreSQL stores timestamps at microsecond
     * precision. Reject finer precision rather than
     * silently rounding a filter boundary.
     */
    public record Filter(

            int page,

            int size,

            LogLevel level,

            Long attemptId,

            Instant from,

            Instant to

    ) {

        public Filter {

            if (page < 0
                    || page > MAX_PAGE

                    || size < 1
                    || size > MAX_SIZE

                    || attemptId != null
                        && attemptId <= 0) {

                throw ExecutionApiException.invalidQuery();
            }

            validateTimestamp(from);
            validateTimestamp(to);

            if (from != null

                    && to != null

                    && !from.isBefore(to)) {

                throw ExecutionApiException.invalidQuery();
            }
        }
    }

    public record LogEntry(

            UUID logId,

            Long attemptId,

            LogLevel level,

            String source,

            String message,

            Map<String, Object> context,

            UUID correlationId,

            Instant loggedAt

    ) {}

    public record LogSlice(

            List<LogEntry> content,

            int page,

            int size,

            boolean hasNext,

            boolean hasPrevious

    ) {

        public LogSlice {

            content = List.copyOf(content);
        }
    }

    @Transactional(
            readOnly = true,
            timeout = 5
    )
    public LogSlice query(

            long executionRowId,

            Filter filter

    ) {

        if (executionRowId <= 0 || filter == null) {

            throw ExecutionApiException.invalidQuery();
        }

        var builder =
                entityManager.getCriteriaBuilder();

        var query =
                builder.createQuery(ExecutionLog.class);

        var log =
                query.from(ExecutionLog.class);

        List<Predicate> predicates =
                new ArrayList<>();

        /*
         * Execution scope is mandatory, regardless
         * of any other supplied filter.
         */
        predicates.add(
                builder.equal(
                        log.<Long>get("executionId"),
                        executionRowId
                )
        );

        if (filter.level() != null) {

            predicates.add(
                    builder.equal(
                            log.<LogLevel>get("logLevel"),
                            filter.level()
                    )
            );
        }

        if (filter.attemptId() != null) {

            predicates.add(
                    builder.equal(
                            log.<Long>get("attemptId"),
                            filter.attemptId()
                    )
            );
        }

        if (filter.from() != null) {

            predicates.add(
                    builder.greaterThanOrEqualTo(
                            log.<Instant>get("loggedAt"),
                            filter.from()
                    )
            );
        }

        if (filter.to() != null) {

            predicates.add(
                    builder.lessThan(
                            log.<Instant>get("loggedAt"),
                            filter.to()
                    )
            );
        }

        query.select(log);

        query.where(
                predicates.toArray(Predicate[]::new)
        );

        /*
         * A unique row-ID tie-breaker ensures
         * deterministic ordering for equal timestamps.
         */
        query.orderBy(
                builder.asc(log.get("loggedAt")),
                builder.asc(log.get("id"))
        );

        int offset = Math.multiplyExact(
                filter.page(),
                filter.size()
        );

        var records = entityManager
                .createQuery(query)
                .setFirstResult(offset)
                .setMaxResults(filter.size() + 1)
                .getResultList();

        boolean hasNext =
                records.size() > filter.size();

        List<LogEntry> content = records.stream()

                .limit(filter.size())

                .map(ExecutionLogQueryService::toEntry)

                .toList();

        return new LogSlice(

                content,

                filter.page(),

                filter.size(),

                hasNext,

                filter.page() > 0
        );
    }

    private static LogEntry toEntry(
            ExecutionLog log
    ) {

        /*
         * Defense in depth for historical entries.
         * Sanitization does not mutate stored rows.
         */
        return new LogEntry(

                log.getLogId(),

                log.getAttemptId(),

                log.getLogLevel(),

                ExecutionLogSanitizer.sanitizeSource(
                        log.getSource()
                ),

                ExecutionLogSanitizer.sanitizeMessage(
                        log.getMessage()
                ),

                ExecutionLogSanitizer.sanitizeContext(
                        log.getContext()
                ),

                log.getCorrelationId(),

                log.getLoggedAt()
        );
    }

    private static void validateTimestamp(
            Instant timestamp
    ) {

        if (timestamp == null) {

            return;
        }

        if (timestamp.isBefore(MIN_TIMESTAMP)

                || timestamp.isAfter(MAX_TIMESTAMP)

                || timestamp.getNano() % 1000 != 0) {

            throw ExecutionApiException.invalidQuery();
        }
    }
}
