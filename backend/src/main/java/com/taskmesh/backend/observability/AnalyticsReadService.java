package com.taskmesh.backend.observability;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import java.util.LinkedHashMap;
import java.util.Collections;
import java.util.Map;
import java.time.Instant;
import java.time.OffsetDateTime;

@Service
public class AnalyticsReadService {
    public record Snapshot(Instant sampledAt, int windowSeconds, Map<String, Double> values) {
        public Snapshot { values = Collections.unmodifiableMap(new LinkedHashMap<>(values)); }
    }
    static final String[] KEYS = {"queued", "due_scheduled", "due_retries", "running", "cancel_requested", "completed_hour", "succeeded_hour", "cancelled_hour", "dead_lettered_hour", "mean_elapsed_seconds", "oldest_queue_seconds", "attempt_failed_hour", "attempt_timed_out_hour", "attempt_abandoned_hour", "attempt_succeeded_hour", "attempt_mean_seconds", "workers_registered", "workers_online_busy", "workers_draining", "workers_offline_unhealthy", "durable_active_jobs", "durable_total_capacity", "eligible_active_jobs", "eligible_capacity", "heartbeat_overdue", "active_leases", "expired_active_leases", "outbox_pending", "outbox_processing", "outbox_failed"};
    private final JdbcTemplate jdbc;
    public AnalyticsReadService(JdbcTemplate jdbc) { this.jdbc = jdbc; }

    @Transactional(readOnly = true, timeout = 5)
    public Snapshot read() {
        return jdbc.queryForObject(SQL, (rs, row) -> {
            Map<String, Double> values = new LinkedHashMap<>();
            for (String key : KEYS) {
                double value = rs.getDouble(key);
                values.put(key, rs.wasNull() ? null : value);
            }
            return new Snapshot(rs.getObject("sampled_at", OffsetDateTime.class).toInstant(), 3600, values);
        });
    }
    static final String SQL = """
        WITH t AS (SELECT statement_timestamp() AS sampled_at),
        e AS (
          SELECT count(*) FILTER (WHERE status='QUEUED') AS queued,
            count(*) FILTER (WHERE status='SCHEDULED' AND available_at <= t.sampled_at) AS due_scheduled,
            count(*) FILTER (WHERE status='RETRY_SCHEDULED' AND next_retry_at <= t.sampled_at) AS due_retries,
            count(*) FILTER (WHERE status='RUNNING') AS running,
            count(*) FILTER (WHERE status='CANCEL_REQUESTED') AS cancel_requested,
            count(*) FILTER (WHERE completed_at > t.sampled_at - interval '1 hour' AND completed_at <= t.sampled_at AND status IN ('SUCCEEDED','CANCELLED','DEAD_LETTER')) AS completed_hour,
            count(*) FILTER (WHERE completed_at > t.sampled_at - interval '1 hour' AND completed_at <= t.sampled_at AND status='SUCCEEDED') AS succeeded_hour,
            count(*) FILTER (WHERE completed_at > t.sampled_at - interval '1 hour' AND completed_at <= t.sampled_at AND status='CANCELLED') AS cancelled_hour,
            count(*) FILTER (WHERE completed_at > t.sampled_at - interval '1 hour' AND completed_at <= t.sampled_at AND status='DEAD_LETTER') AS dead_lettered_hour,
            avg(extract(epoch FROM completed_at-scheduled_at)) FILTER (WHERE completed_at > t.sampled_at - interval '1 hour' AND completed_at <= t.sampled_at AND completed_at >= scheduled_at AND status IN ('SUCCEEDED','CANCELLED','DEAD_LETTER')) AS mean_elapsed_seconds,
            max(greatest(0,extract(epoch FROM t.sampled_at-available_at))) FILTER (WHERE status='QUEUED') AS oldest_queue_seconds
          FROM job_executions CROSS JOIN t
        ), a AS (
          SELECT count(*) FILTER (WHERE status='FAILED') AS attempt_failed_hour,
            count(*) FILTER (WHERE status='TIMED_OUT') AS attempt_timed_out_hour,
            count(*) FILTER (WHERE status='ABANDONED') AS attempt_abandoned_hour,
            count(*) FILTER (WHERE status='SUCCEEDED') AS attempt_succeeded_hour,
            avg(duration_ms / 1000.0) AS attempt_mean_seconds
          FROM execution_attempts CROSS JOIN t
          WHERE completed_at > t.sampled_at - interval '1 hour' AND completed_at <= t.sampled_at
        ), w AS (
          SELECT count(*) AS workers_registered,
            count(*) FILTER (WHERE status IN ('ONLINE','BUSY')) AS workers_online_busy,
            count(*) FILTER (WHERE status='DRAINING') AS workers_draining,
            count(*) FILTER (WHERE status IN ('OFFLINE','UNHEALTHY')) AS workers_offline_unhealthy,
            coalesce(sum(active_jobs),0) AS durable_active_jobs,
            coalesce(sum(max_concurrent_jobs),0) AS durable_total_capacity,
            coalesce(sum(active_jobs) FILTER (WHERE status IN ('ONLINE','BUSY')),0) AS eligible_active_jobs,
            coalesce(sum(max_concurrent_jobs) FILTER (WHERE status IN ('ONLINE','BUSY')),0) AS eligible_capacity,
            count(*) FILTER (WHERE status IN ('ONLINE','BUSY','DRAINING') AND
              (last_heartbeat_at IS NULL OR last_heartbeat_at < t.sampled_at - heartbeat_interval_seconds * interval '3 seconds')) AS heartbeat_overdue
          FROM workers CROSS JOIN t
        ), l AS (
          SELECT count(*) FILTER (WHERE status='ACTIVE') AS active_leases,
            count(*) FILTER (WHERE status='ACTIVE' AND expires_at <= t.sampled_at) AS expired_active_leases
          FROM execution_leases CROSS JOIN t
        ), o AS (
          SELECT count(*) FILTER (WHERE status='PENDING') AS outbox_pending,
            count(*) FILTER (WHERE status='PROCESSING') AS outbox_processing,
            count(*) FILTER (WHERE status='FAILED') AS outbox_failed FROM outbox_events
        ) SELECT t.sampled_at, e.*, a.*, w.*, l.*, o.* FROM t CROSS JOIN e CROSS JOIN a CROSS JOIN w CROSS JOIN l CROSS JOIN o
        """;
}
