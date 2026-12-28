package com.taskmesh.backend.observability;

import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import java.time.Instant;
import java.time.Duration;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

@Component
public class AnalyticsMetrics {
    private final AnalyticsReadService reader;
    private final boolean enabled;
    private final int interval;
    private volatile AnalyticsReadService.Snapshot last;
    private volatile boolean valid;
    private ScheduledExecutorService executor;
    public AnalyticsMetrics(AnalyticsReadService reader, ObjectProvider<MeterRegistry> provider,
            @Value("${taskmesh.observability.sampling.enabled:false}") boolean enabled,
            @Value("${taskmesh.observability.sampling.interval-seconds:30}") int interval) {
        if (interval < 10 || interval > 300) throw new IllegalArgumentException("Invalid analytics sample interval");
        this.reader = reader;
        this.enabled = enabled;
        this.interval = interval;
        var registry = provider.getIfAvailable();
        if (registry != null) {
            for (String key : AnalyticsReadService.KEYS) {
                Gauge.builder("taskmesh.analytics." + key.replace('_','.'), this, state -> state.value(key)).register(registry);
            }
            Gauge.builder("taskmesh.analytics.sample.age.seconds", this, AnalyticsMetrics::age).register(registry);
            Gauge.builder("taskmesh.analytics.sample.valid", this, state -> state.fresh() ? 1 : 0).register(registry);
        }
    }
    @PostConstruct
    void start() {
        if (enabled) {
            executor = Executors.newSingleThreadScheduledExecutor(r -> {
                Thread thread = new Thread(r, "taskmesh-analytics-sampler"); thread.setDaemon(true); return thread;
            });
            executor.scheduleWithFixedDelay(() -> { try { refresh(); } catch (RuntimeException ignored) { } }, 0, interval, TimeUnit.SECONDS);
        }
    }
    @PreDestroy
    void stop() { if (executor != null) executor.shutdownNow(); }
    public synchronized AnalyticsReadService.Snapshot refresh() {
        if (fresh() && age() < interval) return last;
        try { last = reader.read(); valid = true; return last; }
        catch (RuntimeException failure) { valid = false; throw failure; }
    }
    private double age() {
        var sample = last;
        return sample == null ? Double.NaN : Math.max(0, Duration.between(sample.sampledAt(), Instant.now()).toMillis()/1000.0);
    }
    private boolean fresh() { return valid && last != null && age() <= interval * 2.0; }
    private double value(String key) {
        var sample = last;
        if (sample == null || !fresh()) return Double.NaN;
        Double value = sample.values().get(key);
        return value == null ? Double.NaN : value;
    }
}
