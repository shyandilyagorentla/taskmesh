package com.taskmesh.backend.observability;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.dao.DataAccessResourceFailureException;
import java.time.Instant;
import java.util.Map;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;
class AnalyticsMetricsTest {
    @SuppressWarnings("unchecked")
    @Test void preservesUnknownAndCachesSuccessfulSample() {
        var registry = new SimpleMeterRegistry();
        try {
            var reader = mock(AnalyticsReadService.class);
            ObjectProvider<MeterRegistry> provider = mock(ObjectProvider.class);
            when(provider.getIfAvailable()).thenReturn(registry);
            var snapshot = new AnalyticsReadService.Snapshot(Instant.now(), 3600, Map.of("queued", 7.0));
            when(reader.read()).thenReturn(snapshot);
            var metrics = new AnalyticsMetrics(reader, provider, false, 30);
            assertTrue(Double.isNaN(registry.get("taskmesh.analytics.queued").gauge().value()));
            assertSame(snapshot, metrics.refresh()); assertSame(snapshot, metrics.refresh());
            verify(reader, times(1)).read();
            assertEquals(7.0, registry.get("taskmesh.analytics.queued").gauge().value());
            assertTrue(Double.isNaN(registry.get("taskmesh.analytics.mean.elapsed.seconds").gauge().value()));
        } finally {
            registry.close();
        }
    }
    @SuppressWarnings("unchecked")
    @Test void invalidatesFailedRefreshRatherThanReportingZero() {
        var registry = new SimpleMeterRegistry();
        try {
            var reader = mock(AnalyticsReadService.class);
            ObjectProvider<MeterRegistry> provider = mock(ObjectProvider.class);
            when(provider.getIfAvailable()).thenReturn(registry);
            when(reader.read()).thenThrow(new DataAccessResourceFailureException("offline"));
            var metrics = new AnalyticsMetrics(reader, provider, false, 30);
            assertThrows(DataAccessResourceFailureException.class, metrics::refresh);
            assertEquals(0.0, registry.get("taskmesh.analytics.sample.valid").gauge().value());
            assertTrue(Double.isNaN(registry.get("taskmesh.analytics.queued").gauge().value()));
        } finally {
            registry.close();
        }
    }
}
