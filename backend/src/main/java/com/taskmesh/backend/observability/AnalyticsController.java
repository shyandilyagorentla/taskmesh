package com.taskmesh.backend.observability;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.security.access.prepost.PreAuthorize;
import org.springframework.dao.DataAccessException;
import org.springframework.http.HttpStatus;
import org.springframework.web.server.ResponseStatusException;

@RestController
public class AnalyticsController {
    private final AnalyticsMetrics metrics;
    public AnalyticsController(AnalyticsMetrics metrics) { this.metrics = metrics; }
    @GetMapping("/api/admin/analytics")
    @PreAuthorize("hasRole('ADMIN')")
    public AnalyticsReadService.Snapshot snapshot() {
        try { return metrics.refresh(); }
        catch (DataAccessException failure) { throw new ResponseStatusException(HttpStatus.SERVICE_UNAVAILABLE, "Analytics unavailable"); }
    }
}
