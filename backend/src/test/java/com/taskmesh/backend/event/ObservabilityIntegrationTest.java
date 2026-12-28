package com.taskmesh.backend.event;
import com.taskmesh.backend.observability.AnalyticsReadService;
import com.taskmesh.common.domain.*;
import com.taskmesh.common.event.LifecycleEventPayloads;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.*;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.springframework.web.context.WebApplicationContext;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;
import java.time.Instant;
import java.util.UUID;
import static org.junit.jupiter.api.Assertions.*;
import static org.springframework.security.test.web.servlet.setup.SecurityMockMvcConfigurers.springSecurity;
import static org.springframework.security.test.web.servlet.request.SecurityMockMvcRequestPostProcessors.user;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

@SpringBootTest(properties={"management.endpoints.web.exposure.include=health,info,metrics,prometheus", "taskmesh.observability.sampling.enabled=false"})
@ActiveProfiles("test")
class ObservabilityIntegrationTest {
    @Autowired WebApplicationContext context;
    @Autowired AnalyticsReadService reader;
    @Autowired PlatformTransactionManager manager;
    MockMvc mvc;
    @BeforeEach void setup() { mvc = MockMvcBuilders.webAppContextSetup(context).apply(springSecurity()).build(); }
    @Test void readsConsistentDatabaseAggregates() {
        var sample = reader.read(); var values = sample.values();
        assertNotNull(sample.sampledAt()); assertEquals(3600, sample.windowSeconds()); assertEquals(30, values.size());
        assertEquals(values.get("completed_hour"), values.get("succeeded_hour") + values.get("cancelled_hour") + values.get("dead_lettered_hour"));
        assertTrue(values.get("expired_active_leases") <= values.get("active_leases"));
        assertTrue(values.get("eligible_active_jobs") <= values.get("eligible_capacity"));
    }
    @Test void protectsAnalyticsAndPrometheus() throws Exception {
        for (String path : new String[]{"/api/admin/analytics", "/actuator/prometheus", "/actuator/metrics"}) {
            mvc.perform(get(path)).andExpect(status().isUnauthorized());
            mvc.perform(get(path).with(user("viewer").roles("VIEWER"))).andExpect(status().isForbidden());
            mvc.perform(get(path).with(user("operator").roles("OPERATOR"))).andExpect(status().isForbidden());
        }
        mvc.perform(get("/api/admin/analytics").with(user("admin").roles("ADMIN"))).andExpect(status().isOk()).andExpect(jsonPath("$.windowSeconds").value(3600));
        mvc.perform(get("/actuator/prometheus").with(user("admin").roles("ADMIN"))).andExpect(status().isOk()).andExpect(content().string(org.hamcrest.Matchers.containsString("taskmesh_execution_lifecycle_events_total")));
    }
    @Test void realTransactionCommitAndRollbackAreDistinguished() {
        var registry = new SimpleMeterRegistry();
        try {
            var metrics = new ExecutionLifecycleMetrics(registry);
            var now = Instant.now();
            var payload = new LifecycleEventPayloads.ExecutionLifecycle(UUID.randomUUID(), 1L, null,
                    JobType.SIMULATION, JobPriority.NORMAL, TriggerType.MANUAL, ExecutionStatus.SUCCEEDED, 1, now, now.plusSeconds(1), 1L);
            var transaction = new TransactionTemplate(manager);
            transaction.setReadOnly(true);
            var counter = registry.get(ExecutionLifecycleMetrics.EVENT_METRIC).tag("event","succeeded").counter();
            transaction.executeWithoutResult(status -> { metrics.recordAfterCommit(EventType.EXECUTION_SUCCEEDED,payload); assertEquals(0.0,counter.count()); status.setRollbackOnly(); });
            assertEquals(0.0,counter.count());
            transaction.executeWithoutResult(status -> { metrics.recordAfterCommit(EventType.EXECUTION_SUCCEEDED,payload); assertEquals(0.0,counter.count()); });
            assertEquals(1.0,counter.count());
        } finally {
            registry.close();
        }
    }
}
