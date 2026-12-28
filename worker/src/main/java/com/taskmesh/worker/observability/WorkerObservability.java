package com.taskmesh.worker.observability;
import com.taskmesh.worker.execution.WorkerExecutionRuntime;
import com.taskmesh.worker.execution.WorkerHeartbeatRuntime;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.FunctionCounter;
import io.micrometer.core.instrument.binder.MeterBinder;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration(proxyBeanMethods = false)
public class WorkerObservability {
    @Bean
    MeterBinder taskmeshWorkerMeters(ObjectProvider<WorkerExecutionRuntime> execution,
            ObjectProvider<WorkerHeartbeatRuntime> heartbeat) {
        return registry -> {
            var runtime = execution.getIfAvailable();
            if (runtime != null) {
                Gauge.builder("taskmesh.worker.execution.occupied", runtime, r -> r.capacitySnapshot().occupiedExecutionSlots()).register(registry);
                Gauge.builder("taskmesh.worker.result.occupied", runtime, r -> r.capacitySnapshot().occupiedPendingResultSlots()).register(registry);
                Gauge.builder("taskmesh.worker.result.capacity", runtime, r -> r.capacitySnapshot().pendingResultCapacity()).register(registry);
                Gauge.builder("taskmesh.worker.accepting", runtime, r -> r.capacitySnapshot().acceptingWork() ? 1 : 0).register(registry);
            }
            var heart = heartbeat.getIfAvailable();
            if (heart != null) {
                FunctionCounter.builder("taskmesh.worker.heartbeat.publications", heart, r -> r.statistics().successfulPublications()).tag("outcome","success").register(registry);
                FunctionCounter.builder("taskmesh.worker.heartbeat.publications", heart, r -> r.statistics().failedPublications()).tag("outcome","failed").register(registry);
            }
        };
    }
}
