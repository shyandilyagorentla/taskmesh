package com.taskmesh.worker.observability;
import com.taskmesh.worker.execution.WorkerExecutionRuntime;
import com.taskmesh.worker.execution.WorkerHeartbeatRuntime;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.ObjectProvider;
import static org.mockito.Mockito.*;
import static org.junit.jupiter.api.Assertions.*;
class WorkerObservabilityTest {
    @SuppressWarnings("unchecked")
    @Test void readsCurrentCapacityAndHeartbeatWithoutPublishing() {
        ObjectProvider<WorkerExecutionRuntime> ep = mock(ObjectProvider.class);
        ObjectProvider<WorkerHeartbeatRuntime> hp = mock(ObjectProvider.class);
        var execution = mock(WorkerExecutionRuntime.class); var heartbeat = mock(WorkerHeartbeatRuntime.class);
        when(ep.getIfAvailable()).thenReturn(execution); when(hp.getIfAvailable()).thenReturn(heartbeat);
        when(execution.capacitySnapshot()).thenReturn(new WorkerExecutionRuntime.CapacitySnapshot(2,8,3,true));
        when(heartbeat.statistics()).thenReturn(new WorkerHeartbeatRuntime.Statistics(5,2,7,null));
        var registry = new SimpleMeterRegistry();
        try {
            new WorkerObservability().taskmeshWorkerMeters(ep,hp).bindTo(registry);
            assertEquals(6,registry.getMeters().size());
            assertEquals(2,registry.get("taskmesh.worker.execution.occupied").gauge().value());
            assertEquals(5,registry.get("taskmesh.worker.heartbeat.publications").tag("outcome","success").functionCounter().count());
            when(execution.capacitySnapshot()).thenReturn(new WorkerExecutionRuntime.CapacitySnapshot(0,8,1,false));
            assertEquals(0,registry.get("taskmesh.worker.accepting").gauge().value());
            verify(heartbeat,never()).start();
        } finally {
            registry.close();
        }
    }
}
