package mx.com.leenustechs.ciaState.infrastructure.config;

import io.micrometer.core.instrument.MeterRegistry;
import java.time.Clock;
import mx.com.leenustechs.ciaState.adapter.in.scheduling.WorkflowReconciler;
import mx.com.leenustechs.ciaState.application.port.in.EventStateService;
import mx.com.leenustechs.ciaState.application.port.in.WorkflowReconciliation;
import mx.com.leenustechs.ciaState.application.port.out.SagaStateStore;
import mx.com.leenustechs.ciaState.application.service.WorkflowReconciliationService;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration(proxyBeanMethods = false)
@ConditionalOnProperty(name = "workflows.reconciliation.enabled", havingValue = "true", matchIfMissing = true)
public class WorkflowReconciliationConfig {
    @Bean
    WorkflowReconciliationService workflowReconciliationService(SagaStateStore repository, EventStateService states,
            Clock clock, @Value("${workflows.reconciliation.batch-size:100}") int batchSize) {
        return new WorkflowReconciliationService(repository, states, clock, batchSize);
    }

    @Bean
    WorkflowReconciler workflowReconciler(WorkflowReconciliation reconciliation, MeterRegistry metrics) {
        return new WorkflowReconciler(reconciliation, metrics);
    }
}
