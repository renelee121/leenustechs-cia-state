package mx.com.leenustechs.ciaState.infrastructure.config;

import io.micrometer.core.instrument.MeterRegistry;
import java.time.Clock;
import mx.com.leenustechs.ciaState.adapter.in.scheduling.OutboxPublisher;
import mx.com.leenustechs.ciaState.application.port.in.OutboxDelivery;
import mx.com.leenustechs.ciaState.application.port.out.EventPublisher;
import mx.com.leenustechs.ciaState.application.port.out.SagaStateStore;
import mx.com.leenustechs.ciaState.application.port.out.WorkflowDestinations;
import mx.com.leenustechs.ciaState.application.service.OutboxService;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration(proxyBeanMethods = false)
@ConditionalOnProperty(name = "outbox.enabled", havingValue = "true", matchIfMissing = true)
public class OutboxDeliveryConfig {
    @Bean
    OutboxService outboxService(SagaStateStore repository, WorkflowDestinations destinations,
            EventPublisher producer, Clock clock,
            @Value("${outbox.batch-size:100}") int batchSize,
            @Value("${outbox.send-timeout-seconds:15}") long sendTimeoutSeconds) {
        return new OutboxService(repository, destinations, producer, clock, batchSize, sendTimeoutSeconds);
    }

    @Bean
    OutboxPublisher outboxPublisher(OutboxDelivery delivery, MeterRegistry meters, Clock clock) {
        return new OutboxPublisher(delivery, meters, clock);
    }
}
