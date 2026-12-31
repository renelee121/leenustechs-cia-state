package mx.com.leenustechs.ciaState.infrastructure.config;

import java.time.Clock;
import mx.com.leenustechs.ciaState.application.port.out.SagaStateStore;
import mx.com.leenustechs.ciaState.application.port.out.WorkflowDestinations;
import mx.com.leenustechs.ciaState.application.service.EventStateServiceImpl;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import tools.jackson.databind.ObjectMapper;

@Configuration
public class WorkflowRuntimeConfig {
    @Bean
    public Clock workflowClock() {
        return Clock.systemUTC();
    }

    @Bean
    public EventStateServiceImpl eventStateServiceImpl(SagaStateStore repository, ObjectMapper mapper,
            WorkflowDestinations destinations, Clock clock,
            @Value("${workflows.stage-timeout-seconds:300}") long timeoutSeconds) {
        return new EventStateServiceImpl(repository, mapper::readTree, destinations, clock, timeoutSeconds);
    }
}
