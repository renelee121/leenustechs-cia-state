package mx.com.leenustechs.ciaState.infrastructure.config;

import java.time.Clock;
import java.util.List;
import mx.com.leenustechs.ciaState.application.port.in.EventOperation;
import mx.com.leenustechs.ciaState.application.port.in.EventStateService;
import mx.com.leenustechs.ciaState.application.port.out.EventResponseMapper;
import mx.com.leenustechs.ciaState.application.port.out.SagaStateStore;
import mx.com.leenustechs.ciaState.application.port.out.WorkflowDestinations;
import mx.com.leenustechs.ciaState.application.service.CommandDispatcherServiceImpl;
import mx.com.leenustechs.ciaState.application.service.EventStateServiceImpl;
import mx.com.leenustechs.ciaState.application.usecase.LoginUseCase;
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

    @Bean
    public LoginUseCase loginUseCase(EventResponseMapper mapper, EventStateService service) {
        return new LoginUseCase(mapper, service);
    }

    @Bean
    public CommandDispatcherServiceImpl commandDispatcherServiceImpl(List<EventOperation> operations) {
        return new CommandDispatcherServiceImpl(operations);
    }
}
