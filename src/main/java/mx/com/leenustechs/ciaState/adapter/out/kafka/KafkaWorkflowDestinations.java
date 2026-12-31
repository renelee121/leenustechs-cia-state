package mx.com.leenustechs.ciaState.adapter.out.kafka;

import mx.com.leenustechs.ciaState.application.port.out.KafkaTopic;
import mx.com.leenustechs.ciaState.application.port.out.WorkflowDestinations;
import mx.com.leenustechs.ciaState.domain.types.StepType;
import org.springframework.stereotype.Component;

@Component
public final class KafkaWorkflowDestinations implements WorkflowDestinations {
    @Override
    public String forStep(StepType step) {
        return switch (step) {
            case SECURITY -> KafkaTopic.LEENUSTECHS_CIA_SECURITY;
            case STUDENTS -> KafkaTopic.LEENUSTECHS_CIA_STUDENTS;
            case ASSETS -> KafkaTopic.LEENUSTECHS_CIA_ASSETS;
            case PREFERENCES -> KafkaTopic.LEENUSTECHS_CIA_PREFERENCES;
            case ROLES -> KafkaTopic.LEENUSTECHS_CIA_ROLES;
            case MODULES -> KafkaTopic.LEENUSTECHS_CIA_MODULES;
        };
    }

    @Override
    public String finalResponse() {
        return KafkaTopic.LEENUSTECHS_CIA_FINAL_RESPONSE;
    }
}
