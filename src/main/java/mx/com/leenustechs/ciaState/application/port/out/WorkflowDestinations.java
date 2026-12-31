package mx.com.leenustechs.ciaState.application.port.out;

import mx.com.leenustechs.ciaState.domain.types.StepType;

public interface WorkflowDestinations {
    String forStep(StepType step);
    String finalResponse();
}
