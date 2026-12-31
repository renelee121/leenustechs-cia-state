package mx.com.leenustechs.ciaState.application.usecase;

import java.util.List;
import java.util.Set;
import mx.com.leenustechs.ciaState.application.port.in.EventStateService;
import mx.com.leenustechs.ciaState.application.port.out.EventResponseMapper;
import mx.com.leenustechs.ciaState.domain.types.OperationType;
import mx.com.leenustechs.ciaState.domain.types.StepType;
import mx.com.leenustechs.ciaState.domain.workflow.WorkflowStage;
import org.springframework.stereotype.Component;

@Component
public class LoginUseCase extends AbstractWorkflowUseCase {

    private static final List<WorkflowStage> WORKFLOW = List.of(
            WorkflowStage.single(StepType.SECURITY),
            WorkflowStage.parallel(
                    StepType.STUDENTS,
                    StepType.ASSETS,
                    StepType.PREFERENCES,
                    StepType.ROLES),
            WorkflowStage.single(StepType.MODULES));

    public LoginUseCase(
            EventResponseMapper eventResponseMapper,
            EventStateService eventStateService) {

        super(eventResponseMapper, eventStateService);
    }

    @Override
    protected List<WorkflowStage> workflow() {
        return WORKFLOW;
    }

    @Override
    public Set<OperationType> getEventTypes() {
        return Set.of(OperationType.LOGIN);
    }
}
