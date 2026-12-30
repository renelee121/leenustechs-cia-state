package mx.com.leenustechs.ciaState.application.usecase;

import java.util.List;
import mx.com.leenustechs.ciaState.application.dto.CommonModelResponse;
import mx.com.leenustechs.ciaState.application.dto.EventStateResponse;
import mx.com.leenustechs.ciaState.application.model.CommonModel;
import mx.com.leenustechs.ciaState.application.port.in.EventOperation;
import mx.com.leenustechs.ciaState.application.port.in.EventStateService;
import mx.com.leenustechs.ciaState.application.port.out.EventResponseMapper;
import mx.com.leenustechs.ciaState.domain.workflow.WorkflowStage;

public abstract class AbstractWorkflowUseCase implements EventOperation {
    private final EventResponseMapper eventResponseMapper;
    private final EventStateService eventStateService;

    protected AbstractWorkflowUseCase(EventResponseMapper eventResponseMapper, EventStateService eventStateService) {
        this.eventResponseMapper = eventResponseMapper;
        this.eventStateService = eventStateService;
    }

    protected abstract List<WorkflowStage> workflow();

    @Override
    public final CommonModelResponse execute(CommonModel event) {
        EventStateResponse state = eventStateService.process(event, workflow());
        CommonModelResponse response = eventResponseMapper.toResponse(event);
        response.setStatus(state.getStatus());
        return response;
    }
}
