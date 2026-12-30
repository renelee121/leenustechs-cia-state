package mx.com.leenustechs.ciaState.application.port.in;

import java.util.List;
import mx.com.leenustechs.ciaState.application.dto.EventStateResponse;
import mx.com.leenustechs.ciaState.application.model.CommonModel;
import mx.com.leenustechs.ciaState.domain.workflow.WorkflowStage;

public interface EventStateService {
    EventStateResponse process(CommonModel event, List<WorkflowStage> workflow);
    EventStateResponse findByTransactionId(String transactionId);

    boolean reconcile(String transactionId);
}
