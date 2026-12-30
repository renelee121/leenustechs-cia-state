package mx.com.leenustechs.ciaState.application.port.in;

import java.util.Set;
import mx.com.leenustechs.ciaState.application.dto.CommonModelResponse;
import mx.com.leenustechs.ciaState.application.model.CommonModel;
import mx.com.leenustechs.ciaState.domain.types.OperationType;

public interface EventOperation {
    CommonModelResponse execute(CommonModel event);

    Set<OperationType> getEventTypes();
}
