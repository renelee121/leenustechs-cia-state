package mx.com.leenustechs.ciaState.application.port.in;

import mx.com.leenustechs.ciaState.application.dto.CommonModelResponse;
import mx.com.leenustechs.ciaState.application.model.CommonModel;

public interface CommandDispatcher {
    CommonModelResponse execute(CommonModel event);
}
