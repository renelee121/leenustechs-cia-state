package mx.com.leenustechs.ciaState.application.port.in;

import mx.com.leenustechs.ciaState.application.dto.CommonModelResponse;
import mx.com.leenustechs.ciaState.application.model.CommonModel;

public interface CommandDispatcherService {
    public CommonModelResponse execute(CommonModel event);
}
