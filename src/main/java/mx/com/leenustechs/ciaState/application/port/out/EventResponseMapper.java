package mx.com.leenustechs.ciaState.application.port.out;

import mx.com.leenustechs.ciaState.application.dto.CommonModelResponse;
import mx.com.leenustechs.ciaState.application.model.CommonModel;

@FunctionalInterface
public interface EventResponseMapper {
    CommonModelResponse toResponse(CommonModel model);
}
