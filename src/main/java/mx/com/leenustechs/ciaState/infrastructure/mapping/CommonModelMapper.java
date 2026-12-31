package mx.com.leenustechs.ciaState.infrastructure.mapping;

import mx.com.leenustechs.ciaState.application.dto.CommonModelRequest;
import mx.com.leenustechs.ciaState.application.dto.CommonModelResponse;
import mx.com.leenustechs.ciaState.application.model.CommonModel;
import mx.com.leenustechs.ciaState.application.port.out.EventResponseMapper;
import mx.com.leenustechs.ciaState.domain.types.OperationType;
import org.mapstruct.Mapper;
import org.mapstruct.Mapping;
import org.mapstruct.MappingConstants;
import org.mapstruct.ReportingPolicy;

@Mapper(
        componentModel = MappingConstants.ComponentModel.SPRING,
        unmappedTargetPolicy = ReportingPolicy.ERROR
)
public interface CommonModelMapper extends EventResponseMapper {

    @Mapping(target = "transactionId", source = "transactionId")
    @Mapping(target = "producer", source = "producer")
    @Mapping(target = "command", source = "command")
    @Mapping(target = "payload", source = "request.payload")
    @Mapping(target = "eventId", ignore = true)
    @Mapping(target = "executionId", ignore = true)
    @Mapping(target = "stageIndex", ignore = true)
    @Mapping(target = "outcome", ignore = true)
    CommonModel toModel(
            CommonModelRequest request,
            String transactionId,
            String producer,
            OperationType command
    );

    @Override
    @Mapping(target = "status", ignore = true)
    CommonModelResponse toResponse(CommonModel model);
}
