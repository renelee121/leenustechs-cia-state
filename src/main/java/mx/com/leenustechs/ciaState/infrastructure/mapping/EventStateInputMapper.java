package mx.com.leenustechs.ciaState.infrastructure.mapping;

import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;
import mx.com.leenustechs.ciaState.application.model.CommonModel;
import mx.com.leenustechs.ciaState.application.model.EventStateModel;
import mx.com.leenustechs.ciaState.domain.types.StepStatus;
import mx.com.leenustechs.ciaState.domain.types.StepType;
import mx.com.leenustechs.ciaState.domain.types.TransactionStatus;
import org.mapstruct.Mapper;
import org.mapstruct.Mapping;
import org.mapstruct.MappingConstants;
import org.mapstruct.Named;
import org.mapstruct.ReportingPolicy;
import tools.jackson.databind.JsonNode;

@Mapper(
    componentModel = MappingConstants.ComponentModel.SPRING,
    unmappedTargetPolicy = ReportingPolicy.ERROR
)
public interface EventStateInputMapper {

    @Named("copySteps")
    default Map<StepType, StepStatus> copySteps(Map<StepType, StepStatus> steps) {
        return steps == null ? null : new LinkedHashMap<>(steps);
    }

    @Mapping(target = "transactionId", source = "commonModel.transactionId")
    @Mapping(target = "producer", source = "commonModel.producer")
    @Mapping(target = "command", source = "commonModel.command")
    @Mapping(target = "payload", source = "commonModel.payload")

    @Mapping(target = "status", source = "status")
    @Mapping(target = "currentStage", source = "currentStage")
    @Mapping(target = "steps", source = "steps", qualifiedByName = "copySteps")
    @Mapping(target = "stepResults", ignore = true)
    @Mapping(target = "completedStages", ignore = true)
    @Mapping(target = "result", source = "result")
    @Mapping(target = "createdAt", source = "createdAt")
    @Mapping(target = "updatedAt", source = "updatedAt")
    EventStateModel toEventStateModel(
            CommonModel commonModel,
            TransactionStatus status,
            Integer currentStage,
            Map<StepType, StepStatus> steps,
            JsonNode result,
            Instant createdAt,
            Instant updatedAt
    );
}
