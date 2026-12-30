package mx.com.leenustechs.ciaState.infrastructure.mapping;

import java.util.EnumMap;
import mx.com.leenustechs.ciaState.application.dto.EventStateResponse;
import mx.com.leenustechs.ciaState.application.model.EventStateEntity;
import mx.com.leenustechs.ciaState.application.model.EventStateModel;
import mx.com.leenustechs.ciaState.domain.types.StepType;
import org.mapstruct.AfterMapping;
import org.mapstruct.Mapper;
import org.mapstruct.Mapping;
import org.mapstruct.MappingConstants;
import org.mapstruct.MappingTarget;
import org.mapstruct.ReportingPolicy;
import tools.jackson.databind.node.ObjectNode;

@Mapper(componentModel = MappingConstants.ComponentModel.SPRING, unmappedTargetPolicy = ReportingPolicy.ERROR)
public interface EventStateModelMapper {

    EventStateModel toModel(EventStateEntity entity);

    EventStateResponse toResponse(EventStateModel model);

    @Mapping(target = "executionId", ignore = true)
    @Mapping(target = "initialPayload", ignore = true)
    @Mapping(target = "pendingOutbox", ignore = true)
    @Mapping(target = "outboxPending", ignore = true)
    @Mapping(target = "stageDeadlineAt", ignore = true)
    EventStateEntity toEntity(EventStateModel model);

    @Mapping(target = "executionId", ignore = true)
    @Mapping(target = "initialPayload", ignore = true)
    @Mapping(target = "pendingOutbox", ignore = true)
    @Mapping(target = "outboxPending", ignore = true)
    @Mapping(target = "payload", ignore = true)
    @Mapping(target = "steps", ignore = true)
    @Mapping(target = "completedStages", ignore = true)
    @Mapping(target = "stepResults", ignore = true)
    @Mapping(target = "createdAt", ignore = true)
    @Mapping(target = "stageDeadlineAt", ignore = true)
    void updateFromModel(
            EventStateModel source,
            @MappingTarget EventStateEntity target);

    default void mergePayload(
            EventStateModel source,
            @MappingTarget EventStateEntity target) {
        if (source.getPayload() == null) {
            return;
        }

        if (target.getPayload() == null) {
            target.setPayload(source.getPayload().deepCopy());
            return;
        }

        if (target.getPayload().isObject()
                && source.getPayload().isObject()) {

            ((ObjectNode) target.getPayload())
                    .setAll((ObjectNode) source.getPayload());
        }
    }

    default void mergeSteps(
            EventStateModel source,
            @MappingTarget EventStateEntity target) {
        if (source.getSteps() == null) {
            return;
        }

        if (target.getSteps() == null) {
            target.setSteps(new EnumMap<>(StepType.class));
        }

        target.getSteps().putAll(source.getSteps());
    }

    @AfterMapping
    default void afterMapping(
            EventStateModel source,
            @MappingTarget EventStateEntity target) {

        mergePayload(source, target);
        mergeSteps(source, target);
    }
}
