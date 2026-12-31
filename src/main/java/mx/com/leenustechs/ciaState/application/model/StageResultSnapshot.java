package mx.com.leenustechs.ciaState.application.model;

import java.util.Map;
import mx.com.leenustechs.ciaState.domain.types.StepType;
import tools.jackson.databind.JsonNode;

public record StageResultSnapshot(
        JsonNode inputPayload,
        Map<StepType, JsonNode> stepResults) {
}
