package mx.com.leenustechs.ciaState.application.service;

import java.util.HashMap;
import java.util.Map;
import mx.com.leenustechs.ciaState.application.model.StageResultSnapshot;
import mx.com.leenustechs.ciaState.domain.types.StepType;
import mx.com.leenustechs.ciaState.domain.workflow.WorkflowStage;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.JsonNodeFactory;
import tools.jackson.databind.node.ObjectNode;

public final class StagePayloadAggregator {
    public JsonNode aggregate(
            StageResultSnapshot snapshot,
            WorkflowStage stage) {

        JsonNode inputPayload = snapshot.inputPayload();

        if (!stage.isParallel()) {
            StepType step = stage.steps().getFirst();
            JsonNode stepResult = snapshot.stepResults().get(step);

            if (stepResult == null) {
                throw new IllegalStateException(
                        "Missing result for completed step: " + step);
            }

            return mergeSingleResult(inputPayload, stepResult, step);
        }

        ObjectNode baseline = parallelBaseline(inputPayload);
        ObjectNode merged = baseline.deepCopy();
        Map<String, StepType> owners = new HashMap<>();

        for (StepType step : stage.steps()) {
            JsonNode stepResult = snapshot.stepResults().get(step);

            if (stepResult == null) {
                throw new IllegalStateException(
                        "Missing result for completed parallel step: " + step);
            }

            if (stepResult.isNull()) {
                continue;
            }

            if (!stepResult.isObject()) {
                throw new IllegalStateException(
                        "Parallel step result must be a JSON object. step="
                                + step);
            }

            mergeObject(
                    merged,
                    baseline,
                    (ObjectNode) stepResult,
                    owners,
                    step,
                    "");
        }

        return merged;
    }

    private ObjectNode parallelBaseline(JsonNode inputPayload) {
        if (inputPayload == null || inputPayload.isNull()) {
            return JsonNodeFactory.instance.objectNode();
        }
        if (!inputPayload.isObject()) {
            throw new IllegalStateException(
                    "Parallel stage input payload must be a JSON object");
        }
        return ((ObjectNode) inputPayload).deepCopy();
    }

    private JsonNode mergeSingleResult(
            JsonNode inputPayload,
            JsonNode stepResult,
            StepType step) {
        if (stepResult.isNull()) {
            return inputPayload == null
                    ? null
                    : inputPayload.deepCopy();
        }

        if (inputPayload == null || inputPayload.isNull()) {
            return stepResult.deepCopy();
        }

        if (inputPayload.isObject() && stepResult.isObject()) {
            ObjectNode baseline = ((ObjectNode) inputPayload).deepCopy();
            ObjectNode merged = baseline.deepCopy();

            mergeObject(
                    merged,
                    baseline,
                    (ObjectNode) stepResult,
                    new HashMap<>(),
                    step,
                    "");

            return merged;
        }

        return stepResult.deepCopy();
    }

    private void mergeObject(
            ObjectNode target,
            ObjectNode baseline,
            ObjectNode incoming,
            Map<String, StepType> owners,
            StepType sourceStep,
            String prefix) {

        for (Map.Entry<String, JsonNode> property : incoming.properties()) {
            String name = property.getKey();
            String path = prefix.isEmpty() ? name : prefix + "." + name;

            JsonNode baseValue = baseline.get(name);
            JsonNode incomingValue = property.getValue();

            if (baseValue != null && baseValue.equals(incomingValue)) {
                continue;
            }

            mergeProperty(target, name, baseValue, incomingValue, owners, sourceStep, path);
        }
    }

    private void mergeProperty(ObjectNode target, String name, JsonNode baseValue, JsonNode incomingValue,
            Map<String, StepType> owners, StepType sourceStep, String path) {
        JsonNode currentValue = target.get(name);
        if (incomingValue.isObject() && (baseValue == null || baseValue.isObject())) {
            ObjectNode baseObject = baseValue == null
                    ? JsonNodeFactory.instance.objectNode() : (ObjectNode) baseValue;
            ObjectNode nested;
            if (unchanged(currentValue, baseValue)) {
                nested = baseObject.deepCopy();
                target.set(name, nested);
            } else if (currentValue.isObject()) {
                nested = (ObjectNode) currentValue;
            } else {
                throw mergeConflict(path, owners.get(path), sourceStep);
            }
            mergeObject(nested, baseObject, (ObjectNode) incomingValue, owners, sourceStep, path);
        } else if (unchanged(currentValue, baseValue)) {
            target.set(name, incomingValue.deepCopy());
            owners.put(path, sourceStep);
        } else if (!currentValue.equals(incomingValue)) {
            throw mergeConflict(path, owners.get(path), sourceStep);
        }
    }

    private boolean unchanged(JsonNode currentValue, JsonNode baseValue) {
        return currentValue == null || (baseValue != null && currentValue.equals(baseValue));
    }

    private IllegalStateException mergeConflict(
            String path,
            StepType previousStep,
            StepType incomingStep) {

        String previous =
                previousStep == null
                        ? "another parallel step"
                        : previousStep.name();

        return new IllegalStateException(
                "Conflicting parallel results at path '%s': %s vs %s"
                        .formatted(path, previous, incomingStep.name()));
    }

}
