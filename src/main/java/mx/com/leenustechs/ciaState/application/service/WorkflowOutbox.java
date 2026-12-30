package mx.com.leenustechs.ciaState.application.service;

import java.util.LinkedHashMap;
import mx.com.leenustechs.ciaState.application.model.CommonModel;
import mx.com.leenustechs.ciaState.application.model.EventStateEntity;
import mx.com.leenustechs.ciaState.application.model.OutboxEvent;
import mx.com.leenustechs.ciaState.application.port.out.WorkflowDestinations;
import mx.com.leenustechs.ciaState.application.util.OutboxEventId;
import mx.com.leenustechs.ciaState.domain.constant.WorkflowProducer;
import mx.com.leenustechs.ciaState.domain.types.EventOutcome;
import mx.com.leenustechs.ciaState.domain.types.StepType;
import mx.com.leenustechs.ciaState.domain.workflow.WorkflowStage;
import tools.jackson.databind.JsonNode;

final class WorkflowOutbox {
    private final WorkflowDestinations destinations;

    WorkflowOutbox(WorkflowDestinations destinations) {
        this.destinations = destinations;
    }

    void enqueueStage(EventStateEntity state, WorkflowStage stage) {
        for (StepType step : stage.steps()) {
            enqueue(state, state.getCurrentStage() + ":" + step.name(), destinations.forStep(step),
                    state.getPayload(), EventOutcome.SUCCESS);
        }
    }

    void enqueueFinal(EventStateEntity state, EventOutcome outcome) {
        state.setPendingOutbox(new LinkedHashMap<>());
        enqueue(state, "final", destinations.finalResponse(), state.getResult(), outcome);
    }

    void removeCompletedCommand(EventStateEntity state, int stage, StepType step) {
        if (state.getPendingOutbox() == null) {
            return;
        }
        var remaining = new LinkedHashMap<>(state.getPendingOutbox());

        remaining.remove(OutboxEventId.forSlot(state.getTransactionId(), executionId(state), stage + ":" + step.name()));
        state.setPendingOutbox(remaining);
        state.setOutboxPending(!remaining.isEmpty());
    }

    private String executionId(EventStateEntity state) {
        return state.getExecutionId() == null ? state.getTransactionId() : state.getExecutionId();
    }

    private void enqueue(EventStateEntity state, String slot, String topic, JsonNode payload, EventOutcome outcome) {
        String execution = executionId(state);
        String id = OutboxEventId.forSlot(state.getTransactionId(), execution, slot);
        CommonModel outgoing = new CommonModel(state.getTransactionId(), WorkflowProducer.STATE,
                state.getCommand(), payload == null ? null : payload.deepCopy());
        outgoing.setEventId(id);
        outgoing.setExecutionId(execution);
        outgoing.setStageIndex(state.getCurrentStage());
        outgoing.setOutcome(outcome);
        state.setPendingOutbox(state.getPendingOutbox() == null ? new LinkedHashMap<>()
                : new LinkedHashMap<>(state.getPendingOutbox()));
        state.getPendingOutbox().putIfAbsent(id,
                new OutboxEvent(id, topic, state.getTransactionId(), outgoing, state.getUpdatedAt()));
        state.setOutboxPending(!state.getPendingOutbox().isEmpty());
    }
}
