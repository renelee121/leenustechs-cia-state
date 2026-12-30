package mx.com.leenustechs.ciaState.application.service;

import java.time.Clock;
import java.time.Instant;
import java.util.EnumMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.function.Function;
import mx.com.leenustechs.ciaState.application.dto.EventStateResponse;
import mx.com.leenustechs.ciaState.application.exception.TransactionNotFoundException;
import mx.com.leenustechs.ciaState.application.model.CommonModel;
import mx.com.leenustechs.ciaState.application.model.EventStateEntity;
import mx.com.leenustechs.ciaState.application.model.StageResultSnapshot;
import mx.com.leenustechs.ciaState.application.port.in.EventStateService;
import mx.com.leenustechs.ciaState.application.port.out.SagaStateStore;
import mx.com.leenustechs.ciaState.application.port.out.WorkflowDestinations;
import mx.com.leenustechs.ciaState.domain.constant.WorkflowProducer;
import mx.com.leenustechs.ciaState.domain.types.EventOutcome;
import mx.com.leenustechs.ciaState.domain.types.StepStatus;
import mx.com.leenustechs.ciaState.domain.types.StepType;
import mx.com.leenustechs.ciaState.domain.types.TransactionStatus;
import mx.com.leenustechs.ciaState.domain.workflow.StageUtils;
import mx.com.leenustechs.ciaState.domain.workflow.WorkflowStage;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.JsonNodeFactory;

public class EventStateServiceImpl implements EventStateService {
    private final SagaStateStore eventStateRepository;
    private final Function<String, JsonNode> readResult;
    private final WorkflowOutbox outbox;
    private final StagePayloadAggregator aggregator = new StagePayloadAggregator();
    private final Clock clock;
    private final long stageTimeoutSeconds;

    public EventStateServiceImpl(SagaStateStore repository, Function<String, JsonNode> readResult,
            WorkflowDestinations destinations, Clock clock, long stageTimeoutSeconds) {
        if (stageTimeoutSeconds <= 0) throw new IllegalArgumentException("Stage timeout must be positive");
        try {
            clock.instant().plusSeconds(stageTimeoutSeconds).toEpochMilli();
        } catch (RuntimeException invalid) {
            throw new IllegalArgumentException("Stage timeout is outside the supported timestamp range");
        }
        this.eventStateRepository = repository;
        this.readResult = readResult;
        this.outbox = new WorkflowOutbox(destinations);
        this.clock = clock;
        this.stageTimeoutSeconds = stageTimeoutSeconds;
    }

    @Override
    public boolean reconcile(String transactionId) {
        Instant now = clock.instant();
        return eventStateRepository.updateAtomically(transactionId, current -> current.flatMap(state -> {
            if (state.getStatus() != TransactionStatus.PROCESSING) {
                if (state.getStageDeadlineAt() == null) return Optional.empty();
                state.setStageDeadlineAt(null);
                return Optional.of(state);
            }
            if (state.getStageDeadlineAt() == null) {
                state.setStageDeadlineAt(now.plusSeconds(stageTimeoutSeconds));
                return Optional.of(state);
            }
            if (!expired(state, now)) return Optional.empty();
            timeout(state, now);
            return Optional.of(state);
        })).applied();
    }

    private boolean expired(EventStateEntity state, Instant now) {
        return state.getStatus() == TransactionStatus.PROCESSING && state.getStageDeadlineAt() != null
                && !state.getStageDeadlineAt().isAfter(now);
    }

    private void timeout(EventStateEntity state, Instant now) {
        state.setUpdatedAt(now);
        if (state.getSteps() != null) {
            var steps = new EnumMap<StepType, StepStatus>(StepType.class);
            steps.putAll(state.getSteps());
            steps.replaceAll((step, status) -> status == StepStatus.PROCESSING ? StepStatus.ERROR : status);
            state.setSteps(steps);
        }
        fail(state, JsonNodeFactory.instance.objectNode().put("error_code", "STAGE_TIMEOUT")
                .put("error_message", "Workflow stage exceeded its deadline"));
    }

    @Override
    public EventStateResponse findByTransactionId(String transactionId) {
        return toResponse(eventStateRepository.findById(transactionId)
                .orElseThrow(() -> new TransactionNotFoundException(transactionId)));
    }

    @Override
    public EventStateResponse process(CommonModel event, List<WorkflowStage> workflow) {
        if (event == null) throw new IllegalArgumentException("Missing workflow event");
        event.validate();
        validate(event, workflow);
        if (WorkflowProducer.API.equals(event.getProducer()) && (event.getOutcome() == EventOutcome.FAILURE
                || event.getStageIndex() != null && event.getStageIndex() != 0)) {
            throw new IllegalArgumentException("Initial request must start at stage zero without a failure outcome");
        }
        Instant now = clock.instant();
        var update = eventStateRepository.updateAtomically(event.getTransactionId(), current ->
                WorkflowProducer.API.equals(event.getProducer())
                        ? startOrReplay(current, event, workflow, now)
                        : current.flatMap(state -> acceptResponse(state, event, workflow, now)));
        return toResponse(update.state().orElseThrow(() -> new TransactionNotFoundException(event.getTransactionId())));
    }

    private Optional<EventStateEntity> startOrReplay(Optional<EventStateEntity> current, CommonModel event,
            List<WorkflowStage> workflow, Instant now) {
        if (current.isEmpty()) {
            EventStateEntity created = create(event, workflow.getFirst(), now);
            outbox.enqueueStage(created, workflow.getFirst());
            return Optional.of(created);
        }
        EventStateEntity existing = current.get();
        validateReplay(existing, event);
        if (!expired(existing, now)) return Optional.empty();
        timeout(existing, now);
        return Optional.of(existing);
    }

    private Optional<EventStateEntity> acceptResponse(EventStateEntity state, CommonModel event,
            List<WorkflowStage> workflow, Instant now) {
        validateCorrelation(state, event);
        if (expired(state, now)) {
            timeout(state, now);
            return Optional.of(state);
        }
        StepType step = StepType.valueOf(event.getProducer());
        int index = StageUtils.findStageIndex(step, workflow);
        if (index < 0 || (event.getStageIndex() != null && event.getStageIndex() != index)) {
            throw new IllegalArgumentException("Response does not match its declared workflow stage");
        }
        if (!awaitingStep(state, index, step)) return Optional.empty();

        state.setUpdatedAt(now);
        state.setSteps(new EnumMap<>(state.getSteps()));
        if (isFailure(event)) {
            state.getSteps().put(step, StepStatus.ERROR);
            fail(state, event.getPayload());
            return Optional.of(state);
        }
        completeStep(state, event, index, step);
        advanceIfComplete(state, workflow, index, now);
        return Optional.of(state);
    }

    private boolean awaitingStep(EventStateEntity state, int index, StepType step) {
        if (state.getStatus() != TransactionStatus.PROCESSING || index < state.getCurrentStage()) {
            return false;
        }
        if (index != state.getCurrentStage() || state.getSteps() == null
                || !state.getSteps().containsKey(step)) {
            throw new IllegalArgumentException("Response belongs to an inactive workflow stage");
        }
        return state.getSteps().get(step) == StepStatus.PROCESSING;
    }

    private void completeStep(EventStateEntity state, CommonModel event, int index, StepType step) {
        state.getSteps().put(step, StepStatus.COMPLETE);
        outbox.removeCompletedCommand(state, index, step);
        state.setStepResults(state.getStepResults() == null ? new LinkedHashMap<>()
                : new LinkedHashMap<>(state.getStepResults()));
        state.getStepResults().put(resultKey(index, step), event.getPayload() == null
                ? "null" : event.getPayload().toString());
    }

    private void advanceIfComplete(EventStateEntity state, List<WorkflowStage> workflow, int index, Instant now) {
        WorkflowStage stage = workflow.get(index);
        if (!stage.steps().stream().allMatch(s -> state.getSteps().get(s) == StepStatus.COMPLETE)) {
            return;
        }
        JsonNode merged;
        try {
            Map<StepType, JsonNode> results = new EnumMap<>(StepType.class);
            for (StepType stageStep : stage.steps()) {
                results.put(stageStep, readResult.apply(state.getStepResults().get(resultKey(index, stageStep))));
            }
            merged = aggregator.aggregate(new StageResultSnapshot(state.getPayload(), results), stage);
        } catch (RuntimeException conflict) {

            fail(state, JsonNodeFactory.instance.objectNode()
                    .put("error_code", "INVALID_STAGE_RESULTS")
                    .put("error_message", "Stage results could not be combined"));
            return;
        }
        state.setCompletedStages(state.getCompletedStages() == null ? new LinkedHashMap<>()
                : new LinkedHashMap<>(state.getCompletedStages()));
        state.getCompletedStages().put(index, StepStatus.COMPLETE);
        state.setPayload(copy(merged));
        if (index + 1 == workflow.size()) {
            state.setStatus(TransactionStatus.COMPLETED);
            state.setStageDeadlineAt(null);
            state.setResult(copy(merged));
            outbox.enqueueFinal(state, EventOutcome.SUCCESS);
        } else {
            state.setCurrentStage(index + 1);
            state.setStageDeadlineAt(now.plusSeconds(stageTimeoutSeconds));
            state.setSteps(processing(workflow.get(index + 1)));
            outbox.enqueueStage(state, workflow.get(index + 1));
        }
    }

    private EventStateEntity create(CommonModel event, WorkflowStage first, Instant now) {
        EventStateEntity state = new EventStateEntity();
        state.setTransactionId(event.getTransactionId());
        state.setExecutionId(event.getExecutionId() == null ? event.getTransactionId() : event.getExecutionId());
        state.setProducer(WorkflowProducer.API);
        state.setCommand(event.getCommand());
        state.setInitialPayload(copy(event.getPayload()));
        state.setPayload(copy(event.getPayload()));
        state.setStatus(TransactionStatus.PROCESSING);
        state.setCurrentStage(0);
        state.setStageDeadlineAt(now.plusSeconds(stageTimeoutSeconds));
        state.setSteps(processing(first));
        state.setStepResults(new LinkedHashMap<>());
        state.setCompletedStages(new LinkedHashMap<>());
        state.setPendingOutbox(new LinkedHashMap<>());
        state.setCreatedAt(now);
        state.setUpdatedAt(now);
        return state;
    }

    private void fail(EventStateEntity state, JsonNode result) {
        state.setStatus(TransactionStatus.FAILED);
        state.setStageDeadlineAt(null);
        state.setResult(copy(result));
        outbox.enqueueFinal(state, EventOutcome.FAILURE);
    }

    private void validateReplay(EventStateEntity state, CommonModel event) {
        validateCorrelation(state, event);

        if (state.getExecutionId() != null && !Objects.equals(state.getInitialPayload(), event.getPayload())) {
            throw new IllegalArgumentException("Transaction ID already belongs to a different request");
        }
    }

    private void validateCorrelation(EventStateEntity state, CommonModel event) {
        if (state.getCommand() != event.getCommand()) {
            throw new IllegalArgumentException("Transaction command does not match");
        }
        String stored = state.getExecutionId() == null ? state.getTransactionId() : state.getExecutionId();
        String received = event.getExecutionId() == null ? event.getTransactionId() : event.getExecutionId();
        if (!Objects.equals(stored, received)) {
            throw new IllegalArgumentException("Workflow execution does not match");
        }
    }

    private void validate(CommonModel event, List<WorkflowStage> workflow) {
        StageUtils.validateWorkflow(workflow);
        if (!WorkflowProducer.API.equals(event.getProducer())) {
            StepType.valueOf(event.getProducer());
        }
    }

    private boolean isFailure(CommonModel event) {
        if (event.getOutcome() != null) return event.getOutcome() == EventOutcome.FAILURE;
        JsonNode p = event.getPayload();
        return p != null && (p.has("exception") || (p.has("error_code") && p.has("error_message")));
    }

    private Map<StepType, StepStatus> processing(WorkflowStage stage) {
        Map<StepType, StepStatus> steps = new EnumMap<>(StepType.class);
        stage.steps().forEach(step -> steps.put(step, StepStatus.PROCESSING));
        return steps;
    }

    private String resultKey(int stage, StepType step) { return stage + ":" + step.name(); }
    private JsonNode copy(JsonNode node) { return node == null ? null : node.deepCopy(); }

    private EventStateResponse toResponse(EventStateEntity state) {
        EventStateResponse response = new EventStateResponse();
        response.setTransactionId(state.getTransactionId());
        response.setCommand(state.getCommand());
        response.setStatus(state.getStatus());
        response.setCurrentStage(state.getCurrentStage());
        if (state.getSteps() != null) {
            Map<StepType, StepStatus> steps = new EnumMap<>(StepType.class);
            steps.putAll(state.getSteps());
            response.setSteps(steps);
        }
        response.setResult(copy(state.getResult()));
        return response;
    }
}
