package mx.com.leenustechs.ciaState.application.model;

import mx.com.leenustechs.ciaState.application.dto.EventStateResponse;

public record StepTransitionResult(
        EventStateResponse state,
        boolean applied) {
}
