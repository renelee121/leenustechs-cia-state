package mx.com.leenustechs.ciaState.application.model;

import java.util.Optional;

public record AtomicStateUpdate(
        boolean applied,
        Optional<EventStateEntity> state) {
}
