package mx.com.leenustechs.ciaState.application.service;

import java.time.Clock;
import java.util.LinkedHashMap;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import mx.com.leenustechs.ciaState.application.model.EventStateEntity;
import mx.com.leenustechs.ciaState.application.model.OutboxEvent;
import mx.com.leenustechs.ciaState.application.port.in.OutboxDelivery;
import mx.com.leenustechs.ciaState.application.port.out.EventPublisher;
import mx.com.leenustechs.ciaState.application.port.out.SagaStateStore;
import mx.com.leenustechs.ciaState.application.port.out.WorkflowDestinations;
import mx.com.leenustechs.ciaState.domain.types.TransactionStatus;

public final class OutboxService implements OutboxDelivery {
    private final SagaStateStore repository;
    private final WorkflowDestinations destinations;
    private final EventPublisher producer;
    private final Clock clock;
    private final int batchSize;
    private final long sendTimeoutSeconds;
    private String cursor;

    public OutboxService(SagaStateStore repository, WorkflowDestinations destinations,
            EventPublisher producer, Clock clock, int batchSize, long sendTimeoutSeconds) {
        if (batchSize <= 0 || sendTimeoutSeconds <= 0) {
            throw new IllegalArgumentException("Outbox batch size and send timeout must be positive");
        }
        this.repository = Objects.requireNonNull(repository);
        this.destinations = Objects.requireNonNull(destinations);
        this.producer = Objects.requireNonNull(producer);
        this.clock = Objects.requireNonNull(clock);
        this.batchSize = batchSize;
        this.sendTimeoutSeconds = sendTimeoutSeconds;
    }

    @Override
    public synchronized void publishPending(Observer observer) {
        try {
            var page = repository.scanPendingOutbox(batchSize, cursor);
            cursor = page.nextCursor();
            observer.scanned(page);
            for (EventStateEntity workflow : page.workflows()) {
                if (workflow.getPendingOutbox() == null) continue;
                for (OutboxEvent event : workflow.getPendingOutbox().values()) {
                    deliver(workflow.getTransactionId(), event.id(), observer);
                }
            }
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
        } catch (Exception failure) {
            observer.scanFailed(failure.getClass().getSimpleName());
        }
    }

    private void deliver(String transactionId, String eventId, Observer observer) throws InterruptedException {
        try {
            var pending = currentIntent(transactionId, eventId);
            if (pending.isEmpty()) return;
            OutboxEvent authorized = pending.get();
            Runnable stopTimer = observer.startDeliveryTimer();
            try {
                producer.publish(authorized.topic(), authorized.key(), authorized.event(), authorized.id())
                        .get(sendTimeoutSeconds, TimeUnit.SECONDS);
                acknowledge(transactionId, authorized.id());
                observer.delivered();
            } finally {
                stopTimer.run();
            }
        } catch (InterruptedException interrupted) {
            observer.deliveryFailed(transactionId, eventId, interrupted.getClass(), false);
            throw interrupted;
        } catch (Exception failure) {
            observer.deliveryFailed(transactionId, eventId, failure.getClass(), isTimeout(failure));
        }
    }

    private boolean isTimeout(Throwable failure) {
        for (int depth = 0; failure != null && depth < 16; depth++, failure = failure.getCause()) {
            if (failure instanceof TimeoutException || producer.isTransportTimeout(failure)) return true;
        }
        return false;
    }

    private Optional<OutboxEvent> currentIntent(String transactionId, String eventId) {
        var confirmed = repository.updateAtomically(transactionId,
                current -> current.flatMap(this::removeObsoleteEvents)).state();
        return confirmed.flatMap(state -> {
            if (state.getPendingOutbox() == null) return Optional.empty();
            OutboxEvent event = state.getPendingOutbox().get(eventId);
            if (event == null) return Optional.empty();
            if (destinations.finalResponse().equals(event.topic())) {
                return terminal(state) ? Optional.of(event) : Optional.empty();
            }
            if (state.getStatus() != TransactionStatus.PROCESSING || expired(state)
                    || !Objects.equals(state.getCurrentStage(), event.event().getStageIndex())) {
                return Optional.empty();
            }
            return Optional.of(event);
        });
    }

    private Optional<EventStateEntity> removeObsoleteEvents(EventStateEntity state) {
        if (state.getPendingOutbox() == null) return Optional.empty();
        var remaining = new LinkedHashMap<>(state.getPendingOutbox());
        boolean removed = remaining.values().removeIf(event -> obsolete(state, event));
        if (!removed) return Optional.empty();
        state.setPendingOutbox(remaining);
        state.setOutboxPending(!remaining.isEmpty());
        return Optional.of(state);
    }

    private boolean expired(EventStateEntity state) {
        return state.getStageDeadlineAt() != null && !clock.instant().isBefore(state.getStageDeadlineAt());
    }

    private boolean obsolete(EventStateEntity state, OutboxEvent event) {
        if (destinations.finalResponse().equals(event.topic())) return false;
        return terminal(state) || (state.getStatus() == TransactionStatus.PROCESSING
                && state.getCurrentStage() != null && event.event().getStageIndex() != null
                && event.event().getStageIndex() < state.getCurrentStage());
    }

    private boolean terminal(EventStateEntity state) {
        return state.getStatus() == TransactionStatus.COMPLETED || state.getStatus() == TransactionStatus.FAILED;
    }

    private void acknowledge(String transactionId, String eventId) {
        repository.updateAtomically(transactionId, current -> current.flatMap(workflow -> {
            if (workflow.getPendingOutbox() == null || !workflow.getPendingOutbox().containsKey(eventId)) {
                return Optional.empty();
            }
            var remaining = new LinkedHashMap<>(workflow.getPendingOutbox());
            remaining.remove(eventId);
            workflow.setPendingOutbox(remaining);
            workflow.setOutboxPending(!remaining.isEmpty());
            return Optional.of(workflow);
        }));
    }
}
