package mx.com.leenustechs.ciaState.application.service;

import java.time.Clock;
import mx.com.leenustechs.ciaState.application.model.DeadlineCursor;
import mx.com.leenustechs.ciaState.application.model.EventStateEntity;
import mx.com.leenustechs.ciaState.application.port.in.EventStateService;
import mx.com.leenustechs.ciaState.application.port.in.WorkflowReconciliation;
import mx.com.leenustechs.ciaState.application.port.out.SagaStateStore;

public final class WorkflowReconciliationService implements WorkflowReconciliation {
    private final SagaStateStore repository;
    private final EventStateService states;
    private final Clock clock;
    private final int batchSize;
    private DeadlineCursor dueCursor;
    private String legacyCursor;

    public WorkflowReconciliationService(SagaStateStore repository, EventStateService states,
            Clock clock, int batchSize) {
        if (batchSize <= 0) {
            throw new IllegalArgumentException("Reconciliation batch size must be positive");
        }
        this.repository = repository;
        this.states = states;
        this.clock = clock;
        this.batchSize = batchSize;
    }

    @Override
    public void expireStages(Observer observer) {
        var now = clock.instant();
        if (dueCursor != null && dueCursor.deadlineMillis() > now.toEpochMilli()) {
            dueCursor = null;
        }
        var page = repository.scanExpiredWorkflows(now, batchSize, dueCursor);
        dueCursor = page.nextCursor();
        observer.rejected(page.rejectedWorkflowIds());
        for (EventStateEntity state : page.workflows()) {
            if (Thread.currentThread().isInterrupted()) return;
            reconcile(state.getTransactionId(), observer);
        }
    }

    @Override
    public void initializeLegacyDeadlines(Observer observer) {
        var page = repository.scanProcessingWorkflows(batchSize, legacyCursor);
        legacyCursor = page.nextCursor();
        observer.rejected(page.rejectedWorkflowIds());
        for (EventStateEntity state : page.workflows()) {
            if (Thread.currentThread().isInterrupted()) return;
            if (state.getStageDeadlineAt() == null) {
                reconcile(state.getTransactionId(), observer);
            }
        }
    }

    private void reconcile(String transactionId, Observer observer) {
        try {
            observer.reconciled(states.reconcile(transactionId));
        } catch (RuntimeException failure) {
            observer.failed(transactionId, failure);
        }
    }
}
