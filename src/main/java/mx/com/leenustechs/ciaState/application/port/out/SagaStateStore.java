package mx.com.leenustechs.ciaState.application.port.out;

import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.function.Function;
import mx.com.leenustechs.ciaState.application.model.AtomicStateUpdate;
import mx.com.leenustechs.ciaState.application.model.DeadlineCursor;
import mx.com.leenustechs.ciaState.application.model.EventStateEntity;
import mx.com.leenustechs.ciaState.application.model.OutboxPage;
import mx.com.leenustechs.ciaState.application.model.WorkflowDeadlinePage;
import mx.com.leenustechs.ciaState.application.model.WorkflowPage;

public interface SagaStateStore {

    Optional<EventStateEntity> findById(String transactionId);

    default List<EventStateEntity> findWithPendingOutbox(int limit) {
        return scanPendingOutbox(limit, null).workflows();
    }

    default List<EventStateEntity> findWithPendingOutbox(int limit, String afterTransactionId) {
        return scanPendingOutbox(limit, afterTransactionId).workflows();
    }

    OutboxPage scanPendingOutbox(int limit, String afterTransactionId);

    WorkflowDeadlinePage scanExpiredWorkflows(Instant cutoff, int limit, DeadlineCursor after);

    WorkflowPage scanProcessingWorkflows(int limit, String afterTransactionId);

    AtomicStateUpdate updateAtomically(
            String transactionId,
            Function<Optional<EventStateEntity>, Optional<EventStateEntity>> mutation);
}
