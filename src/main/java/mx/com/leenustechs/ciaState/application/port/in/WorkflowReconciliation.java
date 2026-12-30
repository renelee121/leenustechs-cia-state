package mx.com.leenustechs.ciaState.application.port.in;

import java.util.List;

public interface WorkflowReconciliation {
    void expireStages(Observer observer);

    void initializeLegacyDeadlines(Observer observer);

    interface Observer {
        void rejected(List<String> transactionIds);

        void reconciled(boolean changed);

        void failed(String transactionId, RuntimeException failure);
    }
}
