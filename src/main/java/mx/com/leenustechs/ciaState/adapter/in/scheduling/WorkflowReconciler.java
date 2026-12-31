package mx.com.leenustechs.ciaState.adapter.in.scheduling;

import io.micrometer.core.instrument.MeterRegistry;
import java.util.List;
import java.util.function.Consumer;
import lombok.extern.slf4j.Slf4j;
import mx.com.leenustechs.ciaState.application.port.in.WorkflowReconciliation;
import mx.com.leenustechs.ciaState.application.port.in.WorkflowReconciliation.Observer;
import org.springframework.scheduling.annotation.Scheduled;

@Slf4j
public class WorkflowReconciler {
    private static final String POLL_INTERVAL = "${workflows.reconciliation.poll-interval-ms:1000}";
    private static final String LEGACY_POLL_INTERVAL = "${workflows.reconciliation.legacy-poll-interval-ms:30000}";

    private final WorkflowReconciliation reconciliation;
    private final MeterRegistry metrics;

    public WorkflowReconciler(WorkflowReconciliation reconciliation, MeterRegistry metrics) {
        this.reconciliation = reconciliation;
        this.metrics = metrics;
    }

    @Scheduled(fixedDelayString = POLL_INTERVAL, initialDelayString = POLL_INTERVAL)
    public void expireStages() {
        run("expired", observer -> reconciliation.expireStages(observer));
    }

    @Scheduled(fixedDelayString = LEGACY_POLL_INTERVAL, initialDelayString = POLL_INTERVAL)
    public void initializeLegacyDeadlines() {
        run("legacy", observer -> reconciliation.initializeLegacyDeadlines(observer));
    }

    private void run(String scan, Consumer<Observer> action) {
        try {
            action.accept(new ScanMetrics(scan, metrics));
        } catch (RuntimeException failure) {
            metrics.counter("cia.workflows.reconciliation.scan.failures", "scan", scan).increment();
            log.warn("Workflow reconciliation scan unavailable. scan={}, failureType={}",
                    scan, failure.getClass().getSimpleName());
        }
    }

    private record ScanMetrics(String scan, MeterRegistry metrics) implements Observer {
        @Override
        public void rejected(List<String> transactionIds) {
            metrics.counter("cia.workflows.reconciliation.scan.rejected", "scan", scan).increment(transactionIds.size());
            for (String id : transactionIds) {
                log.warn("Skipping invalid workflow in reconciliation. transactionId={}", id);
            }
        }

        @Override
        public void reconciled(boolean changed) {
            count(changed ? "changed" : "unchanged");
        }

        @Override
        public void failed(String transactionId, RuntimeException failure) {
            count("failed");
            log.warn("Workflow reconciliation pending. transactionId={}, failureType={}",
                    transactionId, failure.getClass().getSimpleName());
        }

        private void count(String result) {
            metrics.counter("cia.workflows.reconciliation", "scan", scan, "result", result).increment();
        }
    }
}
