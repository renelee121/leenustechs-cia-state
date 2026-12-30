package mx.com.leenustechs.ciaState.adapter.in.scheduling;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import java.time.Clock;
import java.time.Instant;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import lombok.extern.slf4j.Slf4j;
import mx.com.leenustechs.ciaState.application.model.EventStateEntity;
import mx.com.leenustechs.ciaState.application.model.OutboxEvent;
import mx.com.leenustechs.ciaState.application.model.OutboxPage;
import mx.com.leenustechs.ciaState.application.port.in.OutboxDelivery;
import org.springframework.scheduling.annotation.Scheduled;

@Slf4j
public class OutboxPublisher implements OutboxDelivery.Observer {
    private final OutboxDelivery outbox;
    private final Clock clock;
    private final MeterRegistry meters;
    private final Counter successes;
    private final Counter failures;
    private final Counter timeouts;
    private final Counter rejectedWorkflows;
    private final Counter scanFailures;
    private final Timer deliveryDuration;
    private final Timer pollDuration;
    private final AtomicLong pageWorkflows = new AtomicLong();
    private final AtomicLong pageEvents = new AtomicLong();
    private final AtomicLong pageUnknownTimestamps = new AtomicLong();
    private final AtomicReference<Instant> oldestPendingAt = new AtomicReference<>();

    public OutboxPublisher(OutboxDelivery outbox, MeterRegistry meters, Clock clock) {
        this.outbox = Objects.requireNonNull(outbox);
        this.clock = Objects.requireNonNull(clock);
        this.meters = Objects.requireNonNull(meters);
        successes = meters.counter("cia.outbox.delivery.success");
        failures = meters.counter("cia.outbox.delivery.failures");
        timeouts = meters.counter("cia.outbox.delivery.timeouts");
        rejectedWorkflows = meters.counter("cia.outbox.scan.rejected");
        scanFailures = meters.counter("cia.outbox.scan.failures");
        deliveryDuration = meters.timer("cia.outbox.delivery.duration");
        pollDuration = meters.timer("cia.outbox.poll.duration");
        Gauge.builder("cia.outbox.page.pending.workflows", pageWorkflows, AtomicLong::doubleValue)
                .tag("scope", "last_scan_page").register(meters);
        Gauge.builder("cia.outbox.page.pending.events", pageEvents, AtomicLong::doubleValue)
                .tag("scope", "last_scan_page").register(meters);
        Gauge.builder("cia.outbox.page.unknown.timestamps", pageUnknownTimestamps, AtomicLong::doubleValue)
                .tag("scope", "last_scan_page").register(meters);
        Gauge.builder("cia.outbox.page.oldest.age", this, OutboxPublisher::oldestPendingAgeSeconds)
                .baseUnit("seconds").tag("scope", "last_scan_page").register(meters);
    }

    @Scheduled(fixedDelayString = "${outbox.poll-interval-ms:1000}", initialDelayString = "${outbox.poll-interval-ms:1000}")
    public void publishPending() {
        pollDuration.record(() -> outbox.publishPending(this));
    }

    @Override
    public void scanFailed(String failureType) {
        scanFailures.increment();
        log.warn("Unable to scan pending outbox. failureType={}", failureType);
    }

    @Override
    public Runnable startDeliveryTimer() {
        Timer.Sample sample = Timer.start(meters);
        return () -> sample.stop(deliveryDuration);
    }

    @Override
    public void delivered() {
        successes.increment();
    }

    @Override
    public void deliveryFailed(String transactionId, String eventId,
            Class<? extends Exception> failureType, boolean timeout) {
        failures.increment();
        if (InterruptedException.class.isAssignableFrom(failureType)) return;
        if (timeout) timeouts.increment();
        log.warn("Outbox delivery pending. transactionId={}, eventId={}, failureType={}",
                transactionId, eventId, failureType.getSimpleName());
    }

    @Override
    public void scanned(OutboxPage page) {
        observePage(page);
        rejectedWorkflows.increment(page.rejectedWorkflowIds().size());
        for (String rejectedId : page.rejectedWorkflowIds()) {
            log.warn("Skipping invalid pending workflow. transactionId={}", rejectedId);
        }
    }

    private void observePage(OutboxPage page) {
        long workflows = 0, events = 0, missing = 0;
        Instant oldest = null;
        for (EventStateEntity workflow : page.workflows()) {
            if (workflow.getPendingOutbox() == null || workflow.getPendingOutbox().isEmpty()) continue;
            workflows++;
            for (OutboxEvent event : workflow.getPendingOutbox().values()) {
                events++;
                if (event.enqueuedAt() == null) {
                    missing++;
                } else if (oldest == null || event.enqueuedAt().isBefore(oldest)) {
                    oldest = event.enqueuedAt();
                }
            }
        }
        pageWorkflows.set(workflows);
        pageEvents.set(events);
        pageUnknownTimestamps.set(missing);
        oldestPendingAt.set(oldest);
    }

    private double oldestPendingAgeSeconds() {
        Instant oldest = oldestPendingAt.get();
        return oldest == null ? 0 : Math.max(0,
                (double) clock.instant().getEpochSecond() - oldest.getEpochSecond());
    }
}
