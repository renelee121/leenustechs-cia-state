package mx.com.leenustechs.ciaState.adapter.out.kafka;

import java.nio.charset.StandardCharsets;
import java.util.concurrent.CompletableFuture;

import org.apache.kafka.clients.producer.ProducerRecord;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Component;

import mx.com.leenustechs.ciaState.application.model.CommonModel;
import mx.com.leenustechs.ciaState.application.port.out.EventPublisher;

@Component
public class KafkaProducerImpl implements EventPublisher {
    private final KafkaTemplate<String, Object> kafkaTemplate;
    private final String applicationName;

    public KafkaProducerImpl(
            KafkaTemplate<String, Object> kafkaTemplate,
            @Value("${spring.application.name:cia-state}") String applicationName) {
        this.kafkaTemplate = kafkaTemplate;
        this.applicationName = applicationName;
    }

    public CompletableFuture<SendResult<String, Object>> publish(String topic, String key, Object event) {
        return publish(topic, key, event,
                event instanceof CommonModel model ? model.getEventId() : null);
    }

    @Override
    public boolean isTransportTimeout(Throwable failure) {
        return failure instanceof org.apache.kafka.common.errors.TimeoutException;
    }

    @Override
    public CompletableFuture<SendResult<String, Object>> publish(
            String topic, String key, Object event, String eventId) {
        ProducerRecord<String, Object> record = new ProducerRecord<>(topic, key, event);
        record.headers().add("origin-service", applicationName.getBytes(StandardCharsets.UTF_8));
        if (eventId != null) {
            record.headers().add("event-id", eventId.getBytes(StandardCharsets.UTF_8));
        }
        try {
            return kafkaTemplate.send(record);
        } catch (RuntimeException exception) {
            return CompletableFuture.failedFuture(exception);
        }
    }
}
