package mx.com.leenustechs.ciaState.application.model;

import java.time.Instant;

public record OutboxEvent(String id, String topic, String key, CommonModel event, Instant enqueuedAt) {
    public OutboxEvent(String id, String topic, String key, CommonModel event) {
        this(id, topic, key, event, null);
    }
}
