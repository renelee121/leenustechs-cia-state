package mx.com.leenustechs.ciaState.application.port.out;

import java.util.concurrent.CompletableFuture;

public interface EventPublisher {
    CompletableFuture<?> publish(String topic, String key, Object event, String eventId);

    boolean isTransportTimeout(Throwable failure);
}
