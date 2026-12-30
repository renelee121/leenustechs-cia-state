package mx.com.leenustechs.ciaState.adapter.in.kafka;

import lombok.RequiredArgsConstructor;
import mx.com.leenustechs.ciaState.application.model.CommonModel;
import mx.com.leenustechs.ciaState.application.port.in.CommandDispatcherService;
import mx.com.leenustechs.ciaState.application.port.out.KafkaTopic;
import mx.com.leenustechs.ciaState.domain.constant.WorkflowProducer;
import mx.com.leenustechs.ciaState.domain.types.EventOutcome;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
@RequiredArgsConstructor
public class KafkaListenerImpl {
    private final CommandDispatcherService commandDispatcher;

    @KafkaListener(topics = KafkaTopic.LEENUSTECHS_CIA_LOBBY, containerFactory = "kafkaListenerContainerFactory")
    public void lobbyListener(CommonModel event) { commandDispatcher.execute(checkedEvent(event, true)); }

    @KafkaListener(topics = KafkaTopic.LEENUSTECHS_CIA_RESPONSE, containerFactory = "kafkaListenerContainerFactory")
    public void responseListener(CommonModel event) { commandDispatcher.execute(checkedEvent(event, false)); }

    @KafkaListener(topics = KafkaTopic.LEENUSTECHS_CIA_DEADLETTER, containerFactory = "kafkaListenerContainerFactory")
    public void deadLetterListener(CommonModel event) { commandDispatcher.execute(failedWorker(event)); }

    @KafkaListener(topics = KafkaTopic.LEENUSTECHS_CIA_FAILURE_RESPONSE, containerFactory = "kafkaListenerContainerFactory")
    public void failureResponseListener(CommonModel event) { commandDispatcher.execute(failedWorker(event)); }

    private CommonModel failedWorker(CommonModel event) {
        checkedEvent(event, false);
        event.setOutcome(EventOutcome.FAILURE);
        return event;
    }

    private CommonModel checkedEvent(CommonModel event, boolean initial) {
        if (event == null) {
            throw new IllegalArgumentException("A workflow event is required; tombstones are not supported");
        }
        event.validate();
        if (initial != WorkflowProducer.API.equals(event.getProducer())) {
            throw new IllegalArgumentException("Event producer is not valid for this topic");
        }
        return event;
    }
}
