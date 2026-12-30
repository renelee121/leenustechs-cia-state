package mx.com.leenustechs.ciaState.infrastructure.config;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.same;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoMoreInteractions;

import mx.com.leenustechs.ciaState.adapter.in.kafka.KafkaListenerImpl;
import mx.com.leenustechs.ciaState.application.model.CommonModel;
import mx.com.leenustechs.ciaState.application.port.in.CommandDispatcherService;
import mx.com.leenustechs.ciaState.domain.types.EventOutcome;
import mx.com.leenustechs.ciaState.domain.types.OperationType;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.listener.AcknowledgingConsumerAwareMessageListener;
import org.springframework.test.context.TestPropertySource;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.context.junit.jupiter.SpringJUnitConfig;

@SpringJUnitConfig({KafkaConfig.class, JacksonConfig.class, KafkaListenerImpl.class})
@TestPropertySource(properties = {
        "kafka.username=test", "kafka.password=test", "kafka.group.id=test",
        "kafka.bootstrap.servers=127.0.0.1:1", "spring.kafka.listener.auto-startup=false"
})
class KafkaListenerBindingTest {
    @Autowired
    private KafkaListenerEndpointRegistry registry;

    @MockitoBean
    private CommandDispatcherService dispatcher;

    @ParameterizedTest
    @CsvSource({
            "leenustechs-cia-lobby, CIA_API, SUCCESS",
            "leenustechs-cia-response, SECURITY, SUCCESS",
            "leenustechs-cia-deadletter, SECURITY, FAILURE",
            "leenustechs-cia-failure-response, SECURITY, FAILURE"
    })
    @SuppressWarnings("unchecked")
    void bindsReceivedTopicAndDispatchesOnce(String topic, String producer, EventOutcome expected) {
        var container = registry.getListenerContainers().stream()
                .filter(candidate -> topic.equals(candidate.getContainerProperties().getTopics()[0]))
                .findFirst().orElseThrow();
        assertThat(container.isRunning()).isFalse();
        var listener = (AcknowledgingConsumerAwareMessageListener<String, CommonModel>)
                container.getContainerProperties().getMessageListener();
        CommonModel event = new CommonModel("tx", producer, OperationType.LOGIN, null);
        event.setOutcome(EventOutcome.SUCCESS);
        listener.onMessage(new ConsumerRecord<>(topic, 0, 1L, "tx", event), null, null);
        verify(dispatcher).execute(same(event));
        verifyNoMoreInteractions(dispatcher);
        assertThat(event.getOutcome()).isEqualTo(expected);
    }
}
