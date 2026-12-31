package mx.com.leenustechs.ciaState.infrastructure.config;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.Mockito.same;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

import mx.com.leenustechs.ciaState.adapter.in.kafka.KafkaListenerImpl;
import mx.com.leenustechs.ciaState.application.dto.CommonModelResponse;
import mx.com.leenustechs.ciaState.application.dto.EventStateResponse;
import mx.com.leenustechs.ciaState.application.model.CommonModel;
import mx.com.leenustechs.ciaState.application.port.in.CommandDispatcher;
import mx.com.leenustechs.ciaState.application.port.in.EventStateService;
import mx.com.leenustechs.ciaState.application.port.out.EventResponseMapper;
import mx.com.leenustechs.ciaState.application.service.OperationTypeService;
import mx.com.leenustechs.ciaState.application.usecase.LoginUseCase;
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
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;
import org.springframework.test.context.junit.jupiter.SpringJUnitConfig;

@SpringJUnitConfig({KafkaConfig.class, JacksonConfig.class, KafkaListenerImpl.class,
        OperationTypeService.class, LoginUseCase.class})
@TestPropertySource(properties = {
        "kafka.username=test", "kafka.password=test", "kafka.group.id=test",
        "kafka.bootstrap.servers=127.0.0.1:1", "spring.kafka.listener.auto-startup=false"
})
class KafkaListenerBindingTest {
    @Autowired
    private KafkaListenerEndpointRegistry registry;

    @MockitoSpyBean
    private CommandDispatcher dispatcher;

    @MockitoSpyBean
    private LoginUseCase login;

    @MockitoBean
    private EventResponseMapper mapper;

    @MockitoBean
    private EventStateService state;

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
        when(state.process(same(event), anyList())).thenReturn(new EventStateResponse());
        when(mapper.toResponse(same(event))).thenReturn(new CommonModelResponse());

        listener.onMessage(new ConsumerRecord<>(topic, 0, 1L, "tx", event), null, null);
        verify(dispatcher).execute(same(event));
        verify(login).execute(same(event));
        verify(state).process(same(event), anyList());
        verifyNoMoreInteractions(dispatcher, state);
        assertThat(event.getOutcome()).isEqualTo(expected);
    }
}
