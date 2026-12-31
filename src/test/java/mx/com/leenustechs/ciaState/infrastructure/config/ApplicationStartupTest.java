package mx.com.leenustechs.ciaState.infrastructure.config;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verifyNoInteractions;

import com.google.auth.oauth2.GoogleCredentials;
import com.google.firebase.FirebaseApp;
import com.google.firebase.database.FirebaseDatabase;
import io.micrometer.core.instrument.MeterRegistry;
import mx.com.leenustechs.ciaState.Application;
import mx.com.leenustechs.ciaState.adapter.in.scheduling.OutboxPublisher;
import mx.com.leenustechs.ciaState.adapter.in.scheduling.WorkflowReconciler;
import mx.com.leenustechs.ciaState.application.model.CommonModel;
import mx.com.leenustechs.ciaState.application.port.in.CommandDispatcher;
import mx.com.leenustechs.ciaState.application.port.in.EventOperation;
import mx.com.leenustechs.ciaState.application.port.in.EventStateService;
import mx.com.leenustechs.ciaState.application.service.OperationTypeService;
import mx.com.leenustechs.ciaState.application.usecase.LoginUseCase;
import mx.com.leenustechs.ciaState.domain.types.OperationType;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.scheduling.concurrent.ThreadPoolTaskScheduler;

class ApplicationStartupTest {
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void applicationContextStartsWithCompatibleDependenciesAndStoppedExternalConsumers(boolean scheduled) {
        GoogleCredentials credentials = mock(GoogleCredentials.class);
        FirebaseApp firebaseApp = mock(FirebaseApp.class);
        FirebaseDatabase database = mock(FirebaseDatabase.class);
        var application = new SpringApplicationBuilder(Application.class)
                .web(WebApplicationType.NONE)
                .initializers(context -> context.addBeanFactoryPostProcessor(factory -> {
                    factory.registerSingleton("firebaseCredentials", credentials);
                    factory.registerSingleton("firebaseApp", firebaseApp);
                    factory.registerSingleton("firebaseDatabase", database);
                }));
        try (var context = application.run(
                "--firebase.database-url=https://demo-cia-state.firebaseio.com",
                "--kafka.username=startup-test",
                "--kafka.password=startup-test",
                "--kafka.bootstrap.servers=127.0.0.1:1",
                "--kafka.group.id=startup-test",
                "--spring.kafka.listener.auto-startup=false",
                "--outbox.enabled=" + scheduled,
                "--outbox.poll-interval-ms=3600000",
                "--workflows.reconciliation.poll-interval-ms=3600000",
                "--workflows.reconciliation.enabled=" + scheduled)) {
            assertThat(context.getBeansOfType(OutboxPublisher.class)).hasSize(scheduled ? 1 : 0);
            assertThat(context.getBeansOfType(WorkflowReconciler.class)).hasSize(scheduled ? 1 : 0);
            assertThat(context.isActive()).isTrue();
            assertThat(context.containsBean("compositeCompatibilityVerifier")).isTrue();
            assertThat(context.getBeansOfType(CommandDispatcher.class)).containsOnlyKeys("operationTypeService");
            assertThat(context.getBean(CommandDispatcher.class)).isSameAs(context.getBean(OperationTypeService.class));
            assertThat(context.getBeansOfType(EventOperation.class)).containsOnlyKeys("loginUseCase");
            assertThat(context.getBean(EventOperation.class)).isSameAs(context.getBean(LoginUseCase.class));
            var logout = new CommonModel("tx", "CIA_API", OperationType.LOGOUT, null);
            assertThatThrownBy(() -> context.getBean(CommandDispatcher.class).execute(logout))
                    .isInstanceOf(IllegalArgumentException.class).hasMessage("No operation found for command: LOGOUT");
            assertThat(context.getBean(EventStateService.class)).isNotNull();
            assertThat(context.getBean(KafkaTemplate.class)).isNotNull();
            assertThat(context.getBean(MeterRegistry.class)).isNotNull();
            assertThat(context.getBean(ThreadPoolTaskScheduler.class).getScheduledThreadPoolExecutor().getCorePoolSize()).isGreaterThanOrEqualTo(3);
            var registry = context.getBean(KafkaListenerEndpointRegistry.class);
            assertThat(registry.getListenerContainers()).hasSize(4)
                    .allSatisfy(container -> {
                        assertThat(container.isRunning()).isFalse();
                        assertThat(container.getGroupId()).isEqualTo("startup-test");
                        assertThat(container.getContainerProperties().getAckMode()).isEqualTo(ContainerProperties.AckMode.RECORD);
                        assertThat(container.getContainerProperties().getTopics()).hasSize(1);
                    })
                    .extracting(container -> container.getContainerProperties().getTopics()[0])
                    .containsExactlyInAnyOrder("leenustechs-cia-lobby", "leenustechs-cia-response",
                            "leenustechs-cia-deadletter", "leenustechs-cia-failure-response");
            verifyNoInteractions(database);
        }
    }
}
