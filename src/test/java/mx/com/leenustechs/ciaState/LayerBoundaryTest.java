package mx.com.leenustechs.ciaState;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import mx.com.leenustechs.ciaState.adapter.in.kafka.KafkaListenerImpl;
import mx.com.leenustechs.ciaState.adapter.in.scheduling.OutboxPublisher;
import mx.com.leenustechs.ciaState.adapter.in.scheduling.WorkflowReconciler;
import mx.com.leenustechs.ciaState.adapter.out.kafka.KafkaProducerImpl;
import mx.com.leenustechs.ciaState.adapter.out.persistence.FirebaseEventStateRepository;
import mx.com.leenustechs.ciaState.application.port.in.CommandDispatcherService;
import mx.com.leenustechs.ciaState.application.port.in.EventOperation;
import mx.com.leenustechs.ciaState.application.port.in.OutboxDelivery;
import mx.com.leenustechs.ciaState.application.port.in.WorkflowReconciliation;
import mx.com.leenustechs.ciaState.application.port.out.EventPublisher;
import mx.com.leenustechs.ciaState.application.port.out.SagaStateStore;
import mx.com.leenustechs.ciaState.application.usecase.LoginUseCase;
import org.junit.jupiter.api.Test;

class LayerBoundaryTest {
    private static final String BASE = Application.class.getPackageName() + ".";
    private static final Path ROOT = Path.of("src/main/java", Application.class.getPackageName().replace('.', '/'));

    @Test
    void entryPointsReceivePortsAndImplementationsRespectTheirContracts() {
        assertPort(KafkaListenerImpl.class, CommandDispatcherService.class);
        assertPort(OutboxPublisher.class, OutboxDelivery.class);
        assertPort(WorkflowReconciler.class, WorkflowReconciliation.class);
        assertThat(LoginUseCase.class).isAssignableTo(EventOperation.class);
        assertThat(KafkaProducerImpl.class).isAssignableTo(EventPublisher.class);
        assertThat(FirebaseEventStateRepository.class).isAssignableTo(SagaStateStore.class);
    }

    private void assertPort(Class<?> adapter, Class<?> port) {
        assertThat(adapter.getConstructors()).singleElement().satisfies(constructor ->
                assertThat(constructor.getParameterTypes()).containsOnlyOnce(port));
    }

    @Test
    void domainAndApplicationAreIndependentOfExternalClients() throws IOException {
        try (var files = Files.walk(ROOT)) {
            for (var file : files.filter(path -> path.toString().endsWith(".java")).toList()) {
                var path = ROOT.relativize(file);
                var source = Files.readString(file);
                if (path.startsWith("domain") || path.startsWith("application")) {
                    assertThat(source).as(path.toString()).doesNotContain(
                            BASE + "adapter.", BASE + "infrastructure.", "org.springframework.kafka.",
                            "org.apache.kafka.", "com.google.firebase.", "io.micrometer.",
                            "org.mapstruct.", "tools.jackson.databind.ObjectMapper");
                }
                if (path.startsWith("domain")) {
                    assertThat(source).as(path.toString()).doesNotContain(
                            BASE + "application.", "org.springframework.", "tools.jackson.");
                }
                if (path.startsWith("adapter")) {
                    assertThat(source).as(path.toString()).doesNotContain(
                            BASE + "infrastructure.", BASE + "application.service.", BASE + "application.usecase.");
                }
                if (path.startsWith("adapter/in")) {
                    String allowed = path.startsWith("adapter/in/kafka") ? BASE + "application.port.out.KafkaTopic" : "";
                    assertThat(source.replace(allowed, "")).as(path.toString())
                            .doesNotContain(BASE + "adapter.out.", BASE + "application.port.out.", "updateAtomically(");
                }
                if (path.startsWith("adapter/out")) {
                    assertThat(source).as(path.toString()).doesNotContain(BASE + "adapter.in.", BASE + "application.port.in.");
                }
            }
        }
    }
}
