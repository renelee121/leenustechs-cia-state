package mx.com.leenustechs.ciaState;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Clock;
import java.util.List;
import mx.com.leenustechs.ciaState.adapter.out.kafka.KafkaWorkflowDestinations;
import mx.com.leenustechs.ciaState.application.dto.CommonModelResponse;
import mx.com.leenustechs.ciaState.application.model.CommonModel;
import mx.com.leenustechs.ciaState.application.model.EventStateEntity;
import mx.com.leenustechs.ciaState.application.service.CommandDispatcherServiceImpl;
import mx.com.leenustechs.ciaState.application.service.EventStateServiceImpl;
import mx.com.leenustechs.ciaState.application.usecase.LoginUseCase;
import mx.com.leenustechs.ciaState.domain.types.OperationType;
import mx.com.leenustechs.ciaState.domain.types.TransactionStatus;
import mx.com.leenustechs.ciaState.infrastructure.mapping.CommonModelMapper;
import mx.com.leenustechs.ciaState.support.MemoryEventStateRepository;
import org.junit.jupiter.api.Test;
import org.mapstruct.factory.Mappers;
import tools.jackson.databind.json.JsonMapper;

class LoginFlowTest {
    private final JsonMapper json = JsonMapper.builder().findAndAddModules().build();
    private final MemoryEventStateRepository store = new MemoryEventStateRepository();
    private final EventStateServiceImpl states = new EventStateServiceImpl(
            store, json::readTree, new KafkaWorkflowDestinations(), Clock.systemUTC(), 300);
    private final LoginUseCase login = new LoginUseCase(Mappers.getMapper(CommonModelMapper.class), states);
    private final CommandDispatcherServiceImpl dispatcher = new CommandDispatcherServiceImpl(List.of(login));

    private CommonModelResponse accept(String producer, String payload) {
        return dispatcher.execute(new CommonModel("tx", producer, OperationType.LOGIN, json.readTree(payload)));
    }

    private EventStateEntity state() {
        return store.findById("tx").orElseThrow();
    }

    @Test
    void loginWaitsForAllFourWorkersAndFinishesOnlyOnce() {
        assertThat(accept("CIA_API", "{\"request\":1}").getStatus()).isEqualTo(TransactionStatus.PROCESSING);
        assertThat(state().getPendingOutbox().values()).extracting(e -> e.topic())
                .containsExactly("leenustechs-cia-security");

        accept("SECURITY", "{\"auth\":true}");
        assertThat(state().getPendingOutbox().values()).extracting(e -> e.topic())
                .containsExactlyInAnyOrder("leenustechs-cia-students", "leenustechs-cia-assets",
                        "leenustechs-cia-preferences", "leenustechs-cia-roles");
        accept("ROLES", "{\"roles\":[1]}");
        var partial = state();
        accept("ROLES", "{\"roles\":[1]}");
        assertThat(state()).isEqualTo(partial);
        accept("ASSETS", "{\"assets\":[2]}");
        accept("PREFERENCES", "{\"prefs\":[3]}");
        assertThat(state().getCurrentStage()).isEqualTo(1);
        accept("STUDENTS", "{\"students\":[4]}");

        assertThat(state().getCurrentStage()).isEqualTo(2);
        assertThat(state().getPendingOutbox().values()).singleElement().satisfies(intent -> {
            assertThat(intent.topic()).isEqualTo("leenustechs-cia-modules");
            assertThat(intent.key()).isEqualTo("tx");
            assertThat(intent.id()).isEqualTo("04f7a50d-c4fd-3a6c-98c2-26535df0ce94");
            assertThat(intent.event().getEventId()).isEqualTo(intent.id());
            assertThat(intent.event().getPayload()).isEqualTo(json.readTree("""
                    {"request":1,"auth":true,"students":[4],"assets":[2],"prefs":[3],"roles":[1]}
                    """));
        });
        assertThat(accept("MODULES", "{\"modules\":[5]}").getStatus()).isEqualTo(TransactionStatus.COMPLETED);
        var completed = state();
        assertThat(completed.getPendingOutbox()).containsOnlyKeys("d9b066d5-28b0-3ea2-acbb-f2e451ae3af4");
        assertThat(completed.getPendingOutbox().values()).extracting(e -> e.topic())
                .containsExactly("leenustechs-cia-response-final");
        accept("MODULES", "{\"modules\":[5]}");
        assertThat(state()).isEqualTo(completed);
    }
}
