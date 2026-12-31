package mx.com.leenustechs.ciaState.application.usecase;

import static org.assertj.core.api.Assertions.*;
import static org.mockito.Mockito.*;

import java.util.List;
import mx.com.leenustechs.ciaState.application.dto.CommonModelResponse;
import mx.com.leenustechs.ciaState.application.dto.EventStateResponse;
import mx.com.leenustechs.ciaState.application.model.CommonModel;
import mx.com.leenustechs.ciaState.application.port.in.EventStateService;
import mx.com.leenustechs.ciaState.domain.types.EventOutcome;
import mx.com.leenustechs.ciaState.domain.types.OperationType;
import mx.com.leenustechs.ciaState.domain.types.StepType;
import mx.com.leenustechs.ciaState.domain.types.TransactionStatus;
import mx.com.leenustechs.ciaState.domain.workflow.WorkflowStage;
import mx.com.leenustechs.ciaState.infrastructure.mapping.CommonModelMapper;
import org.junit.jupiter.api.Test;
import org.mapstruct.factory.Mappers;

class LoginUseCaseTest {
    @Test
    void declaresLoginStagesAndDelegatesAtomicallyWithoutDirectPublishing() {
        EventStateService service = mock(EventStateService.class);
        LoginUseCase login = new LoginUseCase(Mappers.getMapper(CommonModelMapper.class), service);
        CommonModel event = new CommonModel("tx", "MODULES", OperationType.LOGIN, null);
        event.setEventId("event-1");
        event.setExecutionId("run-1");
        event.setStageIndex(2);
        event.setOutcome(EventOutcome.SUCCESS);
        List<WorkflowStage> expectedStages = List.of(
                WorkflowStage.single(StepType.SECURITY),
                WorkflowStage.parallel(StepType.STUDENTS, StepType.ASSETS, StepType.PREFERENCES, StepType.ROLES),
                WorkflowStage.single(StepType.MODULES));
        EventStateResponse state = new EventStateResponse();
        state.setStatus(TransactionStatus.COMPLETED);
        when(service.process(event, expectedStages)).thenReturn(state);
        CommonModelResponse response = login.execute(event);
        verify(service).process(event, expectedStages);
        verifyNoMoreInteractions(service);
        assertThat(login.getEventTypes()).containsExactly(OperationType.LOGIN);
        assertThat(response.getTransactionId()).isEqualTo("tx");
        assertThat(response.getEventId()).isEqualTo("event-1");
        assertThat(response.getExecutionId()).isEqualTo("run-1");
        assertThat(response.getStageIndex()).isEqualTo(2);
        assertThat(response.getOutcome()).isEqualTo(EventOutcome.SUCCESS);
        assertThat(response.getStatus()).isEqualTo(TransactionStatus.COMPLETED);
    }
}
