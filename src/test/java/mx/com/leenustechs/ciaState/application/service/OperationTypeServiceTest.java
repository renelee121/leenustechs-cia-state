package mx.com.leenustechs.ciaState.application.service;

import static org.assertj.core.api.Assertions.*;
import static org.mockito.Mockito.*;

import java.util.List;
import java.util.Set;
import mx.com.leenustechs.ciaState.application.dto.CommonModelResponse;
import mx.com.leenustechs.ciaState.application.exception.EmptyOperationResponseException;
import mx.com.leenustechs.ciaState.application.model.CommonModel;
import mx.com.leenustechs.ciaState.application.port.in.EventOperation;
import mx.com.leenustechs.ciaState.domain.types.OperationType;
import org.junit.jupiter.api.Test;

class OperationTypeServiceTest {
    @Test
    void dispatchesValidatedEventToItsRegisteredOperation() {
        EventOperation login = operation(OperationType.LOGIN);
        EventOperation logout = operation(OperationType.LOGOUT);
        CommonModel event = valid();
        CommonModelResponse expected = new CommonModelResponse();
        when(login.execute(event)).thenReturn(expected);
        assertThat(new OperationTypeService(List.of(login, logout)).execute(event)).isSameAs(expected);
        verify(login).execute(event);
        verify(logout, never()).execute(any());
    }

    @Test
    void rejectsDuplicateCommandRegistrationAtStartup() {
        assertThatThrownBy(() -> new OperationTypeService(
                List.of(operation(OperationType.LOGIN), operation(OperationType.LOGIN))))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("Duplicate operation type: LOGIN");
    }

    @Test
    void rejectsUnknownCommandsAndEmptyOperationResponses() {
        OperationTypeService empty = new OperationTypeService(List.of());
        assertThatThrownBy(() -> empty.execute(valid())).isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("No operation found");
        EventOperation operation = operation(OperationType.LOGIN);
        assertThatThrownBy(() -> new OperationTypeService(List.of(operation)).execute(valid()))
                .isInstanceOfSatisfying(EmptyOperationResponseException.class, error -> {
                    assertThat(error.getTransactionId()).isEqualTo("tx-1");
                    assertThat(error.getOperationType()).isEqualTo(OperationType.LOGIN);
                    assertThat(error.getMessage()).contains("tx-1", "LOGIN");
                });
    }

    @Test
    void invalidInputNeverReachesTheOperation() {
        EventOperation operation = operation(OperationType.LOGIN);
        OperationTypeService dispatcher = new OperationTypeService(List.of(operation));
        assertThatThrownBy(() -> dispatcher.execute(null)).isInstanceOf(IllegalArgumentException.class);
        CommonModel invalid = valid();
        invalid.setTransactionId("path/injection");
        assertThatThrownBy(() -> dispatcher.execute(invalid)).isInstanceOf(IllegalArgumentException.class);
        verify(operation, never()).execute(any());
    }

    @Test
    void everyAliasRoutesTheOriginalEventExactlyOnceAndReturnsTheSameResponse() {
        EventOperation handler = mock(EventOperation.class);
        when(handler.getEventTypes()).thenReturn(Set.of(OperationType.LOGIN, OperationType.LOGOUT));
        var dispatcher = new OperationTypeService(List.of(handler));
        for (OperationType command : List.of(OperationType.LOGIN, OperationType.LOGOUT)) {
            CommonModel event = valid();
            event.setCommand(command);
            var expected = new CommonModelResponse();
            when(handler.execute(same(event))).thenReturn(expected);
            assertThat(dispatcher.execute(event)).isSameAs(expected);
            verify(handler).execute(same(event));
        }
        verify(handler, times(2)).execute(any());
    }

    @Test
    void rejectsACollisionOnAnAliasAtConstruction() {
        EventOperation aliases = mock(EventOperation.class);
        when(aliases.getEventTypes()).thenReturn(Set.of(OperationType.LOGIN, OperationType.LOGOUT));
        EventOperation conflicting = operation(OperationType.LOGOUT);
        assertThatThrownBy(() -> new OperationTypeService(List.of(aliases, conflicting)))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("Duplicate operation type: LOGOUT");
        verify(aliases, never()).execute(any());
        verify(conflicting, never()).execute(any());
    }

    @Test
    void missingCommandAndUnregisteredOperationNeverEnterTheHandler() {
        var login = operation(OperationType.LOGIN);
        var dispatcher = new OperationTypeService(List.of(login));
        var event = valid();
        event.setCommand(null);
        assertThatThrownBy(() -> dispatcher.execute(event))
                .isInstanceOf(IllegalArgumentException.class).hasMessage("command is required");
        event.setCommand(OperationType.LOGOUT);
        assertThatThrownBy(() -> dispatcher.execute(event))
                .isInstanceOf(IllegalArgumentException.class).hasMessage("No operation found for command: LOGOUT");
        verify(login, never()).execute(any());
    }

    @Test
    void propagatesTheOriginalHandlerFailureWithoutRetry() {
        var login = operation(OperationType.LOGIN);
        var event = valid();
        var failure = new IllegalStateException("unavailable");
        when(login.execute(same(event))).thenThrow(failure);
        var dispatcher = new OperationTypeService(List.of(login));
        assertThatThrownBy(() -> dispatcher.execute(event)).isSameAs(failure);
        verify(login).execute(same(event));
    }

    private EventOperation operation(OperationType type) {
        EventOperation operation = mock(EventOperation.class);
        when(operation.getEventTypes()).thenReturn(Set.of(type));
        return operation;
    }

    private CommonModel valid() {
        return new CommonModel("tx-1", "CIA_API", OperationType.LOGIN, null);
    }
}
