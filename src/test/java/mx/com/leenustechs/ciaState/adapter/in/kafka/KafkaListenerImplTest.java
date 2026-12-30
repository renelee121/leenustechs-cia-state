package mx.com.leenustechs.ciaState.adapter.in.kafka;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

import org.junit.jupiter.api.Test;

import mx.com.leenustechs.ciaState.application.port.in.CommandDispatcherService;
import mx.com.leenustechs.ciaState.application.model.CommonModel;
import mx.com.leenustechs.ciaState.domain.types.EventOutcome;
import mx.com.leenustechs.ciaState.domain.types.OperationType;

class KafkaListenerImplTest {
    private final CommandDispatcherService dispatcher = mock(CommandDispatcherService.class);
    private final KafkaListenerImpl listener = new KafkaListenerImpl(dispatcher);

    private CommonModel event(String producer) {
        return new CommonModel("tx-1", producer, OperationType.LOGIN, null);
    }

    @Test
    void routesInitialAndWorkerEvents() {
        CommonModel initial = event("CIA_API");
        CommonModel worker = event("SECURITY");
        listener.lobbyListener(initial);
        listener.responseListener(worker);
        assertNull(initial.getOutcome());
        assertNull(worker.getOutcome());
        verify(dispatcher).execute(same(initial));
        verify(dispatcher).execute(same(worker));
        verifyNoMoreInteractions(dispatcher);
    }

    @Test
    void failureTopicsSetExplicitOutcomeWithoutInspectingPayload() {
        CommonModel failure = event("SECURITY");
        CommonModel deadLetter = event("ASSETS");
        failure.setOutcome(EventOutcome.SUCCESS);
        deadLetter.setOutcome(EventOutcome.SUCCESS);
        listener.failureResponseListener(failure);
        listener.deadLetterListener(deadLetter);
        assertEquals(EventOutcome.FAILURE, failure.getOutcome());
        assertEquals(EventOutcome.FAILURE, deadLetter.getOutcome());
        verify(dispatcher).execute(same(failure));
        verify(dispatcher).execute(same(deadLetter));
        verifyNoMoreInteractions(dispatcher);
    }

    @Test
    void preventsWorkerEventsOnLobbyAndInitialEventsOnResponses() {
        assertThrows(IllegalArgumentException.class, () -> listener.lobbyListener(event("SECURITY")));
        assertThrows(IllegalArgumentException.class, () -> listener.responseListener(event("CIA_API")));
        CommonModel rejected = event("CIA_API");
        assertThrows(IllegalArgumentException.class, () -> listener.failureResponseListener(rejected));
        assertThrows(IllegalArgumentException.class, () -> listener.deadLetterListener(rejected));
        assertNull(rejected.getOutcome());
        verifyNoInteractions(dispatcher);
    }

    @Test
    void workerFailurePropagatesToContainerWithoutRetryingInTheListener() {
        CommonModel event = event("SECURITY");
        RuntimeException failure = new IllegalStateException("unavailable");
        when(dispatcher.execute(same(event))).thenThrow(failure);
        assertSame(failure, assertThrows(IllegalStateException.class, () -> listener.responseListener(event)));
        verify(dispatcher).execute(same(event));
        verifyNoMoreInteractions(dispatcher);
    }

    @Test
    void rejectsTombstonesAndInvalidEnvelopes() {
        assertThrows(IllegalArgumentException.class, () -> listener.responseListener(null));
        assertThrows(IllegalArgumentException.class, () -> listener.lobbyListener(new CommonModel()));
        verifyNoInteractions(dispatcher);
    }
}
