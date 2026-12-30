package mx.com.leenustechs.ciaState.adapter.out.persistence;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

import com.google.firebase.database.*;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import mx.com.leenustechs.ciaState.application.model.CommonModel;
import mx.com.leenustechs.ciaState.application.model.EventStateEntity;
import mx.com.leenustechs.ciaState.application.model.OutboxEvent;
import mx.com.leenustechs.ciaState.domain.types.EventOutcome;
import mx.com.leenustechs.ciaState.domain.types.OperationType;
import mx.com.leenustechs.ciaState.domain.types.StepStatus;
import mx.com.leenustechs.ciaState.domain.types.StepType;
import mx.com.leenustechs.ciaState.domain.types.TransactionStatus;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.json.JsonMapper;

class FirebaseEventStateRepositoryTest {
    final JsonMapper mapper = JsonMapper.builder().findAndAddModules().build();
    FirebaseDatabase database;
    DatabaseReference root;
    DatabaseReference child;
    FirebaseEventStateRepository repository;
    @BeforeEach void setup() {
        database = mock(FirebaseDatabase.class);
        root = mock(DatabaseReference.class);
        child = mock(DatabaseReference.class);
        when(database.getReference("workflows")).thenReturn(root);
        when(root.child("tx")).thenReturn(child);
        repository = new FirebaseEventStateRepository(database, mapper, "workflows", 1);
    }
    EventStateEntity entity() {
        EventStateEntity e = new EventStateEntity();
        e.setTransactionId("tx"); e.setProducer("CIA_API"); e.setCommand(OperationType.LOGIN);
        e.setExecutionId("execution"); e.setStatus(TransactionStatus.PROCESSING); e.setCurrentStage(1);
        e.setPayload(mapper.readTree("{\"a\":[1,2]}")); e.setInitialPayload(mapper.readTree("{\"initial\":true}"));
        e.setResult(mapper.readTree("{\"r\":1}")); e.setCreatedAt(Instant.ofEpochMilli(1000)); e.setUpdatedAt(Instant.ofEpochMilli(2000));
        e.setSteps(Map.of(StepType.SECURITY, StepStatus.COMPLETE));
        e.setCompletedStages(Map.of(0, StepStatus.COMPLETE));
        e.setStepResults(Map.of("0:SECURITY", "null", "1:ASSETS", "{\"native\":true}"));
        CommonModel outgoing = new CommonModel("tx", "CIA_STATE", OperationType.LOGIN, mapper.readTree("{}"));
        outgoing.setEventId("event1"); outgoing.setExecutionId("execution"); outgoing.setStageIndex(1); outgoing.setOutcome(EventOutcome.SUCCESS);
        e.setPendingOutbox(Map.of("event1", new OutboxEvent("event1", "topic", "tx", outgoing)));
        e.setOutboxPending(true);
        return e;
    }
    DataSnapshot snapshot(String key, Object value) {
        DataSnapshot s = mock(DataSnapshot.class);
        when(s.getKey()).thenReturn(key); when(s.exists()).thenReturn(value != null); when(s.getValue()).thenReturn(value);
        return s;
    }
    @Test void roundTripsNativeJsonOutboxNullResultsAndPrefixedStageKeys() {
        EventStateEntity expected = entity();
        Map<String, Object> encoded = repository.toNativeValue(expected);
        assertEquals(Map.of("stage_0", "COMPLETE"), encoded.get("completedStages"));
        assertEquals(true, encoded.get("outboxPending"));
        assertEquals(expected, repository.fromNativeValue(encoded).orElseThrow());
        expected.setPendingOutbox(Map.of()); expected.setOutboxPending(false);
        assertEquals(false, repository.toNativeValue(expected).get("outboxPending"));
        assertTrue(repository.fromNativeValue(null).isEmpty());
    }
    @Test void persistsStageDeadlinesAndOutboxEnqueueTimesAsEpochMilliseconds() {
        EventStateEntity expected = entity();
        expected.setStageDeadlineAt(Instant.ofEpochMilli(5000));
        var old = expected.getPendingOutbox().get("event1");
        expected.setPendingOutbox(Map.of("event1", new OutboxEvent(old.id(), old.topic(), old.key(), old.event(),
                Instant.ofEpochMilli(2000))));
        var encoded = repository.toNativeValue(expected);
        assertEquals(5000L, encoded.get("stageDeadlineAt"));
        Map<?, ?> pending = (Map<?, ?>) ((Map<?, ?>) encoded.get("pendingOutbox")).get("event1");
        assertEquals(2000L, pending.get("enqueuedAt"));
        Object normalized = com.google.firebase.database.snapshot.NodeUtilities.NodeFromJSON(encoded).getValue();
        assertEquals(expected, repository.fromNativeValue(normalized).orElseThrow());
        var legacy = repository.toNativeValue(entity());
        assertFalse(legacy.containsKey("stageDeadlineAt"));
        var restored = repository.fromNativeValue(legacy).orElseThrow();
        assertNull(restored.getStageDeadlineAt());
        assertNull(restored.getPendingOutbox().get("event1").enqueuedAt());
    }

    @Test void preservesEmptyContainersNullsAndNumericObjectKeysThroughFirebaseNormalization() {
        EventStateEntity expected = entity();
        expected.setInitialPayload(mapper.readTree("{}"));
        expected.setPayload(mapper.readTree("{\"empty\":{},\"array\":[],\"null\":null,\"numeric\":{\"0\":\"zero\",\"1\":\"one\"}}"));
        expected.setResult(mapper.readTree("null"));
        expected.setStepResults(Map.of("empty", "{}", "array", "[]", "null", "null"));
        var pending = expected.getPendingOutbox().get("event1");
        pending.event().setPayload(mapper.readTree("{\"empty\":{},\"null\":null}"));
        Object firebaseValue = com.google.firebase.database.snapshot.NodeUtilities.NodeFromJSON(repository.toNativeValue(expected)).getValue();
        assertEquals(expected, repository.fromNativeValue(firebaseValue).orElseThrow());
        expected.setPayload(mapper.readTree("{\"not.a.firebase/key\":{}}"));
        var nativeValue = repository.toNativeValue(expected);
        assertFalse(nativeValue.containsKey("payload"));
        assertEquals(expected.getPayload(), repository.fromNativeValue(nativeValue).orElseThrow().getPayload());
    }

    @Test void preservesUnsupportedNumbersAndDeepPayloadsUsingOnlyTheirCanonicalRepresentations() {
        EventStateEntity expected = entity();
        expected.setPayload(mapper.readTree("{\"n\":9223372036854775808}"));
        expected.setInitialPayload(mapper.createObjectNode().put("x".repeat(800), "value"));
        var deep = mapper.createObjectNode().put("leaf", true);
        for (int i = 0; i < 35; i++) deep = mapper.createObjectNode().set("nested", deep);
        expected.setResult(deep);
        expected.setStepResults(Map.of("0:SECURITY", expected.getPayload().toString()));
        expected.getPendingOutbox().get("event1").event().setPayload(expected.getPayload());
        var encoded = repository.toNativeValue(expected);
        assertFalse(encoded.containsKey("payload"));
        assertFalse(encoded.containsKey("initialPayload"));
        assertFalse(encoded.containsKey("result"));
        com.google.firebase.database.core.ValidationPath.validateWithObject(
                new com.google.firebase.database.core.Path("workflows/tx"), encoded);
        Object normalized = com.google.firebase.database.snapshot.NodeUtilities.NodeFromJSON(encoded).getValue();
        assertEquals(expected, repository.fromNativeValue(normalized).orElseThrow());
    }

    @Test void rejectsImpossibleReferencePathsBeforeAnyNetworkOperation() {
        assertThrows(IllegalArgumentException.class, () -> repository.findById("x".repeat(768)));
        assertThrows(IllegalArgumentException.class, () -> repository.updateAtomically("bad/id", Function.identity()));
        verify(database, never()).getReference(anyString());
    }

    @Test void readsLegacyNumericStagesDirectResultsAndTimestamps() {
        var raw = new LinkedHashMap<>(repository.toNativeValue(entity()));
        raw.remove("pendingOutbox"); raw.remove("executionId"); raw.remove("initialPayload"); raw.remove("initialPayloadJson");
        raw.put("completedStages", List.of("COMPLETE", "ERROR"));
        raw.put("stepResults", Map.of("old", Map.of("nested", 1)));
        raw.put("updatedAt", "2020-01-01T00:00:00Z");
        var decoded = repository.fromNativeValue(raw).orElseThrow();
        assertEquals(Map.of(0, StepStatus.COMPLETE, 1, StepStatus.ERROR), decoded.getCompletedStages());
        assertEquals("{\"nested\":1}", decoded.getStepResults().get("old"));
        assertEquals(Instant.parse("2020-01-01T00:00:00Z"), decoded.getUpdatedAt());
        assertFalse(decoded.isOutboxPending());
        raw.put("completedStages", Map.of("0", "COMPLETE"));
        assertEquals(Map.of(0, StepStatus.COMPLETE), repository.fromNativeValue(raw).orElseThrow().getCompletedStages());
        var sparse = new ArrayList<Object>(); sparse.add(null); sparse.add("COMPLETE"); raw.put("completedStages", sparse);
        assertEquals(Map.of(1, StepStatus.COMPLETE), repository.fromNativeValue(raw).orElseThrow().getCompletedStages());
    }
    @Test void readsLegacyPayloadAndWrappedResultsWithoutCanonicalJson() {
        var decoded = repository.fromNativeValue(Map.of(
                "payload", Map.of("values", List.of(1, 2)),
                "stepResults", Map.of(
                        "missing", Map.of("present", true),
                        "wrapped", Map.of("present", true, "payload", List.of(1, 2)),
                        "direct", 7))).orElseThrow();
        assertEquals(mapper.readTree("{\"values\":[1,2]}"), decoded.getPayload());
        assertNull(decoded.getInitialPayload());
        assertEquals(Map.of("missing", "null", "wrapped", "[1,2]", "direct", "7"), decoded.getStepResults());
    }

    @Test void invalidCanonicalResultFailsEvenIfNativePayloadExists() {
        var result = Map.of("present", true, "json", "{invalid", "payload", 1);
        var raw = Map.of("stepResults", Map.of("0:SECURITY", result));
        var error = assertThrows(IllegalStateException.class, () -> repository.fromNativeValue(raw));
        assertEquals("Unable to decode Firebase RTDB step result 0:SECURITY", error.getMessage());
        assertNotNull(error.getCause());
    }

    @Test void retainsSafeNativeProjectionsForLegacyConsumers() {
        var expected = entity();
        expected.setPayload(mapper.readTree("[{\"a b\":true}]"));
        var raw = repository.toNativeValue(expected);
        assertEquals(List.of(Map.of("a b", true)), raw.get("payload"));
        var results = (Map<?, ?>) raw.get("stepResults");
        var value = (Map<?, ?>) results.get("1:ASSETS");
        assertEquals(Map.of("native", true), value.get("payload"));
        assertFalse(((Map<?, ?>) results.get("0:SECURITY")).containsKey("payload"));
    }

    @Test void explicitJsonNullDoesNotBecomeANativeDeletion() {
        var codec = spy(mapper);
        var store = new FirebaseEventStateRepository(database, codec, "workflows", 1);
        var state = entity();
        var jsonNull = mapper.readTree("null");
        state.setPayload(jsonNull);
        var raw = store.toNativeValue(state);
        assertFalse(raw.containsKey("payload"));
        assertEquals("null", raw.get("payloadJson"));
        assertTrue(store.fromNativeValue(raw).orElseThrow().getPayload().isNull());
        verify(codec, never()).convertValue(same(jsonNull), eq(Object.class));
    }

    @Test void unsafeKeysSkipNativeConversionAndRetainCanonicalJson() {
        var codec = spy(mapper);
        var store = new FirebaseEventStateRepository(database, codec, "workflows", 1);
        for (String key : List.of("", ".", "/", Character.toString(31), Character.toString(127))) {
            var payload = mapper.createArrayNode().add(mapper.createObjectNode().put(key, true));
            var state = entity();
            state.setPayload(payload);
            var raw = store.toNativeValue(state);
            assertFalse(raw.containsKey("payload"));
            assertEquals(payload, store.fromNativeValue(raw).orElseThrow().getPayload());
            verify(codec, never()).convertValue(same(payload), eq(Object.class));
        }
    }

    @Test void rejectsOutboxWithMissingOrMismatchedNestedEvent() {
        for (var envelope : List.of(Map.of("id", "event1"),
                Map.of("id", "event1", "event", Map.of("eventId", "other")),
                Map.of("id", "other", "event", Map.of("eventId", "other")))) {
            var raw = Map.of("pendingOutbox", Map.of("event1", envelope));
            var error = assertThrows(IllegalStateException.class, () -> repository.fromNativeValue(raw));
            assertEquals("Invalid workflow outbox identity", error.getMessage());
        }
    }

    @Test void transactionCompletionPropagatesCorruptConfirmedSnapshot() {
        doAnswer(call -> {
            Transaction.Handler handler = call.getArgument(0);
            handler.onComplete(null, true, snapshot("tx", "corrupt"));
            return null;
        }).when(child).runTransaction(any(Transaction.Handler.class), eq(false));
        var failure = assertThrows(IllegalStateException.class,
                () -> repository.updateAtomically("tx", Function.identity()));
        assertEquals("Firebase RTDB workflow must be a JSON object", failure.getMessage());
    }

    @Test void uncommittedTransactionWithoutSnapshotReportsNoState() {
        doAnswer(call -> {
            Transaction.Handler handler = call.getArgument(0);
            handler.onComplete(null, false, null);
            return null;
        }).when(child).runTransaction(any(Transaction.Handler.class), eq(false));
        var result = repository.updateAtomically("tx", Function.identity());
        assertTrue(result.state().isEmpty());
        assertFalse(result.applied());
    }

    @Test void rejectsCorruptNativeShapesAndOutboxIdentity() {
        assertThrows(IllegalStateException.class, () -> repository.fromNativeValue(List.of()));
        var raw = new LinkedHashMap<>(repository.toNativeValue(entity()));
        raw.put("pendingOutbox", List.of());
        assertThrows(IllegalStateException.class, () -> repository.fromNativeValue(raw));
        raw.put("pendingOutbox", Map.of("event1", "bad"));
        assertThrows(IllegalStateException.class, () -> repository.fromNativeValue(raw));
        raw.put("pendingOutbox", Map.of("event1", Map.of("id", "other", "event", Map.of())));
        assertThrows(IllegalStateException.class, () -> repository.fromNativeValue(raw));
        raw.remove("pendingOutbox"); raw.put("completedStages", 2);
        assertThrows(IllegalStateException.class, () -> repository.fromNativeValue(raw));
        EventStateEntity bad = entity(); bad.setStepResults(Map.of("bad", "invalid json"));
        assertThrows(IllegalStateException.class, () -> repository.toNativeValue(bad));
    }
    @Test void readsSnapshotAndPropagatesCancellationAndConversionErrors() {
        doAnswer(a -> { a.getArgument(0, ValueEventListener.class).onDataChange(snapshot("tx", repository.toNativeValue(entity()))); return null; })
                .when(child).addListenerForSingleValueEvent(any());
        assertEquals("execution", repository.findById("tx").orElseThrow().getExecutionId());
        doAnswer(a -> { a.getArgument(0, ValueEventListener.class).onDataChange(snapshot("tx", null)); return null; })
                .when(child).addListenerForSingleValueEvent(any());
        assertTrue(repository.findById("tx").isEmpty());
        doAnswer(a -> { a.getArgument(0, ValueEventListener.class).onCancelled(DatabaseError.fromCode(DatabaseError.PERMISSION_DENIED)); return null; })
                .when(child).addListenerForSingleValueEvent(any());
        assertThrows(IllegalStateException.class, () -> repository.findById("tx"));
        doAnswer(a -> { a.getArgument(0, ValueEventListener.class).onDataChange(snapshot("tx", "invalid")); return null; })
                .when(child).addListenerForSingleValueEvent(any());
        assertThrows(IllegalStateException.class, () -> repository.findById("tx"));
    }
    @Test void queryPagesAreBoundedAndExcludeInclusiveCursor() {
        Query q = mock(Query.class, RETURNS_SELF); when(root.orderByChild("outboxPending")).thenReturn(q);
        DataSnapshot page = mock(DataSnapshot.class);
        DataSnapshot row = snapshot("tx", repository.toNativeValue(entity()));
        when(page.getChildren()).thenReturn(List.of(row));
        doAnswer(a -> { a.getArgument(0, ValueEventListener.class).onDataChange(page); return null; }).when(q).addListenerForSingleValueEvent(any());
        assertEquals(1, repository.findWithPendingOutbox(10).size());
        verify(q).equalTo(true); verify(q).limitToFirst(10);
        assertTrue(repository.findWithPendingOutbox(10, "tx").isEmpty());
        verify(q).startAt(true, "tx"); verify(q).endAt(true); verify(q).limitToFirst(11);
        assertThrows(IllegalArgumentException.class, () -> repository.findWithPendingOutbox(0));
        doAnswer(a -> { a.getArgument(0, ValueEventListener.class).onCancelled(DatabaseError.fromCode(DatabaseError.PERMISSION_DENIED)); return null; }).when(q).addListenerForSingleValueEvent(any());
        assertThrows(IllegalStateException.class, () -> repository.findWithPendingOutbox(1));
    }
    @Test void commitsMutationAndPreservesNoopAppliedFlag() {
        AtomicReference<Object> current = new AtomicReference<>(repository.toNativeValue(entity()));
        simulateTransaction(current, false);
        var update = repository.updateAtomically("tx", c -> { c.orElseThrow().setCurrentStage(2); return c; });
        assertTrue(update.applied()); assertEquals(2, update.state().orElseThrow().getCurrentStage());
        assertFalse(repository.updateAtomically("tx", c -> Optional.empty()).applied());
        assertThrows(IllegalArgumentException.class, () -> repository.updateAtomically("tx", c -> { throw new IllegalArgumentException("domain error"); }));
    }
    @Test void retriesStaleNonemptyLocalCacheBeforeReturningDomainErrorOrDuplicate() {
        EventStateEntity stale = entity(); stale.setCurrentStage(0);
        EventStateEntity actual = entity(); actual.setCurrentStage(1);
        doAnswer(a -> {
            Transaction.Handler handler = a.getArgument(0);
            MutableData local = mock(MutableData.class);
            when(local.getValue()).thenReturn(repository.toNativeValue(stale));
            assertTrue(handler.doTransaction(local).isSuccess());
            MutableData server = mock(MutableData.class);
            when(server.getValue()).thenReturn(repository.toNativeValue(actual));
            assertTrue(handler.doTransaction(server).isSuccess());
            handler.onComplete(null, true, snapshot("tx", repository.toNativeValue(actual)));
            return null;
        }).when(child).runTransaction(any(Transaction.Handler.class), eq(false));
        var result = repository.updateAtomically("tx", c -> {
            if (c.orElseThrow().getCurrentStage() == 0) throw new IllegalArgumentException("stale stage");
            return Optional.empty();
        });
        assertFalse(result.applied()); assertEquals(1, result.state().orElseThrow().getCurrentStage());
    }
    @Test void handlesMissingStateAndDatabaseTransactionFailure() {
        simulateTransaction(new AtomicReference<>(), false);
        assertTrue(repository.updateAtomically("tx", c -> c).state().isEmpty());
        doAnswer(a -> { a.getArgument(0, Transaction.Handler.class).onComplete(DatabaseError.fromCode(DatabaseError.DISCONNECTED), false, null); return null; })
                .when(child).runTransaction(any(Transaction.Handler.class), eq(false));
        assertThrows(IllegalStateException.class, () -> repository.updateAtomically("tx", Function.identity()));
    }
    @Test void timeoutAndInterruptAreReportedWithoutClearingInterrupt() {
        var immediate = new FirebaseEventStateRepository(database, mapper, "workflows", 0);
        assertThrows(IllegalStateException.class, () -> immediate.findById("tx"));
        try {
            Thread.currentThread().interrupt();
            assertThrows(IllegalStateException.class, () -> repository.findById("tx"));
            assertTrue(Thread.currentThread().isInterrupted());
        } finally { Thread.interrupted(); }
    }
    private void simulateTransaction(AtomicReference<Object> current, boolean ignored) {
        doAnswer(a -> {
            Transaction.Handler handler = a.getArgument(0);
            MutableData data = mock(MutableData.class);
            when(data.getValue()).thenAnswer(x -> current.get());
            doAnswer(x -> { current.set(x.getArgument(0)); return null; }).when(data).setValue(any());
            assertTrue(handler.doTransaction(data).isSuccess());
            handler.onComplete(null, true, snapshot("tx", current.get()));
            return null;
        }).when(child).runTransaction(any(Transaction.Handler.class), eq(false));
    }
}
