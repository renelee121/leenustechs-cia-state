package mx.com.leenustechs.ciaState.application.util;

import java.nio.charset.StandardCharsets;
import java.util.UUID;

public final class OutboxEventId {
    private OutboxEventId() {
    }

    public static String forSlot(String transaction, String execution, String slot) {
        String identity = transaction.length() + ":" + transaction + execution.length() + ":" + execution
                + slot.length() + ":" + slot;
        return UUID.nameUUIDFromBytes(identity.getBytes(StandardCharsets.UTF_8)).toString();
    }
}
