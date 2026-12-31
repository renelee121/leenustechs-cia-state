package mx.com.leenustechs.ciaState.application.model;

public record DeadlineCursor(double deadlineMillis, String transactionId) {
    public DeadlineCursor {
        if (!Double.isFinite(deadlineMillis) || deadlineMillis < 0
                || transactionId == null || transactionId.isEmpty()) {
            throw new IllegalArgumentException("Invalid deadline scan cursor");
        }
    }
}
