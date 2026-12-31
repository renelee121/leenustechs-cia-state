package mx.com.leenustechs.ciaState.application.port.in;

import mx.com.leenustechs.ciaState.application.model.OutboxPage;

public interface OutboxDelivery {
    void publishPending(Observer observer);

    interface Observer {
        void scanned(OutboxPage page);
        void scanFailed(String failureType);
        Runnable startDeliveryTimer();
        void delivered();
        void deliveryFailed(String transactionId, String eventId, Class<? extends Exception> failureType, boolean timeout);
    }
}
