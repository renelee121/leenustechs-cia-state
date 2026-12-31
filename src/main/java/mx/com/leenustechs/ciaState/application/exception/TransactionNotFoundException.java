package mx.com.leenustechs.ciaState.application.exception;

public class TransactionNotFoundException extends RuntimeException {

    public TransactionNotFoundException(String transactionId) {
        super("No hay registros con el id de transacción: " + transactionId);
    }
}
