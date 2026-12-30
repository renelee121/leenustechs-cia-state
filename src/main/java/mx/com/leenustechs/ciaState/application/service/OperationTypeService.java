package mx.com.leenustechs.ciaState.application.service;

import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import mx.com.leenustechs.ciaState.application.dto.CommonModelResponse;
import mx.com.leenustechs.ciaState.application.exception.EmptyOperationResponseException;
import mx.com.leenustechs.ciaState.application.model.CommonModel;
import mx.com.leenustechs.ciaState.application.port.in.CommandDispatcher;
import mx.com.leenustechs.ciaState.application.port.in.EventOperation;
import mx.com.leenustechs.ciaState.domain.types.OperationType;
import org.springframework.stereotype.Service;

@Service
public class OperationTypeService implements CommandDispatcher {
    private final Map<OperationType, EventOperation> operationMap = new EnumMap<>(OperationType.class);

    public OperationTypeService(List<EventOperation> operations) {
        for (EventOperation operation : operations) {
            for (OperationType type : operation.getEventTypes()) {
                if (operationMap.putIfAbsent(type, operation) != null) {
                    throw new IllegalStateException("Duplicate operation type: " + type);
                }
            }
        }
    }

    @Override
    public CommonModelResponse execute(CommonModel event) {
        if (event == null) {
            throw new IllegalArgumentException("event is required");
        }
        event.validate();
        CommonModelResponse response = getOperation(event.getCommand()).execute(event);
        if (response == null) {
            throw new EmptyOperationResponseException(event);
        }
        return response;
    }

    private EventOperation getOperation(OperationType command) {
        EventOperation operation = operationMap.get(command);
        if (operation == null) {
            throw new IllegalArgumentException("No operation found for command: " + command);
        }
        return operation;
    }
}
