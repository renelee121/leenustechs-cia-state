package mx.com.leenustechs.ciaState.application.service;

import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import mx.com.leenustechs.ciaState.application.dto.CommonModelResponse;
import mx.com.leenustechs.ciaState.application.exception.EmptyOperationResponseException;
import mx.com.leenustechs.ciaState.application.model.CommonModel;
import mx.com.leenustechs.ciaState.application.port.in.CommandDispatcherService;
import mx.com.leenustechs.ciaState.application.port.in.EventOperation;
import mx.com.leenustechs.ciaState.domain.types.OperationType;

public class CommandDispatcherServiceImpl implements CommandDispatcherService{

    private final Map<OperationType, EventOperation> operationMap;

    public CommandDispatcherServiceImpl(List<EventOperation> operations){
        operationMap = new EnumMap<>(OperationType.class);
        for(EventOperation operation : operations)
            for(OperationType type : operation.getEventTypes())
                if(operationMap.containsKey(type))
                    throw new IllegalStateException("Duplicate operation type: " + type);
                else
                    operationMap.put(type, operation);
    }

    private EventOperation getOperation(OperationType command){
        EventOperation operation = operationMap.get(command);
        if(operation == null)
            throw new IllegalArgumentException("No operation found for command: " + command);
        return operation;
    }

    @Override
    public CommonModelResponse execute(CommonModel event){
        if (event == null) {
            throw new IllegalArgumentException("event is required");
        }
        event.validate();
        EventOperation operation = getOperation(event.getCommand());
        CommonModelResponse response = operation.execute(event);

        if (response == null) {
            throw new EmptyOperationResponseException(event);
        }

        return response;
    }

}
