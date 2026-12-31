package mx.com.leenustechs.ciaState.application.dto;

import java.util.Map;
import lombok.Data;
import mx.com.leenustechs.ciaState.domain.types.OperationType;
import mx.com.leenustechs.ciaState.domain.types.StepStatus;
import mx.com.leenustechs.ciaState.domain.types.StepType;
import mx.com.leenustechs.ciaState.domain.types.TransactionStatus;
import tools.jackson.databind.JsonNode;

@Data
public class EventStateResponse {
    private String transactionId;
    private OperationType command;
    private TransactionStatus status;
    private Integer currentStage;
    private Map<StepType, StepStatus> steps;
    private JsonNode result;
}
