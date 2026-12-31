package mx.com.leenustechs.ciaState.application.model;

import java.util.List;

public record WorkflowDeadlinePage(List<EventStateEntity> workflows, DeadlineCursor nextCursor,
        List<String> rejectedWorkflowIds) {
    public WorkflowDeadlinePage {
        workflows = List.copyOf(workflows);
        rejectedWorkflowIds = List.copyOf(rejectedWorkflowIds);
    }
}
