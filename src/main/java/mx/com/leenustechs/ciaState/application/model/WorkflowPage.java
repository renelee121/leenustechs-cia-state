package mx.com.leenustechs.ciaState.application.model;

import java.util.List;

public record WorkflowPage(List<EventStateEntity> workflows, String nextCursor,
        List<String> rejectedWorkflowIds) {
    public WorkflowPage {
        workflows = List.copyOf(workflows);
        rejectedWorkflowIds = List.copyOf(rejectedWorkflowIds);
    }
}
