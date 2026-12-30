package mx.com.leenustechs.ciaState.application.model;

import java.util.List;

public record OutboxPage(
        List<EventStateEntity> workflows,
        String nextCursor,
        List<String> rejectedWorkflowIds) {
    public OutboxPage {
        workflows = List.copyOf(workflows);
        rejectedWorkflowIds = List.copyOf(rejectedWorkflowIds);
    }
}
