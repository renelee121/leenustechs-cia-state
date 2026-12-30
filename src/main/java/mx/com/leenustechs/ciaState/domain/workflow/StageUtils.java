package mx.com.leenustechs.ciaState.domain.workflow;

import java.util.EnumSet;
import java.util.List;
import java.util.Set;
import mx.com.leenustechs.ciaState.domain.types.StepType;

public final class StageUtils {
    private StageUtils() {
    }

    public static void validateWorkflow(List<WorkflowStage> workflow) {
        if (workflow == null || workflow.isEmpty()) {
            throw new IllegalArgumentException("Workflow must contain stages");
        }
        Set<StepType> seen = EnumSet.noneOf(StepType.class);
        for (WorkflowStage stage : workflow) {
            validateStage(stage, seen);
        }
    }

    private static void validateStage(WorkflowStage stage, Set<StepType> seen) {
        if (stage == null) {
            throw new IllegalArgumentException("Workflow must contain nonempty stages");
        }
        for (StepType step : stage.steps()) {
            if (!seen.add(step)) {
                throw new IllegalArgumentException("Workflow steps must be unique");
            }
        }
    }

    public static int findStageIndex(StepType step, List<WorkflowStage> sequence) {
        for (int i = 0; i < sequence.size(); i++) {
            if (sequence.get(i).steps().contains(step)) {
                return i;
            }
        }
        return -1;
    }
}
