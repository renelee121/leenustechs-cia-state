package mx.com.leenustechs.ciaState.domain.workflow;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;
import mx.com.leenustechs.ciaState.domain.types.StepType;
import org.junit.jupiter.api.Test;

class StageUtilsTest {
    @Test
    void findsTheDeclaredStageForSequentialAndParallelWorkers() {
        List<WorkflowStage> workflow = List.of(
                WorkflowStage.single(StepType.SECURITY),
                WorkflowStage.parallel(StepType.ASSETS, StepType.ROLES),
                WorkflowStage.single(StepType.MODULES));
        assertThat(StageUtils.findStageIndex(StepType.SECURITY, workflow)).isZero();
        assertThat(StageUtils.findStageIndex(StepType.ROLES, workflow)).isEqualTo(1);
        assertThat(StageUtils.findStageIndex(StepType.MODULES, workflow)).isEqualTo(2);
        assertThat(StageUtils.findStageIndex(StepType.STUDENTS, workflow)).isEqualTo(-1);
        assertThat(StageUtils.findStageIndex(StepType.SECURITY, List.of())).isEqualTo(-1);
    }
}
