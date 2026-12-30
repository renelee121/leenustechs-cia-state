package mx.com.leenustechs.ciaState.adapter.out.kafka;

import static org.junit.jupiter.api.Assertions.assertEquals;

import mx.com.leenustechs.ciaState.domain.types.StepType;
import org.junit.jupiter.api.Test;

class KafkaWorkflowDestinationsTest {
    @Test
    void preservesWorkerAndFinalDestinations() {
        var routes = new KafkaWorkflowDestinations();
        assertEquals("leenustechs-cia-security", routes.forStep(StepType.SECURITY));
        assertEquals("leenustechs-cia-students", routes.forStep(StepType.STUDENTS));
        assertEquals("leenustechs-cia-assets", routes.forStep(StepType.ASSETS));
        assertEquals("leenustechs-cia-preferences", routes.forStep(StepType.PREFERENCES));
        assertEquals("leenustechs-cia-roles", routes.forStep(StepType.ROLES));
        assertEquals("leenustechs-cia-modules", routes.forStep(StepType.MODULES));
        assertEquals("leenustechs-cia-response-final", routes.finalResponse());
    }
}
