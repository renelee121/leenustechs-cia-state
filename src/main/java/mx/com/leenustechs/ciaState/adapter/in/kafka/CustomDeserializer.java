package mx.com.leenustechs.ciaState.adapter.in.kafka;

import org.apache.kafka.common.errors.SerializationException;
import org.apache.kafka.common.serialization.Deserializer;

import lombok.RequiredArgsConstructor;
import mx.com.leenustechs.ciaState.application.model.CommonModel;
import tools.jackson.databind.ObjectMapper;

@RequiredArgsConstructor
public class CustomDeserializer implements Deserializer<CommonModel> {
    private final ObjectMapper objectMapper;

    @Override
    public CommonModel deserialize(String topic, byte[] data) {
        if (data == null) {
            return null;
        }
        try {
            CommonModel event = objectMapper.readValue(data, CommonModel.class);
            if (event == null) {
                throw new SerializationException("JSON null is not a workflow event");
            }
            event.validate();
            return event;
        } catch (Exception exception) {
            throw new SerializationException("Unable to deserialize workflow event from topic " + topic);
        }
    }
}
