package io.jsidekiq.core;

import com.fasterxml.jackson.databind.ObjectMapper;

public final class JacksonJobSerializer implements JobSerializer {
    private final ObjectMapper objectMapper;

    public JacksonJobSerializer(ObjectMapper objectMapper) {
        this.objectMapper = objectMapper;
    }

    @Override
    public String serialize(Object payload) {
        try {
            return objectMapper.writeValueAsString(payload);
        } catch (Exception e) {
            throw new JobSerializationException("Failed to serialize job payload", e);
        }
    }

    @Override
    public <T> T deserialize(String payloadJson, Class<T> payloadType) {
        try {
            return objectMapper.readValue(payloadJson, payloadType);
        } catch (Exception e) {
            throw new JobSerializationException("Failed to deserialize job payload as " + payloadType.getName(), e);
        }
    }
}
