package io.jsidekiq.core;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class JacksonJobSerializerTest {
    private final JacksonJobSerializer serializer = new JacksonJobSerializer(new ObjectMapper());

    @Test
    void roundTripsPayload() {
        String json = serializer.serialize(new Payload("u1"));
        assertEquals(new Payload("u1"), serializer.deserialize(json, Payload.class));
    }

    @Test
    void throwsForInvalidPayload() {
        assertThrows(JobSerializationException.class, () -> serializer.deserialize("{", Payload.class));
    }

    record Payload(String userId) {
    }
}
