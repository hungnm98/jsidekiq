package io.jsidekiq.core;

public interface JobSerializer {
    String serialize(Object payload);

    <T> T deserialize(String payloadJson, Class<T> payloadType);
}
