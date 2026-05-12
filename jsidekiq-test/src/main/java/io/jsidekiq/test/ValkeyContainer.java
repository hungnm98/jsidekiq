package io.jsidekiq.test;

import org.testcontainers.containers.GenericContainer;
import org.testcontainers.utility.DockerImageName;

public final class ValkeyContainer extends GenericContainer<ValkeyContainer> {
    public ValkeyContainer() {
        super(DockerImageName.parse("valkey/valkey:8.1-alpine"));
        addExposedPort(6379);
    }

    public String redisAddress() {
        return "redis://" + getHost() + ":" + getMappedPort(6379);
    }
}
