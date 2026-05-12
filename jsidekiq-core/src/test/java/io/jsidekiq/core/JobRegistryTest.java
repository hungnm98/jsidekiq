package io.jsidekiq.core;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class JobRegistryTest {
    @Test
    void resolvesRegisteredHandler() {
        var registry = new JobRegistry();
        registry.register(new RegisteredJob<>(TestJob.class, Payload.class, new TestJob(), "default", 3));

        assertEquals("default", registry.require(TestJob.class).queue());
    }

    @Test
    void failsForMissingHandler() {
        assertThrows(MissingJobHandlerException.class, () -> new JobRegistry().require(TestJob.class));
    }

    record Payload(String value) {
    }

    static final class TestJob implements JobHandler<Payload> {
        @Override
        public void handle(Payload payload) {
        }
    }
}
