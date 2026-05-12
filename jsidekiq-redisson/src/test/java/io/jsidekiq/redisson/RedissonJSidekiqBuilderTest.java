package io.jsidekiq.redisson;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.jsidekiq.core.JacksonJobSerializer;
import io.jsidekiq.core.JobHandler;
import io.jsidekiq.core.QueueDefinition;
import org.junit.jupiter.api.Test;

import java.time.Clock;
import java.time.Duration;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertThrows;

class RedissonJSidekiqBuilderTest {
    @Test
    void requiresRedisUrl() {
        assertThrows(IllegalArgumentException.class, () -> RedissonJSidekiq.builder(""));
    }

    @Test
    void validatesBasicOptions() {
        var builder = RedissonJSidekiq.builder("redis://localhost:6379");

        assertThrows(IllegalArgumentException.class, () -> builder.namespace(""));
        assertThrows(IllegalArgumentException.class, () -> builder.queues(List.of()));
        assertThrows(IllegalArgumentException.class, () -> builder.concurrency(0));
        assertThrows(IllegalArgumentException.class, () -> builder.lease(Duration.ZERO));
        assertThrows(IllegalArgumentException.class, () -> builder.idleSleep(Duration.ZERO));
        assertThrows(IllegalArgumentException.class, () -> builder.gracefulTimeout(Duration.ZERO));
        assertThrows(IllegalArgumentException.class, () -> builder.schedulerPollInterval(Duration.ZERO));
        assertThrows(IllegalArgumentException.class, () -> builder.schedulerBatchSize(0));
    }

    @Test
    void acceptsExplicitAdvancedOptionsWithoutConnecting() {
        RedissonJSidekiq.builder("redis://localhost:6379")
                .namespace("jsidekiq:test")
                .queue("critical", 5)
                .queues(List.of(new QueueDefinition("default", 1)))
                .clock(Clock.systemUTC())
                .serializer(new JacksonJobSerializer(new ObjectMapper()))
                .concurrency(1)
                .lease(Duration.ofSeconds(1))
                .idleSleep(Duration.ofMillis(1))
                .gracefulTimeout(Duration.ofSeconds(1))
                .schedulerPollInterval(Duration.ofSeconds(1))
                .schedulerBatchSize(1)
                .register(TestJob.class, Payload.class, new TestJob())
                .register(TestJob.class, Payload.class, new TestJob(), "default", 1);
    }

    record Payload(String value) {
    }

    static final class TestJob implements JobHandler<Payload> {
        @Override
        public void handle(Payload payload) {
        }
    }
}
