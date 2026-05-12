package io.jsidekiq.core;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;

import java.time.Clock;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

class JSidekiqRuntimeTest {
    @Test
    void exposesClientAndRunsCloseCallback() {
        var backend = new DefaultJobClientTest.CapturingBackend();
        var registry = new JobRegistry();
        var serializer = new JacksonJobSerializer(new ObjectMapper());
        var client = new DefaultJobClient(backend, registry, serializer, Clock.systemUTC());
        var worker = new WorkerRuntime(
                backend,
                registry,
                serializer,
                new SidekiqRetryPolicy(new SidekiqRetryPolicyTest.FixedRandom()),
                new WeightedQueueSelector(List.of(new QueueDefinition("default", 1))),
                Clock.systemUTC(),
                1,
                Duration.ofSeconds(1),
                Duration.ofMillis(10),
                Duration.ofSeconds(1)
        );
        var scheduler = new SchedulerRuntime(backend, Clock.systemUTC(), Duration.ofSeconds(1), 1);
        var closed = new AtomicBoolean();

        try (var runtime = new JSidekiqRuntime(client, worker, scheduler, () -> closed.set(true))) {
            assertSame(client, runtime.client());
            assertSame(worker, runtime.workerRuntime());
            assertSame(scheduler, runtime.schedulerRuntime());
        }

        assertTrue(closed.get());
    }
}
