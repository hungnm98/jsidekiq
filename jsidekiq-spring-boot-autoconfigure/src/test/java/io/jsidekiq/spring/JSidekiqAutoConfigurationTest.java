package io.jsidekiq.spring;

import io.jsidekiq.core.FailureResult;
import io.jsidekiq.core.FetchedJob;
import io.jsidekiq.core.JSidekiqJob;
import io.jsidekiq.core.JobBackend;
import io.jsidekiq.core.JobClient;
import io.jsidekiq.core.JobEnvelope;
import io.jsidekiq.core.JobHandler;
import io.jsidekiq.core.JobRegistry;
import io.jsidekiq.core.JobSerializer;
import io.jsidekiq.core.SchedulerRuntime;
import io.jsidekiq.core.WorkerRuntime;
import org.junit.jupiter.api.Test;
import org.redisson.api.RedissonClient;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.lang.reflect.Proxy;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

class JSidekiqAutoConfigurationTest {
    private final ApplicationContextRunner contextRunner = new ApplicationContextRunner()
            .withConfiguration(AutoConfigurations.of(JSidekiqAutoConfiguration.class))
            .withUserConfiguration(TestHandlersConfiguration.class)
            .withPropertyValues(
                    "jsidekiq.worker.enabled=false",
                    "jsidekiq.scheduler.enabled=false"
            );

    @Test
    void backsOffWhenDisabled() {
        new ApplicationContextRunner()
                .withConfiguration(AutoConfigurations.of(JSidekiqAutoConfiguration.class))
                .withPropertyValues("jsidekiq.enabled=false")
                .run(context -> assertThat(context).doesNotHaveBean(JobClient.class));
    }

    @Test
    void registersHandlersAndCoreRuntimeBeans() {
        contextRunner
                .withPropertyValues(
                        "jsidekiq.retry.max-attempts=7",
                        "jsidekiq.queues[0].name=critical",
                        "jsidekiq.queues[0].weight=2"
                )
                .run(context -> {
                    assertThat(context).hasSingleBean(JobClient.class);
                    assertThat(context).hasSingleBean(JobSerializer.class);
                    assertThat(context).hasSingleBean(WorkerRuntime.class);
                    assertThat(context).hasSingleBean(SchedulerRuntime.class);

                    JobRegistry registry = context.getBean(JobRegistry.class);
                    assertThat(registry.require(AnnotatedJob.class).queue()).isEqualTo("mailers");
                    assertThat(registry.require(AnnotatedJob.class).maxRetries()).isEqualTo(2);
                    assertThat(registry.require(DefaultJob.class).queue()).isEqualTo("default");
                    assertThat(registry.require(DefaultJob.class).maxRetries()).isEqualTo(7);
                });
    }

    @Test
    void lifecycleHonorsEnabledFlag() {
        AtomicInteger started = new AtomicInteger();
        AtomicInteger stopped = new AtomicInteger();
        var lifecycle = new JSidekiqAutoConfiguration.RuntimeLifecycle(false, started::incrementAndGet, stopped::incrementAndGet);

        lifecycle.start();
        lifecycle.stop();

        assertThat(started).hasValue(0);
        assertThat(stopped).hasValue(1);
        assertThat(lifecycle.isRunning()).isFalse();
    }

    @Configuration(proxyBeanMethods = false)
    static class TestHandlersConfiguration {
        @Bean
        RedissonClient redissonClient() {
            return (RedissonClient) Proxy.newProxyInstance(
                    RedissonClient.class.getClassLoader(),
                    new Class<?>[]{RedissonClient.class},
                    (proxy, method, args) -> null
            );
        }

        @Bean
        JobBackend jobBackend() {
            return new NoopBackend();
        }

        @Bean
        AnnotatedJob annotatedJob() {
            return new AnnotatedJob();
        }

        @Bean
        DefaultJob defaultJob() {
            return new DefaultJob();
        }
    }

    record Payload(String value) {
    }

    @JSidekiqJob(queue = "mailers", retry = 2)
    static final class AnnotatedJob implements JobHandler<Payload> {
        @Override
        public void handle(Payload payload) {
        }
    }

    static final class DefaultJob implements JobHandler<Payload> {
        @Override
        public void handle(Payload payload) {
        }
    }

    static final class NoopBackend implements JobBackend {
        @Override
        public String enqueue(JobEnvelope envelope) {
            return envelope.jid();
        }

        @Override
        public String schedule(JobEnvelope envelope) {
            return envelope.jid();
        }

        @Override
        public Optional<FetchedJob> fetch(List<String> queues, String workerId, Instant now, Duration lease) {
            return Optional.empty();
        }

        @Override
        public void ackSuccess(String jid, String workerId, Instant now, boolean deleteOnSuccess) {
        }

        @Override
        public void skipLocked(String jid, String workerId, Instant now, String reason) {
        }

        @Override
        public FailureResult fail(String jid, String workerId, Instant now, Optional<Instant> retryAt, String error) {
            return FailureResult.DEAD;
        }

        @Override
        public List<String> moveDueScheduled(Instant now, int limit) {
            return List.of();
        }

        @Override
        public List<String> moveDueRetries(Instant now, int limit) {
            return List.of();
        }

        @Override
        public List<String> requeueStuck(Instant now, int limit) {
            return List.of();
        }

        @Override
        public Optional<JobEnvelope> load(String jid) {
            return Optional.empty();
        }
    }
}
