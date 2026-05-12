package io.jsidekiq.spring;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.jsidekiq.core.DefaultJobClient;
import io.jsidekiq.core.JSidekiqJob;
import io.jsidekiq.core.JacksonJobSerializer;
import io.jsidekiq.core.JobBackend;
import io.jsidekiq.core.JobClient;
import io.jsidekiq.core.JobHandler;
import io.jsidekiq.core.JobRegistry;
import io.jsidekiq.core.JobSerializer;
import io.jsidekiq.core.RegisteredJob;
import io.jsidekiq.core.SchedulerRuntime;
import io.jsidekiq.core.SidekiqRetryPolicy;
import io.jsidekiq.core.WeightedQueueSelector;
import io.jsidekiq.core.WorkerRuntime;
import io.jsidekiq.redisson.RedissonJobBackend;
import org.redisson.Redisson;
import org.redisson.api.RedissonClient;
import org.redisson.config.Config;
import org.springframework.beans.factory.SmartInitializingSingleton;
import org.springframework.beans.factory.config.BeanDefinition;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.SmartLifecycle;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Role;
import org.springframework.core.ResolvableType;

import java.time.Clock;
import java.util.Map;
import java.util.random.RandomGenerator;

@AutoConfiguration
@EnableConfigurationProperties(JSidekiqProperties.class)
@ConditionalOnProperty(prefix = "jsidekiq", name = "enabled", havingValue = "true", matchIfMissing = true)
public class JSidekiqAutoConfiguration {
    @Bean(destroyMethod = "shutdown")
    @ConditionalOnMissingBean
    RedissonClient jsidekiqRedissonClient(JSidekiqProperties properties) {
        Config config = new Config();
        config.useSingleServer().setAddress(properties.getRedis().getAddress());
        return Redisson.create(config);
    }

    @Bean
    @ConditionalOnMissingBean
    Clock jsidekiqClock() {
        return Clock.systemUTC();
    }

    @Bean
    @ConditionalOnMissingBean
    ObjectMapper jsidekiqObjectMapper() {
        return new ObjectMapper();
    }

    @Bean
    @ConditionalOnMissingBean
    JobSerializer jobSerializer(ObjectMapper objectMapper) {
        return new JacksonJobSerializer(objectMapper);
    }

    @Bean
    @ConditionalOnMissingBean
    JobBackend jobBackend(RedissonClient redissonClient, JSidekiqProperties properties) {
        return new RedissonJobBackend(redissonClient, properties.getNamespace());
    }

    @Bean
    @ConditionalOnMissingBean
    JobRegistry jobRegistry(Map<String, JobHandler<?>> handlers, JSidekiqProperties properties) {
        JobRegistry registry = new JobRegistry();
        handlers.values().forEach(handler -> registerHandler(registry, handler, properties));
        return registry;
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    private void registerHandler(JobRegistry registry, JobHandler<?> handler, JSidekiqProperties properties) {
        Class<?> handlerClass = handler.getClass();
        JSidekiqJob annotation = handlerClass.getAnnotation(JSidekiqJob.class);
        String queue = annotation == null ? "default" : annotation.queue();
        int maxRetries = annotation == null ? properties.getRetry().getMaxAttempts() : annotation.retry();
        Class<?> payloadType = ResolvableType.forClass(handlerClass).as(JobHandler.class).getGeneric(0).resolve(Object.class);
        registry.register(new RegisteredJob(handlerClass, payloadType, handler, queue, maxRetries));
    }

    @Bean
    @ConditionalOnMissingBean
    JobClient jobClient(JobBackend backend, JobRegistry registry, JobSerializer serializer, Clock clock) {
        return new DefaultJobClient(backend, registry, serializer, clock);
    }

    @Bean
    @ConditionalOnMissingBean
    WorkerRuntime workerRuntime(
            JobBackend backend,
            JobRegistry registry,
            JobSerializer serializer,
            JSidekiqProperties properties,
            Clock clock
    ) {
        return new WorkerRuntime(
                backend,
                registry,
                serializer,
                new SidekiqRetryPolicy(RandomGenerator.getDefault()),
                new WeightedQueueSelector(properties.getQueues()),
                clock,
                properties.getWorker().getConcurrency(),
                properties.getWorker().getLease(),
                properties.getWorker().getIdleSleep(),
                properties.getWorker().getGracefulTimeout()
        );
    }

    @Bean
    @ConditionalOnMissingBean
    SchedulerRuntime schedulerRuntime(JobBackend backend, JSidekiqProperties properties, Clock clock) {
        return new SchedulerRuntime(
                backend,
                clock,
                properties.getScheduler().getPollInterval(),
                properties.getScheduler().getBatchSize()
        );
    }

    @Bean
    @ConditionalOnBean(WorkerRuntime.class)
    @Role(BeanDefinition.ROLE_INFRASTRUCTURE)
    SmartLifecycle workerRuntimeLifecycle(WorkerRuntime runtime, JSidekiqProperties properties) {
        return new RuntimeLifecycle(properties.getWorker().isEnabled(), runtime::start, runtime::close);
    }

    @Bean
    @ConditionalOnBean(SchedulerRuntime.class)
    @Role(BeanDefinition.ROLE_INFRASTRUCTURE)
    SmartLifecycle schedulerRuntimeLifecycle(SchedulerRuntime runtime, JSidekiqProperties properties) {
        return new RuntimeLifecycle(properties.getScheduler().isEnabled(), runtime::start, runtime::close);
    }

    static final class RuntimeLifecycle implements SmartLifecycle {
        private final boolean enabled;
        private final Runnable start;
        private final Runnable stop;
        private volatile boolean running;

        RuntimeLifecycle(boolean enabled, Runnable start, Runnable stop) {
            this.enabled = enabled;
            this.start = start;
            this.stop = stop;
        }

        @Override
        public void start() {
            if (enabled) {
                start.run();
                running = true;
            }
        }

        @Override
        public void stop() {
            stop.run();
            running = false;
        }

        @Override
        public boolean isRunning() {
            return running;
        }
    }
}
