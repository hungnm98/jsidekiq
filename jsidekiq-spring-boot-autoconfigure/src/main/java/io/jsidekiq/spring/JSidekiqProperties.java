package io.jsidekiq.spring;

import io.jsidekiq.core.QueueDefinition;
import org.springframework.boot.context.properties.ConfigurationProperties;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;

@ConfigurationProperties("jsidekiq")
public class JSidekiqProperties {
    private boolean enabled = true;
    private String namespace = "jsidekiq:default";
    private List<QueueDefinition> queues = new ArrayList<>(List.of(new QueueDefinition("default", 1)));
    private final Redis redis = new Redis();
    private final Worker worker = new Worker();
    private final Scheduler scheduler = new Scheduler();
    private final Retry retry = new Retry();

    public boolean isEnabled() {
        return enabled;
    }

    public void setEnabled(boolean enabled) {
        this.enabled = enabled;
    }

    public String getNamespace() {
        return namespace;
    }

    public void setNamespace(String namespace) {
        this.namespace = namespace;
    }

    public List<QueueDefinition> getQueues() {
        return queues;
    }

    public void setQueues(List<QueueDefinition> queues) {
        this.queues = queues;
    }

    public Redis getRedis() {
        return redis;
    }

    public Worker getWorker() {
        return worker;
    }

    public Scheduler getScheduler() {
        return scheduler;
    }

    public Retry getRetry() {
        return retry;
    }

    public static class Redis {
        private String address = "redis://localhost:6379";

        public String getAddress() {
            return address;
        }

        public void setAddress(String address) {
            this.address = address;
        }
    }

    public static class Worker {
        private boolean enabled = true;
        private int concurrency = 4;
        private Duration lease = Duration.ofMinutes(5);
        private Duration idleSleep = Duration.ofMillis(200);
        private Duration gracefulTimeout = Duration.ofSeconds(30);

        public boolean isEnabled() {
            return enabled;
        }

        public void setEnabled(boolean enabled) {
            this.enabled = enabled;
        }

        public int getConcurrency() {
            return concurrency;
        }

        public void setConcurrency(int concurrency) {
            this.concurrency = concurrency;
        }

        public Duration getLease() {
            return lease;
        }

        public void setLease(Duration lease) {
            this.lease = lease;
        }

        public Duration getIdleSleep() {
            return idleSleep;
        }

        public void setIdleSleep(Duration idleSleep) {
            this.idleSleep = idleSleep;
        }

        public Duration getGracefulTimeout() {
            return gracefulTimeout;
        }

        public void setGracefulTimeout(Duration gracefulTimeout) {
            this.gracefulTimeout = gracefulTimeout;
        }
    }

    public static class Scheduler {
        private boolean enabled = true;
        private Duration pollInterval = Duration.ofSeconds(1);
        private int batchSize = 100;

        public boolean isEnabled() {
            return enabled;
        }

        public void setEnabled(boolean enabled) {
            this.enabled = enabled;
        }

        public Duration getPollInterval() {
            return pollInterval;
        }

        public void setPollInterval(Duration pollInterval) {
            this.pollInterval = pollInterval;
        }

        public int getBatchSize() {
            return batchSize;
        }

        public void setBatchSize(int batchSize) {
            this.batchSize = batchSize;
        }
    }

    public static class Retry {
        private int maxAttempts = 10;

        public int getMaxAttempts() {
            return maxAttempts;
        }

        public void setMaxAttempts(int maxAttempts) {
            this.maxAttempts = maxAttempts;
        }
    }
}
