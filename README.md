# jSidekiq

jSidekiq is a core-first Java background job runtime backed by Valkey/Redis.

## Baseline

- Java 21 minimum release target.
- Java 25 compatibility verified.
- Spring Boot 4.0.6 starter.
- Redisson 4.3.1 client integration.
- Valkey/Redis queue state transitions implemented with Lua scripts.

## Modules

- `jsidekiq-core`: core API, serialization, retry policy, queue selection, worker runtime, and scheduler runtime.
- `jsidekiq-redis-spi`: Redis script execution abstraction.
- `jsidekiq-valkey-lua`: packaged Lua scripts for atomic queue state transitions.
- `jsidekiq-redisson`: Redisson-backed `JobBackend` implementation.
- `jsidekiq-spring-boot-autoconfigure`: Spring Boot 4 auto-configuration.
- `jsidekiq-spring-boot-starter`: user-facing starter dependency.
- `jsidekiq-test`: Testcontainers helpers for Valkey-backed tests.
- `examples/example-spring-basic`: executable Spring Boot example.

## Implemented P0 Surface

- `JobClient.enqueue`, `performIn`, and `performAt`.
- `JobHandler<T>` and `@JSidekiqJob`.
- Lua-backed enqueue, schedule, fetch, ack, retry/dead failure handling, due-job movement, and stuck-job requeue.
- Worker runtime with bounded concurrency and processing leases.
- Scheduler runtime for scheduled/retry/stuck jobs.
- Spring Boot autoconfiguration and starter.
- Testcontainers-backed Valkey integration tests.

Deferred intentionally: dashboard, actuator, unique jobs, rate limiting, cron, batches, OpenTelemetry, and full dashboard auth.

## Usage

Add the starter:

```xml
<dependency>
  <groupId>io.jsidekiq</groupId>
  <artifactId>jsidekiq-spring-boot-starter</artifactId>
  <version>0.1.0-SNAPSHOT</version>
</dependency>
```

Define a job:

```java
@Component
@JSidekiqJob(queue = "default", retry = 3)
public final class SendEmailJob implements JobHandler<SendEmailPayload> {
    @Override
    public void handle(SendEmailPayload payload) {
        // send email
    }
}
```

Enqueue work:

```java
jobClient.enqueue(SendEmailJob.class, new SendEmailPayload(userId));
jobClient.performIn(SendEmailJob.class, new SendEmailPayload(userId), Duration.ofMinutes(5));
jobClient.performAt(SendEmailJob.class, new SendEmailPayload(userId), Instant.now().plusSeconds(3600));
```

Minimal configuration:

```yaml
jsidekiq:
  namespace: jsidekiq:myapp
  redis:
    address: redis://localhost:6379
  queues:
    - name: default
      weight: 1
  worker:
    concurrency: 4
    lease: 5m
  scheduler:
    poll-interval: 1s
```

## Verification

Run the full build and integration test suite with Homebrew OpenJDK 25:

```sh
JAVA_HOME=/opt/homebrew/opt/openjdk@25 PATH="$JAVA_HOME/bin:$PATH" mvn -B verify
```

If using a real Java 21 install:

```sh
JAVA_HOME=/opt/homebrew/opt/openjdk@21 PATH="$JAVA_HOME/bin:$PATH" mvn -B verify
```

The current suite covers serializer behavior, retry policy, queue selection, job registry lookup, worker runtime success/failure handling, scheduler ticks, Lua-backed enqueue/fetch/ack/fail/scheduled/retry/stuck recovery, duplicate job rejection, wrong-worker protection, and the Spring Boot example executing a real handler against Valkey.
