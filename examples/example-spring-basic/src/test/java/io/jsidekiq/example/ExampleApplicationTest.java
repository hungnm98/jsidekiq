package io.jsidekiq.example;

import io.jsidekiq.test.ValkeyContainer;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertTrue;

@Testcontainers
@SpringBootTest
class ExampleApplicationTest {
    @Container
    static final ValkeyContainer VALKEY = new ValkeyContainer();

    @DynamicPropertySource
    static void redisProperties(DynamicPropertyRegistry registry) {
        registry.add("jsidekiq.redis.address", VALKEY::redisAddress);
        registry.add("jsidekiq.namespace", () -> "jsidekiq:example-test");
    }

    @Test
    void executesRealHandler() throws InterruptedException {
        assertTrue(ExampleApplication.LATCH.await(10, TimeUnit.SECONDS));
    }
}
