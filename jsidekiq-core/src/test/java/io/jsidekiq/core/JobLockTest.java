package io.jsidekiq.core;

import org.junit.jupiter.api.Test;

import java.time.Duration;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class JobLockTest {
    @Test
    void noneNeverRequestsLock() {
        assertTrue(JobLock.<String>none().key("payload").isEmpty());
    }

    @Test
    void redisComputesKeyFromPayload() {
        JobLock<Payload> lock = JobLock.redis(payload -> "user:" + payload.userId(), Duration.ofMinutes(5));

        assertEquals("user:u1", lock.key(new Payload("u1")).orElseThrow());
        assertEquals(Duration.ofMinutes(5), lock.ttl());
    }

    @Test
    void redisTreatsNullKeyAsNoLock() {
        JobLock<Payload> lock = JobLock.redis(payload -> null, Duration.ofMinutes(5));

        assertTrue(lock.key(new Payload("u1")).isEmpty());
    }

    @Test
    void redisRequiresPositiveTtl() {
        assertThrows(IllegalArgumentException.class, () -> JobLock.redis(payload -> "key", Duration.ZERO));
    }

    record Payload(String userId) {
    }
}
