package io.jsidekiq.core;

import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.random.RandomGenerator;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class SidekiqRetryPolicyTest {
    @Test
    void returnsEmptyWhenRetriesAreExhausted() {
        var policy = new SidekiqRetryPolicy(RandomGenerator.of("L64X128MixRandom"));
        assertTrue(policy.nextDelay(10, 10).isEmpty());
    }

    @Test
    void calculatesDelayForNextAttempt() {
        var policy = new SidekiqRetryPolicy(new FixedRandom());
        assertEquals(Duration.ofSeconds(16), policy.nextDelay(0, 10).orElseThrow());
    }

    static final class FixedRandom implements RandomGenerator {
        @Override
        public long nextLong() {
            return 0;
        }

        @Override
        public long nextLong(long bound) {
            return 0;
        }
    }
}
