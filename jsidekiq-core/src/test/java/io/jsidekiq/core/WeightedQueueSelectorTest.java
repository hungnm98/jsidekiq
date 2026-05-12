package io.jsidekiq.core;

import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class WeightedQueueSelectorTest {
    @Test
    void expandsWeightsAndRotatesFetchOrder() {
        var selector = new WeightedQueueSelector(List.of(
                new QueueDefinition("critical", 2),
                new QueueDefinition("default", 1)
        ));

        assertEquals(List.of("critical", "critical", "default"), selector.nextFetchOrder());
        assertEquals(List.of("critical", "default", "critical"), selector.nextFetchOrder());
    }

    @Test
    void requiresAtLeastOneQueue() {
        assertThrows(IllegalArgumentException.class, () -> new WeightedQueueSelector(List.of()));
    }
}
