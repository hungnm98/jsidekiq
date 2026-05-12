package io.jsidekiq.core;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertThrows;

class QueueDefinitionTest {
    @Test
    void validatesNameAndWeight() {
        assertThrows(IllegalArgumentException.class, () -> new QueueDefinition("", 1));
        assertThrows(IllegalArgumentException.class, () -> new QueueDefinition("default", 0));
    }
}
