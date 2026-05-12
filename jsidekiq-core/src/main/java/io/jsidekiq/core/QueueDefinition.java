package io.jsidekiq.core;

public record QueueDefinition(String name, int weight) {
    public QueueDefinition {
        if (name == null || name.isBlank()) {
            throw new IllegalArgumentException("queue name must not be blank");
        }
        if (weight <= 0) {
            throw new IllegalArgumentException("queue weight must be > 0");
        }
    }
}
