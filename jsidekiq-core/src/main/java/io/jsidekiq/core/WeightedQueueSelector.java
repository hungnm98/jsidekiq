package io.jsidekiq.core;

import java.util.ArrayList;
import java.util.List;

public final class WeightedQueueSelector {
    private final List<String> expandedQueues;
    private int offset;

    public WeightedQueueSelector(List<QueueDefinition> queues) {
        if (queues == null || queues.isEmpty()) {
            throw new IllegalArgumentException("at least one queue is required");
        }
        ArrayList<String> expanded = new ArrayList<>();
        for (QueueDefinition queue : queues) {
            for (int i = 0; i < queue.weight(); i++) {
                expanded.add(queue.name());
            }
        }
        this.expandedQueues = List.copyOf(expanded);
    }

    public synchronized List<String> nextFetchOrder() {
        ArrayList<String> ordered = new ArrayList<>(expandedQueues.size());
        for (int i = 0; i < expandedQueues.size(); i++) {
            ordered.add(expandedQueues.get((offset + i) % expandedQueues.size()));
        }
        offset = (offset + 1) % expandedQueues.size();
        return ordered;
    }
}
