package io.jsidekiq.example;

import io.jsidekiq.core.JSidekiqJob;
import io.jsidekiq.core.JobClient;
import io.jsidekiq.core.JobHandler;
import org.springframework.boot.CommandLineRunner;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Bean;
import org.springframework.stereotype.Component;

import java.util.concurrent.CountDownLatch;

@SpringBootApplication
public class ExampleApplication {
    static final CountDownLatch LATCH = new CountDownLatch(1);

    public static void main(String[] args) {
        SpringApplication.run(ExampleApplication.class, args);
    }

    @Bean
    CommandLineRunner enqueueExampleJob(JobClient jobClient) {
        return args -> jobClient.enqueue(PrintJob.class, new PrintPayload("hello"));
    }

    public record PrintPayload(String message) {
    }

    @Component
    @JSidekiqJob(queue = "default", retry = 3)
    public static final class PrintJob implements JobHandler<PrintPayload> {
        @Override
        public void handle(PrintPayload payload) {
            LATCH.countDown();
        }
    }
}
